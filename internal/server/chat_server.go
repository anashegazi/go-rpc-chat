package server

import (
	"errors"
	"fmt"
	"log"
	"net"
	"net/rpc"
	"sort"
	"strings"
	"sync"
	"time"

	"go-rpc-chat/shared"
)

const (
	defaultHeartbeatInterval = 3 * time.Second
	defaultCallTimeout       = 2 * time.Second
	eventBufferSize          = 64
)

type clientSession struct {
	username     string
	key          string
	callbackAddr string
	events       chan shared.ChatEvent
	done         chan struct{}
	closeOnce    sync.Once

	rpcMu   sync.Mutex
	rpcConn *rpc.Client
}

func (c *clientSession) close() {
	c.closeOnce.Do(func() {
		close(c.done)
		c.rpcMu.Lock()
		if c.rpcConn != nil {
			_ = c.rpcConn.Close()
			c.rpcConn = nil
		}
		c.rpcMu.Unlock()
	})
}

func (c *clientSession) isClosed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// ChatServer manages connected clients and broadcasts messages via Server Push RPC callbacks.
type ChatServer struct {
	mu                sync.RWMutex
	clients           map[string]*clientSession
	shuttingDown      bool
	stopCh            chan struct{}
	shutdownOnce      sync.Once
	wg                sync.WaitGroup
	heartbeatInterval time.Duration
	callTimeout       time.Duration
	logger            *log.Logger
}

// Option customizes a ChatServer instance (useful for testing).
type Option func(*ChatServer)

// WithHeartbeatInterval sets how frequently the server checks for unexpectedly disconnected clients.
func WithHeartbeatInterval(d time.Duration) Option {
	return func(s *ChatServer) {
		if d > 0 {
			s.heartbeatInterval = d
		}
	}
}

// WithCallTimeout sets the RPC callback dial/call timeout.
func WithCallTimeout(d time.Duration) Option {
	return func(s *ChatServer) {
		if d > 0 {
			s.callTimeout = d
		}
	}
}

// WithLogger sets a custom logger for server events.
func WithLogger(l *log.Logger) Option {
	return func(s *ChatServer) {
		if l != nil {
			s.logger = l
		}
	}
}

// NewChatServer creates a ChatServer and starts its background heartbeat monitor.
func NewChatServer(opts ...Option) *ChatServer {
	s := &ChatServer{
		clients:           make(map[string]*clientSession),
		stopCh:            make(chan struct{}),
		heartbeatInterval: defaultHeartbeatInterval,
		callTimeout:       defaultCallTimeout,
		logger:            log.Default(),
	}
	for _, opt := range opts {
		opt(s)
	}

	s.wg.Add(1)
	go s.heartbeatLoop()

	return s
}

// Join registers a new client with a unique username and notifies all other connected clients.
func (s *ChatServer) Join(req shared.JoinRequest, reply *shared.JoinReply) error {
	username := strings.TrimSpace(req.Username)
	callbackAddr := strings.TrimSpace(req.CallbackAddr)

	if username == "" {
		return errors.New("username cannot be empty")
	}
	if strings.ContainsAny(username, "\r\n\t") {
		return errors.New("username cannot contain whitespace control characters")
	}
	if callbackAddr == "" {
		return errors.New("callback address is required")
	}

	key := strings.ToLower(username)

	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		return errors.New("server is shutting down")
	}
	if _, exists := s.clients[key]; exists {
		s.mu.Unlock()
		return fmt.Errorf("username %q is already taken", username)
	}

	session := &clientSession{
		username:     username,
		key:          key,
		callbackAddr: callbackAddr,
		events:       make(chan shared.ChatEvent, eventBufferSize),
		done:         make(chan struct{}),
	}
	s.clients[key] = session

	onlineUsers := s.listUsersLocked()

	s.wg.Add(1)
	go s.deliveryLoop(session)

	joinEvent := shared.ChatEvent{
		Type:      shared.EventJoin,
		Sender:    username,
		Content:   fmt.Sprintf("%s joined the chat", username),
		Timestamp: time.Now(),
	}
	s.enqueueLocked(joinEvent, key)
	s.mu.Unlock()

	s.logger.Printf("[JOIN] %s (%s)", username, callbackAddr)

	reply.Message = fmt.Sprintf("Welcome to the chat room, %s!", username)
	reply.OnlineUsers = onlineUsers
	return nil
}

// SendMessage broadcasts a message to all connected clients except the sender.
func (s *ChatServer) SendMessage(req shared.SendMessageRequest, reply *shared.AckReply) error {
	key := strings.ToLower(strings.TrimSpace(req.Username))
	text := strings.TrimSpace(req.Text)

	if text == "" {
		return errors.New("message cannot be empty")
	}

	s.mu.RLock()
	if s.shuttingDown {
		s.mu.RUnlock()
		return errors.New("server is shutting down")
	}
	sender, ok := s.clients[key]
	if !ok {
		s.mu.RUnlock()
		return errors.New("user is not connected to the chat room")
	}

	msgEvent := shared.ChatEvent{
		Type:      shared.EventMessage,
		Sender:    sender.username,
		Content:   text,
		Timestamp: time.Now(),
	}
	s.enqueueLocked(msgEvent, key)
	senderName := sender.username
	s.mu.RUnlock()

	s.logger.Printf("[MSG] %s: %s", senderName, text)
	reply.OK = true
	return nil
}

// ListUsers returns the sorted usernames of all currently connected clients.
func (s *ChatServer) ListUsers(_ shared.ListUsersRequest, reply *shared.ListUsersReply) error {
	s.mu.RLock()
	reply.Users = s.listUsersLocked()
	s.mu.RUnlock()
	return nil
}

// Leave cleanly removes a client and notifies all remaining clients.
func (s *ChatServer) Leave(req shared.LeaveRequest, reply *shared.AckReply) error {
	key := strings.ToLower(strings.TrimSpace(req.Username))

	s.mu.Lock()
	session, ok := s.clients[key]
	if !ok {
		s.mu.Unlock()
		reply.OK = true
		return nil
	}

	delete(s.clients, key)
	session.close()

	leaveEvent := shared.ChatEvent{
		Type:      shared.EventLeave,
		Sender:    session.username,
		Content:   fmt.Sprintf("%s left the chat", session.username),
		Timestamp: time.Now(),
	}
	s.enqueueLocked(leaveEvent, "")
	s.mu.Unlock()

	s.logger.Printf("[LEAVE] %s", session.username)
	reply.OK = true
	return nil
}

// Shutdown notifies all connected clients and stops all background goroutines cleanly.
func (s *ChatServer) Shutdown() {
	s.shutdownOnce.Do(func() {
		s.mu.Lock()
		s.shuttingDown = true
		sessions := make([]*clientSession, 0, len(s.clients))
		for k, sess := range s.clients {
			sessions = append(sessions, sess)
			delete(s.clients, k)
		}
		s.mu.Unlock()

		close(s.stopCh)

		shutdownEvent := shared.ChatEvent{
			Type:      shared.EventShutdown,
			Sender:    "Server",
			Content:   "Server is shutting down. Disconnecting...",
			Timestamp: time.Now(),
		}

		var notifyWG sync.WaitGroup
		for _, sess := range sessions {
			notifyWG.Add(1)
			go func(cs *clientSession) {
				defer notifyWG.Done()
				_ = s.callClient(cs, shared.ClientServiceName+".Deliver", shutdownEvent, &shared.AckReply{}, 1500*time.Millisecond)
				cs.close()
			}(sess)
		}
		notifyWG.Wait()

		s.wg.Wait()
	})
}

func (s *ChatServer) listUsersLocked() []string {
	users := make([]string, 0, len(s.clients))
	for _, sess := range s.clients {
		users = append(users, sess.username)
	}
	sort.Strings(users)
	return users
}

func (s *ChatServer) enqueueLocked(event shared.ChatEvent, excludeKey string) {
	for key, sess := range s.clients {
		if key == excludeKey {
			continue
		}
		select {
		case sess.events <- event:
		default:
			// Drop oldest event if a client's buffer is full to prevent blocking the server.
			select {
			case <-sess.events:
			default:
			}
			select {
			case sess.events <- event:
			default:
			}
		}
	}
}

func (s *ChatServer) deliveryLoop(session *clientSession) {
	defer s.wg.Done()

	for {
		select {
		case <-session.done:
			return
		case event := <-session.events:
			var reply shared.AckReply
			if err := s.callClient(session, shared.ClientServiceName+".Deliver", event, &reply, s.callTimeout); err != nil {
				s.removeUnexpected(session)
				return
			}
		}
	}
}

func (s *ChatServer) heartbeatLoop() {
	defer s.wg.Done()

	ticker := time.NewTicker(s.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.mu.RLock()
			sessions := make([]*clientSession, 0, len(s.clients))
			for _, sess := range s.clients {
				sessions = append(sessions, sess)
			}
			s.mu.RUnlock()

			var pingWG sync.WaitGroup
			for _, sess := range sessions {
				pingWG.Add(1)
				go func(cs *clientSession) {
					defer pingWG.Done()
					var reply shared.AckReply
					err := s.callClient(cs, shared.ClientServiceName+".Ping", shared.PingRequest{Timestamp: time.Now()}, &reply, s.callTimeout)
					if err != nil {
						s.removeUnexpected(cs)
					}
				}(sess)
			}
			pingWG.Wait()
		}
	}
}

func (s *ChatServer) removeUnexpected(session *clientSession) {
	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		return
	}
	existing, ok := s.clients[session.key]
	if !ok || existing != session {
		s.mu.Unlock()
		return
	}

	delete(s.clients, session.key)
	session.close()

	leaveEvent := shared.ChatEvent{
		Type:      shared.EventLeave,
		Sender:    session.username,
		Content:   fmt.Sprintf("%s disconnected unexpectedly", session.username),
		Timestamp: time.Now(),
	}
	s.enqueueLocked(leaveEvent, "")
	s.mu.Unlock()

	s.logger.Printf("[DISCONNECT] %s disconnected unexpectedly", session.username)
}

func (s *ChatServer) callClient(session *clientSession, method string, args any, reply any, timeout time.Duration) error {
	if session.isClosed() {
		return errors.New("session closed")
	}

	client, err := s.getOrDialClient(session, timeout)
	if err != nil {
		return err
	}

	call := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-session.done:
		return errors.New("session closed")
	case <-timer.C:
		s.resetClientConn(session, client)
		return errors.New("callback RPC timed out")
	case doneCall := <-call.Done:
		if doneCall.Error != nil {
			s.resetClientConn(session, client)
			return doneCall.Error
		}
		return nil
	}
}

func (s *ChatServer) getOrDialClient(session *clientSession, timeout time.Duration) (*rpc.Client, error) {
	session.rpcMu.Lock()
	defer session.rpcMu.Unlock()

	if session.isClosed() {
		return nil, errors.New("session closed")
	}
	if session.rpcConn != nil {
		return session.rpcConn, nil
	}

	conn, err := net.DialTimeout("tcp", session.callbackAddr, timeout)
	if err != nil {
		return nil, err
	}
	session.rpcConn = rpc.NewClient(conn)
	return session.rpcConn, nil
}

func (s *ChatServer) resetClientConn(session *clientSession, failed *rpc.Client) {
	session.rpcMu.Lock()
	defer session.rpcMu.Unlock()

	if session.rpcConn == failed && session.rpcConn != nil {
		_ = session.rpcConn.Close()
		session.rpcConn = nil
	}
}
