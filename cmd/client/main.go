package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/rpc"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"go-rpc-chat/shared"
)

// ClientCallback exposes RPC methods invoked by the server to push events and health checks.
type ClientCallback struct {
	onEvent func(shared.ChatEvent)
}

// Deliver receives pushed chat messages and system notifications from the server.
func (c *ClientCallback) Deliver(event shared.ChatEvent, reply *shared.AckReply) error {
	if c.onEvent != nil {
		c.onEvent(event)
	}
	reply.OK = true
	return nil
}

// Ping responds to server heartbeats to confirm the client is still alive.
func (c *ClientCallback) Ping(_ shared.PingRequest, reply *shared.AckReply) error {
	reply.OK = true
	return nil
}

type chatClientApp struct {
	serverAddr   string
	callbackAddr string

	rpcClient  *rpc.Client
	cbListener net.Listener

	mu       sync.Mutex
	username string
	joined   bool

	printMu   sync.Mutex
	exitOnce  sync.Once
	exitingCh chan struct{}
}

func main() {
	serverAddr := flag.String("server", "127.0.0.1:1234", "Address of the RPC chat server")
	callbackAddr := flag.String("callback", "127.0.0.1:0", "Local address for the client RPC callback listener")
	initialUser := flag.String("user", "", "Optional initial username")
	flag.Parse()

	app := &chatClientApp{
		serverAddr: *serverAddr,
		exitingCh:  make(chan struct{}),
	}

	if err := app.startCallbackServer(*callbackAddr); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to start local RPC callback listener: %v\n", err)
		os.Exit(1)
	}

	conn, err := net.DialTimeout("tcp", app.serverAddr, 5*time.Second)
	if err != nil {
		_ = app.cbListener.Close()
		fmt.Fprintf(os.Stderr, "Failed to connect to chat server at %s: %v\n", app.serverAddr, err)
		os.Exit(1)
	}
	app.rpcClient = rpc.NewClient(conn)

	// Handle Ctrl+C / SIGTERM cleanly at any point.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		app.printLine("\nInterrupt received. Disconnecting...")
		app.shutdownAndExit(0, true)
	}()

	reader := bufio.NewScanner(os.Stdin)

	// Join loop (handles empty and duplicate usernames gracefully).
	joinReply, err := app.joinChat(reader, strings.TrimSpace(*initialUser))
	if err != nil {
		app.shutdownAndExit(1, false)
	}

	app.printBanner(joinReply)
	app.printPrompt()

	for reader.Scan() {
		line := strings.TrimSpace(reader.Text())
		if line == "" {
			app.printPrompt()
			continue
		}

		switch strings.ToLower(line) {
		case "/exit", "/quit":
			app.shutdownAndExit(0, true)
			return
		case "/users":
			app.handleListUsers()
			app.printPrompt()
		case "/help":
			app.printHelp()
			app.printPrompt()
		default:
			if strings.HasPrefix(line, "/") {
				app.printLine(fmt.Sprintf("Unknown command %q. Type /help for available commands.", line))
				app.printPrompt()
				continue
			}
			if err := app.sendMessage(line); err != nil {
				app.printLine(fmt.Sprintf("Failed to send message (%v). Connection to server lost.", err))
				app.shutdownAndExit(1, false)
				return
			}
			app.printPrompt()
		}
	}

	if err := reader.Err(); err != nil {
		app.printLine(fmt.Sprintf("Input error: %v", err))
	}
	app.shutdownAndExit(0, true)
}

func (a *chatClientApp) startCallbackServer(listenAddr string) error {
	cbRPC := rpc.NewServer()
	callback := &ClientCallback{
		onEvent: a.handleServerEvent,
	}
	if err := cbRPC.RegisterName(shared.ClientServiceName, callback); err != nil {
		return err
	}

	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return err
	}
	a.cbListener = ln
	a.callbackAddr = ln.Addr().String()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					return
				}
				continue
			}
			go cbRPC.ServeConn(conn)
		}
	}()

	return nil
}

func (a *chatClientApp) joinChat(scanner *bufio.Scanner, candidate string) (shared.JoinReply, error) {
	var reply shared.JoinReply

	for {
		if candidate == "" {
			a.printMu.Lock()
			fmt.Print("Enter a unique username: ")
			a.printMu.Unlock()

			if !scanner.Scan() {
				return reply, errors.New("input closed before joining")
			}
			candidate = strings.TrimSpace(scanner.Text())
		}

		if candidate == "" {
			a.printLine("Username cannot be empty. Please try again.")
			continue
		}

		req := shared.JoinRequest{
			Username:     candidate,
			CallbackAddr: a.callbackAddr,
		}
		reply = shared.JoinReply{}
		err := a.rpcClient.Call(shared.ServerServiceName+".Join", req, &reply)
		if err != nil {
			a.printLine(fmt.Sprintf("Could not join: %v", err))
			candidate = ""
			continue
		}

		a.mu.Lock()
		a.username = candidate
		a.joined = true
		a.mu.Unlock()
		return reply, nil
	}
}

func (a *chatClientApp) handleServerEvent(event shared.ChatEvent) {
	ts := event.Timestamp.Format("15:04:05")

	switch event.Type {
	case shared.EventMessage:
		a.printIncoming(fmt.Sprintf("[%s] %s: %s", ts, event.Sender, event.Content))
	case shared.EventJoin, shared.EventLeave:
		a.printIncoming(fmt.Sprintf("[%s] *** %s ***", ts, event.Content))
	case shared.EventShutdown:
		a.printMu.Lock()
		fmt.Printf("\r[%s] *** %s ***\n", ts, event.Content)
		a.printMu.Unlock()
		// Return RPC acknowledgement first, then exit cleanly.
		go func() {
			time.Sleep(100 * time.Millisecond)
			a.shutdownAndExit(0, false)
		}()
	default:
		a.printIncoming(fmt.Sprintf("[%s] %s", ts, event.Content))
	}
}

func (a *chatClientApp) sendMessage(text string) error {
	a.mu.Lock()
	username := a.username
	a.mu.Unlock()

	req := shared.SendMessageRequest{
		Username: username,
		Text:     text,
	}
	var reply shared.AckReply
	return a.callServerWithTimeout(shared.ServerServiceName+".SendMessage", req, &reply, 3*time.Second)
}

func (a *chatClientApp) handleListUsers() {
	a.mu.Lock()
	username := a.username
	a.mu.Unlock()

	var reply shared.ListUsersReply
	err := a.callServerWithTimeout(shared.ServerServiceName+".ListUsers", shared.ListUsersRequest{Username: username}, &reply, 3*time.Second)
	if err != nil {
		a.printLine(fmt.Sprintf("Could not fetch user list: %v", err))
		return
	}

	a.printLine(fmt.Sprintf("Connected users (%d): %s", len(reply.Users), strings.Join(reply.Users, ", ")))
}

func (a *chatClientApp) callServerWithTimeout(method string, args any, reply any, timeout time.Duration) error {
	call := a.rpcClient.Go(method, args, reply, make(chan *rpc.Call, 1))
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-timer.C:
		return errors.New("RPC request timed out")
	case done := <-call.Done:
		return done.Error
	}
}

func (a *chatClientApp) shutdownAndExit(code int, notifyServer bool) {
	a.exitOnce.Do(func() {
		close(a.exitingCh)

		a.mu.Lock()
		joined := a.joined
		username := a.username
		a.joined = false
		a.mu.Unlock()

		if notifyServer && joined && a.rpcClient != nil {
			var ack shared.AckReply
			_ = a.callServerWithTimeout(shared.ServerServiceName+".Leave", shared.LeaveRequest{Username: username}, &ack, 2*time.Second)
		}

		if a.cbListener != nil {
			_ = a.cbListener.Close()
		}
		if a.rpcClient != nil {
			_ = a.rpcClient.Close()
		}

		if notifyServer && joined {
			a.printLine("Disconnected from chat server. Goodbye!")
		}

		os.Exit(code)
	})
}

func (a *chatClientApp) printBanner(reply shared.JoinReply) {
	a.printMu.Lock()
	defer a.printMu.Unlock()

	fmt.Println("========================================")
	fmt.Println(reply.Message)
	fmt.Printf("Online users (%d): %s\n", len(reply.OnlineUsers), strings.Join(reply.OnlineUsers, ", "))
	fmt.Println("Commands: /users | /help | /exit (or Ctrl+C)")
	fmt.Println("========================================")
}

func (a *chatClientApp) printHelp() {
	a.printMu.Lock()
	defer a.printMu.Unlock()

	fmt.Println("Available commands:")
	fmt.Println("  /users  - List all connected users")
	fmt.Println("  /help   - Show this help message")
	fmt.Println("  /exit   - Disconnect cleanly (or press Ctrl+C)")
}

func (a *chatClientApp) printLine(msg string) {
	a.printMu.Lock()
	defer a.printMu.Unlock()
	fmt.Println(msg)
}

func (a *chatClientApp) printPrompt() {
	a.printMu.Lock()
	defer a.printMu.Unlock()
	fmt.Print("> ")
}

func (a *chatClientApp) printIncoming(msg string) {
	a.printMu.Lock()
	defer a.printMu.Unlock()
	// Overwrite the 2-char "> " prompt cleanly across all terminals (Windows cmd/PowerShell/Unix).
	fmt.Printf("\r%s\n> ", msg)
}
