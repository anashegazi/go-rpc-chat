package server

import (
	"io"
	"log"
	"net"
	"net/rpc"
	"sync"
	"testing"
	"time"

	"go-rpc-chat/shared"
)

type mockCallbackClient struct {
	addr     string
	listener net.Listener
	events   chan shared.ChatEvent
}

type mockCallbackService struct {
	events chan shared.ChatEvent
}

func (m *mockCallbackService) Deliver(event shared.ChatEvent, reply *shared.AckReply) error {
	m.events <- event
	reply.OK = true
	return nil
}

func (m *mockCallbackService) Ping(_ shared.PingRequest, reply *shared.AckReply) error {
	reply.OK = true
	return nil
}

func startMockCallback(t *testing.T) *mockCallbackClient {
	t.Helper()

	events := make(chan shared.ChatEvent, 64)
	rpcSrv := rpc.NewServer()
	if err := rpcSrv.RegisterName(shared.ClientServiceName, &mockCallbackService{events: events}); err != nil {
		t.Fatalf("register mock callback: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock callback: %v", err)
	}

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go rpcSrv.ServeConn(conn)
		}
	}()

	return &mockCallbackClient{
		addr:     ln.Addr().String(),
		listener: ln,
		events:   events,
	}
}

func (m *mockCallbackClient) close() {
	_ = m.listener.Close()
}

func waitEvent(t *testing.T, ch <-chan shared.ChatEvent, timeout time.Duration) shared.ChatEvent {
	t.Helper()
	select {
	case ev := <-ch:
		return ev
	case <-time.After(timeout):
		t.Fatal("timed out waiting for chat event")
		return shared.ChatEvent{}
	}
}

func TestChatServerLifecycleAndBroadcast(t *testing.T) {
	srv := NewChatServer(
		WithHeartbeatInterval(200*time.Millisecond),
		WithCallTimeout(500*time.Millisecond),
		WithLogger(log.New(io.Discard, "", 0)),
	)
	defer srv.Shutdown()

	alice := startMockCallback(t)
	defer alice.close()
	bob := startMockCallback(t)
	defer bob.close()

	// Alice joins.
	var joinReply shared.JoinReply
	if err := srv.Join(shared.JoinRequest{Username: "Alice", CallbackAddr: alice.addr}, &joinReply); err != nil {
		t.Fatalf("Alice join failed: %v", err)
	}

	// Duplicate username (case-insensitive) must be rejected.
	if err := srv.Join(shared.JoinRequest{Username: "alice", CallbackAddr: bob.addr}, &joinReply); err == nil {
		t.Fatal("expected duplicate username error, got nil")
	}

	// Bob joins; Alice should receive join notification, Bob should not.
	if err := srv.Join(shared.JoinRequest{Username: "Bob", CallbackAddr: bob.addr}, &joinReply); err != nil {
		t.Fatalf("Bob join failed: %v", err)
	}
	ev := waitEvent(t, alice.events, time.Second)
	if ev.Type != shared.EventJoin || ev.Sender != "Bob" {
		t.Fatalf("unexpected join event for Alice: %+v", ev)
	}

	// List users returns both Alice and Bob.
	var listReply shared.ListUsersReply
	if err := srv.ListUsers(shared.ListUsersRequest{Username: "Alice"}, &listReply); err != nil {
		t.Fatalf("ListUsers failed: %v", err)
	}
	if len(listReply.Users) != 2 || listReply.Users[0] != "Alice" || listReply.Users[1] != "Bob" {
		t.Fatalf("unexpected users list: %v", listReply.Users)
	}

	// Alice sends a message; Bob receives it, Alice does not.
	var ack shared.AckReply
	if err := srv.SendMessage(shared.SendMessageRequest{Username: "Alice", Text: "Hello Bob!"}, &ack); err != nil {
		t.Fatalf("SendMessage failed: %v", err)
	}
	ev = waitEvent(t, bob.events, time.Second)
	if ev.Type != shared.EventMessage || ev.Sender != "Alice" || ev.Content != "Hello Bob!" {
		t.Fatalf("unexpected message event for Bob: %+v", ev)
	}
	select {
	case extra := <-alice.events:
		t.Fatalf("sender Alice should not receive own message, got: %+v", extra)
	case <-time.After(100 * time.Millisecond):
	}

	// Bob leaves cleanly; Alice is notified.
	if err := srv.Leave(shared.LeaveRequest{Username: "Bob"}, &ack); err != nil {
		t.Fatalf("Leave failed: %v", err)
	}
	ev = waitEvent(t, alice.events, time.Second)
	if ev.Type != shared.EventLeave || ev.Sender != "Bob" {
		t.Fatalf("unexpected leave event for Alice: %+v", ev)
	}
}

func TestUnexpectedDisconnectDetectedByHeartbeat(t *testing.T) {
	srv := NewChatServer(
		WithHeartbeatInterval(150*time.Millisecond),
		WithCallTimeout(300*time.Millisecond),
		WithLogger(log.New(io.Discard, "", 0)),
	)
	defer srv.Shutdown()

	alice := startMockCallback(t)
	defer alice.close()
	charlie := startMockCallback(t)

	var joinReply shared.JoinReply
	if err := srv.Join(shared.JoinRequest{Username: "Alice", CallbackAddr: alice.addr}, &joinReply); err != nil {
		t.Fatalf("Alice join failed: %v", err)
	}
	if err := srv.Join(shared.JoinRequest{Username: "Charlie", CallbackAddr: charlie.addr}, &joinReply); err != nil {
		t.Fatalf("Charlie join failed: %v", err)
	}
	_ = waitEvent(t, alice.events, time.Second) // Consume Charlie join event.

	// Simulate abrupt crash of Charlie without calling Leave.
	charlie.close()

	ev := waitEvent(t, alice.events, 2*time.Second)
	if ev.Type != shared.EventLeave || ev.Sender != "Charlie" {
		t.Fatalf("expected unexpected disconnect notification for Charlie, got: %+v", ev)
	}

	var listReply shared.ListUsersReply
	_ = srv.ListUsers(shared.ListUsersRequest{}, &listReply)
	if len(listReply.Users) != 1 || listReply.Users[0] != "Alice" {
		t.Fatalf("expected only Alice to remain online, got: %v", listReply.Users)
	}
}

func TestConcurrentMessagingSafety(t *testing.T) {
	srv := NewChatServer(
		WithHeartbeatInterval(time.Second),
		WithCallTimeout(time.Second),
		WithLogger(log.New(io.Discard, "", 0)),
	)
	defer srv.Shutdown()

	const numClients = 5
	const msgsPerClient = 5

	clients := make([]*mockCallbackClient, numClients)
	names := []string{"User1", "User2", "User3", "User4", "User5"}

	for i := 0; i < numClients; i++ {
		clients[i] = startMockCallback(t)
		defer clients[i].close()

		var reply shared.JoinReply
		if err := srv.Join(shared.JoinRequest{Username: names[i], CallbackAddr: clients[i].addr}, &reply); err != nil {
			t.Fatalf("join %s failed: %v", names[i], err)
		}
	}

	var wg sync.WaitGroup
	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			for m := 0; m < msgsPerClient; m++ {
				var ack shared.AckReply
				if err := srv.SendMessage(shared.SendMessageRequest{Username: name, Text: "ping"}, &ack); err != nil {
					t.Errorf("SendMessage from %s failed: %v", name, err)
				}
			}
		}(names[i])
	}
	wg.Wait()

	// Drain at least the expected messages for User5 (joined last, so receives all messages from the other 4 users).
	received := 0
	timeout := time.After(3 * time.Second)
	expected := (numClients - 1) * msgsPerClient
	for received < expected {
		select {
		case ev := <-clients[numClients-1].events:
			if ev.Type == shared.EventMessage {
				received++
			}
		case <-timeout:
			t.Fatalf("expected %d messages for %s, got %d", expected, names[numClients-1], received)
		}
	}
}
