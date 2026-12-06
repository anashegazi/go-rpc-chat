package shared

import "time"

const (
	ServerServiceName = "ChatServer"
	ClientServiceName = "ChatClient"

	EventMessage  = "message"
	EventJoin     = "join"
	EventLeave    = "leave"
	EventShutdown = "shutdown"
)

// JoinRequest is sent by a client to register with the chat server.
type JoinRequest struct {
	Username     string
	CallbackAddr string
}

// JoinReply is returned when a client successfully joins the chat room.
type JoinReply struct {
	Message     string
	OnlineUsers []string
}

// SendMessageRequest carries a chat message from a connected client.
type SendMessageRequest struct {
	Username string
	Text     string
}

// ListUsersRequest asks the server for all currently connected users.
type ListUsersRequest struct {
	Username string
}

// ListUsersReply contains the sorted list of online usernames.
type ListUsersReply struct {
	Users []string
}

// LeaveRequest notifies the server that a client is disconnecting cleanly.
type LeaveRequest struct {
	Username string
}

// PingRequest is used by the server to check whether a client is still reachable.
type PingRequest struct {
	Timestamp time.Time
}

// AckReply is a generic acknowledgement response for RPC methods.
type AckReply struct {
	OK bool
}

// ChatEvent is pushed from the server to clients via callback RPC.
type ChatEvent struct {
	Type      string
	Sender    string
	Content   string
	Timestamp time.Time
}
