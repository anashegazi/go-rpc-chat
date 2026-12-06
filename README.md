# Concurrent Go RPC Chat Room

A concurrent multi-client terminal chat application written in Go using the standard library **`net/rpc`** package with a **Server Push (RPC Callback)** communication architecture.

## Architecture & Communication Approach

This project uses the **Server Push** approach over Go `net/rpc`:

- **Central Server (`cmd/server`)**:
  - Exposes the `ChatServer` RPC service (`Join`, `SendMessage`, `ListUsers`, `Leave`).
  - Stores connected clients in a concurrency-safe registry guarded by `sync.RWMutex`.
  - Assigns each client a buffered outbound event channel and a dedicated delivery goroutine so slow or failing clients never block other users.
  - Runs a background heartbeat goroutine (`ChatClient.Ping`) to detect unexpected client disconnections automatically.
- **Clients (`cmd/client`)**:
  - Run as separate OS processes.
  - Each client starts its own local `net/rpc` callback server (`ChatClient.Deliver`, `ChatClient.Ping`) on an ephemeral localhost port (`127.0.0.1:0`) and registers that callback address with the central server on `Join`.
  - Incoming messages and join/leave notifications are pushed in real time and displayed automatically in the terminal.

## Project Structure

```text
go-rpc-chat/
├── cmd/
│   ├── server/
│   │   └── main.go          # Central RPC chat server entry point
│   └── client/
│       └── main.go          # Terminal RPC chat client entry point
├── internal/
│   └── server/
│       ├── chat_server.go      # Concurrency-safe ChatServer & Server Push logic
│       └── chat_server_test.go # Unit & concurrency tests
├── shared/
│   └── types.go             # Shared RPC request, reply, and event structs
├── go.mod
└── README.md
```

## Features & Constraints Handled

- **Unique Usernames**: Case-insensitive duplicate username validation; clients can immediately retry with another username.
- **Broadcast Excluding Sender**: Messages are pushed to all other connected clients without echoing back to the sender.
- **Join / Leave Notifications**: All other connected clients are notified automatically whenever a user joins, leaves, or disconnects unexpectedly.
- **List Online Users**: Clients can type `/users` to list all currently connected users.
- **Unexpected Disconnections**: Detected both on failed message delivery and via periodic `Ping` heartbeats; dead sessions are cleaned up and remaining users are notified.
- **Clean Shutdown (`Ctrl+C`)**:
  - Pressing `Ctrl+C` (or typing `/exit` / `/quit`) in a client invokes `ChatServer.Leave` cleanly before exiting.
  - Pressing `Ctrl+C` in the server notifies all connected clients of shutdown and closes resources cleanly.

## Running the Application

### Prerequisites
- Go 1.22 or later

### 1. Start the Server (Terminal 1)
```bash
go run ./cmd/server
```
*(Optional custom address: `go run ./cmd/server -addr 127.0.0.1:1234`)*

### 2. Start Multiple Clients (Terminals 2, 3, 4...)
```bash
go run ./cmd/client
```
*(Optional flags: `go run ./cmd/client -server 127.0.0.1:1234 -user Alice`)*

### Client Commands
- Type any text and press **Enter** to broadcast a message.
- `/users` — display all currently connected users.
- `/help` — show available commands.
- `/exit` or `/quit` (or **`Ctrl+C`**) — disconnect cleanly.

## Running Tests

```bash
go test -v -race ./...
```
