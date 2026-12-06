package main

import (
	"errors"
	"flag"
	"log"
	"net"
	"net/rpc"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"go-rpc-chat/internal/server"
	"go-rpc-chat/shared"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:1234", "TCP address for the RPC chat server to listen on")
	flag.Parse()

	log.SetFlags(log.Ltime)

	chatServer := server.NewChatServer()

	rpcServer := rpc.NewServer()
	if err := rpcServer.RegisterName(shared.ServerServiceName, chatServer); err != nil {
		log.Fatalf("[SERVER] Failed to register RPC service: %v", err)
	}

	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("[SERVER] Failed to listen on %s: %v", *addr, err)
	}
	log.Printf("[SERVER] Concurrent RPC Chat Server listening on %s", listener.Addr().String())
	log.Printf("[SERVER] Press Ctrl+C to shut down cleanly.")

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	var acceptWG sync.WaitGroup
	doneAccept := make(chan struct{})

	go func() {
		defer close(doneAccept)
		for {
			conn, err := listener.Accept()
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					return
				}
				log.Printf("[SERVER] Accept error: %v", err)
				continue
			}

			acceptWG.Add(1)
			go func(c net.Conn) {
				defer acceptWG.Done()
				rpcServer.ServeConn(c)
			}(conn)
		}
	}()

	<-sigCh
	log.Printf("[SERVER] Shutdown signal received. Notifying connected clients...")

	_ = listener.Close()
	chatServer.Shutdown()
	<-doneAccept

	log.Printf("[SERVER] Clean shutdown complete.")
}
