package main

import (
	"fmt"
	"net"
)

func main() {
	// 1. Start listening on TCP port 6379
	listener, err := net.Listen("tcp", "0.0.0.0:6379")
	if err != nil {
		fmt.Println("Failed to bind to port 6379:", err)
		return
	}
	defer listener.Close()

	// 2. Loop forever to accept client connections
	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("Accept error:", err)
			continue
		}

		// 3. Handle each client in its own goroutine
		go handleConnection(conn)
	}
}

func handleConnection(conn net.Conn) {
	defer conn.Close()

    _, _ = conn.Write([]byte("+PONG\r\n"))
}
