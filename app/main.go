package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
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


func readLine(reader *bufio.Reader) (string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r"), nil
}

// parseCommand reads one RESP Array of Bulk Strings, e.g.:
// *2\r\n$4\r\nECHO\r\n$3\r\nhey\r\n -> []string{"ECHO", "hey"}
func parseCommand(reader *bufio.Reader) ([]string, error) {
	header, err := readLine(reader)
	if err != nil {
		return nil, err
	}
	if header == "" {
		return nil, fmt.Errorf("empty command header")
	}

	// Inline fallback for plain text like "PING\r\n"
	if header[0] != '*' {
		return strings.Fields(header), nil
	}

	argCount, err := strconv.Atoi(header[1:])
	if err != nil || argCount < 0 {
		return nil, fmt.Errorf("invalid array length: %q", header)
	}

	args := make([]string, argCount)
	for i := 0; i < argCount; i++ {
		bulkHeader, err := readLine(reader)
		if err != nil {
			return nil, err
		}
		if len(bulkHeader) < 2 || bulkHeader[0] != '$' {
			return nil, fmt.Errorf("expected bulk string, got %q", bulkHeader)
		}

		byteLen, err := strconv.Atoi(bulkHeader[1:])
		if err != nil || byteLen < 0 {
			return nil, fmt.Errorf("invalid bulk string length: %q", bulkHeader)
		}

		buf := make([]byte, byteLen)
		if _, err := io.ReadFull(reader, buf); err != nil {
			return nil, err
		}

		// Consume trailing \r\n after bulk string payload
		crlf := make([]byte, 2)
		if _, err := io.ReadFull(reader, crlf); err != nil {
			return nil, err
		}

		args[i] = string(buf)
	}

	return args, nil
}

func handleConnection(conn net.Conn) {
	defer conn.Close()

reader := bufio.NewReader(conn)
	for {
		args, err := parseCommand(reader)
		if err != nil {
			if err == io.EOF {
				break
			}
			fmt.Println("Parse error:", err)
			os.Exit(1)
		}
		if len(args) == 0 {
			continue
		}

		cmd := strings.ToUpper(args[0])
		switch cmd {
		case "PING":
			_, _ = conn.Write([]byte("+PONG\r\n"))
		case "ECHO":
			if len(args) >= 2 {
				msg := args[1]
				resp := fmt.Sprintf("$%d\r\n%s\r\n", len(msg), msg)
				_, _ = conn.Write([]byte(resp))
			}
		}
	}
}
