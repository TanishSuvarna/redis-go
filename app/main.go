package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
)

type Store struct {
	mu   sync.RWMutex
	data map[string]string
}

func (s *Store) Set(key, val string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = val
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	val, ok := s.data[key]
	return val, ok
}

func readLine(reader *bufio.Reader) (string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(line, "\r\n"), nil
}

func parseCommand(reader *bufio.Reader) ([]string, error) {
	header, err := readLine(reader)
	if err != nil {
		return nil, err
	}
	if header == "" {
		return nil, fmt.Errorf("empty command header")
	}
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

		crlf := make([]byte, 2)
		if _, err := io.ReadFull(reader, crlf); err != nil {
			return nil, err
		}

		args[i] = string(buf)
	}

	return args, nil
}

func handleClient(conn net.Conn, store *Store) {
	defer conn.Close()
	reader := bufio.NewReader(conn)

	for {
		args, err := parseCommand(reader)
		if err != nil {
			if err == io.EOF {
				return
			}
			fmt.Println("Parse error:", err)
			return
		}
		if len(args) == 0 {
			continue
		}

		switch strings.ToUpper(args[0]) {
		case "PING":
			_, _ = conn.Write([]byte("+PONG\r\n"))
		case "ECHO":
			if len(args) >= 2 {
				msg := args[1]
				_, _ = conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(msg), msg)))
			}
		case "SET":
			if len(args) >= 3 {
				store.Set(args[1], args[2])
				_, _ = conn.Write([]byte("+OK\r\n"))
			}
		case "GET":
			if len(args) >= 2 {
				val, ok := store.Get(args[1])
				if !ok {
					_, _ = conn.Write([]byte("$-1\r\n"))
				} else {
					_, _ = conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)))
				}
			}
		}
	}
}

func main() {
	l, err := net.Listen("tcp", "0.0.0.0:6379")
	if err != nil {
		fmt.Println("Failed to bind to port 6379")
		os.Exit(1)
	}
	defer l.Close()

	store := &Store{
		data: make(map[string]string),
	}

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("Error accepting connection:", err)
			continue
		}
		go handleClient(conn, store)
	}
}