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
	"time"
)

type entry struct {
	val       string
	expiresAt time.Time // zero value means no expiration
}

type Store struct {
	mu   sync.RWMutex
	data map[string]entry
}

// Set stores key=val with an optional ttl (0 means no expiration).
func (s *Store) Set(key, val string, ttl time.Duration) {
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = time.Now().Add(ttl)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = entry{
		val:       val,
		expiresAt: expiresAt,
	}
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	item, ok := s.data[key]
	if !ok {
		return "", false
	}

	// Lazy expiration check: treat expired keys as missing
	if !item.expiresAt.IsZero() && time.Now().After(item.expiresAt) {
		return "", false
	}

	return item.val, true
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

// parseSetTTL parses optional EX <seconds> or PX <milliseconds> from SET args.
func parseSetTTL(args []string) (time.Duration, error) {
	var ttl time.Duration

	// args[0] = SET, args[1] = key, args[2] = value; options start at index 3
	for i := 3; i < len(args); i++ {
		opt := strings.ToUpper(args[i])
		switch opt {
		case "EX":
			if i+1 >= len(args) {
				return 0, fmt.Errorf("syntax error")
			}
			sec, err := strconv.Atoi(args[i+1])
			if err != nil || sec <= 0 {
				return 0, fmt.Errorf("invalid expire time in SET command")
			}
			ttl = time.Duration(sec) * time.Second
			i++ // skip the numeric argument we just consumed

		case "PX":
			if i+1 >= len(args) {
				return 0, fmt.Errorf("syntax error")
			}
			ms, err := strconv.Atoi(args[i+1])
			if err != nil || ms <= 0 {
				return 0, fmt.Errorf("invalid expire time in SET command")
			}
			ttl = time.Duration(ms) * time.Millisecond
			i++ // skip the numeric argument we just consumed

		default:
			return 0, fmt.Errorf("syntax error")
		}
	}

	return ttl, nil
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
			if len(args) < 3 {
				_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'set' command\r\n"))
				continue
			}
			ttl, err := parseSetTTL(args)
			if err != nil {
				_, _ = conn.Write([]byte(fmt.Sprintf("-ERR %s\r\n", err.Error())))
				continue
			}
			store.Set(args[1], args[2], ttl)
			_, _ = conn.Write([]byte("+OK\r\n"))

		case "GET":
			if len(args) < 2 {
				_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'get' command\r\n"))
				continue
			}
			val, ok := store.Get(args[1])
			if !ok {
				_, _ = conn.Write([]byte("$-1\r\n"))
			} else {
				_, _ = conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)))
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
		data: make(map[string]entry),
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