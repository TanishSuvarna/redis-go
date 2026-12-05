package main

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

type cmdKind int

const (
	cmdSet cmdKind = iota
	cmdGet
	cmdRPush
	cmdLRange
	cmdLPush
	cmdLLen
	cmdLPop
	cmdBLPop
	cmdBLPopTimeout
)
type entry struct {
	val       string
	expiresAt time.Time
}

type reply struct {
	val string
	length int
	values []string
	ok  bool
}

type command struct {
	kind  cmdKind
	key   string
	val   string
	values   []string
	keys []string
	start  int
    stop   int
    count  int
	ttl   time.Duration
	reply chan reply
}

type Store struct {
	cmds chan command
}

func NewStore(cleanupInterval time.Duration) *Store {
	s := &Store{
		cmds: make(chan command),
	}
	go s.loop(cleanupInterval)
	return s
}

func (s *Store) loop(cleanupInterval time.Duration) {
	data := make(map[string]entry)
	lists := make(map[string][]string)
	var blocked []command
	ticker := time.NewTicker(cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case cmd := <-s.cmds:
			switch cmd.kind {
			case cmdSet:
				var expiresAt time.Time
				if cmd.ttl > 0 {
					expiresAt = time.Now().Add(cmd.ttl)
				}
				data[cmd.key] = entry{
					val:       cmd.val,
					expiresAt: expiresAt,
				}
				cmd.reply <- reply{ok: true}

			case cmdGet:
				item, ok := data[cmd.key]
				if !ok {
					cmd.reply <- reply{ok: false}
					continue
				}
				if !item.expiresAt.IsZero() && time.Now().After(item.expiresAt) {
					delete(data, cmd.key)
					cmd.reply <- reply{ok: false}
					continue
				}
				cmd.reply <- reply{val: item.val, ok: true}
			case cmdRPush:
				lists[cmd.key] = append(lists[cmd.key], cmd.values...)
				cmd.reply <- reply{length: len(lists[cmd.key])}
				blocked = serveBlockedListPops(lists, cmd.key, blocked)
            case cmdLRange:
                list, ok := lists[cmd.key]
                if !ok || len(list) == 0 {
                    cmd.reply <- reply{values: []string{}}
                    continue
                }

                n := len(list)
                start, stop := cmd.start, cmd.stop

                if start < 0 {
                    start = n + start
                }
                if stop < 0 {
                    stop = n + stop
                }

                if start < 0 {
                    start = 0
                }
                if stop >= n {
                    stop = n - 1
                }
                if start >= n || start > stop {
                    cmd.reply <- reply{values: []string{}}
                    continue
                }
                res := make([]string, stop-start+1)
                copy(res, list[start:stop+1])
                cmd.reply <- reply{values: res}
			case cmdLPush:
				prefix := make([]string, len(cmd.values))
				for i, value := range cmd.values {
					prefix[len(cmd.values)-1-i] = value
				}
				lists[cmd.key] = append(prefix, lists[cmd.key]...)
				cmd.reply <- reply{length: len(lists[cmd.key])}
				blocked = serveBlockedListPops(lists, cmd.key, blocked)

            case cmdLLen:
            	cmd.reply <- reply{length: len(lists[cmd.key])}

            case cmdLPop:
            	list, ok := lists[cmd.key]
            	if !ok || len(list) == 0 || cmd.count <= 0 {
            		cmd.reply <- reply{values: []string{}, ok: false}
            		continue
            	}

            	popCount := cmd.count
            	if popCount > len(list) {
            		popCount = len(list)
            	}

            	popped := make([]string, popCount)
            	copy(popped, list[:popCount])

            	remaining := list[popCount:]
            	if len(remaining) == 0 {
            		delete(lists, cmd.key)
            	} else {
            		lists[cmd.key] = remaining
            	}

            	cmd.reply <- reply{values: popped, ok: true}
			case cmdBLPop:
				// Try each key in the order the client supplied it.
				index := slices.IndexFunc(cmd.keys, func(key string) bool {
					return len(lists[key]) > 0
				})
				if index >= 0 {
					cmd.reply <- popListHead(lists, cmd.keys[index])
					continue
				}
				// Register inside the store loop so a push cannot slip between
				// checking the lists and adding this client to the wait queue.
				blocked = append(blocked, cmd)
			case cmdBLPopTimeout:
				// Each request has its own reply channel. A push may already
				// have removed this request and sent a result.
				index := slices.IndexFunc(blocked, func(waiter command) bool {
					return waiter.reply == cmd.reply
				})
				if index >= 0 {
					blocked = slices.Delete(blocked, index, index+1)
					cmd.reply <- reply{}
				}
			}
		case <-ticker.C:
			now := time.Now()
			for k, item := range data {
				if !item.expiresAt.IsZero() && now.After(item.expiresAt) {
					delete(data, k)
				}
			}
		}
	}
}

// Push commands call this after replying with the list length. Serve matching
// BLPOP clients in arrival order and return the requests still waiting.
func serveBlockedListPops(lists map[string][]string, key string, blocked []command) []command {
	return slices.DeleteFunc(blocked, func(waiter command) bool {
		if len(lists[key]) == 0 || !slices.Contains(waiter.keys, key) {
			return false
		}
		waiter.reply <- popListHead(lists, key)
		return true
	})
}

func popListHead(lists map[string][]string, key string) reply {
	list := lists[key]
	value := list[0]
	if len(list) == 1 {
		delete(lists, key)
	} else {
		list[0] = ""
		lists[key] = list[1:]
	}
	return reply{values: []string{key, value}}
}

func (s *Store) BLPop(keys []string, timeout time.Duration) []string {
	result := make(chan reply, 1)
	s.cmds <- command{kind: cmdBLPop, keys: keys, reply: result}
	if timeout == 0 {
		return (<-result).values
	}

	// Only this client's handler waits on the timer. The store keeps serving
	// other clients and decides which event resolves the waiting request.
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case r := <-result:
		return r.values
	case <-timer.C:
		s.cmds <- command{kind: cmdBLPopTimeout, reply: result}
	}
	return (<-result).values
}

func (s *Store) Set(key, val string, ttl time.Duration) {
	ch := make(chan reply, 1)
	s.cmds <- command{
		kind:  cmdSet,
		key:   key,
		val:   val,
		ttl:   ttl,
		reply: ch,
	}
	<-ch
}

func (s *Store) Get(key string) (string, bool) {
	ch := make(chan reply, 1)
	s.cmds <- command{
		kind:  cmdGet,
		key:   key,
		reply: ch,
	}
	r := <-ch
	return r.val, r.ok
}
func (s *Store) RPush(key string, values ...string) int {
	ch := make(chan reply, 1)
	s.cmds <- command{
		kind:   cmdRPush,
		key:    key,
		values: values,
		reply:  ch,
	}
	r := <-ch
	return r.length
}

func (s *Store) LRange(key string, start int, stop int) []string {
	ch := make(chan reply, 1)
	s.cmds <- command{
		kind:  cmdLRange,
		key:   key,
		start: start,
		stop:  stop,
		reply: ch,
	}
	r := <-ch
	return r.values
}


func (s *Store) LPush(key string, values ...string) int {
	ch := make(chan reply, 1)
	s.cmds <- command{
		kind:   cmdLPush,
		key:    key,
		values: values,
		reply:  ch,
	}
	r := <-ch
	return r.length
}

func (s *Store) LLen(key string) int {
	ch := make(chan reply, 1)
	s.cmds <- command{
		kind:  cmdLLen,
		key:   key,
		reply: ch,
	}
	r := <-ch
	return r.length
}

func (s *Store) LPop(key string, count int) ([]string, bool) {
	ch := make(chan reply, 1)
	s.cmds <- command{
		kind:  cmdLPop,
		key:   key,
		count: count,
		reply: ch,
	}
	r := <-ch
	return r.values, r.ok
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

func parseSetTTL(args []string) (time.Duration, error) {
	var ttl time.Duration

	for i := 3; i < len(args); i++ {
		switch strings.ToUpper(args[i]) {
		case "EX":
			if i+1 >= len(args) {
				return 0, fmt.Errorf("syntax error")
			}
			sec, err := strconv.Atoi(args[i+1])
			if err != nil || sec <= 0 {
				return 0, fmt.Errorf("invalid expire time in SET command")
			}
			ttl = time.Duration(sec) * time.Second
			i++

		case "PX":
			if i+1 >= len(args) {
				return 0, fmt.Errorf("syntax error")
			}
			ms, err := strconv.Atoi(args[i+1])
			if err != nil || ms <= 0 {
				return 0, fmt.Errorf("invalid expire time in SET command")
			}
			ttl = time.Duration(ms) * time.Millisecond
			i++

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
        case "RPUSH":
        	if len(args) < 3 {
        		_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'rpush' command\r\n"))
        		continue
        	}
        	length := store.RPush(args[1], args[2:]...)
        	_, _ = conn.Write([]byte(fmt.Sprintf(":%d\r\n", length)))
	    case "LRANGE":
        	if len(args) < 4 {
        		_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'lrange' command\r\n"))
        		continue
        	}
        	start, err1 := strconv.Atoi(args[2])
        	stop, err2 := strconv.Atoi(args[3])
        	if err1 != nil || err2 != nil {
        		_, _ = conn.Write([]byte("-ERR value is not an integer or out of range\r\n"))
        		continue
        	}

        	items := store.LRange(args[1], start, stop)

        	var sb strings.Builder
        	sb.WriteString(fmt.Sprintf("*%d\r\n", len(items)))
        	for _, item := range items {
        		sb.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(item), item))
        	}
        	_, _ = conn.Write([]byte(sb.String()))

        case "LPUSH":
        	if len(args) < 3 {
        		_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'lpush' command\r\n"))
        		continue
        	}
        	newLen := store.LPush(args[1], args[2:]...)
        	_, _ = conn.Write([]byte(fmt.Sprintf(":%d\r\n", newLen)))

        case "LLEN":
        	if len(args) < 2 {
        		_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'llen' command\r\n"))
        		continue
        	}
        	length := store.LLen(args[1])
        	_, _ = conn.Write([]byte(fmt.Sprintf(":%d\r\n", length)))

		case "BLPOP":
			if len(args) < 3 {
				_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'blpop' command\r\n"))
				continue
			}
			seconds, err := strconv.ParseFloat(args[len(args)-1], 64)
			nanoseconds := math.Ceil(seconds * float64(time.Second))
			if err != nil || math.IsNaN(seconds) || seconds < 0 || nanoseconds >= float64(math.MaxInt64) {
				_, _ = conn.Write([]byte("-ERR invalid BLPOP timeout\r\n"))
				continue
			}
			items := store.BLPop(args[1:len(args)-1], time.Duration(nanoseconds))
			if items == nil {
				// RESP2 represents a timed-out BLPOP as a null array.
				_, _ = conn.Write([]byte("*-1\r\n"))
				continue
			}
			_, _ = fmt.Fprintf(conn, "*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",
				len(items[0]), items[0], len(items[1]), items[1])

        case "LPOP":
        	if len(args) < 2 || len(args) > 3 {
        		_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'lpop' command\r\n"))
        		continue
        	}

        	// Single-element pop: LPOP <key>
        	if len(args) == 2 {
        		items, ok := store.LPop(args[1], 1)
        		if !ok || len(items) == 0 {
        			_, _ = conn.Write([]byte("$-1\r\n"))
        		} else {
        			val := items[0]
        			_, _ = conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)))
        		}
        		continue
        	}

        	// Multi-element pop: LPOP <key> <count>
        	count, err := strconv.Atoi(args[2])
        	if err != nil || count < 0 {
        		_, _ = conn.Write([]byte("-ERR value is out of range, must be positive\r\n"))
        		continue
        	}
        	items, _ := store.LPop(args[1], count)
        	var sb strings.Builder
        	sb.WriteString(fmt.Sprintf("*%d\r\n", len(items)))
        	for _, item := range items {
        		sb.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(item), item))
        	}
        	_, _ = conn.Write([]byte(sb.String()))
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

	// Starts the single store goroutine + 100ms expiry sweep
	store := NewStore(100 * time.Millisecond)

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("Error accepting connection:", err)
			continue
		}
		go handleClient(conn, store)
	}
}
