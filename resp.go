package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Store is a tiny Redis-compatible list store. It is the queue that carries
// flagged claims from the Go audit engine to the Python appeal worker.
//
// Both callers hit the same store: the audit engine calls it in-process, the
// Python worker reaches it over TCP with the real RESP2 protocol. Every
// operation is logged with its origin so the UI can show the traffic.
type Store struct {
	mu    sync.Mutex
	lists map[string][]string
	onCmd func(origin, cmd string, args []string, reply string)
}

func NewStore(onCmd func(origin, cmd string, args []string, reply string)) *Store {
	return &Store{lists: map[string][]string{}, onCmd: onCmd}
}

func (s *Store) log(origin, cmd string, args []string, reply string) {
	if s.onCmd != nil {
		s.onCmd(origin, cmd, args, reply)
	}
}

// LPush appends at the head; RPop takes from the tail. Together they make a FIFO.
func (s *Store) LPush(origin, key string, vals ...string) int {
	s.mu.Lock()
	s.lists[key] = append(append([]string{}, vals...), s.lists[key]...)
	n := len(s.lists[key])
	s.mu.Unlock()
	s.log(origin, "LPUSH", []string{key, summarize(vals)}, strconv.Itoa(n))
	return n
}

func (s *Store) RPop(origin, key string) (string, bool) {
	s.mu.Lock()
	l := s.lists[key]
	if len(l) == 0 {
		s.mu.Unlock()
		return "", false
	}
	v := l[len(l)-1]
	s.lists[key] = l[:len(l)-1]
	s.mu.Unlock()
	s.log(origin, "RPOP", []string{key}, summarize([]string{v}))
	return v, true
}

func (s *Store) LLen(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.lists[key])
}

func (s *Store) LRange(key string, start, stop int) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.lists[key]
	n := len(l)
	if n == 0 {
		return nil
	}
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop {
		return nil
	}
	return append([]string{}, l[start:stop+1]...)
}

func (s *Store) Del(origin string, keys ...string) int {
	s.mu.Lock()
	n := 0
	for _, k := range keys {
		if _, ok := s.lists[k]; ok {
			delete(s.lists, k)
			n++
		}
	}
	s.mu.Unlock()
	s.log(origin, "DEL", keys, strconv.Itoa(n))
	return n
}

func (s *Store) Keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.lists))
	for k := range s.lists {
		out = append(out, k)
	}
	return out
}

func summarize(vals []string) string {
	joined := strings.Join(vals, ",")
	joined = strings.ReplaceAll(joined, "\n", " ")
	if len(joined) > 48 {
		return joined[:48] + "…"
	}
	return joined
}

// ---------- RESP2 server ----------

// ServeRESP speaks enough of the Redis wire protocol that `redis-cli -p <port>`
// and any standard client library can drive the queue.
func ServeRESP(ln net.Listener, s *Store) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go handleRESP(conn, s)
	}
}

func handleRESP(conn net.Conn, s *Store) {
	defer conn.Close()
	origin := "client:" + portOf(conn.RemoteAddr().String())
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)

	for {
		args, err := readCommand(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		cmd := strings.ToUpper(args[0])
		rest := args[1:]

		switch cmd {
		case "QUIT":
			writeSimple(w, "OK")
			w.Flush()
			return

		case "PING":
			if len(rest) > 0 {
				writeBulk(w, rest[0])
			} else {
				writeSimple(w, "PONG")
			}

		case "ECHO":
			if len(rest) != 1 {
				writeErr(w, "ERR wrong number of arguments for 'echo' command")
			} else {
				writeBulk(w, rest[0])
			}

		// HELLO/CLIENT/COMMAND are handshake noise from real clients. Reject
		// HELLO so they stay on RESP2, and no-op the rest.
		case "HELLO":
			writeErr(w, "NOPROTO unsupported protocol version")
		case "CLIENT", "COMMAND", "CONFIG":
			writeSimple(w, "OK")
		case "SELECT":
			writeSimple(w, "OK")

		case "LPUSH", "RPUSH":
			if len(rest) < 2 {
				writeErr(w, "ERR wrong number of arguments for '"+strings.ToLower(cmd)+"' command")
				break
			}
			key, vals := rest[0], rest[1:]
			if cmd == "RPUSH" {
				// Same store, opposite end.
				s.mu.Lock()
				s.lists[key] = append(s.lists[key], vals...)
				n := len(s.lists[key])
				s.mu.Unlock()
				s.log(origin, "RPUSH", []string{key, summarize(vals)}, strconv.Itoa(n))
				writeInt(w, n)
			} else {
				writeInt(w, s.LPush(origin, key, vals...))
			}

		case "RPOP", "LPOP":
			if len(rest) < 1 {
				writeErr(w, "ERR wrong number of arguments")
				break
			}
			if cmd == "RPOP" {
				if v, ok := s.RPop(origin, rest[0]); ok {
					writeBulk(w, v)
				} else {
					writeNull(w)
				}
			} else {
				s.mu.Lock()
				l := s.lists[rest[0]]
				if len(l) == 0 {
					s.mu.Unlock()
					writeNull(w)
					break
				}
				v := l[0]
				s.lists[rest[0]] = l[1:]
				s.mu.Unlock()
				s.log(origin, "LPOP", []string{rest[0]}, summarize([]string{v}))
				writeBulk(w, v)
			}

		// BRPOP blocks until an element arrives or the timeout expires. Real
		// Redis parks the client; we poll the store, which is close enough at
		// 20ms granularity and far easier to read.
		case "BRPOP":
			if len(rest) < 2 {
				writeErr(w, "ERR wrong number of arguments for 'brpop' command")
				break
			}
			key := rest[0]
			secs, _ := strconv.ParseFloat(rest[len(rest)-1], 64)
			deadline := time.Now().Add(time.Duration(secs * float64(time.Second)))
			var got string
			var ok bool
			for {
				if got, ok = s.RPop(origin, key); ok {
					break
				}
				if secs > 0 && time.Now().After(deadline) {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if ok {
				writeArray(w, []string{key, got})
			} else {
				writeNullArray(w)
			}

		case "LLEN":
			if len(rest) < 1 {
				writeErr(w, "ERR wrong number of arguments")
				break
			}
			writeInt(w, s.LLen(rest[0]))

		case "LRANGE":
			if len(rest) < 3 {
				writeErr(w, "ERR wrong number of arguments")
				break
			}
			start, _ := strconv.Atoi(rest[1])
			stop, _ := strconv.Atoi(rest[2])
			writeArray(w, s.LRange(rest[0], start, stop))

		case "DEL":
			writeInt(w, s.Del(origin, rest...))

		case "KEYS":
			writeArray(w, s.Keys())

		case "TYPE":
			writeSimple(w, "list")

		case "INFO":
			writeBulk(w, "# Server\r\nredis_version:7.2.0-ember-demo-stub\r\nrole:master\r\n")

		default:
			writeErr(w, fmt.Sprintf("ERR unknown command '%s'", args[0]))
		}

		if err := w.Flush(); err != nil {
			return
		}
	}
}

// readCommand accepts both RESP arrays (what libraries send) and plain inline
// commands (what a telnet session sends).
func readCommand(r *bufio.Reader) ([]string, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if line == "" {
		return nil, nil
	}
	if line[0] != '*' {
		return strings.Fields(line), nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 {
		return nil, fmt.Errorf("bad multibulk length")
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if len(hdr) == 0 || hdr[0] != '$' {
			return nil, fmt.Errorf("expected bulk string")
		}
		l, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, l+2) // payload + CRLF
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:l]))
	}
	return args, nil
}

func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimRight(line, "\r\n"), nil
}

func writeSimple(w *bufio.Writer, s string) { fmt.Fprintf(w, "+%s\r\n", s) }
func writeErr(w *bufio.Writer, s string)    { fmt.Fprintf(w, "-%s\r\n", s) }
func writeInt(w *bufio.Writer, n int)       { fmt.Fprintf(w, ":%d\r\n", n) }
func writeNull(w *bufio.Writer)             { fmt.Fprint(w, "$-1\r\n") }
func writeNullArray(w *bufio.Writer)        { fmt.Fprint(w, "*-1\r\n") }

func writeBulk(w *bufio.Writer, s string) {
	fmt.Fprintf(w, "$%d\r\n%s\r\n", len(s), s)
}

func writeArray(w *bufio.Writer, items []string) {
	fmt.Fprintf(w, "*%d\r\n", len(items))
	for _, it := range items {
		writeBulk(w, it)
	}
}

func portOf(addr string) string {
	if i := strings.LastIndex(addr, ":"); i >= 0 {
		return addr[i+1:]
	}
	return addr
}
