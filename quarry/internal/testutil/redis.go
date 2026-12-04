package testutil

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// RefusingRedis is a local server that speaks enough of the Redis protocol
// for one client to connect and send commands. It refuses one command with a
// retryable LOADING error and counts every command it receives by name, so a
// test counts delivery attempts apart from connection setup.
type RefusingRedis struct {
	// Addr is the server's host and port.
	Addr string

	command string

	mu       sync.Mutex
	refusals int
	counts   map[string]int
}

// NewRefusingRedis starts a server that refuses the first refusals commands
// named command, and every one of them when refusals is negative. It answers
// each later one, and every other command, with success. The server stops
// when t ends.
func NewRefusingRedis(t *testing.T, command string, refusals int) *RefusingRedis {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &RefusingRedis{
		Addr:     ln.Addr().String(),
		command:  strings.ToUpper(command),
		refusals: refusals,
		counts:   make(map[string]int),
	}
	var conns sync.WaitGroup
	t.Cleanup(func() {
		_ = ln.Close()
		conns.Wait()
	})
	conns.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			conns.Go(func() { s.serve(conn) })
			t.Cleanup(func() { _ = conn.Close() })
		}
	})
	return s
}

// Count returns how many commands named command the server has received.
func (s *RefusingRedis) Count(command string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[strings.ToUpper(command)]
}

func (s *RefusingRedis) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		name, err := readCommandName(r)
		if err != nil {
			return
		}
		if _, err := io.WriteString(conn, s.reply(name)); err != nil {
			return
		}
	}
}

// reply counts one command and returns the server's answer to it.
func (s *RefusingRedis) reply(name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counts[name]++
	switch {
	case name == s.command && s.refusals != 0:
		if s.refusals > 0 {
			s.refusals--
		}
		return "-LOADING Redis is loading the dataset in memory\r\n"
	case name == "HELLO":
		// The client falls back to the older handshake.
		return "-ERR unknown command 'HELLO'\r\n"
	case name == "XADD":
		return "$3\r\n1-0\r\n"
	case name == "PUBLISH", name == "EXPIRE":
		return ":1\r\n"
	default:
		return "+OK\r\n"
	}
}

// readCommandName reads one command, an array of bulk strings, and returns
// its name in upper case.
func readCommandName(r *bufio.Reader) (string, error) {
	count, err := readLength(r, '*')
	if err != nil {
		return "", err
	}
	if count < 1 {
		return "", fmt.Errorf("command of %d parts", count)
	}
	var name string
	for i := range count {
		size, err := readLength(r, '$')
		if err != nil {
			return "", err
		}
		part := make([]byte, size+len("\r\n"))
		if _, err := io.ReadFull(r, part); err != nil {
			return "", err
		}
		if i == 0 {
			name = strings.ToUpper(string(part[:size]))
		}
	}
	return name, nil
}

// readLength reads one length line that opens with prefix.
func readLength(r *bufio.Reader, prefix byte) (int, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return 0, err
	}
	line = strings.TrimSuffix(line, "\r\n")
	if line == "" || line[0] != prefix {
		return 0, fmt.Errorf("line %q does not open with %q", line, prefix)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 {
		return 0, fmt.Errorf("length %q", line[1:])
	}
	return n, nil
}
