package testutil

import (
	"strings"
	"sync"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
)

// RefusingRedis is a local Redis server that refuses one command with a
// retryable LOADING error and counts every command it receives by name, so
// a test counts delivery attempts apart from connection setup.
type RefusingRedis struct {
	// Addr is the server's host and port.
	Addr string
	// Refused closes when the server first refuses a command.
	Refused <-chan struct{}

	command string

	mu       sync.Mutex
	refusals int
	counts   map[string]int
}

// NewRefusingRedis starts a server that refuses the first refusals commands
// named command, and every one of them when refusals is negative. It serves
// each later one, and every other command, as Redis does. The server stops
// when t ends.
func NewRefusingRedis(t *testing.T, command string, refusals int) *RefusingRedis {
	t.Helper()
	mr := miniredis.RunT(t)
	refused := make(chan struct{})
	s := &RefusingRedis{
		Addr:     mr.Addr(),
		Refused:  refused,
		command:  strings.ToUpper(command),
		refusals: refusals,
		counts:   make(map[string]int),
	}
	var first sync.Once
	mr.Server().SetPreHook(func(peer *server.Peer, name string, _ ...string) bool {
		if !s.refuse(strings.ToUpper(name)) {
			return false
		}
		peer.WriteError("LOADING Redis is loading the dataset in memory")
		first.Do(func() { close(refused) })
		return true
	})
	return s
}

// Count returns how many commands named command the server has received.
func (s *RefusingRedis) Count(command string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[strings.ToUpper(command)]
}

// refuse counts one command and reports whether the server refuses it.
func (s *RefusingRedis) refuse(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counts[name]++
	if name != s.command || s.refusals == 0 {
		return false
	}
	if s.refusals > 0 {
		s.refusals--
	}
	return true
}
