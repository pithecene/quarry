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

	command string

	mu       sync.Mutex
	refusals int
	counts   map[string]int
	// onRefusal runs once, before the server answers its first refusal.
	onRefusal func()
}

// NewRefusingRedis starts a server that refuses the first refusals commands
// named command, and every one of them when refusals is negative. It serves
// each later one, and every other command, as Redis does. The server stops
// when t ends.
func NewRefusingRedis(t *testing.T, command string, refusals int) *RefusingRedis {
	t.Helper()
	mr := miniredis.RunT(t)
	s := &RefusingRedis{
		Addr:     mr.Addr(),
		command:  strings.ToUpper(command),
		refusals: refusals,
		counts:   make(map[string]int),
	}
	mr.Server().SetPreHook(func(peer *server.Peer, name string, _ ...string) bool {
		refused, first := s.refuse(strings.ToUpper(name))
		if !refused {
			return false
		}
		if first != nil {
			first()
		}
		peer.WriteError("LOADING Redis is loading the dataset in memory")
		return true
	})
	return s
}

// OnFirstRefusal sets f to run once, when the server first refuses a
// command and before it answers that command.
func (s *RefusingRedis) OnFirstRefusal(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onRefusal = f
}

// Count returns how many commands named command the server has received.
func (s *RefusingRedis) Count(command string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[strings.ToUpper(command)]
}

// refuse counts one command and reports whether the server refuses it. With
// the first refusal it returns the call set by OnFirstRefusal, if any.
func (s *RefusingRedis) refuse(name string) (refused bool, first func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counts[name]++
	if name != s.command || s.refusals == 0 {
		return false, nil
	}
	if s.refusals > 0 {
		s.refusals--
	}
	first, s.onRefusal = s.onRefusal, nil
	return true, first
}
