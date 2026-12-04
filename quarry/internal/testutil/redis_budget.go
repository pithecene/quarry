package testutil

import (
	"context"
	"errors"
	"testing"
	"time"
)

// RedisDeliveryBudget checks that a Redis adapter holds delivery to its
// retry budget: one attempt and at most the configured retries more,
// whatever the URL's max_retries states. command names the Redis command
// that carries one delivery. deliver builds the adapter for url with that
// many retries, makes one delivery, and closes the adapter. after, when it
// is not nil, checks what else the server received, given whether the
// delivery arrived.
//
// The adapters wait 500ms before their first retry, and the case that
// cancels during backoff depends on that wait.
func RedisDeliveryBudget(
	t *testing.T,
	command string,
	deliver func(ctx context.Context, url string, retries int) error,
	after func(t *testing.T, server *RefusingRedis, delivered bool),
) {
	t.Helper()

	check := func(t *testing.T, server *RefusingRedis, want int, delivered bool) {
		t.Helper()
		if got := server.Count(command); got != want {
			t.Errorf("%s commands = %d, want %d", command, got, want)
		}
		if after != nil {
			after(t, server, delivered)
		}
	}

	for _, c := range []struct {
		name     string
		query    string
		retries  int
		refusals int
		want     int
		wantErr  bool
	}{
		{name: "no retries", retries: 0, refusals: -1, want: 1, wantErr: true},
		{name: "two retries, persistent error", retries: 2, refusals: -1, want: 3, wantErr: true},
		{name: "two retries, transient error", retries: 2, refusals: 2, want: 3},
		{name: "URL asks for more retries", query: "?max_retries=5", retries: 0, refusals: -1, want: 1, wantErr: true},
		{name: "URL asks for the library default", query: "?max_retries=0", retries: 0, refusals: -1, want: 1, wantErr: true},
		{name: "URL disables library retries", query: "?max_retries=-1", retries: 2, refusals: -1, want: 3, wantErr: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			server := NewRefusingRedis(t, command, c.refusals)
			err := deliver(t.Context(), "redis://"+server.Addr+c.query, c.retries)
			if (err != nil) != c.wantErr {
				t.Fatalf("delivery error = %v, want an error: %t", err, c.wantErr)
			}
			check(t, server, c.want, !c.wantErr)
		})
	}

	t.Run("canceled before delivery", func(t *testing.T) {
		server := NewRefusingRedis(t, command, 0)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := deliver(ctx, "redis://"+server.Addr, 2); !errors.Is(err, context.Canceled) {
			t.Fatalf("delivery error = %v, want context.Canceled", err)
		}
		check(t, server, 0, false)
	})

	t.Run("canceled during backoff", func(t *testing.T) {
		server := NewRefusingRedis(t, command, -1)
		// This deadline falls inside the wait before the first retry.
		ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
		defer cancel()
		if err := deliver(ctx, "redis://"+server.Addr, 2); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("delivery error = %v, want context.DeadlineExceeded", err)
		}
		check(t, server, 1, false)
	})
}
