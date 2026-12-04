package testutil

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/pithecene/quarry/iox"
)

// RedisDeliveryBudget checks that a Redis adapter holds delivery to its
// retry budget: one attempt and at most the configured retries more,
// whatever the URL's max_retries states. command names the Redis command
// that carries one delivery. open builds the adapter for url with that many
// retries, and send makes one delivery through it. after, when it is not
// nil, checks what else the server received, given whether the delivery
// arrived.
func RedisDeliveryBudget[A io.Closer](
	t *testing.T,
	command string,
	open func(url string, retries int) (A, error),
	send func(ctx context.Context, adapter A) error,
	after func(t *testing.T, server *RefusingRedis, delivered bool),
) {
	t.Helper()

	deliver := func(ctx context.Context, t *testing.T, url string, retries int) error {
		t.Helper()
		adapter, err := open(url, retries)
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		defer iox.DiscardClose(adapter)
		return send(ctx, adapter)
	}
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
			err := deliver(t.Context(), t, "redis://"+server.Addr+c.query, c.retries)
			if (err != nil) != c.wantErr {
				t.Fatalf("delivery error = %v, want an error: %t", err, c.wantErr)
			}
			check(t, server, c.want, !c.wantErr)
		})
	}

	// The option changes nothing, and the constructor still parses it.
	t.Run("URL option does not parse", func(t *testing.T) {
		server := NewRefusingRedis(t, command, 0)
		_, err := open("redis://"+server.Addr+"?max_retries=many", 0)
		if err == nil || !strings.Contains(err.Error(), "invalid URL") {
			t.Fatalf("new error = %v, want an invalid URL error", err)
		}
	})

	t.Run("canceled before delivery", func(t *testing.T) {
		server := NewRefusingRedis(t, command, 0)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := deliver(ctx, t, "redis://"+server.Addr, 2); !errors.Is(err, context.Canceled) {
			t.Fatalf("delivery error = %v, want context.Canceled", err)
		}
		check(t, server, 0, false)
	})

	// The adapters wait 500ms before their first retry. The cancellation
	// follows the first refusal by a moment, so it arrives inside that wait,
	// and the delivery must return well before the wait would have ended.
	t.Run("canceled during backoff", func(t *testing.T) {
		const (
			intoBackoff = 50 * time.Millisecond
			prompt      = 300 * time.Millisecond
		)
		server := NewRefusingRedis(t, command, -1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		canceled := make(chan time.Time, 1)
		go func() {
			select {
			case <-server.Refused:
				time.Sleep(intoBackoff)
				canceled <- time.Now()
				cancel()
			case <-ctx.Done():
			}
		}()
		if err := deliver(ctx, t, "redis://"+server.Addr, 2); !errors.Is(err, context.Canceled) {
			t.Fatalf("delivery error = %v, want context.Canceled", err)
		}
		if took := time.Since(<-canceled); took > prompt {
			t.Errorf("delivery returned %v after the cancellation, want at most %v", took, prompt)
		}
		check(t, server, 1, false)
	})
}
