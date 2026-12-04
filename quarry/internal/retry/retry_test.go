package retry_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pithecene/quarry/internal/retry"
)

var errRefused = errors.New("refused")

// Each case fails a number of attempts and then succeeds. Virtual time shows
// the waits: none before the first attempt, then 500 ms, 1 s, and 2 s.
func TestDo_AttemptsAndWaits(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		retries  int
		failures int
		attempts int
		elapsed  time.Duration
		message  string
	}{
		{name: "first attempt succeeds", retries: 3, failures: 0, attempts: 1},
		{name: "no retries", retries: 0, failures: 1, attempts: 1, message: "test: failed after 1 attempts: refused"},
		{name: "second attempt succeeds", retries: 3, failures: 1, attempts: 2, elapsed: 500 * time.Millisecond},
		{name: "last attempt succeeds", retries: 3, failures: 3, attempts: 4, elapsed: 3500 * time.Millisecond},
		{name: "every attempt fails", retries: 2, failures: 3, attempts: 3, elapsed: 1500 * time.Millisecond, message: "test: failed after 3 attempts: refused"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				attempts := 0
				err := retry.Do(t.Context(), "test", tc.retries, func() error {
					attempts++
					if attempts <= tc.failures {
						return errRefused
					}
					return nil
				})
				if attempts != tc.attempts {
					t.Errorf("attempts = %d, want %d", attempts, tc.attempts)
				}
				if elapsed := time.Since(start); elapsed != tc.elapsed {
					t.Errorf("waited %v, want %v", elapsed, tc.elapsed)
				}
				if tc.message == "" {
					if err != nil {
						t.Errorf("Do = %v, want nil", err)
					}
					return
				}
				if err == nil || err.Error() != tc.message || !errors.Is(err, errRefused) {
					t.Errorf("Do = %v, want %q wrapping the attempt's error", err, tc.message)
				}
			})
		})
	}
}

// A final error ends the delivery at once, and Do returns the marked error
// itself, with no name before it and no wait after it.
func TestDo_FinalErrorEndsTheDelivery(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		attempts := 0
		err := retry.Do(t.Context(), "test", 3, func() error {
			attempts++
			return retry.Final(errRefused)
		})
		if err != errRefused { //nolint:errorlint // Do must return the marked error itself.
			t.Errorf("Do = %v, want the marked error itself", err)
		}
		if attempts != 1 {
			t.Errorf("attempts = %d, want 1", attempts)
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Errorf("waited %v, want no wait", elapsed)
		}
	})
}

// A context that is canceled before the delivery starts allows no attempt.
func TestDo_CanceledBeforeTheFirstAttempt(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	attempts := 0
	err := retry.Do(ctx, "test", 3, func() error {
		attempts++
		return nil
	})
	if !errors.Is(err, context.Canceled) || err.Error() != "test: context canceled: context canceled" {
		t.Errorf("Do = %v, want the cancellation under the name", err)
	}
	if attempts != 0 {
		t.Errorf("attempts = %d, want 0", attempts)
	}
}

// The cancellation arrives while Do waits before its first retry. Wait
// returns only once Do is blocked on its timer, so the cancellation cannot
// come earlier. Do must return while that timer is still pending: no virtual
// time has passed, and no second attempt was made.
func TestDo_CanceledDuringTheWait(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		attempts := 0
		done := make(chan error, 1)
		go func() {
			done <- retry.Do(ctx, "test", 3, func() error {
				attempts++
				return errRefused
			})
		}()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("Do returned %v before the cancellation", err)
		default:
		}
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) || err.Error() != "test: context canceled during backoff: context canceled" {
				t.Errorf("Do = %v, want the cancellation during backoff under the name", err)
			}
		default:
			t.Fatal("Do still waits after the cancellation")
		}
		if attempts != 1 {
			t.Errorf("attempts = %d, want 1", attempts)
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Errorf("waited %v, want a return before the timer fires", elapsed)
		}
	})
}
