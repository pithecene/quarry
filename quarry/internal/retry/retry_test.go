package retry_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pithecene/quarry/internal/retry"
)

// refusal is the error of one failed attempt, told apart by its number.
type refusal int

func (r refusal) Error() string { return fmt.Sprintf("refusal %d", int(r)) }

// Each case fails a number of attempts and then succeeds. Virtual time shows
// when each attempt starts: the first at once, and each later one after a
// wait of 500 ms, then 1 s, then 2 s. A delivery that runs out of attempts
// reports the last attempt's error.
func TestDo_AttemptsAndWaits(t *testing.T) {
	t.Parallel()
	const ms = time.Millisecond
	cases := []struct {
		name     string
		retries  int
		failures int
		starts   []time.Duration
		message  string
		last     refusal
	}{
		{name: "first attempt succeeds", retries: 3, failures: 0, starts: []time.Duration{0}},
		{name: "no retries", retries: 0, failures: 1, starts: []time.Duration{0}, message: "test: failed after 1 attempts: refusal 1", last: 1},
		{name: "second attempt succeeds", retries: 3, failures: 1, starts: []time.Duration{0, 500 * ms}},
		{name: "last attempt succeeds", retries: 3, failures: 3, starts: []time.Duration{0, 500 * ms, 1500 * ms, 3500 * ms}},
		{name: "every attempt fails", retries: 3, failures: 4, starts: []time.Duration{0, 500 * ms, 1500 * ms, 3500 * ms}, message: "test: failed after 4 attempts: refusal 4", last: 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				begin := time.Now()
				var starts []time.Duration
				err := retry.Do(t.Context(), "test", tc.retries, func() (bool, error) {
					starts = append(starts, time.Since(begin))
					if len(starts) <= tc.failures {
						return false, refusal(len(starts))
					}
					return false, nil
				})
				if !slices.Equal(starts, tc.starts) {
					t.Errorf("attempts started at %v, want %v", starts, tc.starts)
				}
				if elapsed, want := time.Since(begin), tc.starts[len(tc.starts)-1]; elapsed != want {
					t.Errorf("Do returned after %v, want %v with no wait after the last attempt", elapsed, want)
				}
				if tc.message == "" {
					if err != nil {
						t.Errorf("Do = %v, want nil", err)
					}
					return
				}
				if err == nil || err.Error() != tc.message || !errors.Is(err, tc.last) {
					t.Errorf("Do = %v, want %q wrapping the last attempt's error", err, tc.message)
				}
			})
		})
	}
}

// An attempt that fails with stop set ends the delivery at once. Do returns
// its error unwrapped, and no later attempt starts.
func TestDo_StopEndsTheDelivery(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		attempts := 0
		err := retry.Do(t.Context(), "test", 3, func() (bool, error) {
			attempts++
			return true, refusal(attempts)
		})
		// The reverse comparison holds only for the value itself: a wrapper
		// around it would match in the first direction alone.
		if !errors.Is(err, refusal(1)) || !errors.Is(refusal(1), err) {
			t.Errorf("Do = %#v, want the first attempt's error as it is", err)
		}
		if attempts != 1 {
			t.Errorf("attempts = %d, want 1", attempts)
		}
		if elapsed := time.Since(begin); elapsed != 0 {
			t.Errorf("waited %v, want no wait", elapsed)
		}
	})
}

// A context that is already canceled when an attempt is due allows no
// attempt and no wait. The first case cancels before the delivery, and the
// second cancels inside the first attempt, which then fails with retries
// left.
func TestDo_CanceledBeforeAnAttempt(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		inside   bool
		attempts int
	}{
		{name: "before the delivery", inside: false, attempts: 0},
		{name: "inside the first attempt", inside: true, attempts: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if !tc.inside {
					cancel()
				}
				begin := time.Now()
				attempts := 0
				err := retry.Do(ctx, "test", 3, func() (bool, error) {
					attempts++
					cancel()
					return false, refusal(attempts)
				})
				if !errors.Is(err, context.Canceled) || err.Error() != "test: context canceled: context canceled" {
					t.Errorf("Do = %v, want the cancellation under the name", err)
				}
				if attempts != tc.attempts {
					t.Errorf("attempts = %d, want %d", attempts, tc.attempts)
				}
				if elapsed := time.Since(begin); elapsed != 0 {
					t.Errorf("waited %v, want no wait", elapsed)
				}
			})
		})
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
		begin := time.Now()
		attempts := 0
		done := make(chan error, 1)
		go func() {
			done <- retry.Do(ctx, "test", 3, func() (bool, error) {
				attempts++
				return false, refusal(attempts)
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
		if elapsed := time.Since(begin); elapsed != 0 {
			t.Errorf("waited %v, want a return before the timer fires", elapsed)
		}
	})
}
