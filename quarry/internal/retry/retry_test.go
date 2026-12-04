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

// Virtual time shows the schedule: the first attempt starts at once, each
// later one after a wait of 500 ms, then 1 s, then 2 s, and no wait follows
// the last. A delivery that runs out of attempts reports the last error.
func TestDo_WaitsDoubleAndTheLastErrorReturns(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		var starts []time.Duration
		err := retry.Do(t.Context(), "test", 3, func() (bool, error) {
			starts = append(starts, time.Since(begin))
			return false, refusal(len(starts))
		})
		want := []time.Duration{0, 500 * time.Millisecond, 1500 * time.Millisecond, 3500 * time.Millisecond}
		if !slices.Equal(starts, want) || time.Since(begin) != want[3] {
			t.Errorf("attempts started at %v and Do returned after %v, want %v and no later wait", starts, time.Since(begin), want)
		}
		if err == nil || err.Error() != "test: failed after 4 attempts: refusal 4" || !errors.Is(err, refusal(4)) {
			t.Errorf("Do = %v, want the last attempt's error under the name", err)
		}
	})
}

// An attempt that fails with stop set ends the delivery with no wait, and Do
// returns its error unwrapped: the reverse comparison holds only for the
// value itself.
func TestDo_StopReturnsTheAttemptsError(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		attempts := 0
		err := retry.Do(t.Context(), "test", 3, func() (bool, error) {
			attempts++
			return true, refusal(attempts)
		})
		if attempts != 1 || time.Since(begin) != 0 || !errors.Is(err, refusal(1)) || !errors.Is(refusal(1), err) {
			t.Errorf("Do = %#v after %d attempts and %v, want the first attempt's error as it is, at once", err, attempts, time.Since(begin))
		}
	})
}

// The cancellation arrives while Do waits before its first retry: Wait
// returns only once Do is blocked on its timer. Do must return while that
// timer is still pending, with no virtual time passed and no second attempt.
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
		if len(done) != 0 {
			t.Fatal("Do returned before the cancellation")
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
		if attempts != 1 || time.Since(begin) != 0 {
			t.Errorf("%d attempts and %v waited, want one attempt and a return before the timer fires", attempts, time.Since(begin))
		}
	})
}
