// Package retry schedules the attempts of one delivery: how many it makes,
// how long it waits between them, and when a canceled context ends it. What
// an attempt sends, and which of its errors another attempt can cure, stay
// with the caller.
package retry

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// firstWait is the wait before the first retry. Each later wait is twice the
// one before it.
const firstWait = 500 * time.Millisecond

// finalError marks an error that ends a delivery.
type finalError struct{ err error }

func (e *finalError) Error() string { return e.err.Error() }

func (e *finalError) Unwrap() error { return e.err }

// Final marks err as one that no later attempt can cure. Do makes no further
// attempt after it and returns err itself.
func Final(err error) error { return &finalError{err: err} }

// Do calls attempt once and, while it fails, at most retries more times. It
// waits before each retry, and it checks ctx before each attempt and through
// each wait. It returns nil after the first attempt that succeeds. An attempt
// that returns Final(err) ends the delivery with err. Every other error that
// Do returns opens with name.
func Do(ctx context.Context, name string, retries int, attempt func() error) error {
	attempts := 1 + retries
	var last error
	for i := range attempts {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("%s: context canceled: %w", name, err)
		}
		if i > 0 {
			select {
			case <-ctx.Done():
				return fmt.Errorf("%s: context canceled during backoff: %w", name, ctx.Err())
			case <-time.After(firstWait << uint(i-1)):
			}
		}
		last = attempt()
		if last == nil {
			return nil
		}
		var final *finalError
		if errors.As(last, &final) {
			return final.err
		}
	}
	return fmt.Errorf("%s: failed after %d attempts: %w", name, attempts, last)
}
