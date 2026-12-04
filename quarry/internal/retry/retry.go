// Package retry schedules the attempts of one delivery: how many it makes,
// how long it waits between them, and when a canceled context ends it. What
// an attempt sends, and which of its errors another attempt can cure, stay
// with the caller.
package retry

import (
	"context"
	"fmt"
	"time"
)

// firstWait is the wait before the first retry. Each later wait is twice the
// one before it.
const firstWait = 500 * time.Millisecond

// Do calls attempt once and, while it fails, at most retries more times. It
// waits before each retry, and it checks ctx before each attempt and through
// each wait. It returns nil after the first attempt that succeeds. An attempt
// that fails with stop set ends the delivery, and Do returns that attempt's
// error as it is. Every other error that Do returns opens with name.
func Do(ctx context.Context, name string, retries int, attempt func() (stop bool, err error)) error {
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
		var stop bool
		stop, last = attempt()
		if last == nil {
			return nil
		}
		if stop {
			return last
		}
	}
	return fmt.Errorf("%s: failed after %d attempts: %w", name, attempts, last)
}
