package driverutil

import (
	"context"
	"time"
)

// WaitRetry waits for d or until ctx is canceled.
func WaitRetry(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timer := time.NewTimer(d) //nolint:forbidigo // connection retries wait for broker recovery and require a wall-clock delay
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
