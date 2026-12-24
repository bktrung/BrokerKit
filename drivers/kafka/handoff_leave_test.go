package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

// A leave is not retried after it fails, and the broker expires the member by itself. Teardown
// must still finish and report the error, or the connection could never close.
func TestTeardownAfterAFailedLeave(t *testing.T) {
	for _, tc := range []struct {
		name     string
		teardown func(*consumer, context.Context) error
	}{
		{name: "Release", teardown: (*consumer).Release},
		{name: "Stop", teardown: (*consumer).Stop},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestWindow(t, driver.ConsumerConfig{Destinations: []string{"leave-failed"}, Prefetch: 1}).consumer
			c.leaveFn = func(context.Context) error { return kerr.CoordinatorNotAvailable }

			if err := tc.teardown(c, context.Background()); !errors.Is(err, kerr.CoordinatorNotAvailable) {
				t.Fatalf("%s = %v, want CoordinatorNotAvailable", tc.name, err)
			}
			if leaveTestConsumerRegistered(c) {
				t.Fatal("consumer still registered after failed leave")
			}
			timer := clock.NewReal().Timer(time.Second)
			defer timer.Stop()
			select {
			case got, open := <-c.Errors():
				if !open || !errors.Is(got, kerr.CoordinatorNotAvailable) {
					t.Fatalf("Errors() = (%v, open=%t), want CoordinatorNotAvailable", got, open)
				}
			case <-timer.C:
				t.Fatal("Errors() missing leave error")
			}
			if _, open := <-c.Errors(); open {
				t.Fatalf("Errors() still open after %s", tc.name)
			}
			select {
			case _, open := <-c.Messages():
				if open {
					t.Fatalf("Messages() still open after %s", tc.name)
				}
			case <-timer.C:
				t.Fatalf("Messages() not closed by %s", tc.name)
			}
			if err := tc.teardown(c, context.Background()); err != nil {
				t.Fatalf("second %s = %v, want nil", tc.name, err)
			}
		})
	}
}

// UNKNOWN_MEMBER_ID means the member is already gone, which is what a leave wants.
func TestReleaseTreatsUnknownMemberAsLeft(t *testing.T) {
	for _, tc := range []struct {
		name    string
		install func(*consumer)
	}{
		{
			name: "static instance",
			install: func(c *consumer) {
				c.staticMembership = true
				c.instanceID = "leave-test-instance"
				c.leaveStatic = func(context.Context, string, string) error { return kerr.UnknownMemberID }
			},
		},
		{
			name:    "dynamic member",
			install: func(c *consumer) { c.leaveDynamic = func(context.Context) error { return kerr.UnknownMemberID } },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestWindow(t, driver.ConsumerConfig{Destinations: []string{"leave-unknown-member"}, Prefetch: 1}).consumer
			c.leaveFn = c.leaveGroup
			tc.install(c)

			if err := c.Release(context.Background()); err != nil {
				t.Fatalf("Release = %v, want nil", err)
			}
			select {
			case got, open := <-c.Errors():
				if open {
					t.Fatalf("Errors() delivered %v", got)
				}
			default:
				t.Fatal("Errors() still open after Release")
			}
			if leaveTestConsumerRegistered(c) {
				t.Fatal("consumer still registered")
			}
		})
	}
}

// A caller that stops waiting has not ended the leave. The consumer stays registered so a later
// call can wait for the result and finish the teardown.
func TestTeardownKeepsConsumerWhenCallerContextEndsFirst(t *testing.T) {
	for _, tc := range []struct {
		name     string
		teardown func(*consumer, context.Context) error
	}{
		{name: "Release", teardown: (*consumer).Release},
		{name: "Stop_in_drain", teardown: (*consumer).Stop},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestWindow(t, driver.ConsumerConfig{Destinations: []string{"leave-ctx"}, Prefetch: 1}).consumer
			release := make(chan struct{})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			c.leaveFn = func(context.Context) error {
				cancel()
				<-release
				return nil
			}
			err := tc.teardown(c, ctx)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("%s = %v, want context.Canceled", tc.name, err)
			}
			if kind, ok := driver.Classify(err); !ok || kind != driver.KindTransient {
				t.Fatalf("kind = (%v, %t), want transient", kind, ok)
			}
			if !leaveTestConsumerRegistered(c) {
				t.Fatal("consumer deregistered before leave finished")
			}
			close(release)
			if err := tc.teardown(c, context.Background()); err != nil {
				t.Fatalf("retry %s = %v, want nil", tc.name, err)
			}
			if leaveTestConsumerRegistered(c) {
				t.Fatal("consumer still registered after retry")
			}
		})
	}
	t.Run("Stop_after_canceled_Drain", func(t *testing.T) {
		c := newTestWindow(t, driver.ConsumerConfig{Destinations: []string{"stop-ctx"}, Prefetch: 1}).consumer
		release := make(chan struct{})
		drainCtx, cancelDrain := context.WithCancel(context.Background())
		defer cancelDrain()
		c.leaveFn = func(context.Context) error {
			cancelDrain()
			<-release
			return nil
		}
		if err := c.Drain(drainCtx); !errors.Is(err, context.Canceled) || !leaveTestConsumerRegistered(c) {
			t.Fatalf("Drain = %v registered=%t", err, leaveTestConsumerRegistered(c))
		}
		stopCtx, cancelStop := context.WithCancel(context.Background())
		defer cancelStop()
		done := make(chan error, 1)
		go func() { done <- c.Stop(stopCtx) }()
		timer := clock.NewReal().Timer(time.Second)
		defer timer.Stop()
		cancelStop()
		stopTimer := clock.NewReal().Timer(time.Second)
		defer stopTimer.Stop()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Stop = %v, want context.Canceled", err)
			}
			if kind, ok := driver.Classify(err); !ok || kind != driver.KindTransient {
				t.Fatalf("kind = (%v, %t), want transient", kind, ok)
			}
		case <-stopTimer.C:
			t.Fatal("Stop did not return after cancel")
		}
		if !leaveTestConsumerRegistered(c) {
			t.Fatal("consumer deregistered before leave finished")
		}
		close(release)
		if err := c.Stop(context.Background()); err != nil || leaveTestConsumerRegistered(c) {
			t.Fatalf("retry Stop = %v registered=%t", err, leaveTestConsumerRegistered(c))
		}
	})
}

func TestWaitForLeavePrefersAFinishedOutcome(t *testing.T) {
	c := newTestWindow(t, driver.ConsumerConfig{Destinations: []string{"leave-tie"}, Prefetch: 1}).consumer
	wantErr := errors.New("leave failed")
	c.leaveRequested.Store(true)
	c.leaveErr = wantErr
	close(c.leaveDone)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// Both channels are ready and select picks one at random, so one pass could succeed by luck.
	for i := range 100 {
		if finished, err := c.waitForLeave(ctx); !finished || !errors.Is(err, wantErr) {
			t.Fatalf("iter %d: waitForLeave = (%t, %v), want (true, %v)", i, finished, err, wantErr)
		}
	}
}

func TestStopAfterDrainTearsDownAfterAFailedLeave(t *testing.T) {
	c := newTestWindow(t, driver.ConsumerConfig{Destinations: []string{"stop-after-drain"}, Prefetch: 1}).consumer
	c.leaveFn = func(context.Context) error { return kerr.CoordinatorNotAvailable }
	if err := c.Drain(context.Background()); !errors.Is(err, kerr.CoordinatorNotAvailable) || !leaveTestConsumerRegistered(c) {
		t.Fatalf("Drain = %v registered=%t", err, leaveTestConsumerRegistered(c))
	}
	if err := c.Stop(context.Background()); !errors.Is(err, kerr.CoordinatorNotAvailable) || leaveTestConsumerRegistered(c) {
		t.Fatalf("Stop = %v registered=%t", err, leaveTestConsumerRegistered(c))
	}
}

func leaveTestConsumerRegistered(c *consumer) bool {
	c.conn.mu.RLock()
	defer c.conn.mu.RUnlock()
	_, ok := c.conn.consumers[c]
	return ok
}
