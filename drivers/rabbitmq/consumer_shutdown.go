package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

type teardownState uint8

const (
	teardownOpen teardownState = iota
	teardownDraining
	teardownStopped
	teardownTearingDown
	teardownFinished
)

const closeLockWait = time.Second

// closeLanesWithContext closes each lane once under channelMu when free (up to closeLockWait
// across all lanes) so an overlapping Cancel cannot steal close-ok indefinitely.
func (c *consumer) closeLanesWithContext(ctx context.Context, op string) error {
	deadline := c.clock.Now().Add(closeLockWait)
	for _, lane := range c.lanes {
		if lane.closeDone == nil {
			locked, forced := lockBeforeContext(ctx, c.clock, &lane.channelMu, deadline)
			if !locked && !forced {
				return classify(op, driver.KindTransient, ctx.Err())
			}
			done := make(chan struct{})
			lane.closeDone = done
			closeFn := lane.channel.Close
			if hook := c.channelCloseHook; hook != nil {
				closeFn = func() error { return hook(lane) }
			}
			c.conn.startChannelCloseWithFinish(closeFn, func(error) {
				if locked {
					lane.channelMu.Unlock()
				}
				close(done)
			})
		}
		select {
		case <-lane.closeDone:
		case <-ctx.Done():
			return classify(op, driver.KindTransient, ctx.Err())
		}
	}
	return nil
}

func lockBeforeContext(ctx context.Context, clk clock.Clock, mu *sync.Mutex, deadline time.Time) (locked, deadlineReached bool) {
	for wait := time.Millisecond; ; wait = min(2*wait, 20*time.Millisecond) {
		if err := ctx.Err(); err != nil {
			return false, false
		}
		if mu.TryLock() {
			return true, false
		}
		if !clk.Now().Before(deadline) {
			return false, true
		}
		timer := clk.Timer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return false, false
		}
	}
}

// Drain stops new deliveries while keeping outstanding messages settleable.
func (c *consumer) Drain(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("drain", driver.KindTransient, err)
	}
	c.mu.Lock()
	if c.state >= teardownStopped {
		c.mu.Unlock()
		return nil
	}
	c.state = teardownDraining
	c.stopForwarders()
	lanes := append([]*lane(nil), c.lanes...)
	c.mu.Unlock()

	var drainErr error
	for _, lane := range lanes {
		if err := cancelConsumer(ctx, lane); err != nil && !errors.Is(err, amqp.ErrClosed) {
			drainErr = classifyAMQP("drain", driver.KindTransient, err)
			break
		}
	}
	c.forward.Wait()
	return drainErr
}

func (c *consumer) stopForwarders() {
	c.forwarderStopOnce.Do(func() { close(c.forwarderStopC) })
}

func (c *consumer) stopSignals() {
	c.stopForwarders()
	c.stoppedOnce.Do(func() { close(c.stoppedC) })
}

func (c *consumer) stopAndWait(ctx context.Context, op string, closeLanes bool) error {
	c.stopSignals()
	if closeLanes {
		if err := c.closeLanesWithContext(ctx, op); err != nil {
			return err
		}
	}
	if err := waitFor(ctx, op, &c.readers); err != nil {
		return err
	}
	if err := waitFor(ctx, op, &c.forward); err != nil {
		return err
	}
	return waitFor(ctx, op, &c.events)
}

func waitFor(ctx context.Context, op string, wg *sync.WaitGroup) error {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return teardownContextError(op, ctx.Err())
	}
}

// cancelConsumer runs outside the teardown WaitGroups because a stuck Cancel holds channelMu
// until channel close unblocks amqp091's Channel.call.
func cancelConsumer(ctx context.Context, lane *lane) error {
	result := make(chan error, 1)
	go func() {
		lane.channelMu.Lock()
		defer lane.channelMu.Unlock()
		if hook := lane.owner.cancelHook; hook != nil {
			hook()
		}
		result <- lane.channel.Cancel(lane.tag, false)
	}()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stop drains the consumer and closes its channels after every delivered message has been settled.
func (c *consumer) Stop(ctx context.Context) error {
	return c.teardown(ctx, "stop")
}

// Release abandons unsettled deliveries, closes the consumer, and lets RabbitMQ redeliver them.
func (c *consumer) Release(ctx context.Context) error {
	return c.teardown(ctx, "release")
}

func (c *consumer) teardown(ctx context.Context, op string) error {
	var prepared bool
	var prepareErr error
	for {
		c.mu.Lock()
		if c.state == teardownFinished {
			c.mu.Unlock()
			return nil
		}
		if c.state == teardownTearingDown {
			attempt := c.teardownDone
			c.mu.Unlock()
			select {
			case <-attempt:
				continue
			case <-ctx.Done():
				return teardownContextError(op, ctx.Err())
			}
		}
		stopped := c.state >= teardownStopped
		if op == "stop" && !stopped && prepared && prepareErr != nil {
			c.mu.Unlock()
			return prepareErr
		}
		if err := ctx.Err(); err != nil && (op != "stop" || !prepared || prepareErr != nil || stopped) {
			c.mu.Unlock()
			return teardownContextError(op, err)
		}
		if op == "stop" && !stopped {
			if !prepared {
				c.mu.Unlock()
				prepareErr = c.prepareStop(ctx)
				prepared = true
				continue
			}
			if count := len(c.settlers); count != 0 {
				c.mu.Unlock()
				return classify("stop", driver.KindFatal, fmt.Errorf("%w: %d outstanding messages", driver.ErrResourcesOutstanding, count))
			}
		}
		c.state = teardownTearingDown
		c.teardownDone = make(chan struct{})
		c.mu.Unlock()

		var err error
		if op == "stop" {
			if prepared && prepareErr == nil {
				err = c.closeLanesWithContext(context.Background(), "stop") //nolint:contextcheck // preserve Stop's unbounded final lane close after drain
			} else {
				err = c.closeLanesWithContext(ctx, "stop")
				if errors.Is(err, context.DeadlineExceeded) {
					err = teardownContextError("stop", errors.Unwrap(err))
				}
				if err == nil {
					err = c.stopAndWait(ctx, "stop", false)
				}
			}
		} else {
			err = c.stopAndWait(ctx, "release", true)
		}
		if err == nil {
			c.conn.removeConsumer(c)
			close(c.messages)
			c.errors.close()
		}
		c.mu.Lock()
		if err == nil {
			c.state = teardownFinished
		} else {
			c.state = teardownStopped
		}
		close(c.teardownDone)
		c.mu.Unlock()
		return err
	}
}

func (c *consumer) prepareStop(ctx context.Context) error {
	if err := c.Drain(ctx); err != nil {
		if errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, driver.ErrDrainTimeout) {
			return teardownContextError("stop", err)
		}
		return err
	}
	c.mu.Lock()
	claimed := c.state >= teardownStopped
	c.mu.Unlock()
	if claimed {
		return nil
	}
	return c.stopAndWait(ctx, "stop", false)
}

func teardownContextError(op string, err error) error {
	if op == "stop" && errors.Is(err, context.DeadlineExceeded) {
		err = fmt.Errorf("%w: %w", driver.ErrDrainTimeout, err)
	}
	return classify(op, driver.KindTransient, err)
}
