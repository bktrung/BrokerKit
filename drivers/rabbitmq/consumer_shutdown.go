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

// teardownState is ordered. From teardownStopped on, nothing is admitted. teardownTearingDown has
// one owner, which closes lanes, joins, unregisters and closes the outputs. If that attempt fails,
// the state goes back to teardownStopped and Stop or Release can retry it.
type teardownState uint8

const (
	teardownOpen teardownState = iota
	teardownDraining
	teardownStopped
	teardownTearingDown
	teardownFinished
)

// closeLockWait is one budget shared by all lanes, not a wait per lane.
const closeLockWait = time.Second

// closeLanesWithContext closes each lane once under channelMu when free (up to closeLockWait across
// all lanes). Close is itself an RPC and AMQP does not correlate replies, so an overlapping Cancel
// could take its close-ok and leave Close waiting forever. A lock still held after the budget means
// a stuck RPC, which only the close can unblock, so Close then goes ahead without the lock.
// closeDone stays set, so a later teardown joins the same close and does not send another.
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

// lockBeforeContext takes mu unless ctx ends first. deadlineReached tells the caller that mu is
// still held at the deadline and that it should proceed without it.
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
	// Needs no bound: forwarderStopC is closed above, and every place emitMessages can block
	// watches it. Removing one of those escapes would hang Drain here.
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

// stopAndWait closes the lanes, when asked to, before the joins. That requeues their unacked
// deliveries and ends the deliveries channels the readers range over.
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

// waitFor is the one place the teardown joins are bounded, so they all react to ctx in the same
// way.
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

// cancelConsumer bounds the caller's wait, not the Cancel RPC, which takes no context. It runs
// outside the teardown WaitGroups because a stuck Cancel holds channelMu until channel close
// unblocks amqp091's Channel.call. Joining it before closing the lane would wait on the very RPC
// that the close has to unblock.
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
// It returns an error while messages remain unsettled. Concurrent Stop and Release calls share one
// teardown, each waiting under its own context.
func (c *consumer) Stop(ctx context.Context) error {
	return c.teardown(ctx, "stop")
}

// Release abandons unsettled deliveries, closes the consumer, and lets RabbitMQ redeliver them.
// A Release that fails can be retried.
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
			// Another call owns the teardown. Wait for it rather than report success early: the consumer
			// stays registered on the connection until it ends. It may also fail on its own context, so
			// look at the state again after waking.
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
		// A Stop that finished its drain and joins must still close its channels, even if its deadline
		// passed since then.
		if err := ctx.Err(); err != nil && (op != "stop" || !prepared || prepareErr != nil || stopped) {
			c.mu.Unlock()
			return teardownContextError(op, err)
		}
		if op == "stop" && !stopped {
			if !prepared {
				c.mu.Unlock()
				// This runs outside c.mu, so a Release may claim the teardown meanwhile. Loop to look at
				// the state again before returning the drain result or refusing abandoned settlements.
				prepareErr = c.prepareStop(ctx)
				prepared = true
				continue
			}
			if count := len(c.settlers); count != 0 {
				c.mu.Unlock()
				return classify("stop", driver.KindFatal, fmt.Errorf("%w: %d outstanding messages", driver.ErrResourcesOutstanding, count))
			}
		}
		// The outstanding check and this claim share c.mu. A Release that claimed and then failed left
		// the state stopped, which skips that check: its lane closes already chose redelivery.
		c.state = teardownTearingDown
		c.teardownDone = make(chan struct{})
		c.mu.Unlock()

		var err error
		if op == "stop" {
			if prepared && prepareErr == nil {
				err = c.closeLanesWithContext(context.Background(), "stop") //nolint:contextcheck // preserve Stop's unbounded final lane close after drain
			} else {
				// Taking over from a failed Release. Join the close it started and close the other lanes
				// before the joins, because a reader ends only when its lane closes.
				err = c.closeLanesWithContext(ctx, "stop")
				if errors.Is(err, context.DeadlineExceeded) {
					// The error is already classified; replace that layer instead of nesting another.
					err = teardownContextError("stop", errors.Unwrap(err))
				}
				if err == nil {
					err = c.stopAndWait(ctx, "stop", false)
				}
			}
		} else {
			// Close the lanes first, so the broker requeues what the application never received.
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
	// A Release can claim the teardown after Stop's first look at the state and before Drain takes
	// c.mu. Drain then cancelled nothing. If that Release failed while closing one lane, the readers
	// of the others are still open, so do not wait for them here.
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
