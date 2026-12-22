package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/bktrung/brokerkit/driver"
)

// requestLeave starts the one bounded group leave this consumer makes. It never
// blocks, so callers may hold c.mu.
func (c *consumer) requestLeave() {
	if !c.leaveRequested.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer close(c.leaveDone)
		if c.leaveErr = c.leaveFn(c.leaveCtx); c.leaveErr != nil {
			c.sendError(classify("consumer.leave", kafkaErrorKind(c.leaveErr), c.leaveErr))
		}
	}()
}

func (c *consumer) waitForLeave(ctx context.Context) (finished bool, leaveErr error) {
	c.requestLeave()
	select {
	case <-c.leaveDone:
		return true, c.leaveErr
	case <-ctx.Done():
	}
	// Prefer a completed leave over a simultaneous ctx cancellation.
	select {
	case <-c.leaveDone:
		return true, c.leaveErr
	default:
		return false, ctx.Err()
	}
}

func (c *consumer) leaveGroup(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, c.settleBound())
	defer cancel()
	var err error
	if c.staticMembership && c.instanceID != "" {
		err = c.leaveStatic(ctx, c.group, c.instanceID)
	} else {
		err = c.leaveDynamic(ctx)
	}
	if errors.Is(err, kerr.UnknownMemberID) {
		return nil
	}
	return err
}

func (c *consumer) stopForwarders() {
	c.forwarderStopOnce.Do(func() { close(c.forwarderStopC) })
}

func (c *consumer) leaveWhenSettledLocked() {
	if c.draining && len(c.settlers) == 0 {
		c.requestLeave()
	}
}

// beginDrain stops forwarders, marks the consumer draining under deliveryMu+mu,
// cancels polling, pauses topics, and waits for the poll loop to exit.
func (c *consumer) beginDrain(ctx context.Context, operation string) (alreadyStopped bool, err error) {
	c.stopForwarders()
	// Stop blocked handOff sends before locking deliveryMu so draining cannot
	// return while a sender still races Messages vs forwarderStopC.
	c.deliveryMu.Lock()
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		c.deliveryMu.Unlock()
		return true, nil
	}
	if !c.draining {
		c.draining = true
		c.cancelPoll()
		c.client.PauseFetchTopics(c.destinations...)
	}
	pollDone := c.pollDone
	c.mu.Unlock()
	c.deliveryMu.Unlock()
	return false, c.waitPoll(ctx, operation, pollDone)
}

func (c *consumer) waitStopDone(ctx context.Context, operation string) (bool, error) {
	c.mu.Lock()
	if !c.stopped {
		c.mu.Unlock()
		return false, nil
	}
	stopDone := c.stopDone
	c.mu.Unlock()
	select {
	case <-stopDone:
		return true, nil
	case <-ctx.Done():
		return true, shutdownContextError(operation, ctx.Err())
	}
}

func (c *consumer) completeShutdown(ctx context.Context, operation string, leaveErr error) error {
	c.mu.Lock()
	if c.stopped {
		stopDone := c.stopDone
		c.mu.Unlock()
		select {
		case <-stopDone:
			return nil
		case <-ctx.Done():
			return shutdownContextError(operation, ctx.Err())
		}
	}
	c.stopped = true
	c.mu.Unlock()

	c.closeTeardown(ctx)
	if leaveErr != nil {
		if operation == "stop" {
			return stopContextError(leaveErr)
		}
		return classify(operation, kafkaErrorKind(leaveErr), leaveErr)
	}
	return nil
}

func shutdownContextError(operation string, err error) error {
	if operation == "stop" {
		return stopContextError(err)
	}
	return classify(operation, driver.KindTransient, err)
}

// Drain stops fetching new messages while keeping outstanding messages settleable.
func (c *consumer) Drain(ctx context.Context) error {
	_, err := c.drain(ctx)
	return err
}

func (c *consumer) drain(ctx context.Context) (leaveFinished bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, classify("drain", driver.KindTransient, err)
	}
	alreadyStopped, err := c.beginDrain(ctx, "drain")
	if alreadyStopped || err != nil {
		return false, err
	}
	c.mu.Lock()
	// A leave the last settlement already started reports through Errors and
	// Stop; Drain does not wait for it.
	leaveNow := len(c.settlers) == 0 && !c.leaveRequested.Load()
	c.mu.Unlock()
	if leaveNow {
		finished, leaveErr := c.waitForLeave(ctx)
		if leaveErr != nil {
			return finished, classify("drain", kafkaErrorKind(leaveErr), leaveErr)
		}
		return finished, nil
	}
	return false, nil
}

func (c *consumer) waitPoll(ctx context.Context, operation string, pollDone <-chan struct{}) error {
	select {
	case <-pollDone:
		return nil
	case <-ctx.Done():
		return classify(operation, driver.KindTransient, ctx.Err())
	}
}

// Stop drains the consumer and closes its channels after every delivered message settles.
func (c *consumer) Stop(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return stopContextError(err)
	}
	drainFinished, drainErr := c.drain(ctx)
	if drainErr != nil && !drainFinished {
		if errors.Is(drainErr, context.DeadlineExceeded) && !errors.Is(drainErr, driver.ErrDrainTimeout) {
			return classify("stop", driver.KindTransient, fmt.Errorf("%w: %w", driver.ErrDrainTimeout, drainErr))
		}
		return drainErr
	}
	if done, err := c.waitStopDone(ctx, "stop"); done {
		return err
	}
	c.mu.Lock()
	if count := len(c.settlers); count != 0 {
		c.mu.Unlock()
		return classify("stop", driver.KindFatal, fmt.Errorf("%w: %d outstanding messages", driver.ErrResourcesOutstanding, count))
	}
	c.mu.Unlock()

	leaveFinished, leaveErr := c.waitForLeave(ctx)
	if !leaveFinished {
		return stopContextError(leaveErr)
	}
	return c.completeShutdown(ctx, "stop", leaveErr)
}

func (c *consumer) closeTeardown(ctx context.Context) {
	if c.client != nil {
		c.client.AllowRebalance()
	}
	if c.client != nil {
		c.client.Close()
	}
	c.closeBacklogClient()
	c.conn.removeConsumer(c)
	if c.synthesizedGroup {
		if err := c.deleteGroup(ctx); err != nil {
			c.sendError(err)
		}
	}
	c.errorsMu.Lock()
	if !c.errorsClosed {
		c.errorsClosed = true
		close(c.errors)
	}
	c.errorsMu.Unlock()
	c.deliveryMu.Lock()
	close(c.messages)
	c.deliveryMu.Unlock()
	close(c.stopDone)
}

func stopContextError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return classify("stop", driver.KindTransient, fmt.Errorf("%w: %w", driver.ErrDrainTimeout, err))
	}
	return classify("stop", driver.KindTransient, err)
}

func (c *consumer) deleteGroup(ctx context.Context) error {
	response, err := kadm.NewClient(c.conn.client).DeleteGroup(ctx, c.group)
	if err != nil {
		if errors.Is(err, kerr.GroupIDNotFound) {
			return nil
		}
		return classify("consumer.delete_group", kafkaErrorKind(err), err)
	}
	if response.Err != nil && !errors.Is(response.Err, kerr.GroupIDNotFound) {
		return classify("consumer.delete_group", kafkaErrorKind(response.Err), response.Err)
	}
	return nil
}

// Release abandons unsettled deliveries without committing their offsets and closes the consumer.
func (c *consumer) Release(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("release", driver.KindTransient, err)
	}
	alreadyStopped, err := c.beginDrain(ctx, "release")
	if alreadyStopped {
		_, waitErr := c.waitStopDone(ctx, "release")
		return waitErr
	}
	if err != nil {
		return err
	}
	c.assignmentMu.Lock()
	c.mu.Lock()
	trackers := c.detachAllTrackersLocked()
	c.mu.Unlock()
	c.assignmentMu.Unlock()
	for _, tracker := range trackers {
		tracker.Drop()
	}

	leaveFinished, leaveErr := c.waitForLeave(ctx)
	if !leaveFinished {
		return classify("release", kafkaErrorKind(leaveErr), leaveErr)
	}
	return c.completeShutdown(ctx, "release", leaveErr)
}
