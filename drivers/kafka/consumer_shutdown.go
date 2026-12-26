package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/bktrung/brokerkit/driver"
)

// requestLeave starts the one bounded group leave this consumer makes. It never blocks, so
// callers may hold c.mu. It must stay asynchronous: rebalance callbacks reach it, and the leave
// waits for the group loop, which waits for the callback to return. The leave runs once, so
// every later wait sees the same outcome.
func (c *consumer) requestLeave() {
	if !c.leaveRequested.CompareAndSwap(false, true) {
		return
	}
	// The leave stores the last positions itself, in the revoke callback it runs.
	c.stopRecommit()
	go func() {
		defer close(c.leaveDone)
		if c.leaveErr = c.leaveFn(c.leaveCtx); c.leaveErr != nil {
			c.sendError(classify("consumer.leave", kafkaErrorKind(c.leaveErr), c.leaveErr))
		}
	}()
}

// waitForLeave waits for the leave, which starts once everything is settled and no rebalance callback
// is in progress. finished means the leave is over and leaveErr is its
// outcome. Not finished means ctx ended first and the leave is still running, so a later call
// can observe it. The error alone cannot tell the two apart: the leave has its own timeout, so a
// finished leave can also fail with a context error.
func (c *consumer) waitForLeave(ctx context.Context) (finished bool, leaveErr error) {
	c.mu.Lock()
	c.leaveWhenSettledLocked()
	c.mu.Unlock()
	select {
	case <-c.leaveDone:
		return true, c.leaveErr
	case <-ctx.Done():
	}
	// Both cases can be ready when the leave finishes as ctx ends, and select picks at random.
	// Prefer the finished leave: reporting ctx instead would skip the teardown it allows.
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
	// The coordinator does not know this member: it expired, or shutdown came before its join
	// completed, as in a rolling deploy. That is the state a leave wants. Other codes stay
	// errors, including FENCED_INSTANCE_ID.
	if errors.Is(err, kerr.UnknownMemberID) {
		return nil
	}
	return err
}

// outstandingLocked counts deliveries that still hold up a stop. Those of a closed ownership do not:
// their records belong to someone else now.
func (c *consumer) outstandingLocked() int {
	count := 0
	for _, o := range c.owned {
		count += o.outstanding
	}
	return count
}

func (c *consumer) leaveWhenSettledLocked() {
	if c.draining && c.callbacks == 0 && c.outstandingLocked() == 0 {
		c.requestLeave()
	}
}

// beginDrain marks the consumer draining, which ends admission, cancels polling, pauses topics, and
// waits for the poll loop to exit.
func (c *consumer) beginDrain(ctx context.Context, operation string) (alreadyStopped bool, err error) {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return true, nil
	}
	if !c.draining {
		c.draining = true
		c.cancelPoll()
		// Pause before waiting for the poll loop, so a poll that races the cancel does not pick
		// up more records.
		c.client.PauseFetchTopics(c.destinations...)
	}
	c.mu.Unlock()
	return false, c.waitPoll(ctx, operation, c.pollDone)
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

// completeShutdown closes the consumer once its leave has finished, even when the leave failed.
// The broker expires the member on its session timeout anyway, and the leave is not retried, so
// staying registered would only make conn.Close refuse forever. The leave error still reaches
// the caller. If another caller already stopped the consumer, this returns nil after that stop
// completes.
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

// drain is Drain's body. leaveFinished tells a leave that reached an outcome from a wait that
// ctx ended. False with a nil error means it waited on no leave.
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
	leaveNow := c.outstandingLocked() == 0 && !c.leaveRequested.Load()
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
	// A drain whose leave finished with an error goes on to teardown; see completeShutdown. Any
	// other drain error returns here and keeps the consumer registered, so a later Stop or
	// Release can complete the leave.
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
	if count := c.outstandingLocked(); count != 0 {
		c.mu.Unlock()
		return classify("stop", driver.KindFatal, fmt.Errorf("%w: %d outstanding messages", driver.ErrResourcesOutstanding, count))
	}
	c.mu.Unlock()

	leaveFinished, leaveErr := c.waitForLeave(ctx)
	if !leaveFinished {
		return stopContextError(leaveErr)
	}
	c.mu.Lock()
	leaveErr = errors.Join(c.stopErr, leaveErr)
	c.mu.Unlock()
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
	c.mu.Lock()
	close(c.messages) // stopped is set, so no admission can send any more
	c.mu.Unlock()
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

// Release closes the consumer without waiting for unsettled deliveries, whose offsets are not
// committed. With nothing unsettled it stores what was finished, like Stop. It only logs a position it
// could not store: Release promises none, and an error would turn the repair of a consumer into a new
// connection.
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
	c.mu.Lock()
	abandoned := c.outstandingLocked() > 0
	if abandoned {
		for _, o := range slices.Collect(maps.Values(c.owned)) {
			c.abandonLocked(o)
		}
	}
	c.mu.Unlock()

	leaveFinished, leaveErr := c.waitForLeave(ctx)
	if !leaveFinished {
		return classify("release", kafkaErrorKind(leaveErr), leaveErr)
	}
	c.mu.Lock()
	stopErr := c.stopErr
	c.mu.Unlock()
	if stopErr != nil && !abandoned {
		c.conn.log().Warn("released a Kafka consumer before its last positions were stored; those records are delivered again", "error", stopErr)
	}
	return c.completeShutdown(ctx, "release", leaveErr)
}
