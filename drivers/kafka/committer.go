package kafka

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

const (
	recommitInterval  = 500 * time.Millisecond
	stuckAfter        = 30 * time.Second
	finalCommitRetry  = 20 * time.Millisecond
	commitOutageNone  = 0
	commitOutageRetry = 1 // reported as a notification, because the driver keeps retrying
	commitOutageFinal = 2 // reported with its own kind, because a retry cannot fix it
)

var (
	// errCommitAbandoned marks waiters whose round was cancelled for a reason that is not theirs:
	// the sender's context ended, or a revoke needed the turn. Each of them tries again.
	errCommitAbandoned = errors.New("kafka: offset commit abandoned by its sender")

	errCommitBound = errors.New("kafka: offset commit did not finish in time")
)

// commitSender sends one offset commit request and returns per-partition errors. A partition
// missing from the result committed.
type commitSender func(ctx context.Context, points map[partitionKey]commitPoint) map[partitionKey]error

// offsetCommitter sends one commit request at a time, without a background goroutine for it:
// whichever caller takes the turn sends the current commit point of every partition, and answers
// everyone the round covered. franz-go runs one commit at a time anyway, so one request per
// settlement would put all settlements in a line, each behind a broker round trip.
//
// A round reads the points when it starts to send, so a stored position never goes backwards. No
// lock is held during the round trip.
type offsetCommitter struct {
	turn chan struct{} // holds one token while a round is in progress

	// The fields below are guarded by consumer.mu.
	cancelRound context.CancelCauseFunc // ends the round in progress
	final       chan struct{}           // set while a revoke needs the turn, and closed after it
	outage      int                     // what was reported since the last commit that succeeded
}

// commitWaiter is a settlement waiting for the broker to store a position above offset.
type commitWaiter struct {
	offset int64
	tried  bool // the round in progress carries it
	done   chan error
}

// await returns once the broker has stored a position above offset, or with the error the broker or
// the client gave the round that tried to. A round that only ran out of time is no such error:
// franz-go holds back every commit while the group joins, and that can take longer than a round may.
// The waiter then tries again for as long as its own context lasts.
func (c *consumer) await(ctx context.Context, o *ownership, offset int64) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Decide and register in one critical section. A waiter added after the ownership got its
		// final answer would hang its worker, because the core's context has no deadline.
		c.mu.Lock()
		if o.committed > offset {
			c.mu.Unlock()
			return nil
		}
		if o.answered {
			c.mu.Unlock()
			return ErrRevoked
		}
		w := &commitWaiter{offset: offset, done: make(chan error, 1)}
		o.waiters = append(o.waiters, w)
		c.mu.Unlock()
		err := c.waitForCommit(ctx, o, w)
		if !errors.Is(err, errCommitAbandoned) && !errors.Is(err, errCommitBound) {
			return err
		}
	}
}

func (c *consumer) waitForCommit(ctx context.Context, o *ownership, w *commitWaiter) error {
	turn := c.committer.turn
	for {
		select {
		case err := <-w.done:
			return err
		case turn <- struct{}{}:
			var final <-chan struct{}
			c.mu.Lock()
			if o.closed {
				// Whoever closed the ownership answers. Taking turns would only delay it.
				turn = nil
			}
			c.mu.Unlock()
			if turn != nil && len(w.done) == 0 {
				final = c.round(ctx)
			}
			<-c.committer.turn
			if final != nil {
				select {
				case <-final:
				case err := <-w.done:
					return err
				case <-ctx.Done():
				}
			}
		case <-ctx.Done():
			c.mu.Lock()
			o.waiters = slices.DeleteFunc(o.waiters, func(other *commitWaiter) bool { return other == w })
			c.mu.Unlock()
			select {
			case err := <-w.done:
				if err == nil {
					return nil
				}
			default:
			}
			return ctx.Err()
		}
	}
}

// round sends the current commit points of all partitions and answers the waiters it covered. The
// caller holds the turn. When a revoke needs the turn, round sends nothing and returns the channel
// that closes once the revoke is done.
func (c *consumer) round(ctx context.Context) (final <-chan struct{}) {
	c.mu.Lock()
	if c.committer.final != nil {
		final = c.committer.final
		c.mu.Unlock()
		return final
	}
	points := make(map[partitionKey]commitPoint)
	var tried []*ownership
	for key, o := range c.owned {
		if !o.unconfirmed() {
			continue
		}
		points[key] = o.point()
		tried = append(tried, o)
		for _, w := range o.waiters {
			w.tried = true
		}
	}
	if len(points) == 0 {
		c.mu.Unlock()
		return nil
	}
	// Waiters start another round when this one runs out of time, so a tiny bound would spin.
	bound := max(c.commitBound(), recommitInterval)
	roundCtx, cancel := c.boundContext(ctx, bound)
	defer cancel(nil)
	c.committer.cancelRound = cancel
	c.mu.Unlock()

	results := c.commitFn(roundCtx, points)

	c.mu.Lock()
	defer c.mu.Unlock()
	c.committer.cancelRound = nil
	var failed error
	abandoned := false
	for _, o := range tried {
		err := results[o.key]
		if err != nil && roundCtx.Err() != nil && isContextError(err) {
			err = errCommitAbandoned
			if errors.Is(context.Cause(roundCtx), errCommitBound) {
				err = fmt.Errorf("%w: not stored after %s, still trying", errCommitBound, bound)
			}
		}
		raised := false
		if err == nil {
			raised = o.confirmed(points[o.key].offset)
		} else if errors.Is(err, errCommitAbandoned) {
			abandoned = true
		} else if failed == nil || commitErrorKind(err) != driver.KindNotification {
			failed = err
		}
		o.answerCovered()
		if err != nil && !o.closed {
			o.failTried(err)
		}
		if raised {
			c.admitAfterLocked(o.key)
		}
	}
	if failed != nil || !abandoned {
		c.reportCommitLocked("consumer.commit", failed)
	}
	return nil
}

// commitFinally stores what the revoked ownerships finished, so the next owner starts at the first
// record this consumer did not finish. It retries until commitBound ends, and returns an error when
// a position is still not stored by then. It returns at the bound even if a request hangs. An
// abandoned request carries only finished records, so it cannot skip one if it still lands.
func (c *consumer) commitFinally(ctx context.Context, revoked []*ownership) error {
	c.mu.Lock()
	if !slices.ContainsFunc(revoked, (*ownership).unconfirmed) {
		c.mu.Unlock()
		return nil
	}
	bounded, cancel := c.boundContext(ctx, c.commitBound())
	defer cancel(nil)
	final := make(chan struct{})
	c.committer.final = final
	if c.committer.cancelRound != nil {
		// The final commit sends the same points, so do not wait for a round that may hang.
		c.committer.cancelRound(errCommitAbandoned)
	}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.committer.final = nil
		c.mu.Unlock()
		close(final)
	}()

	var lastErr error // guarded by c.mu
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case c.committer.turn <- struct{}{}:
		case <-bounded.Done():
			return
		}
		defer func() { <-c.committer.turn }()
		for bounded.Err() == nil {
			c.mu.Lock()
			points := make(map[partitionKey]commitPoint)
			for _, o := range revoked {
				if o.unconfirmed() {
					points[o.key] = o.point()
				}
			}
			c.mu.Unlock()
			if len(points) == 0 {
				return
			}
			results := c.commitFn(bounded, points)
			c.mu.Lock()
			for _, o := range revoked {
				point, sent := points[o.key]
				if !sent {
					continue
				}
				if err := results[o.key]; err == nil {
					o.confirmed(point.offset)
				} else if !isContextError(err) || lastErr == nil {
					lastErr = err
				}
			}
			c.mu.Unlock()
			_ = c.clock.Sleep(bounded, c.finalRetryDelay(revoked))
		}
	}()
	select {
	case <-done:
	case <-bounded.Done():
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !slices.ContainsFunc(revoked, (*ownership).unconfirmed) {
		c.reportCommitLocked("consumer.revoke", nil)
		return nil
	}
	err := fmt.Errorf("%w: gave up after %s", errCommitBound, c.commitBound())
	if lastErr != nil {
		err = fmt.Errorf("%w: %w", err, lastErr)
	}
	c.reportCommitLocked("consumer.revoke", err)
	return err
}

// finalRetryDelay is zero once nothing is left to retry.
func (c *consumer) finalRetryDelay(revoked []*ownership) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	if slices.ContainsFunc(revoked, (*ownership).unconfirmed) {
		return finalCommitRetry
	}
	return 0
}

// recommitLoop sends commit points that no settlement will send again: after a failed commit on a
// partition that has gone quiet, and for the first offset of a new assignment. It also reports
// partitions that do not move. It keeps running during a drain, while handlers still do, and ends when
// the leave starts.
func (c *consumer) recommitLoop(ctx context.Context) {
	ticker := c.clock.Ticker(recommitInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		c.mu.Lock()
		c.offerReportsLocked()
		c.reportStuckLocked()
		waiting := false
		for _, o := range c.owned {
			waiting = waiting || o.unconfirmed()
		}
		c.mu.Unlock()
		if !waiting {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case c.committer.turn <- struct{}{}:
			c.round(ctx)
			<-c.committer.turn
		}
	}
}

// reportStuckLocked reports the partitions whose commit point has stood still in front of other records for
// stuckAfter, whatever the reason: a hung handler, a busy key, or no free worker. One error lists all of
// them, because one slow dependency can block every partition and the error buffer is small. A partition
// is reported again only after its commit point moved.
func (c *consumer) reportStuckLocked() {
	now := c.currentTime()
	var stuck []*ownership
	for key, o := range c.owned {
		if _, watch := o.blocked(); !watch || c.userPaused[key.destination] {
			o.stuckSince = time.Time{}
			continue
		}
		if o.stuckSince.IsZero() {
			o.stuckSince = now
		}
		if !o.stuckReported && now.Sub(o.stuckSince) >= stuckAfter {
			stuck = append(stuck, o)
		}
	}
	if len(stuck) == 0 {
		return
	}
	slices.SortFunc(stuck, func(a, b *ownership) int {
		return cmp.Or(cmp.Compare(a.key.destination, b.key.destination), cmp.Compare(a.key.partition, b.key.partition))
	})
	details := make([]string, len(stuck))
	for i, o := range stuck {
		behind, _ := o.blocked()
		details[i] = fmt.Sprintf("%s/%d at offset %d for %s with %d later records fetched",
			o.key.destination, o.key.partition, o.entries[0].offset, now.Sub(o.stuckSince).Round(time.Second), behind)
	}
	err := fmt.Errorf("kafka: partitions do not move past an unfinished record: %s", strings.Join(details, "; "))
	// The next check builds a fresh report if the buffer has no room for this one.
	if c.sendError(classify("consumer.progress", driver.KindNotification, err)) {
		for _, o := range stuck {
			o.stuckReported = true
		}
	}
}

// boundContext ends ctx with the cause errCommitBound after bound, measured on the consumer's clock.
// The caller must call cancel.
func (c *consumer) boundContext(ctx context.Context, bound time.Duration) (context.Context, context.CancelCauseFunc) {
	ctx, cancel := context.WithCancelCause(ctx)
	if bound <= 0 {
		cancel(errCommitBound)
		return ctx, cancel
	}
	timer := c.clock.Timer(bound)
	go func() {
		defer timer.Stop()
		select {
		case <-timer.C:
			cancel(errCommitBound)
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// answerCovered releases every waiter whose record the stored position has passed.
func (o *ownership) answerCovered() {
	o.answer(func(w *commitWaiter) bool { return w.offset < o.committed }, nil)
}

func (o *ownership) failTried(err error) {
	o.answer(func(w *commitWaiter) bool { return w.tried }, err)
}

// answerAll gives the closed ownership's waiters their final answer. A later settlement gets it
// from await.
func (o *ownership) answerAll() {
	o.answerCovered()
	o.answer(func(*commitWaiter) bool { return true }, ErrRevoked)
	o.answered = true
}

func (o *ownership) answer(match func(*commitWaiter) bool, err error) {
	o.waiters = slices.DeleteFunc(o.waiters, func(w *commitWaiter) bool {
		if !match(w) {
			return false
		}
		w.done <- err
		return true
	})
}

// reportCommitLocked reports a failed commit once per outage. The driver retries every error that a
// retry can fix, so it reports those as notifications: the core replaces the consumer on a transient
// error, and ends the subscription on a missing destination, which Kafka also answers while a
// coordinator is catching up.
func (c *consumer) reportCommitLocked(operation string, err error) {
	if err == nil {
		c.committer.outage = commitOutageNone
		return
	}
	kind, outage := commitErrorKind(err), commitOutageFinal
	if kind == driver.KindNotification {
		outage = commitOutageRetry
	}
	if outage > c.committer.outage {
		c.committer.outage = outage
		c.sendError(classify(operation, kind, err))
	}
}

func commitErrorKind(err error) driver.Kind {
	if kind := kafkaErrorKind(err); kind == driver.KindPermission || kind == driver.KindFatal {
		return kind
	}
	return driver.KindNotification
}

func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func failAll(points map[partitionKey]commitPoint, err error) map[partitionKey]error {
	results := make(map[partitionKey]error, len(points))
	for key := range points {
		results[key] = err
	}
	return results
}
