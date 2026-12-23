package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

func (c *consumer) detachAllTrackersLocked() []*ackTracker {
	trackers := make([]*ackTracker, 0, len(c.trackers))
	for key, tracker := range c.trackers {
		trackers = append(trackers, tracker)
		delete(c.trackers, key)
	}
	clear(c.settlers)
	c.signalSettlerDoneLocked()
	clear(c.requeued)
	clear(c.unsettled)
	c.admitted = 0
	clear(c.partitionPauses)
	clear(c.pending)
	clear(c.heldUntil)
	c.syncHeadTimerLocked()
	clear(c.owned)
	return trackers
}

// trackerForLocked returns the partition's tracker, building one on the first record of an
// ownership. A revoke detaches the tracker, so a new assignment never inherits the commit point
// of an ownership that ended.
func (c *consumer) trackerForLocked(record *kgo.Record) *ackTracker {
	key := partitionKey{destination: record.Topic, partition: record.Partition}
	if tracker := c.trackers[key]; tracker != nil {
		return tracker
	}
	if c.trackers == nil {
		c.trackers = make(map[partitionKey]*ackTracker)
	}
	tracker := newAckTracker(c.trackerBaseLocked(key, record.Offset))
	c.trackers[key] = tracker
	return tracker
}

// trackerBaseLocked returns the lowest offset this consumer still owes a delivery for. A higher
// base would mark a queued record as already settled: deliverHead would skip it, and later
// commits would pass over it and lose it.
func (c *consumer) trackerBaseLocked(key partitionKey, base int64) int64 {
	for _, pending := range c.pending[key] {
		if pending.Offset < base {
			base = pending.Offset
		}
	}
	return base
}

func (c *consumer) sendRebalanceError(event string, partitions map[string][]int32) {
	if len(partitions) == 0 {
		return
	}
	c.mu.Lock()
	intentionalClose := c.draining || c.stopped
	c.mu.Unlock()
	if intentionalClose {
		return
	}
	c.sendError(classify("consumer", driver.KindNotification, fmt.Errorf("kafka partitions %s: %v", event, partitions)))
}

type revokedAssignment struct {
	key     partitionKey
	tracker *ackTracker
}

// dropTracker marks one partition not owned and detaches its tracker. It releases the slots
// nothing here can settle any more: a queued requeue will not be redelivered by this consumer,
// and a delivery still in messages never reached a caller. A delivery the caller holds keeps its
// slot, because its settlement is what the revoke waits for.
func (c *consumer) dropTracker(destination string, partition int32) *ackTracker {
	c.deliveryMu.Lock()
	defer c.deliveryMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	key := partitionKey{destination: destination, partition: partition}
	delete(c.owned, key)
	tracker := c.trackers[key]
	delete(c.trackers, key)
	delete(c.pending, key)
	delete(c.heldUntil, key)
	delete(c.partitionPauses, key)
	queuedRequeues := c.requeued[key]
	delete(c.requeued, key)
	c.syncHeadTimerLocked()
	if queuedRequeues > 0 {
		c.releaseSlotsLocked(destination, queuedRequeues)
	}
	buffered := c.discardBufferedLocked(key)
	for _, s := range buffered {
		// The caller leaves the group, after a revoke has committed.
		c.finishSettlerLocked(s, false)
	}
	return tracker
}

// discardBufferedLocked removes key's unread deliveries from messages and puts the others back
// in order. The caller holds deliveryMu, so no delivery is between its charge and its send.
// Putting them back cannot block, because the channel held all of them a moment ago.
func (c *consumer) discardBufferedLocked(key partitionKey) []*settler {
	buffered := make([]*settler, 0, 1)
	var kept []driver.InboundMessage
drain:
	for {
		select {
		case message, ok := <-c.messages:
			if !ok {
				break drain
			}
			if s, ok := message.Settle.(*settler); ok && s.key == key {
				buffered = append(buffered, s)
				continue
			}
			kept = append(kept, message)
		default:
			break drain
		}
	}
	for _, message := range kept {
		c.messages <- message
	}
	return buffered
}

func (c *consumer) unown(partitions map[string][]int32) []revokedAssignment {
	revoked := make([]revokedAssignment, 0, len(partitions))
	for topic, partitionList := range partitions {
		for _, partition := range partitionList {
			key := partitionKey{destination: topic, partition: partition}
			revoked = append(revoked, revokedAssignment{key: key, tracker: c.dropTracker(topic, partition)})
		}
	}
	return revoked
}

func (c *consumer) revokeTrackers(revoked []revokedAssignment) {
	for _, assignment := range revoked {
		if assignment.tracker != nil {
			assignment.tracker.Drop()
		}
	}
}

var errRevokeCommitBound = errors.New("kafka: revoke commit bound expired")

// commitSettledPrefix commits what each revoked ownership settled, so the next owner starts at
// the first record this consumer did not finish. It reads the points after the wait and after
// Drop, so settlements made during the wait are included.
//
// It has its own bound: rebalanceDrainTimeout is the handler wait, and a slow commit must not
// push the callback past the rebalance timeout. A commit that fails or runs out of time is
// reported and otherwise ignored, because the next owner redelivers from the offset the broker
// has.
func (c *consumer) commitSettledPrefix(ctx context.Context, revoked []revokedAssignment) {
	points := make(map[partitionKey]int64, len(revoked))
	for _, assignment := range revoked {
		// A partition with no tracker delivered nothing. Sending it as offset 0 would move its
		// committed offset back to the start.
		if assignment.tracker != nil {
			points[assignment.key] = assignment.tracker.CommitPoint()
		}
	}
	if len(points) == 0 {
		return
	}
	bound := c.commitBound()
	if bound <= 0 {
		c.reportRevokeCommitExpired(points, bound)
		return
	}
	commitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	timer := c.clock.Timer(bound)
	defer timer.Stop()
	done := make(chan map[partitionKey]error, 1)
	go func() { done <- c.committer.sendDirect(commitCtx, points, c.commitFn) }()
	select {
	case results := <-done:
		for key := range points {
			if err := results[key]; err != nil {
				c.sendError(classify("consumer.revoke", kafkaErrorKind(err), err))
			}
		}
	case <-timer.C:
		// Return on the timer without waiting for the sender. The abandoned request carries only
		// settled offsets, so it cannot skip an unhandled record if it still lands.
		cancel()
		c.reportRevokeCommitExpired(points, bound)
	}
}

func (c *consumer) reportRevokeCommitExpired(points map[partitionKey]int64, bound time.Duration) {
	err := classify("consumer.revoke", driver.KindTransient, fmt.Errorf("%w after %s", errRevokeCommitBound, bound))
	for range points {
		c.sendError(err)
	}
}

func (c *consumer) settleBound() time.Duration {
	if c.rebalanceDrainTimeout > 0 {
		return c.rebalanceDrainTimeout
	}
	return defaultKafkaRebalanceDrainTimeout
}

// commitBound is one third of settleBound so wait+commit stays inside 80% of the group timeout.
// It is separate from the wait because an operator sets rebalanceDrainTimeout as the time
// handlers get.
func (c *consumer) commitBound() time.Duration { return c.settleBound() / 3 }

type partitionWarning struct {
	destination string
	held        int
	budget      int
}

// assignmentWarningsLocked reports, once per destination, that this member owns fewer partitions
// than the destination has slots. Each partition has one delivery outstanding, so the extra
// slots stay idle.
//
// It counts c.owned, not the callback's partitions: a cooperative rebalance names only the
// partitions that changed hands. A cooperative rebalance can also deliver an assignment over
// several callbacks, and nothing says whether another follows, so a member can be warned about a
// shortfall that the next callback fills. That false positive is accepted; the alternative is
// waiting for a round that may never come. warned is never cleared, so a group that churns does
// not repeat the warning.
func (c *consumer) assignmentWarningsLocked(assigned map[string][]int32) []partitionWarning {
	if c.warned == nil {
		c.warned = make(map[string]bool)
	}
	var warnings []partitionWarning
	for destination := range assigned {
		// A retry destination's slots wait out a delay, so its partition count is not a
		// throughput limit worth a warning.
		if c.warned[destination] || c.cfg.Delays[destination] > 0 {
			continue
		}
		budget := c.budgets[destination]
		if budget <= 0 {
			continue
		}
		held := c.ownedPartitionsLocked(destination)
		if held >= budget {
			continue
		}
		c.warned[destination] = true
		warnings = append(warnings, partitionWarning{destination: destination, held: held, budget: budget})
	}
	return warnings
}

func (c *consumer) ownedPartitionsLocked(destination string) int {
	held := 0
	for key := range c.owned {
		if key.destination == destination {
			held++
		}
	}
	return held
}

func (c *consumer) logPartitionWarnings(warnings []partitionWarning) {
	if c.conn == nil {
		return
	}
	for _, warning := range warnings {
		lever := "destination partition count"
		if opts, err := c.conn.effectiveOptions(); err == nil && opts.maxExpectedInstances > 0 {
			lever = "broker.kafka.maxExpectedInstances"
		}
		c.conn.log().Warn(
			"Kafka consumer holds fewer partitions than the subscription's slot budget; raising the destination's partition count gives this member more of them and re-maps the keys published to it",
			"destination", warning.destination,
			"assigned_partitions", warning.held,
			"budget", warning.budget,
			"lever", lever,
		)
	}
}

func (c *consumer) onPartitionsAssigned(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
	if len(partitions) == 0 {
		return
	}
	c.assignmentMu.Lock()
	c.mu.Lock()
	if c.owned == nil {
		c.owned = make(map[partitionKey]bool)
	}
	for topic, partitionList := range partitions {
		for _, partition := range partitionList {
			key := partitionKey{destination: topic, partition: partition}
			c.owned[key] = true
			delete(c.heldUntil, key)
			delete(c.partitionPauses, key)
			c.resumePartitionIfFreeLocked(key)
		}
	}
	warnings := c.assignmentWarningsLocked(partitions)
	c.syncHeadTimerLocked()
	c.mu.Unlock()
	c.assignmentMu.Unlock()
	// Log with no lock held: the log handler is the caller's and may block, and the poll loop
	// and every settler need c.mu.
	c.logPartitionWarnings(warnings)
	c.sendRebalanceError("assigned", partitions)
}

// detachPartitions pauses and disowns partitions. The franz-go pause outlives the partition's
// entry in partitionPauses; onPartitionsAssigned resumes the fetch if the partition comes back.
func (c *consumer) detachPartitions(partitions map[string][]int32) []revokedAssignment {
	c.assignmentMu.Lock()
	defer c.assignmentMu.Unlock()
	c.mu.Lock()
	for topic, partitionList := range partitions {
		for _, partition := range partitionList {
			c.setPartitionPauseReasonLocked(partitionKey{destination: topic, partition: partition}, partitionPauseHeadHold, true)
		}
	}
	c.mu.Unlock()
	return c.unown(partitions)
}

// onPartitionsRevoked disowns the partitions, waits for the deliveries callers still hold, drops
// the trackers and commits what was settled, in that order. A delivery the wait does not reach
// is redelivered by the next owner: at-least-once permits that duplicate, but not a loss.
func (c *consumer) onPartitionsRevoked(ctx context.Context, _ *kgo.Client, partitions map[string][]int32) {
	if len(partitions) == 0 {
		return
	}
	revoked := c.detachPartitions(partitions)
	c.sendRebalanceError("revoked", partitions)
	keys := make(map[partitionKey]struct{}, len(revoked))
	for _, assignment := range revoked {
		keys[assignment.key] = struct{}{}
	}
	c.waitForSettlers(keys, c.settleBound())
	c.revokeTrackers(revoked)
	c.commitSettledPrefix(ctx, revoked)
	// Leave only after the commit: leaving ends the group session it runs in.
	c.mu.Lock()
	c.leaveWhenSettledLocked()
	c.mu.Unlock()
}

// onPartitionsLost neither waits nor commits: the coordinator is unlikely to accept this
// member's commits any more, which is why franz-go's own default here is a no-op. The next owner
// redelivers what was not committed.
func (c *consumer) onPartitionsLost(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
	if len(partitions) == 0 {
		return
	}
	revoked := c.detachPartitions(partitions)
	c.revokeTrackers(revoked)
	c.sendRebalanceError("lost", partitions)
	c.mu.Lock()
	c.leaveWhenSettledLocked()
	c.mu.Unlock()
}
