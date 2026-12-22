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
	clear(c.outstanding)
	clear(c.partitionPauses)
	clear(c.pending)
	clear(c.heldUntil)
	c.syncHeadTimerLocked()
	clear(c.owned)
	return trackers
}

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
		c.releasePartitionLocked(key, queuedRequeues)
	}
	buffered := c.discardBufferedLocked(key)
	for _, s := range buffered {
		delete(c.settlers, s)
		c.releaseSlotsLocked(destination, 1)
		c.releasePartitionLocked(key, 1)
	}
	if len(buffered) > 0 {
		c.signalSettlerDoneLocked()
	}
	return tracker
}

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

func (c *consumer) commitSettledPrefix(ctx context.Context, revoked []revokedAssignment) {
	points := make(map[partitionKey]int64, len(revoked))
	for _, assignment := range revoked {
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
func (c *consumer) commitBound() time.Duration { return c.settleBound() / 3 }

type partitionWarning struct {
	destination string
	held        int
	budget      int
}

func (c *consumer) assignmentWarningsLocked(assigned map[string][]int32) []partitionWarning {
	if c.warned == nil {
		c.warned = make(map[string]bool)
	}
	var warnings []partitionWarning
	for destination := range assigned {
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
	c.logPartitionWarnings(warnings)
	c.sendRebalanceError("assigned", partitions)
}

func (c *consumer) detachPartitions(partitions map[string][]int32) (revoked []revokedAssignment, draining, requestLeave bool) {
	c.assignmentMu.Lock()
	c.mu.Lock()
	for topic, partitionList := range partitions {
		for _, partition := range partitionList {
			c.setPartitionPauseReasonLocked(partitionKey{destination: topic, partition: partition}, partitionPauseHeadHold, true)
		}
	}
	c.mu.Unlock()
	revoked = c.unown(partitions)
	c.mu.Lock()
	draining = c.draining
	requestLeave = draining && len(c.settlers) == 0 && !c.leaveRequested
	if requestLeave {
		c.leaveRequested = true
	}
	c.mu.Unlock()
	c.assignmentMu.Unlock()
	return revoked, draining, requestLeave
}

func (c *consumer) onPartitionsRevoked(ctx context.Context, _ *kgo.Client, partitions map[string][]int32) {
	if len(partitions) == 0 {
		return
	}
	revoked, draining, requestLeave := c.detachPartitions(partitions)
	c.sendRebalanceError("revoked", partitions)
	keys := make(map[partitionKey]struct{}, len(revoked))
	for _, assignment := range revoked {
		keys[assignment.key] = struct{}{}
	}
	c.waitForSettlers(keys, c.settleBound())
	c.revokeTrackers(revoked)
	c.commitSettledPrefix(ctx, revoked)
	if draining {
		c.mu.Lock()
		if !requestLeave && c.draining && len(c.settlers) == 0 && !c.leaveRequested {
			c.leaveRequested = true
			requestLeave = true
		}
		c.mu.Unlock()
		if requestLeave {
			c.requestLeave()
		}
	}
}

func (c *consumer) onPartitionsLost(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
	if len(partitions) == 0 {
		return
	}
	revoked, _, requestLeave := c.detachPartitions(partitions)
	c.revokeTrackers(revoked)
	if requestLeave {
		c.requestLeave()
	}
	c.sendRebalanceError("lost", partitions)
}
