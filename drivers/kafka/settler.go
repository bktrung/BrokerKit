package kafka

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/bktrung/brokerkit/driver"
)

type settler struct {
	owner        *consumer
	record       *kgo.Record
	tracker      *ackTracker // guarded by owner.mu
	slotReleased bool
	key          partitionKey
	mu           sync.Mutex
	settled      bool
}

func (s *settler) completeRevocation() {
	s.owner.mu.Lock()
	_, retained := s.owner.settlers[s]
	s.owner.mu.Unlock()
	if retained {
		s.owner.completeSettlement(s, false)
	}
}

func (s *settler) commitRecord(ctx context.Context, tracker, admitted *ackTracker) error {
	commit := func(commitPoint int64) error {
		return s.owner.commitOffset(ctx, s.key, tracker, commitPoint)
	}
	if tracker == admitted {
		return tracker.AckOwn(s.record.Offset, commit)
	}
	return tracker.Ack(s.record.Offset, commit)
}

// Ack acknowledges this delivery and commits the offset after its record.
func (s *settler) Ack(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("ack", driver.KindTransient, err)
	}
	// Run handOff after s.mu unlocks; handOff takes deliveryMu.
	handOff := false
	defer func() {
		if handOff {
			s.owner.handOff(s.key)
		}
	}()
	s.mu.Lock()
	defer s.mu.Unlock()

	s.owner.mu.Lock()
	if s.settled {
		s.owner.mu.Unlock()
		return classify("ack", driver.KindFatal, driver.ErrAlreadySettled)
	}
	tracker := s.owner.settlementTrackerLocked(s)
	admitted := s.tracker
	s.owner.mu.Unlock()
	if tracker == nil {
		s.completeRevocation()
		return classify("ack", driver.KindFatal, ErrRevoked)
	}
	if err := s.commitRecord(ctx, tracker, admitted); err != nil {
		if errors.Is(err, ErrRevoked) {
			s.completeRevocation()
		}
		return classifySettlement("ack", err)
	}
	handOff = !s.owner.completeSettlement(s, false)
	return nil
}

// Nack either commits and discards a record or requeues it at the head of its
// partition queue.
func (s *settler) Nack(ctx context.Context, options driver.NackOptions) error {
	if err := ctx.Err(); err != nil {
		return classify("nack", driver.KindTransient, err)
	}
	handOff := false
	defer func() {
		if handOff {
			s.owner.handOff(s.key)
		}
	}()
	s.mu.Lock()
	defer s.mu.Unlock()

	s.owner.mu.Lock()
	if s.settled {
		s.owner.mu.Unlock()
		return classify("nack", driver.KindFatal, driver.ErrAlreadySettled)
	}
	tracker := s.owner.settlementTrackerLocked(s)
	admitted := s.tracker
	draining := s.owner.draining
	s.owner.mu.Unlock()
	if tracker == nil {
		if options.Requeue {
			s.completeRevocation()
			return nil
		}
		s.completeRevocation()
		return classify("nack", driver.KindFatal, ErrRevoked)
	}

	if options.Requeue {
		s.owner.mu.Lock()
		// Keep requeue and completeSettlementLocked atomic under owner.mu so a
		// concurrent revoke sees the predecessor already completed.
		if s.owner.owned[s.key] && s.owner.trackers[s.key] == s.tracker && tracker == s.tracker && !draining {
			s.owner.requeueLocked(s)
		}
		if s.owner.beforeRequeueCompletion != nil {
			s.owner.beforeRequeueCompletion()
		}
		contended, shouldLeave := s.owner.completeSettlementLocked(s, !draining)
		s.owner.mu.Unlock()
		if shouldLeave {
			s.owner.requestLeave()
		}
		handOff = !contended
		return nil
	}

	if err := s.commitRecord(ctx, tracker, admitted); err != nil {
		if errors.Is(err, ErrRevoked) {
			s.completeRevocation()
		}
		return classifySettlement("nack", err)
	}
	s.owner.conn.log().Warn(
		"discarding Kafka record",
		"topic", s.record.Topic,
		"partition", s.record.Partition,
		"offset", s.record.Offset,
	)
	handOff = !s.owner.completeSettlement(s, false)
	return nil
}

// settlementTrackerLocked returns the tracker s may commit through, or nil
// once the partition has been reassigned under a new ownership. Caller holds c.mu.
func (c *consumer) settlementTrackerLocked(s *settler) *ackTracker {
	if s.tracker == nil {
		return nil
	}
	if c.trackers[s.key] == s.tracker || !c.owned[s.key] {
		return s.tracker
	}
	return nil
}

func classifySettlement(operation string, err error) error {
	switch {
	case errors.Is(err, ErrRevoked):
		return classify(operation, driver.KindFatal, ErrRevoked)
	case errors.Is(err, errAckTrackerAlreadySettled):
		return classify(operation, driver.KindFatal, driver.ErrAlreadySettled)
	default:
		return classify(operation, kafkaErrorKind(err), err)
	}
}

func (c *consumer) abortSettler(s *settler) {
	c.mu.Lock()
	delete(c.settlers, s)
	c.releaseSlotsLocked(s.record.Topic, 1)
	c.releasePartitionLocked(s.key, 1)
	c.signalSettlerDoneLocked()
	shouldLeave := c.draining && len(c.settlers) == 0 && !c.leaveRequested
	if shouldLeave {
		c.leaveRequested = true
	}
	c.mu.Unlock()
	if shouldLeave {
		c.requestLeave()
	}
}

func (c *consumer) completeSettlement(s *settler, preserveUnsettled bool) (contended bool) {
	c.mu.Lock()
	contended, shouldLeave := c.completeSettlementLocked(s, preserveUnsettled)
	c.mu.Unlock()
	if shouldLeave {
		c.requestLeave()
	}
	return contended
}

func (c *consumer) completeSettlementLocked(s *settler, preserveUnsettled bool) (contended, shouldLeave bool) {
	if preserveUnsettled && (s.tracker == nil || c.trackers[s.key] != s.tracker) {
		preserveUnsettled = false
	}
	s.settled = true
	c.clearHeadHoldLocked(s.key)
	_, exists := c.settlers[s]
	delete(c.settlers, s)
	if !preserveUnsettled && !s.slotReleased {
		contended = c.releaseSlotsLocked(s.record.Topic, 1)
		c.releasePartitionLocked(s.key, 1)
		s.slotReleased = true
	}
	if !exists {
		c.signalSettlerDoneLocked()
		return contended, false
	}
	c.signalSettlerDoneLocked()
	shouldLeave = c.draining && len(c.settlers) == 0 && !c.leaveRequested
	if shouldLeave {
		c.leaveRequested = true
	}
	return contended, shouldLeave
}

func (c *consumer) requeueLocked(s *settler) {
	c.requeued[s.key]++
	if c.pending == nil {
		c.pending = make(map[partitionKey][]*kgo.Record)
	}
	c.pending[s.key] = append([]*kgo.Record{s.record}, c.pending[s.key]...)
}

func (c *consumer) commitOffset(ctx context.Context, key partitionKey, tracker *ackTracker, commitPoint int64) error {
	return c.committer.commit(ctx, key, tracker, commitPoint, c.commitFn)
}

// sendCommits sends one OffsetCommit. A partition the response omits fails.
func (c *consumer) sendCommits(ctx context.Context, points map[partitionKey]int64) map[partitionKey]error {
	offsets := make(map[string]map[int32]kgo.EpochOffset, 1)
	for key, point := range points {
		if offsets[key.destination] == nil {
			offsets[key.destination] = make(map[int32]kgo.EpochOffset)
		}
		offsets[key.destination][key.partition] = kgo.EpochOffset{Epoch: -1, Offset: point}
	}
	results := failAll(points, errCommitResponseMissing)
	c.client.CommitOffsetsSync(ctx, offsets, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, response *kmsg.OffsetCommitResponse, err error) {
		if err != nil {
			results = failAll(points, err)
			return
		}
		for _, topic := range response.Topics {
			for _, partition := range topic.Partitions {
				results[partitionKey{destination: topic.Topic, partition: partition.Partition}] = kerr.ErrorForCode(partition.ErrorCode)
			}
		}
	})
	return results
}

var errCommitResponseMissing = errors.New("kafka: offset commit response omitted the partition")

func (c *consumer) signalSettlerDoneLocked() {
	if c.settlerCh != nil {
		select {
		case c.settlerCh <- struct{}{}:
		default:
		}
	}
}

func (c *consumer) waitForSettlers(keys map[partitionKey]struct{}, timeout time.Duration) {
	timer := c.clock.Timer(timeout)
	defer timer.Stop()
	for {
		c.mu.Lock()
		has := c.hasSettlersForLocked(keys)
		c.mu.Unlock()
		if !has {
			return
		}
		select {
		case <-c.settlerCh:
		case <-timer.C:
			return
		}
	}
}

func (c *consumer) hasSettlersForLocked(keys map[partitionKey]struct{}) bool {
	for s := range c.settlers {
		if _, ok := keys[s.key]; ok {
			return true
		}
	}
	return false
}
