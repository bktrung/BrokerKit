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

// settler settles one delivery. It keeps the tracker the delivery was admitted under. A revoke
// drops that tracker, so a settlement that arrives after the partition moved fails with
// ErrRevoked, even if this consumer owns the partition again.
type settler struct {
	owner   *consumer
	record  *kgo.Record
	tracker *ackTracker // guarded by owner.mu
	key     partitionKey
	mu      sync.Mutex
	settled bool
}

func (s *settler) completeRevocation() {
	c := s.owner
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.settlers[s.key] == s {
		c.completeSettlementLocked(s, false)
		// The partition may be owned again with a delayed head whose hold this
		// just cleared. No handOff follows a revoked settlement, so only the
		// poll loop can look at that head again.
		c.wakePollLocked()
	}
}

// commitRecord commits the offset after this record. Caller holds s.mu.
func (s *settler) commitRecord(ctx context.Context, operation string) error {
	err := s.tracker.Ack(s.record.Offset, func(point int64) error {
		return s.owner.commitOffset(ctx, s.key, s.tracker, point)
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrRevoked):
		s.completeRevocation()
		return classify(operation, driver.KindFatal, ErrRevoked)
	case errors.Is(err, errAckTrackerAlreadySettled):
		return classify(operation, driver.KindFatal, driver.ErrAlreadySettled)
	default:
		return classify(operation, kafkaErrorKind(err), err)
	}
}

// Ack acknowledges this delivery and commits the offset after its record.
func (s *settler) Ack(ctx context.Context) error {
	return s.settle(ctx, "ack", false)
}

// Nack either commits and discards a record or requeues it at the head of its partition queue. A
// requeue does not commit, so if this consumer loses the partition before the redelivery
// settles, the next owner redelivers the record.
func (s *settler) Nack(ctx context.Context, options driver.NackOptions) error {
	return s.settle(ctx, "nack", options.Requeue)
}

func (s *settler) settle(ctx context.Context, operation string, requeue bool) error {
	if err := ctx.Err(); err != nil {
		return classify(operation, driver.KindTransient, err)
	}
	c := s.owner
	s.mu.Lock()
	if s.settled {
		s.mu.Unlock()
		return classify(operation, driver.KindFatal, driver.ErrAlreadySettled)
	}
	if requeue {
		contended := c.requeue(s)
		s.mu.Unlock()
		if !contended {
			c.handOff(s.key)
		}
		return nil
	}
	if err := s.commitRecord(ctx, operation); err != nil {
		s.mu.Unlock()
		return err
	}
	if operation == "nack" {
		c.conn.log().Warn("discarding Kafka record", "topic", s.record.Topic, "partition", s.record.Partition, "offset", s.record.Offset)
	}
	contended := c.completeSettlement(s)
	s.mu.Unlock()
	// Hand off only after s.mu is released: handOff takes deliveryMu, and a settler's lock has
	// no place in that lock order.
	if !contended {
		c.handOff(s.key)
	}
	return nil
}

// requeue returns the record to its partition's head while this ownership still holds it. In
// every other case the offset stays uncommitted and the ownership in force fetches the record
// itself. A copy queued here would then be admitted as a requeue with no slot behind it, and a
// slot kept for it would never be released.
//
// The requeue and the settlement share one critical section so a concurrent revoke sees either
// both or neither.
func (c *consumer) requeue(s *settler) (contended bool) {
	c.mu.Lock()
	keep := !c.draining && c.owned[s.key] && c.trackers[s.key] == s.tracker
	if keep {
		c.requeueLocked(s)
	}
	if c.beforeRequeueCompletion != nil {
		c.beforeRequeueCompletion()
	}
	contended = c.completeSettlementLocked(s, keep)
	c.mu.Unlock()
	return contended
}

func (c *consumer) abortSettler(s *settler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.completeSettlementLocked(s, false)
}

func (c *consumer) completeSettlement(s *settler) (contended bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.completeSettlementLocked(s, false)
}

func (c *consumer) completeSettlementLocked(s *settler, keepSlot bool) (contended bool) {
	contended = c.finishSettlerLocked(s, keepSlot)
	c.leaveWhenSettledLocked()
	return contended
}

func (c *consumer) finishSettlerLocked(s *settler, keepSlot bool) (contended bool) {
	s.settled = true
	c.clearHeadHoldLocked(s.key)
	if c.settlers[s.key] == s {
		delete(c.settlers, s.key)
		if !keepSlot {
			contended = c.releaseSlotsLocked(s.record.Topic, 1)
		}
	}
	c.signalSettlerDoneLocked()
	return contended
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

// waitForSettlers waits until none of keys has an unsettled delivery, or until timeout.
// Settlements signal settlerCh inside the critical section that removes the settler, so the
// check cannot miss one.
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
	for key := range keys {
		if c.settlers[key] != nil {
			return true
		}
	}
	return false
}
