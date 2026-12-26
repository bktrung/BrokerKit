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

// settler settles one hand-out of a record. It keeps the ownership the record was handed out under,
// so a settlement that arrives after the partition moved fails with ErrRevoked, even if this
// consumer owns the partition again.
type settler struct {
	owner *consumer
	own   *ownership
	entry *entry

	mu   sync.Mutex // covers one whole call, and is taken before owner.mu
	done bool       // the caller got a final result

	// The fields below are guarded by owner.mu.
	started  bool
	lost     bool // Start failed
	acked    bool // the record is finished; what remains is storing its position
	released bool // the slot was given back
}

var (
	_ driver.Settler = (*settler)(nil)
	_ driver.Starter = (*settler)(nil)
)

// Start claims the delivery. It fails once a revoke has begun: the revoke waits for started
// deliveries only, so one that starts later would run beside the partition's next owner.
func (s *settler) Start() error {
	c := s.owner
	s.mu.Lock()
	defer s.mu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case s.started:
		return nil
	case s.lost || s.own.revoking || s.own.closed:
		s.lost = true
		c.releaseLocked(s)
		c.admitAfterLocked(s.own.key)
		return classify("start", driver.KindFatal, ErrRevoked)
	case !s.released:
		s.started = true
		s.own.running++
	}
	return nil
}

// Ack marks the record as finished. When that moves the commit point past the record, Ack waits until
// the broker has stored it. Otherwise an earlier record is still unfinished, and Ack returns at once.
func (s *settler) Ack(ctx context.Context) error {
	return s.finish(ctx, "ack")
}

// Nack either discards the record, which commits like Ack, or puts it back ahead of every record
// that was not handed out yet. A requeue does not commit, so if this consumer loses the partition
// first, the next owner delivers the record.
func (s *settler) Nack(ctx context.Context, options driver.NackOptions) error {
	if options.Requeue {
		return s.requeue(ctx)
	}
	return s.finish(ctx, "nack")
}

func (s *settler) finish(ctx context.Context, operation string) error {
	if err := ctx.Err(); err != nil {
		return classify(operation, driver.KindTransient, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return classify(operation, driver.KindFatal, driver.ErrAlreadySettled)
	}
	c, o := s.owner, s.own
	c.mu.Lock()
	if !s.acked {
		if s.lost || o.closed {
			s.done = true
			c.releaseLocked(s)
			c.admitAfterLocked(o.key)
			c.mu.Unlock()
			return classify(operation, driver.KindFatal, ErrRevoked)
		}
		s.acked = true
		o.settle(s.entry)
		c.releaseLocked(s)
		c.admitAfterLocked(o.key)
	}
	stored := o.point().offset <= s.entry.offset
	c.mu.Unlock()
	if !stored {
		err := c.await(ctx, o, s.entry.offset)
		if errors.Is(err, ErrRevoked) {
			s.done = true
			return classify(operation, driver.KindFatal, ErrRevoked)
		}
		if err != nil {
			return classify(operation, kafkaErrorKind(err), err)
		}
	}
	s.done = true
	if operation == "nack" {
		c.conn.log().Warn("discarding Kafka record", "topic", o.key.destination, "partition", o.key.partition, "offset", s.entry.offset)
	}
	return nil
}

func (s *settler) requeue(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("nack", driver.KindTransient, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	c, o := s.owner, s.own
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.done || s.acked {
		// The record is finished, and the next commit may already cover it.
		return classify("nack", driver.KindFatal, driver.ErrAlreadySettled)
	}
	s.done = true
	if !o.closed {
		o.requeue(s.entry)
	}
	c.releaseLocked(s)
	c.admitAfterLocked(o.key)
	return nil
}

// releaseLocked gives back what a delivery holds, once per delivery.
func (c *consumer) releaseLocked(s *settler) {
	if s.released {
		return
	}
	s.released = true
	o := s.own
	o.outstanding--
	c.unsettled[o.key.destination]--
	c.admitted--
	if s.started {
		o.running--
		if o.closed {
			if c.leftover[o.key]--; c.leftover[o.key] <= 0 {
				delete(c.leftover, o.key)
			}
		}
	}
	c.signalSettlerDoneLocked()
	c.leaveWhenSettledLocked()
}

// sendCommits sends one OffsetCommit. A partition the response omits fails.
func (c *consumer) sendCommits(ctx context.Context, points map[partitionKey]commitPoint) map[partitionKey]error {
	offsets := make(map[string]map[int32]kgo.EpochOffset, 1)
	for key, point := range points {
		if offsets[key.destination] == nil {
			offsets[key.destination] = make(map[int32]kgo.EpochOffset)
		}
		offsets[key.destination][key.partition] = kgo.EpochOffset{Epoch: point.epoch, Offset: point.offset}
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
	select {
	case c.settlerCh <- struct{}{}:
	default:
	}
}

// waitForHandlers waits until no started delivery of the ownerships is left, until another path has
// closed them, or until timeout. Settlements signal settlerCh inside the critical section that
// lowers the count, so the check cannot miss one.
func (c *consumer) waitForHandlers(revoked []*ownership, timeout time.Duration) {
	timer := c.clock.Timer(timeout)
	defer timer.Stop()
	for {
		c.mu.Lock()
		running := 0
		for _, o := range revoked {
			if !o.closed {
				running += o.running
			}
		}
		c.mu.Unlock()
		if running == 0 {
			return
		}
		select {
		case <-c.settlerCh:
		case <-timer.C:
			return
		}
	}
}
