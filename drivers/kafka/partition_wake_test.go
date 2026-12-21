package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

func newTwoPartitionConsumer(t *testing.T, budget int) (*consumer, partitionKey, partitionKey) {
	t.Helper()
	c := newLeaveTestConsumer(t, newLeaveTestConnection(holdRuleDestination), holdRuleDestination, budget)
	c.onPartitionsAssigned(context.Background(), nil, map[string][]int32{holdRuleDestination: {0, 1}})
	return c, partitionKey{destination: holdRuleDestination, partition: 0}, partitionKey{destination: holdRuleDestination, partition: 1}
}

func commitNothing(_ context.Context, points map[partitionKey]int64) map[partitionKey]error {
	return make(map[partitionKey]error, len(points))
}

func TestSettlementWakeAndPartialPasses(t *testing.T) {
	t.Run("visits only settled partition", func(t *testing.T) {
		c, settled, other := newTwoPartitionConsumer(t, holdRuleBudget)
		next := holdRuleRecord(settled, 1)
		seedQueuedRecords(c, holdRuleRecord(settled, 0), next, holdRuleRecord(other, 0))
		c.flushPending()
		deliveries := map[partitionKey]driver.InboundMessage{}
		for range 2 {
			d := holdRuleDelivery(t, c)
			deliveries[d.Settle.(*settler).key] = d
		}
		behind := holdRuleRecord(other, 1)
		c.mu.Lock()
		c.pending[other] = append(c.pending[other], behind)
		c.owned[other] = false
		c.mu.Unlock()
		c.completeSettlement(deliveries[settled].Settle.(*settler), false)
		c.flushPending()
		if got := holdRuleDelivery(t, c).Settle.(*settler).record.Offset; got != next.Offset {
			t.Fatalf("offset = %d, want %d", got, next.Offset)
		}
		if q := queuedRecords(c, other); len(q) != 1 || q[0] != behind {
			t.Fatalf("other queue = %v, want untouched", q)
		}
	})
	t.Run("destination release admits another partition", func(t *testing.T) {
		c, first, second := newTwoPartitionConsumer(t, 1)
		seedQueuedRecords(c, holdRuleRecord(first, 0), holdRuleRecord(second, 0))
		c.flushPending()
		d := holdRuleDelivery(t, c)
		waiting := second
		if d.Settle.(*settler).key == second {
			waiting = first
		}
		c.completeSettlement(d.Settle.(*settler), false)
		c.flushPending()
		if got := holdRuleDelivery(t, c).Settle.(*settler).key; got != waiting {
			t.Fatalf("delivered %v, want waiting %v", got, waiting)
		}
	})
	t.Run("partial pass delivers past committed head", func(t *testing.T) {
		c, key := newHoldRuleConsumer(t, holdRuleBudget)
		seedQueuedRecords(c, holdRuleRecord(key, 0))
		c.flushPending()
		s := holdRuleDelivery(t, c).Settle.(*settler)
		if err := s.tracker.AckOwn(0, func(int64) error { return nil }); err != nil {
			t.Fatalf("AckOwn: %v", err)
		}
		c.completeSettlement(s, false)
		seedQueuedRecords(c, holdRuleRecord(key, 0), holdRuleRecord(key, 1))
		c.flushPending()
		if got := holdRuleDelivery(t, c).Settle.(*settler).record.Offset; got != 1 {
			t.Fatalf("offset = %d, want 1", got)
		}
	})
	t.Run("partial pass reconciles read-ahead", func(t *testing.T) {
		c, key := newHoldRuleConsumer(t, holdRuleBudget)
		c.flushPending()
		limit := c.readAheadLimit(key.destination)
		recs := make([]*kgo.Record, limit+1)
		for i := range int64(limit + 1) {
			recs[i] = holdRuleRecord(key, i)
		}
		seedQueuedRecords(c, recs...)
		c.flushPending()
		if c.visitedAll {
			t.Fatal("expected partial pass")
		}
		c.syncReadAheadAfterFlush()
		if _, held := c.partitionPauses[key][partitionPauseReadAhead]; !held {
			t.Fatalf("read-ahead hold not set at limit %d", limit)
		}
	})
	t.Run("ack hands next record over without waking loop", func(t *testing.T) {
		c, key := newHoldRuleConsumer(t, holdRuleBudget)
		c.commitFn = commitNothing
		seedQueuedRecords(c, holdRuleRecord(key, 0), holdRuleRecord(key, 1))
		c.flushPending()
		d := holdRuleDelivery(t, c)
		c.mu.Lock()
		c.pollWakePending = false
		c.mu.Unlock()
		if err := d.Settle.Ack(context.Background()); err != nil {
			t.Fatalf("Ack: %v", err)
		}
		select {
		case msg := <-c.messages:
			if msg.Settle.(*settler).record.Offset != 1 {
				t.Fatalf("offset = %d, want 1", msg.Settle.(*settler).record.Offset)
			}
		default:
			t.Fatal("Ack did not hand next record over")
		}
		if headHoldWoken(c) {
			t.Fatal("Ack unnecessarily woke poll loop")
		}
	})
}

func TestDrainFencesSettlementHandoff(t *testing.T) {
	c, key := newHoldRuleConsumer(t, holdRuleBudget)
	c.commitFn = commitNothing
	seedQueuedRecords(c, holdRuleRecord(key, 0), holdRuleRecord(key, 1), holdRuleRecord(key, 2))
	c.flushPending()
	d := holdRuleDelivery(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), holdRuleTimeout)
	defer cancel()

	c.deliveryMu.Lock()
	locked := true
	defer func() {
		if locked {
			c.deliveryMu.Unlock()
		}
	}()
	ackDone := make(chan error, 1)
	go func() { ackDone <- d.Settle.Ack(ctx) }()
	select {
	case <-c.settlerCh:
	case <-ctx.Done():
		t.Fatal("Ack did not complete before handoff")
	}
	drainDone := make(chan error, 1)
	go func() { drainDone <- c.Drain(ctx) }()
	select {
	case <-c.forwarderStopC:
	case <-ctx.Done():
		t.Fatal("Drain did not stop forwarders")
	}
	timer := c.clock.Timer(50 * time.Millisecond)
	defer timer.Stop()
	select {
	case err := <-drainDone:
		t.Fatalf("Drain returned during in-flight delivery: %v", err)
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal("timed out checking drain fence")
	}
	c.deliveryMu.Unlock()
	locked = false
	if err := <-drainDone; err != nil {
		t.Fatalf("Drain = %v", err)
	}
	if err := <-ackDone; err != nil {
		t.Fatalf("Ack = %v", err)
	}
	select {
	case msg := <-c.messages:
		if msg.Settle.(*settler).record.Offset != 1 {
			t.Fatalf("buffered offset = %d, want 1", msg.Settle.(*settler).record.Offset)
		}
		if err := msg.Settle.Ack(ctx); err != nil {
			t.Fatalf("Ack after Drain: %v", err)
		}
	default:
	}
	c.handOff(key)
	select {
	case msg := <-c.messages:
		t.Fatalf("post-drain handoff delivered offset %d", msg.Settle.(*settler).record.Offset)
	default:
	}
	if err := c.Drain(ctx); err != nil {
		t.Fatalf("second Drain = %v", err)
	}
	if err := c.Stop(ctx); err != nil {
		t.Fatalf("Stop = %v", err)
	}
}

func TestHandOffKeepsPartitionOrderAgainstTheLoop(t *testing.T) {
	const records = 50
	c, key := newHoldRuleConsumer(t, holdRuleBudget)
	c.commitFn = commitNothing
	queued := make([]*kgo.Record, records)
	for i := range int64(records) {
		queued[i] = holdRuleRecord(key, i)
	}
	seedQueuedRecords(c, queued...)
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		for range records * 4 {
			c.mu.Lock()
			c.partialScan = false
			c.mu.Unlock()
			if !c.flushPending() {
				return
			}
		}
	}()
	for want := range int64(records) {
		d := holdRuleDelivery(t, c)
		if got := d.Settle.(*settler).record.Offset; got != want {
			t.Fatalf("offset = %d, want %d", got, want)
		}
		if err := d.Settle.Ack(context.Background()); err != nil {
			t.Fatalf("Ack(%d): %v", want, err)
		}
	}
	<-loopDone
}

func newAggregateAdmissionConsumer(t *testing.T, prefetch int) (*consumer, partitionKey, partitionKey) {
	t.Helper()
	c := newLeaveTestConsumer(t, newLeaveTestConnection("admission-a"), "admission-a", 2)
	c.cfg.Prefetch = prefetch
	c.cfg.Destinations = []string{"admission-a", "admission-b"}
	c.cfg.PerDestination = map[string]int{"admission-a": 2, "admission-b": 2}
	c.destinations = c.cfg.Destinations
	c.budgets["admission-b"] = 2
	c.messages = make(chan driver.InboundMessage, totalPrefetch(c.cfg))
	c.commitFn = commitNothing
	c.onPartitionsAssigned(context.Background(), nil, map[string][]int32{"admission-a": {0}, "admission-b": {0}})
	return c, partitionKey{destination: "admission-a", partition: 0}, partitionKey{destination: "admission-b", partition: 0}
}

func TestAggregateAdmission(t *testing.T) {
	assertEmpty := func(t *testing.T, c *consumer, msg string) {
		t.Helper()
		select {
		case m := <-c.Messages():
			t.Fatalf("%s: %q", msg, m.Destination)
		default:
		}
	}
	t.Run("ack refills other destination", func(t *testing.T) {
		c, first, second := newAggregateAdmissionConsumer(t, 1)
		seedQueuedRecords(c, holdRuleRecord(first, 0))
		c.flushPending()
		held := holdRuleDelivery(t, c)
		seedQueuedRecords(c, holdRuleRecord(second, 0))
		c.flushPending()
		assertEmpty(t, c, "exceeded Prefetch=1")
		if err := held.Settle.Ack(context.Background()); err != nil {
			t.Fatalf("Ack: %v", err)
		}
		c.flushPending()
		if r := holdRuleDelivery(t, c); r.Destination != second.destination || r.Settle.Ack(context.Background()) != nil {
			t.Fatalf("refill = %q", r.Destination)
		}
	})
	t.Run("requeue retains one charge", func(t *testing.T) {
		c, first, second := newAggregateAdmissionConsumer(t, 1)
		seedQueuedRecords(c, holdRuleRecord(first, 0))
		c.flushPending()
		held := holdRuleDelivery(t, c)
		seedQueuedRecords(c, holdRuleRecord(second, 0))
		c.flushPending()
		if err := held.Settle.Nack(context.Background(), driver.NackOptions{Requeue: true}); err != nil {
			t.Fatalf("Nack: %v", err)
		}
		r := holdRuleDelivery(t, c)
		c.flushPending()
		assertEmpty(t, c, "requeue freed capacity")
		if r.Destination != held.Destination || r.Ref != held.Ref || r.Settle.Ack(context.Background()) != nil {
			t.Fatalf("redelivery mismatch")
		}
		c.flushPending()
		if next := holdRuleDelivery(t, c); next.Destination != second.destination || next.Settle.Ack(context.Background()) != nil {
			t.Fatalf("refill = %q", next.Destination)
		}
	})
	t.Run("revocation preserves caller charge and returns buffered charge", func(t *testing.T) {
		c, first, second := newAggregateAdmissionConsumer(t, 1)
		seedQueuedRecords(c, holdRuleRecord(first, 0))
		c.flushPending()
		held := holdRuleDelivery(t, c)
		seedQueuedRecords(c, holdRuleRecord(second, 0))
		c.flushPending()
		tr := c.dropTracker(first.destination, first.partition)
		tr.Drop()
		c.flushPending()
		assertEmpty(t, c, "revoked caller freed capacity")
		if err := held.Settle.Ack(context.Background()); !errors.Is(err, ErrRevoked) {
			t.Fatalf("Ack = %v, want ErrRevoked", err)
		}
		c.flushPending()
		if next := holdRuleDelivery(t, c); next.Destination != second.destination || next.Settle.Ack(context.Background()) != nil {
			t.Fatalf("refill = %q", next.Destination)
		}

		c2, f2, s2 := newAggregateAdmissionConsumer(t, 1)
		seedQueuedRecords(c2, holdRuleRecord(f2, 0))
		c2.flushPending()
		seedQueuedRecords(c2, holdRuleRecord(s2, 0))
		c2.flushPending()
		c2.dropTracker(f2.destination, f2.partition)
		c2.flushPending()
		if next := holdRuleDelivery(t, c2); next.Destination != s2.destination || next.Settle.Ack(context.Background()) != nil {
			t.Fatalf("buffered refill = %q", next.Destination)
		}
	})
	t.Run("zero prefetch keeps destination windows", func(t *testing.T) {
		c, first, second := newAggregateAdmissionConsumer(t, 0)
		seedQueuedRecords(c, holdRuleRecord(first, 0), holdRuleRecord(second, 0))
		c.flushPending()
		seen := map[string]bool{}
		for range 2 {
			m := holdRuleDelivery(t, c)
			seen[m.Destination] = true
			_ = m.Settle.Ack(context.Background())
		}
		if !seen[first.destination] || !seen[second.destination] {
			t.Fatalf("seen = %v, want both", seen)
		}
	})
	t.Run("drain revoked delivery releases charge", func(t *testing.T) {
		c, first, second := newAggregateAdmissionConsumer(t, 1)
		seedQueuedRecords(c, holdRuleRecord(first, 0))
		c.flushPending()
		held := holdRuleDelivery(t, c)
		seedQueuedRecords(c, holdRuleRecord(second, 0))
		c.flushPending()
		if err := c.Drain(context.Background()); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if tr := c.dropTracker(first.destination, first.partition); tr != nil {
			tr.Drop()
		}
		if err := held.Settle.Ack(context.Background()); !errors.Is(err, ErrRevoked) {
			t.Fatalf("Ack = %v, want ErrRevoked", err)
		}
		assertEmpty(t, c, "drain admitted pending")
		if c.admitted != 0 || c.Stop(context.Background()) != nil {
			t.Fatalf("admitted=%d", c.admitted)
		}
	})
	for _, requeue := range []bool{false, true} {
		name := "canceled-new"
		if requeue {
			name = "canceled-redelivery"
		}
		t.Run(name, func(t *testing.T) {
			c, first, _ := newAggregateAdmissionConsumer(t, 1)
			seedQueuedRecords(c, holdRuleRecord(first, 0))
			if requeue {
				c.flushPending()
				held := holdRuleDelivery(t, c)
				_ = c.Pause(first.destination)
				_ = held.Settle.Nack(context.Background(), driver.NackOptions{Requeue: true})
				_ = c.Resume(first.destination)
			}
			c.messages = make(chan driver.InboundMessage)
			c.stopForwarders()
			if c.deliverHead(first) != headStopped || c.admitted != 0 || c.unsettled[first.destination] != 0 || c.outstanding[first] != 0 {
				t.Fatalf("canceled emission leaked charges")
			}
			if err := c.Stop(context.Background()); err != nil {
				t.Fatalf("Stop: %v", err)
			}
		})
	}
}

func assertWaitingPartitionServed(t *testing.T, c *consumer, busy, waiting partitionKey) {
	t.Helper()
	recs := make([]*kgo.Record, 0, 9)
	for i := range int64(8) {
		recs = append(recs, holdRuleRecord(busy, i))
	}
	seedQueuedRecords(c, append(recs, holdRuleRecord(waiting, 0))...)
	c.flushPending()
	d := holdRuleDelivery(t, c)
	for range 2 {
		if d.Settle.(*settler).key == waiting {
			return
		}
		_ = d.Settle.Ack(context.Background())
		c.flushPending()
		d = holdRuleDelivery(t, c)
	}
	if d.Settle.(*settler).key != waiting {
		t.Fatalf("partition %v starved by %v", waiting, busy)
	}
}

func TestSlotSharingFairness(t *testing.T) {
	t.Run("aggregate", func(t *testing.T) {
		c, busy, waiting := newAggregateAdmissionConsumer(t, 1)
		assertWaitingPartitionServed(t, c, busy, waiting)
	})
	t.Run("destination", func(t *testing.T) {
		c, busy, waiting := newTwoPartitionConsumer(t, 1)
		c.commitFn = commitNothing
		assertWaitingPartitionServed(t, c, busy, waiting)
	})
}
