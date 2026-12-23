package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

const (
	holdRuleDestination = "hold-rule"
	holdRuleBudget      = 10
	holdRuleTimeout     = time.Second
)

func TestConsumerHoldRule(t *testing.T) {
	t.Run("deliverHead clears popped slot", func(t *testing.T) {
		c, key := newHoldRuleConsumer(t, holdRuleBudget)
		first, second, third := holdRuleRecord(key, 0), holdRuleRecord(key, 1), holdRuleRecord(key, 2)
		seedQueuedRecords(c, first, second, third)
		orig := c.pending[key]
		if got := c.deliverHead(key); got != headDelivered {
			t.Fatalf("deliverHead = %v, want headDelivered", got)
		}
		// The queue advances by reslicing, so the popped slot must be cleared or the backing
		// array would keep the record alive.
		if orig[0] != nil || len(c.pending[key]) != 2 || c.pending[key][0] != second || c.pending[key][1] != third {
			t.Fatalf("slot=%v pending=%v", orig[0], c.pending[key])
		}
	})
	t.Run("refuses second record until settled", func(t *testing.T) {
		c, key := newHoldRuleConsumer(t, holdRuleBudget)
		second := holdRuleRecord(key, 1)
		seedQueuedRecords(c, holdRuleRecord(key, 0), second)
		if !c.flushPending() || len(queuedRecords(c, key)) != 1 || queuedRecords(c, key)[0] != second {
			t.Fatalf("pending = %v, want [second]", queuedRecords(c, key))
		}
		c.completeSettlement(holdRuleDelivery(t, c).Settle.(*settler))
		if !c.flushPending() || len(queuedRecords(c, key)) != 0 {
			t.Fatalf("pending after settlement = %v, want empty", queuedRecords(c, key))
		}
	})
	t.Run("read-ahead hold skips and releases on requeue", func(t *testing.T) {
		for _, preHold := range []bool{false, true} {
			c, key := newHoldRuleConsumer(t, holdRuleBudget)
			limit := c.readAheadLimit(key.destination)
			recs := make([]*kgo.Record, limit)
			for i := range int64(limit) {
				recs[i] = holdRuleRecord(key, i)
			}
			seedQueuedRecords(c, recs...)
			if preHold {
				c.syncReadAheadPauses()
				if _, held := c.partitionPauses[key][partitionPauseReadAhead]; !held {
					t.Fatal("read-ahead hold not set at limit")
				}
			}
			c.mu.Lock()
			c.requeued[key] = 1
			c.mu.Unlock()
			c.syncReadAheadPauses()
			if _, held := c.partitionPauses[key][partitionPauseReadAhead]; held {
				t.Fatalf("read-ahead hold remained with requeue pending (preHold=%t)", preHold)
			}
		}
	})
	t.Run("dropTracker releases buffered and keeps in-flight charged", func(t *testing.T) {
		c, key := newHoldRuleConsumer(t, holdRuleBudget)
		seedQueuedRecords(c, holdRuleRecord(key, 0))
		c.flushPending()
		c.dropTracker(key.destination, key.partition)
		if heldCount(c, key) != 0 {
			t.Fatalf("buffered drop outstanding = %d, want 0", heldCount(c, key))
		}

		c2, key2 := newHoldRuleConsumer(t, holdRuleBudget)
		seedQueuedRecords(c2, holdRuleRecord(key2, 0), holdRuleRecord(key2, 1))
		c2.flushPending()
		d := holdRuleDelivery(t, c2)
		c2.dropTracker(key2.destination, key2.partition)
		if heldCount(c2, key2) != 1 {
			t.Fatalf("in-flight drop outstanding = %d, want 1", heldCount(c2, key2))
		}
		c2.completeSettlement(d.Settle.(*settler))
		if heldCount(c2, key2) != 0 {
			t.Fatalf("post-settlement outstanding = %d, want 0", heldCount(c2, key2))
		}
	})
}

// This settles a delivery while a revoke detaches the same tracker. It has no assertion of its
// own: the race detector is the check, so run it with -race.
func TestSettlementDoesNotRaceADrainingRevoke(t *testing.T) {
	for range 20 {
		c, key := newHoldRuleConsumer(t, holdRuleBudget)
		seedQueuedRecords(c, holdRuleRecord(key, 0))
		if !c.flushPending() {
			t.Fatal("flushPending returned false")
		}
		d := holdRuleDelivery(t, c)
		c.mu.Lock()
		c.draining = true
		c.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		started, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			close(started)
			_ = d.Settle.Ack(ctx)
		}()
		<-started
		c.dropTracker(key.destination, key.partition)
		<-done
		cancel()
	}
}

func newHoldRuleConsumer(t *testing.T, budget int) (*consumer, partitionKey) {
	t.Helper()
	c := newLeaveTestConsumer(t, newLeaveTestConnection(holdRuleDestination), holdRuleDestination, budget)
	c.onPartitionsAssigned(context.Background(), nil, map[string][]int32{holdRuleDestination: {0}})
	return c, partitionKey{destination: holdRuleDestination, partition: 0}
}

func seedQueuedRecords(c *consumer, records ...*kgo.Record) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pending == nil {
		c.pending = make(map[partitionKey][]*kgo.Record)
	}
	for _, r := range records {
		k := partitionKey{destination: r.Topic, partition: r.Partition}
		c.pending[k] = append(c.pending[k], r)
	}
}

func queuedRecords(c *consumer, key partitionKey) []*kgo.Record {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*kgo.Record(nil), c.pending[key]...)
}

func holdRuleRecord(key partitionKey, offset int64) *kgo.Record {
	return &kgo.Record{Topic: key.destination, Partition: key.partition, Offset: offset, Key: []byte(key.destination), Value: []byte("hold-rule")}
}

func holdRuleDelivery(t *testing.T, c *consumer) driver.InboundMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), holdRuleTimeout)
	defer cancel()
	select {
	case msg := <-c.messages:
		return msg
	case <-ctx.Done():
		t.Fatal("timed out waiting for hold-rule delivery")
		return driver.InboundMessage{}
	}
}
