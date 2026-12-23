package kafka

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestConsumerAdmissionUsesRecordTimestamp(t *testing.T) {
	// Kafka stores timestamps in whole milliseconds, so the publish happened somewhere inside
	// the stored millisecond. Only the end of that millisecond plus the delay is never early.
	now := time.Unix(100, 0).Add(750 * time.Microsecond)
	key := partitionKey{destination: "retry", partition: 0}
	c := &consumer{
		cfg:     driver.ConsumerConfig{Delays: map[string]time.Duration{"retry": 10 * time.Second}},
		budgets: map[string]int{"retry": 1}, userPaused: make(map[string]bool),
		partitionPauses: make(map[partitionKey]partitionPauseSet), heldUntil: make(map[partitionKey]time.Time),
		pending: make(map[partitionKey][]*kgo.Record), owned: map[partitionKey]bool{key: true},
		unsettled: make(map[string]int),
		trackers:  make(map[partitionKey]*ackTracker), clock: clock.NewFake(now),
	}
	rec := &kgo.Record{Topic: "retry", Partition: 0, Offset: 0, Timestamp: now.Truncate(time.Millisecond)}
	c.mu.Lock()
	admitted := c.admissionLocked(rec)
	c.mu.Unlock()
	if admitted {
		t.Fatal("future timestamp admitted")
	}
	want := rec.Timestamp.Add(time.Millisecond + 10*time.Second)
	if !c.heldUntil[key].Equal(want) {
		t.Fatalf("heldUntil = %s, want %s", c.heldUntil[key], want)
	}
	c.clock.(*clock.Fake).Advance(want.Sub(now))
	c.mu.Lock()
	admitted = c.admissionLocked(rec)
	c.mu.Unlock()
	if !admitted {
		t.Fatal("due record not admitted")
	}
}

// A partition can be paused for read-ahead and for a delayed head at once. Clearing one reason
// must not resume a partition the other still holds.
func TestPartitionPauseReasonsReleaseIndependently(t *testing.T) {
	key := partitionKey{destination: "topic", partition: 0}
	c := &consumer{partitionPauses: make(map[partitionKey]partitionPauseSet), owned: map[partitionKey]bool{key: true}, clock: clock.NewReal()}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setPartitionPauseReasonLocked(key, partitionPauseReadAhead, true)
	c.setPartitionPauseReasonLocked(key, partitionPauseHeadHold, true)
	c.setPartitionPauseReasonLocked(key, partitionPauseHeadHold, false)
	if c.partitionPauses[key].empty() || c.pollWakePending {
		t.Fatalf("clearing headHold disturbed readAhead or woke prematurely: pauses=%v wake=%t", c.partitionPauses[key], c.pollWakePending)
	}
	c.setPartitionPauseReasonLocked(key, partitionPauseReadAhead, false)
	if _, held := c.partitionPauses[key]; held {
		t.Fatalf("clearing last pause: held=%t wake=%t", held, c.pollWakePending)
	}
}

func TestHeldHeadRevokeDropsQueueAndTimer(t *testing.T) {
	now := time.Unix(100, 0)
	key := partitionKey{destination: "topic", partition: 0}
	c := &consumer{
		cfg: driver.ConsumerConfig{Destinations: []string{"topic"}}, budgets: map[string]int{"topic": 1},
		userPaused:      make(map[string]bool),
		partitionPauses: map[partitionKey]partitionPauseSet{key: {partitionPauseHeadHold: {}}},
		pending:         map[partitionKey][]*kgo.Record{key: {{Topic: "topic", Partition: 0, Offset: 7}}},
		heldUntil:       map[partitionKey]time.Time{key: now.Add(time.Minute)}, owned: map[partitionKey]bool{key: true},
		trackers: make(map[partitionKey]*ackTracker), settlers: make(map[partitionKey]*settler),
		messages: make(chan driver.InboundMessage, 1), errors: make(chan error, 1),
		unsettled: make(map[string]int),
		settlerCh: make(chan struct{}, 1), commitFn: commitNothing, clock: clock.NewFake(now),
	}
	c.mu.Lock()
	c.syncHeadTimerLocked()
	c.mu.Unlock()
	c.onPartitionsLost(context.Background(), nil, map[string][]int32{"topic": {0}})
	if len(c.pending) != 0 || len(c.heldUntil) != 0 || len(c.partitionPauses) != 0 || c.pollWakePending {
		t.Fatalf("stale state survived lost: pending=%v held=%v pauses=%v wake=%t", c.pending, c.heldUntil, c.partitionPauses, c.pollWakePending)
	}
}

func TestHeadHoldTimer(t *testing.T) {
	waitState := func(t *testing.T, label string, ok func() bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		for !ok() {
			if err := clock.NewReal().Sleep(ctx, time.Millisecond); err != nil {
				t.Fatalf("timed out waiting for %s", label)
			}
		}
	}
	t.Run("wakes and rearms", func(t *testing.T) {
		now := time.Unix(100, 0)
		key := partitionKey{destination: "topic", partition: 0}
		clk := clock.NewFake(now)
		pollDone := make(chan struct{})
		c := &consumer{
			partitionPauses: make(map[partitionKey]partitionPauseSet), heldUntil: make(map[partitionKey]time.Time),
			pollDone: pollDone, headTimerChanged: make(chan struct{}, 1), clock: clk,
		}
		c.mu.Lock()
		c.setHeadHoldLocked(key, now.Add(time.Second))
		c.mu.Unlock()
		var wg sync.WaitGroup
		wg.Go(c.headHoldLoop)
		defer wg.Wait()
		defer close(pollDone)

		clk.Advance(time.Second - time.Millisecond)
		if headHoldWoken(c) {
			t.Fatal("woke before due")
		}
		clk.Advance(time.Millisecond)
		waitState(t, "timer wake", func() bool { return headHoldWoken(c) })

		c.mu.Lock()
		c.pollWakePending = false
		c.setHeadHoldLocked(key, clk.Now().Add(time.Second))
		c.mu.Unlock()
		clk.Advance(time.Second)
		waitState(t, "rearm wake", func() bool { return headHoldWoken(c) })
	})
	// An expired hold stays in heldUntil until the poll loop admits its head. The timer must arm
	// for the next live hold, or it would fire again at once for the expired one.
	t.Run("rearms past expired hold", func(t *testing.T) {
		now := time.Unix(100, 0)
		clk := clock.NewFake(now)
		pollDone := make(chan struct{})
		c := &consumer{
			partitionPauses: make(map[partitionKey]partitionPauseSet), heldUntil: make(map[partitionKey]time.Time),
			pollDone: pollDone, headTimerChanged: make(chan struct{}, 1), clock: clk,
		}
		c.mu.Lock()
		c.setHeadHoldLocked(partitionKey{destination: "expired"}, now.Add(time.Second))
		c.setHeadHoldLocked(partitionKey{destination: "live"}, now.Add(time.Minute))
		c.mu.Unlock()
		var wg sync.WaitGroup
		wg.Go(c.headHoldLoop)
		defer wg.Wait()
		defer close(pollDone)

		clk.Advance(time.Second)
		waitState(t, "next due arm", func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			return c.headTimerDue.Equal(now.Add(time.Minute))
		})
		c.mu.Lock()
		c.pollWakePending = false
		c.mu.Unlock()
		clk.Advance(now.Add(time.Minute).Sub(clk.Now()) - time.Millisecond)
		if headHoldWoken(c) {
			t.Fatal("re-armed at expired hold")
		}
		clk.Advance(time.Millisecond)
		waitState(t, "live hold wake", func() bool { return headHoldWoken(c) })
	})
}

func headHoldWoken(c *consumer) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pollWakePending
}

func requeueRevokeConsumer(t *testing.T, key partitionKey, tracker *ackTracker) (*consumer, *settler) {
	t.Helper()
	c := &consumer{
		cfg: driver.ConsumerConfig{Destinations: []string{key.destination}}, budgets: map[string]int{key.destination: 1},
		userPaused: make(map[string]bool), partitionPauses: make(map[partitionKey]partitionPauseSet),
		pending: make(map[partitionKey][]*kgo.Record), heldUntil: make(map[partitionKey]time.Time),
		requeued: make(map[partitionKey]int), owned: map[partitionKey]bool{key: true},
		trackers: map[partitionKey]*ackTracker{key: tracker}, settlers: make(map[partitionKey]*settler),
		messages: make(chan driver.InboundMessage, 1), errors: make(chan error, 1),
		unsettled: map[string]int{key.destination: 1}, admitted: 1,
		settlerCh: make(chan struct{}, 1), commitFn: commitNothing, clock: clock.NewFake(time.Unix(100, 0)),
	}
	s := &settler{owner: c, record: &kgo.Record{Topic: key.destination, Partition: key.partition, Offset: 4}, tracker: tracker, key: key}
	c.settlers[s.key] = s
	return c, s
}

func TestConsumerRequeueRevokeAndReassignment(t *testing.T) {
	key := partitionKey{destination: "topic", partition: 0}
	for _, tc := range []struct {
		name     string
		reassign bool
	}{
		{name: "after revoke"},
		{name: "after reassignment", reassign: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, s := requeueRevokeConsumer(t, key, newAckTracker(4))
			c.dropTracker(key.destination, key.partition)
			if tc.reassign {
				c.onPartitionsAssigned(context.Background(), nil, map[string][]int32{key.destination: {key.partition}})
				c.mu.Lock()
				c.trackers[key] = newAckTracker(4)
				c.mu.Unlock()
			}
			if err := s.Nack(context.Background(), driver.NackOptions{Requeue: true}); err != nil {
				t.Fatalf("Nack(requeue) = %v", err)
			}
			if c.requeued[key] != 0 || len(c.pending[key]) != 0 || c.unsettled[key.destination] != 0 || heldCount(c, key) != 0 {
				t.Fatalf("stale requeue retained state: req=%d pend=%d uns=%d out=%d", c.requeued[key], len(c.pending[key]), c.unsettled[key.destination], heldCount(c, key))
			}
		})
	}
	// A user pause keeps the requeue in the queue with its slot. The revoke must release that
	// slot, because this consumer will never redeliver the record.
	t.Run("revoke releases queued requeue charge", func(t *testing.T) {
		c, s := requeueRevokeConsumer(t, key, newAckTracker(4))
		c.userPaused[key.destination] = true
		if err := s.Nack(context.Background(), driver.NackOptions{Requeue: true}); err != nil || c.requeued[key] != 1 || c.unsettled[key.destination] != 1 {
			t.Fatalf("owned paused requeue: err=%v req=%d uns=%d", err, c.requeued[key], c.unsettled[key.destination])
		}
		c.dropTracker(key.destination, key.partition)
		if c.unsettled[key.destination] != 0 || heldCount(c, key) != 0 || c.requeued[key] != 0 {
			t.Fatalf("revoke kept charges: uns=%d out=%d req=%d", c.unsettled[key.destination], heldCount(c, key), c.requeued[key])
		}
	})
	t.Run("hands redelivery over and releases on revoke", func(t *testing.T) {
		c, s := requeueRevokeConsumer(t, key, newAckTracker(4))
		if err := s.Nack(context.Background(), driver.NackOptions{Requeue: true}); err != nil || len(c.messages) != 1 || c.requeued[key] != 0 || c.unsettled[key.destination] != 1 {
			t.Fatalf("handoff: err=%v msgs=%d req=%d uns=%d", err, len(c.messages), c.requeued[key], c.unsettled[key.destination])
		}
		c.dropTracker(key.destination, key.partition)
		if c.unsettled[key.destination] != 0 || heldCount(c, key) != 0 {
			t.Fatalf("revoke kept buffered charge: uns=%d out=%d", c.unsettled[key.destination], heldCount(c, key))
		}
	})
	t.Run("full destination stays fetchable", func(t *testing.T) {
		c, _ := requeueRevokeConsumer(t, key, newAckTracker(4))
		client, err := kgo.NewClient(noDialKafkaOption())
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		c.client = client
		c.mu.Lock()
		admitted := c.admissionLocked(&kgo.Record{Topic: key.destination, Partition: 1, Offset: 1})
		c.mu.Unlock()
		if admitted {
			t.Fatal("record admitted past the destination budget")
		}
		if paused := client.PauseFetchTopics(); len(paused) != 0 {
			t.Fatalf("a full budget paused %v; franz-go would discard and refetch its buffered records", paused)
		}
	})
}

func TestConsumerRequeueRevokeKeepsOtherPartitionCharged(t *testing.T) {
	first, second := partitionKey{destination: "topic", partition: 0}, partitionKey{destination: "topic", partition: 1}
	c, pred := requeueRevokeConsumer(t, first, newAckTracker(4))
	c.cfg.Prefetch, c.budgets[first.destination], c.unsettled[first.destination], c.admitted = 2, 2, 2, 2
	c.owned[second], c.trackers[second] = true, newAckTracker(4)
	other := &settler{owner: c, key: second, tracker: c.trackers[second], record: &kgo.Record{Topic: "topic", Partition: 1, Offset: 4}}
	c.settlers[other.key] = other
	c.userPaused[first.destination] = true

	revoked := make(chan struct{})
	// Start a revoke in the middle of the requeue. If the requeue holds c.mu here, the revoke
	// can only run after it, so waiting would deadlock. If it does not, the revoke runs to
	// completion inside the gap. The totals must be right either way.
	c.beforeRequeueCompletion = func() {
		unlocked := c.mu.TryLock()
		if unlocked {
			c.mu.Unlock()
		}
		go func() {
			c.dropTracker(first.destination, first.partition)
			close(revoked)
		}()
		if unlocked {
			<-revoked
		}
	}
	err := pred.Nack(context.Background(), driver.NackOptions{Requeue: true})
	<-revoked
	if err != nil {
		t.Fatalf("Nack(requeue) = %v", err)
	}
	c.mu.Lock()
	predRet := c.settlers[first] == pred
	otherRet := c.settlers[second] == other
	if c.unsettled[first.destination] != 1 || c.admitted != 1 || heldCount(c, first) != 0 || heldCount(c, second) != 1 ||
		len(c.pending[first]) != 0 || c.requeued[first] != 0 || !pred.settled || predRet || other.settled || !otherRet {
		c.mu.Unlock()
		t.Fatal("requeue/revoke did not end only predecessor")
	}
	c.mu.Unlock()

	c.beforeRequeueCompletion = nil
	c.dropTracker(second.destination, second.partition)
	if err := other.Nack(context.Background(), driver.NackOptions{Requeue: true}); err != nil {
		t.Fatalf("other Nack = %v", err)
	}
	if c.unsettled[first.destination] != 0 || c.admitted != 0 || heldCount(c, first) != 0 || heldCount(c, second) != 0 {
		t.Fatal("charges remained after both deliveries ended")
	}
}

// A settlement from an ended ownership must not commit after the same partition is assigned
// again. The settler keeps its old tracker, so a new tracker at the same or a higher offset must
// not accept it.
func TestConsumerRevokedSettlerCannotCommitThroughReassignedTracker(t *testing.T) {
	key := partitionKey{destination: "topic", partition: 0}
	for _, tc := range []struct {
		name       string
		installNew bool
		newBase    int64
		settle     func(*settler) error
	}{
		{name: "ack same offset", installNew: true, newBase: 4, settle: func(s *settler) error { return s.Ack(context.Background()) }},
		{name: "ack higher offset", installNew: true, newBase: 10, settle: func(s *settler) error { return s.Ack(context.Background()) }},
		{name: "ack no tracker", settle: func(s *settler) error { return s.Ack(context.Background()) }},
		{name: "discard nack", installNew: true, newBase: 4, settle: func(s *settler) error { return s.Nack(context.Background(), driver.NackOptions{}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, s := requeueRevokeConsumer(t, key, newAckTracker(4))
			commits := 0
			c.commitFn = func(context.Context, map[partitionKey]int64) map[partitionKey]error { commits++; return nil }
			c.onPartitionsLost(context.Background(), nil, map[string][]int32{key.destination: {key.partition}})
			c.onPartitionsAssigned(context.Background(), nil, map[string][]int32{key.destination: {key.partition}})
			var reassigned *ackTracker
			if tc.installNew {
				reassigned = newAckTracker(tc.newBase)
				c.mu.Lock()
				c.trackers[key] = reassigned
				c.mu.Unlock()
			}
			if err := tc.settle(s); !errors.Is(err, ErrRevoked) || commits != 0 {
				t.Fatalf("settle=%v commits=%d, want ErrRevoked/0", err, commits)
			}
			if reassigned != nil && reassigned.CommitPoint() != tc.newBase {
				t.Fatalf("CommitPoint = %d, want %d", reassigned.CommitPoint(), tc.newBase)
			}
			if !tc.installNew && c.trackers[key] != nil {
				t.Fatalf("old settler created tracker for reassigned partition")
			}
		})
	}
}

func heldCount(c *consumer, key partitionKey) int {
	if c.settlers[key] != nil {
		return 1
	}
	return 0
}

func TestReadAheadPausesOnBytesAndResumesAtHalf(t *testing.T) {
	key := partitionKey{destination: "topic", partition: 0}
	record := func() *kgo.Record {
		return &kgo.Record{Topic: "topic", Value: make([]byte, readAheadMaxBytes/8), Headers: []kgo.RecordHeader{{Key: "h"}}}
	}
	c := &consumer{pending: make(map[partitionKey][]*kgo.Record), partitionPauses: make(map[partitionKey]partitionPauseSet)}
	paused := func(records int) bool {
		c.pending[key] = nil
		for range records {
			c.pending[key] = append(c.pending[key], record())
		}
		c.syncReadAheadPauseLocked(key)
		_, held := c.partitionPauses[key][partitionPauseReadAhead]
		return held
	}
	for _, step := range []struct {
		records int
		want    bool
	}{{7, false}, {8, true}, {7, true}, {4, true}, {3, false}, {7, false}} {
		if got := paused(step.records); got != step.want {
			t.Fatalf("paused=%t with %d of 8 records queued, want %t", got, step.records, step.want)
		}
	}
}
