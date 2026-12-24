package kafka

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func (w *testWindow) fetchAt(key partitionKey, offset int64, at time.Time) {
	w.t.Helper()
	record := testRecord(key, offset)
	record.Timestamp = at
	require.True(w.t, w.handleFetches(kafkaTestFetches(w.t, key.destination, key.partition, 0, record)))
}

func delayedConfig(prefetch int) driver.ConsumerConfig {
	return driver.ConsumerConfig{Prefetch: prefetch, Delays: map[string]time.Duration{testTopic: 10 * time.Second}}
}

func (w *testWindow) runHeadHoldLoop() {
	w.pollDone = make(chan struct{})
	var loop sync.WaitGroup
	loop.Go(w.headHoldLoop)
	w.t.Cleanup(func() {
		close(w.pollDone)
		loop.Wait()
	})
}

func TestConsumerAdmissionUsesRecordTimestamp(t *testing.T) {
	// Kafka stores timestamps in whole milliseconds, so the publish happened somewhere inside
	// the stored millisecond. Only the end of that millisecond plus the delay is never early.
	now := time.Unix(100, 0).Add(750 * time.Microsecond)
	fake := clock.NewFake(now)
	w := newTestWindow(t, delayedConfig(1))
	w.clock = fake
	w.assign(0)
	stored := now.Truncate(time.Millisecond)
	w.fetchAt(testPartition(0), 0, stored)
	require.Empty(t, w.received())
	want := stored.Add(time.Millisecond + 10*time.Second)
	require.True(t, w.owned[testPartition(0)].heldUntil.Equal(want))
	fake.Advance(want.Sub(now))
	w.mu.Lock()
	w.endHoldsLocked()
	w.mu.Unlock()
	require.Len(t, w.received(), 1)
}

// A partition can be paused for a delayed head and for read-ahead at once. The end of one must not
// resume a partition that the other still holds.
func TestPauseEndsOnlyWithoutAnyReason(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, delayedConfig(100))
		w.runHeadHoldLoop()
		key := testPartition(0)
		w.assign(0)
		w.budgets[testTopic] = 1
		for offset := range int64(readAheadMinRecords) {
			w.fetchAt(key, offset, time.Now())
		}
		require.True(t, w.fetchPaused(key), "held head")
		time.Sleep(10*time.Second + time.Millisecond)
		synctest.Wait()
		messages := w.started()
		require.Len(t, messages, 1)
		require.True(t, w.fetchPaused(key), "99 records are still queued")
		for len(w.owned[key].waiting) > readAheadMinRecords/2 {
			require.True(t, w.fetchPaused(key))
			require.NoError(t, ack(messages[0]))
			messages = w.started()
		}
		require.False(t, w.fetchPaused(key))
	})
}

func TestLosingAHeldPartitionDropsItsHold(t *testing.T) {
	w := newTestWindow(t, delayedConfig(1))
	key := testPartition(0)
	w.assign(0)
	w.fetchAt(key, 7, time.Now())
	require.True(t, w.headTimerSet)
	require.True(t, w.fetchPaused(key))
	w.lose(0)
	require.Empty(t, w.owned)
	require.False(t, w.headTimerSet)
	w.assign(0)
	require.False(t, w.fetchPaused(key), "the client keeps a pause across assignments")
}

func TestHeadHoldTimer(t *testing.T) {
	timed(t, "hands out each head when it is due", func(t *testing.T) {
		w := newTestWindow(t, delayedConfig(10))
		w.runHeadHoldLoop()
		w.assign(0)
		start := time.Now()
		w.fetchAt(testPartition(0), 0, start)
		w.fetchAt(testPartition(0), 1, start.Add(5*time.Second))
		for _, delay := range []time.Duration{10 * time.Second, 15 * time.Second} {
			message := <-w.messages
			require.Equal(t, delay+time.Millisecond, time.Since(start))
			require.NoError(t, ack(message))
		}
	})
	// The user paused the topic whose hold ends first. That end must not keep the timer busy, or the
	// other topic's record would wait for a resume.
	timed(t, "an ended hold does not block a later one", func(t *testing.T) {
		cfg := delayedConfig(10)
		cfg.Destinations = []string{testTopic, "later"}
		cfg.Delays["later"] = time.Minute
		w := newTestWindow(t, cfg)
		w.runHeadHoldLoop()
		start := time.Now()
		later := partitionKey{destination: "later"}
		w.onPartitionsAssigned(context.Background(), nil, map[string][]int32{testTopic: {0}, "later": {0}})
		w.fetchAt(testPartition(0), 0, start)
		w.fetchAt(later, 0, start)
		require.NoError(t, w.Pause(testTopic))
		require.Equal(t, "later", (<-w.messages).Destination)
		require.Equal(t, time.Minute+time.Millisecond, time.Since(start))
		require.NoError(t, w.Resume(testTopic))
		require.Len(t, w.received(), 1, "the resume looks at the head again")
	})
}

func TestReadAheadPausesOnBytesAndRecordsAndResumesAtHalf(t *testing.T) {
	for name, tc := range map[string]struct {
		size, limit int
	}{
		"bytes":   {readAheadMaxBytes / 8, 8},
		"records": {1, readAheadMinRecords},
	} {
		t.Run(name, func(t *testing.T) {
			w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
			key := testPartition(0)
			w.assign(0)
			w.fetch(key, 0)
			message := w.started()[0]
			for i := range tc.limit {
				require.False(t, w.fetchPaused(key), "%d records queued", i)
				record := testRecord(key, int64(i+1))
				record.Key, record.Value = nil, make([]byte, tc.size)
				w.handleFetches(kafkaTestFetches(t, testTopic, 0, 0, record))
			}
			for queued := tc.limit; queued > tc.limit/2; queued-- {
				require.True(t, w.fetchPaused(key), "%d records queued", queued)
				require.NoError(t, ack(message))
				message = w.started()[0]
			}
			require.False(t, w.fetchPaused(key))
		})
	}
}

// franz-go throws away what it buffered for a paused partition and fetches it again, so a full budget
// must not pause.
func TestFullDestinationStaysFetchable(t *testing.T) {
	w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
	w.assign(0, 1)
	w.fetch(testPartition(0), 0)
	w.fetch(testPartition(1), 0)
	require.Len(t, w.received(), 1)
	require.Empty(t, w.client.PauseFetchPartitions(nil))
	require.Empty(t, w.client.PauseFetchTopics())
}

func TestRequeueAfterThePartitionMoved(t *testing.T) {
	for name, reassign := range map[string]bool{"after revoke": false, "after reassignment": true} {
		t.Run(name, func(t *testing.T) {
			w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
			w.assign(0)
			w.fetch(testPartition(0), 4)
			message := w.started()[0]
			w.lose(0)
			if reassign {
				w.assign(0)
			}
			require.NoError(t, requeue(message), "the next owner fetches the record")
			w.charged(0)
			require.Empty(t, w.received())
			require.Empty(t, w.leftover)
		})
	}
	t.Run("a queued requeue holds no slot", func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
		w.assign(0)
		w.fetch(testPartition(0), 4)
		message := w.started()[0]
		require.NoError(t, w.Pause(testTopic))
		require.NoError(t, requeue(message))
		w.charged(0)
		require.Len(t, w.owned[testPartition(0)].requeued, 1)
		w.lose(0)
		require.NoError(t, w.Resume(testTopic))
		require.Empty(t, w.received())
	})
	t.Run("a redelivery nobody read releases its slot at start", func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
		w.assign(0)
		w.fetch(testPartition(0), 4)
		require.NoError(t, requeue(w.started()[0]))
		w.charged(1)
		w.lose(0)
		require.ErrorIs(t, w.received()[0].Settle.(driver.Starter).Start(), ErrRevoked)
		w.charged(0)
	})
}

// Run it with -race: a requeue and a revoke of the same delivery release its slot once.
func TestRequeueDuringARevokeKeepsTheOtherPartitionCharged(t *testing.T) {
	for range 50 {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 2})
		w.assign(0, 1)
		w.fetch(testPartition(0), 4)
		w.fetch(testPartition(1), 4)
		messages := w.started()
		if messages[0].Ref.Partition != 0 {
			messages[0], messages[1] = messages[1], messages[0]
		}
		require.NoError(t, w.Pause(testTopic))
		lost := inBackground(func() error { w.lose(0); return nil })
		require.NoError(t, requeue(messages[0]))
		<-lost
		w.charged(1)
		require.EqualValues(t, 1, w.owned[testPartition(1)].outstanding)
		w.lose(1)
		require.NoError(t, requeue(messages[1]))
		w.charged(0)
	}
}

// A settlement of an ended assignment must not commit through the next one, whatever offsets that one
// has.
func TestSettlementOfAnEndedAssignmentCannotCommit(t *testing.T) {
	for name, tc := range map[string]struct {
		next   []int64
		settle func(driver.InboundMessage) error
	}{
		"ack at the same offset":   {[]int64{4}, ack},
		"ack below the new offset": {[]int64{10}, ack},
		"ack before any fetch":     {nil, ack},
		"discard": {[]int64{4}, func(m driver.InboundMessage) error {
			return m.Settle.Nack(context.Background(), driver.NackOptions{})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 2})
			w.assign(0)
			w.fetch(testPartition(0), 4)
			message := w.started()[0]
			w.lose(0)
			w.assign(0)
			if len(tc.next) > 0 {
				w.fetch(testPartition(0), tc.next...)
			}
			err := tc.settle(message)
			require.ErrorIs(t, err, ErrRevoked)
			requireKind(t, driver.KindFatal, err)
			require.Zero(t, w.log.requests())
			if len(tc.next) > 0 {
				require.Equal(t, tc.next[0], w.owned[testPartition(0)].point().offset)
			}
		})
	}
}

// With order by partition, a record of the new assignment waits for the old handler.
func TestReturningPartitionWaitsForItsOldHandler(t *testing.T) {
	for ordering, waits := range map[driver.Ordering]bool{driver.OrderingPartition: true, driver.OrderingKey: false, driver.OrderingNone: false} {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 3, Ordering: ordering})
		w.assign(0)
		w.fetch(testPartition(0), 0)
		old := w.started()[0]
		w.lose(0)
		w.assign(0)
		w.fetch(testPartition(0), 0, 1)
		if !waits {
			require.Len(t, w.received(), 2)
			continue
		}
		require.Empty(t, w.received())
		require.ErrorIs(t, ack(old), ErrRevoked)
		require.Equal(t, []int64{0}, refOffsets(w.received()), "the end of the old handler hands it out")
	}
}

func TestOldHandlerWakesADelayedHead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := delayedConfig(1)
		cfg.Ordering = driver.OrderingPartition
		w := newTestWindow(t, cfg)
		w.runHeadHoldLoop()
		w.assign(0)
		w.handleFetches(kafkaTestFetches(t, testTopic, 0, 0, &kgo.Record{Topic: testTopic, Offset: 0}))
		old := w.started()[0]
		w.lose(0)
		w.assign(0)
		start := time.Now()
		w.fetchAt(testPartition(0), 1, start)
		time.Sleep(time.Minute)
		require.Empty(t, w.received())
		w.fetchAt(testPartition(0), 2, time.Now())
		require.ErrorIs(t, ack(old), ErrRevoked)
		next := w.received()
		require.Equal(t, []int64{1}, refOffsets(next))
		require.NoError(t, ack(next[0]))
		require.EqualValues(t, 2, (<-w.messages).Ref.Offset)
	})
}
