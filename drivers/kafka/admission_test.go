package kafka

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

func TestPartitionOrderHandsOutOneRecord(t *testing.T) {
	w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10, Ordering: driver.OrderingPartition})
	w.assign(0)
	w.fetch(testPartition(0), 0, 1, 2)
	for want := range int64(3) {
		messages := w.started()
		require.Equal(t, []int64{want}, refOffsets(messages))
		require.NoError(t, ack(messages[0]), "the settlement hands out the next record itself")
	}
	require.Empty(t, w.received())
	w.charged(0)
}

func TestKeyOrderHandsOutOneRecordPerKey(t *testing.T) {
	w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10, Ordering: driver.OrderingKey})
	w.assign(0)
	records := make([]*kgo.Record, 0, 4)
	for offset, key := range []string{"a", "a", "b", "a"} {
		record := testRecord(testPartition(0), int64(offset))
		record.Key = []byte(key)
		records = append(records, record)
	}
	w.handleFetches(kafkaTestFetches(t, testTopic, 0, 0, records...))
	messages := w.started()
	require.Equal(t, []int64{0, 2}, refOffsets(messages))
	require.NoError(t, ack(messages[1]))
	require.Empty(t, w.received(), "key a is still busy")
	require.NoError(t, ack(messages[0]))
	require.Equal(t, []int64{1}, refOffsets(w.started()))
}

func TestNoOrderFillsEverySlot(t *testing.T) {
	w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 3})
	w.assign(0)
	w.fetch(testPartition(0), offsetRange(0, 5)...)
	messages := w.started()
	require.Equal(t, []int64{0, 1, 2}, refOffsets(messages))
	w.charged(3)
	require.NoError(t, ack(messages[2]))
	require.Equal(t, []int64{3}, refOffsets(w.started()))
	require.Empty(t, w.log.offsets(testPartition(0)), "record 0 is unfinished, so nothing new can be stored")
}

// One settlement can unblock many records. All of them must go out with it, because no later event
// may come.
func TestSlowRecordFreesTheWholeSpanWhenItSettles(t *testing.T) {
	w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
	w.rules.span = 10
	w.assign(0)
	w.fetch(testPartition(0), offsetRange(0, 30)...)
	messages := w.started()
	require.Len(t, messages, 10)
	for _, message := range messages[1:] {
		require.NoError(t, ack(message))
	}
	require.Empty(t, w.received(), "the span is used up")
	w.charged(1)
	require.NoError(t, ack(messages[0]))
	require.Equal(t, offsetRange(10, 20), refOffsets(w.started()))
	w.charged(10)
}

func TestSettlementServesAnotherPartition(t *testing.T) {
	w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1, Ordering: driver.OrderingPartition})
	w.assign(0, 1)
	w.fetch(testPartition(0), 0)
	w.fetch(testPartition(1), 0)
	first := w.started()
	require.Len(t, first, 1)
	require.NoError(t, ack(first[0]))
	second := w.started()
	require.Len(t, second, 1)
	require.NotEqual(t, first[0].Ref.Partition, second[0].Ref.Partition)
}

// One slot, a partition with a backlog, and another with one record. Without turns the backlog would
// take the slot back on every settlement.
func TestSlotSharingFairness(t *testing.T) {
	orderings := []driver.Ordering{driver.OrderingNone, driver.OrderingKey, driver.OrderingPartition}
	twoTopics := driver.ConsumerConfig{Prefetch: 1, Destinations: []string{testTopic, "other"}, PerDestination: map[string]int{testTopic: 2, "other": 2}}
	for name, tc := range map[string]struct {
		cfg     driver.ConsumerConfig
		waiting partitionKey
	}{
		"aggregate":   {twoTopics, partitionKey{destination: "other"}},
		"destination": {driver.ConsumerConfig{Prefetch: 1}, testPartition(1)},
	} {
		for _, ordering := range orderings {
			t.Run(fmt.Sprintf("%s/ordering %d", name, ordering), func(t *testing.T) {
				cfg := tc.cfg
				cfg.Ordering = ordering
				w := newTestWindow(t, cfg)
				w.assign(0)
				w.onPartitionsAssigned(context.Background(), nil, map[string][]int32{tc.waiting.destination: {tc.waiting.partition}})
				w.fetch(testPartition(0), offsetRange(0, 8)...)
				w.fetch(tc.waiting, 0)
				for turn := range 3 {
					messages := w.started()
					require.Len(t, messages, 1)
					if messages[0].Destination == tc.waiting.destination && messages[0].Ref.Partition == tc.waiting.partition {
						return
					}
					require.Less(t, turn, 2, "the partition with one record was starved")
					require.NoError(t, ack(messages[0]))
				}
			})
		}
	}
}

// Two topics that both have a backlog keep the total budget used up, so every settlement picks among
// all partitions.
func TestBacklogsOfTwoTopicsShareEveryPartition(t *testing.T) {
	const settlements, share = 1600, 100
	partitions := []int32{0, 1, 2, 3, 4, 5, 6, 7}
	for _, ordering := range []driver.Ordering{driver.OrderingNone, driver.OrderingPartition} {
		for _, budget := range []int{1, 4} {
			t.Run(fmt.Sprintf("ordering %d/budget %d", ordering, budget), func(t *testing.T) {
				topics := []string{testTopic, "other"}
				w := newTestWindow(t, driver.ConsumerConfig{
					Prefetch: 2 * budget, Destinations: topics, Ordering: ordering,
					PerDestination: map[string]int{testTopic: budget, "other": budget},
				})
				w.onPartitionsAssigned(context.Background(), nil, map[string][]int32{testTopic: partitions, "other": partitions})
				for _, topic := range topics {
					for _, partition := range partitions {
						w.fetch(partitionKey{destination: topic, partition: partition}, offsetRange(0, 1000)...)
					}
				}
				served := make(map[partitionKey]int)
				var held []driver.InboundMessage
				for range settlements {
					held = append(held, w.started()...)
					require.NotEmpty(t, held)
					served[partitionKey{destination: held[0].Destination, partition: held[0].Ref.Partition}]++
					require.NoError(t, ack(held[0]))
					held = held[1:]
				}
				for _, topic := range topics {
					for _, partition := range partitions {
						require.InDelta(t, share, served[partitionKey{destination: topic, partition: partition}], share/10, "%s/%d", topic, partition)
					}
				}
			})
		}
	}
}

func TestAggregateAdmission(t *testing.T) {
	other := partitionKey{destination: "other"}
	open := func(t *testing.T, prefetch int) *testWindow {
		w := newTestWindow(t, driver.ConsumerConfig{
			Prefetch: prefetch, Destinations: []string{testTopic, "other"}, Ordering: driver.OrderingPartition,
			PerDestination: map[string]int{testTopic: 2, "other": 2},
		})
		w.onPartitionsAssigned(context.Background(), nil, map[string][]int32{testTopic: {0}, "other": {0}})
		return w
	}
	t.Run("ack refills another destination", func(t *testing.T) {
		w := open(t, 1)
		w.fetch(testPartition(0), 0)
		w.fetch(other, 0)
		held := w.started()
		require.Len(t, held, 1)
		require.NoError(t, ack(held[0]))
		require.Equal(t, "other", w.started()[0].Destination)
	})
	t.Run("a requeued record takes a new slot", func(t *testing.T) {
		w := open(t, 1)
		w.fetch(testPartition(0), 0)
		held := w.started()
		require.NoError(t, requeue(held[0]))
		w.charged(1)
		again := w.started()
		require.Equal(t, held[0].Ref, again[0].Ref)
		require.NoError(t, ack(again[0]))
		w.charged(0)
	})
	t.Run("a requeue lets another destination have its turn", func(t *testing.T) {
		w := open(t, 1)
		w.fetch(testPartition(0), 0)
		w.fetch(other, 0)
		held := w.started()
		require.NoError(t, requeue(held[0]))
		next := w.started()
		require.Equal(t, "other", next[0].Destination)
		require.NoError(t, ack(next[0]))
		require.Equal(t, held[0].Ref, w.started()[0].Ref)
	})
	t.Run("a revoked delivery keeps its slot until it settles", func(t *testing.T) {
		w := open(t, 1)
		w.fetch(testPartition(0), 0)
		w.fetch(other, 0)
		held := w.started()
		w.lose(0)
		require.Empty(t, w.received(), "its handler still runs")
		require.ErrorIs(t, ack(held[0]), ErrRevoked)
		require.Equal(t, "other", w.started()[0].Destination)
	})
	t.Run("an unread delivery gives its slot back when its start fails", func(t *testing.T) {
		w := open(t, 1)
		w.fetch(testPartition(0), 0)
		w.fetch(other, 0)
		w.lose(0)
		unread := w.received()
		require.Len(t, unread, 1)
		require.ErrorIs(t, unread[0].Settle.(driver.Starter).Start(), ErrRevoked)
		require.Equal(t, "other", w.started()[0].Destination)
	})
	t.Run("without a total, each destination has its own window", func(t *testing.T) {
		w := open(t, 0)
		w.fetch(testPartition(0), 0)
		w.fetch(other, 0)
		require.Len(t, w.started(), 2)
	})
	t.Run("a delivery lost during a drain gives its slot back", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			w := open(t, 1)
			w.fetch(testPartition(0), 0)
			w.fetch(other, 0)
			held := w.started()
			require.NoError(t, w.Drain(context.Background()))
			w.lose(0)
			require.ErrorIs(t, ack(held[0]), ErrRevoked)
			require.Empty(t, w.received(), "a draining consumer hands out nothing")
			w.charged(0)
			require.NoError(t, w.Stop(context.Background()))
		})
	})
}

func TestDrainEndsAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
		w.assign(0)
		w.fetch(testPartition(0), 0, 1, 2)
		held := w.started()
		require.NoError(t, w.Drain(context.Background()))
		require.NoError(t, ack(held[0]))
		require.Empty(t, w.received())
		require.NoError(t, w.Drain(context.Background()))
		require.NoError(t, w.Stop(context.Background()))
		require.Equal(t, int64(1), w.log.offsets(testPartition(0))[0])
	})
}

// The poll loop and the settling callers admit from the same window. Run it with -race.
func TestSettlementKeepsPartitionOrderAgainstTheLoop(t *testing.T) {
	const records = 200
	w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 4, Ordering: driver.OrderingPartition})
	w.assign(0)
	loop := make(chan struct{})
	go func() {
		defer close(loop)
		for offset := range int64(records) {
			w.handleFetches(kafkaTestFetches(t, testTopic, 0, 0, testRecord(testPartition(0), offset)))
		}
	}()
	for want := range int64(records) {
		message := <-w.messages
		require.Equal(t, want, message.Ref.Offset)
		require.NoError(t, message.Settle.(driver.Starter).Start())
		require.NoError(t, ack(message))
	}
	<-loop
}

func TestRequeueIgnoresHandlerMutations(t *testing.T) {
	w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
	w.assign(0)
	record := testRecord(testPartition(0), 5)
	record.Key, record.Value = []byte("orig-key"), []byte("orig-body")
	record.Headers = []kgo.RecordHeader{{Key: "h", Value: []byte("orig-hdr")}}
	w.handleFetches(kafkaTestFetches(t, testTopic, 0, 0, record))
	first := w.started()[0]
	first.Key[0], first.Body[0], first.Headers[0].Value[0] = 'X', 'Y', 'Z'
	require.NoError(t, requeue(first))
	again := w.started()[0]
	require.True(t, bytes.Equal(again.Key, []byte("orig-key")) && bytes.Equal(again.Body, []byte("orig-body")))
	require.Equal(t, []byte("orig-hdr"), again.Headers[0].Value)
}

func TestRecordsOfAnUnownedPartitionAreDropped(t *testing.T) {
	w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
	w.fetch(testPartition(0), 7)
	require.Empty(t, w.received())
	require.Empty(t, w.owned, "the next assignment must not inherit a position")
	w.assign(0)
	w.revoke(0)
	w.fetch(testPartition(0), 42)
	require.Empty(t, w.received())
	w.assign(0)
	require.Empty(t, w.received())
	require.EqualValues(t, -1, w.owned[testPartition(0)].last)
}

func TestLosingOnePartitionLeavesTheOthers(t *testing.T) {
	w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
	w.assign(0, 1)
	w.fetch(testPartition(0), 0)
	w.fetch(testPartition(1), 0)
	w.started()
	kept := w.owned[testPartition(1)]
	w.lose(0)
	w.charged(2)
	require.Same(t, kept, w.owned[testPartition(1)])
	require.Equal(t, []*ownership{w.owned[testPartition(1)]}, w.order)
	require.EqualValues(t, 1, kept.outstanding)
}

func TestSettlerResults(t *testing.T) {
	open := func(t *testing.T) (*testWindow, driver.InboundMessage) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
		w.assign(0)
		w.fetch(testPartition(0), 0)
		return w, w.started()[0]
	}
	t.Run("a second start is harmless", func(t *testing.T) {
		w, message := open(t)
		require.NoError(t, message.Settle.(driver.Starter).Start())
		require.Equal(t, 1, w.owned[testPartition(0)].running)
	})
	t.Run("any call after a final result", func(t *testing.T) {
		_, message := open(t)
		require.NoError(t, ack(message))
		require.ErrorIs(t, ack(message), driver.ErrAlreadySettled)
		require.ErrorIs(t, requeue(message), driver.ErrAlreadySettled)
	})
	t.Run("an ended context leaves the delivery untouched", func(t *testing.T) {
		w, message := open(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		require.ErrorIs(t, message.Settle.Ack(ctx), context.Canceled)
		require.ErrorIs(t, message.Settle.Nack(ctx, driver.NackOptions{Requeue: true}), context.Canceled)
		w.charged(1)
		require.NoError(t, ack(message))
	})
	t.Run("a requeue after a failed ack is refused", func(t *testing.T) {
		w, message := open(t)
		w.log.respond(func(_ context.Context, _ int, points commitPoints) commitErrors {
			return failAll(points, errCommitResponseMissing)
		})
		require.ErrorIs(t, ack(message), errCommitResponseMissing)
		require.ErrorIs(t, requeue(message), driver.ErrAlreadySettled, "the record is finished, and the next commit may cover it")
	})
	t.Run("a discard commits", func(t *testing.T) {
		w, message := open(t)
		require.NoError(t, message.Settle.Nack(context.Background(), driver.NackOptions{}))
		require.Equal(t, []int64{1}, w.log.offsets(testPartition(0)))
	})
}
