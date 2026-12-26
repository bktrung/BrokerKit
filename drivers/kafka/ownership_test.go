package kafka

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

// testOwnership drives an ownership the way the consumer does, without a client.
type testOwnership struct {
	*ownership
	clock time.Time
}

func newTestOwnership(ordering driver.Ordering, span int64) *testOwnership {
	o := &testOwnership{clock: time.Unix(1000, 0)}
	o.ownership = newOwnership(partitionKey{destination: "orders"}, &windowRules{
		ordering: ordering, span: span,
		now: func() time.Time { return o.clock },
		due: func(r *kgo.Record) (time.Time, bool) { return r.Timestamp, !r.Timestamp.IsZero() },
	})
	return o
}

func (o *testOwnership) fetch(t *testing.T, offsets ...int64) {
	t.Helper()
	for _, offset := range offsets {
		require.True(t, o.fetched(&kgo.Record{Offset: offset, Key: []byte("k"), LeaderEpoch: int32(offset / 10)}), "offset %d", offset) //nolint:gosec // small test offsets
	}
}

// take hands out everything the rules allow and returns the offsets.
func (o *testOwnership) take() (offsets []int64) {
	for e := o.next(0); e != nil; e = o.next(0) {
		o.admit(e, &settler{})
		offsets = append(offsets, e.offset)
	}
	return offsets
}

func (o *testOwnership) find(offset int64) *entry {
	for _, e := range o.entries {
		if e.offset == offset {
			return e
		}
	}
	return nil
}

func (o *testOwnership) finish(offsets ...int64) {
	for _, offset := range offsets {
		o.outstanding--
		o.settle(o.find(offset))
	}
}

func (o *testOwnership) handBack(offset int64) {
	o.outstanding--
	o.requeue(o.find(offset))
}

func TestOwnershipCommitPointWithGaps(t *testing.T) {
	o := newTestOwnership(driver.OrderingNone, 1000)
	require.False(t, o.unconfirmed(), "nothing to store before the first fetch")
	o.fetch(t, 5, 6, 9, 20)
	require.False(t, o.fetched(&kgo.Record{Offset: 20}), "a repeated offset means that the log went back")
	require.Equal(t, commitPoint{5, 0}, o.point())
	o.take()
	o.finish(5, 6)
	require.Equal(t, commitPoint{9, 0}, o.point(), "the point is the next record, not the acknowledged offset plus one")
	o.finish(9)
	require.Equal(t, commitPoint{20, 2}, o.point())
	o.finish(20)
	require.Equal(t, commitPoint{21, 2}, o.point())
}

func TestOwnershipRequeueComesFirstAndIgnoresTheSpan(t *testing.T) {
	for _, ordering := range []driver.Ordering{driver.OrderingNone, driver.OrderingKey} {
		o := newTestOwnership(ordering, 3)
		for offset := range int64(8) {
			require.True(t, o.fetched(&kgo.Record{Offset: offset, Key: fmt.Append(nil, offset)}))
		}
		require.Equal(t, []int64{0, 1, 2}, o.take())
		o.handBack(2)
		o.handBack(0)
		o.rules.span = 0
		require.Equal(t, []int64{0, 2}, o.take())
		require.Zero(t, len(o.requeued))
	}
}

// The records of a busy key are passed over, but the search must not end before the span does.
func TestOwnershipSpanBehindABusyKey(t *testing.T) {
	o := newTestOwnership(driver.OrderingKey, 10)
	for offset := range int64(12) {
		key := "busy"
		if offset >= 8 {
			key = fmt.Sprint("key-", offset)
		}
		require.True(t, o.fetched(&kgo.Record{Offset: offset, Key: []byte(key)}))
	}
	require.Equal(t, []int64{0, 8, 9}, o.take())
}

func TestOwnershipHeadNotDue(t *testing.T) {
	for _, ordering := range []driver.Ordering{driver.OrderingNone, driver.OrderingPartition} {
		o := newTestOwnership(ordering, 1000)
		due := o.clock.Add(time.Second)
		require.True(t, o.fetched(&kgo.Record{Offset: 0, Timestamp: due}))
		require.True(t, o.fetched(&kgo.Record{Offset: 1}))
		require.Empty(t, o.take(), "a record behind the held head must wait too")
		require.Equal(t, due, o.heldUntil)
		require.True(t, o.wantPause(100))
		o.clock = due
		require.False(t, o.wantPause(100))
		require.EqualValues(t, 0, o.take()[0])
		require.True(t, o.heldUntil.IsZero())
	}
}

func TestOwnershipGapWiderThanTheSpan(t *testing.T) {
	for _, ordering := range []driver.Ordering{driver.OrderingNone, driver.OrderingPartition} {
		o := newTestOwnership(ordering, 3)
		o.fetch(t, 0)
		require.Equal(t, []int64{0}, o.take())
		o.fetch(t, 500)
		o.finish(0)
		require.Empty(t, o.take(), "finished work is not stored yet")
		o.confirmed(500)
		require.Equal(t, []int64{500}, o.take())
		o.finish(500)
		o.confirmed(501)
		o.fetch(t, 900)
		require.Equal(t, []int64{900}, o.take(), "only a gap lies in between")
	}
}

func TestOwnershipSettleFreesPayloadAndKey(t *testing.T) {
	o := newTestOwnership(driver.OrderingKey, 1000)
	for offset, key := range []string{"a", "b"} {
		require.True(t, o.fetched(&kgo.Record{Offset: int64(offset), Key: []byte(key), Value: make([]byte, 10)}))
	}
	require.Equal(t, 22, o.waitingBytes)
	o.take()
	require.Zero(t, o.waitingBytes)
	settled := o.find(1)
	o.finish(1)
	require.Same(t, settled, o.find(1), "it stays in the window behind record 0")
	require.Nil(t, settled.record)
	require.Empty(t, settled.key)
	require.NotContains(t, o.busy, "b")
}

func TestOwnershipClosedOrRevokingHandsOutNothing(t *testing.T) {
	o := newTestOwnership(driver.OrderingNone, 1000)
	o.fetch(t, 0, 1)
	o.revoking = true
	require.Empty(t, o.take())
	o.revoking = false
	o.take()
	o.finish(0)
	o.close()
	require.Empty(t, o.take())
	require.EqualValues(t, 1, o.point().offset, "the final commit still needs the point")
}

// TestOwnershipRandomOperations compares the window with a model that only remembers which records
// were fetched and which are finished.
func TestOwnershipRandomOperations(t *testing.T) {
	const operations, span = 10_000, 40
	for _, ordering := range []driver.Ordering{driver.OrderingNone, driver.OrderingKey, driver.OrderingPartition} {
		t.Run(fmt.Sprint(ordering), func(t *testing.T) {
			random := rand.New(rand.NewPCG(1, uint64(ordering))) //nolint:gosec // a repeatable test sequence
			o := newTestOwnership(ordering, span)
			var fetched, out []int64
			keys, finished := map[int64]string{}, map[int64]bool{}
			seen := map[int64]bool{}
			stored, handled := int64(-1), 0
			offset := int64(random.IntN(50))
			firstUnfinished := func() int64 {
				for len(fetched) > 0 && finished[fetched[0]] {
					fetched = fetched[1:]
				}
				if len(fetched) == 0 {
					return o.last + 1
				}
				return fetched[0]
			}
			for range operations {
				switch random.IntN(5) {
				case 0:
					keys[offset] = fmt.Sprint(random.IntN(6))
					require.True(t, o.fetched(&kgo.Record{Offset: offset, Key: []byte(keys[offset])}))
					fetched = append(fetched, offset)
					offset += 1 + int64(random.IntN(3))/2*int64(random.IntN(60))
				case 1:
					base, requeue := o.committed, len(o.requeued) > 0
					e := o.next(0)
					if e == nil {
						break
					}
					o.admit(e, &settler{})
					require.False(t, finished[e.offset], "a finished record was handed out")
					require.Equal(t, requeue, seen[e.offset])
					if !requeue {
						require.Less(t, e.offset-base, int64(span))
					}
					for _, other := range out {
						require.NotEqual(t, driver.OrderingPartition, ordering)
						require.NotEqual(t, other, e.offset)
						if ordering == driver.OrderingKey {
							require.NotEqual(t, keys[other], keys[e.offset])
						}
					}
					seen[e.offset] = true
					out = append(out, e.offset)
				case 2, 3:
					if len(out) == 0 {
						break
					}
					i := random.IntN(len(out))
					if random.IntN(4) == 0 {
						o.handBack(out[i])
					} else {
						o.finish(out[i])
						finished[out[i]] = true
						handled++
					}
					out = slices.Delete(out, i, i+1)
				case 4:
					if o.unconfirmed() && random.IntN(3) > 0 {
						point := o.point().offset
						require.GreaterOrEqual(t, point, stored, "a stored position went backwards")
						stored = point
						o.confirmed(point)
					}
				}
				if o.last < 0 {
					continue
				}
				require.Equal(t, firstUnfinished(), o.point().offset)
				require.LessOrEqual(t, o.committed, o.point().offset)
				for _, f := range fetched {
					if f >= o.committed {
						break
					}
					require.True(t, finished[f], "position %d passed unfinished record %d", o.committed, f)
				}
				require.Equal(t, len(out), o.outstanding)
			}
			require.Greater(t, handled, operations/40)
		})
	}
}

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
	var records []*kgo.Record
	for offset, key := range []string{"a", "a", "b", "", "", "a"} {
		record := testRecord(testPartition(0), int64(offset))
		record.Key = []byte(key)
		records = append(records, record)
	}
	w.handleFetches(kafkaTestFetches(testTopic, 0, records...))
	messages := w.started()
	require.Equal(t, []int64{0, 2, 3}, refOffsets(messages), "records without a key share one")
	require.NoError(t, ack(messages[1]))
	require.Empty(t, w.received(), "key a is still busy")
	require.NoError(t, ack(messages[0]))
	require.Equal(t, []int64{1}, refOffsets(w.started()))
	require.NoError(t, ack(messages[2]))
	require.Equal(t, []int64{4}, refOffsets(w.started()))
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
	// The refill after the first ack below takes the last slot of the total. The topic's third partition
	// then waits for the total, so the next ack must look at every partition, not only at its own.
	t.Run("a refill that takes the last slot leaves no partition behind", func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{
			Prefetch: 3, Destinations: []string{testTopic, "other"}, PerDestination: map[string]int{testTopic: 1, "other": 2},
		})
		w.rules.span = 2
		w.onPartitionsAssigned(context.Background(), nil, map[string][]int32{testTopic: {0, 1, 2}, "other": {0}})
		for partition := range int32(3) {
			w.fetch(testPartition(partition), 0)
		}
		w.fetch(other, 0, 1, 2, 3)
		held := map[string][]driver.InboundMessage{}
		for _, message := range w.started() {
			held[message.Destination] = append(held[message.Destination], message)
		}
		require.Len(t, held["other"], 2, "the span lets two of the four go out")
		// Both slots come back while only the span holds the other two records, so no budget refuses them.
		require.NoError(t, ack(held["other"][1]))
		require.NoError(t, ack(held["other"][0]))
		require.Len(t, w.started(), 2)
		next := held[testTopic]
		for range 2 {
			require.NoError(t, ack(next[0]))
			next = w.started()
			require.Len(t, next, 1)
		}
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
		require.NoError(t, w.Drain(context.Background()))
		held := w.started()
		require.Len(t, held, 1, "a drain keeps the delivery nobody has read")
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
			w.handleFetches(kafkaTestFetches(testTopic, 0, testRecord(testPartition(0), offset)))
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
	w.handleFetches(kafkaTestFetches(testTopic, 0, record))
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

// TestNoAllowedRecordIsForgotten runs random events against the consumer. After each one, a record that
// may be handed out must be handed out, or something must be set that hands it out later: the mark of the
// budget that refused it, or the end of a hold.
func TestNoAllowedRecordIsForgotten(t *testing.T) {
	topics := []string{testTopic, "retry", "other"}
	orderings := []driver.Ordering{driver.OrderingNone, driver.OrderingKey, driver.OrderingPartition}
	for seed := range uint64(300) {
		synctest.Test(t, func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 7)) //nolint:gosec // the events must repeat for a seed
			budgets, sum := make(map[string]int), 0
			for _, topic := range topics {
				budgets[topic] = 1 + random.IntN(4)
				sum += budgets[topic]
			}
			w := newTestWindow(t, driver.ConsumerConfig{
				Prefetch: random.IntN(sum + 1), Destinations: topics, PerDestination: budgets,
				Ordering: orderings[seed%3], Delays: map[string]time.Duration{"retry": 50 * time.Millisecond},
			})
			w.rules.span = int64(2 + random.IntN(8))
			w.rebalanceDrainTimeout = 30 * time.Millisecond
			commitsFail := false
			w.log.respond(func(_ context.Context, _ int, points commitPoints) commitErrors {
				if commitsFail {
					return failAll(points, errCommitResponseMissing)
				}
				return nil
			})
			w.pollDone = make(chan struct{})
			holdsDone := make(chan struct{})
			go func() {
				defer close(holdsDone)
				w.headHoldLoop()
			}()
			defer func() {
				close(w.pollDone)
				<-holdsDone
			}()

			ctx := context.Background()
			offsets := make(map[partitionKey]int64)
			var held []driver.InboundMessage
			for step := range 150 {
				topic := topics[random.IntN(len(topics))]
				key := partitionKey{destination: topic, partition: random.Int32N(4)}
				partitions := map[string][]int32{topic: {key.partition}}
				event := random.IntN(12)
				switch event {
				case 0:
					w.mu.Lock()
					_, owned := w.owned[key]
					w.mu.Unlock()
					if !owned {
						w.onPartitionsAssigned(ctx, nil, partitions)
					}
				case 1:
					if random.IntN(2) == 0 {
						w.onPartitionsRevoked(ctx, nil, partitions)
					} else {
						w.onPartitionsLost(ctx, nil, partitions)
					}
				case 2, 3, 4:
					var records []*kgo.Record
					for range 1 + random.IntN(5) {
						offsets[key]++
						if random.IntN(3) == 0 { // compaction leaves gaps
							offsets[key] += int64(random.IntN(12))
						}
						record := testRecord(key, offsets[key])
						record.Key = fmt.Append(nil, random.IntN(3))
						record.Timestamp = time.Now().Add(-time.Duration(random.IntN(60)) * time.Millisecond)
						records = append(records, record)
					}
					w.handleFetches(kafkaTestFetches(topic, key.partition, records...))
				case 5:
					if random.IntN(3) == 0 {
						require.NoError(t, w.Pause(topic))
					} else {
						require.NoError(t, w.Resume(topic))
					}
				case 6:
					synctest.Sleep(time.Duration(random.IntN(40)) * time.Millisecond)
				case 7:
					commitsFail = random.IntN(3) == 0
					if !commitsFail {
						w.committer.turn <- struct{}{}
						w.round(ctx)
						<-w.committer.turn
					}
				default:
					held = append(held, w.received()...)
					if len(held) == 0 {
						break
					}
					i := random.IntN(len(held))
					message := held[i]
					held = append(held[:i], held[i+1:]...)
					// Losing the partition, or a commit made to fail, is a valid result here.
					if message.Settle.(driver.Starter).Start() == nil && random.IntN(4) == 0 {
						_ = requeue(message)
					} else {
						_ = ack(message)
					}
				}
				synctest.Wait()
				require.NoError(t, w.forgottenRecord(), "seed %d, step %d, event %d on %v", seed, step, event, key)
			}
		})
	}
}

// forgottenRecord returns an error for a record nothing will hand out.
func (w *testWindow) forgottenRecord() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for key, o := range w.owned {
		if w.userPaused[key.destination] || w.refused {
			continue // resuming, or a freed slot, looks at every partition
		}
		known := o.heldUntil
		e := o.next(w.leftover[key])
		until := o.heldUntil
		o.heldUntil = known
		switch {
		case w.refusedTopics[key.destination]: // a freed slot looks at this topic
		case e != nil:
			return fmt.Errorf("%v: nothing will hand out offset %d", key, e.offset)
		case !until.IsZero() && !until.Equal(known):
			return fmt.Errorf("%v: nothing waits for the hold until %v", key, until)
		}
	}
	if w.refused && !w.totalFullLocked() {
		return fmt.Errorf("%d of %d slots used, but the total budget is marked as used up", w.admitted, w.cfg.Prefetch)
	}
	for topic := range w.refusedTopics {
		if !w.refused && !w.topicFullLocked(topic) {
			return fmt.Errorf("%s has a free slot, but is marked as full", topic)
		}
	}
	return nil
}

// TestStuckPartition pins that a partition which does not move is reported exactly once, whatever
// holds it back, and that a wait somebody asked for is not reported.
func TestStuckPartition(t *testing.T) {
	const watched = 5 * time.Minute
	key := testPartition(0)
	stuckReports := func(w *testWindow) (stuck []string) {
		for _, err := range w.reported() {
			if strings.Contains(err.Error(), "do not move past an unfinished record") {
				requireKind(w.t, driver.KindNotification, err)
				stuck = append(stuck, err.Error())
			}
		}
		return stuck
	}
	requireOne := func(w *testWindow, want string) {
		w.t.Helper()
		reports := stuckReports(w)
		require.Len(w.t, reports, 1)
		require.Contains(w.t, reports[0], want)
	}
	start := func(t *testing.T, cfg driver.ConsumerConfig, partitions ...int32) *testWindow {
		w := newTestWindow(t, cfg)
		w.assign(partitions...)
		w.runRecommitLoop()
		return w
	}

	timed(t, "a record blocks the span", func(t *testing.T) {
		w := start(t, driver.ConsumerConfig{Prefetch: 10}, 0)
		w.rules.span = 5
		w.fetch(key, offsetRange(0, 8)...)
		messages := w.started()
		require.Len(t, messages, 5)
		for _, message := range messages[1:] {
			require.NoError(t, ack(message))
		}
		synctest.Sleep(watched)
		requireOne(w, "topic/0 at offset 0 for 30s with 7 later records")
		// Once the commit point moved, the next stop is news again.
		require.NoError(t, ack(messages[0]))
		require.NotEmpty(t, w.started())
		w.fetch(key, 8, 9, 10, 11, 12)
		w.started()
		synctest.Sleep(watched)
		requireOne(w, "topic/0 at offset 5 ")
		w.lose(0)
	})
	timed(t, "a hung record while later ones finish", func(t *testing.T) {
		w := start(t, driver.ConsumerConfig{Prefetch: 10}, 0)
		w.fetch(key, 0)
		require.Len(t, w.started(), 1)
		for offset := range int64(watched / time.Second) {
			w.fetch(key, offset+1)
			for _, message := range w.started() {
				require.NoError(t, ack(message))
			}
			synctest.Sleep(time.Second)
		}
		requireOne(w, "topic/0 at offset 0 for 30s")
	})
	timed(t, "a hung key", func(t *testing.T) {
		w := start(t, driver.ConsumerConfig{Prefetch: 10, Ordering: driver.OrderingKey}, 0)
		first, second := testRecord(key, 0), testRecord(key, 1)
		second.Key = first.Key
		require.True(t, w.handleFetches(kafkaTestFetches(testTopic, 0, first, second)))
		require.Len(t, w.started(), 1)
		synctest.Sleep(watched)
		requireOne(w, "topic/0 at offset 0 for 30s with 1 later records")
	})
	timed(t, "partition order", func(t *testing.T) {
		w := start(t, driver.ConsumerConfig{Prefetch: 10, Ordering: driver.OrderingPartition}, 0)
		w.fetch(key, 0, 1, 2)
		synctest.Sleep(time.Second) // the first position has to be stored before anything is handed out
		w.fetch(key, 3)
		require.Len(t, w.started(), 1)
		synctest.Sleep(watched)
		requireOne(w, "topic/0 at offset 0 for 30s with 3 later records")
	})
	timed(t, "every worker slot taken", func(t *testing.T) {
		w := start(t, driver.ConsumerConfig{Prefetch: 2}, 0, 1)
		w.fetch(key, 0, 1)
		require.Len(t, w.started(), 2)
		w.fetch(testPartition(1), 0, 1, 2)
		require.Empty(t, w.started())
		synctest.Sleep(watched)
		requireOne(w, "topic/1 at offset 0 for 30s with 2 later records")
	})
	timed(t, "many partitions and a full error buffer", func(t *testing.T) {
		partitions := make([]int32, 64)
		for i := range partitions {
			partitions[i] = int32(i)
		}
		w := start(t, driver.ConsumerConfig{Prefetch: 64, Ordering: driver.OrderingPartition}, partitions...)
		for _, partition := range partitions {
			w.fetch(testPartition(partition), 0, 1)
		}
		w.reported()
		for w.sendError(classify("test", driver.KindNotification, errors.New("filler"))) {
		}
		// End between two checks: one that runs now could report into the room this makes.
		synctest.Sleep(time.Minute + recommitInterval/2)
		require.Empty(t, stuckReports(w), "the buffer had no room")
		synctest.Sleep(watched)
		reports := stuckReports(w)
		require.Len(t, reports, 1)
		require.Equal(t, 64, strings.Count(reports[0], "at offset 0"))
		require.Less(t, strings.Index(reports[0], "topic/2 "), strings.Index(reports[0], "topic/10 "))
	})
	timed(t, "a delayed head is not stuck", func(t *testing.T) {
		w := start(t, driver.ConsumerConfig{Prefetch: 10, Delays: map[string]time.Duration{testTopic: 2 * watched}}, 0)
		records := []*kgo.Record{testRecord(key, 0), testRecord(key, 1), testRecord(key, 2)}
		for _, record := range records {
			record.Timestamp = time.Now()
		}
		require.True(t, w.handleFetches(kafkaTestFetches(testTopic, 0, records...)))
		require.Empty(t, w.received())
		synctest.Sleep(watched)
		require.Empty(t, stuckReports(w))
	})
	timed(t, "a user pause is not stuck", func(t *testing.T) {
		w := start(t, driver.ConsumerConfig{Prefetch: 1}, 0)
		require.NoError(t, w.Pause(testTopic))
		w.fetch(key, 0, 1, 2)
		synctest.Sleep(watched)
		require.Empty(t, stuckReports(w))
	})
}
