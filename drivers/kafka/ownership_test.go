package kafka

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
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
	require.Equal(t, commitPoint{5, 0}, o.point())
	o.take()
	o.finish(5, 6)
	require.Equal(t, commitPoint{9, 0}, o.point(), "the point is the next record, not the acknowledged offset plus one")
	o.finish(9)
	require.Equal(t, commitPoint{20, 2}, o.point())
	o.finish(20)
	require.Equal(t, commitPoint{21, 2}, o.point())
}

func TestOwnershipOutOfOrderSettles(t *testing.T) {
	o := newTestOwnership(driver.OrderingNone, 1000)
	o.fetch(t, 0, 1, 2, 3)
	require.Equal(t, []int64{0, 1, 2, 3}, o.take())
	o.finish(3, 1)
	require.EqualValues(t, 0, o.point().offset)
	o.finish(0)
	require.EqualValues(t, 2, o.point().offset)
	o.finish(2)
	require.EqualValues(t, 4, o.point().offset)
	require.Empty(t, o.entries)
}

func TestOwnershipOrderingNone(t *testing.T) {
	o := newTestOwnership(driver.OrderingNone, 1000)
	o.fetch(t, 0, 1, 2)
	require.Equal(t, []int64{0, 1, 2}, o.take())
}

func TestOwnershipOrderingKey(t *testing.T) {
	o := newTestOwnership(driver.OrderingKey, 1000)
	for offset, key := range []string{"a", "a", "b", "", "", "b"} {
		require.True(t, o.fetched(&kgo.Record{Offset: int64(offset), Key: []byte(key)}))
	}
	require.Equal(t, []int64{0, 2, 3}, o.take(), "one record per key, and records without a key share one")
	o.finish(2)
	require.Equal(t, []int64{5}, o.take())
	o.finish(3, 0)
	require.Equal(t, []int64{1, 4}, o.take())
}

func TestOwnershipOrderingPartition(t *testing.T) {
	o := newTestOwnership(driver.OrderingPartition, 1000)
	o.fetch(t, 0, 1, 2)
	require.Equal(t, []int64{0}, o.take())
	o.finish(0)
	require.Empty(t, o.take(), "the commit of record 0 is not confirmed")
	o.confirmed(1)
	require.Nil(t, o.next(1), "a handler still runs for an earlier assignment")
	require.Equal(t, []int64{1}, o.take())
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

func TestOwnershipRequeueKeepsItsKeyBusy(t *testing.T) {
	o := newTestOwnership(driver.OrderingKey, 1000)
	o.fetch(t, 0, 1)
	require.Equal(t, []int64{0}, o.take())
	o.handBack(0)
	require.Equal(t, []int64{0}, o.take())
}

func TestOwnershipSpan(t *testing.T) {
	o := newTestOwnership(driver.OrderingNone, 3)
	o.fetch(t, 10, 11, 12, 13, 14)
	require.Equal(t, []int64{10, 11, 12}, o.take())
	o.finish(11, 12)
	require.Empty(t, o.take(), "record 10 still holds the commit point")
	o.finish(10)
	require.Empty(t, o.take(), "the new point is not stored yet")
	o.confirmed(13)
	require.Equal(t, []int64{13, 14}, o.take())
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

func TestOwnershipSpanWhileCommitsFail(t *testing.T) {
	o := newTestOwnership(driver.OrderingNone, 3)
	handled := 0
	for offset := range int64(20) {
		o.fetch(t, offset)
		for _, taken := range o.take() {
			o.finish(taken)
			handled++
		}
	}
	require.Equal(t, 3, handled, "no more than the span may repeat after a crash")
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

func TestOwnershipRecordBehindAGapArrivesDuringACommit(t *testing.T) {
	o := newTestOwnership(driver.OrderingPartition, 1000)
	o.fetch(t, 10)
	o.take()
	o.finish(10)
	sent := o.point().offset
	require.EqualValues(t, 11, sent)
	o.fetch(t, 12)
	require.Empty(t, o.take())
	require.True(t, o.confirmed(sent))
	require.EqualValues(t, 12, o.committed)
	require.Equal(t, []int64{12}, o.take())
}

func TestOwnershipFirstOffsetIsUnconfirmedUntilStored(t *testing.T) {
	o := newTestOwnership(driver.OrderingNone, 1000)
	o.fetch(t, 7)
	require.True(t, o.unconfirmed())
	require.EqualValues(t, 7, o.point().offset)
	o.confirmed(7)
	require.False(t, o.unconfirmed())
}

func TestOwnershipOffsetThatGoesBackwards(t *testing.T) {
	o := newTestOwnership(driver.OrderingNone, 1000)
	o.fetch(t, 0, 1, 2)
	o.take()
	o.finish(0)
	require.False(t, o.fetched(&kgo.Record{Offset: 2}))
	require.False(t, o.fetched(&kgo.Record{Offset: 0}))
	require.EqualValues(t, 1, o.point().offset)
	require.Len(t, o.entries, 2)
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

func TestOwnershipPauseRule(t *testing.T) {
	o := newTestOwnership(driver.OrderingNone, 1000)
	offsets := make([]int64, 100)
	for i := range offsets {
		offsets[i] = int64(i)
	}
	o.fetch(t, offsets[:99]...)
	require.False(t, o.wantPause(100))
	o.fetch(t, offsets[99])
	require.True(t, o.wantPause(100))
	o.paused = true
	for range 49 {
		o.admit(o.next(0), &settler{})
	}
	require.True(t, o.wantPause(100), "51 records are more than half")
	o.admit(o.next(0), &settler{})
	require.False(t, o.wantPause(100))

	large := newTestOwnership(driver.OrderingNone, 1000)
	require.True(t, large.fetched(&kgo.Record{Offset: 0, Value: make([]byte, readAheadMaxBytes)}))
	require.True(t, large.wantPause(100))
}

// TestOwnershipRandomOperations compares the window with a model that only remembers which records
// were fetched and which are finished.
func TestOwnershipRandomOperations(t *testing.T) {
	const operations, span = 10_000, 40
	for _, ordering := range []driver.Ordering{driver.OrderingNone, driver.OrderingKey, driver.OrderingPartition} {
		t.Run(fmt.Sprint(ordering), func(t *testing.T) {
			random := rand.New(rand.NewSource(int64(ordering) + 1)) //nolint:gosec // a repeatable test sequence
			o := newTestOwnership(ordering, span)
			var fetched, out []int64
			keys, finished := map[int64]string{}, map[int64]bool{}
			seen := map[int64]bool{}
			stored, handled := int64(-1), 0
			offset := int64(random.Intn(50))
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
				switch random.Intn(5) {
				case 0:
					keys[offset] = fmt.Sprint(random.Intn(6))
					require.True(t, o.fetched(&kgo.Record{Offset: offset, Key: []byte(keys[offset])}))
					fetched = append(fetched, offset)
					offset += 1 + int64(random.Intn(3))/2*int64(random.Intn(60))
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
					i := random.Intn(len(out))
					if random.Intn(4) == 0 {
						o.handBack(out[i])
					} else {
						o.finish(out[i])
						finished[out[i]] = true
						handled++
					}
					out = slices.Delete(out, i, i+1)
				case 4:
					if o.unconfirmed() && random.Intn(3) > 0 {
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
