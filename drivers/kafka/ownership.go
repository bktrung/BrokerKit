package kafka

import (
	"fmt"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

const (
	readAheadMaxBytes   = 4 << 20
	readAheadMinRecords = 100
)

// ErrRevoked reports that a settlement targeted a partition assignment that has ended.
var ErrRevoked = fmt.Errorf("kafka: partition assignment revoked: %w", driver.ErrDeliveryLost)

type entryState uint8

const (
	entryWaiting entryState = iota
	entryOutstanding
	entrySettled
)

// entry is one fetched record that the commit point has not passed.
type entry struct {
	offset   int64
	key      string      // set for ordering by key only, and empty once settled: producers choose its size
	record   *kgo.Record // nil once settled, to free the payload
	state    entryState
	delivery *settler // the current delivery, nil unless outstanding
}

// windowRules is what every ownership of one consumer has in common.
type windowRules struct {
	ordering driver.Ordering
	span     int64 // how far above the stored position work may be handed out, in offsets
	now      func() time.Time
	due      func(*kgo.Record) (time.Time, bool)
}

// ownership is one assignment of one partition, guarded by consumer.mu. It is never reused, so a
// late settlement from an old assignment cannot touch a new one.
//
// Kafka stores one position per partition and delivers everything from it again after a crash. So
// the driver may commit only up to the first unfinished record, however many later ones are done.
type ownership struct {
	key          partitionKey
	rules        *windowRules
	entries      []*entry // every fetched record from the commit point on, in offset order
	waiting      []*entry // fetched, never handed out, in offset order
	waitingBytes int
	requeued     []*entry            // handed back, in offset order
	busy         map[string]struct{} // ordering by key only: keys outstanding or requeued
	outstanding  int                 // handed out and not settled
	running      int                 // outstanding and started
	last         int64               // highest fetched offset, -1 before the first
	committed    int64               // where a crash returns to: the first fetched offset, then what the broker confirmed
	stored       bool                // the broker has confirmed a position for this ownership
	done         int64               // offset after the last finished record that left entries, at first the first fetched offset
	epoch        int32               // leader epoch of the last fetched record
	heldUntil    time.Time           // when the first waiting record comes due, if it is not due yet
	paused       bool                // fetching is paused
	revoking     bool                // no admission, Start fails, settlements still count
	closed       bool                // settlements fail with ErrRevoked
	answered     bool                // closed, and its waiters have their final answer
	waiters      []*commitWaiter

	stuckSince    time.Time // when a check first found records behind the current commit point
	stuckReported bool      // reported for the current commit point
}

func newOwnership(key partitionKey, rules *windowRules) *ownership {
	return &ownership{key: key, rules: rules, busy: make(map[string]struct{}), last: -1, epoch: -1}
}

// fetched adds a record to the window. It returns false, and changes nothing, when the offset is not
// above the ones before it: the log was truncated or recreated.
func (o *ownership) fetched(record *kgo.Record) bool {
	if record.Offset <= o.last {
		return false
	}
	if o.last < 0 {
		o.committed, o.done = record.Offset, record.Offset
	}
	e := &entry{offset: record.Offset, record: record}
	if o.rules.ordering == driver.OrderingKey {
		e.key = string(record.Key)
	}
	o.last, o.epoch = record.Offset, record.LeaderEpoch
	o.entries = append(o.entries, e)
	o.waiting = append(o.waiting, e)
	o.waitingBytes += recordBytes(record)
	o.skipGap()
	return true
}

// commitPoint is a position to store, with the leader epoch that lets the next consumer notice that
// the log was truncated below it.
type commitPoint struct {
	offset int64
	epoch  int32
}

// point returns the first unfinished offset, or the one after the last fetched record. It never
// derives a position from an acknowledged offset, because Kafka skips offsets at transaction markers
// and compaction gaps. The result means nothing before the first fetch.
func (o *ownership) point() commitPoint {
	if len(o.entries) > 0 {
		return commitPoint{o.entries[0].offset, o.entries[0].record.LeaderEpoch}
	}
	return commitPoint{o.last + 1, o.epoch}
}

// unconfirmed reports whether the broker still has to store the commit point. That includes the
// first fetched offset: a new group that starts at the end of the log would otherwise lose a record
// it fetched but did not finish.
func (o *ownership) unconfirmed() bool {
	return o.last >= 0 && (!o.stored || o.point().offset > o.committed)
}

// confirmed records that the broker stored offset. It reports whether that moved the position.
func (o *ownership) confirmed(offset int64) bool {
	before := o.committed
	o.stored = true
	o.committed = max(o.committed, offset)
	o.skipGap()
	return o.committed > before
}

// skipGap moves the position over offsets that hold no records. A crash repeats nothing there, so no
// commit is needed, and waiting for one would hold up the records behind every transaction marker.
func (o *ownership) skipGap() {
	if o.committed >= o.done {
		o.committed = max(o.committed, o.point().offset)
	}
}

// next returns the record to hand out next, or nil. leftover counts handlers that still run for an
// earlier assignment of the partition.
func (o *ownership) next(leftover int) *entry {
	if o.revoking || o.closed {
		return nil
	}
	if o.rules.ordering == driver.OrderingPartition &&
		(o.outstanding > 0 || leftover > 0 || (o.last >= 0 && o.point().offset > o.committed)) {
		return nil
	}
	if len(o.requeued) > 0 {
		// It was due once, and the commit point cannot move before it is handled.
		return o.requeued[0]
	}
	o.heldUntil = time.Time{}
	candidate := o.firstFree()
	if candidate == nil {
		return nil
	}
	if due, deferred := o.rules.due(candidate.record); deferred && due.After(o.rules.now()) {
		o.heldUntil = due
		return nil
	}
	// Measure from the stored position and not from the first entry: while commits fail, finished
	// records leave entries, and only the stored position shows how much a crash would repeat.
	if candidate.offset-o.committed >= o.rules.span {
		return nil
	}
	return candidate
}

func (o *ownership) firstFree() *entry {
	for _, e := range o.waiting {
		if _, busy := o.busy[e.key]; !busy || o.rules.ordering != driver.OrderingKey {
			return e
		}
		if e.offset-o.committed >= o.rules.span {
			return nil // no later record may be handed out either, and one fetch can bring thousands
		}
	}
	return nil
}

// hasWork is false when next has nothing to look at. It spares a search of hundreds of partitions,
// most of them of empty retry topics, the full check of each.
func (o *ownership) hasWork() bool {
	return len(o.waiting) > 0 || len(o.requeued) > 0 || o.paused
}

// admit marks an entry that next returned as handed out.
func (o *ownership) admit(e *entry, delivery *settler) {
	if len(o.requeued) > 0 && o.requeued[0] == e {
		o.requeued = slices.Delete(o.requeued, 0, 1)
	} else {
		i := slices.Index(o.waiting, e)
		if i == 0 {
			o.waiting[0] = nil
			o.waiting = o.waiting[1:]
		} else {
			o.waiting = slices.Delete(o.waiting, i, i+1)
		}
		o.waitingBytes -= recordBytes(e.record)
	}
	if o.rules.ordering == driver.OrderingKey {
		o.busy[e.key] = struct{}{}
	}
	e.state, e.delivery = entryOutstanding, delivery
	o.outstanding++
}

// settle marks a record as finished, which may move the commit point.
func (o *ownership) settle(e *entry) {
	delete(o.busy, e.key)
	e.state, e.delivery, e.record, e.key = entrySettled, nil, nil, ""
	n := 0
	for n < len(o.entries) && o.entries[n].state == entrySettled {
		o.done = o.entries[n].offset + 1
		o.entries[n] = nil
		n++
	}
	o.entries = o.entries[n:]
	if n > 0 {
		o.stuckSince, o.stuckReported = time.Time{}, false
	}
}

// blocked returns how many records were fetched behind the first unfinished one, and whether that is a
// reason to watch the partition. Finished ones count too: they are repeated after a crash for as long as
// the commit point stands still. A first record that is not due yet blocks nothing.
func (o *ownership) blocked() (behind int, watch bool) {
	if o.revoking || o.closed || len(o.entries) == 0 {
		return 0, false
	}
	head := o.entries[0]
	behind = len(o.entries) - 1
	if head.state == entryWaiting {
		if due, deferred := o.rules.due(head.record); deferred && due.After(o.rules.now()) {
			return behind, false
		}
	}
	return behind, behind > 0 || o.paused
}

// requeue puts a record back ahead of every waiting one. Its key stays busy, so no later record of
// the key overtakes it.
func (o *ownership) requeue(e *entry) {
	e.state, e.delivery = entryWaiting, nil
	i, _ := slices.BinarySearchFunc(o.requeued, e.offset, func(q *entry, offset int64) int { return int(q.offset - offset) })
	o.requeued = slices.Insert(o.requeued, i, e)
}

// close ends the ownership. The entries stay, because the final commit of a revoke needs them.
func (o *ownership) close() {
	o.closed = true
	o.waiting, o.waitingBytes, o.requeued, o.heldUntil = nil, 0, nil, time.Time{}
}

// wantPause decides whether fetching should be paused, given the read-ahead limit in records. Every
// pause can make franz-go discard data it has already fetched, so a paused partition stays paused
// until half of what it may hold is gone.
func (o *ownership) wantPause(limit int) bool {
	if !o.heldUntil.IsZero() && o.heldUntil.After(o.rules.now()) {
		return true
	}
	if o.paused {
		return len(o.waiting) > limit/2 || o.waitingBytes > readAheadMaxBytes/2
	}
	return len(o.waiting) >= limit || o.waitingBytes >= readAheadMaxBytes
}
