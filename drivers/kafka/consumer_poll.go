package kafka

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

// claimPollWake registers cancel as the interrupt for the poll about to start, or reports that a
// wake is already pending. A wake can land after flushPending and before this call. Without the
// pending flag it would be lost, and the loop would block on a broker that has nothing left to
// send while it still holds the records the wake was for.
func (c *consumer) claimPollWake(cancel context.CancelFunc) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pollWakePending {
		c.pollWakePending = false
		return true
	}
	c.pollCancel = cancel
	return false
}

// releasePollWake forgets the interrupt. A wake that races this call cancels a poll that has
// already returned, which is harmless.
func (c *consumer) releasePollWake() {
	c.mu.Lock()
	c.pollCancel = nil
	c.mu.Unlock()
}

// wakePollLocked makes the loop run another admission pass. It never blocks: a wake that finds
// no poll in flight is kept for the next one.
func (c *consumer) wakePollLocked() {
	c.pollWakePending = true
	if c.pollCancel != nil {
		c.pollCancel()
	}
}

func (c *consumer) poll(ctx context.Context) {
	defer close(c.pollDone)
	defer c.client.AllowRebalance()
	for {
		if !c.flushPending() {
			return
		}
		c.syncReadAheadPauses()

		fetchCtx, cancelFetch := context.WithCancel(ctx)
		if c.claimPollWake(cancelFetch) {
			cancelFetch()
			continue
		}
		fetches := c.client.PollRecords(fetchCtx, 0)
		woken := fetchCtx.Err() != nil && ctx.Err() == nil
		cancelFetch()
		c.releasePollWake()
		if ctx.Err() != nil || fetches.IsClientClosed() {
			c.client.AllowRebalance()
			return
		}
		if !c.handleFetches(fetches, woken) {
			return
		}
	}
}

func (c *consumer) handleFetches(fetches kgo.Fetches, bounded bool) bool {
	c.mu.Lock()
	if c.pending == nil {
		c.pending = make(map[partitionKey][]*kgo.Record)
	}
	// Append under c.mu so owed offsets are visible before any ackTracker initializes.
	fetches.EachRecord(func(record *kgo.Record) {
		key := partitionKey{destination: record.Topic, partition: record.Partition}
		c.pending[key] = append(c.pending[key], record)
	})
	c.mu.Unlock()
	defer c.client.AllowRebalance()

	for _, fetchErr := range fetches.Errors() {
		if bounded && (errors.Is(fetchErr.Err, context.DeadlineExceeded) || errors.Is(fetchErr.Err, context.Canceled)) {
			continue
		}
		kind := kafkaErrorKind(fetchErr.Err)
		if kind != driver.KindTransient {
			kind = driver.KindFatal
		}
		c.sendError(classify("consumer", kind, fmt.Errorf("kafka fetch %s[%d]: %w", fetchErr.Topic, fetchErr.Partition, fetchErr.Err)))
		if kind == driver.KindFatal {
			return false
		}
	}
	return true
}

// flushPending offers every queued partition head once, in key order starting after
// lastAdmitted. Map order would share a contended slot only on average; this order gives every
// waiting partition a turn before any gets a second one. One pass is enough: a delivered
// partition admits nothing more until it settles, and settlement hands off or wakes the loop.
func (c *consumer) flushPending() bool {
	c.mu.Lock()
	keys := c.flushKeys[:0]
	for key := range c.pending {
		keys = append(keys, key)
	}
	last := c.lastAdmitted
	c.mu.Unlock()
	c.flushKeys = keys
	slices.SortFunc(keys, comparePartitionKeys)
	start, found := slices.BinarySearchFunc(keys, last, comparePartitionKeys)
	if found {
		start++
	}
	for i := range keys {
		if c.deliverNext(keys[(start+i)%len(keys)]) == headStopped {
			return false
		}
	}
	return true
}

// deliverNext delivers key's head, dropping records its cursor already passed.
func (c *consumer) deliverNext(key partitionKey) headOutcome {
	for {
		if outcome := c.deliverHead(key); outcome != headSkipped {
			return outcome
		}
	}
}

func comparePartitionKeys(a, b partitionKey) int {
	if order := strings.Compare(a.destination, b.destination); order != 0 {
		return order
	}
	return cmp.Compare(a.partition, b.partition)
}

func (c *consumer) isRecordStaleLocked(record *kgo.Record) bool {
	return !c.owned[partitionKey{destination: record.Topic, partition: record.Partition}]
}

// releaseSlotsLocked returns admission slots. It reports whether that freed a slot other
// partitions may be waiting for, because the total or the destination's budget was full. In that
// case it has already woken the poll loop, since any partition may be the one that was refused.
func (c *consumer) releaseSlotsLocked(destination string, slots int) (contended bool) {
	charged := c.unsettled[destination]
	slots = min(slots, charged)
	budget := c.budgets[destination]
	if slots > 0 {
		c.unsettled[destination] = charged - slots
		wasFull := c.cfg.Prefetch > 0 && c.admitted >= c.cfg.Prefetch
		c.admitted -= slots
		contended = (wasFull && c.admitted < c.cfg.Prefetch) || (budget > 0 && charged >= budget && charged-slots < budget)
		if contended {
			c.wakePollLocked()
		}
	}
	return contended
}

type headOutcome uint8

const (
	headHeld headOutcome = iota
	// headSkipped: the offset was already committed, so the record left the queue without a
	// delivery or a slot.
	headSkipped
	headDelivered
	headStopped
)

// deliverHead is the one admission step. The poll loop and settling callers (handOff) both run
// it.
//
// Admission, the queue pop and the charge share one critical section, which keeps partition
// order. If the pop came first: the poll loop pops record 1 and unlocks; a settling caller pops
// record 2, sees no delivery outstanding, takes deliveryMu first and delivers record 2 before
// record 1. Here the second caller finds record 1 still queued, or already charged.
//
// The send happens under deliveryMu so teardown cannot close the channel under it. Every message
// in the channel holds a slot and the channel is sized to the admission budget, so the send does
// not wait for a reader.
func (c *consumer) deliverHead(key partitionKey) headOutcome {
	c.deliveryMu.Lock()
	defer c.deliveryMu.Unlock()
	c.mu.Lock()
	if c.stopped || c.draining {
		c.mu.Unlock()
		return headStopped
	}
	records := c.pending[key]
	if len(records) == 0 {
		delete(c.pending, key)
		c.mu.Unlock()
		return headHeld
	}
	record := records[0]
	if c.isRecordStaleLocked(record) {
		// All records in this queue are of one partition, so a stale head makes the whole queue
		// stale. The partition's next owner fetches them again.
		delete(c.pending, key)
		c.clearHeadHoldLocked(key)
		c.mu.Unlock()
		return headHeld
	}
	if !c.admissionLocked(record) {
		c.mu.Unlock()
		return headHeld
	}
	if len(records) == 1 {
		delete(c.pending, key)
	} else {
		// Do not let the backing array retain the delivered record and its fetch data.
		records[0] = nil
		c.pending[key] = records[1:]
	}
	tracker := c.trackerForLocked(record)
	reused := c.requeued[key] > 0
	if !reused && tracker.CommitPoint() > record.Offset {
		c.mu.Unlock()
		return headSkipped
	}
	if reused {
		c.requeued[key]--
		if c.requeued[key] == 0 {
			delete(c.requeued, key)
		}
	}
	// Retain the fetched record for requeue; inboundMessage deep-copies for the caller.
	s := &settler{owner: c, record: record, tracker: tracker, key: key}
	c.settlers[key] = s
	if !reused {
		c.unsettled[record.Topic]++
		c.admitted++
		c.lastAdmitted = key
	}
	message := inboundMessage(record, s, c.currentTime())
	c.mu.Unlock()
	select {
	case <-c.forwarderStopC:
		// This message never reached a caller, so nothing else can release its slot, including
		// one kept from a requeue.
		c.abortSettler(s)
		return headStopped
	case c.messages <- message:
		return headDelivered
	}
}

// handOff emits key's next record from the goroutine that just settled the partition, which is
// the event that made it admissible. Waking the poll loop instead would cost a cancelled fetch
// wait and a full pass per settlement.
//
// Callers skip handOff when releaseSlotsLocked reported contention. Otherwise a busy partition
// can starve the rest: A holds the last slot and has a backlog, and B's head was refused for
// want of it. A's Ack frees the slot and wakes the loop, but the settling goroutine admits A's
// next record before the loop returns from its poll, so B is refused again for as long as A has
// records. The loop visits partitions in turn, so it decides who gets a contended slot.
//
// The read-ahead pause is reconciled here too, because the loop may stay parked in its poll
// while handoffs drain the queue of a paused partition.
func (c *consumer) handOff(key partitionKey) {
	if c.deliverNext(key) == headStopped {
		return
	}
	c.mu.Lock()
	c.syncReadAheadPauseLocked(key)
	c.mu.Unlock()
}

func formatKafkaRef(topic string, partition int32, offset int64) string {
	var buf [64]byte
	b := append(buf[:0], topic...)
	b = append(b, '/')
	b = strconv.AppendInt(b, int64(partition), 10)
	b = append(b, '/')
	b = strconv.AppendInt(b, offset, 10)
	return string(b)
}

func kafkaEnqueueFields(timestamp time.Time, timestampType int8) (time.Time, driver.EnqueueSource) {
	if timestamp.IsZero() {
		return time.Time{}, driver.EnqueueSourceUnknown
	}
	switch timestampType {
	case 0:
		return timestamp, driver.EnqueueSourceProducer
	case 1:
		return timestamp, driver.EnqueueSourceBroker
	default:
		return time.Time{}, driver.EnqueueSourceUnknown
	}
}

func inboundMessage(record *kgo.Record, s *settler, receivedAt time.Time) driver.InboundMessage {
	headers := make([]driver.Header, 0, len(record.Headers))
	for _, header := range record.Headers {
		headers = append(headers, driver.Header{Key: header.Key, Value: append([]byte(nil), header.Value...)})
	}
	enqueuedAt, enqueuedAtSource := kafkaEnqueueFields(record.Timestamp, record.Attrs.TimestampType())
	return driver.InboundMessage{
		Destination:      record.Topic,
		Key:              append([]byte(nil), record.Key...),
		Headers:          headers,
		Body:             append([]byte(nil), record.Value...),
		DeliveryCount:    -1,
		ReceivedAt:       receivedAt,
		EnqueuedAt:       enqueuedAt,
		EnqueuedAtSource: enqueuedAtSource,
		Ref: driver.BrokerRef{
			Partition: record.Partition,
			Offset:    record.Offset,
			Raw:       formatKafkaRef(record.Topic, record.Partition, record.Offset),
		},
		Settle: s,
	}
}
