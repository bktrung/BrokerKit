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

func (c *consumer) releasePollWake() {
	c.mu.Lock()
	c.pollCancel = nil
	c.mu.Unlock()
}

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

// flushPending offers every queued partition head once, round-robin from after
// lastAdmitted so contended slots stay fair. One pass is enough: a delivered
// partition admits nothing more until it settles, and settlement hands off or
// wakes the loop.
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

func (c *consumer) chargeDeliveryLocked(key partitionKey) {
	if c.outstanding == nil {
		c.outstanding = make(map[partitionKey]int)
	}
	c.outstanding[key]++
}

func (c *consumer) releasePartitionLocked(key partitionKey, slots int) {
	charged := c.outstanding[key]
	slots = min(slots, charged)
	if slots == 0 {
		return
	}
	if remaining := charged - slots; remaining == 0 {
		delete(c.outstanding, key)
	} else {
		c.outstanding[key] = remaining
	}
}

type headOutcome uint8

const (
	headHeld headOutcome = iota
	headSkipped
	headDelivered
	headStopped
)

// deliverHead runs admission, queue pop, charge, and channel send under
// deliveryMu so poll loop and handOff preserve per-partition order and never
// race channel close.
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
	c.settlers[s] = struct{}{}
	if !reused {
		c.unsettled[record.Topic]++
		c.admitted++
		c.chargeDeliveryLocked(key)
		c.lastAdmitted = key
	}
	message := inboundMessage(record, s, c.currentTime())
	c.mu.Unlock()
	select {
	case <-c.forwarderStopC:
		c.abortSettler(s)
		return headStopped
	case c.messages <- message:
		return headDelivered
	}
}

// handOff emits key's next record directly from the settling goroutine.
// Callers skip handOff when releaseSlotsLocked reported contention so the poll
// loop arbitrates fairly across waiting partitions.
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
