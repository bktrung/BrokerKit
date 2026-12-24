package kafka

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

func (c *consumer) poll(ctx context.Context) {
	defer close(c.pollDone)
	// A cancelled poll can still block rebalances.
	defer c.client.AllowRebalance()
	for {
		fetches := c.client.PollRecords(ctx, 0)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			return
		}
		if !c.handleFetches(fetches) {
			return
		}
	}
}

// handleFetches stores what a poll returned and hands out what the rules allow. It returns false when
// a fetch error ends the poll loop.
func (c *consumer) handleFetches(fetches kgo.Fetches) bool {
	defer c.client.AllowRebalance()
	c.storeRecords(fetches)
	for _, fetchErr := range fetches.Errors() {
		var truncated *kgo.ErrDataLoss
		kind := kafkaErrorKind(fetchErr.Err)
		switch {
		case errors.As(fetchErr.Err, &truncated):
			// A consumer that starts below a truncation point gets this too. Reported as transient,
			// it would make the core replace that consumer again and again.
			kind = driver.KindNotification
		case kind != driver.KindTransient:
			kind = driver.KindFatal
		}
		c.sendError(classify("consumer", kind, fmt.Errorf("kafka fetch %s[%d]: %w", fetchErr.Topic, fetchErr.Partition, fetchErr.Err)))
		if kind == driver.KindFatal {
			return false
		}
	}
	return true
}

func (c *consumer) storeRecords(fetches kgo.Fetches) {
	c.mu.Lock()
	defer c.mu.Unlock()
	touched := make(map[*ownership]struct{})
	fetches.EachRecord(func(record *kgo.Record) {
		key := partitionKey{destination: record.Topic, partition: record.Partition}
		o := c.owned[key]
		if o == nil {
			return // the next owner fetches it again
		}
		if o.fetched(record) {
			touched[o] = struct{}{}
			return
		}
		// The log was truncated or recreated. Going on in place could skip records: the client
		// resumes at the truncation point, which can lie above some that nobody finished. A new
		// consumer starts at the stored position instead, so give the partition up and ask the core
		// for one.
		last := o.last
		c.abandonLocked(o)
		delete(touched, o)
		c.reportLocked(classify("consumer", driver.KindTransient, fmt.Errorf(
			"kafka offsets of %s[%d] went back from %d to %d; the log was truncated or recreated",
			record.Topic, record.Partition, last, record.Offset)))
	})
	c.admitAllLocked()
	for o := range touched {
		c.syncPauseLocked(o)
	}
}

func comparePartitionKeys(a, b partitionKey) int {
	if order := strings.Compare(a.destination, b.destination); order != 0 {
		return order
	}
	return cmp.Compare(a.partition, b.partition)
}

// admitAllLocked hands out records until nothing more is allowed. Each partition gets one record per
// turn, starting after the last one served, so a busy partition cannot take every slot.
func (c *consumer) admitAllLocked() {
	c.refused = false
	for idle := 0; idle < len(c.order); {
		if c.cfg.Prefetch > 0 && c.admitted >= c.cfg.Prefetch {
			c.refused = true
			return
		}
		c.cursor = (c.cursor + 1) % len(c.order)
		if c.admitOneLocked(c.owned[c.order[c.cursor]]) {
			idle = 0
		} else {
			idle++
		}
	}
}

// admitAfterLocked runs after an event on one partition: a settlement, or a stored position. One
// event can unblock many records, for example when the commit point moves past a slow one. If a
// budget has refused a record since the last full pass, another partition may be waiting for the slot
// that just became free, so every partition gets its turn.
func (c *consumer) admitAfterLocked(key partitionKey) {
	if c.refused {
		c.admitAllLocked()
		return
	}
	// This is the partition's current ownership, not the one of a late settlement.
	if o := c.owned[key]; o != nil {
		for c.admitOneLocked(o) {
		}
	}
}

// admitOneLocked hands out the partition's next record, if its rules and the budgets allow one. The
// send never blocks: every message in the channel holds a slot, and the channel has room for all
// slots.
func (c *consumer) admitOneLocked(o *ownership) bool {
	topic := o.key.destination
	if c.draining || c.stopped || c.userPaused[topic] {
		return false
	}
	held := o.heldUntil
	e := o.next(c.leftover[o.key])
	if !o.heldUntil.Equal(held) {
		c.syncHeadTimerLocked()
	}
	admitted := false
	switch {
	case e == nil:
	case (c.cfg.Prefetch > 0 && c.admitted >= c.cfg.Prefetch) || c.unsettled[topic] >= max(c.budgets[topic], 1):
		c.refused = true
	default:
		s := &settler{owner: c, own: o, entry: e}
		// Keep the fetched record for a requeue. inboundMessage copies it for the caller.
		message := inboundMessage(e.record, s, c.currentTime())
		o.admit(e, s)
		c.unsettled[topic]++
		c.admitted++
		c.messages <- message
		admitted = true
	}
	c.syncPauseLocked(o)
	return admitted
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
