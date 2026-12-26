package kafka

import (
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func (c *consumer) currentTime() time.Time { return c.clock.Now() }

const kafkaTimestampPrecision = time.Millisecond

// dueTime rounds stored CreateTime up to the next millisecond so deferred
// deliveries never fire before their declared delay has elapsed.
func (c *consumer) dueTime(record *kgo.Record) (time.Time, bool) {
	delay, known := c.cfg.Delays[record.Topic]
	if !known || delay <= 0 || record.Timestamp.IsZero() {
		return time.Time{}, false
	}
	return record.Timestamp.Truncate(kafkaTimestampPrecision).Add(kafkaTimestampPrecision).Add(delay), true
}

func (c *consumer) readAheadLimit(destination string) int {
	return max(c.budgets[destination], readAheadMinRecords)
}

// syncPauseLocked makes the client's fetch pause match the pause rule. Whoever changed the waiting
// records or the hold calls it: the poll loop cannot, because it is parked while everything is
// paused.
//
// A full destination is not a reason to pause: franz-go discards the records it has buffered for a
// paused partition and fetches them again on resume, which would repeat on every settlement at the
// limit.
func (c *consumer) syncPauseLocked(o *ownership) {
	if c.client == nil || c.draining || c.stopped || o.closed {
		return
	}
	want := o.wantPause(c.readAheadLimit(o.key.destination))
	if want == o.paused {
		return
	}
	o.paused = want
	partition := map[string][]int32{o.key.destination: {o.key.partition}}
	if want {
		c.client.PauseFetchPartitions(partition)
	} else {
		c.client.ResumeFetchPartitions(partition)
	}
}

func recordBytes(record *kgo.Record) int {
	size := len(record.Key) + len(record.Value)
	for _, header := range record.Headers {
		size += len(header.Key) + len(header.Value)
	}
	return size
}

// syncHeadTimerLocked points the timer at the earliest hold. It includes a hold that has just
// expired, because nothing has looked at that record since.
func (c *consumer) syncHeadTimerLocked() {
	var earliest time.Time
	for _, o := range c.owned {
		if !o.heldUntil.IsZero() && (earliest.IsZero() || o.heldUntil.Before(earliest)) {
			earliest = o.heldUntil
		}
	}
	if earliest.Equal(c.headTimerDue) {
		return
	}
	if c.headTimerSet {
		c.headTimer.Stop()
		c.headTimerSet = false
	}
	c.headTimerDue = earliest
	if !earliest.IsZero() {
		c.headTimer = c.clock.Timer(max(earliest.Sub(c.currentTime()), 0))
		c.headTimerSet = true
	}
	select {
	case c.headTimerChanged <- struct{}{}:
	default:
	}
}

// endHoldsLocked admits the records whose hold is over. It clears those holds first, so one that
// cannot be looked at now, because the user paused the topic, does not fire the timer again. A resume
// looks at it.
func (c *consumer) endHoldsLocked() {
	now := c.currentTime()
	var ended []*ownership
	for _, o := range c.owned {
		if !o.heldUntil.IsZero() && !o.heldUntil.After(now) {
			o.heldUntil = time.Time{}
			ended = append(ended, o)
		}
	}
	c.admitAllLocked()
	for _, o := range ended {
		c.syncPauseLocked(o)
	}
	c.syncHeadTimerLocked()
}

// headHoldLoop admits held records when they come due. It ends with the poll loop, because a
// draining consumer admits nothing.
func (c *consumer) headHoldLoop() {
	for {
		c.mu.Lock()
		var timerC <-chan time.Time
		if c.headTimerSet {
			timerC = c.headTimer.C
		}
		c.mu.Unlock()
		select {
		case <-c.pollDone:
			c.mu.Lock()
			if c.headTimerSet {
				c.headTimer.Stop()
				c.headTimerSet = false
			}
			c.headTimerDue = time.Time{}
			c.mu.Unlock()
			return
		case <-c.headTimerChanged:
		case <-timerC:
			c.mu.Lock()
			// Ignore a fire buffered by a timer that was since replaced. Acting on it would stop
			// the new timer and leave a held head with nothing to wake it.
			if c.headTimerSet && c.headTimer.C == timerC {
				c.headTimerSet = false
				c.headTimerDue = time.Time{}
				c.endHoldsLocked()
			}
			c.mu.Unlock()
		}
	}
}
