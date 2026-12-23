package kafka

import (
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type partitionPauseReason string

const (
	partitionPauseReadAhead partitionPauseReason = "read-ahead"
	partitionPauseHeadHold  partitionPauseReason = "head-hold"
)

type partitionPauseSet map[partitionPauseReason]struct{}

func (s partitionPauseSet) add(reason partitionPauseReason) bool {
	if _, exists := s[reason]; exists {
		return false
	}
	s[reason] = struct{}{}
	return len(s) == 1
}

func (s partitionPauseSet) remove(reason partitionPauseReason) bool {
	if _, exists := s[reason]; !exists {
		return false
	}
	delete(s, reason)
	return len(s) == 0
}

func (s partitionPauseSet) empty() bool { return len(s) == 0 }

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

func (c *consumer) admissionLocked(record *kgo.Record) bool {
	key := partitionKey{destination: record.Topic, partition: record.Partition}
	requeued := c.requeued[key] > 0
	// A requeued record was due once already, so the delay does not hold it again. A user pause
	// below still does: a requeue does not undo it.
	if !requeued {
		if due, deferred := c.dueTime(record); deferred && due.After(c.currentTime()) {
			c.setHeadHoldLocked(key, due)
			return false
		}
	}

	budget := max(c.budgets[record.Topic], 1)
	if c.userPaused[record.Topic] {
		return false
	}
	// A full destination is held here and not by pausing the topic: franz-go
	// discards the records it has buffered for a paused topic and fetches them
	// again on resume, which repeats on every settlement at the limit. A requeued
	// record kept its slot charges.
	return requeued || (c.unsettled[record.Topic] < budget &&
		(c.cfg.Prefetch <= 0 || c.admitted < c.cfg.Prefetch) &&
		c.settlers[key] == nil)
}

func (c *consumer) setHeadHoldLocked(key partitionKey, due time.Time) {
	if c.heldUntil == nil {
		c.heldUntil = make(map[partitionKey]time.Time)
	}
	if previous, ok := c.heldUntil[key]; !ok || !previous.Equal(due) {
		c.heldUntil[key] = due
		c.syncHeadTimerLocked()
	}
	c.setPartitionPauseReasonLocked(key, partitionPauseHeadHold, true)
}

func (c *consumer) clearHeadHoldLocked(key partitionKey) {
	delete(c.heldUntil, key)
	c.setPartitionPauseReasonLocked(key, partitionPauseHeadHold, false)
	c.syncHeadTimerLocked()
}

func (c *consumer) setPartitionPauseReasonLocked(key partitionKey, reason partitionPauseReason, add bool) {
	reasons := c.partitionPauses[key]
	if !add {
		if !reasons.remove(reason) {
			return
		}
		if reasons.empty() {
			delete(c.partitionPauses, key)
			c.resumePartitionIfFreeLocked(key)
		}
		return
	}
	if c.partitionPauses == nil {
		c.partitionPauses = make(map[partitionKey]partitionPauseSet)
	}
	if reasons == nil {
		reasons = make(partitionPauseSet)
		c.partitionPauses[key] = reasons
	}
	if !reasons.add(reason) {
		return
	}
	if c.client != nil {
		c.client.PauseFetchPartitions(map[string][]int32{key.destination: {key.partition}})
	}
}

func (c *consumer) resumePartitionIfFreeLocked(key partitionKey) {
	if c.client == nil || c.draining || c.stopped || !c.owned[key] {
		return
	}
	if !c.partitionPauses[key].empty() {
		return
	}
	c.client.ResumeFetchPartitions(map[string][]int32{key.destination: {key.partition}})
}

// syncReadAheadPauses reconciles every partition's read-ahead pause with its queue. It walks
// both maps: a paused partition may have no queue left, and a queued one may not be paused yet.
func (c *consumer) syncReadAheadPauses() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.partitionPauses {
		c.syncReadAheadPauseLocked(key)
	}
	for key := range c.pending {
		c.syncReadAheadPauseLocked(key)
	}
}

// syncReadAheadPauseLocked never holds a partition that has a requeue waiting, because the
// redelivery has to reach the head first.
func (c *consumer) syncReadAheadPauseLocked(key partitionKey) {
	requeued := c.requeued[key] > 0
	_, held := c.partitionPauses[key][partitionPauseReadAhead]
	full := c.readAheadFullLocked(key, held)
	if held && (!full || requeued) {
		c.setPartitionPauseReasonLocked(key, partitionPauseReadAhead, false)
	}
	if full && !requeued {
		c.setPartitionPauseReasonLocked(key, partitionPauseReadAhead, true)
	}
}

const (
	readAheadLimitNoHold = 100
	readAheadMaxBytes    = 4 << 20
)

func (c *consumer) readAheadLimit(destination string) int {
	return max(c.budgets[destination], readAheadLimitNoHold)
}

// readAheadFullLocked bounds a partition's queue by record count and by bytes, so
// large records cannot fill memory. A paused partition resumes at half the bytes:
// each pause can make franz-go discard a fetch it has buffered.
func (c *consumer) readAheadFullLocked(key partitionKey, held bool) bool {
	pending := c.pending[key]
	if len(pending) >= c.readAheadLimit(key.destination) {
		return true
	}
	room := readAheadMaxBytes
	if held {
		room /= 2
	}
	for _, record := range pending {
		room -= recordBytes(record)
		if room <= 0 {
			return true
		}
	}
	return false
}

func recordBytes(record *kgo.Record) int {
	size := len(record.Key) + len(record.Value)
	for _, header := range record.Headers {
		size += len(header.Key) + len(header.Value)
	}
	return size
}

// syncHeadTimerLocked points the timer at the earliest hold, expired ones included. Use it when
// a hold changes; after a fire use rearmHeadTimerLocked.
func (c *consumer) syncHeadTimerLocked() {
	var earliest time.Time
	for _, due := range c.heldUntil {
		if earliest.IsZero() || due.Before(earliest) {
			earliest = due
		}
	}
	c.armHeadTimerLocked(earliest)
}

// rearmHeadTimerLocked skips already-expired holds (e.g. under a user pause)
// so timer fires do not spin with a zero duration.
func (c *consumer) rearmHeadTimerLocked() {
	now := c.currentTime()
	var earliest time.Time
	for _, due := range c.heldUntil {
		if !due.After(now) {
			continue
		}
		if earliest.IsZero() || due.Before(earliest) {
			earliest = due
		}
	}
	c.armHeadTimerLocked(earliest)
}

func (c *consumer) armHeadTimerLocked(earliest time.Time) {
	if earliest.Equal(c.headTimerDue) {
		return
	}
	if c.headTimerSet {
		c.headTimer.Stop()
		c.headTimerSet = false
	}
	c.headTimerDue = earliest
	if !earliest.IsZero() && c.clock != nil {
		c.headTimer = c.clock.Timer(max(earliest.Sub(c.currentTime()), 0))
		c.headTimerSet = true
	}
	if c.headTimerChanged != nil {
		select {
		case c.headTimerChanged <- struct{}{}:
		default:
		}
	}
}

// headHoldLoop wakes the poll loop when the earliest held head comes due. It ends with the poll
// loop, because nothing is left to wake then and a consumer closed without Stop would leak it.
func (c *consumer) headHoldLoop() {
	for {
		c.mu.Lock()
		done := c.pollDone
		changed := c.headTimerChanged
		var timerC <-chan time.Time
		if c.headTimerSet {
			timerC = c.headTimer.C
		}
		c.mu.Unlock()
		select {
		case <-done:
			c.mu.Lock()
			if c.headTimerSet {
				c.headTimer.Stop()
				c.headTimerSet = false
			}
			c.headTimerDue = time.Time{}
			c.mu.Unlock()
			return
		case <-changed:
		case <-timerC:
			c.mu.Lock()
			// Ignore a fire buffered by a timer that was since replaced. Acting on it would stop
			// the new timer and leave a held head with nothing to wake it.
			if c.headTimerSet && c.headTimer.C == timerC {
				c.headTimer.Stop()
				c.headTimerSet = false
				c.headTimerDue = time.Time{}
				c.rearmHeadTimerLocked()
				c.wakePollLocked()
			}
			c.mu.Unlock()
		}
	}
}
