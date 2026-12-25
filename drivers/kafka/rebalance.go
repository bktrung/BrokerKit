package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

func (c *consumer) sendRebalanceError(event string, partitions map[string][]int32) {
	if len(partitions) == 0 {
		return
	}
	c.mu.Lock()
	intentionalClose := c.draining || c.stopped
	c.mu.Unlock()
	if intentionalClose {
		return
	}
	c.sendError(classify("consumer", driver.KindNotification, fmt.Errorf("kafka partitions %s: %v", event, partitions)))
}

// closeLocked ends an ownership. Its started deliveries still run, and leftover keeps count of them:
// with order by partition, a later assignment of the partition waits for them.
func (c *consumer) closeLocked(o *ownership) {
	if o.closed {
		return
	}
	o.close()
	delete(c.owned, o.key)
	c.order = slices.DeleteFunc(c.order, func(other *ownership) bool { return other == o })
	if o.running > 0 {
		c.leftover[o.key] += o.running
	}
	c.syncHeadTimerLocked()
	c.signalSettlerDoneLocked()
}

// abandonLocked ends an ownership without committing, because the partition or the log it was for is
// gone.
func (c *consumer) abandonLocked(o *ownership) {
	if o.answered {
		return
	}
	if c.draining && o.last >= 0 && o.point().offset > o.committed {
		// Finished work was never stored, and no later commit can cover it.
		c.stopErr = errors.Join(c.stopErr, fmt.Errorf("%s[%d]: %w", o.key.destination, o.key.partition, ErrRevoked))
	}
	c.closeLocked(o)
	o.answerAll()
	c.leaveWhenSettledLocked()
}

func (c *consumer) settleBound() time.Duration {
	if c.rebalanceDrainTimeout > 0 {
		return c.rebalanceDrainTimeout
	}
	return defaultKafkaRebalanceDrainTimeout
}

// commitBound is one third of settleBound so wait+commit stays inside 80% of the group timeout.
// It is separate from the wait because an operator sets rebalanceDrainTimeout as the time
// handlers get.
func (c *consumer) commitBound() time.Duration { return c.settleBound() / 3 }

type partitionWarning struct {
	destination string
	held        int
	budget      int
}

// assignmentWarningsLocked reports, once per destination, that this member owns fewer partitions
// than the destination has slots. With order by partition each partition has one delivery
// outstanding, so the extra slots stay idle. The other orderings have no such limit.
//
// It counts c.owned, not the callback's partitions: a cooperative rebalance names only the
// partitions that changed hands. A cooperative rebalance can also deliver an assignment over
// several callbacks, and nothing says whether another follows, so a member can be warned about a
// shortfall that the next callback fills. That false positive is accepted; the alternative is
// waiting for a round that may never come. warned is never cleared, so a group that churns does
// not repeat the warning.
func (c *consumer) assignmentWarningsLocked(assigned map[string][]int32) []partitionWarning {
	if c.cfg.Ordering != driver.OrderingPartition {
		return nil
	}
	var warnings []partitionWarning
	for destination := range assigned {
		// A retry destination's slots wait out a delay, so its partition count is not a
		// throughput limit worth a warning.
		if c.warned[destination] || c.cfg.Delays[destination] > 0 {
			continue
		}
		budget := c.budgets[destination]
		if budget <= 0 {
			continue
		}
		held := c.ownedPartitionsLocked(destination)
		if held >= budget {
			continue
		}
		c.warned[destination] = true
		warnings = append(warnings, partitionWarning{destination: destination, held: held, budget: budget})
	}
	return warnings
}

func (c *consumer) ownedPartitionsLocked(destination string) int {
	held := 0
	for key := range c.owned {
		if key.destination == destination {
			held++
		}
	}
	return held
}

func (c *consumer) logPartitionWarnings(warnings []partitionWarning) {
	if c.conn == nil {
		return
	}
	for _, warning := range warnings {
		lever := "destination partition count"
		if opts, err := c.conn.effectiveOptions(); err == nil && opts.maxExpectedInstances > 0 {
			lever = "broker.kafka.maxExpectedInstances"
		}
		c.conn.log().Warn(
			"Kafka consumer holds fewer partitions than the subscription's slot budget; raising the destination's partition count gives this member more of them and re-maps the keys published to it",
			"destination", warning.destination,
			"assigned_partitions", warning.held,
			"budget", warning.budget,
			"lever", lever,
		)
	}
}

func (c *consumer) onPartitionsAssigned(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
	if len(partitions) == 0 {
		return
	}
	c.mu.Lock()
	for topic, partitionList := range partitions {
		for _, partition := range partitionList {
			key := partitionKey{destination: topic, partition: partition}
			if o := c.owned[key]; o != nil {
				c.abandonLocked(o)
			}
			o := newOwnership(key, &c.rules)
			c.owned[key] = o
			i, _ := slices.BinarySearchFunc(c.order, key, compareOwnership)
			c.order = slices.Insert(c.order, i, o)
		}
	}
	if c.client != nil && !c.draining && !c.stopped {
		c.client.ResumeFetchPartitions(partitions) // the client keeps a pause across assignments
	}
	warnings := c.assignmentWarningsLocked(partitions)
	c.mu.Unlock()
	// Log with no lock held: the log handler is the caller's and may block, and the poll loop
	// and every settler need c.mu.
	c.logPartitionWarnings(warnings)
	c.sendRebalanceError("assigned", partitions)
}

func (c *consumer) openOwnershipsLocked(partitions map[string][]int32) []*ownership {
	var open []*ownership
	for topic, partitionList := range partitions {
		for _, partition := range partitionList {
			if o := c.owned[partitionKey{destination: topic, partition: partition}]; o != nil {
				open = append(open, o)
			}
		}
	}
	return open
}

// onPartitionsRevoked gives started deliveries time to finish, then stores what was finished. A
// delivery that nobody started is not waited for, because its Start fails from now on. A delivery the
// wait does not reach is delivered again by the next owner: at-least-once permits that duplicate, but
// not a loss.
func (c *consumer) onPartitionsRevoked(ctx context.Context, _ *kgo.Client, partitions map[string][]int32) {
	if len(partitions) == 0 {
		return
	}
	c.mu.Lock()
	c.callbacks++
	revoked := c.openOwnershipsLocked(partitions)
	for _, o := range revoked {
		o.revoking = true
	}
	c.mu.Unlock()
	c.sendRebalanceError("revoked", partitions)
	c.waitForHandlers(revoked, c.settleBound())

	c.mu.Lock()
	revoked = slices.DeleteFunc(revoked, func(o *ownership) bool { return o.closed })
	for _, o := range revoked {
		c.closeLocked(o)
	}
	c.mu.Unlock()
	err := c.commitFinally(ctx, revoked)

	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range revoked {
		o.answerAll()
	}
	if err != nil && c.draining {
		c.stopErr = errors.Join(c.stopErr, err)
	}
	c.endCallbackLocked()
}

// onPartitionsLost neither waits nor commits: the coordinator is unlikely to accept this
// member's commits any more, which is why franz-go's own default here is a no-op. The next owner
// redelivers what was not committed.
func (c *consumer) onPartitionsLost(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
	if len(partitions) == 0 {
		return
	}
	c.mu.Lock()
	c.callbacks++
	for _, o := range c.openOwnershipsLocked(partitions) {
		c.abandonLocked(o)
	}
	c.mu.Unlock()
	c.sendRebalanceError("lost", partitions)
	c.mu.Lock()
	c.endCallbackLocked()
	c.mu.Unlock()
}

// endCallbackLocked lets the leave start, if a drain waits for this callback. Leaving earlier would
// end the group session the final commit runs in.
func (c *consumer) endCallbackLocked() {
	c.callbacks--
	c.leaveWhenSettledLocked()
}
