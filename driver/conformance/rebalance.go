package conformance

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/bktrung/brokerkit/driver"
)

func warmRebalanceTopology(group *groupContext) {
	names := []string{
		group.dest("rebalance.scale-up"), group.dest("rebalance.reassign"), group.dest("rebalance.in-flight"),
		group.dest("rebalance.delivery-count"), group.dest("rebalance.prefetch"), group.dest("rebalance.repeat"),
		group.dest("rebalance.settle"), group.dest("rebalance.key-a"), group.dest("rebalance.key-b"),
		group.dest("rebalance.affinity"), group.dest("rebalance.join-in-flight"), group.dest("rebalance.idle-join"),
	}
	destinations := make([]driver.DestinationSpec, len(names))
	for i, name := range names {
		destinations[i] = driver.DestinationSpec{Name: name, Partitions: rebalancePartitionCount}
	}
	warmTopology(group.t, group, driver.TopologySpec{Destinations: destinations, Effective: group.effective})
}

func runRebalance(group *groupContext) {
	warmRebalanceTopology(group)

	group.Check("adding a consumer distributes new work to both consumers", func(t *testing.T) {
		dest := group.dest("rebalance.scale-up")
		producer := newRebalanceProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		first := newRebalanceConsumer(t, group, dest, 1)
		waitForRebalanceAssignment(t, group, first)
		second := newRebalanceConsumer(t, group, dest, 1)
		waitForRebalanceAssignment(t, group, second)
		mustPublishMsgs(t, group, producer,
			driver.OutboundMessage{Destination: dest, Key: []byte("rebalance-key-0"), Body: []byte("first")},
			driver.OutboundMessage{Destination: dest, Key: []byte("rebalance-key-1"), Body: []byte("second")},
		)
		ackMessage(t, group, receiveMessage(t, group, first))
		ackMessage(t, group, receiveMessage(t, group, second))
		group.record(BehaviorEvent{ID: "rebalance-scale-up", Outcome: "distributed", FinalDestination: dest})
	})

	group.Check("draining a consumer reassigns new work to a survivor", func(t *testing.T) {
		dest := group.dest("rebalance.reassign")
		producer := newRebalanceProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		departing := newRebalanceConsumer(t, group, dest, 1)
		waitForRebalanceAssignment(t, group, departing)
		survivor := newRebalanceConsumer(t, group, dest, 1)
		if err := departing.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		publishRebalanceCount(t, group, producer, dest, 4)
		ackAll(t, group, survivor, 4)
		assertNoDelivery(t, group, departing, "drained consumer to remain without reassigned work")
		group.record(BehaviorEvent{ID: "rebalance-reassign", Outcome: "reassigned", FinalDestination: dest})
	})

	group.Check("drained consumer requeues in-flight work to one survivor", func(t *testing.T) {
		dest := group.dest("rebalance.in-flight")
		producer := newRebalanceProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		first := newRebalanceConsumer(t, group, dest, 1)
		waitForRebalanceAssignment(t, group, first)
		second := newRebalanceConsumer(t, group, dest, 1)
		mustPublish(t, group, producer, dest, []byte("once")...)
		inFlight, departing, survivor := receiveFromEither(t, group, "in-flight message", first, second)
		if err := departing.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		mustNack(t, group, inFlight, driver.NackOptions{Requeue: true})
		ackMessage(t, group, receiveBody(t, group, survivor, "once"))
		mustPublish(t, group, producer, dest, []byte("next")...)
		ackMessage(t, group, receiveBody(t, group, survivor, "next"))
		waitForDrained(t, group, dest)
		group.record(BehaviorEvent{ID: "rebalance-in-flight", Outcome: "redelivered", AttemptCount: 2, FinalDestination: dest})
	})

	group.Check("redelivery count advances only when available", func(t *testing.T) {
		dest := group.dest("rebalance.delivery-count")
		producer := newRebalanceProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		firstConsumer := newRebalanceConsumer(t, group, dest, 1)
		waitForRebalanceAssignment(t, group, firstConsumer)
		secondConsumer := newRebalanceConsumer(t, group, dest, 1)
		mustPublish(t, group, producer, dest)
		first, departing, survivor := receiveFromEither(t, group, "delivery-count message", firstConsumer, secondConsumer)
		if err := departing.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		mustNack(t, group, first, driver.NackOptions{Requeue: true})
		redelivery := receiveMessage(t, group, survivor)
		if group.effective.NativeDeliveryCount {
			if redelivery.DeliveryCount <= first.DeliveryCount {
				t.Fatalf("redelivery DeliveryCount = %d, first = %d", redelivery.DeliveryCount, first.DeliveryCount)
			}
		} else if redelivery.DeliveryCount != -1 {
			t.Fatalf("DeliveryCount = %d, want -1 when unavailable", redelivery.DeliveryCount)
		}
		ackMessage(t, group, redelivery)
		group.record(BehaviorEvent{ID: "rebalance-delivery-count", Outcome: "redelivered", AttemptCount: 2, FinalDestination: dest})
	})

	group.Check("each consumer keeps its own prefetch budget after joining", func(t *testing.T) {
		dest := group.dest("rebalance.prefetch")
		const firstPrefetch, secondPrefetch = 1, 2
		producer := newRebalanceProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		first := newRebalanceConsumer(t, group, dest, firstPrefetch)
		waitForRebalanceAssignment(t, group, first)
		second := newRebalanceConsumer(t, group, dest, secondPrefetch)
		publishRebalanceCount(t, group, producer, dest, 4)
		waitForView(t, group, "per-consumer prefetch budgets to saturate", dest, func(v BrokerView) bool {
			return v.Unsettled == 3 && v.Ready == 1
		})

		initial := make([]driver.InboundMessage, 0, firstPrefetch+secondPrefetch)
		firstOutstanding, secondOutstanding := 0, 0
		for range firstPrefetch + secondPrefetch {
			message, owner, _ := receiveFromEither(t, group, "prefetch delivery", first, second)
			initial = append(initial, message)
			switch owner {
			case first:
				firstOutstanding++
			case second:
				secondOutstanding++
			default:
				t.Fatalf("prefetch delivery came from an unknown consumer")
			}
		}
		if firstOutstanding > firstPrefetch {
			t.Fatalf("first consumer held %d unsettled messages, prefetch=%d", firstOutstanding, firstPrefetch)
		}
		if secondOutstanding > secondPrefetch {
			t.Fatalf("second consumer held %d unsettled messages, prefetch=%d", secondOutstanding, secondPrefetch)
		}
		// Settle revoked copies and redeliveries in one loop: a revoked copy keeps its
		// slot until it is settled, so a redelivery may have no free capacity before then.
		// The drained view also ends the loop, because a revoked ack does not prove that
		// its record will be redelivered.
		settled := 0
		for _, message := range initial {
			if settleBeforeOwnershipTransfer(t, group, message) {
				settled++
			}
		}
		for drained := false; settled < firstPrefetch+secondPrefetch+1 && !drained; {
			message, _, _ := receiveFromEither(t, group, "prefetch delivery or redelivery", first, second)
			if settleBeforeOwnershipTransfer(t, group, message) {
				settled++
			}
			view := inspectDestination(t, group, dest)
			drained = view.Ready == 0 && view.Unsettled == 0
		}
		waitForDrained(t, group, dest)
		group.record(BehaviorEvent{ID: "rebalance-prefetch", Outcome: "bounded", FinalDestination: dest})
	})

	group.Check("repeating a departure leaves redistribution stable", func(t *testing.T) {
		dest := group.dest("rebalance.repeat")
		producer := newRebalanceProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		departing := newRebalanceConsumer(t, group, dest, 1)
		waitForRebalanceAssignment(t, group, departing)
		survivor := newRebalanceConsumer(t, group, dest, 1)
		for range 2 {
			if err := departing.Drain(group.ctx); err != nil {
				t.Fatal(err)
			}
		}
		mustPublish(t, group, producer, dest)
		ackMessage(t, group, receiveMessage(t, group, survivor))
		group.record(BehaviorEvent{ID: "rebalance-repeat", Outcome: "stable", FinalDestination: dest})
	})

	group.Check("delivery made before a membership change remains settleable", func(t *testing.T) {
		dest := group.dest("rebalance.settle")
		producer := newRebalanceProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		first := newRebalanceConsumer(t, group, dest, 1)
		waitForRebalanceAssignment(t, group, first)
		mustPublish(t, group, producer, dest, []byte("old")...)
		old := receiveMessage(t, group, first)
		joining := newRebalanceConsumer(t, group, dest, 1)
		waitForRebalanceAssignment(t, group, joining)

		// A revoked ack does not prove that the record is unsettled: its offset may have
		// been committed for the new owner. Accept a redelivery to either consumer or a
		// drained destination.
		if !settleBeforeOwnershipTransfer(t, group, old) {
			waitFor(t, group, "a revoked pre-change delivery to settle or be redelivered", func() (bool, string) {
				view := inspectDestination(t, group, dest)
				if view.Ready == 0 && view.Unsettled == 0 {
					return true, "destination drained"
				}
				for _, consumer := range []driver.Consumer{first, joining} {
					select {
					case redelivered, ok := <-consumer.Messages():
						if !ok {
							return false, "Messages channel closed"
						}
						if string(redelivered.Body) != "old" {
							t.Fatalf("redelivered body = %q, want old", redelivered.Body)
						}
						ackMessage(t, group, redelivered)
						return true, "redelivered to the owner"
					default:
					}
				}
				return false, "no redelivery and the destination is not drained"
			})
		}
		waitForDrained(t, group, dest)
		group.record(BehaviorEvent{ID: "rebalance-settle", Outcome: "bounded", FinalDestination: dest})
	})

	group.Check("a key remains ordered across bounded ownership transfer", func(t *testing.T) {
		keyA, keyB := group.dest("rebalance.key-a"), group.dest("rebalance.key-b")
		producerA := newRebalanceProducer(t, group, keyA, driver.ProducerConfig{Effective: &group.effective})
		producerB := newRebalanceProducer(t, group, keyB, driver.ProducerConfig{Effective: &group.effective})
		departing := newRebalanceConsumerFor(t, group, driver.ConsumerConfig{Destinations: []string{keyA, keyB}, Prefetch: 4, Effective: &group.effective})
		waitForRebalanceAssignment(t, group, departing)
		mustPublishMsgs(t, group, producerA,
			driver.OutboundMessage{Destination: keyA, Key: []byte("K"), Body: []byte("old")},
			driver.OutboundMessage{Destination: keyA, Key: []byte("L"), Body: []byte("old-secondary")},
		)
		oldMessages := make(map[string]driver.InboundMessage, 2)
		for range 2 {
			message := receiveMessage(t, group, departing)
			body := string(message.Body)
			if body != "old" && body != "old-secondary" {
				t.Fatalf("in-flight body = %q, want old or old-secondary", message.Body)
			}
			if _, exists := oldMessages[body]; exists {
				t.Fatalf("duplicate in-flight body %q", body)
			}
			oldMessages[body] = message
		}
		if err := departing.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		survivor := newRebalanceConsumerFor(t, group, driver.ConsumerConfig{Destinations: []string{keyA, keyB}, Prefetch: 1, Effective: &group.effective})
		waitForRebalanceAssignment(t, group, survivor)
		mustPublishMsgs(t, group, producerA, driver.OutboundMessage{Destination: keyA, Key: []byte("K"), Body: []byte("later")})
		mustPublishMsgs(t, group, producerB, driver.OutboundMessage{Destination: keyB, Key: []byte("control"), Body: []byte("control")})

		transfer := make(map[string]bool, len(oldMessages))
		for _, message := range oldMessages {
			transfer[string(message.Body)] = !settleBeforeOwnershipTransfer(t, group, message)
		}
		assertBoundedTransfer(t, group, survivor, transfer, "later", "control")
		assertNoDelivery(t, group, survivor, "survivor to remain free of duplicate keyed deliveries")
		waitForDrained(t, group, keyA)
		waitForDrained(t, group, keyB)
		group.record(BehaviorEvent{ID: "rebalance-key-exclusive", Outcome: "bounded", FinalDestination: keyA})
	})

	group.Check("settled key reassigns after its holder drains", func(t *testing.T) {
		dest := group.dest("rebalance.affinity")
		producer := newRebalanceProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		departing := newRebalanceConsumer(t, group, dest, 1)
		waitForRebalanceAssignment(t, group, departing)
		mustPublishMsgs(t, group, producer, driver.OutboundMessage{Destination: dest, Key: []byte("order")})
		ackMessage(t, group, receiveMessage(t, group, departing))
		if err := departing.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		survivor := newRebalanceConsumer(t, group, dest, 1)
		waitForRebalanceAssignment(t, group, survivor)
		mustPublishMsgs(t, group, producer, driver.OutboundMessage{Destination: dest, Key: []byte("order")})
		ackMessage(t, group, receiveMessage(t, group, survivor))
		group.record(BehaviorEvent{ID: "rebalance-settled-key", Outcome: "reassigned", FinalDestination: dest})
	})

	group.Check("joining consumer handles bounded ownership transfer", func(t *testing.T) {
		dest := group.dest("rebalance.join-in-flight")
		producer := newRebalanceProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		first := newRebalanceConsumer(t, group, dest, 1)
		waitForRebalanceAssignment(t, group, first)
		var oldKey []byte
		if group.conn.BrokerInfo().Kind == "kafka" {
			oldKey = []byte("K")
		}
		mustPublishMsgs(t, group, producer, driver.OutboundMessage{Destination: dest, Key: oldKey, Body: []byte("old")})
		old := receiveMessage(t, group, first)
		if err := first.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		joining := newRebalanceConsumer(t, group, dest, 1)
		waitForRebalanceAssignment(t, group, joining)
		mustPublishMsgs(t, group, producer,
			driver.OutboundMessage{Destination: dest, Key: []byte("control"), Body: []byte("control")},
			driver.OutboundMessage{Destination: dest, Key: []byte("K"), Body: []byte("later")},
		)
		transfer := map[string]bool{"old": !settleBeforeOwnershipTransfer(t, group, old)}
		assertBoundedTransfer(t, group, joining, transfer, "later", "control")
		waitForDrained(t, group, dest)
		group.record(BehaviorEvent{ID: "rebalance-join-in-flight", Outcome: "bounded", FinalDestination: dest})
	})

	group.Check("joining an idle destination receives newly published work", func(t *testing.T) {
		dest := group.dest("rebalance.idle-join")
		producer := newRebalanceProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		departing := newRebalanceConsumer(t, group, dest, 1)
		waitForRebalanceAssignment(t, group, departing)
		if err := departing.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		joining := newRebalanceConsumer(t, group, dest, 1)
		waitForRebalanceAssignment(t, group, joining)
		publishRebalanceCount(t, group, producer, dest, 4)
		ackAll(t, group, joining, 4)
		group.record(BehaviorEvent{ID: "rebalance-idle-join", Outcome: "joined", FinalDestination: dest})
	})
}

func assertBoundedTransfer(t *testing.T, group *groupContext, consumer driver.Consumer, transfer map[string]bool, later, control string) {
	t.Helper()
	expected := 2
	for _, transferred := range transfer {
		if transferred {
			expected++
		}
	}
	seen := make(map[string]int, expected)
	seenLater := false
	for range expected {
		message := receiveMessage(t, group, consumer)
		body := string(message.Body)
		if transferred, isOld := transfer[body]; isOld {
			if !transferred {
				t.Fatalf("body %q was redelivered after settlement won", body)
			}
			if body == "old" && seenLater {
				t.Fatal("old same-key body was redelivered after later same-key work")
			}
		} else if body == later {
			seenLater = true
		} else if body != control {
			t.Fatalf("unexpected body %q", message.Body)
		}
		seen[body]++
		if seen[body] > 1 {
			t.Fatalf("body %q was delivered more than once", body)
		}
		ackMessage(t, group, message)
	}
	for body, transferred := range transfer {
		if transferred && seen[body] != 1 {
			t.Fatalf("transferred body %q settlement count = %d, want 1", body, seen[body])
		}
		if !transferred && seen[body] != 0 {
			t.Fatalf("settled body %q was redelivered", body)
		}
	}
	if seen[later] != 1 || seen[control] != 1 {
		t.Fatalf("later/control settlement counts = %s:%d %s:%d, want one each", later, seen[later], control, seen[control])
	}
}

// rebalancePartitionCount must equal the number of keys placementKey cycles over: the
// checks publish one record per key and need several unsettled at once.
const rebalancePartitionCount = placementPartitions

func newRebalanceProducer(t *testing.T, group *groupContext, destination string, config driver.ProducerConfig) driver.Producer {
	t.Helper()
	return newProducerForSpec(t, group, driver.DestinationSpec{
		Name: destination, Partitions: rebalancePartitionCount,
	}, config)
}

// publishRebalanceCount keys each message so that a partition-bound driver places them
// on distinct partitions. The partitions, not the sum of the consumers' prefetch
// budgets, limit how much such a driver may hold unsettled.
func publishRebalanceCount(t *testing.T, group *groupContext, producer driver.Producer, destination string, count int) {
	t.Helper()
	messages := make([]driver.OutboundMessage, count)
	for i := range messages {
		messages[i] = driver.OutboundMessage{
			Destination: destination,
			Key:         []byte(placementKey(i)),
			Body:        fmt.Appendf(nil, "message-%d", i),
		}
	}
	mustPublishMsgs(t, group, producer, messages...)
}

// rebalanceGroupName returns the consumer group of the running check. Each check has
// its own group, so a member that fails to leave cannot hold up a later check, and the
// consumers of one check share it.
func rebalanceGroupName(group *groupContext, t *testing.T) string {
	return "conformance.rebalance." + group.runID + "." + group.profile.String() + "." + rebalanceCheckScope(t)
}

// rebalanceCheckScope returns the last element of the subtest name, which is the check
// name, mapped to characters a group identifier accepts.
func rebalanceCheckScope(t *testing.T) string {
	name := t.Name()
	if _, last, found := strings.CutLast(name, "/"); found {
		name = last
	}
	return strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' {
			return r
		}
		return '_'
	}, name)
}

func newRebalanceConsumer(t *testing.T, group *groupContext, destination string, prefetch int) driver.Consumer {
	t.Helper()
	return newRebalanceConsumerFor(t, group, driver.ConsumerConfig{
		Destinations: []string{destination}, Prefetch: prefetch, Effective: &group.effective,
	})
}

func newRebalanceConsumerFor(t *testing.T, group *groupContext, cfg driver.ConsumerConfig) driver.Consumer {
	t.Helper()
	if cfg.Group == "" {
		cfg.Group = rebalanceGroupName(group, t)
	}
	return newConsumerFor(t, group, cfg)
}

func waitForRebalanceAssignment(t *testing.T, group *groupContext, consumer driver.Consumer) {
	t.Helper()
	if group.conn.BrokerInfo().Kind != "kafka" || group.effective.ConsumerScaling != driver.ScalingPartitionBound {
		return
	}
	ctx, cancel := context.WithTimeout(group.ctx, waitTimeout)
	defer cancel()
	if err := waitForRebalanceAssignmentError(ctx, consumer.Errors()); err != nil {
		t.Fatal(err)
	}
}

func waitForRebalanceAssignmentError(ctx context.Context, errs <-chan error) error {
	for {
		select {
		case err, ok := <-errs:
			if !ok {
				return fmt.Errorf("consumer Errors channel closed before partition assignment")
			}
			if err == nil {
				return fmt.Errorf("consumer emitted nil error before partition assignment")
			}
			kind, classified := driver.Classify(err)
			if classified && kind == driver.KindNotification {
				return nil
			}
			return fmt.Errorf("consumer error before partition assignment: %w", err)
		case <-ctx.Done():
			return fmt.Errorf("partition assignment notification timed out after %s: %w", waitTimeout, ctx.Err())
		}
	}
}

func settleBeforeOwnershipTransfer(t *testing.T, group *groupContext, message driver.InboundMessage) bool {
	t.Helper()
	err := message.Settle.Ack(group.ctx)
	if err == nil {
		return true
	}
	if !isRevokedSettlementError(err) {
		t.Fatalf("Ack() error = %v, want nil or a revocation error", err)
	}
	return false
}

func isRevokedSettlementError(err error) bool {
	if err == nil {
		return false
	}
	kind, classified := driver.Classify(err)
	return classified && kind == driver.KindFatal && strings.Contains(strings.ToLower(err.Error()), "partition assignment revoked")
}

func receiveFromEither(t *testing.T, group *groupContext, what string, first, second driver.Consumer) (driver.InboundMessage, driver.Consumer, driver.Consumer) {
	t.Helper()
	var received driver.InboundMessage
	var owner, other driver.Consumer
	waitFor(t, group, what, func() (bool, string) {
		select {
		case message, ok := <-first.Messages():
			if !ok {
				return false, "first Messages channel closed"
			}
			received, owner, other = message, first, second
			return true, "received by first consumer"
		case message, ok := <-second.Messages():
			if !ok {
				return false, "second Messages channel closed"
			}
			received, owner, other = message, second, first
			return true, "received by second consumer"
		default:
			return false, "no delivery"
		}
	})
	return received, owner, other
}
