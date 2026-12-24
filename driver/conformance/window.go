package conformance

import (
	"fmt"
	"slices"
	"testing"

	"github.com/bktrung/brokerkit/driver"
)

// runWindow checks what a driver may do with several messages of one partition outstanding at
// once. Every destination has one partition, so keys share it. No check looks at broker positions:
// each closes the consumer and asks the group's next consumer what comes back.
func runWindow(group *groupContext) {
	group.Check("an unfinished message returns after later ones were acknowledged", func(t *testing.T) {
		dest := group.dest("window.gap")
		producer := newWindowProducer(t, group, dest)
		requireWindow(t, group, driver.OrderingNone, 3)
		consumer := windowConsumer(t, group, dest, driver.OrderingNone, 3)
		publishEach(t, group, producer, dest, "a", "b", "c")
		messages := receiveMessages(t, group, consumer, 3)
		ackMessage(t, group, messages[2])
		ackMessage(t, group, messages[1])
		if err := consumer.Release(group.ctx); err != nil {
			t.Fatalf("Release() = %v", err)
		}
		next := windowConsumer(t, group, dest, driver.OrderingNone, 3)
		// The acknowledged messages may come back too, because their positions could not be stored.
		var returned string
		waitFor(t, group, "the unfinished message to return", func() (bool, string) {
			select {
			case message := <-next.Messages():
				returned += string(message.Body)
				ackMessage(t, group, message)
				return string(message.Body) == string(messages[0].Body), "returned " + returned
			default:
				return false, "returned " + returned
			}
		})
		drainRepeats(t, group, next)
		group.record(BehaviorEvent{ID: "window-gap", Outcome: "returned", FinalDestination: dest})
	})

	group.Check("Stop stores acknowledgements made in any order", func(t *testing.T) {
		dest := group.dest("window.stop")
		producer := newWindowProducer(t, group, dest)
		requireWindow(t, group, driver.OrderingNone, 3)
		consumer := windowConsumer(t, group, dest, driver.OrderingNone, 3)
		publishEach(t, group, producer, dest, "a", "b", "c")
		messages := receiveMessages(t, group, consumer, 3)
		slices.Reverse(messages)
		settleMessages(t, group, messages)
		if err := consumer.Stop(group.ctx); err != nil {
			t.Fatalf("Stop() = %v", err)
		}
		next := windowConsumer(t, group, dest, driver.OrderingNone, 3)
		// A quiet wait would also pass while the consumer is still joining its group. The next
		// message shows that it has joined.
		publishEach(t, group, producer, dest, "d")
		ackMessage(t, group, receiveBody(t, group, next, "d"))
		group.record(BehaviorEvent{ID: "window-stop", Outcome: "stored", FinalDestination: dest})
	})

	group.Check("Stop leaves a message handed back to the next consumer", func(t *testing.T) {
		dest := group.dest("window.stop-requeued")
		producer := newWindowProducer(t, group, dest)
		requireWindow(t, group, driver.OrderingNone, 3)
		consumer := windowConsumer(t, group, dest, driver.OrderingNone, 3)
		publishEach(t, group, producer, dest, "a", "b", "c")
		messages := receiveMessages(t, group, consumer, 3)
		if err := consumer.Drain(group.ctx); err != nil {
			t.Fatalf("Drain() = %v", err)
		}
		mustNack(t, group, messages[0], driver.NackOptions{Requeue: true})
		ackMessage(t, group, messages[2])
		ackMessage(t, group, messages[1])
		if err := consumer.Stop(group.ctx); err != nil {
			t.Fatalf("Stop() = %v", err)
		}
		next := windowConsumer(t, group, dest, driver.OrderingNone, 3)
		ackMessage(t, group, receiveBody(t, group, next, string(messages[0].Body)))
		drainRepeats(t, group, next)
		group.record(BehaviorEvent{ID: "window-stop-requeued", Outcome: "returned", FinalDestination: dest})
	})

	group.Check("partition ordering keeps one message outstanding", func(t *testing.T) {
		if !group.effective.OrderedByPartition {
			group.Skip(t, group.currentCheck, "the driver does not offer ordering by partition")
		}
		dest := group.dest("window.partition")
		producer := newWindowProducer(t, group, dest)
		consumer := windowConsumer(t, group, dest, driver.OrderingPartition, 3)
		publishEach(t, group, producer, dest, "a", "b", "c")
		first := receiveBody(t, group, consumer, "a")
		assertNoDelivery(t, group, consumer, "second delivery from a busy partition")
		mustNack(t, group, first, driver.NackOptions{Requeue: true})
		for _, body := range []string{"a", "b", "c"} {
			ackMessage(t, group, receiveBody(t, group, consumer, body))
		}
		group.record(BehaviorEvent{ID: "window-partition", Outcome: "serial", FinalDestination: dest})
	})

	group.Check("a busy key does not hold back another key", func(t *testing.T) {
		requireKeyOrdering(t, group)
		requireWindow(t, group, driver.OrderingKey, 3)
		dest := group.dest("window.hot-key")
		producer := newWindowProducer(t, group, dest)
		consumer := windowConsumer(t, group, dest, driver.OrderingKey, 3)
		publishKeyed(t, group, producer, dest, "hot", "hot-1", "hot-2")
		publishKeyed(t, group, producer, dest, "free", "free")
		held := []driver.InboundMessage{receiveBody(t, group, consumer, "hot-1")}
		for string(held[len(held)-1].Body) != "free" {
			held = append(held, receiveMessage(t, group, consumer))
		}
		settleMessages(t, group, held)
		if len(held) == 2 {
			ackMessage(t, group, receiveBody(t, group, consumer, "hot-2"))
		}
		group.record(BehaviorEvent{ID: "window-hot-key", Outcome: "progressed", FinalDestination: dest})
	})

	group.Check("a requeued message returns before later ones with its key", func(t *testing.T) {
		requireKeyOrdering(t, group)
		dest := group.dest("window.requeue")
		producer := newWindowProducer(t, group, dest)
		consumer := windowConsumer(t, group, dest, driver.OrderingKey, 3)
		publishKeyed(t, group, producer, dest, "k", "one", "two")
		first := receiveBody(t, group, consumer, "one")
		// A driver may hand out a key's messages together and leave running them one by one to the
		// caller. Only one that holds the successor back decides what comes next.
		if early, ok := receiveWithin(group, consumer, group.stabilityWindow); ok {
			if string(early.Body) != "two" {
				t.Fatalf("second delivery = %q, want %q", early.Body, "two")
			}
			mustNack(t, group, first, driver.NackOptions{Requeue: true})
			ackMessage(t, group, receiveBody(t, group, consumer, "one"))
			ackMessage(t, group, early)
		} else {
			mustNack(t, group, first, driver.NackOptions{Requeue: true})
			ackMessage(t, group, receiveBody(t, group, consumer, "one"))
			ackMessage(t, group, receiveBody(t, group, consumer, "two"))
		}
		group.record(BehaviorEvent{ID: "window-requeue", Outcome: "one,two", FinalDestination: dest})
	})

	group.Check("a delivery cannot start after the consumer gave it back", func(t *testing.T) {
		dest := group.dest("window.start")
		producer := newWindowProducer(t, group, dest)
		consumer := windowConsumer(t, group, dest, driver.OrderingNone, 1)
		publishEach(t, group, producer, dest, "a")
		message := receiveMessage(t, group, consumer)
		starter, ok := message.Settle.(driver.Starter)
		if !ok {
			ackMessage(t, group, message)
			group.Skip(t, group.currentCheck, "driver.Settler does not implement driver.Starter")
		}
		if err := consumer.Release(group.ctx); err != nil {
			t.Fatalf("Release() = %v", err)
		}
		assertErrIsAndKind(t, "Start after Release", starter.Start(), driver.ErrDeliveryLost, driver.KindFatal)
		next := windowConsumer(t, group, dest, driver.OrderingNone, 1)
		again := receiveBody(t, group, next, "a")
		if err := again.Settle.(driver.Starter).Start(); err != nil {
			t.Fatalf("Start() of a live delivery = %v", err)
		}
		ackMessage(t, group, again)
		group.record(BehaviorEvent{ID: "window-start", Outcome: "lost", FinalDestination: dest})
	})

	group.Check("an ordering the driver does not offer is refused", func(t *testing.T) {
		dest := group.dest("window.refused")
		newWindowProducer(t, group, dest)
		for _, request := range []struct {
			ordering driver.Ordering
			offered  bool
		}{
			{driver.OrderingKey, group.effective.OrderedByKey},
			{driver.OrderingPartition, group.effective.OrderedByPartition},
		} {
			if request.offered {
				continue
			}
			consumer, err := group.conn.Consumer(group.ctx, windowConfig(group, dest, request.ordering, 1))
			if err == nil {
				_ = consumer.Release(group.ctx)
			}
			assertErrIsAndKind(t, fmt.Sprintf("Consumer with ordering %d", request.ordering), err, driver.ErrUnsupported, driver.KindFatal)
		}
		group.record(BehaviorEvent{ID: "window-refused", Outcome: "refused", FinalDestination: dest})
	})
}

// drainRepeats acknowledges the messages that came back because their positions could not be stored.
func drainRepeats(t *testing.T, group *groupContext, consumer driver.Consumer) {
	t.Helper()
	for {
		message, ok := receiveWithin(group, consumer, group.stabilityWindow)
		if !ok {
			return
		}
		ackMessage(t, group, message)
	}
}

// requireWindow skips a check that needs count messages of one partition outstanding when the
// driver declares that it never delivers that many.
func requireWindow(t *testing.T, group *groupContext, ordering driver.Ordering, count int) {
	t.Helper()
	if group.deliveryCeiling(ordering, 1, count) < count {
		group.Skip(t, group.currentCheck, "the driver keeps one message outstanding per partition")
	}
}

func requireKeyOrdering(t *testing.T, group *groupContext) {
	t.Helper()
	if !group.effective.OrderedByKey {
		group.Skip(t, group.currentCheck, "the driver does not offer ordering by key")
	}
}

func newWindowProducer(t *testing.T, group *groupContext, destination string) driver.Producer {
	t.Helper()
	return newProducerForSpec(t, group, driver.DestinationSpec{Name: destination, Partitions: 1}, driver.ProducerConfig{Effective: &group.effective})
}

func windowConfig(group *groupContext, destination string, ordering driver.Ordering, prefetch int) driver.ConsumerConfig {
	return driver.ConsumerConfig{
		Group: destination, Destinations: []string{destination}, Prefetch: prefetch,
		Ordering: ordering, StartAt: driver.StartEarliest, Effective: &group.effective,
	}
}

func windowConsumer(t *testing.T, group *groupContext, destination string, ordering driver.Ordering, prefetch int) driver.Consumer {
	t.Helper()
	return newConsumerFor(t, group, windowConfig(group, destination, ordering, prefetch))
}

// publishEach publishes one message per body, each with a key of its own.
func publishEach(t *testing.T, group *groupContext, producer driver.Producer, destination string, bodies ...string) {
	t.Helper()
	for _, body := range bodies {
		publishKeyed(t, group, producer, destination, body, body)
	}
}
