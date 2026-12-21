package conformance

import (
	"fmt"
	"testing"

	"github.com/bktrung/brokerkit/driver"
)

func init() { registerGroup("ordering", runOrdering) }

// runOrdering checks per-key receipt order, capping unsettled counts via
// deliveryCeiling when the driver is partition-bound and key-ordered.
func runOrdering(group *groupContext) {
	group.Check("initial same-key prefetch retains receipt order", func(t *testing.T) {
		const dest = "ordering.initial"
		producer := openProducer(t, group, dest)
		consumer := orderingConsumer(t, group, dest, 3, false)
		publishKeyed(t, group, producer, dest, "k", "one", "two", "three")
		outstanding := deliveryCeiling(group.factoryCapabilities, 1, 3)
		waitForSaturation(t, group, dest, outstanding, 3-outstanding)
		assertOrderedBodies(t, group, consumer, outstanding, "one", "two", "three")
		addOrderingEvent(group, "ordering-initial", "one,two,three", dest)
	})

	group.Check("same-key receipt order survives irregular prefetch refills", func(t *testing.T) {
		const dest = "ordering.refill"
		producer := openProducer(t, group, dest)
		consumer := orderingConsumer(t, group, dest, 3, false)
		bodies := []string{"one", "two", "three", "four", "five", "six"}
		publishKeyed(t, group, producer, dest, "k", bodies...)
		outstanding := deliveryCeiling(group.factoryCapabilities, 1, 3)
		waitForSaturation(t, group, dest, outstanding, len(bodies)-outstanding)
		first := receiveMessages(t, group, consumer, outstanding)
		// Settle the newest delivery first to exercise irregular refill ordering.
		ackMessage(t, group, first[len(first)-1])
		settleMessages(t, group, first[:len(first)-1])
		remaining := receiveMessagesWithin(t, group, consumer, len(bodies)-outstanding, outstanding)
		assertBodies(t, remaining, bodies[outstanding:]...)
		addOrderingEvent(group, "ordering-refill", "one,two,three,four,five,six", dest)
	})

	group.Check("independent keys retain independent receipt sequences", func(t *testing.T) {
		const dest = "ordering.keys"
		producer := openProducer(t, group, dest)
		consumer := orderingConsumer(t, group, dest, 4, false)
		publishKeyed(t, group, producer, dest, "a", "a1", "a2")
		publishKeyed(t, group, producer, dest, "b", "b1", "b2")
		outstanding := deliveryCeiling(group.factoryCapabilities, 2, 4)
		messages := receiveMessagesWithin(t, group, consumer, 4, outstanding)
		sequences := map[string][]string{}
		for _, message := range messages {
			sequences[string(message.Key)] = append(sequences[string(message.Key)], string(message.Body))
		}
		if fmt.Sprint(sequences["a"]) != "[a1 a2]" || fmt.Sprint(sequences["b"]) != "[b1 b2]" {
			t.Fatalf("per-key sequences=%v", sequences)
		}
		addOrderingEvent(group, "ordering-keys", "per-key", dest)
	})

	group.Check("distinct keys progress while another key is unsettled", func(t *testing.T) {
		const dest = "ordering.progress"
		producer := openProducer(t, group, dest)
		consumer := orderingConsumer(t, group, dest, 2, false)
		publishKeyed(t, group, producer, dest, "held", "held")
		held := receiveMessage(t, group, consumer)
		publishKeyed(t, group, producer, dest, "free", "free")
		free := receiveMessage(t, group, consumer)
		if string(free.Key) != "free" || string(free.Body) != "free" {
			t.Fatalf("distinct key did not progress: key=%q body=%q", free.Key, free.Body)
		}
		ackMessage(t, group, free)
		ackMessage(t, group, held)
		addOrderingEvent(group, "ordering-progress", "independent", dest)
	})

	group.Check("requeued key returns before an undelivered successor", func(t *testing.T) {
		const dest = "ordering.requeue"
		producer := openProducer(t, group, dest)
		consumer := orderingConsumer(t, group, dest, 1, false)
		publishKeyed(t, group, producer, dest, "k", "one", "two")
		mustNack(t, group, receiveMessage(t, group, consumer), driver.NackOptions{Requeue: true})
		ackMessage(t, group, receiveBody(t, group, consumer, "one"))
		ackMessage(t, group, receiveBody(t, group, consumer, "two"))
		addOrderingEvent(group, "ordering-requeue", "one,two", dest)
	})

	group.Check("nil-key messages deliver exactly once", func(t *testing.T) {
		const dest = "ordering.nil"
		producer := openProducer(t, group, dest)
		consumer := orderingConsumer(t, group, dest, 1, false)
		mustPublish(t, group, producer, dest, []byte("nil")...)
		message := receiveMessage(t, group, consumer)
		if message.Key != nil || string(message.Body) != "nil" {
			t.Fatalf("nil-key message=%+v", message)
		}
		ackMessage(t, group, message)
		waitForStable(t, group, "nil-key message to remain delivered once", func() (bool, string) {
			view := inspectDestination(t, group, dest)
			return view.Ready == 0 && view.Unsettled == 0, fmt.Sprintf("view=%+v", view)
		})
		addOrderingEvent(group, "ordering-nil", "delivered", dest)
	})

	group.Check("exclusive ordering request creates a usable consumer", func(t *testing.T) {
		const dest = "ordering.exclusive"
		producer := openProducer(t, group, dest)
		consumer := orderingConsumer(t, group, dest, 2, true)
		publishKeyed(t, group, producer, dest, "k", "one", "two")
		outstanding := deliveryCeiling(group.factoryCapabilities, 1, 2)
		assertOrderedBodies(t, group, consumer, outstanding, "one", "two")
		addOrderingEvent(group, "ordering-exclusive", "usable", dest)
	})

	group.Check("zero-value producer configuration preserves ordered receipt", func(t *testing.T) {
		const dest = "ordering.zero"
		producer := newProducer(t, group, profileDestination(group, dest), driver.ProducerConfig{})
		consumer := orderingConsumer(t, group, dest, 1, true)
		publishKeyed(t, group, producer, dest, "k", "one", "two")
		assertOrderedBodies(t, group, consumer, 1, "one", "two")
		addOrderingEvent(group, "ordering-zero", "one,two", dest)
	})
}

func orderingConsumer(t *testing.T, group *groupContext, destination string, prefetch int, exclusive bool) driver.Consumer {
	t.Helper()
	warmTopology(t, group, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: destination}}, Effective: group.effective})
	return newConsumerFor(t, group, driver.ConsumerConfig{
		Destinations: []string{destination}, Prefetch: prefetch, Exclusive: exclusive, Effective: &group.effective,
	})
}

func publishKeyed(t *testing.T, group *groupContext, producer driver.Producer, destination, key string, bodies ...string) {
	t.Helper()
	for _, body := range bodies {
		mustPublishMsgs(t, group, producer, driver.OutboundMessage{Destination: destination, Key: []byte(key), Body: []byte(body)})
	}
}

func receiveMessages(t *testing.T, group *groupContext, consumer driver.Consumer, count int) []driver.InboundMessage {
	t.Helper()
	messages := make([]driver.InboundMessage, 0, count)
	for range count {
		messages = append(messages, receiveMessage(t, group, consumer))
	}
	return messages
}

func assertOrderedBodies(t *testing.T, group *groupContext, consumer driver.Consumer, ceiling int, want ...string) {
	t.Helper()
	assertBodies(t, receiveMessagesWithin(t, group, consumer, len(want), ceiling), want...)
}

func receiveMessagesWithin(t *testing.T, group *groupContext, consumer driver.Consumer, count, ceiling int) []driver.InboundMessage {
	t.Helper()
	messages := make([]driver.InboundMessage, 0, count)
	held := make([]driver.InboundMessage, 0, ceiling)
	for range count {
		message := receiveMessage(t, group, consumer)
		messages = append(messages, message)
		held = append(held, message)
		if len(held) == ceiling {
			settleMessages(t, group, held)
			held = held[:0]
		}
	}
	settleMessages(t, group, held)
	return messages
}

func settleMessages(t *testing.T, group *groupContext, messages []driver.InboundMessage) {
	t.Helper()
	for _, message := range messages {
		ackMessage(t, group, message)
	}
}

func assertBodies(t *testing.T, messages []driver.InboundMessage, want ...string) {
	t.Helper()
	if len(messages) != len(want) {
		t.Fatalf("received %d messages, want %d", len(messages), len(want))
	}
	for i, message := range messages {
		if string(message.Body) != want[i] {
			t.Fatalf("message %d body=%q want=%q", i, message.Body, want[i])
		}
	}
}

func waitForSaturation(t *testing.T, group *groupContext, destination string, unsettled, ready int) {
	t.Helper()
	waitForView(t, group, "ordered prefetch saturation", destination, func(v BrokerView) bool {
		return v.Unsettled == int64(unsettled) && v.Ready == int64(ready)
	})
}

func addOrderingEvent(group *groupContext, id, outcome, destination string) {
	group.vector.add(BehaviorEvent{ID: id, Outcome: outcome, FinalDestination: destination})
}
