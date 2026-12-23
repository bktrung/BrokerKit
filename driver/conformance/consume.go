package conformance

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/bktrung/brokerkit/driver"
)

func runConsume(group *groupContext) {
	group.Check("delivered message preserves portable identity", func(t *testing.T) {
		dest := group.dest("consume.identity")
		producer, consumer := openPair(t, group, dest, 1)
		wantHeaders := []driver.Header{{Key: "x-trace", Value: []byte("trace-1")}, {Key: "x-empty", Value: nil}}
		mustPublishMsgs(t, group, producer, driver.OutboundMessage{
			Destination: dest, Key: []byte("order-42"), Headers: wantHeaders, Body: []byte("body"),
		})
		message := receiveMessage(t, group, consumer)
		if message.Destination != dest {
			t.Fatalf("Destination = %q, want %q", message.Destination, dest)
		}
		if !bytes.Equal(message.Key, []byte("order-42")) || !bytes.Equal(message.Body, []byte("body")) {
			t.Fatalf("message identity = key %q body %q", message.Key, message.Body)
		}
		if len(message.Headers) != len(wantHeaders) {
			t.Fatalf("Headers = %#v, want %d headers", message.Headers, len(wantHeaders))
		}
		if got := headerByKey(t, message.Headers, "x-trace"); !bytes.Equal(got.Value, []byte("trace-1")) {
			t.Fatalf("x-trace = %q, want %q", got.Value, "trace-1")
		}
		if got := headerByKey(t, message.Headers, "x-empty"); len(got.Value) != 0 {
			t.Fatalf("x-empty length = %d, want 0", len(got.Value))
		}
		if message.Settle == nil || message.Ref == (driver.BrokerRef{}) || message.ReceivedAt.IsZero() {
			t.Fatalf("delivery metadata = settle:%v ref:%+v received:%v", message.Settle != nil, message.Ref, message.ReceivedAt)
		}
		ackMessage(t, group, message)
		group.record(BehaviorEvent{ID: "identity", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("delivery count uses minus one when unavailable", func(t *testing.T) {
		dest := group.dest("consume.delivery-count")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublish(t, group, producer, dest)
		message := receiveMessage(t, group, consumer)
		if group.effective.NativeDeliveryCount {
			if message.DeliveryCount < 0 {
				t.Fatalf("DeliveryCount = %d, want a usable count", message.DeliveryCount)
			}
		} else if message.DeliveryCount != -1 {
			t.Fatalf("DeliveryCount = %d, want -1 when unavailable", message.DeliveryCount)
		}
		ackMessage(t, group, message)
		group.record(BehaviorEvent{ID: "delivery-count", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("one consumer receives every configured destination", func(t *testing.T) {
		a, b := group.dest("consume.dest-a"), group.dest("consume.dest-b")
		producerA, producerB := openProducer(t, group, a), openProducer(t, group, b)
		mustPublish(t, group, producerA, a, 'a')
		mustPublish(t, group, producerB, b, 'b')
		consumer := newConsumerFor(t, group, driver.ConsumerConfig{Destinations: []string{a, b}, Prefetch: 2, Effective: &group.effective})
		receiveAndAckDestinations(t, group, consumer, a, b)
		group.record(BehaviorEvent{ID: "multi-destination", Outcome: "ok", FinalDestination: a + "," + b})
	})

	group.Check("prefetch saturates at the subscription budget", func(t *testing.T) {
		a, b := group.dest("consume.prefetch-total-a"), group.dest("consume.prefetch-total-b")
		producerA := newPlacedProducer(t, group, a, driver.ProducerConfig{Effective: &group.effective})
		producerB := newPlacedProducer(t, group, b, driver.ProducerConfig{Effective: &group.effective})
		consumer := newConsumerFor(t, group, driver.ConsumerConfig{
			Destinations: []string{a, b}, Prefetch: 4,
			PerDestination: map[string]int{a: 2, b: 2}, Effective: &group.effective,
		})
		publishPlacedCount(t, group, producerA, a, 4)
		publishPlacedCount(t, group, producerB, b, 4)
		waitFor(t, group, "prefetch total to saturate", func() (bool, string) {
			views := inspectDestinations(t, group, a, b)
			total := views[0].Unsettled + views[1].Unsettled
			return total == 4, fmt.Sprintf("unsettled total=%d; views=%#v", total, views)
		})
		waitForStable(t, group, "prefetch destination shares to stay within bounds", func() (bool, string) {
			views := inspectDestinations(t, group, a, b)
			for _, view := range views {
				if view.Unsettled > 2 {
					return false, fmt.Sprintf("unsettled by destination=%#v", views)
				}
			}
			return true, fmt.Sprintf("unsettled by destination=%#v", views)
		})
		ackAll(t, group, consumer, 8)
		group.record(BehaviorEvent{ID: "prefetch-total", Outcome: "ok", FinalDestination: "consume.prefetch-total"})
	})

	group.Check("prefetch caps admitted deliveries below destination capacity sum", func(t *testing.T) {
		a, b := group.dest("consume.prefetch-cap-a"), group.dest("consume.prefetch-cap-b")
		producerA := newPlacedProducer(t, group, a, driver.ProducerConfig{Effective: &group.effective})
		producerB := newPlacedProducer(t, group, b, driver.ProducerConfig{Effective: &group.effective})
		consumer := newConsumerFor(t, group, driver.ConsumerConfig{
			Destinations: []string{a, b}, Prefetch: 2,
			PerDestination: map[string]int{a: 2, b: 2}, Effective: &group.effective,
		})
		publishPlacedCount(t, group, producerA, a, 4)
		publishPlacedCount(t, group, producerB, b, 4)
		held := []driver.InboundMessage{receiveMessage(t, group, consumer), receiveMessage(t, group, consumer)}
		// Broker transport credit may exceed SDK admission, so only Messages and the
		// settlers held here prove this cap.
		assertNoDelivery(t, group, consumer, "delivery beyond aggregate Prefetch=2")
		for range 6 {
			ackMessage(t, group, held[0])
			held[0], held[1] = held[1], receiveMessage(t, group, consumer)
			assertNoDelivery(t, group, consumer, "delivery beyond aggregate Prefetch=2 after ACK/refill")
		}
		for _, message := range held {
			ackMessage(t, group, message)
		}
		group.record(BehaviorEvent{ID: "prefetch-admission-cap", Outcome: "ok", FinalDestination: a + "," + b})
	})

	group.Check("prefetch applies each destination share", func(t *testing.T) {
		a, b := group.dest("consume.prefetch-share-a"), group.dest("consume.prefetch-share-b")
		producerA := newPlacedProducer(t, group, a, driver.ProducerConfig{Effective: &group.effective})
		producerB := newPlacedProducer(t, group, b, driver.ProducerConfig{Effective: &group.effective})
		consumer := newConsumerFor(t, group, driver.ConsumerConfig{
			Destinations: []string{a, b}, Prefetch: 4,
			PerDestination: map[string]int{a: 1, b: 3}, Effective: &group.effective,
		})
		publishPlacedCount(t, group, producerA, a, 3)
		publishPlacedCount(t, group, producerB, b, 5)
		waitFor(t, group, "prefetch destination shares to saturate", func() (bool, string) {
			views := inspectDestinations(t, group, a, b)
			return views[0].Unsettled == 1 && views[1].Unsettled == 3,
				fmt.Sprintf("unsettled by destination=%d/%d", views[0].Unsettled, views[1].Unsettled)
		})
		ackAll(t, group, consumer, 8)
		group.record(BehaviorEvent{ID: "prefetch-share", Outcome: "ok", FinalDestination: "consume.prefetch-share"})
	})

	group.Check("pause and resume reject mixed held destinations atomically", func(t *testing.T) {
		a, missing := group.dest("consume.pause-atomic-a"), group.dest("consume.pause-atomic-missing")
		producer, consumer := openPair(t, group, a, 1)
		pauser, ok := requirePauser(t, group, consumer)
		if !ok {
			return
		}
		if err := pauser.Pause(a, missing); !errors.Is(err, driver.ErrDestinationMissing) {
			t.Fatalf("Pause(a, missing) error = %v, want ErrDestinationMissing", err)
		}
		mustPublish(t, group, producer, a)
		ackMessage(t, group, receiveMessage(t, group, consumer))
		if err := pauser.Pause(a); err != nil {
			t.Fatalf("Pause(a) error = %v", err)
		}
		mustPublish(t, group, producer, a)
		if err := pauser.Resume(a, missing); !errors.Is(err, driver.ErrDestinationMissing) {
			t.Fatalf("Resume(a, missing) error = %v, want ErrDestinationMissing", err)
		}
		assertNoDelivery(t, group, consumer, "failed mixed Resume to keep destination paused")
		if err := pauser.Resume(a); err != nil {
			t.Fatalf("Resume(a) error = %v", err)
		}
		ackMessage(t, group, receiveMessage(t, group, consumer))
		group.record(BehaviorEvent{ID: "pause-resume-atomic", Outcome: "ok", FinalDestination: a})
	})

	group.Check("pause stops only the requested destination", func(t *testing.T) {
		a, b := group.dest("consume.pause-a"), group.dest("consume.pause-b")
		producerA, producerB := openProducer(t, group, a), openProducer(t, group, b)
		consumer := newConsumerFor(t, group, driver.ConsumerConfig{Destinations: []string{a, b}, Prefetch: 2, Effective: &group.effective})
		pauser, ok := requirePauser(t, group, consumer)
		if !ok {
			return
		}
		if err := pauser.Pause(a); err != nil {
			t.Fatalf("Pause(a) error = %v", err)
		}
		mustPublish(t, group, producerA, a)
		mustPublish(t, group, producerB, b)
		message := receiveMessage(t, group, consumer)
		if message.Destination != b {
			t.Fatalf("received destination = %q, want b while a is paused", message.Destination)
		}
		ackMessage(t, group, message)
		assertNoDelivery(t, group, consumer, "paused destination to remain empty")
		if err := pauser.Resume(a); err != nil {
			t.Fatalf("Resume(a) error = %v", err)
		}
		ackMessage(t, group, receiveMessage(t, group, consumer))
		group.record(BehaviorEvent{ID: "pause-isolated", Outcome: "ok", FinalDestination: a + "," + b})
	})

	group.Check("empty pause stops every destination and resume restarts delivery", func(t *testing.T) {
		a, b := group.dest("consume.pause-all-a"), group.dest("consume.pause-all-b")
		producerA, producerB := openProducer(t, group, a), openProducer(t, group, b)
		consumer := newConsumerFor(t, group, driver.ConsumerConfig{Destinations: []string{a, b}, Prefetch: 2, Effective: &group.effective})
		pauser, ok := requirePauser(t, group, consumer)
		if !ok {
			return
		}
		if err := pauser.Pause(); err != nil {
			t.Fatalf("Pause() error = %v", err)
		}
		mustPublish(t, group, producerA, a)
		mustPublish(t, group, producerB, b)
		assertNoDelivery(t, group, consumer, "empty Pause to stop every destination")
		if err := pauser.Resume(); err != nil {
			t.Fatalf("Resume() error = %v", err)
		}
		receiveAndAckDestinations(t, group, consumer, a, b)
		group.record(BehaviorEvent{ID: "pause-all", Outcome: "ok", FinalDestination: a + "," + b})
	})

	group.Check("repeated pause is idempotent", func(t *testing.T) {
		a, b := group.dest("consume.pause-repeat-a"), group.dest("consume.pause-repeat-b")
		producerA, producerB := openProducer(t, group, a), openProducer(t, group, b)
		consumer := newConsumerFor(t, group, driver.ConsumerConfig{Destinations: []string{a, b}, Prefetch: 2, Effective: &group.effective})
		pauser, ok := requirePauser(t, group, consumer)
		if !ok {
			return
		}
		if err := pauser.Pause(a); err != nil {
			t.Fatalf("first Pause() error = %v", err)
		}
		if err := pauser.Pause(a); err != nil {
			t.Fatalf("second Pause() error = %v", err)
		}
		mustPublish(t, group, producerA, a)
		mustPublish(t, group, producerB, b)
		message := receiveMessage(t, group, consumer)
		if message.Destination != b {
			t.Fatalf("repeated Pause() allowed delivery of %q", message.Destination)
		}
		ackMessage(t, group, message)
		assertNoDelivery(t, group, consumer, "repeatedly paused destination to remain empty")
		if err := pauser.Resume(a); err != nil {
			t.Fatalf("Resume() error = %v", err)
		}
		ackMessage(t, group, receiveMessage(t, group, consumer))
		group.record(BehaviorEvent{ID: "pause-idempotent", Outcome: "ok", FinalDestination: a + "," + b})
	})

	group.Check("resume delivers every message that arrived while paused", func(t *testing.T) {
		dest := group.dest("consume.resume")
		producer, consumer := openPair(t, group, dest, 3)
		pauser, ok := requirePauser(t, group, consumer)
		if !ok {
			return
		}
		if err := pauser.Pause(dest); err != nil {
			t.Fatalf("Pause() error = %v", err)
		}
		publishCount(t, group, producer, dest, 3)
		if err := pauser.Resume(dest); err != nil {
			t.Fatalf("Resume() error = %v", err)
		}
		ackAll(t, group, consumer, 3)
		if got := inspectDestination(t, group, dest).Ready; got != 0 {
			t.Fatalf("Ready after resume = %d, want 0", got)
		}
		group.record(BehaviorEvent{ID: "resume-lossless", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("paused destination stays within its prefetch share", func(t *testing.T) {
		dest := group.dest("consume.pause-bound")
		producer := newPlacedProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		consumer := openConsumer(t, group, dest, 2)
		pauser, ok := requirePauser(t, group, consumer)
		if !ok {
			return
		}
		publishPlacedCount(t, group, producer, dest, 2)
		first, second := receiveMessage(t, group, consumer), receiveMessage(t, group, consumer)
		waitForView(t, group, "prefetch saturation before pause", dest, func(v BrokerView) bool { return v.Unsettled == 2 })
		if err := pauser.Pause(dest); err != nil {
			t.Fatalf("Pause() error = %v", err)
		}
		publishCount(t, group, producer, dest, 5)
		waitForStable(t, group, "paused unsettled to stay within prefetch share", func() (bool, string) {
			view := inspectDestination(t, group, dest)
			return view.Unsettled <= 2, fmt.Sprintf("unsettled=%d", view.Unsettled)
		})
		ackMessage(t, group, first)
		ackMessage(t, group, second)
		group.record(BehaviorEvent{ID: "pause-bound", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("errors remains open across lifecycle controls", func(t *testing.T) {
		dest := group.dest("consume.errors")
		_, consumer := openPair(t, group, dest, 1)
		assertErrorsOpen(t, consumer, "Errors() was closed before Stop")
		if pauser, ok := consumer.(driver.Pauser); ok {
			if err := pauser.Pause(dest); err != nil {
				t.Fatalf("Pause() error = %v", err)
			}
			if err := pauser.Resume(dest); err != nil {
				t.Fatalf("Resume() error = %v", err)
			}
		}
		if err := consumer.Drain(group.ctx); err != nil {
			t.Fatalf("Drain() error = %v", err)
		}
		assertErrorsOpen(t, consumer, "Errors() was closed after lifecycle controls")
		group.record(BehaviorEvent{ID: "errors-open", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("StartEarliest includes retained messages for a new group", func(t *testing.T) {
		dest := group.dest("consume.earliest")
		groupName := "consume-earliest-new-" + group.runID + "-" + group.profile.String()
		purgeAndCleanupTopologyDestinations(t, group.optionalMaintenance(), group.ctx, dest)
		mustPublish(t, group, openProducer(t, group, dest), dest, []byte("retained")...)
		consumer := newConsumerFor(t, group, driver.ConsumerConfig{
			Group: groupName, Destinations: []string{dest}, Prefetch: 1,
			StartAt: driver.StartEarliest, Effective: &group.effective,
		})
		ackMessage(t, group, receiveBody(t, group, consumer, "retained"))
		group.record(BehaviorEvent{ID: "start-earliest", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("StartAt does not reposition an existing group", func(t *testing.T) {
		dest := group.dest("consume.existing-group")
		groupName := "consume-existing-" + group.runID + "-" + group.profile.String()
		purgeAndCleanupTopologyDestinations(t, group.optionalMaintenance(), group.ctx, dest)
		producer := openProducer(t, group, dest)
		mustPublish(t, group, producer, dest, []byte("first")...)
		firstConsumer := newConsumerFor(t, group, driver.ConsumerConfig{
			Group: groupName, Destinations: []string{dest}, Prefetch: 1,
			StartAt: driver.StartEarliest, Effective: &group.effective,
		})
		ackMessage(t, group, receiveMessage(t, group, firstConsumer))
		if err := firstConsumer.Stop(group.ctx); err != nil {
			t.Fatalf("Stop(first consumer) error = %v", err)
		}
		mustPublish(t, group, producer, dest, []byte("second")...)
		secondConsumer := newConsumerFor(t, group, driver.ConsumerConfig{
			Group: groupName, Destinations: []string{dest}, Prefetch: 1,
			StartAt: driver.StartEarliest, Effective: &group.effective,
		})
		ackMessage(t, group, receiveBody(t, group, secondConsumer, "second"))
		group.record(BehaviorEvent{ID: "start-existing", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("two groups on one destination each receive every message", func(t *testing.T) {
		if group.effective.Fanout != driver.FanoutAtConsume {
			group.Skip(t, "two groups on one destination each receive every message", "groups on one destination compete under publish fanout; independent groups are a consume-fanout obligation")
			return
		}
		dest := group.dest("consume.two-groups")
		groupName := "consume-two-groups-" + group.runID + "-" + group.profile.String()
		purgeAndCleanupTopologyDestinations(t, group.optionalMaintenance(), group.ctx, dest)
		producer := newPlacedProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		consumers := []driver.Consumer{
			newConsumerFor(t, group, driver.ConsumerConfig{Group: groupName + "-a", Destinations: []string{dest}, Prefetch: 2, StartAt: driver.StartEarliest, Effective: &group.effective}),
			newConsumerFor(t, group, driver.ConsumerConfig{Group: groupName + "-b", Destinations: []string{dest}, Prefetch: 2, StartAt: driver.StartEarliest, Effective: &group.effective}),
		}
		mustPublishMsgs(t, group, producer,
			driver.OutboundMessage{Destination: dest, Key: []byte(placementKey(0)), Body: []byte("shared")},
			driver.OutboundMessage{Destination: dest, Key: []byte(placementKey(1)), Body: []byte("keyed")},
		)
		// Settle nothing until every group has received every body. Settling releases a
		// group's claim on the key, and a driver that keeps one claim per key instead of
		// one per group reaches the other group only after that release.
		var held []driver.InboundMessage
		for _, consumer := range consumers {
			held = append(held, receiveEveryBody(t, group, consumer, []string{"shared", "keyed"})...)
		}
		for _, message := range held {
			ackMessage(t, group, message)
		}
		group.record(BehaviorEvent{ID: "two-groups", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("a detached group receives a message acked while it was away", func(t *testing.T) {
		if group.effective.Fanout != driver.FanoutAtConsume {
			group.Skip(t, "a detached group receives a message acked while it was away", "groups on one destination compete under publish fanout; independent groups are a consume-fanout obligation")
			return
		}
		dest := group.dest("consume.detached-group")
		groupName := "consume-detached-group-" + group.runID + "-" + group.profile.String()
		purgeAndCleanupTopologyDestinations(t, group.optionalMaintenance(), group.ctx, dest)
		producer := openProducer(t, group, dest)
		attached := newConsumerFor(t, group, driver.ConsumerConfig{Group: groupName + "-a", Destinations: []string{dest}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: &group.effective})
		away := newConsumerFor(t, group, driver.ConsumerConfig{Group: groupName + "-b", Destinations: []string{dest}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: &group.effective})
		if err := away.Stop(group.ctx); err != nil {
			t.Fatalf("Stop(away consumer) error = %v", err)
		}
		mustPublish(t, group, producer, dest, []byte("while-away")...)
		ackMessage(t, group, receiveMessage(t, group, attached))
		returned := newConsumerFor(t, group, driver.ConsumerConfig{Group: groupName + "-b", Destinations: []string{dest}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: &group.effective})
		ackMessage(t, group, receiveBody(t, group, returned, "while-away"))
		group.record(BehaviorEvent{ID: "detached-group", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("zero-value consumer configuration delivers", func(t *testing.T) {
		dest := group.dest("consume.zero")
		mustPublish(t, group, openProducer(t, group, dest), dest, []byte("default")...)
		consumer := newConsumerFor(t, group, driver.ConsumerConfig{Destinations: []string{dest}})
		ackMessage(t, group, receiveBody(t, group, consumer, "default"))
		group.record(BehaviorEvent{ID: "zero-value", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("canceled consumer creation returns context cancellation", func(t *testing.T) {
		dest := group.dest("consume.cancel-create")
		producer := openProducer(t, group, dest)
		ctx, cancel := context.WithCancel(group.ctx)
		cancel()
		_, err := group.conn.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{dest}})
		assertCancelled(t, "Consumer", err)
		publishCount(t, group, producer, dest, 3)
		ackAll(t, group, openConsumer(t, group, dest, 1), 3)
		group.record(BehaviorEvent{ID: "cancel-consumer", Outcome: "cancelled", FinalDestination: dest})
	})

	group.Check("canceled Drain returns without changing consumer state", func(t *testing.T) {
		checkCanceledControl(t, group, group.dest("consume.cancel-drain"), "cancel-drain", "Drain", func(ctx context.Context, c driver.Consumer) error { return c.Drain(ctx) })
	})

	group.Check("canceled Lag returns context cancellation", func(t *testing.T) {
		dest := group.dest("consume.cancel-lag")
		_, consumer := openPair(t, group, dest, 1)
		ctx, cancel := context.WithCancel(group.ctx)
		cancel()
		_, err := consumer.Lag(ctx)
		assertCancelled(t, "Lag", err)
		group.record(BehaviorEvent{ID: "cancel-lag", Outcome: "cancelled", FinalDestination: dest})
	})

	group.Check("canceled Stop returns context cancellation", func(t *testing.T) {
		checkCanceledControl(t, group, group.dest("consume.cancel-stop"), "cancel-stop", "Stop", func(ctx context.Context, c driver.Consumer) error { return c.Stop(ctx) })
	})

	group.Check("canceled Release returns transient and leaves consumer usable", func(t *testing.T) {
		checkCanceledControl(t, group, group.dest("consume.cancel-release"), "cancel-release", "Release", func(ctx context.Context, c driver.Consumer) error { return c.Release(ctx) })
	})
}

func checkCanceledControl(t *testing.T, group *groupContext, dest, eventID, op string, call func(context.Context, driver.Consumer) error) {
	t.Helper()
	producer, consumer := openPair(t, group, dest, 1)
	ctx, cancel := context.WithCancel(group.ctx)
	cancel()
	assertCancelled(t, op, call(ctx, consumer))
	mustPublish(t, group, producer, dest, []byte("after-cancel")...)
	ackMessage(t, group, receiveBody(t, group, consumer, "after-cancel"))
	group.record(BehaviorEvent{ID: eventID, Outcome: "cancelled", FinalDestination: dest})
}

func receiveAndAckDestinations(t *testing.T, group *groupContext, consumer driver.Consumer, want ...string) {
	t.Helper()
	seen := make(map[string]bool, len(want))
	for range want {
		message := receiveMessage(t, group, consumer)
		seen[message.Destination] = true
		ackMessage(t, group, message)
	}
	for _, dest := range want {
		if !seen[dest] {
			t.Fatalf("destinations received = %v, want %v", seen, want)
		}
	}
}

func assertErrorsOpen(t *testing.T, consumer driver.Consumer, msg string) {
	t.Helper()
	select {
	case _, ok := <-consumer.Errors():
		if !ok {
			t.Fatal(msg)
		}
	default:
	}
}

// receiveEveryBody receives until every wanted body has arrived and returns each
// delivery unsettled. Delivery is at-least-once, so it accepts repeats. The caller
// settles, because settling here would release a key claim that the other group's
// delivery must not depend on.
func receiveEveryBody(t *testing.T, group *groupContext, consumer driver.Consumer, wanted []string) []driver.InboundMessage {
	t.Helper()
	remaining := make(map[string]bool, len(wanted))
	for _, body := range wanted {
		remaining[body] = true
	}
	var received []driver.InboundMessage
	for len(remaining) > 0 {
		message := receiveMessage(t, group, consumer)
		received = append(received, message)
		delete(remaining, string(message.Body))
	}
	return received
}

func publishCount(t *testing.T, group *groupContext, producer driver.Producer, destination string, count int) {
	t.Helper()
	messages := make([]driver.OutboundMessage, count)
	for i := range messages {
		messages[i] = driver.OutboundMessage{Destination: destination, Body: fmt.Appendf(nil, "%s-%d", destination, i)}
	}
	mustPublishMsgs(t, group, producer, messages...)
}

// placementPartitions is the partition count for checks that need several records of
// one destination unsettled at once. A driver that admits one delivery per partition
// can hold n records only when they lie on n partitions.
const placementPartitions = 4

// placementKey returns the key of the index-th placed record. A batch without keys may
// all go to one partition, so records that must lie apart need distinct keys that also
// hash apart. The murmur2 hash Kafka clients use by default puts key-0 to key-3 on
// four different partitions of four, the first three on three of three, and the first
// two on two of two. Check that again before changing the key format.
func placementKey(index int) string {
	return fmt.Sprintf("key-%d", index%placementPartitions)
}

// newPlacedProducer declares destination with placementPartitions partitions, then
// returns a producer for it. Call it before anything else creates the destination: a
// later declaration does not change the partition count of an existing one.
func newPlacedProducer(t *testing.T, group *groupContext, destination string, config driver.ProducerConfig) driver.Producer {
	t.Helper()
	warmTopology(t, group, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: destination, Partitions: placementPartitions}},
		Effective:    group.effective,
	})
	return newProducer(t, group, destination, config)
}

// publishPlacedCount is publishCount with keys that spread the records over the
// partitions newPlacedProducer declared.
func publishPlacedCount(t *testing.T, group *groupContext, producer driver.Producer, destination string, count int) {
	t.Helper()
	messages := make([]driver.OutboundMessage, count)
	for i := range messages {
		messages[i] = driver.OutboundMessage{
			Destination: destination,
			Key:         []byte(placementKey(i)),
			Body:        fmt.Appendf(nil, "%s-%d", destination, i),
		}
	}
	mustPublishMsgs(t, group, producer, messages...)
}

func inspectDestinations(t *testing.T, group *groupContext, destinations ...string) []BrokerView {
	t.Helper()
	views := make([]BrokerView, 0, len(destinations))
	for _, destination := range destinations {
		views = append(views, inspectDestination(t, group, destination))
	}
	return views
}

func ackAll(t *testing.T, group *groupContext, consumer driver.Consumer, count int) {
	t.Helper()
	for range count {
		ackMessage(t, group, receiveMessage(t, group, consumer))
	}
}
