package conformance

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

const (
	deferredDelay          = 500 * time.Millisecond
	deferredMargin         = 500 * time.Millisecond
	deferredLateBound      = deferredDelay*2/5 + deferredMargin
	publishOrderCount      = 20
	publishOrderName       = "deferred.publish-order"
	publishOrderPartitions = 1
)

func init() { registerGroup("deferred", runDeferred) }

func deferredDestinations(group *groupContext) []driver.DestinationSpec {
	destinations := []driver.DestinationSpec{
		{Name: "deferred.bounded-late", Delay: deferredDelay},
		{Name: publishOrderName, Partitions: publishOrderPartitions, Delay: deferredDelay},
		{Name: "deferred.destination-delay", Delay: deferredDelay},
		{Name: "deferred.destination-delay.control"},
		{Name: "deferred.zero"},
		{Name: "deferred.auxiliary", Delay: deferredDelay},
		{Name: "deferred.auxiliary.control"},
		{Name: "deferred.ready", Delay: deferredDelay},
		{Name: "deferred.ready.control"},
		{Name: "deferred.release", Delay: deferredDelay},
		{Name: "deferred.release.control"},
	}
	if group.deadline != nil {
		destinations = append(destinations,
			driver.DestinationSpec{Name: "deferred.deadline", Delay: deferredDelay},
			driver.DestinationSpec{Name: "deferred.deadline.control"},
		)
	}
	return destinations
}

func scopeDelays(group *groupContext, delays map[string]time.Duration) map[string]time.Duration {
	if len(delays) == 0 {
		return nil
	}
	scoped := make(map[string]time.Duration, len(delays))
	for destination, delay := range delays {
		if delay > 0 {
			scoped[profileDestination(group, destination)] = delay
		}
	}
	if len(scoped) == 0 {
		return nil
	}
	return scoped
}

func warmDeferredTopology(group *groupContext) {
	warmTopology(group.t, group, driver.TopologySpec{
		Destinations: deferredDestinations(group),
		Effective:    group.effective,
	})
}

func runDeferred(group *groupContext) {
	warmDeferredTopology(group)

	group.Check("deferred delivery is bounded in lateness", func(t *testing.T) {
		const name = "deferred.bounded-late"
		producer := newDeferredProducer(t, group, profileDestination(group, name), deferredDelay)
		consumer := deferredConsumer(t, group, []string{name}, map[string]time.Duration{name: deferredDelay}, 1)
		earliestDue := deferredNow(group).Add(deferredDelay)
		mustPublish(t, group, producer, name, []byte("bounded")...)
		latestDue := deferredNow(group).Add(deferredDelay)
		latestDelivery := latestDue.Add(deferredLateBound)
		advanceDeferredTo(group, latestDue.Add(deferredLateBound/2))
		message := receiveBefore(t, group, consumer, latestDelivery, "bounded deferred delivery")
		if message.ReceivedAt.Before(earliestDue) || message.ReceivedAt.After(latestDelivery) {
			t.Fatalf("ReceivedAt=%s, want between %s and %s", message.ReceivedAt, earliestDue, latestDelivery)
		}
		ackMessage(t, group, message)
		group.vector.add(BehaviorEvent{ID: "deferred-bounded-late", Outcome: "bounded", FinalDestination: name})
	})

	group.Check("destination delay delivers a destination's messages in publish order", func(t *testing.T) {
		const name = publishOrderName
		producer := newDeferredProducerFor(t, group, driver.DestinationSpec{
			Name: profileDestination(group, name), Partitions: publishOrderPartitions, Delay: deferredDelay,
		})
		consumer := deferredConsumer(t, group, []string{name}, map[string]time.Duration{name: deferredDelay}, publishOrderCount)
		for i := range publishOrderCount {
			mustPublish(t, group, producer, name, fmt.Appendf(nil, "order-%02d", i)...)
		}
		// Anchor release and deadline after the publish loop so wall time spent
		// publishing doesn't shrink the delivery bound.
		advanceDeferredTo(group, deferredNow(group).Add(deferredDelay))
		deadline := deferredNow(group).Add(deferredDelay + deferredLateBound)
		for i := range publishOrderCount {
			message := receiveBefore(t, group, consumer, deadline, "publish-order delivery")
			if want := fmt.Sprintf("order-%02d", i); string(message.Body) != want {
				t.Fatalf("delivery %d is body %q, want %q: a destination's messages were not delivered in publish order", i, message.Body, want)
			}
			ackMessage(t, group, message)
		}
		group.vector.add(BehaviorEvent{ID: "deferred-publish-order", Outcome: "in-order", FinalDestination: name})
	})

	group.Check("destination delay holds a message until it is due", func(t *testing.T) {
		const name, control = "deferred.destination-delay", "deferred.destination-delay.control"
		producer := newDeferredProducer(t, group, profileDestination(group, name), deferredDelay)
		controlProducer := openProducer(t, group, control)
		consumer := deferredConsumer(t, group, []string{name, control}, map[string]time.Duration{name: deferredDelay}, 2)
		publishedAt := deferredNow(group)
		mustPublish(t, group, producer, name, []byte("destination-delay")...)
		mustPublish(t, group, controlProducer, control, []byte("control")...)
		controlMessage := receiveMessage(t, group, consumer)
		if controlMessage.Destination != control {
			t.Fatalf("first delivery destination=%q, want control %q", controlMessage.Destination, control)
		}
		ackMessage(t, group, controlMessage)
		due := publishedAt.Add(deferredDelay)
		assertNoDeliveryBefore(t, group, consumer, due, "message before its destination delay")
		advanceDeferredTo(group, due)
		message := receiveBefore(t, group, consumer, due.Add(deferredLateBound), "destination-delay delivery")
		if message.ReceivedAt.Before(due) {
			t.Fatalf("ReceivedAt=%s, want at or after %s", message.ReceivedAt, due)
		}
		ackMessage(t, group, message)
		group.vector.add(BehaviorEvent{ID: "deferred-destination-delay", Outcome: "nominal-delay", FinalDestination: name})
	})

	group.Check("zero destination delay delivers immediately", func(t *testing.T) {
		const name = "deferred.zero"
		producer := openProducer(t, group, name)
		consumer := deferredConsumer(t, group, []string{name}, nil, 1)
		publishedAt := deferredNow(group)
		mustPublish(t, group, producer, name, []byte("zero")...)
		message := receiveBefore(t, group, consumer, realNow().Add(waitTimeout), "zero-value delivery")
		if string(message.Body) != "zero" {
			t.Fatalf("body=%q, want zero", message.Body)
		}
		if message.ReceivedAt.After(publishedAt.Add(deferredMargin)) {
			t.Fatalf("zero-value delivery at %s, want no later than %s", message.ReceivedAt, publishedAt.Add(deferredMargin))
		}
		ackMessage(t, group, message)
		group.vector.add(BehaviorEvent{ID: "deferred-zero", Outcome: "immediate", FinalDestination: name})
	})

	group.Check("Auxiliary counts not-yet-due messages separately", func(t *testing.T) {
		checkDeferredCountView(t, group, "deferred.auxiliary", "deferred-auxiliary", "counted", "deferred Auxiliary and Ready counts", func(v BrokerView) bool {
			return v.Auxiliary == 1
		})
	})

	group.Check("Ready excludes Auxiliary messages and preserves total depth", func(t *testing.T) {
		checkDeferredCountView(t, group, "deferred.ready", "deferred-ready", "excludes-auxiliary", "deferred Ready excludes Auxiliary", func(v BrokerView) bool {
			return v.Ready == 0 && v.Ready+v.Auxiliary == 1
		})
	})

	group.Check("Auxiliary messages become Ready at their due time", func(t *testing.T) {
		const name, control = "deferred.release", "deferred.release.control"
		producer := newDeferredProducer(t, group, profileDestination(group, name), deferredDelay)
		controlProducer := openProducer(t, group, control)
		due := deferredNow(group).Add(deferredDelay)
		mustPublish(t, group, producer, name, []byte("release")...)
		mustPublish(t, group, controlProducer, control)
		if controlView := inspectDestination(t, group, control); controlView.Ready != 1 {
			t.Fatalf("control view=%+v, want one ready message", controlView)
		}
		if initial := inspectDestination(t, group, name); initial.Ready != 0 || initial.Auxiliary != 1 {
			t.Fatalf("initial deferred view=%+v, want ready=0 auxiliary=1", initial)
		}
		advanceDeferredTo(group, due)
		waitForView(t, group, "deferred message to become ready", name, func(v BrokerView) bool {
			return v.Ready == 1 && v.Auxiliary == 0 && v.Ready+v.Auxiliary == 1
		})
		group.vector.add(BehaviorEvent{ID: "deferred-release", Outcome: "ready", FinalDestination: name})
	})

	group.Check("parked delivery does not consume an ack deadline", func(t *testing.T) {
		if group.deadline == nil {
			group.Skip(t, "parked delivery does not consume an ack deadline", "deadline fixture is not configured")
			return
		}
		const name, control = "deferred.deadline", "deferred.deadline.control"
		producer := newDeferredProducer(t, group, profileDestination(group, name), deferredDelay)
		controlProducer := openProducer(t, group, control)
		cfg, logical := profileConsumerConfig(group, driver.ConsumerConfig{
			Destinations: []string{name, control}, Prefetch: 2,
			Delays:    scopeDelays(group, map[string]time.Duration{name: deferredDelay}),
			Effective: &group.effective,
		})
		rawConsumer, err := group.deadline.Consumer(group.ctx, 10*time.Millisecond, cfg)
		if err != nil {
			t.Fatal(err)
		}
		consumer := newProfileConsumer(group, rawConsumer, logical)
		t.Cleanup(func() {
			if err := consumer.Stop(group.ctx); err != nil {
				t.Errorf("stop deadline consumer: %v", err)
			}
		})
		mustPublish(t, group, controlProducer, control, []byte("control")...)
		controlMessage := receiveMessage(t, group, consumer)
		if controlMessage.Destination != control {
			t.Fatalf("control delivery destination=%q, want %q", controlMessage.Destination, control)
		}
		group.deadline.Advance(20 * time.Millisecond)
		redelivery := receiveMessage(t, group, consumer)
		if redelivery.Destination != control || string(redelivery.Body) != "control" {
			t.Fatalf("redelivery=%+v, want control message", redelivery)
		}
		if group.effective.NativeDeliveryCount && redelivery.DeliveryCount <= controlMessage.DeliveryCount {
			t.Fatalf("control redelivery count=%d, first=%d", redelivery.DeliveryCount, controlMessage.DeliveryCount)
		}
		ackMessage(t, group, redelivery)
		due := deferredNow(group).Add(deferredDelay)
		mustPublish(t, group, producer, name, []byte("parked")...)
		assertNoDeliveryBefore(t, group, consumer, due, "parked message during ack deadline")
		advanceDeferredTo(group, due)
		message := receiveBefore(t, group, consumer, due.Add(deferredLateBound), "parked delivery after due time")
		if message.Destination != name || message.ReceivedAt.Before(due) {
			t.Fatalf("delivery=%+v, want destination %q at or after %s", message, name, due)
		}
		if group.effective.NativeDeliveryCount && message.DeliveryCount != 0 {
			t.Fatalf("parked delivery count=%d, want zero redeliveries for one delivery", message.DeliveryCount)
		}
		ackMessage(t, group, message)
		assertNoDelivery(t, group, consumer, "parked message redelivered after ack deadline")
		group.vector.add(BehaviorEvent{ID: "deferred-deadline", Outcome: "not-consumed", FinalDestination: name})
	})
}

func checkDeferredCountView(t *testing.T, group *groupContext, name, eventID, outcome, what string, pred func(BrokerView) bool) {
	t.Helper()
	control := name + ".control"
	mustPublish(t, group, newDeferredProducer(t, group, profileDestination(group, name), deferredDelay), name)
	mustPublish(t, group, openProducer(t, group, control), control)
	waitFor(t, group, what, func() (bool, string) {
		view := inspectDestination(t, group, name)
		controlView := inspectDestination(t, group, control)
		return pred(view) && controlView.Ready == 1, fmt.Sprintf("deferred=%+v control=%+v", view, controlView)
	})
	group.vector.add(BehaviorEvent{ID: eventID, Outcome: outcome, FinalDestination: name})
}

func newDeferredProducer(t *testing.T, group *groupContext, destination string, delay time.Duration) driver.Producer {
	t.Helper()
	return newDeferredProducerFor(t, group, driver.DestinationSpec{Name: destination, Delay: delay})
}

func newDeferredProducerFor(t *testing.T, group *groupContext, spec driver.DestinationSpec) driver.Producer {
	t.Helper()
	return newProducerForSpec(t, group, spec, driver.ProducerConfig{Effective: &group.effective})
}

func deferredConsumer(t *testing.T, group *groupContext, destinations []string, delays map[string]time.Duration, prefetch int) driver.Consumer {
	t.Helper()
	return newConsumerFor(t, group, driver.ConsumerConfig{
		Destinations: destinations, Prefetch: prefetch,
		Delays: scopeDelays(group, delays), Effective: &group.effective,
	})
}

func deferredNow(group *groupContext) time.Time {
	if group.deadline != nil {
		return group.deadline.Now()
	}
	return realNow()
}

func realNow() time.Time { return time.Now() }

func advanceDeferredTo(group *groupContext, target time.Time) {
	if group.deadline == nil {
		return
	}
	if delta := target.Sub(group.deadline.Now()); delta > 0 {
		group.deadline.Advance(delta)
	}
}

func assertNoDeliveryBefore(t *testing.T, group *groupContext, consumer driver.Consumer, due time.Time, what string) {
	t.Helper()
	window := min(stabilityWindow, due.Sub(deferredNow(group)))
	if window <= 0 {
		return
	}
	assertNoDeliveryFor(t, group, consumer, window, what)
}

func receiveBefore(t *testing.T, group *groupContext, consumer driver.Consumer, deadline time.Time, what string) driver.InboundMessage {
	t.Helper()
	// Fixture deadlines use virtual time already advanced past due, so use waitTimeout
	// rather than wall-clock time.Until(deadline).
	timeout := waitTimeout
	if group.deadline == nil {
		timeout = time.Until(deadline)
		if timeout <= 0 {
			timeout = time.Millisecond
		}
	}
	ctx, cancel := context.WithTimeout(group.ctx, timeout)
	defer cancel()
	select {
	case message, ok := <-consumer.Messages():
		if !ok {
			t.Fatalf("%s: Messages channel closed", what)
		}
		return message
	case <-ctx.Done():
		t.Fatalf("%s: %v", what, ctx.Err())
		return driver.InboundMessage{}
	}
}
