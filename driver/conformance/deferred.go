package conformance

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

const (
	deferredDelay = 500 * time.Millisecond
	// countedDelay outlasts a check that only looks at a waiting message, so that a slow machine
	// cannot make the message due before the first look. No check waits for it.
	countedDelay           = time.Minute
	deferredMargin         = 500 * time.Millisecond
	deferredLateBound      = deferredDelay*2/5 + deferredMargin
	publishOrderCount      = 20
	publishOrderName       = "deferred.publish-order"
	publishOrderPartitions = 1
)

func deferredDestinations(group *groupContext) []driver.DestinationSpec {
	destinations := []driver.DestinationSpec{
		{Name: group.dest("deferred.bounded-late"), Delay: deferredDelay},
		{Name: group.dest("deferred.bounded-late.control")},
		{Name: group.dest(publishOrderName), Partitions: publishOrderPartitions, Delay: deferredDelay},
		{Name: group.dest("deferred.destination-delay"), Delay: deferredDelay},
		{Name: group.dest("deferred.destination-delay.control")},
		{Name: group.dest("deferred.zero")},
		{Name: group.dest("deferred.auxiliary"), Delay: countedDelay},
		{Name: group.dest("deferred.auxiliary.control")},
		{Name: group.dest("deferred.ready"), Delay: countedDelay},
		{Name: group.dest("deferred.ready.control")},
		{Name: group.dest("deferred.release"), Delay: deferredDelay},
		{Name: group.dest("deferred.release.control")},
	}
	if group.deadline != nil {
		destinations = append(destinations,
			driver.DestinationSpec{Name: group.dest("deferred.deadline"), Delay: deferredDelay},
			driver.DestinationSpec{Name: group.dest("deferred.deadline.control")},
		)
	}
	return destinations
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
		name := group.dest("deferred.bounded-late")
		producer := newDeferredProducer(t, group, name, deferredDelay)
		control := group.dest("deferred.bounded-late.control")
		consumer := deferredConsumer(t, group, []string{name, control}, map[string]time.Duration{name: deferredDelay}, 2)
		awaitDelivering(t, group, consumer, control)
		earliestDue := deferredNow(group).Add(deferredDelay)
		mustPublish(t, group, producer, name, []byte("bounded")...)
		// Acceptance can happen anywhere inside Publish. Bracket it, so publication
		// latency does not spend the driver's lateness allowance.
		latestDue := deferredNow(group).Add(deferredDelay)
		latestDelivery := latestDue.Add(deferredLateBound)
		// Half the bound leaves room for the ReceivedAt check to reject a late driver,
		// instead of comparing the fixture's release instant with itself.
		advanceDeferredTo(group, latestDue.Add(deferredLateBound/2))
		message := receiveBefore(t, group, consumer, latestDelivery, "bounded deferred delivery")
		if message.ReceivedAt.Before(earliestDue) || message.ReceivedAt.After(latestDelivery) {
			t.Fatalf("ReceivedAt=%s, want between %s and %s", message.ReceivedAt, earliestDue, latestDelivery)
		}
		ackMessage(t, group, message)
		group.record(BehaviorEvent{ID: "deferred-bounded-late", Outcome: "bounded", FinalDestination: name})
	})

	group.Check("destination delay delivers a destination's messages in publish order", func(t *testing.T) {
		// A driver owes publish order only within one partition, so this destination has
		// one. The warm-up declares the same count, because the first declaration fixes it.
		name := group.dest(publishOrderName)
		producer := newDeferredProducerFor(t, group, driver.DestinationSpec{
			Name: name, Partitions: publishOrderPartitions, Delay: deferredDelay,
		})
		consumer := deferredConsumer(t, group, []string{name}, map[string]time.Duration{name: deferredDelay}, publishOrderCount)
		// Each message is due one delay after its own publish, so due times never
		// decrease and publish order is owed. A driver that releases a later message
		// first fails here even when every message arrives at an acceptable time.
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
		group.record(BehaviorEvent{ID: "deferred-publish-order", Outcome: "in-order", FinalDestination: name})
	})

	group.Check("destination delay holds a message until it is due", func(t *testing.T) {
		name, control := group.dest("deferred.destination-delay"), group.dest("deferred.destination-delay.control")
		producer := newDeferredProducer(t, group, name, deferredDelay)
		controlProducer := openProducer(t, group, control)
		consumer := deferredConsumer(t, group, []string{name, control}, map[string]time.Duration{name: deferredDelay}, 2)
		awaitDelivering(t, group, consumer, control)
		publishedAt := deferredNow(group)
		mustPublish(t, group, producer, name, []byte("destination-delay")...)
		mustPublish(t, group, controlProducer, control, []byte("control")...)
		due := publishedAt.Add(deferredDelay)
		message := receiveMessage(t, group, consumer)
		if message.Destination == control {
			ackMessage(t, group, message)
			assertNoDeliveryBefore(t, group, consumer, due, "message before its destination delay")
			advanceDeferredTo(group, due)
			message = receiveBefore(t, group, consumer, due.Add(deferredLateBound), "destination-delay delivery")
		} else {
			// Only a machine that spends the whole delay on the two publishes gets here. The
			// ReceivedAt check below still rejects an early delivery.
			ackMessage(t, group, receiveMessage(t, group, consumer))
		}
		if message.Destination != name || message.ReceivedAt.Before(due) {
			t.Fatalf("delivery from %q at %s, want %q at or after %s", message.Destination, message.ReceivedAt, name, due)
		}
		ackMessage(t, group, message)
		group.record(BehaviorEvent{ID: "deferred-destination-delay", Outcome: "nominal-delay", FinalDestination: name})
	})

	group.Check("zero destination delay delivers immediately", func(t *testing.T) {
		name := group.dest("deferred.zero")
		producer := openProducer(t, group, name)
		consumer := deferredConsumer(t, group, []string{name}, nil, 1)
		awaitDelivering(t, group, consumer, name)
		publishedAt := deferredNow(group)
		mustPublish(t, group, producer, name, []byte("zero")...)
		// Only a broker suite reads this deadline. With a fixture clock receiveBefore
		// waits waitTimeout itself, so both give this delivery the same time.
		message := receiveBefore(t, group, consumer, realNow().Add(waitTimeout), "zero-value delivery")
		if string(message.Body) != "zero" {
			t.Fatalf("body=%q, want zero", message.Body)
		}
		if message.ReceivedAt.After(publishedAt.Add(deferredMargin)) {
			t.Fatalf("zero-value delivery at %s, want no later than %s", message.ReceivedAt, publishedAt.Add(deferredMargin))
		}
		ackMessage(t, group, message)
		group.record(BehaviorEvent{ID: "deferred-zero", Outcome: "immediate", FinalDestination: name})
	})

	group.Check("Auxiliary counts not-yet-due messages separately", func(t *testing.T) {
		checkDeferredCountView(t, group, group.dest("deferred.auxiliary"), "deferred-auxiliary", "counted", "deferred Auxiliary and Ready counts", func(v BrokerView) bool {
			return v.Auxiliary == 1
		})
	})

	group.Check("Ready excludes Auxiliary messages and preserves total depth", func(t *testing.T) {
		checkDeferredCountView(t, group, group.dest("deferred.ready"), "deferred-ready", "excludes-auxiliary", "deferred Ready excludes Auxiliary", func(v BrokerView) bool {
			return v.Ready == 0 && v.Ready+v.Auxiliary == 1
		})
	})

	group.Check("Auxiliary messages become Ready at their due time", func(t *testing.T) {
		name, control := group.dest("deferred.release"), group.dest("deferred.release.control")
		producer := newDeferredProducer(t, group, name, deferredDelay)
		controlProducer := openProducer(t, group, control)
		mustPublish(t, group, controlProducer, control)
		if controlView := inspectDestination(t, group, control); controlView.Ready != 1 {
			t.Fatalf("control view=%+v, want one ready message", controlView)
		}
		// Publish this one last. Only the next inspection has to finish before it is due.
		due := deferredNow(group).Add(deferredDelay)
		mustPublish(t, group, producer, name, []byte("release")...)
		if initial := inspectDestination(t, group, name); initial.Ready != 0 || initial.Auxiliary != 1 {
			t.Fatalf("initial deferred view=%+v, want ready=0 auxiliary=1", initial)
		}
		advanceDeferredTo(group, due)
		waitForView(t, group, "deferred message to become ready", name, func(v BrokerView) bool {
			return v.Ready == 1 && v.Auxiliary == 0 && v.Ready+v.Auxiliary == 1
		})
		group.record(BehaviorEvent{ID: "deferred-release", Outcome: "ready", FinalDestination: name})
	})

	group.Check("parked delivery does not consume an ack deadline", func(t *testing.T) {
		if group.deadline == nil {
			group.Skip(t, "parked delivery does not consume an ack deadline", "deadline fixture is not configured")
			return
		}
		name, control := group.dest("deferred.deadline"), group.dest("deferred.deadline.control")
		producer := newDeferredProducer(t, group, name, deferredDelay)
		controlProducer := openProducer(t, group, control)
		consumer, err := group.deadline.Consumer(group.ctx, 10*time.Millisecond, driver.ConsumerConfig{
			Destinations: []string{name, control}, Prefetch: 2,
			Delays:    map[string]time.Duration{name: deferredDelay},
			Effective: &group.effective,
		})
		if err != nil {
			t.Fatal(err)
		}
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
		// DeliveryCount counts redeliveries from zero, so the first delivery reports zero.
		if group.effective.NativeDeliveryCount && message.DeliveryCount != 0 {
			t.Fatalf("parked delivery count=%d, want zero redeliveries for one delivery", message.DeliveryCount)
		}
		ackMessage(t, group, message)
		assertNoDelivery(t, group, consumer, "parked message redelivered after ack deadline")
		group.record(BehaviorEvent{ID: "deferred-deadline", Outcome: "not-consumed", FinalDestination: name})
	})
}

func checkDeferredCountView(t *testing.T, group *groupContext, name, eventID, outcome, what string, pred func(BrokerView) bool) {
	t.Helper()
	control := name + ".control"
	mustPublish(t, group, newDeferredProducer(t, group, name, countedDelay), name)
	mustPublish(t, group, openProducer(t, group, control), control)
	waitFor(t, group, what, func() (bool, string) {
		view := inspectDestination(t, group, name)
		controlView := inspectDestination(t, group, control)
		return pred(view) && controlView.Ready == 1, fmt.Sprintf("deferred=%+v control=%+v", view, controlView)
	})
	group.record(BehaviorEvent{ID: eventID, Outcome: outcome, FinalDestination: name})
}

// awaitDelivering returns once the consumer delivers from destination, which has no delay. A
// consumer that is still joining its group could otherwise use up the time a check measures.
func awaitDelivering(t *testing.T, group *groupContext, consumer driver.Consumer, destination string) {
	t.Helper()
	mustPublish(t, group, openProducer(t, group, destination), destination, []byte("ready")...)
	message := receiveMessage(t, group, consumer)
	if message.Destination != destination {
		t.Fatalf("first delivery destination=%q, want %q", message.Destination, destination)
	}
	ackMessage(t, group, message)
}

func newDeferredProducer(t *testing.T, group *groupContext, destination string, delay time.Duration) driver.Producer {
	t.Helper()
	return newDeferredProducerFor(t, group, driver.DestinationSpec{Name: destination, Delay: delay})
}

func newDeferredProducerFor(t *testing.T, group *groupContext, spec driver.DestinationSpec) driver.Producer {
	t.Helper()
	return newProducerForSpec(t, group, spec, driver.ProducerConfig{Effective: &group.effective})
}

// deferredConsumer builds a consumer whose delays give each deferred destination's
// declared delay. A destination absent from delays defers nothing, which is what a
// control destination needs.
func deferredConsumer(t *testing.T, group *groupContext, destinations []string, delays map[string]time.Duration, prefetch int) driver.Consumer {
	t.Helper()
	return newConsumerFor(t, group, driver.ConsumerConfig{
		Destinations: destinations, Prefetch: prefetch,
		Delays: delays, Effective: &group.effective,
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

// assertNoDeliveryBefore asserts silence for the stability window or until due,
// whichever ends first. A delivery after due is on time, and a slow Publish that
// spends part of the delay must not turn it into an early one.
func assertNoDeliveryBefore(t *testing.T, group *groupContext, consumer driver.Consumer, due time.Time, what string) {
	t.Helper()
	window := min(group.stabilityWindow, due.Sub(deferredNow(group)))
	if window <= 0 {
		return
	}
	assertNoDeliveryFor(t, group, consumer, window, what)
}

func receiveBefore(t *testing.T, group *groupContext, consumer driver.Consumer, deadline time.Time, what string) driver.InboundMessage {
	t.Helper()
	// A broker deadline is wall-clock time, so its remainder is a real budget. A
	// fixture deadline is an instant the caller has already advanced the fixture clock
	// past, so the delivery is owed and only the hand-over takes wall time. Using
	// time.Until there would let a deschedule before this wait shrink the budget to
	// nothing on a loaded machine.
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
