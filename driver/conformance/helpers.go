package conformance

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

func assertCancelled(t *testing.T, operation string, err error) {
	t.Helper()
	assertErrIsAndKind(t, operation, err, context.Canceled, driver.KindTransient)
}

func assertClassification(t *testing.T, operation string, err error, wantKind driver.Kind) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s() error=nil, want %s", operation, wantKind)
	}
	if kind, ok := driver.Classify(err); !ok || kind != wantKind {
		t.Fatalf("%s() classification=(%v,%t), want (%v,true)", operation, kind, ok, wantKind)
	}
}

func assertErrIsAndKind(t *testing.T, operation string, err, target error, wantKind driver.Kind) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("%s() error=%v, want %v", operation, err, target)
	}
	assertClassification(t, operation, err, wantKind)
}

func (g *groupContext) maintenance(t *testing.T) driver.Maintenance {
	t.Helper()
	maintenance, ok := g.conn.Admin().(driver.Maintenance)
	if !ok {
		g.Skip(t, g.currentCheck, "driver.Maintenance is not implemented")
	}
	return maintenance
}

// optionalMaintenance returns the driver's Maintenance, or nil without skipping
// the check. Use this strictly for cleanup helpers; checks that assert
// Purge/Prune behavior must call maintenance(t).
func (g *groupContext) optionalMaintenance() driver.Maintenance {
	maintenance, _ := g.conn.Admin().(driver.Maintenance)
	return maintenance
}

// waitTimeout is a variable so that this package's own tests of broken drivers do not wait it out.
var waitTimeout = 5 * time.Second

const (
	waitInterval = 5 * time.Millisecond

	// The stability window only needs to outlast the next dispatch, which is the mechanism
	// that can violate the current empty-channel and upper-bound assertions.
	defaultStabilityWindow = 250 * time.Millisecond
)

// dest scopes a check's destination, exchange, or scope prefix to this run and
// profile, so runs that share a broker never share state. Call it once, where
// the name is declared. The run deletes every name returned here when the profile
// ends; a name ending in a dot is a scope prefix, which is not a destination.
func (g *groupContext) dest(name string) string {
	head, rest, dotted := strings.Cut(name, ".")
	scoped := head + g.scopeSuffix()
	if dotted {
		scoped += "." + rest
	}
	if !strings.HasSuffix(scoped, ".") {
		if g.destinations == nil {
			g.destinations = make(map[string]struct{})
		}
		g.destinations[scoped] = struct{}{}
	}
	return scoped
}

func (g *groupContext) scopeSuffix() string { return "." + g.runID + "." + g.profile.String() }

// record adds one event to the group's vector under the name the check
// declared, because the vectors of the two profiles are compared.
func (g *groupContext) record(event BehaviorEvent) {
	event.FinalDestination = strings.ReplaceAll(event.FinalDestination, g.scopeSuffix(), "")
	g.vector = append(g.vector, event)
}

// warmTopology moves Kafka destination creation and metadata propagation out of timed checks.
// The first publish or fetch otherwise pays both costs.
func warmTopology(t *testing.T, group *groupContext, spec driver.TopologySpec) {
	t.Helper()
	if _, err := group.conn.Admin().EnsureTopology(group.ctx, spec); err != nil {
		t.Fatalf("EnsureTopology warm-up: %v", err)
	}
}

func requirePauser(t *testing.T, group *groupContext, consumer driver.Consumer) (driver.Pauser, bool) {
	t.Helper()
	pauser, ok := consumer.(driver.Pauser)
	if !ok {
		group.Skip(t, group.currentCheck, "driver.Consumer does not implement driver.Pauser")
		return nil, false
	}
	return pauser, true
}

func newProducer(t *testing.T, group *groupContext, destination string, config driver.ProducerConfig) driver.Producer {
	t.Helper()
	return newProducerForSpec(t, group, driver.DestinationSpec{Name: destination}, config)
}

func newProducerForSpec(t *testing.T, group *groupContext, spec driver.DestinationSpec, config driver.ProducerConfig) driver.Producer {
	t.Helper()
	if _, err := group.conn.Admin().EnsureTopology(group.ctx, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{spec},
		Effective:    group.effective,
	}); err != nil {
		t.Fatalf("EnsureTopology(%q): %v", spec.Name, err)
	}
	producer, err := group.conn.Producer(group.ctx, config)
	if err != nil {
		t.Fatalf("Producer(%q): %v", spec.Name, err)
	}
	t.Cleanup(func() {
		if err := producer.Close(group.ctx); err != nil {
			t.Errorf("close producer %q: %v", spec.Name, err)
		}
	})
	t.Cleanup(func() {
		if err := purgeIfSupported(group.ctx, group.conn, spec.Name); err != nil {
			t.Errorf("purge destination %q: %v", spec.Name, err)
		}
	})
	return producer
}

func openProducer(t *testing.T, group *groupContext, destination string) driver.Producer {
	t.Helper()
	return newProducer(t, group, destination, driver.ProducerConfig{Effective: &group.effective})
}

func openConsumer(t *testing.T, group *groupContext, destination string, prefetch int) driver.Consumer {
	t.Helper()
	return newConsumerFor(t, group, driver.ConsumerConfig{
		Destinations: []string{destination}, Prefetch: prefetch, Effective: &group.effective,
	})
}

func openPair(t *testing.T, group *groupContext, destination string, prefetch int) (driver.Producer, driver.Consumer) {
	t.Helper()
	return openProducer(t, group, destination), openConsumer(t, group, destination, prefetch)
}

func newConsumerFor(t *testing.T, group *groupContext, cfg driver.ConsumerConfig) driver.Consumer {
	t.Helper()
	consumer, err := group.conn.Consumer(group.ctx, cfg)
	if err != nil {
		t.Fatalf("Consumer(%v): %v", cfg.Destinations, err)
	}
	t.Cleanup(func() {
		if err := stopOrRelease(group.ctx, consumer); err != nil {
			t.Errorf("stop consumer %v: %v", cfg.Destinations, err)
		}
	})
	return consumer
}

func mustPublish(t *testing.T, group *groupContext, producer driver.Producer, destination string, body ...byte) {
	t.Helper()
	if err := producer.Publish(group.ctx, driver.OutboundMessage{Destination: destination, Body: body}); err != nil {
		t.Fatalf("Publish(%q): %v", destination, err)
	}
}

func mustPublishMsgs(t *testing.T, group *groupContext, producer driver.Producer, messages ...driver.OutboundMessage) {
	t.Helper()
	if err := producer.Publish(group.ctx, messages...); err != nil {
		t.Fatalf("Publish(): %v", err)
	}
}

func receiveBody(t *testing.T, group *groupContext, consumer driver.Consumer, want string) driver.InboundMessage {
	t.Helper()
	message := receiveMessage(t, group, consumer)
	if string(message.Body) != want {
		t.Fatalf("body=%q, want %q", message.Body, want)
	}
	return message
}

func waitForView(t *testing.T, group *groupContext, what, destination string, pred func(BrokerView) bool) {
	t.Helper()
	waitFor(t, group, what, func() (bool, string) {
		view := inspectDestination(t, group, destination)
		return pred(view), fmt.Sprintf("view=%+v", view)
	})
}

func waitForDrained(t *testing.T, group *groupContext, destination string) {
	t.Helper()
	waitForView(t, group, destination+" to drain", destination, func(v BrokerView) bool {
		return v.Ready == 0 && v.Unsettled == 0
	})
}

func assertNoDelivery(t *testing.T, group *groupContext, consumer driver.Consumer, what string) {
	t.Helper()
	assertNoDeliveryFor(t, group, consumer, group.stabilityWindow, what)
}

func assertNoDeliveryFor(t *testing.T, group *groupContext, consumer driver.Consumer, window time.Duration, what string) {
	t.Helper()
	waitForStableFor(t, group, what, window, func() (bool, string) {
		select {
		case message, ok := <-consumer.Messages():
			if !ok {
				return false, "Messages channel closed"
			}
			if message.Settle != nil {
				_ = message.Settle.Ack(group.ctx)
			}
			return false, fmt.Sprintf("received destination=%q body=%q", message.Destination, message.Body)
		default:
			return true, "no delivery"
		}
	})
}

func assertClosedChannel(t *testing.T, group *groupContext, what string, ch <-chan driver.InboundMessage) {
	t.Helper()
	waitFor(t, group, what, func() (bool, string) {
		select {
		case _, ok := <-ch:
			return !ok, "Messages channel remains open"
		default:
			return false, "Messages channel remains open"
		}
	})
}

func mustNack(t *testing.T, group *groupContext, message driver.InboundMessage, opts driver.NackOptions) {
	t.Helper()
	if message.Settle == nil {
		t.Fatal("message has nil settler")
	}
	if err := message.Settle.Nack(group.ctx, opts); err != nil {
		t.Fatalf("Nack() error = %v", err)
	}
}

func headerByKey(t *testing.T, headers []driver.Header, key string) driver.Header {
	t.Helper()
	for _, header := range headers {
		if header.Key == key {
			return header
		}
	}
	t.Fatalf("header %q not found in %#v", key, headers)
	return driver.Header{}
}

func inspectDestination(t *testing.T, group *groupContext, destination string) BrokerView {
	t.Helper()
	view, err := group.inspect(group.ctx, destination)
	if err != nil {
		t.Fatalf("Inspect(%q): %v", destination, err)
	}
	return view
}

func receiveMessage(t *testing.T, group *groupContext, consumer driver.Consumer) driver.InboundMessage {
	t.Helper()
	var received driver.InboundMessage
	waitFor(t, group, "published message", func() (bool, string) {
		select {
		case message, ok := <-consumer.Messages():
			if !ok {
				return false, "Messages channel closed"
			}
			received = message
			return true, fmt.Sprintf("received destination=%q", message.Destination)
		default:
			return false, "no message"
		}
	})
	return received
}

// receiveWithin returns a delivery that arrives within window, if any does.
func receiveWithin(group *groupContext, consumer driver.Consumer, window time.Duration) (driver.InboundMessage, bool) {
	ctx, cancel := context.WithTimeout(group.ctx, window)
	defer cancel()
	select {
	case message, ok := <-consumer.Messages():
		return message, ok
	case <-ctx.Done():
		return driver.InboundMessage{}, false
	}
}

// waitFor retries condition until it holds or the deadline passes, and reports
// the last observed value on failure.
func waitFor(t *testing.T, group *groupContext, what string, condition func() (bool, string)) {
	t.Helper()
	waitForUntil(t, group, what, condition, false, waitTimeout)
}

func waitForStable(t *testing.T, group *groupContext, what string, condition func() (bool, string)) {
	t.Helper()
	waitForUntil(t, group, what, condition, true, group.stabilityWindow)
}

// waitForStableFor is waitForStable over a caller-chosen window.
func waitForStableFor(t *testing.T, group *groupContext, what string, window time.Duration, condition func() (bool, string)) {
	t.Helper()
	waitForUntil(t, group, what, condition, true, window)
}

func waitForUntil(t *testing.T, group *groupContext, what string, condition func() (bool, string), stable bool, timeout time.Duration) {
	t.Helper()
	deadline, cancel := context.WithTimeout(group.ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(waitInterval)
	defer ticker.Stop()
	var lastObservation string
	for {
		holds, observation := condition()
		lastObservation = observation
		if !holds {
			if stable {
				t.Fatalf("%s violated; last observation: %s", what, lastObservation)
			}
		} else if !stable {
			return
		}

		select {
		case <-deadline.Done():
			if stable {
				return
			}
			t.Fatalf("%s timed out after %s; last observation: %s", what, timeout, lastObservation)
		case <-ticker.C:
		}
	}
}

func ackMessage(t *testing.T, group *groupContext, message driver.InboundMessage) {
	t.Helper()
	if message.Settle == nil {
		t.Fatal("published message has nil settler")
	}
	if err := message.Settle.Ack(group.ctx); err != nil {
		t.Fatalf("Ack() error = %v", err)
	}
}
