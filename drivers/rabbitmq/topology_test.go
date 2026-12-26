package rabbitmq

import (
	"errors"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

func TestParkQueueParts(t *testing.T) {
	for _, tc := range []struct {
		name, destination string // no destination means the name is not a parking queue
	}{
		{"orders.retry.2.park", "orders.retry.2"},
		// The suffix is read from the end, so a destination whose own name contains ".park." resolves
		// to itself rather than to its prefix.
		{"orders.park.eligible.park", "orders.park.eligible"},
		{"topology.prune.park.eligible", ""},
		{"orders.parked", ""},
		{".park", ""},
		{"orders", ""},
	} {
		destination, ok := parkQueueParts(tc.name)
		if ok != (tc.destination != "") || ok && destination != tc.destination {
			t.Errorf("parkQueueParts(%q) = (%q, %t), want %q", tc.name, destination, ok, tc.destination)
		}
	}
}

// A parked message carries its destination's delay as its expiration, rounded up to whole
// milliseconds plus 1ms, because RabbitMQ truncates the enqueue time to a millisecond. The queue name
// carries no delay, so a changed retry delay reuses the queue instead of declaring another beside it.
// TopologyNone records the same routes, for the queues an operator provisions.
func TestProducerTargetRoutesByDestinationDelay(t *testing.T) {
	c := &conn{deferred: make(map[string]time.Duration)}
	if _, err := (&admin{conn: c}).ensureTopology(t.Context(), driver.TopologySpec{
		Policy: driver.TopologyNone,
		Destinations: []driver.DestinationSpec{
			{Name: "orders.retry.1", Kind: driver.DestRetry, Durable: true, Delay: 1500 * time.Microsecond},
			{Name: "orders.retry.2", Kind: driver.DestRetry, Durable: true, Delay: 5 * time.Second},
			{Name: "plain", Durable: true},
		},
	}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		message                          driver.OutboundMessage
		exchange, routingKey, expiration string
	}{
		{driver.OutboundMessage{Destination: "orders.retry.1"}, "", "orders.retry.1.park", "3"},
		{driver.OutboundMessage{Destination: "orders.retry.2"}, "", "orders.retry.2.park", "5001"},
		{driver.OutboundMessage{Destination: "plain"}, "", "plain", ""},
		{driver.OutboundMessage{Destination: "orders", EntryPoint: true}, "orders", "", ""},
	} {
		if exchange, routingKey, expiration := (&producer{conn: c}).target(tc.message); exchange != tc.exchange || routingKey != tc.routingKey || expiration != tc.expiration {
			t.Errorf("target(%q) = (%q, %q, %q), want (%q, %q, %q)", tc.message.Destination, exchange, routingKey, expiration, tc.exchange, tc.routingKey, tc.expiration)
		}
	}
	if parking, ok := c.parkingOf("orders.retry.2"); !ok || parking != "orders.retry.2.park" {
		t.Errorf("parkingOf(delayed destination) = (%q, %t), want its parking queue", parking, ok)
	}
	if parking, ok := c.parkingOf("plain"); ok {
		t.Errorf("parkingOf(plain destination) = %q, want none", parking)
	}
}

// No message expiration can carry such a delay, so every policy refuses it before it records a route.
// Otherwise the message would be parked and released early.
func TestEnsureTopologyRefusesDelayAboveTheLongestExpiration(t *testing.T) {
	longest := time.Duration(maxParkDelayMillis-1) * time.Millisecond
	for delay, fits := range map[time.Duration]bool{longest: true, longest + time.Nanosecond: false, 0: false, -time.Millisecond: false} {
		if parkDelayFits(delay) != fits {
			t.Errorf("parkDelayFits(%s) = %t, want %t", delay, !fits, fits)
		}
	}
	for _, policy := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify, driver.TopologyNone} {
		c := &conn{deferred: make(map[string]time.Duration)}
		_, err := (&admin{conn: c}).ensureTopology(t.Context(), driver.TopologySpec{
			Policy:       policy,
			Destinations: []driver.DestinationSpec{{Name: "d", Durable: true, Delay: longest + time.Millisecond}},
		})
		if refusal, ok := errors.AsType[*driver.Error](err); !ok || refusal.K != driver.KindFatal {
			t.Errorf("policy %v: ensureTopology() = %v, want a fatal driver error", policy, err)
		}
		if len(c.deferred) != 0 {
			t.Errorf("policy %v: a refused delay was recorded for routing", policy)
		}
	}
}
