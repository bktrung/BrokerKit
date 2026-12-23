//go:build integration

package rabbitmq

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

func deleteParkQueues(ch *amqp.Channel, dest string) {
	_, _ = ch.QueueDelete(parkQueueName(dest), false, false, false)
	_, _ = ch.QueueDelete(dest, false, false, false)
}

func openParkTopology(t *testing.T, ctx context.Context, dest string, opts map[string]string) (driver.Conn, *amqp.Channel) {
	t.Helper()
	ch := rabbitRawChannel(t)
	deleteParkQueues(ch, dest)
	t.Cleanup(func() { deleteParkQueues(ch, dest) })
	return openIntegrationConn(t, ctx, opts), ch
}

func TestEnsureTopologyDeclaresFanoutAndBinding(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	const ex, q = "rabbitmq-driver-topology-exchange", "rabbitmq-driver-topology-queue"
	ch := openRawChannelWithCleanup(t, []string{q}, ex)
	c := openIntegrationConn(t, ctx, nil)
	spec := driver.TopologySpec{
		Exchanges:    []driver.ExchangeSpec{{Name: ex, Kind: "fanout", Durable: true}},
		Destinations: []driver.DestinationSpec{{Name: q, Durable: true}},
		Bindings:     []driver.BindingSpec{{Source: ex, Destination: q}},
	}
	wantB := driver.BindingSpec{Source: ex, Destination: q}
	first := mustEnsureTopology(t, ctx, c, spec)
	if !slices.Contains(first.CreatedExchanges, ex) || !slices.Contains(first.CreatedDestinations, q) || !slices.Contains(first.CreatedBindings, wantB) {
		t.Fatalf("first diff = %#v", first)
	}
	second := mustEnsureTopology(t, ctx, c, spec)
	if slices.Contains(second.CreatedExchanges, ex) || slices.Contains(second.CreatedDestinations, q) || slices.Contains(second.CreatedBindings, wantB) ||
		!slices.Contains(second.ExistingExchanges, ex) || !slices.Contains(second.ExistingDestinations, q) || !slices.Contains(second.ExistingBindings, wantB) {
		t.Fatalf("second diff = %#v", second)
	}
	deliveries, err := ch.Consume(q, "topology-test", false, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.PublishWithContext(ctx, ex, "", false, false, amqp.Publishing{Body: []byte("routed")}); err != nil {
		t.Fatal(err)
	}
	d := mustReceiveAMQP(t, ctx, deliveries)
	if string(d.Body) != "routed" {
		t.Fatalf("routed body = %q", d.Body)
	}
	if err := d.Ack(false); err != nil {
		t.Fatal(err)
	}
}

func TestVerifyTopologyReportsDeletedBinding(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	const ex, q = "rabbitmq-driver-verify-binding-exchange", "rabbitmq-driver-verify-binding-queue"
	ch := openRawChannelWithCleanup(t, []string{q}, ex)
	c := openIntegrationConn(t, ctx, nil)
	spec := driver.TopologySpec{
		Exchanges:    []driver.ExchangeSpec{{Name: ex, Kind: "fanout", Durable: true}},
		Destinations: []driver.DestinationSpec{{Name: q, Durable: true}},
		Bindings:     []driver.BindingSpec{{Source: ex, Destination: q}},
	}
	mustEnsureTopology(t, ctx, c, spec)
	if err := ch.QueueUnbind(q, "", ex, nil); err != nil {
		t.Fatal(err)
	}
	spec.Policy = driver.TopologyVerify
	_, err := c.Admin().EnsureTopology(ctx, spec)
	if err == nil || !strings.Contains(err.Error(), "binding") || !strings.Contains(err.Error(), ex) || !strings.Contains(err.Error(), q) {
		t.Fatalf("TopologyVerify() = %v", err)
	}
	spec.Policy = driver.TopologyDeclare
	if repaired := mustEnsureTopology(t, ctx, c, spec); !slices.Contains(repaired.CreatedBindings, driver.BindingSpec{Source: ex, Destination: q}) {
		t.Fatalf("repaired = %#v", repaired)
	}
}

func TestVerifyTopologyReportsScopedOrphan(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	const q = "rabbitmq-driver-verify-orphan-queue"
	ch := openRawChannelWithCleanup(t, []string{q})
	if _, err := ch.QueueDeclare(q, true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	c := openIntegrationConn(t, ctx, nil)
	diff := mustEnsureTopology(t, ctx, c, driver.TopologySpec{Policy: driver.TopologyVerify, Scope: []string{"rabbitmq-driver-verify-orphan-"}})
	if diff.OrphanScanError != "" || len(diff.Orphaned) != 1 || diff.Orphaned[0].Name != q {
		t.Fatalf("orphan diff = %#v", diff)
	}
}

func TestVerifyTopologyReportsArgumentDrift(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	const drifted, clean = "rabbitmq-driver-verify-drift-queue", "rabbitmq-driver-verify-drift-clean-queue"
	ch := openRawChannelWithCleanup(t, []string{drifted, clean})
	if _, err := ch.QueueDeclare(drifted, true, false, false, false, amqp.Table{"x-queue-type": "quorum", "x-delivery-limit": int32(3)}); err != nil {
		t.Fatal(err)
	}
	c := openIntegrationConn(t, ctx, nil)
	diff := mustEnsureTopology(t, ctx, c, driver.TopologySpec{
		Policy:       driver.TopologyVerify,
		Destinations: []driver.DestinationSpec{{Name: drifted, Durable: true, DeliveryLimit: 7}},
	})
	found := false
	for _, d := range diff.Drifted {
		if d.Name == drifted && d.Argument == "x-delivery-limit" && d.Want == "7" && d.Got == "3" {
			found = true
		}
	}
	if !found {
		t.Fatalf("Drifted = %+v, want x-delivery-limit 3->7 on %q", diff.Drifted, drifted)
	}
	// A matching queue must report no drift, or the check could simply always fail.
	cleanSpec := driver.TopologySpec{Policy: driver.TopologyDeclare, Destinations: []driver.DestinationSpec{{Name: clean, Durable: true, DeliveryLimit: 7}}}
	mustEnsureTopology(t, ctx, c, cleanSpec)
	cleanSpec.Policy = driver.TopologyVerify
	if cleanDiff := mustEnsureTopology(t, ctx, c, cleanSpec); len(cleanDiff.Drifted) != 0 {
		t.Fatalf("clean Drifted = %+v", cleanDiff.Drifted)
	}
}

// The arguments are read back through the management API, because an AMQP passive declare does not
// report them. A queue TTL would cap every message's wait and could not follow a changed delay.
func TestEnsureTopologyParkQueueArguments(t *testing.T) {
	t.Run("quorum", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		const dest = "rabbitmq-driver-park-args-queue"
		c, _ := openParkTopology(t, ctx, dest, nil)
		mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest, Durable: true, Delay: 2 * time.Second}}})
		q, err := mustManagement(t).getQueue(ctx, parkQueueName(dest))
		if err != nil {
			t.Fatal(err)
		}
		assertQueueArguments(t, "park", q.Arguments, map[string]string{
			"x-queue-type": "quorum", "x-dead-letter-exchange": "",
			"x-dead-letter-routing-key": dest, "x-dead-letter-strategy": "at-least-once",
			"x-overflow": "reject-publish",
		})
		if v, ok := q.Arguments["x-message-ttl"]; ok {
			t.Fatalf("unexpected x-message-ttl=%v", v)
		}
	})
	t.Run("classic", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		const dest = "rabbitmq-driver-park-args-classic-queue"
		c, _ := openParkTopology(t, ctx, dest, map[string]string{"rabbitmq.queueType": "classic"})
		mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest, Durable: true, Delay: time.Second}}})
		q, err := mustManagement(t).getQueue(ctx, parkQueueName(dest))
		if err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(q.Arguments["x-queue-type"]) != "classic" {
			t.Fatalf("x-queue-type = %v", q.Arguments["x-queue-type"])
		}
		for _, key := range []string{"x-dead-letter-strategy", "x-overflow"} {
			if _, ok := q.Arguments[key]; ok {
				t.Fatalf("classic park queue carried %q", key)
			}
		}
	})
}

// The parking queue is declared by hand without the two at-least-once arguments, so TopologyVerify
// must catch a queue that this driver did not declare.
func TestVerifyTopologyReportsDriftOnStaleParkQueue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	const dest = "rabbitmq-driver-stale-park-queue"
	park := parkQueueName(dest)
	c, ch := openParkTopology(t, ctx, dest, nil)
	mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest, Durable: true}}})
	if _, err := ch.QueueDeclare(park, true, false, false, false, amqp.Table{
		"x-queue-type": "quorum", "x-dead-letter-exchange": "", "x-dead-letter-routing-key": dest,
	}); err != nil {
		t.Fatal(err)
	}
	// Check the setup, so a mistake in it cannot make the drift check pass for the wrong reason.
	stale, err := mustManagement(t).getQueue(ctx, park)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := stale.Arguments["x-dead-letter-strategy"]; ok {
		t.Fatalf("stale park queue unexpectedly has x-dead-letter-strategy: %+v", stale.Arguments)
	}
	diff := mustEnsureTopology(t, ctx, c, driver.TopologySpec{
		Policy:       driver.TopologyVerify,
		Destinations: []driver.DestinationSpec{{Name: dest, Durable: true, Delay: time.Second}},
	})
	found := false
	for _, d := range diff.Drifted {
		if d.Name == park && d.Argument == "x-dead-letter-strategy" && d.Got == "<absent>" {
			found = true
		}
	}
	if !found {
		t.Fatalf("Drifted = %+v, want missing x-dead-letter-strategy on %q", diff.Drifted, park)
	}
}

// RabbitMQ answers x-consumer-timeout on a classic queue with a 406 that closes the channel, so a
// missing kind check would fail the classic case at the declare. The unset case guards against a
// driver default, which would cancel consumers nobody asked to bound.
func TestEnsureTopologyDeclaresConsumerTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	mgmt := mustManagement(t)
	for _, tc := range []struct {
		name, queue string
		options     map[string]string
		want        any
	}{
		{"quorum", "rabbitmq-driver-consumer-timeout-quorum", map[string]string{"rabbitmq.consumerTimeout": "90s"}, int64(90000)},
		{"classic omits", "rabbitmq-driver-consumer-timeout-classic", map[string]string{"rabbitmq.queueType": "classic", "rabbitmq.consumerTimeout": "90s"}, nil},
		{"unset", "rabbitmq-driver-consumer-timeout-unset", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_ = openRawChannelWithCleanup(t, []string{tc.queue})
			c := openIntegrationConn(t, ctx, tc.options)
			mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: tc.queue, Durable: true}}})
			q, err := mgmt.getQueue(ctx, tc.queue)
			if err != nil {
				t.Fatal(err)
			}
			got, ok := q.Arguments["x-consumer-timeout"]
			if tc.want == nil {
				if ok {
					t.Fatalf("unexpected x-consumer-timeout = %v", got)
				}
				return
			}
			if !ok || !argumentValuesEqual(tc.want, got) {
				t.Fatalf("x-consumer-timeout = (%v, %t), want %v", got, ok, tc.want)
			}
		})
	}
}

func TestResolveConsumerTimeoutRejectsUnusableValues(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options map[string]string
		want    time.Duration
		ok      bool
	}{
		{"absent", nil, 0, true},
		{"configured", map[string]string{"rabbitmq.consumerTimeout": "90s"}, 90 * time.Second, true},
		{"sub-millisecond", map[string]string{"rabbitmq.consumerTimeout": "500us"}, 0, false},
		{"zero", map[string]string{"rabbitmq.consumerTimeout": "0s"}, 0, false},
		{"negative", map[string]string{"rabbitmq.consumerTimeout": "-1s"}, 0, false},
		{"unparsable", map[string]string{"rabbitmq.consumerTimeout": "garbage"}, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveConsumerTimeout(tc.options)
			if tc.ok && (err != nil || got != tc.want) {
				t.Fatalf("resolveConsumerTimeout() = (%v, %v), want %v", got, err, tc.want)
			}
			if !tc.ok && (err == nil || !strings.Contains(err.Error(), "rabbitmq.consumerTimeout")) {
				t.Fatalf("resolveConsumerTimeout() = %v, want option name", err)
			}
		})
	}
}

func TestEnsureTopologyDelayChangeReusesAndDeclaresOneParkingQueue(t *testing.T) {
	t.Run("delay change reuses parking queue", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		const dest = "rabbitmq-driver-park-delay-change"
		park := parkQueueName(dest)
		c, ch := openParkTopology(t, ctx, dest, nil)
		mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest, Durable: true, Delay: 25 * time.Second}}})
		diff := mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest, Durable: true, Delay: time.Second}}, Scope: []string{dest}})
		if len(diff.CreatedDestinations) != 0 || !slices.Contains(diff.ExistingDestinations, park) || len(diff.Orphaned) != 0 {
			t.Fatalf("delay change diff = %+v", diff)
		}
		deliveries, err := ch.Consume(dest, "park-delay-change", false, false, false, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		p, err := c.Producer(ctx, driver.ProducerConfig{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close(ctx) })
		publishedAt := time.Now()
		if err := p.Publish(ctx, driver.OutboundMessage{Destination: dest, Body: []byte("new-delay")}); err != nil {
			t.Fatal(err)
		}
		dlCtx, dlCancel := context.WithDeadline(ctx, publishedAt.Add(5*time.Second))
		defer dlCancel()
		d := mustReceiveAMQP(t, dlCtx, deliveries)
		if time.Since(publishedAt) < time.Second {
			t.Fatalf("delivery arrived before 1s delay")
		}
		if err := d.Ack(false); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("declares one parking queue", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		const dest = "rabbitmq-driver-fixed-park-queue"
		park := parkQueueName(dest)
		c, _ := openParkTopology(t, ctx, dest, nil)
		diff := mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest, Durable: true, Delay: 5 * time.Second}}})
		if !slices.Equal(diff.CreatedDestinations, []string{dest, park}) {
			t.Fatalf("CreatedDestinations = %v", diff.CreatedDestinations)
		}
		mgmt := mustManagement(t)
		pq, err := mgmt.getQueue(ctx, park)
		if err != nil {
			t.Fatal(err)
		}
		if v, ok := pq.Arguments["x-message-ttl"]; ok {
			t.Fatalf("unexpected x-message-ttl=%v", v)
		}
		for _, absent := range []string{dest + ".park.fixed-5000ms", dest + ".park.8s"} {
			if _, err := mgmt.getQueue(ctx, absent); err == nil {
				t.Fatalf("unexpected queue %q exists", absent)
			}
		}
	})
}

func assertQueueArguments(t *testing.T, queue string, args map[string]any, want map[string]string) {
	t.Helper()
	for k, w := range want {
		got, ok := args[k]
		if !ok || fmt.Sprint(got) != w {
			t.Fatalf("%s queue argument %q = (%v, %t), want %q", queue, k, got, ok, w)
		}
	}
}
