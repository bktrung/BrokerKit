package conformance

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

func runCapability(group *groupContext) {
	capabilityDeclarationChecks(group)

	group.Check("connection capabilities do not widen factory capabilities", func(t *testing.T) {
		factory, conn := group.factoryCapabilities, group.conn.Capabilities()
		for _, field := range []struct {
			name string
			f, c bool
		}{
			{"PerMessageAck", factory.PerMessageAck, conn.PerMessageAck},
			{"OrderedByKey", factory.OrderedByKey, conn.OrderedByKey},
			{"NativeDelay", factory.NativeDelay, conn.NativeDelay},
			{"NativeDeliveryCount", factory.NativeDeliveryCount, conn.NativeDeliveryCount},
			{"NativeDLQ", factory.NativeDLQ, conn.NativeDLQ},
			{"LagQueryable", factory.LagQueryable, conn.LagQueryable},
		} {
			if !field.f && field.c {
				t.Fatalf("%s widened from false to true", field.name)
			}
		}
	})

	group.Check("per-message settlement leaves sibling deliveries unsettled", func(t *testing.T) {
		name := group.dest("capability.ack.independent")
		producer := newPlacedProducer(t, group, name, driver.ProducerConfig{Effective: &group.effective})
		consumer := openConsumer(t, group, name, 2)
		mustPublishMsgs(t, group, producer,
			driver.OutboundMessage{Destination: name, Key: []byte(placementKey(0)), Body: []byte("one")},
			driver.OutboundMessage{Destination: name, Key: []byte(placementKey(1)), Body: []byte("two")},
		)
		first, second := receiveMessage(t, group, consumer), receiveMessage(t, group, consumer)
		ackMessage(t, group, first)
		waitForView(t, group, "one sibling delivery to remain unsettled", name, func(v BrokerView) bool { return v.Unsettled == 1 })
		ackMessage(t, group, second)
		waitForView(t, group, "all capability deliveries to settle", name, func(v BrokerView) bool { return v.Unsettled == 0 })
		recordBoolCapability(group, "PerMessageAck/independent", group.effective.PerMessageAck, "one settlement leaves the sibling broker delivery unsettled")
	})

	group.Check("ordered receipt keeps equal keys in publish order", func(t *testing.T) {
		name := group.dest("capability.order")
		if !group.effective.OrderedByKey {
			group.capability("OrderedByKey/receipt", strconv.FormatBool(false), "denied", "the effective declaration is denied, so a consumer that asks for the order is refused")
			return
		}
		producer, consumer := openPair(t, group, name, 3)
		for i := range 3 {
			mustPublishMsgs(t, group, producer, driver.OutboundMessage{
				Destination: name, Key: []byte("same"), Body: fmt.Appendf(nil, "order-%d", i),
			})
		}
		for i := range 3 {
			ackMessage(t, group, receiveBody(t, group, consumer, fmt.Sprintf("order-%d", i)))
		}
		recordBoolCapability(group, "OrderedByKey/receipt", true, "three adjacent publishes with one non-nil key arrived in order")
	})

	group.Check("delayed delivery works with native and portable paths", func(t *testing.T) {
		name := group.dest("capability.delay")
		producer := newDeferredProducer(t, group, name, deferredDelay)
		consumer := deferredConsumer(t, group, []string{name}, map[string]time.Duration{name: deferredDelay}, 1)
		due := deferredNow(group).Add(deferredDelay)
		mustPublish(t, group, producer, name, []byte("delayed")...)
		assertNoDeliveryBefore(t, group, consumer, due, "delayed capability message before due time")
		advanceDeferredTo(group, due)
		message := receiveBefore(t, group, consumer, due.Add(deferredLateBound), "delayed capability message")
		if string(message.Body) != "delayed" || message.ReceivedAt.Before(due) {
			t.Fatalf("delivery body=%q at %s, want delayed at or after %s", message.Body, message.ReceivedAt, due)
		}
		ackMessage(t, group, message)
		recordBoolCapability(group, "NativeDelay/delivery", group.effective.NativeDelay, "the destination delay was honored with the declared native or portable path")
	})

	group.Check("delivery count reports first delivery and redelivery distinctly", func(t *testing.T) {
		name := group.dest("capability.delivery-count")
		producer, consumer := openPair(t, group, name, 1)
		mustPublish(t, group, producer, name, []byte("count")...)
		first := receiveMessage(t, group, consumer)
		if group.effective.NativeDeliveryCount && first.DeliveryCount != 0 {
			t.Fatalf("first DeliveryCount=%d, want 0", first.DeliveryCount)
		} else if !group.effective.NativeDeliveryCount && first.DeliveryCount != -1 {
			t.Fatalf("first DeliveryCount=%d, want -1", first.DeliveryCount)
		}
		mustNack(t, group, first, driver.NackOptions{Requeue: true})
		second := receiveMessage(t, group, consumer)
		if group.effective.NativeDeliveryCount && second.DeliveryCount <= first.DeliveryCount {
			t.Fatalf("redelivery DeliveryCount=%d, first=%d", second.DeliveryCount, first.DeliveryCount)
		} else if !group.effective.NativeDeliveryCount && second.DeliveryCount != -1 {
			t.Fatalf("redelivery DeliveryCount=%d, want -1", second.DeliveryCount)
		}
		ackMessage(t, group, second)
		recordBoolCapability(group, "NativeDeliveryCount/redelivery", group.effective.NativeDeliveryCount, "first delivery reports zero redeliveries and a requeue advances the count when available")
	})

	group.Check("zero-requeue settlement does not redeliver to the source", func(t *testing.T) {
		name := group.dest("capability.dlq")
		producer, consumer := openPair(t, group, name, 1)
		mustPublish(t, group, producer, name, []byte("discard")...)
		mustNack(t, group, receiveMessage(t, group, consumer), driver.NackOptions{})
		assertNoDelivery(t, group, consumer, "discarded capability message")
		mustPublish(t, group, producer, name, []byte("control")...)
		ackMessage(t, group, receiveBody(t, group, consumer, "control"))
		group.capability("NackRequeueFalse/settlement", "n/a", "verified", "zero-value Nack does not redeliver the failed body and the consumer remains live")
	})

	group.Check("consumer scaling gives each attached consumer work", func(t *testing.T) {
		name := group.dest("capability.scaling")
		producer := openProducer(t, group, name)
		if group.effective.ConsumerScaling == driver.ScalingPartitionBound {
			consumer := openConsumer(t, group, name, 1)
			mustPublish(t, group, producer, name, []byte("partition-bound")...)
			ackMessage(t, group, receiveBody(t, group, consumer, "partition-bound"))
			group.capability("ConsumerScaling/delivery", group.effective.ConsumerScaling.String(), "claimed", "the declared partition-bound model delivered through one consumer")
			return
		}
		first, second := openConsumer(t, group, name, 1), openConsumer(t, group, name, 1)
		mustPublish(t, group, producer, name, []byte("first")...)
		mustPublish(t, group, producer, name, []byte("second")...)
		one, two := receiveMessage(t, group, first), receiveMessage(t, group, second)
		if string(one.Body) == string(two.Body) {
			t.Fatalf("both consumers received %q", one.Body)
		}
		ackMessage(t, group, one)
		ackMessage(t, group, two)
		group.capability("ConsumerScaling/delivery", group.effective.ConsumerScaling.String(), "claimed", "two attached consumers each received one distinct message")
	})

	group.Check("lag query follows the effective declaration", func(t *testing.T) {
		name := group.dest("capability.lag")
		producer, consumer := openPair(t, group, name, 2)
		if err := consumer.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		mustPublishMsgs(t, group, producer,
			driver.OutboundMessage{Destination: name, Body: []byte("one")},
			driver.OutboundMessage{Destination: name, Body: []byte("two")},
		)
		lag, err := consumer.Lag(group.ctx)
		if group.effective.LagQueryable {
			if err != nil {
				t.Fatal(err)
			}
			if lag[name] != 2 || len(lag) != 1 {
				t.Fatalf("Lag=%v, want only %q=2", lag, name)
			}
		} else {
			assertErrIsAndKind(t, "Lag", err, driver.ErrUnsupported, driver.KindFatal)
		}
		recordBoolCapability(group, "LagQueryable/query", group.effective.LagQueryable, "Lag either reports the drained backlog or returns classified unsupported")
	})

	group.Check("declared message limit matches the accepted boundary", func(t *testing.T) {
		limit := group.effective.MaxMessageBytes
		if limit <= 0 {
			group.capability("MaxMessageBytes/probe", strconv.Itoa(limit), "not-declared", "driver declares no message limit to probe")
			return
		}
		name := group.dest("capability.max-message")
		producer := openProducer(t, group, name)
		mustPublish(t, group, producer, name, bytes.Repeat([]byte{'x'}, limit)...)
		assertClassification(t, "over-limit publish", producer.Publish(group.ctx, driver.OutboundMessage{
			Destination: name, Body: bytes.Repeat([]byte{'x'}, limit+1),
		}), driver.KindTooLarge)
		group.capability("MaxMessageBytes/probe", strconv.Itoa(limit), "verified", fmt.Sprintf("%d bytes accepted and %d bytes classified too large", limit, limit+1))
	})

	group.Check("declared header limit counts keys and values", func(t *testing.T) {
		limit := group.effective.MaxHeaderBytes
		if limit <= 0 {
			group.capability("MaxHeaderBytes/probe", strconv.Itoa(limit), "not-declared", "driver declares no header limit to probe")
			return
		}
		name, key := group.dest("capability.max-header"), "k"
		producer := openProducer(t, group, name)
		exact := driver.Header{Key: key, Value: bytes.Repeat([]byte{'v'}, limit-len(key))}
		mustPublishMsgs(t, group, producer, driver.OutboundMessage{Destination: name, Headers: []driver.Header{exact}})
		over := driver.Header{Key: key, Value: bytes.Repeat([]byte{'v'}, limit-len(key)+1)}
		assertClassification(t, "over-limit header publish", producer.Publish(group.ctx, driver.OutboundMessage{
			Destination: name, Headers: []driver.Header{over},
		}), driver.KindTooLarge)
		group.capability("MaxHeaderBytes/probe", strconv.Itoa(limit), "verified", fmt.Sprintf("header key+value total %d accepted and %d classified too large", limit, limit+1))
	})

	group.Check("competing exclusive consumer is refused", func(t *testing.T) {
		if !group.effective.OrderedByKey {
			group.capability("Exclusive/competition", "n/a", "denied", "only ordering by key makes a consumer exclusive, and the driver does not offer it")
			return
		}
		name := group.dest("capability.exclusive")
		warmTopology(t, group, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: name}}, Effective: group.effective})
		first, err := group.conn.Consumer(group.ctx, driver.ConsumerConfig{Destinations: []string{name}, Prefetch: 1, Ordering: driver.OrderingKey, Effective: &group.effective})
		if err != nil {
			t.Fatalf("first exclusive consumer: %v", err)
		}
		t.Cleanup(func() {
			if err := first.Stop(group.ctx); err != nil {
				t.Errorf("stop first exclusive consumer: %v", err)
			}
			if err := purgeIfSupported(group.ctx, group.conn, name); err != nil {
				t.Errorf("purge exclusive destination: %v", err)
			}
		})
		_, err = group.conn.Consumer(group.ctx, driver.ConsumerConfig{Destinations: []string{name}, Prefetch: 1, Ordering: driver.OrderingKey, Effective: &group.effective})
		assertClassification(t, "competing exclusive consumer", err, driver.KindFatal)
		if !strings.Contains(strings.ToLower(err.Error()), "exclusive") {
			t.Fatalf("competing exclusive consumer error=%v, want exclusive in message", err)
		}
		group.capability("Exclusive/competition", "n/a", "verified", "a second exclusive consumer is refused with a classified fatal error")
	})
}

func capabilityDeclarationChecks(group *groupContext) {
	group.Check("capability declarations are stable across calls", func(t *testing.T) {
		declared := group.effective
		if again := effectiveCapabilities(group.conn.Capabilities(), group.profile); again != declared {
			t.Fatalf("effective capabilities changed from %+v to %+v", declared, again)
		}
		for _, field := range []struct {
			name  string
			value any
		}{
			{"PerMessageAck", declared.PerMessageAck},
			{"OrderedByKey", declared.OrderedByKey},
			{"OrderedByPartition", declared.OrderedByPartition},
			{"Fanout", int(declared.Fanout)},
			{"NativeDelay", declared.NativeDelay},
			{"NativeDeliveryCount", declared.NativeDeliveryCount},
			{"NativeDLQ", declared.NativeDLQ},
			{"ConsumerScaling", declared.ConsumerScaling},
			{"MaxMessageBytes", declared.MaxMessageBytes},
			{"MaxHeaderBytes", declared.MaxHeaderBytes},
			{"LagQueryable", declared.LagQueryable},
		} {
			group.capability(field.name, fmt.Sprint(field.value), "declared", "effective declaration reached the driver configuration")
		}
	})

	group.Check("publish-time fanout reaches every bound destination", func(t *testing.T) {
		got := strconv.Itoa(int(group.effective.Fanout))
		if group.effective.Fanout != driver.FanoutAtPublish {
			group.capability("Fanout/delivery", got, "denied", "the driver does not claim publish-time fanout")
			return
		}
		exchange, firstDest, secondDest := group.dest("capability.fanout.exchange"), group.dest("capability.fanout.first"), group.dest("capability.fanout.second")
		warmTopology(t, group, driver.TopologySpec{
			Exchanges:    []driver.ExchangeSpec{{Name: exchange, Kind: "fanout", Durable: true}},
			Destinations: []driver.DestinationSpec{{Name: firstDest, Durable: true}, {Name: secondDest, Durable: true}},
			Bindings:     []driver.BindingSpec{{Source: exchange, Destination: firstDest}, {Source: exchange, Destination: secondDest}},
			Effective:    group.effective,
		})
		producer, err := group.conn.Producer(group.ctx, driver.ProducerConfig{Effective: &group.effective})
		if err != nil {
			t.Fatalf("Producer fanout probe: %v", err)
		}
		t.Cleanup(func() {
			if err := producer.Close(group.ctx); err != nil {
				t.Errorf("close fanout probe producer: %v", err)
			}
		})
		t.Cleanup(func() {
			for _, dest := range []string{firstDest, secondDest} {
				if err := purgeIfSupported(group.ctx, group.conn, dest); err != nil {
					t.Errorf("purge fanout probe destination %q: %v", dest, err)
				}
			}
		})
		first, second := openConsumer(t, group, firstDest, 1), openConsumer(t, group, secondDest, 1)
		mustPublishMsgs(t, group, producer, driver.OutboundMessage{Destination: exchange, EntryPoint: true, Body: []byte("fanout-copy")})
		ackMessage(t, group, receiveBody(t, group, first, "fanout-copy"))
		ackMessage(t, group, receiveBody(t, group, second, "fanout-copy"))
		group.capability("Fanout/delivery", got, "claimed", "one publish reached both independent subscription destinations")
	})
}

func recordBoolCapability(group *groupContext, name string, value bool, evidence string) {
	status := "denied"
	if value {
		status = "claimed"
	}
	group.capability(name, strconv.FormatBool(value), status, evidence)
}
