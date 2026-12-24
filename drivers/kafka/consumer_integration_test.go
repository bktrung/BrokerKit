//go:build integration

package kafka

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/driver/conformance"
	"github.com/bktrung/brokerkit/internal/clock"
)

func openKafkaConsumerTest(t *testing.T, options map[string]string) (context.Context, *conn, *kadm.Client) {
	t.Helper()
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	opened, err := (Driver{}).Open(ctx, driver.Config{
		Endpoints: []string{kafkaEndpoint}, ClientID: "brokerkit-kafka-consumer-test", DriverOptions: options,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	c := opened.(*conn)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return ctx, c, kadm.NewClient(c.client)
}

func setupConsumerTopic(t *testing.T, label string, partitions int32) (context.Context, *conn, *kadm.Client, string, string) {
	t.Helper()
	ctx, c, admin := openKafkaAdminTest(t)
	topic, group := kafkaTestTopic(t, label), kafkaTestTopic(t, label+"-grp")
	cleanupKafkaTopics(t, admin, topic)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, ctx, topic, partitions)
	return ctx, c, admin, topic, group
}

func openTestConsumer(t *testing.T, ctx context.Context, c *conn, cfg driver.ConsumerConfig) driver.Consumer {
	t.Helper()
	if cfg.Effective == nil {
		caps := c.Capabilities()
		cfg.Effective = &caps
	}
	sub, err := c.Consumer(ctx, cfg)
	if err != nil {
		t.Fatalf("Consumer(%v): %v", cfg.Destinations, err)
	}
	t.Cleanup(func() { closeKafkaConsumer(sub) })
	return sub
}

func closeKafkaConsumer(value driver.Consumer) { value.(*consumer).client.Close() }

func ackOrFatal(t *testing.T, ctx context.Context, msg driver.InboundMessage) {
	t.Helper()
	if err := msg.Settle.Ack(ctx); err != nil {
		t.Fatalf("Ack(%q): %v", msg.Body, err)
	}
}

func publishKafkaMessage(t *testing.T, p driver.Producer, ctx context.Context, dest, body string) {
	t.Helper()
	if err := p.Publish(ctx, driver.OutboundMessage{Destination: dest, Body: []byte(body)}); err != nil {
		t.Fatalf("Publish(%q): %v", dest, err)
	}
}

func publishKafkaCount(t *testing.T, p driver.Producer, ctx context.Context, dest string, count int) {
	t.Helper()
	for i := range count {
		publishKafkaMessage(t, p, ctx, dest, fmt.Sprintf("%s-%d", dest, i))
	}
}

func receiveKafkaMessage(t *testing.T, sub driver.Consumer) driver.InboundMessage {
	t.Helper()
	return receiveKafkaMessageBefore(t, sub, time.Now().Add(10*time.Second))
}

func receiveKafkaMessageBefore(t *testing.T, sub driver.Consumer, deadline time.Time) driver.InboundMessage {
	t.Helper()
	timeout := max(time.Until(deadline), time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	select {
	case msg, ok := <-sub.Messages():
		if !ok {
			t.Fatal("Messages closed before delivery")
		}
		return msg
	case <-ctx.Done():
		t.Fatalf("receive message before deadline: %v", ctx.Err())
		return driver.InboundMessage{}
	}
}

func expectNoKafkaMessage(t *testing.T, sub driver.Consumer, duration time.Duration) {
	t.Helper()
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case msg, ok := <-sub.Messages():
		if ok {
			t.Fatalf("unexpected delivery while paused: dest=%q body=%q", msg.Destination, msg.Body)
		}
		t.Fatal("Messages closed while paused")
	case <-timer.C:
	}
}

func waitForDeferredPause(t *testing.T, value driver.Consumer, dest string) {
	t.Helper()
	c := value.(*consumer)
	key := partitionKey{destination: dest, partition: 0}
	waitForKafkaConsumerState(t, c, "head hold pause", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		_, paused := c.partitionPauses[key][partitionPauseHeadHold]
		return paused
	})
}

func waitForKafkaShares(t *testing.T, inspect func(context.Context, string) (conformance.BrokerView, error), ctx context.Context, shares map[string]int) {
	t.Helper()
	deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		ok := true
		for dest, share := range shares {
			if view, err := inspect(ctx, dest); err != nil || view.Unsettled != int64(share) {
				ok = false
				break
			}
		}
		if ok {
			return
		}
		select {
		case <-deadline.Done():
			t.Fatalf("prefetch shares did not saturate to %v", shares)
		case <-ticker.C:
		}
	}
}

func kafkaDistinctPartitions(msgs []driver.InboundMessage) int {
	seen := make(map[int32]struct{}, len(msgs))
	for _, m := range msgs {
		seen[m.Ref.Partition] = struct{}{}
	}
	return len(seen)
}

func newManualPartitionClient(t *testing.T, c *conn) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt(nil), append(c.clientOpts, kgo.RecordPartitioner(kgo.ManualPartitioner()))...)...)
	if err != nil {
		t.Fatalf("ManualPartitioner client: %v", err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func TestConsumerRequeueRedeliversInRun(t *testing.T) {
	ctx, c, _, topic, group := setupConsumerTopic(t, "consumer-requeue", 1)
	publishKafkaMessage(t, openTestProducer(t, ctx, c, c.Capabilities()), ctx, topic, "requeue")
	sub := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 1})

	first := receiveKafkaMessage(t, sub)
	want := append([]byte(nil), first.Body...)
	// A handler may change the body it was given. The redelivery must still carry the original
	// bytes.
	for i := range first.Body {
		first.Body[i] = 'x'
	}
	if err := sub.(driver.Pauser).Pause(topic); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	if err := first.Settle.Nack(ctx, driver.NackOptions{Requeue: true}); err != nil {
		t.Fatalf("Nack(requeue): %v", err)
	}
	expectNoKafkaMessage(t, sub, 200*time.Millisecond)
	if err := sub.(driver.Pauser).Resume(topic); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	again := receiveKafkaMessage(t, sub)
	if again.Ref.Offset != first.Ref.Offset || !bytes.Equal(again.Body, want) {
		t.Fatalf("redelivery = o%d %q, want o%d %q", again.Ref.Offset, again.Body, first.Ref.Offset, want)
	}
	ackOrFatal(t, ctx, again)
	if err := sub.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// The second control record arrives while the deferred one is held. It shows that the consumer
// is still reading, so the silence after it comes from the hold.
func TestConsumerDefersFutureRecordWithPositiveControl(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	deferred, control, group := kafkaTestTopic(t, "def-ctrl"), kafkaTestTopic(t, "def-pos"), kafkaTestTopic(t, "def-grp")
	cleanupKafkaTopics(t, admin, deferred, control)
	cleanupKafkaGroups(t, admin, group)
	const delay = 2 * time.Second
	if _, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: deferred, Delay: delay}, {Name: control}}, Effective: c.Capabilities(),
	}); err != nil {
		t.Fatalf("EnsureTopology: %v", err)
	}
	p := openTestProducer(t, ctx, c, c.Capabilities())
	sub := openTestConsumer(t, ctx, c, driver.ConsumerConfig{
		Group: group, Destinations: []string{deferred, control}, Prefetch: 2,
		Delays: map[string]time.Duration{deferred: delay},
	})
	if err := p.Publish(ctx,
		driver.OutboundMessage{Destination: control, Body: []byte("control")},
		driver.OutboundMessage{Destination: control, Body: []byte("control")},
	); err != nil {
		t.Fatalf("Publish(control): %v", err)
	}
	m1 := receiveKafkaMessage(t, sub)
	if m1.Destination != control {
		t.Fatalf("first = %q, want control %q", m1.Destination, control)
	}
	ackOrFatal(t, ctx, m1)
	due := clock.NewReal().Now().Add(delay)
	publishKafkaMessage(t, p, ctx, deferred, "deferred")
	m2 := receiveKafkaMessage(t, sub)
	if m2.Destination != control || string(m2.Body) != "control" {
		t.Fatalf("second = %+v, want control", m2)
	}
	ackOrFatal(t, ctx, m2)
	expectNoKafkaMessage(t, sub, 150*time.Millisecond)
	dm := receiveKafkaMessageBefore(t, sub, due.Add(2*time.Second))
	if dm.Destination != deferred || dm.ReceivedAt.Before(due) {
		t.Fatalf("deferred = %+v, want %q >= %s", dm, deferred, due)
	}
	ackOrFatal(t, ctx, dm)
}

func TestConsumerLoneDeferredRecordArrivesAtDueTime(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	topic, group := kafkaTestTopic(t, "def-lone"), kafkaTestTopic(t, "def-lone-grp")
	cleanupKafkaTopics(t, admin, topic)
	cleanupKafkaGroups(t, admin, group)
	const delay = 2 * time.Second
	if _, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: topic, Delay: delay}}, Effective: c.Capabilities(),
	}); err != nil {
		t.Fatalf("EnsureTopology: %v", err)
	}
	p := openTestProducer(t, ctx, c, c.Capabilities())
	sub := openTestConsumer(t, ctx, c, driver.ConsumerConfig{
		Group: group, Destinations: []string{topic}, Prefetch: 1, Delays: map[string]time.Duration{topic: delay},
	})
	due := clock.NewReal().Now().Add(delay)
	publishKafkaMessage(t, p, ctx, topic, "lone")

	dCtx, cancel := context.WithDeadline(context.Background(), due.Add(5*time.Second))
	defer cancel()
	for {
		select {
		case msg := <-sub.Messages():
			if msg.ReceivedAt.Before(due) {
				t.Fatalf("delivery at %s, want >= %s", msg.ReceivedAt, due)
			}
			ackOrFatal(t, ctx, msg)
			return
		case err := <-sub.Errors():
			if kind, ok := driver.Classify(err); ok && kind == driver.KindNotification {
				continue
			}
			t.Fatalf("consumer error: %v", err)
		case <-dCtx.Done():
			t.Fatalf("receive before deadline: %v", dCtx.Err())
		}
	}
}

// One partition, so both records share a queue. The requeued record must go back to the front of
// it.
func TestConsumerRequeueIsDeliveredAheadOfTheQueuedRecords(t *testing.T) {
	ctx, c, _, topic, group := setupConsumerTopic(t, "def-requeue", 1)
	const delay = 500 * time.Millisecond
	if _, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: topic, Partitions: 1, Delay: delay}}, Effective: c.Capabilities(),
	}); err != nil {
		t.Fatalf("EnsureTopology: %v", err)
	}
	p := openTestProducer(t, ctx, c, c.Capabilities())
	sub := openTestConsumer(t, ctx, c, driver.ConsumerConfig{
		Group: group, Destinations: []string{topic}, Prefetch: 2, Delays: map[string]time.Duration{topic: delay},
	})
	firstDue := clock.NewReal().Now().Add(delay)
	publishKafkaMessage(t, p, ctx, topic, "first")
	secondDue := clock.NewReal().Now().Add(delay)
	publishKafkaMessage(t, p, ctx, topic, "second")
	waitForDeferredPause(t, sub, topic)
	expectNoKafkaMessage(t, sub, 150*time.Millisecond)

	first := receiveKafkaMessageBefore(t, sub, firstDue.Add(2*time.Second))
	if err := first.Settle.Nack(ctx, driver.NackOptions{Requeue: true}); err != nil {
		t.Fatalf("Nack(first): %v", err)
	}
	offsets := make([]int64, 2)
	for i := range 2 {
		msg := receiveKafkaMessageBefore(t, sub, secondDue.Add(2*time.Second))
		offsets[i] = msg.Ref.Offset
		ackOrFatal(t, ctx, msg)
	}
	if offsets[0] != first.Ref.Offset || offsets[1] != first.Ref.Offset+1 {
		t.Fatalf("offsets = %v, want [%d %d]", offsets, first.Ref.Offset, first.Ref.Offset+1)
	}
}

func TestConsumerCommittedPrefixRestartsAtBase(t *testing.T) {
	ctx, c1, _, topic, group := setupConsumerTopic(t, "prefix-restart", 1)
	publishKafkaCount(t, openTestProducer(t, ctx, c1, c1.Capabilities()), ctx, topic, 3)

	s1, err := c1.Consumer(ctx, driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 3, Effective: new(c1.Capabilities())})
	if err != nil {
		t.Fatalf("Consumer 1: %v", err)
	}
	ackOrFatal(t, ctx, receiveKafkaMessage(t, s1))
	// Closing the client under the consumer stands in for a crash: no drain and no final commit.
	s1.(*consumer).client.Close()

	opened, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{kafkaEndpoint}, ClientID: "brokerkit-kafka-prefix-restart"})
	if err != nil {
		t.Fatalf("Open 2: %v", err)
	}
	c2 := opened.(*conn)
	t.Cleanup(func() { _ = c2.Close(context.Background()) })
	s2 := openTestConsumer(t, ctx, c2, driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 3})
	for _, want := range []int64{1, 2} {
		msg := receiveKafkaMessage(t, s2)
		if msg.Ref.Offset != want {
			t.Fatalf("offset = %d, want %d", msg.Ref.Offset, want)
		}
		ackOrFatal(t, ctx, msg)
	}
	if err := s2.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestConsumerIntake(t *testing.T) {
	ctx, c, _, topic, group := setupConsumerTopic(t, "intake", 1)
	p := openTestProducer(t, ctx, c, c.Capabilities())
	if err := p.Publish(ctx, driver.OutboundMessage{
		Destination: topic, Key: []byte("key"), Headers: []driver.Header{{Key: "header", Value: []byte("value")}}, Body: []byte("body"),
	}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	sub := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 1})
	msg := receiveKafkaMessage(t, sub)
	if msg.Destination != topic || !bytes.Equal(msg.Key, []byte("key")) || !bytes.Equal(msg.Body, []byte("body")) {
		t.Fatalf("identity mismatch: %+v", msg)
	}
	if len(msg.Headers) != 1 || msg.Headers[0].Key != "header" || !bytes.Equal(msg.Headers[0].Value, []byte("value")) {
		t.Fatalf("headers = %#v", msg.Headers)
	}
	if msg.Ref.Partition != 0 || msg.Ref.Offset != 0 || msg.Ref.Tag != 0 || msg.Ref.Raw == "" || msg.DeliveryCount != -1 || msg.ReceivedAt.IsZero() || msg.Settle == nil {
		t.Fatalf("unexpected metadata: %+v", msg)
	}
	ackOrFatal(t, ctx, msg)
	if err := sub.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestConsumerPauseResume(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	first, second, group := kafkaTestTopic(t, "pause-1"), kafkaTestTopic(t, "pause-2"), kafkaTestTopic(t, "pause-grp")
	cleanupKafkaTopics(t, admin, first, second)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, ctx, first, 1)
	createKafkaTopic(t, admin, ctx, second, 1)
	p := openTestProducer(t, ctx, c, c.Capabilities())
	sub := openTestConsumer(t, ctx, c, driver.ConsumerConfig{
		Group: group, Destinations: []string{first, second}, Prefetch: 2, PerDestination: map[string]int{first: 1, second: 1},
	})

	if err := sub.(driver.Pauser).Pause(first); err != nil {
		t.Fatalf("Pause(first): %v", err)
	}
	publishKafkaMessage(t, p, ctx, first, "first-paused")
	publishKafkaMessage(t, p, ctx, second, "second-active")
	active := receiveKafkaMessage(t, sub)
	if active.Destination != second {
		t.Fatalf("active = %q, want %q", active.Destination, second)
	}
	if err := sub.(driver.Pauser).Pause(second); err != nil {
		t.Fatalf("Pause(second): %v", err)
	}
	ackOrFatal(t, ctx, active)
	expectNoKafkaMessage(t, sub, 300*time.Millisecond)
	if err := sub.(driver.Pauser).Resume(second); err != nil {
		t.Fatalf("Resume(second): %v", err)
	}
	if err := sub.(driver.Pauser).Resume(first); err != nil {
		t.Fatalf("Resume(first): %v", err)
	}
	resumed := receiveKafkaMessage(t, sub)
	if resumed.Destination != first {
		t.Fatalf("resumed = %q, want %q", resumed.Destination, first)
	}
	ackOrFatal(t, ctx, resumed)

	if err := sub.(driver.Pauser).Pause(); err != nil {
		t.Fatalf("Pause(all): %v", err)
	}
	publishKafkaMessage(t, p, ctx, first, "first-all")
	publishKafkaMessage(t, p, ctx, second, "second-all")
	expectNoKafkaMessage(t, sub, 300*time.Millisecond)
	if err := sub.(driver.Pauser).Resume(); err != nil {
		t.Fatalf("Resume(all): %v", err)
	}
	seen := map[string]bool{}
	for range 2 {
		m := receiveKafkaMessage(t, sub)
		seen[m.Destination] = true
		ackOrFatal(t, ctx, m)
	}
	if !seen[first] || !seen[second] {
		t.Fatalf("seen = %v, want both", seen)
	}
	if err := sub.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestConsumerGroupIdentityIsPerConsumer(t *testing.T) {
	ctx, c, admin, topic, _ := setupConsumerTopic(t, "group-identity", 1)
	publishKafkaMessage(t, openTestProducer(t, ctx, c, c.Capabilities()), ctx, topic, "retained")
	s1 := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{topic}, Prefetch: 1})
	cleanupKafkaGroups(t, admin, s1.(*consumer).group)
	ackOrFatal(t, ctx, receiveKafkaMessage(t, s1))

	s2 := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{topic}, Prefetch: 1})
	cleanupKafkaGroups(t, admin, s2.(*consumer).group)
	if lag, err := s2.Lag(ctx); err != nil || lag[topic] != 1 {
		t.Fatalf("Lag(B) = (%v, %v), want 1", lag, err)
	}
	if err := s1.Stop(ctx); err != nil {
		t.Fatalf("Stop(A): %v", err)
	}
	ackOrFatal(t, ctx, receiveKafkaMessage(t, s2))
	if err := s2.Stop(ctx); err != nil {
		t.Fatalf("Stop(B): %v", err)
	}
}

func assertExclusiveRefused(t *testing.T, err error) {
	t.Helper()
	if kind, ok := driver.Classify(err); err == nil || !ok || kind != driver.KindFatal || !strings.Contains(strings.ToLower(err.Error()), "exclusive") {
		t.Fatalf("exclusive error = %v (kind=%v ok=%t)", err, kind, ok)
	}
}

func TestConsumerExclusiveAdmissionAndRelease(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	t1, t2 := kafkaTestTopic(t, "excl-1"), kafkaTestTopic(t, "excl-2")
	cleanupKafkaTopics(t, admin, t1, t2)
	createKafkaTopic(t, admin, ctx, t1, 1)
	createKafkaTopic(t, admin, ctx, t2, 1)
	newSub := func(t *testing.T, dests []string, ordering driver.Ordering) driver.Consumer {
		t.Helper()
		v, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: dests, Prefetch: len(dests), Ordering: ordering, Effective: new(c.Capabilities())})
		if err != nil {
			t.Fatalf("Consumer(%v, ordering=%d): %v", dests, ordering, err)
		}
		t.Cleanup(func() { _ = v.Stop(ctx) })
		return v
	}
	t.Run("matrix", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			a, b    []string
			aEx, bX driver.Ordering
			refuse  bool
		}{
			{name: "excl-excl", a: []string{t1}, b: []string{t1}, aEx: driver.OrderingKey, bX: driver.OrderingKey, refuse: true},
			{name: "excl-nonexcl", a: []string{t1}, b: []string{t1}, aEx: driver.OrderingKey, refuse: true},
			{name: "nonexcl-excl", a: []string{t1}, b: []string{t1}, bX: driver.OrderingKey, refuse: true},
			{name: "multi-overlap", a: []string{t1, t2}, b: []string{t2}, aEx: driver.OrderingKey, refuse: true},
			{name: "nonexcl-share", a: []string{t1}, b: []string{t1}},
			{name: "excl-disjoint", a: []string{t1}, b: []string{t2}, aEx: driver.OrderingKey, bX: driver.OrderingKey},
		} {
			t.Run(tc.name, func(t *testing.T) {
				newSub(t, tc.a, tc.aEx)
				v, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: tc.b, Prefetch: len(tc.b), Ordering: tc.bX, Effective: new(c.Capabilities())})
				if tc.refuse {
					assertExclusiveRefused(t, err)
					return
				}
				if err != nil {
					t.Fatalf("Consumer: %v", err)
				}
				t.Cleanup(func() { _ = v.Stop(ctx) })
			})
		}
	})
	t.Run("distinct named groups allowed on same topic", func(t *testing.T) {
		g1 := kafkaTestTopic(t, "excl-g1")
		g2 := kafkaTestTopic(t, "excl-g2")
		v1, err := c.Consumer(ctx, driver.ConsumerConfig{Group: g1, Destinations: []string{t1}, Prefetch: 1, Ordering: driver.OrderingKey, Effective: new(c.Capabilities())})
		if err != nil {
			t.Fatalf("Consumer(g1): %v", err)
		}
		t.Cleanup(func() { _ = v1.Stop(ctx) })
		v2, err := c.Consumer(ctx, driver.ConsumerConfig{Group: g2, Destinations: []string{t1}, Prefetch: 1, Ordering: driver.OrderingKey, Effective: new(c.Capabilities())})
		if err != nil {
			t.Fatalf("Consumer(g2): %v", err)
		}
		t.Cleanup(func() { _ = v2.Stop(ctx) })
		if _, err := c.Consumer(ctx, driver.ConsumerConfig{Group: g1, Destinations: []string{t1}, Prefetch: 1, Ordering: driver.OrderingKey, Effective: new(c.Capabilities())}); err == nil {
			t.Fatal("a second key-ordered consumer of the same group should be refused")
		} else {
			assertExclusiveRefused(t, err)
		}
	})
	t.Run("separate connections independent", func(t *testing.T) {
		newSub(t, []string{t1}, driver.OrderingKey)
		opened, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{kafkaEndpoint}, ClientID: "bk-excl-2"})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		c2 := opened.(*conn)
		t.Cleanup(func() { _ = c2.Close(ctx) })
		v, err := c2.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{t1}, Prefetch: 1, Ordering: driver.OrderingKey, Effective: new(c2.Capabilities())})
		if err != nil {
			t.Fatalf("Consumer 2: %v", err)
		}
		t.Cleanup(func() { _ = v.Stop(ctx) })
	})
	t.Run("release frees claim", func(t *testing.T) {
		first := newSub(t, []string{t1}, driver.OrderingKey)
		if err := first.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		newSub(t, []string{t1}, driver.OrderingKey)
	})
	t.Run("concurrent admits one", func(t *testing.T) {
		const n = 8
		type res struct {
			v   driver.Consumer
			err error
		}
		ch := make(chan res, n)
		var wg sync.WaitGroup
		for range n {
			wg.Go(func() {
				v, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{t1}, Prefetch: 1, Ordering: driver.OrderingKey, Effective: new(c.Capabilities())})
				ch <- res{v: v, err: err}
			})
		}
		wg.Wait()
		close(ch)
		var admitted []driver.Consumer
		for r := range ch {
			if r.err != nil {
				assertExclusiveRefused(t, r.err)
				continue
			}
			t.Cleanup(func() { _ = r.v.Stop(ctx) })
			admitted = append(admitted, r.v)
		}
		if len(admitted) != 1 {
			t.Fatalf("admitted = %d, want 1", len(admitted))
		}
	})
}

func TestConsumerStopRefusesOutstanding(t *testing.T) {
	ctx, c, _, topic, group := setupConsumerTopic(t, "stop-outstanding", 1)
	publishKafkaMessage(t, openTestProducer(t, ctx, c, c.Capabilities()), ctx, topic, "outstanding")
	sub := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 1})
	msg := receiveKafkaMessage(t, sub)
	if err := sub.Stop(ctx); !errors.Is(err, driver.ErrResourcesOutstanding) {
		t.Fatalf("Stop() = %v, want ErrResourcesOutstanding", err)
	}
	ackOrFatal(t, ctx, msg)
	if err := sub.Stop(ctx); err != nil {
		t.Fatalf("Stop after Ack: %v", err)
	}
}

func TestConsumerPrefetchBound(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	first, second, group := kafkaTestTopic(t, "pf-1"), kafkaTestTopic(t, "pf-2"), kafkaTestTopic(t, "pf-grp")
	cleanupKafkaTopics(t, admin, first, second)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, ctx, first, 1)
	createKafkaTopic(t, admin, ctx, second, 1)
	p := openTestProducer(t, ctx, c, c.Capabilities())
	publishKafkaCount(t, p, ctx, first, 4)
	publishKafkaCount(t, p, ctx, second, 4)
	sub := openTestConsumer(t, ctx, c, driver.ConsumerConfig{
		Group: group, Destinations: []string{first, second}, Prefetch: 2, PerDestination: map[string]int{first: 1, second: 1},
	})
	inspect, err := kafkaInspector(c)
	if err != nil {
		t.Fatalf("Inspector: %v", err)
	}
	waitForKafkaShares(t, inspect, ctx, map[string]int{first: 1, second: 1})

	msgs := []driver.InboundMessage{receiveKafkaMessage(t, sub), receiveKafkaMessage(t, sub)}
	if msgs[0].Destination == msgs[1].Destination {
		t.Fatalf("initial deliveries same destination %q", msgs[0].Destination)
	}
	ackOrFatal(t, ctx, msgs[0])
	rel := receiveKafkaMessage(t, sub)
	if rel.Destination != msgs[0].Destination {
		t.Fatalf("refill = %q, want %q", rel.Destination, msgs[0].Destination)
	}
	ackOrFatal(t, ctx, rel)
	ackOrFatal(t, ctx, msgs[1])
	rel2 := receiveKafkaMessage(t, sub)
	for rel2.Destination != msgs[1].Destination {
		ackOrFatal(t, ctx, rel2)
		rel2 = receiveKafkaMessage(t, sub)
	}
	ackOrFatal(t, ctx, rel2)
	if err := sub.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	for range 8 {
		v1, e1 := inspect(ctx, first)
		v2, e2 := inspect(ctx, second)
		if e1 != nil || e2 != nil {
			t.Fatalf("inspect errs: %v %v", e1, e2)
		}
		if v1.Unsettled+v2.Unsettled == 0 {
			break
		}
		ackOrFatal(t, ctx, receiveKafkaMessage(t, sub))
	}
	if err := sub.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// A partition carries one unsettled delivery at a time, so a share of three needs three
// partitions. The second destination must drain completely while the first still holds its one
// slot, which shows that neither share borrows from the other.
func TestConsumerPerDestinationShareRefillsOnSettlement(t *testing.T) {
	const (
		secondParts   = 3
		firstRecords  = 3
		secondRecords = 3
	)
	ctx, c, admin := openKafkaAdminTest(t)
	first, second, group := kafkaTestTopic(t, "refill-1"), kafkaTestTopic(t, "refill-2"), kafkaTestTopic(t, "refill-grp")
	cleanupKafkaTopics(t, admin, first, second)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, ctx, first, 1)
	createKafkaTopic(t, admin, ctx, second, secondParts)
	sub := openTestConsumer(t, ctx, c, driver.ConsumerConfig{
		Group: group, Destinations: []string{first, second}, Prefetch: 4, PerDestination: map[string]int{first: 1, second: secondParts},
	})
	pub := newManualPartitionClient(t, c)
	for dest, spec := range map[string][2]int32{first: {1, firstRecords}, second: {secondParts, secondRecords}} {
		for p := range spec[0] {
			for i := range spec[1] {
				if err := pub.ProduceSync(ctx, &kgo.Record{Topic: dest, Partition: p, Value: fmt.Appendf(nil, "%s-%d-%d", dest, p, i)}).FirstErr(); err != nil {
					t.Fatalf("ProduceSync: %v", err)
				}
			}
		}
	}
	inspect, err := kafkaInspector(c)
	if err != nil {
		t.Fatalf("Inspector: %v", err)
	}
	waitForKafkaShares(t, inspect, ctx, map[string]int{first: 1, second: secondParts})
	initial := map[string][]driver.InboundMessage{}
	for range 4 {
		m := receiveKafkaMessage(t, sub)
		initial[m.Destination] = append(initial[m.Destination], m)
	}
	if len(initial[first]) != 1 || len(initial[second]) != secondParts || kafkaDistinctPartitions(initial[second]) != secondParts {
		t.Fatalf("initial distribution = first:%d second:%d parts:%d", len(initial[first]), len(initial[second]), kafkaDistinctPartitions(initial[second]))
	}
	ackOrFatal(t, ctx, initial[first][0])
	ackOrFatal(t, ctx, initial[second][0])
	deadline := clock.NewReal().Now().Add(2 * time.Second)
	refills := map[string]driver.InboundMessage{}
	for range 2 {
		m := receiveKafkaMessageBefore(t, sub, deadline)
		refills[m.Destination] = m
	}
	ackOrFatal(t, ctx, refills[second])
	for _, m := range initial[second][1:] {
		ackOrFatal(t, ctx, m)
	}
	for range secondParts*secondRecords - (secondParts + 1) {
		m := receiveKafkaMessageBefore(t, sub, deadline)
		if m.Destination != second {
			t.Fatalf("expected drain on %q, got %q", second, m.Destination)
		}
		ackOrFatal(t, ctx, m)
	}
	ackOrFatal(t, ctx, refills[first])
	final := receiveKafkaMessageBefore(t, sub, clock.NewReal().Now().Add(2*time.Second))
	if final.Destination != first {
		t.Fatalf("final = %q, want %q", final.Destination, first)
	}
	ackOrFatal(t, ctx, final)
	if err := sub.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestConsumerReleaseLifecycleAndFencing(t *testing.T) {
	t.Run("abandons unsettled closes and fences late ack", func(t *testing.T) {
		ctx, c, _, topic, group := setupConsumerTopic(t, "release-abandons", 1)
		publishKafkaMessage(t, openTestProducer(t, ctx, c, c.Capabilities()), ctx, topic, "payload")
		sub := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 1})
		msg := receiveKafkaMessage(t, sub)
		if err := sub.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		select {
		case _, ok := <-sub.Messages():
			if ok {
				t.Fatal("Messages still open after Release")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Messages close")
		}
		if err := msg.Settle.Ack(ctx); !errors.Is(err, ErrRevoked) {
			t.Fatalf("late Ack = %v, want ErrRevoked", err)
		}
		recv := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 1})
		redelivered := receiveKafkaMessage(t, recv)
		if string(redelivered.Body) != "payload" {
			t.Fatalf("redelivered = %q, want payload", redelivered.Body)
		}
		ackOrFatal(t, ctx, redelivered)
		if err := recv.Stop(ctx); err != nil {
			t.Fatalf("Stop: %v", err)
		}
	})
	t.Run("idempotency and mutual stop safety", func(t *testing.T) {
		ctx, c, _, topic, group := setupConsumerTopic(t, "release-idempotent", 1)
		s1 := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 1})
		if err := s1.Release(ctx); err != nil {
			t.Fatalf("Release 1: %v", err)
		}
		if err := s1.Release(ctx); err != nil {
			t.Fatalf("Release 2: %v", err)
		}
		if err := s1.Stop(ctx); err != nil {
			t.Fatalf("Stop after Release: %v", err)
		}
		s2 := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 1})
		if err := s2.Stop(ctx); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if err := s2.Release(ctx); err != nil {
			t.Fatalf("Release after Stop: %v", err)
		}
	})
}

func TestConsumerDrainSaturatedEmitDoesNotDeliverAfterDrain(t *testing.T) {
	ctx, c, _, topic, group := setupConsumerTopic(t, "drain-saturated", 1)
	p := openTestProducer(t, ctx, c, c.Capabilities())
	sub := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 1})
	cc := sub.(*consumer)
	// Fill the channel so the next delivery blocks in its send. Drain must stop that send, not
	// wait for a reader or let the record out later.
	cc.messages <- driver.InboundMessage{Destination: topic, Body: []byte("prefilled")}
	publishKafkaMessage(t, p, ctx, topic, "parked-record")
	waitForKafkaConsumerState(t, cc, "sender parked mid-send", func() bool {
		cc.mu.Lock()
		defer cc.mu.Unlock()
		return len(cc.settlers) == 1 && len(cc.messages) == cap(cc.messages)
	})
	dCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	drainErr := sub.Drain(dCtx)
	select {
	case msg, ok := <-cc.messages:
		if !ok || string(msg.Body) != "prefilled" {
			t.Fatalf("got %v (ok=%t), want prefilled", msg, ok)
		}
	default:
		t.Fatal("missing prefilled message")
	}
	expectNoKafkaMessage(t, sub, 100*time.Millisecond)
	if drainErr != nil {
		t.Fatalf("Drain: %v", drainErr)
	}
}

// Each partition has a settled record followed by an unsettled one. After the rebalance the new
// owner must start at exactly the unsettled record, the old owner must be refused for it, and
// the partition that did not move must still settle its held delivery.
func TestConsumerRealRebalanceOwnershipTransfer(t *testing.T) {
	ctx, connection, _, topic, group := setupConsumerTopic(t, "rebalance-real", 2)
	manual := newManualPartitionClient(t, connection)
	produceSync := func(part int32, body string) {
		if err := manual.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: part, Value: []byte(body)}).FirstErr(); err != nil {
			t.Fatalf("ProduceSync p%d (%s): %v", part, body, err)
		}
	}
	for p := range int32(2) {
		produceSync(p, fmt.Sprintf("p%d-settled-lower", p))
		produceSync(p, fmt.Sprintf("p%d-unsettled-abandoned", p))
	}
	newDyn := func() driver.Consumer {
		sub, err := newConsumer(ctx, &conn{
			client: connection.client, clientOpts: connection.clientOpts,
			driverOptions: map[string]string{"kafka.staticMembership": "false"}, rebalanceDrainTimeout: 200 * time.Millisecond,
			caps: connection.caps, info: connection.info, consumers: make(map[*consumer]struct{}),
		}, driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 10, Effective: new(connection.Capabilities())})
		if err != nil {
			t.Fatalf("newConsumer: %v", err)
		}
		t.Cleanup(func() { closeKafkaConsumer(sub) })
		return sub
	}
	c1 := newDyn()
	abandon := map[int32]driver.InboundMessage{}
	settled := 0
	for settled < 2 || len(abandon) < 2 {
		msg := receiveKafkaMessageBefore(t, c1, time.Now().Add(15*time.Second))
		if strings.HasSuffix(string(msg.Body), "settled-lower") {
			ackOrFatal(t, ctx, msg)
			settled++
		} else {
			abandon[msg.Ref.Partition] = msg
		}
	}
	c2 := newDyn()
	c2First := receiveKafkaMessageBefore(t, c2, time.Now().Add(15*time.Second))
	reassigned := c2First.Ref.Partition
	staying := 1 - reassigned
	if want := fmt.Sprintf("p%d-unsettled-abandoned", reassigned); string(c2First.Body) != want {
		t.Fatalf("C2 first = %q, want %q", c2First.Body, want)
	}
	if err := abandon[reassigned].Settle.Ack(ctx); !errors.Is(err, ErrRevoked) {
		t.Fatalf("departing Ack = %v, want ErrRevoked", err)
	}
	ackOrFatal(t, ctx, c2First)
	produceSync(reassigned, fmt.Sprintf("p%d-later-body", reassigned))
	produceSync(staying, fmt.Sprintf("p%d-later-body", staying))

	c2Second := receiveKafkaMessageBefore(t, c2, time.Now().Add(15*time.Second))
	if want := fmt.Sprintf("p%d-later-body", reassigned); string(c2Second.Body) != want {
		t.Fatalf("C2 second = %q, want %q", c2Second.Body, want)
	}
	ackOrFatal(t, ctx, c2Second)
	ackOrFatal(t, ctx, abandon[staying])
	c1Later := receiveKafkaMessage(t, c1)
	if want := fmt.Sprintf("p%d-later-body", staying); string(c1Later.Body) != want {
		t.Fatalf("C1 later = %q, want %q", c1Later.Body, want)
	}
	ackOrFatal(t, ctx, c1Later)
}

func TestConsumerRealRebalanceNoGoroutineOrTimerLeak(t *testing.T) {
	ctx, c, _, topic, group := setupConsumerTopic(t, "rebalance-leak", 2)
	cfg := driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 1}
	c1 := openTestConsumer(t, ctx, c, cfg)
	waitOwned := func(sub driver.Consumer, label string) {
		waitForKafkaConsumerState(t, sub.(*consumer), label, func() bool {
			cc := sub.(*consumer)
			cc.mu.Lock()
			defer cc.mu.Unlock()
			return len(cc.owned) > 0
		})
	}
	waitOwned(c1, "C1 join")
	time.Sleep(100 * time.Millisecond)
	base := runtime.NumGoroutine()
	// A leak adds goroutines in every cycle. Counts that go up and down are only noise.
	counts := make([]int, 4)
	for i := range counts {
		c2, err := c.Consumer(ctx, driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 1, Effective: new(c.Capabilities())})
		if err != nil {
			t.Fatalf("Consumer C2: %v", err)
		}
		waitOwned(c2, "C2 join")
		closeKafkaConsumer(c2)
		time.Sleep(100 * time.Millisecond)
		counts[i] = runtime.NumGoroutine()
	}
	final := runtime.NumGoroutine()
	if counts[1] > counts[0] && counts[2] > counts[1] && counts[3] > counts[2] {
		t.Fatalf("monotone goroutine growth: %v", counts)
	}
	if diff := final - base; diff > 3 {
		t.Fatalf("goroutine growth %d -> %d (delta %d)", base, final, diff)
	}
}

func staticGroupAssignment(t *testing.T, ctx context.Context, admin *kadm.Client, group, instance string) (bool, int) {
	t.Helper()
	described, err := admin.DescribeGroups(ctx, group)
	if err != nil {
		t.Fatalf("DescribeGroups(%q): %v", group, err)
	}
	detail, ok := described[group]
	if !ok || (detail.Err != nil && !errors.Is(detail.Err, kerr.GroupIDNotFound)) {
		t.Fatalf("DescribeGroups(%q) = %+v (ok=%t)", group, detail, ok)
	}
	for _, m := range detail.Members {
		if m.InstanceID == nil || *m.InstanceID != instance {
			continue
		}
		assigned := 0
		if a, ok := m.Assigned.AsConsumer(); ok {
			for _, tp := range a.Topics {
				assigned += len(tp.Partitions)
			}
		}
		return true, assigned
	}
	return false, 0
}

// A drained static member stops polling, but its client keeps heartbeating. Unless the drain
// gives up the assignment, nobody reads those partitions until the client closes and the session
// expires.
func TestConsumerStaticDrainGivesUpAssignment(t *testing.T) {
	ctx, connection, admin, topic, group := setupConsumerTopic(t, "static-drain", 2)
	const instance = "static-drain-member"
	c, err := newConsumer(ctx, &conn{
		client: connection.client, clientOpts: connection.clientOpts,
		driverOptions: map[string]string{"kafka.staticMembership": "true"}, rebalanceDrainTimeout: time.Second,
		caps: connection.caps, info: connection.info, instanceID: instance, consumers: make(map[*consumer]struct{}),
	}, driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 2, Effective: new(connection.Capabilities())})
	if err != nil {
		t.Fatalf("newConsumer: %v", err)
	}
	t.Cleanup(func() {
		relCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := c.Release(relCtx); err != nil {
			t.Errorf("Release: %v", err)
		}
	})
	// The member must hold a partition first, or the check after the drain would pass without
	// testing anything.
	deadline := time.Now().Add(20 * time.Second)
	for {
		if _, assigned := staticGroupAssignment(t, ctx, admin, group, instance); assigned > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("static member never held a partition")
		}
		time.Sleep(250 * time.Millisecond)
	}
	dCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := c.Drain(dCtx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	// A wrong re-join would follow the next heartbeat. The client sends one every 3s, so this
	// window covers several.
	for until := time.Now().Add(10 * time.Second); time.Now().Before(until); time.Sleep(250 * time.Millisecond) {
		if present, assigned := staticGroupAssignment(t, ctx, admin, group, instance); present && assigned > 0 {
			t.Fatalf("drained static member reassigned %d partitions", assigned)
		}
	}
}

func TestConsumerBudgetRefusedRecordsResumeOnAck(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	ready, parked, group := kafkaTestTopic(t, "pend-ready"), kafkaTestTopic(t, "pend-parked"), kafkaTestTopic(t, "pend-grp")
	cleanupKafkaTopics(t, admin, ready, parked)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, ctx, ready, 1)
	createKafkaTopic(t, admin, ctx, parked, 1)
	// Long enough that the parked record never comes due and its partition stays held
	// throughout.
	const parkedDelay = time.Hour
	if _, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: parked, Delay: parkedDelay}, {Name: ready}}, Effective: c.Capabilities(),
	}); err != nil {
		t.Fatalf("EnsureTopology: %v", err)
	}
	p := openTestProducer(t, ctx, c, c.Capabilities())
	sub := openTestConsumer(t, ctx, c, driver.ConsumerConfig{
		Group: group, Destinations: []string{parked, ready}, Prefetch: 2,
		PerDestination: map[string]int{parked: 1, ready: 1}, Delays: map[string]time.Duration{parked: parkedDelay},
	})
	publishKafkaMessage(t, p, ctx, parked, "parked")
	waitForDeferredPause(t, sub, parked)
	if err := sub.(driver.Pauser).Pause(ready); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	// The records arrive while the destination is paused and its budget is one, so after the
	// resume each Ack has to admit the next.
	publishKafkaCount(t, p, ctx, ready, 4)
	if err := sub.(driver.Pauser).Resume(ready); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	for range 4 {
		msg := receiveKafkaMessageBefore(t, sub, clock.NewReal().Now().Add(3*time.Second))
		if msg.Destination != ready {
			t.Fatalf("destination = %q, want %q", msg.Destination, ready)
		}
		ackOrFatal(t, ctx, msg)
	}
	if err := sub.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}
