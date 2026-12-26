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
	"sync/atomic"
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

func closeKafkaConsumer(value driver.Consumer) {
	c := value.(*consumer)
	c.stopRecommit()
	c.client.Close()
}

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
		o := c.owned[key]
		return o != nil && !o.heldUntil.IsZero() && o.paused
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

// The second control record arrives while the deferred one is held. It shows that the consumer
// is still reading, so the silence after it comes from the hold.
func TestConsumerDefersFutureRecordWithPositiveControl(t *testing.T) {
	t.Parallel()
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

// One partition, so both records share a queue. The requeued record must go back to the front of
// it.
func TestConsumerRequeueIsDeliveredAheadOfTheQueuedRecords(t *testing.T) {
	t.Parallel()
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
		Ordering: driver.OrderingPartition,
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
	t.Parallel()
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

func TestConsumerGroupIdentityIsPerConsumer(t *testing.T) {
	t.Parallel()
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

// TestReserveConsumerExclusiveScopedByGroup covers which consumers conflict. This one covers how long
// a claim lasts, and that it belongs to one connection.
func TestConsumerExclusiveAdmissionAndRelease(t *testing.T) {
	t.Parallel()
	ctx, c, _, topic, _ := setupConsumerTopic(t, "excl", 1)
	open := func(t *testing.T, c *conn) (driver.Consumer, error) {
		sub, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{topic}, Prefetch: 1, Ordering: driver.OrderingKey, Effective: new(c.Capabilities())})
		if err == nil {
			t.Cleanup(func() { _ = sub.Stop(ctx) })
		}
		return sub, err
	}
	t.Run("separate connections independent", func(t *testing.T) {
		if _, err := open(t, c); err != nil {
			t.Fatalf("Consumer: %v", err)
		}
		_, other, _ := openKafkaAdminTest(t)
		if _, err := open(t, other); err != nil {
			t.Fatalf("Consumer on another connection: %v", err)
		}
	})
	t.Run("release frees claim", func(t *testing.T) {
		first, err := open(t, c)
		if err != nil {
			t.Fatalf("Consumer: %v", err)
		}
		if err := first.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		if _, err := open(t, c); err != nil {
			t.Fatalf("Consumer after Release: %v", err)
		}
	})
	t.Run("concurrent admits one", func(t *testing.T) {
		var admitted atomic.Int32
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				_, err := open(t, c)
				if err == nil {
					admitted.Add(1)
					return
				}
				if kind, _ := driver.Classify(err); kind != driver.KindFatal || !errors.Is(err, errExclusiveConsumer) {
					t.Errorf("refusal = %v, want fatal exclusive conflict", err)
				}
			})
		}
		wg.Wait()
		if got := admitted.Load(); got != 1 {
			t.Fatalf("admitted = %d, want 1", got)
		}
	})
}

// With order by partition, a partition carries one unsettled delivery at a time, so a share of three
// needs three partitions. The second destination must drain completely while the first still holds its one
// slot, which shows that neither share borrows from the other.
func TestConsumerPerDestinationShareRefillsOnSettlement(t *testing.T) {
	t.Parallel()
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
		Ordering: driver.OrderingPartition,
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

// Each partition has a settled record followed by an unsettled one. After the rebalance the new
// owner must start at exactly the unsettled record, the old owner must be refused for it, and
// the partition that did not move must still settle its held delivery.
func TestConsumerRealRebalanceOwnershipTransfer(t *testing.T) {
	t.Parallel()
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
		}, driver.ConsumerConfig{Group: group, Destinations: []string{topic}, Prefetch: 10, Ordering: driver.OrderingPartition, Effective: new(connection.Capabilities())})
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
		if err := c2.Release(ctx); err != nil {
			t.Fatalf("Release C2: %v", err)
		}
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
	t.Parallel()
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
	t.Parallel()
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

type fetchedBytesHook struct{ total atomic.Int64 }

func (h *fetchedBytesHook) OnBrokerRead(_ kgo.BrokerMetadata, key int16, bytesRead int, _, _ time.Duration, _ error) {
	if key == 1 { // Fetch
		h.total.Add(int64(bytesRead))
	}
}

// A consumer that sits at its budget must read a backlog about once. Pausing
// a partition at its limit makes franz-go discard and refetch its buffers.
func TestConsumerAtBudgetDoesNotRefetchBacklog(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		ordering driver.Ordering
		delay    time.Duration
	}{
		{"unordered", driver.OrderingNone, 0},
		{"ordered by key", driver.OrderingKey, 0},
		{"ordered by partition", driver.OrderingPartition, 0},
		{"delayed", driver.OrderingNone, 3 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const (
				partitions = 8
				records    = 4000
				bodySize   = 4096
			)
			ctx, c, _, topic, group := setupConsumerTopic(t, "refetch", partitions)
			seed, err := kgo.NewClient(append(append([]kgo.Opt(nil), c.clientOpts...),
				kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerBatchCompression(kgo.NoCompression()))...)
			if err != nil {
				t.Fatal(err)
			}
			defer seed.Close()
			hook := &fetchedBytesHook{}
			c.clientOpts = append(c.clientOpts, kgo.WithHooks(hook))
			cfg := driver.ConsumerConfig{
				Group: group, Destinations: []string{topic}, Prefetch: partitions,
				PerDestination: map[string]int{topic: partitions}, Ordering: tc.ordering,
			}
			var sub driver.Consumer
			if tc.delay > 0 {
				// It reads while records arrive, so it holds and resumes partitions again and again.
				cfg.Delays = map[string]time.Duration{topic: tc.delay}
				sub = openTestConsumer(t, ctx, c, cfg)
			}
			body := bytes.Repeat([]byte("x"), bodySize)
			for i := range int32(records) {
				if tc.delay > 0 && i%100 == 0 {
					time.Sleep(50 * time.Millisecond)
				}
				record := &kgo.Record{Topic: topic, Partition: i % partitions, Key: fmt.Append(nil, "key-", i), Value: body}
				seed.Produce(ctx, record, func(_ *kgo.Record, err error) {
					if err != nil {
						t.Errorf("produce: %v", err)
					}
				})
			}
			if err := seed.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			if sub == nil {
				sub = openTestConsumer(t, ctx, c, cfg)
			}
			for range records {
				ackOrFatal(t, ctx, receiveKafkaMessage(t, sub))
			}
			ratio := float64(hook.total.Load()) / float64(records*bodySize)
			t.Logf("fetched %.2f bytes per body byte", ratio)
			if ratio > 3 {
				t.Fatalf("fetched %.2f bytes per body byte, want at most 3", ratio)
			}
		})
	}
}

func TestKafkaInboundTimestampSources(t *testing.T) {
	t.Parallel()
	producerAt := time.Date(2026, time.January, 2, 3, 4, 5, 678000000, time.UTC)
	for _, tc := range []struct {
		name          string
		timestampType string
		recordTime    time.Time
		wantSource    driver.EnqueueSource
		wantExact     bool
		requeue       bool
	}{
		{name: "LogAppendTime", timestampType: "LogAppendTime", wantSource: driver.EnqueueSourceBroker},
		{name: "LogAppendTimeRequeue", timestampType: "LogAppendTime", wantSource: driver.EnqueueSourceBroker, requeue: true},
		{name: "CreateTime", timestampType: "CreateTime", recordTime: producerAt, wantSource: driver.EnqueueSourceProducer, wantExact: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, c, admin := openKafkaAdminTest(t)
			topic := kafkaTestTopic(t, "enqueue-"+tc.name)
			group := kafkaTestTopic(t, "enqueue-"+tc.name+"-grp")
			cleanupKafkaTopics(t, admin, topic)
			cleanupKafkaGroups(t, admin, group)
			createKafkaTopicWithConfig(t, admin, ctx, topic, 1, map[string]*string{"message.timestamp.type": new(tc.timestampType)})

			before := clock.NewReal().Now().Add(-time.Second)
			recTime := tc.recordTime
			if !tc.wantExact {
				recTime = before.Add(-time.Hour)
			}
			if err := c.client.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte(tc.name), Timestamp: recTime}).FirstErr(); err != nil {
				t.Fatalf("ProduceSync: %v", err)
			}
			after := clock.NewReal().Now().Add(time.Second)

			sub, err := c.Consumer(ctx, driver.ConsumerConfig{
				Group: group, Destinations: []string{topic}, Prefetch: 1,
				StartAt: driver.StartEarliest, Effective: new(c.Capabilities()),
			})
			if err != nil {
				t.Fatalf("Consumer: %v", err)
			}
			t.Cleanup(func() { _ = sub.Release(context.Background()) })

			msg := receiveKafkaMessage(t, sub)
			if msg.EnqueuedAtSource != tc.wantSource {
				t.Fatalf("EnqueuedAtSource = %v, want %v", msg.EnqueuedAtSource, tc.wantSource)
			}
			if tc.wantExact && !msg.EnqueuedAt.Equal(producerAt) {
				t.Fatalf("EnqueuedAt = %v, want %v", msg.EnqueuedAt, producerAt)
			}
			if !tc.wantExact && (msg.EnqueuedAt.Before(before) || msg.EnqueuedAt.After(after)) {
				t.Fatalf("EnqueuedAt = %v, want within [%v, %v]", msg.EnqueuedAt, before, after)
			}
			if tc.requeue {
				if err := sub.(driver.Pauser).Pause(topic); err != nil {
					t.Fatalf("Pause: %v", err)
				}
				if err := msg.Settle.Nack(ctx, driver.NackOptions{Requeue: true}); err != nil {
					t.Fatalf("Nack(requeue): %v", err)
				}
				if err := sub.(driver.Pauser).Resume(topic); err != nil {
					t.Fatalf("Resume: %v", err)
				}
				again := receiveKafkaMessage(t, sub)
				if again.EnqueuedAtSource != tc.wantSource || !again.EnqueuedAt.Equal(msg.EnqueuedAt) {
					t.Fatalf("redelivery = (%v, %v), want (%v, %v)", again.EnqueuedAt, again.EnqueuedAtSource, msg.EnqueuedAt, tc.wantSource)
				}
				msg = again
			}
			if err := msg.Settle.Ack(ctx); err != nil {
				t.Fatalf("Ack: %v", err)
			}
			if err := sub.Stop(ctx); err != nil {
				t.Fatalf("Stop: %v", err)
			}
		})
	}
}
