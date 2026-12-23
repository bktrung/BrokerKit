//go:build integration

package kafka

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestEnsureTopologyWithoutPartitionFloorCreatesRequestedPartitions(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	dest := kafkaTestTopic(t, "floor-disabled")
	cleanupKafkaTopics(t, admin, dest)

	diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: dest, Partitions: 2}},
		Effective:    c.Capabilities(),
	})
	if err != nil || !slices.Contains(diff.CreatedDestinations, dest) {
		t.Fatalf("EnsureTopology = (%#v, %v), want created %q", diff, err, dest)
	}
	details, err := admin.ListTopics(ctx, dest)
	if err != nil || details[dest].Err != nil || len(details[dest].Partitions) != 2 {
		t.Fatalf("ListTopics(%q) = %#v err=%v, want 2 partitions", dest, details[dest], err)
	}
}

func TestEnsureTopologyPartitionFloorAppliesToUnsetAndExistingTopics(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	created, existing := kafkaTestTopic(t, "floor-default"), kafkaTestTopic(t, "floor-existing")
	cleanupKafkaTopics(t, admin, created, existing)
	c.driverOptions = map[string]string{"kafka.maxExpectedInstances": "3"}

	diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: created}},
		Effective:    c.Capabilities(),
	})
	if err != nil || !slices.Contains(diff.CreatedDestinations, created) {
		t.Fatalf("EnsureTopology = (%#v, %v), want created %q", diff, err, created)
	}
	details, err := admin.ListTopics(ctx, created)
	if err != nil || len(details[created].Partitions) != 3 {
		t.Fatalf("ListTopics(%q) = %#v err=%v, want 3 partitions", created, details[created], err)
	}

	createKafkaTopic(t, admin, ctx, existing, 2)
	_, err = c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: existing}},
		Effective:    c.Capabilities(),
	})
	if err == nil || !strings.Contains(err.Error(), existing) || !strings.Contains(err.Error(), "maxExpectedInstances") {
		t.Fatalf("EnsureTopology existing err = %v, want floor rejection", err)
	}
	requireClassified(t, err, driver.KindFatal)
}

func TestEnsureTopologyDrift(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	dest := kafkaTestTopic(t, "drift")
	cleanupKafkaTopics(t, admin, dest)
	createKafkaTopic(t, admin, ctx, dest, 1)
	produceKafkaRecords(t, c.client, ctx, dest, 1)

	diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy: driver.TopologyVerify, Destinations: []driver.DestinationSpec{{Name: dest, Partitions: 3}}, Effective: c.Capabilities(),
	})
	if err != nil || len(diff.Drifted) != 1 || diff.Drifted[0] != (driver.ArgumentDrift{Name: dest, Argument: "partitions", Want: "3", Got: "1"}) {
		t.Fatalf("drift = (%#v, %v), want partitions 3 vs 1", diff, err)
	}
	clean, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy: driver.TopologyVerify, Destinations: []driver.DestinationSpec{{Name: dest}}, Effective: c.Capabilities(),
	})
	if err != nil || len(clean.Drifted) != 0 {
		t.Fatalf("clean = (%#v, %v), want no drift", clean, err)
	}
}

func TestDescribeTopologyDepth(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	dest, missing := kafkaTestTopic(t, "depth"), kafkaTestTopic(t, "depth-missing")
	cleanupKafkaTopics(t, admin, dest, missing)
	createKafkaTopic(t, admin, ctx, dest, 1)
	produceKafkaRecords(t, c.client, ctx, dest, 5)

	state, err := c.Admin().DescribeTopology(ctx, []string{dest})
	if err != nil || state.Depth[dest] != 5 {
		t.Fatalf("DescribeTopology = (%#v, %v), want depth 5", state, err)
	}
	if _, err := c.Admin().DescribeTopology(ctx, []string{missing}); !errors.Is(err, driver.ErrDestinationMissing) {
		t.Fatalf("DescribeTopology(missing) = %v, want ErrDestinationMissing", err)
	}
	ends, err := admin.ListEndOffsets(ctx, dest)
	if err != nil {
		t.Fatalf("ListEndOffsets: %v", err)
	}
	deleted, err := admin.DeleteRecords(ctx, ends.Offsets())
	if err != nil || (deleted.Error() != nil && !errors.Is(deleted.Error(), kerr.UnknownTopicOrPartition)) {
		t.Fatalf("DeleteRecords: err=%v resp=%v", err, deleted.Error())
	}
	if state, err = c.Admin().DescribeTopology(ctx, []string{dest}); err != nil || state.Depth[dest] != 0 {
		t.Fatalf("DescribeTopology after truncate = (%#v, %v), want depth 0", state, err)
	}
}

func TestTopologyVerifyRejectsUnsupportedDeliveryLimit(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	dest := kafkaTestTopic(t, "verify-delivery-limit")
	cleanupKafkaTopics(t, admin, dest)
	createKafkaTopic(t, admin, ctx, dest, 1)

	_, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy: driver.TopologyVerify, Destinations: []driver.DestinationSpec{{Name: dest, DeliveryLimit: 5}}, Effective: c.Capabilities(),
	})
	if err == nil || !strings.Contains(err.Error(), "delivery limit") {
		t.Fatalf("TopologyVerify err = %v, want delivery limit error", err)
	}
	requireClassified(t, err, driver.KindFatal)
}

// Kafka stores no delay on a topic, so TopologyVerify cannot check it. The consumer applies the
// delay itself, and the record must not arrive early.
func TestTopologyVerifyAcceptsADeferredDestination(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	dest, group := kafkaTestTopic(t, "verify-deferred"), kafkaTestTopic(t, "verify-deferred-group")
	cleanupKafkaTopics(t, admin, dest)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, ctx, dest, 1)

	const delay = 2 * time.Second
	if _, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy: driver.TopologyVerify, Destinations: []driver.DestinationSpec{{Name: dest, Delay: delay}}, Effective: c.Capabilities(),
	}); err != nil {
		t.Fatalf("TopologyVerify: %v", err)
	}
	p := openTestProducer(t, ctx, c, c.Capabilities())
	sub, err := c.Consumer(ctx, driver.ConsumerConfig{
		Group: group, Destinations: []string{dest}, Prefetch: 1,
		Delays: map[string]time.Duration{dest: delay}, Effective: new(c.Capabilities()),
	})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	t.Cleanup(func() { closeKafkaConsumer(sub) })

	due := clock.NewReal().Now().Add(delay)
	publishKafkaMessage(t, p, ctx, dest, "deferred")
	msg := receiveKafkaMessageBefore(t, sub, due.Add(2*time.Second))
	if msg.Destination != dest || msg.ReceivedAt.Before(due) {
		t.Fatalf("deferred delivery = %+v, want %q at or after %s", msg, dest, due)
	}
	if err := msg.Settle.Ack(ctx); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

func TestFanoutAtConsumeCreatedDestinations(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	first, second := kafkaTestTopic(t, "fanout-first"), kafkaTestTopic(t, "fanout-second")
	cleanupKafkaTopics(t, admin, first, second)

	diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: first}, {Name: second}},
		Bindings:     []driver.BindingSpec{{Source: "events.exchange", Destination: first}},
		Effective:    driver.Capabilities{Fanout: driver.FanoutAtConsume},
	})
	if err != nil || len(diff.CreatedDestinations) != 2 || !namesContainAll(diff.CreatedDestinations, first, second) {
		t.Fatalf("EnsureTopology = (%#v, %v), want created %q and %q", diff, err, first, second)
	}
}
