//go:build integration

package kafka

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

func TestKafkaBacklogReportsLagHeadAndPreservesGroup(t *testing.T) {
	t.Parallel()
	ctx, c, admin := openKafkaAdminTest(t)
	dest := kafkaTestTopic(t, "backlog-head")
	empty := kafkaTestTopic(t, "backlog-empty")
	group := kafkaTestTopic(t, "backlog-head-group")
	cleanupKafkaTopics(t, admin, dest, empty)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, ctx, dest, 1)
	createKafkaTopic(t, admin, ctx, empty, 1)

	firstAt := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	if err := c.client.ProduceSync(ctx,
		&kgo.Record{Topic: dest, Value: []byte("first"), Timestamp: firstAt},
		&kgo.Record{Topic: dest, Value: []byte("second"), Timestamp: firstAt.Add(time.Second)},
		&kgo.Record{Topic: dest, Value: []byte("third"), Timestamp: firstAt.Add(2 * time.Second)},
	).FirstErr(); err != nil {
		t.Fatalf("ProduceSync: %v", err)
	}

	val, err := c.Consumer(ctx, driver.ConsumerConfig{
		Group: group, Destinations: []string{dest, empty}, Prefetch: 1,
		StartAt: driver.StartEarliest, Effective: new(c.Capabilities()),
	})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	sub := val.(*consumer)
	t.Cleanup(func() { _ = val.Release(context.Background()) })
	waitForKafkaConsumerState(t, sub, "backlog consumer assignment", func() bool {
		sub.mu.Lock()
		defer sub.mu.Unlock()
		// The driver stores the first offset of an assignment by itself. Wait for that, so that a
		// change after it can only come from Backlog. The empty topic never gets a stored offset.
		o := sub.owned[partitionKey{destination: dest, partition: 0}]
		return len(sub.owned) == 2 && o != nil && o.stored
	})
	reader := val.(driver.BacklogReader)

	checkProbe := func(wantLag int64, wantHead time.Time, label string) map[string]driver.BacklogSample {
		t.Helper()
		before := snapshotKafkaGroup(t, ctx, admin, group)
		got, err := reader.Backlog(ctx)
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		if after := snapshotKafkaGroup(t, ctx, admin, group); before != after {
			t.Fatalf("%s changed group state:\nbefore: %s\nafter:  %s", label, before, after)
		}
		if got[dest].Lag != wantLag || !got[dest].HeadEnqueuedAt.Equal(wantHead) || got[dest].HeadSource != driver.EnqueueSourceProducer {
			t.Fatalf("%s dest = %+v, want lag=%d head=%v producer", label, got[dest], wantLag, wantHead)
		}
		return got
	}

	first := checkProbe(3, firstAt, "first Backlog")
	if first[empty].Lag != 0 || !first[empty].HeadEnqueuedAt.IsZero() || first[empty].HeadSource != driver.EnqueueSourceUnknown {
		t.Fatalf("empty backlog = %+v, want zero/unknown", first[empty])
	}
	checkProbe(3, firstAt, "second Backlog")

	msg := receiveKafkaMessage(t, val)
	if err := msg.Settle.Ack(ctx); err != nil {
		t.Fatalf("Ack first: %v", err)
	}
	checkProbe(2, firstAt.Add(time.Second), "third Backlog")

	for range 2 {
		m := receiveKafkaMessage(t, val)
		if err := m.Settle.Ack(ctx); err != nil {
			t.Fatalf("Ack remaining: %v", err)
		}
	}
	if err := val.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func snapshotKafkaGroup(t *testing.T, parent context.Context, admin *kadm.Client, group string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	described, err := admin.DescribeGroups(ctx, group)
	if err != nil {
		t.Fatalf("DescribeGroups(%q): %v", group, err)
	}
	detail, ok := described[group]
	if !ok || detail.Err != nil {
		t.Fatalf("DescribeGroups(%q) = %+v (ok=%t)", group, detail, ok)
	}
	members := make([]string, 0, len(detail.Members))
	for _, m := range detail.Members {
		id := ""
		if m.InstanceID != nil {
			id = *m.InstanceID
		}
		assign := ""
		if a, ok := m.Assigned.AsConsumer(); ok {
			assign = fmt.Sprintf("%v", a.Topics)
		}
		members = append(members, fmt.Sprintf("%s/%s/%s", m.MemberID, id, assign))
	}
	sort.Strings(members)
	offsets, err := admin.FetchOffsets(ctx, group)
	if err != nil {
		t.Fatalf("FetchOffsets(%q): %v", group, err)
	}
	meta := kafkaGroupMetadata(t, ctx, admin, group)
	return fmt.Sprintf("state=%s proto=%s gen=%d members=%v offsets=%v", detail.State, detail.Protocol, meta.Generation, members, offsets)
}
