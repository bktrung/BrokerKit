//go:build integration

package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func createKafkaTopicWithTimestampType(t *testing.T, admin *kadm.Client, ctx context.Context, name, timestampType string) {
	t.Helper()
	resp, err := admin.CreateTopic(ctx, 1, -1, map[string]*string{"message.timestamp.type": new(timestampType)}, name)
	if err != nil {
		t.Fatalf("CreateTopic(%q): %v", name, err)
	}
	if resp.Err != nil {
		t.Fatalf("CreateTopic(%q) response: %v", name, resp.Err)
	}
	waitKafkaTopicVisible(t, ctx, admin, name)
}

func TestKafkaInboundTimestampSources(t *testing.T) {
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
			createKafkaTopicWithTimestampType(t, admin, ctx, topic, tc.timestampType)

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
				StartAt: driver.StartEarliest, Effective: capsPtr(c.Capabilities()),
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
