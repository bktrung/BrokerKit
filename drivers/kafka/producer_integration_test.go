//go:build integration

package kafka

import (
	"context"
	"crypto/rand"
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

func assertKafkaTopicDepth(t *testing.T, admin *kadm.Client, ctx context.Context, topic string, want int64) {
	t.Helper()
	starts, err := admin.ListStartOffsets(ctx, topic)
	if err != nil {
		t.Fatalf("ListStartOffsets(%q): %v", topic, err)
	}
	ends, err := admin.ListEndOffsets(ctx, topic)
	if err != nil {
		t.Fatalf("ListEndOffsets(%q): %v", topic, err)
	}
	depth, present, err := topicDepth(topic, starts, ends)
	if err != nil {
		t.Fatalf("topicDepth(%q): %v", topic, err)
	}
	if !present || depth != want {
		t.Fatalf("topicDepth(%q) present=%t depth=%d, want %d", topic, present, depth, want)
	}
}

func openTestProducer(t *testing.T, ctx context.Context, c *conn, caps driver.Capabilities) driver.Producer {
	t.Helper()
	p, err := c.Producer(ctx, driver.ProducerConfig{Effective: &caps})
	if err != nil {
		t.Fatalf("Producer: %v", err)
	}
	t.Cleanup(func() { _ = p.Close(context.WithoutCancel(ctx)) })
	return p
}

func requireClassified(t *testing.T, err error, want driver.Kind) {
	t.Helper()
	if kind, ok := driver.Classify(err); !ok || kind != want {
		t.Fatalf("error %v classification = (%v, %t), want (%v, true)", err, kind, ok, want)
	}
}

func TestPublishPartialFailureNamesInputIndex(t *testing.T) {
	t.Parallel()
	ctx, c, admin := openKafkaAdminTest(t)
	validTopic := kafkaTestTopic(t, "producer-partial-valid")
	missingTopic := kafkaTestTopic(t, "producer-partial-missing")
	cleanupKafkaTopics(t, admin, validTopic, missingTopic)
	createKafkaTopic(t, admin, ctx, validTopic, 1)
	p := openTestProducer(t, ctx, c, driver.Capabilities{MaxMessageBytes: 4})

	err := p.Publish(ctx,
		driver.OutboundMessage{Destination: validTopic, Body: []byte("ok")},
		driver.OutboundMessage{Destination: validTopic, Body: []byte("too-large")},
		driver.OutboundMessage{Destination: missingTopic, Body: []byte("ok")},
		driver.OutboundMessage{Destination: validTopic, Body: []byte{}},
	)
	var pubErr *driver.PublishError
	if !errors.As(err, &pubErr) || len(pubErr.Failed) != 2 {
		t.Fatalf("Publish() = %v, want *driver.PublishError with 2 failures", err)
	}
	requireClassified(t, pubErr.Failed[1], driver.KindTooLarge)
	requireClassified(t, pubErr.Failed[2], driver.KindNotFound)
	if !errors.Is(pubErr.Failed[2], driver.ErrDestinationMissing) || !errors.Is(pubErr.Failed[2], kerr.UnknownTopicOrPartition) {
		t.Fatalf("failed[2] = %v, want ErrDestinationMissing and UnknownTopicOrPartition", pubErr.Failed[2])
	}
	assertKafkaTopicDepth(t, admin, ctx, validTopic, 2)

	// Kafka must store the empty body as an empty value. A null value would delete
	// the key on a compacted topic.
	reader, err := kgo.NewClient(kgo.SeedBrokers(kafkaEndpoint), kgo.ConsumeTopics(validTopic))
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	defer reader.Close()
	var records []*kgo.Record
	for len(records) < 2 && ctx.Err() == nil {
		records = append(records, reader.PollFetches(ctx).Records()...)
	}
	if len(records) != 2 {
		t.Fatalf("read %d records, want 2: %v", len(records), ctx.Err())
	}
	if first, second := records[0].Value, records[1].Value; string(first) != "ok" || second == nil || len(second) != 0 {
		t.Fatalf("stored values = %#v and %#v, want \"ok\" and an empty, non-nil value", first, second)
	}
}

func TestPublishOversizeRejected(t *testing.T) {
	t.Parallel()
	ctx, c, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "producer-oversize")
	cleanupKafkaTopics(t, admin, topic)
	createKafkaTopicWithConfig(t, admin, ctx, topic, 1, map[string]*string{"max.message.bytes": new("65536")})
	p := openTestProducer(t, ctx, c, driver.Capabilities{})

	body := make([]byte, 96<<10)
	if _, err := rand.Read(body); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	err := p.Publish(ctx, driver.OutboundMessage{Destination: topic, Body: body})
	requireClassified(t, err, driver.KindTooLarge)
	if !errors.Is(err, kerr.MessageTooLarge) {
		t.Fatalf("Publish() = %v, want MessageTooLarge", err)
	}
	assertKafkaTopicDepth(t, admin, ctx, topic, 0)
}
