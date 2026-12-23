//go:build integration

package kafka

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

const (
	backlogPollMessages   = 240
	backlogPollBudget     = 4
	backlogRequeueTimeout = 10 * time.Second
)

type backlogBufferCounter struct {
	mu       sync.Mutex
	buffered int
}

func (c *backlogBufferCounter) OnFetchRecordBuffered(*kgo.Record) {
	c.mu.Lock()
	c.buffered++
	c.mu.Unlock()
}

func (c *backlogBufferCounter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buffered
}

// franz-go discards the records it has buffered for a paused topic and fetches them again on
// resume. If the consumer paused at its budget with records still in the client, the client
// would buffer the backlog many times over. A small budget against a long backlog makes that
// visible in the count of buffered records.
func TestBacklogPollDrainsEachFetchIntoPending(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	dest := kafkaTestTopic(t, "backlog-poll")
	group := kafkaTestTopic(t, "backlog-poll-group")
	cleanupKafkaTopics(t, admin, dest)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, ctx, dest, 1)
	p := openTestProducer(t, ctx, c, c.Capabilities())

	outbound := make([]driver.OutboundMessage, backlogPollMessages)
	for i := range backlogPollMessages {
		outbound[i] = driver.OutboundMessage{Destination: dest, Body: fmt.Appendf(nil, "backlog-poll-%d", i)}
	}
	if err := p.Publish(ctx, outbound...); err != nil {
		t.Fatalf("Publish backlog: %v", err)
	}

	counter := &backlogBufferCounter{}
	c.clientOpts = append(c.clientOpts, kgo.WithHooks(counter))
	val, err := c.Consumer(ctx, driver.ConsumerConfig{
		Group: group, Destinations: []string{dest},
		Prefetch: backlogPollBudget, PerDestination: map[string]int{dest: backlogPollBudget},
		Effective: new(c.Capabilities()),
	})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	defer closeKafkaConsumer(val)

	deadline := clock.NewReal().Now().Add(2 * time.Minute)
	delivered := make(map[string]int, backlogPollMessages)
	for range backlogPollMessages {
		msg := receiveKafkaMessageBefore(t, val, deadline)
		delivered[string(msg.Body)]++
		if err := msg.Settle.Ack(ctx); err != nil {
			t.Fatalf("Ack(%q): %v", msg.Body, err)
		}
	}
	if len(delivered) != backlogPollMessages {
		t.Fatalf("distinct delivered = %d, want %d", len(delivered), backlogPollMessages)
	}
	for i := range backlogPollMessages {
		if body := fmt.Sprintf("backlog-poll-%d", i); delivered[body] != 1 {
			t.Fatalf("body %q delivered %d times, want 1", body, delivered[body])
		}
	}
	if buffered := counter.count(); buffered > 2*backlogPollMessages {
		t.Fatalf("franz-go buffered %d for %d delivered (%.1fx)", buffered, backlogPollMessages, float64(buffered)/float64(backlogPollMessages))
	}
}

// With a budget of one, the second record is already queued when the first is requeued. The
// requeue must still come out first.
func TestBacklogPollRequeueBeatsAPendingSuccessor(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	dest := kafkaTestTopic(t, "backlog-requeue")
	group := kafkaTestTopic(t, "backlog-requeue-group")
	cleanupKafkaTopics(t, admin, dest)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, ctx, dest, 1)
	p := openTestProducer(t, ctx, c, c.Capabilities())

	key := []byte("backlog-requeue-key")
	if err := p.Publish(ctx,
		driver.OutboundMessage{Destination: dest, Key: key, Body: []byte("one")},
		driver.OutboundMessage{Destination: dest, Key: key, Body: []byte("two")},
	); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	val, err := c.Consumer(ctx, driver.ConsumerConfig{
		Group: group, Destinations: []string{dest},
		Prefetch: 1, PerDestination: map[string]int{dest: 1}, Effective: new(c.Capabilities()),
	})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	defer closeKafkaConsumer(val)

	recv := func(want string) driver.InboundMessage {
		t.Helper()
		msg := receiveKafkaMessageBefore(t, val, clock.NewReal().Now().Add(backlogRequeueTimeout))
		if string(msg.Body) != want {
			t.Fatalf("body = %q, want %q", msg.Body, want)
		}
		return msg
	}
	first := recv("one")
	if err := first.Settle.Nack(ctx, driver.NackOptions{Requeue: true}); err != nil {
		t.Fatalf("Nack(requeue): %v", err)
	}
	for _, want := range []string{"one", "two"} {
		if err := recv(want).Settle.Ack(ctx); err != nil {
			t.Fatalf("Ack(%q): %v", want, err)
		}
	}
	expectNoKafkaMessage(t, val, 300*time.Millisecond)
}
