//go:build integration

package kafka

import (
	"bytes"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

type fetchedBytesHook struct{ total atomic.Int64 }

func (h *fetchedBytesHook) OnBrokerRead(_ kgo.BrokerMetadata, key int16, bytesRead int, _, _ time.Duration, _ error) {
	if key == 1 { // Fetch
		h.total.Add(int64(bytesRead))
	}
}

// A consumer that sits at its budget must read a backlog about once. Pausing
// the topic at the limit made franz-go discard and refetch its buffers.
func TestConsumerAtBudgetDoesNotRefetchBacklog(t *testing.T) {
	const (
		partitions = 8
		records    = 8000
		bodySize   = 4096
	)
	ctx, c, _, topic, group := setupConsumerTopic(t, "refetch", partitions)
	seed, err := kgo.NewClient(append(append([]kgo.Opt(nil), c.clientOpts...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerBatchCompression(kgo.NoCompression()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	body := bytes.Repeat([]byte("x"), bodySize)
	for i := range int32(records) {
		seed.Produce(ctx, &kgo.Record{Topic: topic, Partition: i % partitions, Value: body}, func(_ *kgo.Record, err error) {
			if err != nil {
				t.Errorf("produce: %v", err)
			}
		})
	}
	if err := seed.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	hook := &fetchedBytesHook{}
	c.clientOpts = append(c.clientOpts, kgo.WithHooks(hook))
	sub := openTestConsumer(t, ctx, c, driver.ConsumerConfig{
		Group: group, Destinations: []string{topic}, Prefetch: partitions,
		PerDestination: map[string]int{topic: partitions},
	})
	for range records {
		ackOrFatal(t, ctx, receiveKafkaMessage(t, sub))
	}
	ratio := float64(hook.total.Load()) / float64(records*bodySize)
	t.Logf("fetched %.2f bytes per body byte", ratio)
	if ratio > 3 {
		t.Fatalf("fetched %.2f bytes per body byte, want at most 3", ratio)
	}
}
