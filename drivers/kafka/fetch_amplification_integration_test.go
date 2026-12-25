//go:build integration

package kafka

import (
	"bytes"
	"fmt"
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
// a partition at its limit makes franz-go discard and refetch its buffers.
func TestConsumerAtBudgetDoesNotRefetchBacklog(t *testing.T) {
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
