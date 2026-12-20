package brokerkittest

import (
	"context"
	"hash/fnv"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
)

func orderedSaturation(t *testing.T, messagesPerKey int, fairness brokerkit.FairnessConfig) {
	t.Helper()
	keys := distinctOrderedKeys()
	totalMessages := len(keys) * messagesPerKey
	var mu sync.Mutex
	activeByKey := make(map[string]int, len(keys))
	activeTotal := 0
	var overlap []string
	started := make(chan string, totalMessages)
	handled := make(chan string, totalMessages)
	release := make(chan struct{})
	var releaseOnce sync.Once

	c := newSubClient(t, testSub("orders", "orders.created", "orders.created.v1", func(_ context.Context, event *brokerkit.Event) error {
		var payload struct{ Key string }
		if err := event.Decode(&payload); err != nil {
			return err
		}
		mu.Lock()
		activeByKey[payload.Key]++
		activeTotal++
		if activeByKey[payload.Key] > 1 {
			overlap = append(overlap, payload.Key)
		}
		mu.Unlock()
		started <- payload.Key
		<-release
		mu.Lock()
		activeByKey[payload.Key]--
		activeTotal--
		mu.Unlock()
		handled <- payload.Key
		return nil
	}, func(s *brokerkit.Subscription) {
		s.Mode = brokerkit.OrderedByKey
		s.Concurrency = 2
		s.Prefetch = totalMessages
		s.Fairness = fairness
	}))
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	var foundStatus bool
	for _, status := range c.Limits().Features {
		if status.Feature == "ordered_by_key" {
			require.Equal(t, brokerkit.FeatureNative, status.Mode)
			foundStatus = true
			break
		}
	}
	require.True(t, foundStatus)

	messages := make([]brokerkit.Message, 0, totalMessages)
	for _, key := range keys {
		for range messagesPerKey {
			messages = append(messages, brokerkit.Message{
				EventType: "orders.created.v1",
				Payload:   struct{ Key string }{Key: key},
				Opts:      []brokerkit.PublishOption{brokerkit.WithKey(key)},
			})
		}
	}
	result, err := c.Publisher().PublishBatch(context.Background(), messages)
	require.NoError(t, err)
	require.Len(t, result.Results, totalMessages)
	for _, mr := range result.Results {
		require.NoError(t, mr.Err)
	}

	seen := make(map[string]bool, len(keys))
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer waitCancel()
	for len(seen) < len(keys) {
		select {
		case key := <-started:
			seen[key] = true
		case <-waitCtx.Done():
			t.Fatalf("saturation did not start both key lanes: seen %v", seen)
		}
	}
	mu.Lock()
	activeAtSaturation := activeTotal
	mu.Unlock()
	require.Equal(t, len(keys), activeAtSaturation)

	releaseOnce.Do(func() { close(release) })
	for i := range totalMessages {
		select {
		case <-handled:
		case <-waitCtx.Done():
			t.Fatalf("handler completions = %d, want %d", i, totalMessages)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, overlap, "equal keys overlapped in the handler")
	require.Zero(t, activeTotal)
}

func TestOrderedByKeyKeepsEqualKeysSerialAndDifferentKeysConcurrent(t *testing.T) {
	orderedSaturation(t, 4, brokerkit.FairnessConfig{PrefetchFactor: 3})
}

func TestOrderedByKeyRunsDifferentKeysWithinTheLaneBuffer(t *testing.T) {
	orderedSaturation(t, 2, brokerkit.FairnessConfig{})
}

func distinctOrderedKeys() [2]string {
	first := "key-0"
	firstHash := fnv.New32a()
	_, _ = firstHash.Write([]byte(first))
	for i := 1; i < 256; i++ {
		candidate := "key-" + strconv.Itoa(i)
		hash := fnv.New32a()
		_, _ = hash.Write([]byte(candidate))
		if firstHash.Sum32()%2 != hash.Sum32()%2 {
			return [2]string{first, candidate}
		}
	}
	panic("could not find distinct ordered keys")
}
