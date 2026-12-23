package testkit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
)

// TestOrderedByKeyHandlesALaterSameKeyMessageBeforeARetry pins the retry limit of ordered
// mode. A's original is acked as soon as its retry copy is stored, which releases the key
// while the copy waits out its tier. B, on the same key, is therefore handled before the
// retry, and the order is A, B, A.
func TestOrderedByKeyHandlesALaterSameKeyMessageBeforeARetry(t *testing.T) {
	var mu sync.Mutex
	var handled []string
	handledSignal := make(chan struct{}, 4)

	c := newSubClient(t, testSub("orders", "orders.created", "orders.created.v1", func(_ context.Context, event *brokerkit.Event) error {
		var payload struct{ ID string }
		if err := event.Decode(&payload); err != nil {
			return err
		}
		mu.Lock()
		handled = append(handled, payload.ID)
		mu.Unlock()
		handledSignal <- struct{}{}
		if payload.ID == "A" && event.Attempt() == 1 {
			return errors.New("try again")
		}
		return nil
	}, func(s *brokerkit.Subscription) {
		s.Mode = brokerkit.OrderedByKey
		s.Concurrency = 2
		s.Prefetch = 4
		s.Retry = brokerkit.RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Second}}
	}))

	c.Deliver(t, "orders.created.v1", map[string]string{"id": "A"}, brokerkit.WithKey("key-0"))
	c.Deliver(t, "orders.created.v1", map[string]string{"id": "B"}, brokerkit.WithKey("key-0"))

	waitFor(t, handledSignal, "A was not handled")
	waitFor(t, handledSignal, "B was not handled before the retry")
	mu.Lock()
	beforeRetry := append([]string(nil), handled...)
	mu.Unlock()
	require.Equal(t, []string{"A", "B"}, beforeRetry)

	c.Advance(time.Second)
	waitFor(t, handledSignal, "the retry was not released by the clock advance")
	mu.Lock()
	order := append([]string(nil), handled...)
	mu.Unlock()
	require.Equal(t, []string{"A", "B", "A"}, order)
}
