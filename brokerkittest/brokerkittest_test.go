package brokerkittest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
)

func TestCaptureStoreWaitPublishedSurvivesInterveningDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &captureStore{signal: make(chan struct{})}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- s.waitPublished(ctx)
		}()

		synctest.Wait()
		s.take(true)
		s.add(nil, []driver.OutboundMessage{{Destination: "orders.created.v1"}}, nil)

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("waitPublished did not wake after publication")
		}
	})
}

func TestClientDeliverAndCapture(t *testing.T) {
	c := NewClient(t, quietLogger())
	ctx, cancel := context.WithCancel(context.Background())
	handled := make(chan struct{})
	runner, err := c.Subscribe(ctx, brokerkit.Subscription{
		Name:           "orders",
		Topics:         []string{"orders.created"},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Second,
		Handlers: map[string]brokerkit.Handler{
			"orders.created.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				close(handled)
				return nil
			}),
		},
	})
	require.NoError(t, err)
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		_ = runner.Run(ctx)
	}()
	defer func() {
		cancel()
		waitFor(t, runDone, "runner did not stop")
	}()

	c.Deliver(t, "orders.created.v1", struct {
		ID string `json:"id"`
	}{ID: "order-1"})
	waitFor(t, handled, "handler did not receive delivered event")

	published := c.Published()
	require.Len(t, published, 1)
	require.Equal(t, "orders.created.v1", published[0].EventType)
	require.Equal(t, `{"id":"order-1"}`, string(published[0].Payload))
	require.Empty(t, c.DLQ())
}

func TestClientDeliverWaitsForRunningSubscription(t *testing.T) {
	c := NewClient(t, quietLogger())
	ctx, cancel := context.WithCancel(context.Background())
	handled := make(chan struct{})
	runner, err := c.Subscribe(ctx, brokerkit.Subscription{
		Name:           "orders",
		Topics:         []string{"orders.created"},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Second,
		Handlers: map[string]brokerkit.Handler{
			"orders.created.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				close(handled)
				return nil
			}),
		},
	})
	require.NoError(t, err)

	delivered := make(chan error, 1)
	deliverCtx, cancelDeliver := context.WithTimeout(context.Background(), time.Second)
	defer cancelDeliver()
	go func() {
		delivered <- deliver(c, deliverCtx, "orders.created.v1", map[string]string{"id": "order-before-run"})
	}()

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		_ = runner.Run(ctx)
	}()
	defer func() {
		cancel()
		waitFor(t, runDone, "runner did not stop")
	}()
	require.NoError(t, <-delivered)
	waitFor(t, handled, "running subscription did not handle the delivered event")
}

func TestClientDeliverWaitsForEachSubscriptionDestination(t *testing.T) {
	c := NewClient(t, quietLogger())
	ctx, cancel := context.WithCancel(context.Background())
	firstHandled, secondHandled := make(chan struct{}), make(chan struct{})
	first, err := c.Subscribe(ctx, brokerkit.Subscription{
		Name:           "orders",
		Topics:         []string{"orders.created"},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Second,
		Handlers: map[string]brokerkit.Handler{
			"orders.created.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				close(firstHandled)
				return nil
			}),
		},
	})
	require.NoError(t, err)
	second, err := c.Subscribe(ctx, brokerkit.Subscription{
		Name:           "payments",
		Topics:         []string{"payments.created"},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Second,
		Handlers: map[string]brokerkit.Handler{
			"payments.created.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				close(secondHandled)
				return nil
			}),
		},
	})
	require.NoError(t, err)

	firstDone := make(chan struct{})
	secondDone := make(chan struct{})
	secondStarted := false
	go func() {
		defer close(firstDone)
		_ = first.Run(ctx)
	}()
	defer func() {
		cancel()
		waitFor(t, firstDone, "first runner did not stop")
		if secondStarted {
			waitFor(t, secondDone, "second runner did not stop")
		}
	}()
	c.Deliver(t, "orders.created.v1", map[string]string{"id": "order-ready"})
	waitFor(t, firstHandled, "first subscription did not handle the delivered event")

	secondDelivered := make(chan error, 1)
	deliverCtx, cancelDeliver := context.WithTimeout(context.Background(), time.Second)
	defer cancelDeliver()
	go func() {
		secondDelivered <- deliver(c, deliverCtx, "payments.created.v1", map[string]string{"id": "payment-before-run"})
	}()
	waitForDestination(t, c.state.waiting, "brokerkit.test.payments.created.medium", "second destination was not awaited")

	secondStarted = true
	go func() {
		defer close(secondDone)
		_ = second.Run(ctx)
	}()
	require.NoError(t, <-secondDelivered)
	waitFor(t, secondHandled, "second subscription did not handle the delivered event")
}

func TestClientCapturesDeadLetterCopies(t *testing.T) {
	c := NewClient(t, quietLogger())
	ctx, cancel := context.WithCancel(context.Background())
	deadLettered := make(chan struct{})
	runner, err := c.Subscribe(ctx, brokerkit.Subscription{
		Name:           "orders",
		Topics:         []string{"orders.created"},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Second,
		OnDeadLetter:   func(context.Context, brokerkit.DeadLettered) { close(deadLettered) },
		Handlers: map[string]brokerkit.Handler{
			"orders.created.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				return brokerkit.Terminal(errors.New("invalid order"))
			}),
		},
	})
	require.NoError(t, err)
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		_ = runner.Run(ctx)
	}()
	defer func() {
		cancel()
		waitFor(t, runDone, "runner did not stop")
	}()

	c.Deliver(t, "orders.created.v1", map[string]string{"id": "order-2"})
	waitFor(t, deadLettered, "dead-letter callback did not run")

	dlq := c.DLQ()
	require.Len(t, dlq, 1)
	require.Equal(t, "orders.created.v1", dlq[0].EventType)
	require.Equal(t, brokerkit.ReasonTerminal.String(), dlq[0].Headers["brokerkitdeathreason"])
}

// TestClientOnlyReportsDeclaredDeadLetterDestinations proves a capture is
// classified by the kind the core declared for the destination rather than by
// its name: a topic that spells "dlq" in its name is an ordinary published
// destination, and only a destination the core declared as a dead-letter
// destination is reported by DLQ.
func TestClientOnlyReportsDeclaredDeadLetterDestinations(t *testing.T) {
	c := NewClient(t, quietLogger())
	ctx, cancel := context.WithCancel(context.Background())
	handled := make(chan struct{})
	runner, err := c.Subscribe(ctx, brokerkit.Subscription{
		Name:           "orders",
		Topics:         []string{"orders.dlq.created"},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Second,
		Handlers: map[string]brokerkit.Handler{
			"orders.dlq.created.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				close(handled)
				return nil
			}),
		},
	})
	require.NoError(t, err)
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		_ = runner.Run(ctx)
	}()
	defer func() {
		cancel()
		waitFor(t, runDone, "runner did not stop")
	}()

	c.Deliver(t, "orders.dlq.created.v1", map[string]string{"id": "order-3"})
	waitFor(t, handled, "handler did not receive delivered event")

	require.Len(t, c.Published(), 1, "a topic whose name contains dlq must be reported as a published message")
	require.Empty(t, c.DLQ())
}

func TestClientAdvanceFiresDriverRetry(t *testing.T) {
	c := NewClient(t, quietLogger())
	ctx, cancel := context.WithCancel(context.Background())
	first, second := make(chan struct{}), make(chan struct{})
	retryHeld := make(chan struct{})
	var calls int
	runner, err := c.Subscribe(ctx, brokerkit.Subscription{
		Name:           "orders",
		Topics:         []string{"orders.created"},
		Concurrency:    1,
		Prefetch:       2,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Second}},
		HandlerTimeout: time.Second,
		Handlers: map[string]brokerkit.Handler{
			"orders.created.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				calls++
				if calls == 1 {
					close(first)
					<-retryHeld
					return errors.New("try again")
				}
				close(second)
				return nil
			}),
		},
	})
	require.NoError(t, err)
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		_ = runner.Run(ctx)
	}()
	defer func() {
		cancel()
		waitFor(t, runDone, "runner did not stop")
	}()

	c.Deliver(t, "orders.created.v1", map[string]string{"id": "order-3"})
	waitFor(t, first, "first handler attempt did not run")
	// The retry publication is scheduled once the failed attempt returns, and
	// that attempt holds until the test has drained, so the drain below sees
	// the initial publication alone and the wait below always has a
	// publication to wait for.
	published := c.Published()
	close(retryHeld)
	waitCtx, cancelWait := context.WithTimeout(context.Background(), time.Second)
	require.NoError(t, c.captures.waitPublished(waitCtx))
	cancelWait()
	published = append(published, c.Published()...)
	require.True(t, containsAttempt(published, "2"), "retry publication was not observed")
	c.Advance(time.Second)
	select {
	case <-c.state.released:
	default:
		t.Fatal("Advance returned before releasing the due retry")
	}
	waitFor(t, second, "fake-clock advance did not release the retry")
	require.Equal(t, 2, calls)
}

func containsAttempt(messages []Captured, want string) bool {
	for _, message := range messages {
		if message.Headers["brokerkitattempt"] == want {
			return true
		}
	}
	return false
}

func waitForDestination(t *testing.T, signals <-chan string, want, message string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for {
		select {
		case got := <-signals:
			if got == want {
				return
			}
		case <-ctx.Done():
			t.Fatal(message)
		}
	}
}

func Example() {
	client, err := newClient(quietLogger())
	if err != nil {
		panic(err)
	}
	defer func() {
		if err := closeClient(client); err != nil {
			panic(err)
		}
	}()
	fmt.Println(len(client.Published()))
	// Output: 0
}

func waitFor(t *testing.T, signal <-chan struct{}, message string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatal(message)
	}
}

func quietLogger() brokerkit.Option {
	return brokerkit.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// TestPublishToAnUndeclaredTopicReturnsTheDriverError pins that the wait for a
// destination to be declared is bounded. A publish from code under test to a
// topic no subscription or WithPublishTopics declared returns the driver's
// error instead of waiting for its context to end.
func TestPublishToAnUndeclaredTopicReturnsTheDriverError(t *testing.T) {
	c := NewClient(t, quietLogger())
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := c.Publisher().Publish(ctx, "invoices.issued.v1", map[string]string{"id": "invoice-1"})
	require.Error(t, err)
	require.NoError(t, ctx.Err(), "the publish waited for its context to end")
	kind, classified := driver.Classify(err)
	require.True(t, classified, "Publish() = %v, want a classified driver error", err)
	require.Equal(t, driver.KindNotFound, kind, "Publish() = %v", err)
}
