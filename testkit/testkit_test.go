package testkit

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

func quietLogger() brokerkit.Option {
	return brokerkit.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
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

func testSub(name, topic, eventType string, handler brokerkit.HandlerFunc, opts ...func(*brokerkit.Subscription)) brokerkit.Subscription {
	sub := brokerkit.Subscription{
		Name:           name,
		Topics:         []string{topic},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Second,
		Handlers:       map[string]brokerkit.Handler{eventType: handler},
	}
	for _, opt := range opts {
		opt(&sub)
	}
	return sub
}

func subscribeAndRun(t *testing.T, ctx context.Context, c *Client, sub brokerkit.Subscription) <-chan struct{} {
	t.Helper()
	runner, err := c.Subscribe(ctx, sub)
	require.NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = runner.Run(ctx)
	}()
	return done
}

func newSubClient(t *testing.T, sub brokerkit.Subscription, opts ...brokerkit.Option) *Client {
	t.Helper()
	c := NewClient(t, append([]brokerkit.Option{quietLogger()}, opts...)...)
	ctx, cancel := context.WithCancel(context.Background())
	done := subscribeAndRun(t, ctx, c, sub)
	t.Cleanup(func() {
		cancel()
		waitFor(t, done, "runner did not stop")
	})
	return c
}

func TestCaptureStoreWaitPublishedSurvivesInterveningDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &captureStore{signal: make(chan struct{})}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- s.waitPublished(ctx) }()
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
	handled := make(chan struct{})
	c := newSubClient(t, testSub("orders", "orders.created", "orders.created.v1", func(context.Context, *brokerkit.Event) error {
		close(handled)
		return nil
	}))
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
	runner, err := c.Subscribe(ctx, testSub("orders", "orders.created", "orders.created.v1", func(context.Context, *brokerkit.Event) error {
		close(handled)
		return nil
	}))
	require.NoError(t, err)

	delivered := make(chan error, 1)
	deliverCtx, cancelDeliver := context.WithTimeout(context.Background(), time.Second)
	defer cancelDeliver()
	go func() {
		delivered <- deliver(c, deliverCtx, "orders.created.v1", map[string]string{"id": "order-before-run"})
	}()

	runDone := make(chan struct{})
	go func() { defer close(runDone); _ = runner.Run(ctx) }()
	defer func() { cancel(); waitFor(t, runDone, "runner did not stop") }()
	require.NoError(t, <-delivered)
	waitFor(t, handled, "running subscription did not handle the delivered event")
}

func TestClientDeliverWaitsForEachSubscriptionDestination(t *testing.T) {
	c := NewClient(t, quietLogger())
	ctx, cancel := context.WithCancel(context.Background())
	firstHandled, secondHandled := make(chan struct{}), make(chan struct{})
	firstDone := subscribeAndRun(t, ctx, c, testSub("orders", "orders.created", "orders.created.v1", func(context.Context, *brokerkit.Event) error {
		close(firstHandled)
		return nil
	}))
	second, err := c.Subscribe(ctx, testSub("payments", "payments.created", "payments.created.v1", func(context.Context, *brokerkit.Event) error {
		close(secondHandled)
		return nil
	}))
	require.NoError(t, err)

	secondDone := make(chan struct{})
	secondStarted := false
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
	go func() { defer close(secondDone); _ = second.Run(ctx) }()
	require.NoError(t, <-secondDelivered)
	waitFor(t, secondHandled, "second subscription did not handle the delivered event")
}

func TestClientCapturesDeadLetterCopies(t *testing.T) {
	deadLettered := make(chan struct{})
	c := newSubClient(t, testSub("orders", "orders.created", "orders.created.v1", func(context.Context, *brokerkit.Event) error {
		return brokerkit.Terminal(errors.New("invalid order"))
	}, func(s *brokerkit.Subscription) {
		s.OnDeadLetter = func(context.Context, brokerkit.DeadLettered) { close(deadLettered) }
	}))
	c.Deliver(t, "orders.created.v1", map[string]string{"id": "order-2"})
	waitFor(t, deadLettered, "dead-letter callback did not run")

	dlq := c.DLQ()
	require.Len(t, dlq, 1)
	require.Equal(t, "orders.created.v1", dlq[0].EventType)
	require.Equal(t, brokerkit.ReasonTerminal.String(), dlq[0].Headers["brokerkitdeathreason"])
}

// TestClientOnlyReportsDeclaredDeadLetterDestinations proves that a capture is classified by
// the kind the core declared for its destination, not by a "dlq" in the name.
func TestClientOnlyReportsDeclaredDeadLetterDestinations(t *testing.T) {
	handled := make(chan struct{})
	c := newSubClient(t, testSub("orders", "orders.dlq.created", "orders.dlq.created.v1", func(context.Context, *brokerkit.Event) error {
		close(handled)
		return nil
	}))
	c.Deliver(t, "orders.dlq.created.v1", map[string]string{"id": "order-3"})
	waitFor(t, handled, "handler did not receive delivered event")
	require.Len(t, c.Published(), 1, "a topic whose name contains dlq must be reported as a published message")
	require.Empty(t, c.DLQ())
}

func TestClientAdvanceFiresDriverRetry(t *testing.T) {
	first, second, retryHeld := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls int
	c := newSubClient(t, testSub("orders", "orders.created", "orders.created.v1", func(context.Context, *brokerkit.Event) error {
		calls++
		if calls == 1 {
			close(first)
			<-retryHeld
			return errors.New("try again")
		}
		close(second)
		return nil
	}, func(s *brokerkit.Subscription) {
		s.Prefetch = 2
		s.Retry = brokerkit.RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Second}}
	}))
	c.Deliver(t, "orders.created.v1", map[string]string{"id": "order-3"})
	waitFor(t, first, "first handler attempt did not run")
	// The first attempt is held until this drain, so the retry is not published yet and
	// waitPublished below always has a publication to wait for.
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

// TestPublishToAnUndeclaredTopicReturnsTheDriverError proves that the wait for a
// destination to be declared is bounded: the driver's error comes back before ctx ends.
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
