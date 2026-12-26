package testkit

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"strconv"
	"sync"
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

// Deliver waits for a runner on its own destination: one that already runs for
// another topic is not enough.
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

func TestConsumeFanoutPerSubscription(t *testing.T) {
	for _, strict := range []bool{false, true} {
		name := "native"
		opts := []brokerkit.Option{quietLogger()}
		if strict {
			name = "strict"
			opts = append(opts, brokerkit.WithStrictPortability())
		}
		t.Run("consume/fanout_per_subscription/"+name, func(t *testing.T) {
			c := NewClient(t, opts...)
			ctx, cancel := context.WithCancel(context.Background())
			firstHandled, secondHandled := make(chan struct{}), make(chan struct{})
			firstDone := subscribeAndRun(t, ctx, c, testSub("orders-worker", "orders.created", "orders.created.v1", func(context.Context, *brokerkit.Event) error {
				close(firstHandled)
				return nil
			}))
			secondDone := subscribeAndRun(t, ctx, c, testSub("billing-worker", "orders.created", "orders.created.v1", func(context.Context, *brokerkit.Event) error {
				close(secondHandled)
				return nil
			}))
			defer func() {
				cancel()
				waitFor(t, firstDone, "first runner did not stop")
				waitFor(t, secondDone, "second runner did not stop")
			}()
			c.Deliver(t, "orders.created.v1", map[string]string{"id": "order-1"})
			waitFor(t, firstHandled, "first subscription did not receive the message")
			waitFor(t, secondHandled, "second subscription did not receive the message")
		})
	}
}

func TestOrderedByKeyKeepsEqualKeysSerialAndDifferentKeysConcurrent(t *testing.T) {
	t.Run("default lane buffer", func(t *testing.T) { orderedSaturation(t, 2, brokerkit.FairnessConfig{}) })
	t.Run("wider lane buffer", func(t *testing.T) { orderedSaturation(t, 4, brokerkit.FairnessConfig{PrefetchFactor: 3}) })
}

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

// TestCancellingRunCancelsHandlersWithoutGrace pins the hard stop: cancelling Run's context
// ends a running handler's context without waiting for HandlerGrace. The grace is five
// seconds on a fake clock this test never advances, so a stop that honored it would block.
// Runner.Drain is the graceful stop.
func TestCancellingRunCancelsHandlersWithoutGrace(t *testing.T) {
	c := NewClient(t, quietLogger())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handlerStarted, handlerCanceled := make(chan struct{}), make(chan struct{})
	var startedOnce, canceledOnce sync.Once
	runner, err := c.Subscribe(ctx, testSub("orders", "orders.created", "orders.created.v1", func(handlerCtx context.Context, _ *brokerkit.Event) error {
		startedOnce.Do(func() { close(handlerStarted) })
		<-handlerCtx.Done()
		canceledOnce.Do(func() { close(handlerCanceled) })
		return handlerCtx.Err()
	}))
	require.NoError(t, err)

	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()

	c.Deliver(t, "orders.created.v1", map[string]string{"id": "order-1"})
	waitFor(t, handlerStarted, "handler did not start")

	cancel()
	waitFor(t, handlerCanceled, "handler context was not cancelled after Run's context was cancelled")

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-runDone:
	case <-timer.C:
		t.Fatal("runner did not stop after its context was cancelled")
	}
}
