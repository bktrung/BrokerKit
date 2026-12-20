package brokerkit

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

// errorHandlerRecorder captures every WithErrorHandler invocation for
// assertion, in call order, safe for concurrent use. Since the handler runs
// on its own goroutine (runnerNotifyError never waits on it), tests observe
// a call through notified rather than by reading count immediately after
// triggering it.
type errorHandlerRecorder struct {
	mu    sync.Mutex
	calls []struct {
		event *Event
		err   error
	}
	release  <-chan struct{}
	notified chan struct{}
}

func newErrorHandlerRecorder() *errorHandlerRecorder {
	return &errorHandlerRecorder{notified: make(chan struct{}, 8)}
}

func (r *errorHandlerRecorder) handle(_ context.Context, event *Event, err error) {
	if r.release != nil {
		<-r.release
	}
	r.mu.Lock()
	r.calls = append(r.calls, struct {
		event *Event
		err   error
	}{event, err})
	r.mu.Unlock()
	select {
	case r.notified <- struct{}{}:
	default:
	}
}

func (r *errorHandlerRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

// waitForCall blocks until the handler has recorded at least one call, or
// fails the test after timeout.
func (r *errorHandlerRecorder) waitForCall(t *testing.T, timeout time.Duration) {
	t.Helper()
	if r.count() > 0 {
		return
	}
	timer := clock.NewReal().Timer(timeout)
	defer timer.Stop()
	select {
	case <-r.notified:
	case <-timer.C:
		t.Fatal("error handler was not invoked in time")
	}
}

func newErrorHandlerRunner(t *testing.T, producer driver.Producer, consumer *dispatchConsumer, handler func(context.Context, *Event, error)) (*Client, *Runner) {
	t.Helper()
	options := []Option{WithDriver(&dispatchDriver{conn: &dispatchConn{producer: dispatchProducerOrNil(producer), consumer: consumer, admin: &dispatchAdmin{}}})}
	if handler != nil {
		options = append(options, WithErrorHandler(handler))
	}
	client, err := New(context.Background(), testClientConfig(t), options...)
	if err != nil {
		t.Fatal(err)
	}
	runner := &Runner{
		client: client,
		subscription: Subscription{
			Name:       "orders",
			Topics:     []string{"orders.created"},
			Priorities: []Priority{PriorityHigh},
			Retry:      RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}},
		},
		consumer:   consumer,
		asyncGroup: new(sync.WaitGroup),
	}
	return client, runner
}

// dispatchProducerOrNil lets tests that only exercise the consumer-error
// path pass a nil producer without New rejecting it: dispatchConn.Producer
// is only invoked once a publish is attempted.
func dispatchProducerOrNil(producer driver.Producer) *dispatchProducer {
	if producer == nil {
		return &dispatchProducer{}
	}
	if p, ok := producer.(*dispatchProducer); ok {
		return p
	}
	return &dispatchProducer{}
}

// TestErrorHandlerReceivesDriverError proves a driver-level error read from
// Consumer.Errors() reaches WithErrorHandler, with a nil Event since the
// error belongs to no single message.
func TestErrorHandlerReceivesDriverError(t *testing.T) {
	t.Parallel()
	recorder := newErrorHandlerRecorder()
	consumer := newDispatchConsumer()
	client, runner := newErrorHandlerRunner(t, nil, consumer, recorder.handle)
	defer func() { _ = client.Close(context.Background()) }()

	ctx, cancel := context.WithCancel(context.Background())
	runner.cancel = cancel
	driverErr := errors.New("connection lost")
	consumer.errs <- driverErr

	if err := consumeRunnerErrors(runner, ctx); err != nil {
		t.Fatalf("consumeRunnerErrors() error = %v", err)
	}
	recorder.waitForCall(t, time.Second)
	if got := recorder.count(); got != 1 {
		t.Fatalf("error handler calls = %d, want 1", got)
	}
	recorder.mu.Lock()
	call := recorder.calls[0]
	recorder.mu.Unlock()
	if call.event != nil {
		t.Fatalf("event = %+v, want nil for a connection-level error", call.event)
	}
	if !errors.Is(call.err, driverErr) {
		t.Fatalf("error = %v, want it to wrap %v", call.err, driverErr)
	}
}

// failingPublishProducer fails every publish with the cause it was given, so a
// test can drive the successor hand-off path with a chosen cause.
type failingPublishProducer struct{ err error }

func (p *failingPublishProducer) Publish(context.Context, ...driver.OutboundMessage) error {
	return p.err
}

func (p *failingPublishProducer) Close(context.Context) error { return nil }

// TestErrorHandlerReceivesSuccessorHandoffFailure proves a terminal retry or
// dead-letter hand-off failure reaches WithErrorHandler with a non-nil
// Event identifying the delivery whose successor could not be published. It
// also proves the reported error is the core's own hand-off failure: it keeps
// the cause reachable, and it reports the classification the cause carries
// rather than claiming a classified driver failure for an unclassified cause.
func TestErrorHandlerReceivesSuccessorHandoffFailure(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name           string
		cause          error
		wantKind       driver.Kind
		wantClassified bool
	}{
		{
			name:  "unclassified cause stays unclassified",
			cause: errors.New("successor publish failed"),
		},
		{
			name:           "classified cause keeps its kind",
			cause:          &driver.Error{Driver: "test", Op: "publish", K: driver.KindNotFound, Err: errors.New("no route")},
			wantKind:       driver.KindNotFound,
			wantClassified: true,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			recorder := newErrorHandlerRecorder()
			consumer := newDispatchConsumer()
			client, runner := newErrorHandlerRunner(t, nil, consumer, recorder.handle)
			defer func() { _ = client.Close(context.Background()) }()
			client.producerHandle = &failingPublishProducer{err: test.cause}

			settler := &retryBridgeSettler{}
			envelope := Envelope{
				SpecVersion:     "1.0",
				ID:              "handoff-failure",
				Source:          "/test/orders",
				Type:            "orders.created.v1",
				DataContentType: "application/protobuf",
				Priority:        PriorityHigh,
				Attempt:         1,
			}
			message := retryBridgeMessage(t, envelope, settler)
			if retryAndSettle(runner, context.Background(), message, envelope, errors.New("temporary"), &deliveryState{}) {
				t.Fatal("retry successor hand-off was reported as successful")
			}
			recorder.waitForCall(t, time.Second)
			if got := recorder.count(); got != 1 {
				t.Fatalf("error handler calls = %d, want 1", got)
			}
			recorder.mu.Lock()
			call := recorder.calls[0]
			recorder.mu.Unlock()
			if call.event == nil {
				t.Fatal("event = nil, want the failed delivery's Event")
			}
			if got := call.event.ID(); got != envelope.ID {
				t.Fatalf("event ID = %q, want %q", got, envelope.ID)
			}
			if err := call.event.Decode(&map[string]any{}); err == nil || err.Error() != "brokerkit: event codec is unavailable" {
				t.Fatalf("event.Decode() error = %v, want unavailable-codec error", err)
			}
			if !errors.Is(call.err, test.cause) {
				t.Fatalf("error = %v, want the hand-off failure to carry the cause", call.err)
			}
			// The reported error is the core's own failure. Reporting a driver
			// error here would claim an operation no driver performed, and the
			// cause is what carries the hand-off's classification.
			if _, ok := errors.AsType[*successorHandoffError](call.err); !ok {
				t.Fatalf("error = %v, want the core's own hand-off failure", call.err)
			}
			if kind, classified := driver.Classify(call.err); classified != test.wantClassified || kind != test.wantKind {
				t.Fatalf("driver.Classify(error) = %v, %v; want %v, %v", kind, classified, test.wantKind, test.wantClassified)
			}
		})
	}
}

// TestErrorHandlerNotInvokedForHandlerError proves an error returned by a
// subscription's own handler function never reaches WithErrorHandler: it
// already flows through the retry ladder, and reporting it here too would
// double-report the same failure.
func TestErrorHandlerNotInvokedForHandlerError(t *testing.T) {
	t.Parallel()
	recorder := newErrorHandlerRecorder()
	producer := &dispatchProducer{}
	consumer := newDispatchConsumer()
	client, runner := newErrorHandlerRunner(t, producer, consumer, recorder.handle)
	defer func() { _ = client.Close(context.Background()) }()
	runner.subscription.Handlers = map[string]Handler{
		"orders.created.v1": HandlerFunc(func(context.Context, *Event) error {
			return errors.New("handler failed")
		}),
	}
	runner.subscription.HandlerTimeout = time.Second

	settler := &dispatchSettler{}
	envelope := Envelope{
		SpecVersion: "1.0",
		ID:          "handler-error",
		Source:      "/test/orders",
		Type:        "orders.created.v1",
		Priority:    PriorityHigh,
		Attempt:     1,
	}
	message := retryBridgeMessage(t, envelope, settler)
	if !dispatchMessage(runner, context.Background(), message, &Envelope{}, new(bool), &deliveryState{}) {
		t.Fatal("delivery with a failing handler was not settled via the retry ladder")
	}
	if len(producer.messages) != 1 {
		t.Fatalf("retry copies = %d, want 1: the handler error should have produced a retry successor", len(producer.messages))
	}
	// The correct code path never spawns a notification goroutine for a
	// handler error, so there is nothing to await; this grace window only
	// guards against a wrongly introduced async call racing past the check.
	grace := clock.NewReal().Timer(50 * time.Millisecond)
	defer grace.Stop()
	select {
	case <-recorder.notified:
		t.Fatal("error handler was invoked for a handler error")
	case <-grace.C:
	}
	if got := recorder.count(); got != 0 {
		t.Fatalf("error handler calls = %d, want 0: a handler error must not reach WithErrorHandler", got)
	}
}

// TestErrorHandlerDoesNotBlockRunner proves a slow WithErrorHandler callback
// cannot stall the runner: consumeRunnerErrors must return as soon as it has
// dispatched the notification, not wait for the handler to finish.
func TestErrorHandlerDoesNotBlockRunner(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	recorder := newErrorHandlerRecorder()
	recorder.release = release
	consumer := newDispatchConsumer()
	client, runner := newErrorHandlerRunner(t, nil, consumer, recorder.handle)
	defer func() { _ = client.Close(context.Background()) }()

	ctx, cancel := context.WithCancel(context.Background())
	runner.cancel = cancel
	consumer.errs <- errors.New("connection lost")

	returned := make(chan error, 1)
	go func() { returned <- consumeRunnerErrors(runner, ctx) }()

	returnDeadline := clock.NewReal().Timer(time.Second)
	defer returnDeadline.Stop()
	select {
	case err := <-returned:
		if err != nil {
			t.Fatalf("consumeRunnerErrors() error = %v", err)
		}
	case <-returnDeadline.C:
		t.Fatal("consumeRunnerErrors did not return while the error handler was still blocked")
	}
	if got := recorder.count(); got != 0 {
		t.Fatalf("error handler calls = %d before release, want 0", got)
	}

	close(release)
	recorder.waitForCall(t, 2*time.Second)
}

func TestErrorHandlerNotificationsAreBoundedAndDroppable(t *testing.T) {
	defaultOutput := captureProcessDefault(t)
	started := make(chan struct{}, 4)
	finished := make(chan struct{}, 4)
	release := make(chan struct{})
	var releaseOnce sync.Once
	var active atomic.Int32
	client, runner := newLoggerHandoffRunner(t, nil, func(context.Context, *Event, error) {
		active.Add(1)
		started <- struct{}{}
		<-release
		active.Add(-1)
		finished <- struct{}{}
	})
	defer func() {
		releaseOnce.Do(func() { close(release) })
		_ = client.Close(context.Background())
	}()
	runner.subscription.Concurrency = 2

	runnerNotifyError(runner, context.Background(), nil, errors.New("first"))
	runnerNotifyError(runner, context.Background(), nil, errors.New("second"))
	for range 2 {
		timer := clock.NewReal().Timer(time.Second)
		select {
		case <-started:
		case <-timer.C:
			t.Fatal("error handler did not fill its concurrency bound")
		}
		timer.Stop()
	}
	runnerNotifyError(runner, context.Background(), nil, errors.New("dropped"))
	timer := clock.NewReal().Timer(50 * time.Millisecond)
	select {
	case <-started:
		t.Fatal("error handler exceeded its concurrency bound")
	case <-timer.C:
	}
	timer.Stop()
	if got := active.Load(); got != 2 {
		t.Fatalf("active error handlers = %d, want 2", got)
	}
	if got := defaultOutput.String(); !strings.Contains(got, "error handler notification dropped") || !strings.Contains(got, "dropped") {
		t.Fatalf("process default output = %q, want dropped notification", got)
	}

	releaseOnce.Do(func() { close(release) })
	for range 2 {
		timer := clock.NewReal().Timer(time.Second)
		select {
		case <-finished:
		case <-timer.C:
			t.Fatal("error handler did not finish after release")
		}
		timer.Stop()
	}
}

// slotProbe is the cause a slot test notifies with: its handler blocks on
// release, then returns or panics.
type slotProbe struct {
	release chan struct{}
	panics  bool
}

func (*slotProbe) Error() string { return "slot probe" }

// TestErrorHandlerSlotFreesAfterHandlerReturns fills the error-handler bound,
// releases it, and checks one more notification runs instead of being
// dropped: once after handlers that return and once after handlers that
// panic and are recovered.
func TestErrorHandlerSlotFreesAfterHandlerReturns(t *testing.T) {
	t.Parallel()
	var started atomic.Int32
	client, runner := newLoggerHandoffRunner(t, slog.New(slog.DiscardHandler), func(_ context.Context, _ *Event, cause error) {
		started.Add(1)
		probe, _ := errors.AsType[*slotProbe](cause)
		<-probe.release
		if probe.panics {
			panic("error handler panic")
		}
	})
	defer func() { _ = client.Close(context.Background()) }()
	runner.subscription.Concurrency = 2

	synctest.Test(t, func(t *testing.T) {
		for _, round := range []struct {
			name   string
			panics bool
		}{{name: "return"}, {name: "panic", panics: true}} {
			before := started.Load()
			fill := &slotProbe{release: make(chan struct{}), panics: round.panics}
			runnerNotifyError(runner, context.Background(), nil, fill)
			runnerNotifyError(runner, context.Background(), nil, fill)
			synctest.Wait()
			if got := started.Load() - before; got != 2 {
				t.Fatalf("%s: handlers started = %d, want 2 to fill the bound", round.name, got)
			}

			close(fill.release)
			synctest.Wait()
			next := &slotProbe{release: make(chan struct{})}
			close(next.release)
			runnerNotifyError(runner, context.Background(), nil, next)
			synctest.Wait()
			if got := started.Load() - before; got != 3 {
				t.Fatalf("%s: handlers started = %d, want 3: a released slot was not freed", round.name, got)
			}
		}
	})
}

// TestFailedReleaseAfterAHandoffFailureEndsTheGeneration pins what happens when
// a successor publish exhausts its budget and the consumer then refuses to be
// released. A released consumer would close its stream and end the generation;
// this one stays open holding the delivery, so the generation is ended instead
// of fetching on, and the client keeps the consumer to release again.
func TestFailedReleaseAfterAHandoffFailureEndsTheGeneration(t *testing.T) {
	t.Parallel()
	client, runner := newErrorHandlerRunner(t, nil, newDispatchConsumer(), func(context.Context, *Event, error) {})
	defer func() { _ = client.Close(context.Background()) }()
	client.producerHandle = &failingPublishProducer{err: errors.New("successor publish failed")}
	consumer := newAbortTeardownConsumer(nil, errors.New("consumer release failed"))
	runner.consumer = consumer
	generation, cancel := context.WithCancel(context.Background())
	defer cancel()
	runner.cancel = cancel

	envelope := Envelope{
		SpecVersion: "1.0",
		ID:          "handoff-release-failure",
		Source:      "/test/orders",
		Type:        "orders.created.v1",
		Priority:    PriorityHigh,
		Attempt:     1,
	}
	message := retryBridgeMessage(t, envelope, &retryBridgeSettler{})
	if retryAndSettle(runner, context.Background(), message, envelope, errors.New("temporary"), &deliveryState{}) {
		t.Fatal("retry successor hand-off was reported as successful")
	}
	if generation.Err() == nil {
		t.Fatal("the generation kept running on a consumer that refused to be released")
	}
	client.mu.Lock()
	kept := len(client.unreleasedConsumers)
	client.mu.Unlock()
	if kept != 1 {
		t.Fatalf("kept consumers = %d, want the one that refused to be released", kept)
	}
}
