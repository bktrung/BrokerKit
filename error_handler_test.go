package brokerkit

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
)

// errorHandlerRecorder records calls that arrive on the handler's own goroutine, so wait with
// waitForCall before reading the count.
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

func (r *errorHandlerRecorder) waitForCall(t *testing.T, timeout time.Duration) {
	t.Helper()
	if r.count() > 0 {
		return
	}
	waitSignal(t, r.notified, timeout, "error handler was not invoked in time")
}

func newErrorHandlerRunner(t *testing.T, producer driver.Producer, consumer *dispatchConsumer, handler func(context.Context, *Event, error)) (*Client, *Runner) {
	t.Helper()
	dp, _ := producer.(*dispatchProducer)
	if dp == nil {
		dp = &dispatchProducer{}
	}
	opts := []Option{WithDriver(&dispatchDriver{conn: &dispatchConn{producer: dp, consumer: consumer, admin: &dispatchAdmin{}}})}
	if handler != nil {
		opts = append(opts, WithErrorHandler(handler))
	}
	client, err := New(context.Background(), testClientConfig(t), opts...)
	require.NoError(t, err)
	return client, &Runner{
		client: client,
		subscription: Subscription{
			Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh},
			Retry: RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}},
		},
		consumer: consumer,
	}
}

type failingPublishProducer struct{ err error }

func (p *failingPublishProducer) Publish(context.Context, ...driver.OutboundMessage) error {
	return p.err
}
func (p *failingPublishProducer) Close(context.Context) error { return nil }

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
	require.NoError(t, consumeRunnerErrors(runner, ctx))
	recorder.waitForCall(t, time.Second)
	require.Equal(t, 1, recorder.count())
	recorder.mu.Lock()
	call := recorder.calls[0]
	recorder.mu.Unlock()
	require.Nil(t, call.event)
	require.ErrorIs(t, call.err, driverErr)
}

// TestErrorHandlerReceivesSuccessorHandoffFailure pins that the report is the core's own hand-off
// error. It must not claim a classified driver failure when the cause has none.
func TestErrorHandlerReceivesSuccessorHandoffFailure(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		cause          error
		wantKind       driver.Kind
		wantClassified bool
	}{
		{name: "unclassified_stays_unclassified", cause: errors.New("successor publish failed")},
		{name: "classified_keeps_its_kind", cause: &driver.Error{Driver: "test", Op: "publish", K: driver.KindNotFound, Err: errors.New("no route")}, wantKind: driver.KindNotFound, wantClassified: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			recorder := newErrorHandlerRecorder()
			client, runner := newErrorHandlerRunner(t, nil, newDispatchConsumer(), recorder.handle)
			defer func() { _ = client.Close(context.Background()) }()
			client.producerHandle = &failingPublishProducer{err: tc.cause}

			envelope := Envelope{
				SpecVersion: "1.0", ID: "handoff-failure", Source: "/test/orders",
				Type: "orders.created.v1", DataContentType: "application/protobuf", Priority: PriorityHigh, Attempt: 1,
			}
			require.False(t, retryAndSettle(runner, context.Background(), retryBridgeMessage(t, envelope, &stubDelivery{}), envelope, errors.New("temporary"), &deliveryState{}))
			recorder.waitForCall(t, time.Second)
			require.Equal(t, 1, recorder.count())
			recorder.mu.Lock()
			call := recorder.calls[0]
			recorder.mu.Unlock()
			require.NotNil(t, call.event)
			require.Equal(t, envelope.ID, call.event.ID())
			require.EqualError(t, call.event.Decode(&map[string]any{}), "brokerkit: event codec is unavailable")
			require.ErrorIs(t, call.err, tc.cause)
			_, ok := errors.AsType[*successorHandoffError](call.err)
			require.True(t, ok)
			kind, classified := driver.Classify(call.err)
			require.Equal(t, tc.wantClassified, classified)
			require.Equal(t, tc.wantKind, kind)
		})
	}
}

// TestErrorHandlerNotInvokedForHandlerError pins that a handler error takes only the retry path.
// Reporting it here as well would report one failure twice.
func TestErrorHandlerNotInvokedForHandlerError(t *testing.T) {
	t.Parallel()
	recorder := newErrorHandlerRecorder()
	producer := &dispatchProducer{}
	client, runner := newErrorHandlerRunner(t, producer, newDispatchConsumer(), recorder.handle)
	defer func() { _ = client.Close(context.Background()) }()
	runner.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { return errors.New("handler failed") })}
	runner.subscription.HandlerTimeout = time.Second

	envelope := Envelope{SpecVersion: "1.0", ID: "handler-error", Source: "/test/orders", Type: "orders.created.v1", Priority: PriorityHigh, Attempt: 1}
	require.True(t, dispatchMessage(runner, context.Background(), retryBridgeMessage(t, envelope, &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{}))
	require.Len(t, producer.messages, 1)
	// Correct code starts no notification at all, so the window is only there to catch a wrong
	// asynchronous one.
	requireNoSignal(t, recorder.notified, 50*time.Millisecond, "error handler was invoked for a handler error")
	require.Zero(t, recorder.count())
}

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
	require.NoError(t, waitCh(t, returned, time.Second, "consumeRunnerErrors"))
	require.Zero(t, recorder.count())
	close(release)
	recorder.waitForCall(t, 2*time.Second)
}

func TestErrorHandlerNotificationsAreBoundedAndDroppable(t *testing.T) {
	defaultOutput := captureProcessDefault(t)
	started, finished := make(chan struct{}, 4), make(chan struct{}, 4)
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
	defer func() { releaseOnce.Do(func() { close(release) }); _ = client.Close(context.Background()) }()
	runner.subscription.Concurrency = 2

	runnerNotifyError(runner, context.Background(), nil, errors.New("first"))
	runnerNotifyError(runner, context.Background(), nil, errors.New("second"))
	for range 2 {
		waitSignal(t, started, time.Second, "error handler did not fill concurrency bound")
	}
	runnerNotifyError(runner, context.Background(), nil, errors.New("dropped"))
	requireNoSignal(t, started, 50*time.Millisecond, "error handler exceeded concurrency bound")
	require.Equal(t, int32(2), active.Load())
	require.Contains(t, defaultOutput.String(), "error handler notification dropped")
	require.Contains(t, defaultOutput.String(), "dropped")

	releaseOnce.Do(func() { close(release) })
	for range 2 {
		waitSignal(t, finished, time.Second, "error handler did not finish after release")
	}
}

type slotProbe struct {
	release chan struct{}
	panics  bool
}

func (*slotProbe) Error() string { return "slot probe" }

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
		for _, tc := range []struct {
			name   string
			panics bool
		}{{name: "return"}, {name: "panic", panics: true}} {
			before := started.Load()
			fill := &slotProbe{release: make(chan struct{}), panics: tc.panics}
			runnerNotifyError(runner, context.Background(), nil, fill)
			runnerNotifyError(runner, context.Background(), nil, fill)
			synctest.Wait()
			require.Equal(t, int32(2), started.Load()-before, tc.name)

			close(fill.release)
			synctest.Wait()
			next := &slotProbe{release: make(chan struct{})}
			close(next.release)
			runnerNotifyError(runner, context.Background(), nil, next)
			synctest.Wait()
			require.Equal(t, int32(3), started.Load()-before, tc.name)
		}
	})
}

// TestFailedReleaseAfterAHandoffFailureEndsTheGeneration covers a consumer that refuses its
// release. A released consumer closes its stream and so ends the generation. This one stays open
// and still holds the delivery, so the generation must be cancelled and the client must keep the
// consumer to release it later.
func TestFailedReleaseAfterAHandoffFailureEndsTheGeneration(t *testing.T) {
	t.Parallel()
	client, runner := newErrorHandlerRunner(t, nil, newDispatchConsumer(), func(context.Context, *Event, error) {})
	defer func() { _ = client.Close(context.Background()) }()
	client.producerHandle = &failingPublishProducer{err: errors.New("successor publish failed")}
	runner.consumer = newAbortTeardownConsumer(nil, errors.New("consumer release failed"))
	generation, cancel := context.WithCancel(context.Background())
	defer cancel()
	runner.cancel = cancel

	envelope := Envelope{SpecVersion: "1.0", ID: "handoff-release-failure", Source: "/test/orders", Type: "orders.created.v1", Priority: PriorityHigh, Attempt: 1}
	require.False(t, retryAndSettle(runner, context.Background(), retryBridgeMessage(t, envelope, &stubDelivery{}), envelope, errors.New("temporary"), &deliveryState{}))
	require.Error(t, generation.Err())
	client.mu.Lock()
	kept := len(client.unreleasedConsumers)
	client.mu.Unlock()
	require.Equal(t, 1, kept)
}
