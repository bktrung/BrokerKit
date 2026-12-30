package brokerkit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/codec"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestTypedPassesDecodedPayloadAndEvent(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
	}
	event := &Event{envelope: Envelope{ID: "evt-typed", Attempt: 2}, raw: []byte(`{"name":"Ada"}`), codec: codec.JSON{}}
	var gotEvent *Event
	var gotPayload payload
	require.NoError(t, Typed(func(_ context.Context, ev *Event, p payload) error {
		gotEvent, gotPayload = ev, p
		return nil
	}).Handle(context.Background(), event))
	require.Same(t, event, gotEvent)
	require.Equal(t, "Ada", gotPayload.Name)
}

func dispatchHandlerTestMessage(t *testing.T, id string, body []byte, handler Handler, opts ...Option) (*dispatchProducer, *dispatchSettler) {
	t.Helper()
	producer := &dispatchProducer{}
	client, err := New(context.Background(), testClientConfig(t), append([]Option{WithDriver(&dispatchDriver{conn: &dispatchConn{producer: producer}})}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner, err := client.Subscribe(context.Background(), Subscription{
		Name: "orders", Topics: []string{"orders.created"},
		Handlers: map[string]Handler{"orders.created": handler},
	})
	require.NoError(t, err)
	headers, err := (Envelope{SpecVersion: "1.0", ID: id, Source: "/test/orders", Type: "orders.created", Attempt: 1}).EncodeHeaders(CoreMaxHeaderBytes)
	require.NoError(t, err)
	settler := &dispatchSettler{}
	require.True(t, dispatchMessage(runner, context.Background(), driver.InboundMessage{Destination: "orders", Headers: headerSlice(headers), Body: body, Settle: settler}, &Envelope{}, new(bool), &deliveryState{}))
	return producer, settler
}

func TestHandlerChainTerminalAndMiddlewareCases(t *testing.T) {
	t.Run("typed_decode_failure_terminal_on_first_attempt", func(t *testing.T) {
		handled := false
		p, s := dispatchHandlerTestMessage(t, "evt-invalid-payload", []byte(`{"name":`), Typed(func(context.Context, *Event, struct {
			Name string `json:"name"`
		},
		) error {
			handled = true
			return nil
		}))
		require.False(t, handled)
		require.True(t, s.acked && !s.nacked)
		require.Len(t, p.messages, 1)
		require.Equal(t, ReasonTerminal.String(), headerValue(p.messages[0].Headers, "brokerkitdeathreason"))
		require.Equal(t, "1", headerValue(p.messages[0].Headers, "brokerkitattempt"))
	})

	t.Run("user_middleware_order_preserved", func(t *testing.T) {
		rawErr := errors.New("raw handler error")
		var order []string
		sawRaw := false
		trace := func(name string, classify func(error) error) Middleware {
			return func(next Handler) Handler {
				return HandlerFunc(func(ctx context.Context, ev *Event) error {
					order = append(order, name+":in")
					err := next.Handle(ctx, ev)
					if classify != nil {
						err = classify(err)
					}
					order = append(order, name+":out")
					return err
				})
			}
		}
		p, s := dispatchHandlerTestMessage(t, "evt-middleware", []byte(`{}`),
			HandlerFunc(func(context.Context, *Event) error { return rawErr }),
			WithMiddleware(trace("a", nil)),
			WithMiddleware(trace("b", func(err error) error { sawRaw = errors.Is(err, rawErr); return Terminal(err) })),
		)
		require.True(t, s.acked)
		require.Len(t, p.messages, 1)
		require.Equal(t, ReasonTerminal.String(), headerValue(p.messages[0].Headers, "brokerkitdeathreason"))
		require.True(t, sawRaw)
		require.Equal(t, []string{"a:in", "b:in", "b:out", "a:out"}, order)
	})

	t.Run("user_middleware_panic_recovered", func(t *testing.T) {
		const marker = "middleware panic marker"
		p, s := dispatchHandlerTestMessage(t, "evt-middleware-panic", []byte(`{}`),
			HandlerFunc(func(context.Context, *Event) error { return nil }),
			WithMiddleware(func(Handler) Handler {
				return HandlerFunc(func(context.Context, *Event) error { panic(marker + strings.Repeat("x", 16<<10)) })
			}),
		)
		require.True(t, s.acked)
		require.Len(t, p.messages, 1)
		require.Equal(t, ReasonPanic.String(), headerValue(p.messages[0].Headers, "brokerkitdeathreason"))
		deathErr := headerValue(p.messages[0].Headers, "brokerkitdeatherror")
		require.True(t, strings.HasPrefix(deathErr, "handler panic: "+marker) && len(deathErr) <= 4<<10)
	})
}

func TestReturnedLeftoverReleasesBudget(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}}}), withClock(fake))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner := &Runner{client: client, subscription: Subscription{Name: "returned-leftover", Concurrency: 2, HandlerTimeout: time.Minute}}
	t.Cleanup(func() { runner.asyncGroup.Wait() })
	abandon := func() chan struct{} {
		t.Helper()
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		res := make(chan handlerResult, 1)
		go func() {
			res <- invokeHandler(runner, context.Background(), HandlerFunc(func(context.Context, *Event) error { <-release; return nil }), &Event{}, "", 0)
		}()
		fake.BlockUntil(1)
		fake.Advance(2 * time.Minute)
		fake.BlockUntil(1)
		fake.Advance(2 * time.Minute)
		require.True(t, waitCh(t, res, time.Second, "handler abandon").stuck)
		return release
	}
	first := abandon()
	first <- struct{}{}
	// Joining the released invocation proves it has returned its budget, without polling a private
	// counter.
	runner.asyncGroup.Wait()
	abandon()
	handled := false
	res := invokeHandler(runner, context.Background(), HandlerFunc(func(context.Context, *Event) error { handled = true; return nil }), &Event{}, "", 0)
	require.True(t, handled && !res.stuck && res.err == nil)
	abandon()
	handled = false
	res = invokeHandler(runner, context.Background(), HandlerFunc(func(context.Context, *Event) error { handled = true; return nil }), &Event{}, "", 0)
	require.True(t, !handled && res.stuck)
}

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
			synctest.Test(t, func(t *testing.T) {
				recorder := newErrorHandlerRecorder()
				client, runner := newErrorHandlerRunner(t, nil, newDispatchConsumer(), recorder.handle)
				defer func() { _ = client.Close(context.Background()) }()
				client.producerHandle = &stubProducer{onPublish: func(context.Context, ...driver.OutboundMessage) error { return tc.cause }}

				envelope := Envelope{
					SpecVersion: "1.0", ID: "handoff-failure", Source: "/test/orders",
					Type: "orders.created.v1", DataContentType: "application/protobuf", Priority: PriorityHigh, Attempt: 1,
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				require.False(t, retryAndSettle(runner, ctx, retryBridgeMessage(t, envelope, &stubDelivery{}), envelope, errors.New("temporary"), &deliveryState{}))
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
		})
	}
}

// TestErrorHandlerNotInvokedForHandlerError pins that a handler error takes only the retry path.
// Reporting it here as well would report one failure twice.
func TestErrorHandlerNotInvokedForHandlerError(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		recorder := newErrorHandlerRecorder()
		producer := &dispatchProducer{}
		client, runner := newErrorHandlerRunner(t, producer, newDispatchConsumer(), recorder.handle)
		defer func() { _ = client.Close(context.Background()) }()
		runner.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { return errors.New("handler failed") })}
		runner.subscription.HandlerTimeout = time.Second

		envelope := Envelope{SpecVersion: "1.0", ID: "handler-error", Source: "/test/orders", Type: "orders.created.v1", Priority: PriorityHigh, Attempt: 1}
		require.True(t, dispatchMessage(runner, context.Background(), retryBridgeMessage(t, envelope, &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{}))
		require.Len(t, producer.messages, 1)
		synctest.Wait()
		require.Zero(t, recorder.count())
	})
}

// TestErrorHandlerReceivesConsumerErrorWithoutBlockingRunner pins that a consumer error, which
// belongs to no message, reaches the handler on a goroutine of its own.
func TestErrorHandlerReceivesConsumerErrorWithoutBlockingRunner(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	recorder := newErrorHandlerRecorder()
	recorder.release = release
	consumer := newDispatchConsumer()
	client, runner := newErrorHandlerRunner(t, nil, consumer, recorder.handle)
	defer func() { _ = client.Close(context.Background()) }()

	ctx, cancel := context.WithCancel(context.Background())
	runner.cancel = cancel
	driverErr := errors.New("connection lost")
	consumer.errs <- driverErr
	returned := make(chan error, 1)
	go func() { returned <- consumeRunnerErrors(runner, ctx) }()
	require.NoError(t, waitCh(t, returned, time.Second, "consumeRunnerErrors"))
	require.Zero(t, recorder.count())
	close(release)
	recorder.waitForCall(t, 2*time.Second)
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	require.Len(t, recorder.calls, 1)
	require.Nil(t, recorder.calls[0].event)
	require.ErrorIs(t, recorder.calls[0].err, driverErr)
}

// TestErrorHandlerNotificationsAreBounded pins that a slow error handler takes at most as many
// goroutines as the subscription's concurrency. A further notification is logged and dropped, and
// a slot frees whether the handler returns or panics.
func TestErrorHandlerNotificationsAreBounded(t *testing.T) {
	for _, panics := range []bool{false, true} {
		t.Run(map[bool]string{false: "return", true: "panic"}[panics], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				defaultOutput := captureProcessDefault(t)
				var started atomic.Int32
				release := make(chan struct{})
				client, runner, _ := newLoggerConsumerRunner(t, nil, func(context.Context, *Event, error) {
					started.Add(1)
					<-release
					if panics {
						panic("error handler panic")
					}
				})
				defer func() { _ = client.Close(context.Background()) }()
				runner.subscription.Concurrency = 2
				for range 2 {
					runnerNotifyError(runner, context.Background(), nil, errors.New("handled"))
				}
				synctest.Wait()
				require.NotContains(t, defaultOutput.String(), "notification dropped")
				runnerNotifyError(runner, context.Background(), nil, errors.New("one too many"))
				synctest.Wait()
				require.Equal(t, int32(2), started.Load())
				require.Contains(t, defaultOutput.String(), "error handler notification dropped")
				require.Contains(t, defaultOutput.String(), "one too many")

				close(release)
				synctest.Wait()
				runnerNotifyError(runner, context.Background(), nil, errors.New("handled again"))
				synctest.Wait()
				require.Equal(t, int32(3), started.Load())
			})
		})
	}
}

type logSink struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

var _ io.Writer = (*logSink)(nil)

func (s *logSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buffer.Write(p)
}

func (s *logSink) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buffer.String()
}

func captureProcessDefault(t *testing.T) *logSink {
	t.Helper()
	previous := slog.Default()
	var output logSink
	slog.SetDefault(slog.New(slog.NewTextHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &output
}

func newLoggerConsumerRunner(t *testing.T, logger *slog.Logger, handler func(context.Context, *Event, error)) (*Client, *Runner, *dispatchConsumer) {
	t.Helper()
	consumer := newDispatchConsumer()
	opts := []Option{WithDriver(&dispatchDriver{conn: &dispatchConn{consumer: consumer, producer: &dispatchProducer{}, admin: &dispatchAdmin{}}})}
	if logger != nil {
		opts = append(opts, WithLogger(logger))
	}
	if handler != nil {
		opts = append(opts, WithErrorHandler(handler))
	}
	client, err := New(context.Background(), testClientConfig(t), opts...)
	require.NoError(t, err)
	return client, &Runner{client: client, subscription: Subscription{Name: "orders"}, consumer: consumer}, consumer
}

func TestLoggerRouting(t *testing.T) {
	// Without a configured logger only problems reach the process default.
	t.Run("capabilities", func(t *testing.T) {
		processDefault := captureProcessDefault(t)
		var configured logSink
		for _, opts := range [][]Option{nil, {WithLogger(slog.New(slog.NewTextHandler(&configured, nil)))}} {
			client, err := New(context.Background(), testClientConfig(t), append(opts, WithDriver(&stubDriver{}))...)
			require.NoError(t, err)
			require.NoError(t, client.Close(context.Background()))
		}
		require.Contains(t, configured.String(), "brokerkit capability unavailable")
		require.Empty(t, processDefault.String())
	})
	for _, target := range []string{"process default", "configured logger", "error handler"} {
		t.Run("consumer error/"+target, func(t *testing.T) {
			processDefault := captureProcessDefault(t)
			var configured logSink
			var logger *slog.Logger
			var handler func(context.Context, *Event, error)
			recorder := newErrorHandlerRecorder()
			switch target {
			case "configured logger":
				logger = slog.New(slog.NewTextHandler(&configured, nil))
			case "error handler":
				handler = recorder.handle
			}
			client, runner, consumer := newLoggerConsumerRunner(t, logger, handler)
			t.Cleanup(func() { _ = client.Close(context.Background()) })
			consumer.errs <- errors.New("connection lost")
			require.NoError(t, consumeRunnerErrors(runner, context.Background()))
			if handler != nil {
				recorder.waitForCall(t, time.Second)
			}
			const line = "brokerkit consumer error"
			require.Equal(t, target == "process default", strings.Contains(processDefault.String(), line))
			require.Equal(t, target == "configured logger", strings.Contains(configured.String(), line))
			if target != "process default" {
				require.Empty(t, processDefault.String())
			}
		})
	}
	for _, withHandler := range []bool{false, true} {
		t.Run(fmt.Sprintf("held copy/error handler %t", withHandler), func(t *testing.T) {
			processDefault := captureProcessDefault(t)
			recorder := newErrorHandlerRecorder()
			var handler func(context.Context, *Event, error)
			if withHandler {
				handler = recorder.handle
			}
			client, runner, _ := newLoggerConsumerRunner(t, nil, handler)
			t.Cleanup(func() { _ = client.Close(context.Background()) })
			hold := &successorHold{runner: runner, spec: &successorPublishSpec{op: "retry", event: func() *Event { return nil }}}
			hold.begin(context.Background(), errors.New("temporary"))
			hold.begin(context.Background(), errors.New("still temporary"))
			if withHandler {
				recorder.waitForCall(t, time.Second)
				require.Empty(t, processDefault.String())
			} else {
				require.Equal(t, 1, strings.Count(processDefault.String(), "the subscription waits and tries again"))
			}
			hold.resolved = true
			hold.end()
			require.Equal(t, 1, strings.Count(processDefault.String(), "brokerkit subscription continues"))
		})
	}
}

func TestRetiredCloseFailuresUseLastResortLogger(t *testing.T) {
	producerErr, connectionErr := errors.New("retired producer close failed"), errors.New("retired connection close failed")
	for _, stage := range []struct {
		name            string
		producerErr     error
		loggedErr       error
		connectionCalls int
	}{
		{"producer", producerErr, producerErr, 0},
		{"connection", nil, connectionErr, 1},
	} {
		for _, configured := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/logger %t", stage.name, configured), func(t *testing.T) {
				processDefault := captureProcessDefault(t)
				output := processDefault
				opts := []Option{WithDriver(&stubDriver{})}
				if configured {
					output = &logSink{}
					opts = append(opts, WithLogger(slog.New(slog.NewTextHandler(output, nil))))
				}
				client, err := New(context.Background(), testClientConfig(t), opts...)
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close(context.Background()) })
				client.mu.Lock()
				epoch := client.current.epoch
				client.current.epoch++
				client.mu.Unlock()
				retired := &stubConn{onClose: func(context.Context) error { return connectionErr }}
				client.retireConnection(context.Background(), &stubProducer{onClose: func(context.Context) error { return stage.producerErr }}, retired, epoch)
				require.Equal(t, stage.connectionCalls, retired.closes())
				require.Contains(t, output.String(), stage.loggedErr.Error())
				if configured {
					require.Empty(t, processDefault.String())
				}
			})
		}
	}
}

func TestEventRawKeepsAnEmptyBodyDistinctFromAMissingOne(t *testing.T) {
	require.NotNil(t, (&Event{raw: []byte{}}).Raw())
	require.Nil(t, (&Event{}).Raw())
}
