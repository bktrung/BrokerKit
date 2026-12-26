package brokerkit_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	//nolint:depguard // provider construction is part of the otelkit lifecycle check.
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	//nolint:depguard // provider construction is part of the otelkit lifecycle check.
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	//nolint:depguard // provider construction is part of the log context test.
	"go.opentelemetry.io/otel/trace"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"

	//nolint:depguard // the lifecycle test exercises the public client through the in-memory driver.
	"github.com/bktrung/brokerkit/drivers/inmem"
	"github.com/bktrung/brokerkit/otelkit"
)

// TestCopyIsConfirmedBeforeTheOriginalIsSettled pins that a delivery is acknowledged only after the
// copy that carries its work forward was durably published. A core that acknowledged first would
// lose the message whenever that publish failed. The retry and dead-letter paths are separate code.
func TestCopyIsConfirmedBeforeTheOriginalIsSettled(t *testing.T) {
	for _, tc := range []struct {
		name  string
		retry brokerkit.RetryConfig
	}{
		{"retry", brokerkit.RetryConfig{MaxAttempts: 2, InitialInterval: time.Millisecond}},
		{"dead letter", brokerkit.RetryConfig{MaxAttempts: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newRecordingFixture(t)
				f.start(t, orderSubscription(tc.retry, f.failFirstAttempt))
				f.publish(t, "orders.created.v1", "the-order")
				settled := f.log.waitFor(t, eventSettled, 1)
				published := f.log.waitFor(t, eventPublished, 2)
				// The driver may deliver a message before its own Publish returns, so the copy is
				// found by its key and its new destination, not by position.
				if published.destination == settled.destination {
					published = f.log.waitFor(t, eventPublished, 1)
				}
				require.Equal(t, settled.key, published.key)
				require.NotEqual(t, settled.destination, published.destination)
				requireOrdered(t, f.log, f.log.waitFor(t, eventHandlerFailed, 1), published, settled)
				if tc.retry.MaxAttempts == 1 {
					return
				}
				copySettled := f.log.waitFor(t, eventSettled, 2)
				require.Equal(t, published.destination, copySettled.destination)
				require.Equal(t, published.key, copySettled.key)
				requireOrdered(t, f.log, published, f.log.waitFor(t, eventHandlerHandled, 1), copySettled)
				synctest.Wait()
				require.Equal(t, 1, f.log.count(eventHandlerFailed), f.log)
				require.Equal(t, 1, f.log.count(eventHandlerHandled), f.log)
			})
		})
	}
}

func TestDiscardCallbackWaitsForAckReturn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRecordingFixture(t)
		ack := f.log.hold(t, call{eventSettled, 1})
		cause := errors.New("discard this event")
		sub := orderSubscription(brokerkit.RetryConfig{MaxAttempts: 1},
			func(context.Context, *brokerkit.Event) error { return brokerkit.Drop(cause) })
		var reports []brokerkit.Discarded
		sub.OnDiscarded = func(_ context.Context, payload brokerkit.Discarded) { reports = append(reports, payload) }
		f.start(t, sub)
		id := f.publish(t, "orders.created.v1", "discarded")
		ack.waitStarted(t)
		synctest.Wait()
		require.Empty(t, reports, "OnDiscarded ran while Ack was held")
		ack.letGo()
		synctest.Wait()
		require.NoError(t, f.client.Close(t.Context()))
		require.Len(t, reports, 1)
		require.Equal(t, id, reports[0].Envelope.ID)
		require.JSONEq(t, `"discarded"`, string(reports[0].Body))
		require.Equal(t, brokerkit.DiscardDropped, reports[0].Reason)
		require.ErrorIs(t, reports[0].Err, cause)
	})
}

// TestCloseDrainsBeforeItClosesTheProducerAndConnection holds two publishes, each pinning one half
// of the order. The held retry copy keeps the runner's drain open, and the held application publish
// keeps the publish-idle wait open. A producer closed before either ends would be closed under work
// that still needs it.
func TestCloseDrainsBeforeItClosesTheProducerAndConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRecordingFixture(t)
		retryPublish, auditPublish := f.log.hold(t, call{eventPublished, 2}), f.log.hold(t, call{eventPublished, 3})
		// The retry copy must not become due during the drain and add a second delivery.
		f.start(t, orderSubscription(brokerkit.RetryConfig{MaxAttempts: 2, InitialInterval: time.Hour}, f.failFirstAttempt))
		f.publish(t, "orders.created.v1", "retried")
		retryPublish.waitStarted(t)
		auditDone := make(chan error, 1)
		go func() {
			_, err := f.client.Publisher().Publish(t.Context(), "orders.audit.v1", "audit", brokerkit.WithKey("audit"))
			auditDone <- err
		}()
		auditPublish.waitStarted(t)

		closeDone := f.close(t)
		f.log.waitFor(t, eventConsumerDrained, 1)
		f.requireStillClosing(t, closeDone, "a runner still owned a delivery")
		retryPublish.letGo()
		stopped := f.log.waitFor(t, eventConsumerStopped, 1)
		f.requireStillClosing(t, closeDone, "an application publish was in flight")
		auditPublish.letGo()
		require.NoError(t, <-closeDone)
		require.NoError(t, <-auditDone)

		require.Equal(t, 3, f.log.count(eventPublished), f.log)
		settled := f.log.waitFor(t, eventSettled, 1)
		copied, audit := f.log.waitFor(t, eventPublished, 2), f.log.waitFor(t, eventPublished, 3)
		require.Equal(t, "retried", copied.key)
		require.NotEqual(t, settled.destination, copied.destination)
		require.Equal(t, "audit", audit.key)
		requireOrdered(t, f.log, f.log.waitFor(t, eventConsumerDrained, 1), copied, settled, stopped, audit,
			f.log.waitFor(t, eventProducerClosing, 1), f.log.waitFor(t, eventProducerClosed, 1), f.log.waitFor(t, eventConnClosed, 1))
	})
}

// TestCloseFinishesARunnerWhileItsHandlerStillRuns uses a handler that ignores its context, so the
// core abandons the delivery and requeues it. Close must wait for that settlement, because Stop
// refuses while a delivery is outstanding, but it must not wait for the handler.
func TestCloseFinishesARunnerWhileItsHandlerStillRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRecordingFixture(t)
		nack := f.log.hold(t, call{eventNacked, 1})
		started, release := make(chan struct{}, 2), make(chan struct{})
		t.Cleanup(func() { close(release) })
		handlerReturned := false
		sub := orderSubscription(brokerkit.RetryConfig{MaxAttempts: 2, InitialInterval: time.Hour},
			func(context.Context, *brokerkit.Event) error {
				started <- struct{}{}
				<-release
				handlerReturned = true
				return nil
			})
		sub.HandlerTimeout = 30 * time.Millisecond
		f.start(t, sub)
		f.publish(t, "orders.created.v1", "abandoned")
		<-started

		closeDone := f.close(t)
		nack.waitStarted(t)
		f.requireStillClosing(t, closeDone, "the abandoned delivery was not settled")
		require.Zero(t, f.log.count(eventConsumerStopped), f.log)
		nack.letGo()
		require.NoError(t, <-closeDone)
		require.False(t, handlerReturned)

		nacked := f.log.waitFor(t, eventNacked, 1)
		require.Equal(t, "abandoned", nacked.key)
		require.Equal(t, f.log.waitFor(t, eventPublished, 1).destination, nacked.destination)
		requireOrdered(t, f.log, nacked, f.log.waitFor(t, eventConsumerStopped, 1),
			f.log.waitFor(t, eventProducerClosing, 1), f.log.waitFor(t, eventProducerClosed, 1), f.log.waitFor(t, eventConnClosed, 1))
		require.Zero(t, f.log.count(eventSettled), f.log)
		require.Zero(t, f.log.count(eventConsumerReleased), f.log)
		require.Empty(t, started, "the handler must run once")
	})
}

// TestCloseDrainsARunnerThatReleasedItsConsumer starts Close while a runner repairs itself: it has
// released its consumer, and the open of the replacement is held here. A drain that read a released
// consumer as nothing left to do would close the producer and the connection under that runner.
func TestCloseDrainsARunnerThatReleasedItsConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRecordingFixture(t)
		replacement := f.log.hold(t, call{eventConsumerCreated, 2})
		// The replacement ends with Release if the runner saw the drain before adopting it and with
		// Stop if after. Both are correct.
		teardown := f.log.hold(t, call{eventConsumerReleased, 2}, call{eventConsumerStopped, 1})
		f.start(t, orderSubscription(brokerkit.RetryConfig{MaxAttempts: 1}, func(context.Context, *brokerkit.Event) error { return nil }))
		f.publish(t, "orders.audit.v1", "opens the producer")
		f.consumerErrors <- errors.New("the consumer failed")
		released := f.log.waitFor(t, eventConsumerReleased, 1)
		replacement.waitStarted(t)

		closeDone := f.close(t)
		f.requireStillClosing(t, closeDone, "a runner was opening its replacement consumer")
		replacement.letGo()
		teardown.waitStarted(t)
		f.requireStillClosing(t, closeDone, "a runner was tearing its replacement consumer down")
		teardown.letGo()
		require.NoError(t, <-closeDone)
		requireOrdered(t, f.log, released, f.log.waitFor(t, eventConsumerCreated, 2),
			f.log.waitFor(t, eventProducerClosing, 1), f.log.waitFor(t, eventProducerClosed, 1), f.log.waitFor(t, eventConnClosed, 1))
	})
}

func TestClientGoroutineLeak(t *testing.T) {
	const patience = 2 * time.Second
	for _, tc := range []struct {
		name     string
		consume  bool
		end      func(t *testing.T, cancelRun context.CancelFunc, runner *brokerkit.Runner)
		observed bool
	}{
		{name: "publish only"},
		{name: "drain then close", consume: true, observed: true, end: func(t *testing.T, _ context.CancelFunc, runner *brokerkit.Runner) {
			require.NoError(t, runner.Drain(t.Context()))
		}},
		{name: "cancel then close", consume: true, end: func(_ *testing.T, cancelRun context.CancelFunc, _ *brokerkit.Runner) { cancelRun() }},
		{name: "close only", consume: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := brokerkit.ModuleGoroutineIDs()
			var opts []brokerkit.Option
			if tc.observed {
				meters, tracers := sdkmetric.NewMeterProvider(), sdktrace.NewTracerProvider()
				defer func() {
					require.NoError(t, meters.Shutdown(context.Background()))
					require.NoError(t, tracers.Shutdown(context.Background()))
				}()
				observer, err := otelkit.New(otelkit.WithMeterProvider(meters), otelkit.WithTracerProvider(tracers))
				require.NoError(t, err)
				opts = append(opts, brokerkit.WithObserver(observer))
			}
			client := newOrdersClient(t, inmem.New(), opts...)
			handled, runDone := make(chan struct{}), make(chan struct{})
			runCtx, cancelRun := context.WithCancel(context.Background())
			defer cancelRun()
			if tc.consume {
				runner, err := client.Subscribe(context.Background(), orderSubscription(brokerkit.RetryConfig{MaxAttempts: 1},
					func(context.Context, *brokerkit.Event) error { close(handled); return nil }))
				require.NoError(t, err)
				go func() { defer close(runDone); _ = runner.Run(runCtx) }()
				_, err = client.Publisher().Publish(context.Background(), "orders.created.v1", "payload")
				require.NoError(t, err)
				brokerkit.WaitSignal(t, handled, patience, "the handler")
				if tc.end != nil {
					tc.end(t, cancelRun, runner)
					brokerkit.WaitSignal(t, runDone, patience, "Run")
				}
			} else {
				_, err := client.Publisher().Publish(context.Background(), "orders.created.v1", "payload")
				require.NoError(t, err)
				close(runDone)
			}
			closeCtx, cancelClose := context.WithTimeout(context.Background(), patience)
			defer cancelClose()
			require.NoError(t, client.Close(closeCtx))
			brokerkit.WaitSignal(t, runDone, patience, "Run")
			brokerkit.AssertNoNewModuleGoroutines(t, before, patience)
		})
	}
}

type capturedLog struct {
	message   string
	attrs     map[string]string
	spanValid bool
}

// logCapture is a slog.Handler that queues every record. The buffer holds more than a test logs.
type logCapture chan capturedLog

func (logCapture) Enabled(context.Context, slog.Level) bool { return true }
func (c logCapture) WithAttrs([]slog.Attr) slog.Handler     { return c }
func (c logCapture) WithGroup(string) slog.Handler          { return c }

func (c logCapture) Handle(ctx context.Context, record slog.Record) error {
	captured := capturedLog{record.Message, map[string]string{}, trace.SpanContextFromContext(ctx).IsValid()}
	record.Attrs(func(attr slog.Attr) bool {
		captured.attrs[attr.Key] = attr.Value.String()
		return true
	})
	c <- captured
	return nil
}

func (c logCapture) waitFor(t *testing.T, message string) capturedLog {
	t.Helper()
	timeout := time.After(time.Minute)
	for {
		select {
		case record := <-c:
			if record.message == message {
				return record
			}
		case <-timeout:
			t.Fatalf("did not capture %q", message)
		}
	}
}

func TestLogContext(t *testing.T) {
	start := func(t *testing.T, sub brokerkit.Subscription) (logCapture, string) {
		tracers := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
		observer, err := otelkit.New(otelkit.WithTracerProvider(tracers))
		require.NoError(t, err)
		logs := make(logCapture, 256)
		client := newOrdersClient(t, inmem.New(), brokerkit.WithLogger(slog.New(logs)), brokerkit.WithObserver(observer))
		runner, err := client.Subscribe(context.Background(), sub)
		require.NoError(t, err)
		runCtx, span := tracers.Tracer("log-context-test").Start(context.Background(), "runner")
		t.Cleanup(func() { span.End() })
		go func() { _ = runner.Run(runCtx) }()
		id, err := client.Publisher().Publish(context.Background(), "orders.created.v1", "payload")
		require.NoError(t, err)
		return logs, id
	}
	t.Run("stuck worker carries process span and message fields", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			logs, id := start(t, orderSubscription(brokerkit.RetryConfig{MaxAttempts: 1},
				func(context.Context, *brokerkit.Event) error { <-release; return nil }))
			record := logs.waitFor(t, "brokerkit stuck worker")
			close(release)
			require.True(t, record.spanValid)
			require.Equal(t, id, record.attrs["event_id"])
			require.Equal(t, "orders.created", record.attrs["topic"])
		})
	})
	t.Run("terminal notification panic carries parent span", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sub := orderSubscription(brokerkit.RetryConfig{MaxAttempts: 1},
				func(context.Context, *brokerkit.Event) error { return brokerkit.Terminal(errors.New("terminal")) })
			sub.OnDeadLetter = func(context.Context, brokerkit.DeadLettered) { panic("notification panic") }
			logs, _ := start(t, sub)
			record := logs.waitFor(t, "brokerkit terminal notification panicked")
			require.True(t, record.spanValid)
			require.Equal(t, "dead-letter", record.attrs["kind"])
		})
	})
}

type eventKind string

// The driver calls are logged when they return, except eventProducerClosing.
const (
	eventPublished        eventKind = "publish"
	eventSettled          eventKind = "ack"
	eventNacked           eventKind = "nack"
	eventConsumerCreated  eventKind = "consumer created"
	eventConsumerDrained  eventKind = "consumer drain"
	eventConsumerStopped  eventKind = "consumer stop"
	eventConsumerReleased eventKind = "consumer release"
	eventProducerClosing  eventKind = "producer close called"
	eventProducerClosed   eventKind = "producer close"
	eventConnClosed       eventKind = "conn close"
	eventHandlerFailed    eventKind = "handler failed"
	eventHandlerHandled   eventKind = "handler handled"
)

type loggedEvent struct {
	seq              int
	kind             eventKind
	destination, key string
	err              error
}

// call names the nth driver call of a kind, counted from one when it begins.
type call struct {
	kind eventKind
	nth  int
}

// callHold stops a driver call after the driver returned and before the core sees it return, so the
// core still counts the call in flight and cancelling the caller cannot make it fail.
type callHold struct {
	started, release   chan struct{}
	startOnce, endOnce sync.Once
}

func (h *callHold) letGo() { h.endOnce.Do(func() { close(h.release) }) }

func (h *callHold) waitStarted(t *testing.T) {
	t.Helper()
	brokerkit.WaitSignal(t, h.started, 10*time.Second, "the held call")
}

type eventLog struct {
	mu      sync.Mutex
	events  []loggedEvent
	changed chan struct{} // closed and replaced by every new event
	begun   map[eventKind]int
	holds   map[call]*callHold
}

func (l *eventLog) hold(t *testing.T, calls ...call) *callHold {
	hold := &callHold{started: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(hold.letGo) // a failed test must not leave the client's own Close blocked
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range calls {
		l.holds[c] = hold
	}
	return hold
}

func (l *eventLog) record(event loggedEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	event.seq = len(l.events) + 1
	l.events = append(l.events, event)
	close(l.changed)
	l.changed = make(chan struct{})
}

func (l *eventLog) runCall(event loggedEvent, run func() error) error {
	l.mu.Lock()
	l.begun[event.kind]++
	hold := l.holds[call{event.kind, l.begun[event.kind]}]
	l.mu.Unlock()
	event.err = run()
	if hold != nil {
		hold.startOnce.Do(func() { close(hold.started) })
		<-hold.release
	}
	l.record(event)
	return event.err
}

func (l *eventLog) of(kind eventKind) (events []loggedEvent, changed <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, event := range l.events {
		if event.kind == kind {
			events = append(events, event)
		}
	}
	return events, l.changed
}

func (l *eventLog) count(kind eventKind) int {
	events, _ := l.of(kind)
	return len(events)
}

// waitFor returns the nth event of a kind, counted from one.
func (l *eventLog) waitFor(t *testing.T, kind eventKind, nth int) loggedEvent {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		events, changed := l.of(kind)
		if len(events) >= nth {
			return events[nth-1]
		}
		select {
		case <-changed:
		case <-timeout:
			t.Fatalf("no %q number %d; log:%s", kind, nth, l)
		}
	}
}

func (l *eventLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var b strings.Builder
	for _, e := range l.events {
		fmt.Fprintf(&b, "\n\t%d: %s %s key=%s err=%v", e.seq, e.kind, e.destination, e.key, e.err)
	}
	return b.String()
}

func requireOrdered(t *testing.T, log *eventLog, events ...loggedEvent) {
	t.Helper()
	for i := 1; i < len(events); i++ {
		require.Greater(t, events[i].seq, events[i-1].seq, "%q must follow %q; log:%s", events[i].kind, events[i-1].kind, log)
	}
}

// recordingDriver is the in-memory driver with every call logged and holdable.
type recordingDriver struct {
	driver.Driver
	log            *eventLog
	consumerErrors chan error
}

func (d *recordingDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	conn, err := d.Driver.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &recordingConn{conn, d.log, d.consumerErrors}, nil
}

type recordingConn struct {
	driver.Conn
	log            *eventLog
	consumerErrors chan error
}

func (c *recordingConn) Producer(ctx context.Context, cfg driver.ProducerConfig) (driver.Producer, error) {
	producer, err := c.Conn.Producer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &recordingProducer{producer, c.log}, nil
}

func (c *recordingConn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	var consumer driver.Consumer
	err := c.log.runCall(loggedEvent{kind: eventConsumerCreated}, func() (err error) {
		consumer, err = c.Conn.Consumer(ctx, cfg)
		return err
	})
	if err != nil {
		return nil, err
	}
	recording := &recordingConsumer{consumer, consumer.(driver.Pauser), c.log, make(chan driver.InboundMessage), c.consumerErrors}
	// This hop can hold a delivery while the core's drain sees an empty channel. The delivery is then
	// never settled and Stop refuses, so keep deliveries off the consumer while the client closes.
	go func() {
		defer close(recording.messages)
		for message := range consumer.Messages() {
			message.Settle = &recordingSettler{message.Settle, c.log, message.Destination, string(message.Key)}
			recording.messages <- message
		}
	}()
	return recording, nil
}

func (c *recordingConn) Close(ctx context.Context) error {
	return c.log.runCall(loggedEvent{kind: eventConnClosed}, func() error { return c.Conn.Close(ctx) })
}

type recordingProducer struct {
	driver.Producer
	log *eventLog
}

func (p *recordingProducer) Publish(ctx context.Context, msgs ...driver.OutboundMessage) error {
	event := loggedEvent{kind: eventPublished, destination: msgs[0].Destination, key: string(msgs[0].Key)}
	return p.log.runCall(event, func() error { return p.Producer.Publish(ctx, msgs...) })
}

func (p *recordingProducer) Close(ctx context.Context) error {
	p.log.record(loggedEvent{kind: eventProducerClosing})
	return p.log.runCall(loggedEvent{kind: eventProducerClosed}, func() error { return p.Producer.Close(ctx) })
}

type recordingConsumer struct {
	driver.Consumer
	driver.Pauser
	log      *eventLog
	messages chan driver.InboundMessage
	errs     chan error
}

func (c *recordingConsumer) Messages() <-chan driver.InboundMessage { return c.messages }
func (c *recordingConsumer) Errors() <-chan error                   { return c.errs }

func (c *recordingConsumer) Drain(ctx context.Context) error {
	return c.log.runCall(loggedEvent{kind: eventConsumerDrained}, func() error { return c.Consumer.Drain(ctx) })
}

func (c *recordingConsumer) Stop(ctx context.Context) error {
	return c.log.runCall(loggedEvent{kind: eventConsumerStopped}, func() error { return c.Consumer.Stop(ctx) })
}

func (c *recordingConsumer) Release(ctx context.Context) error {
	return c.log.runCall(loggedEvent{kind: eventConsumerReleased}, func() error { return c.Consumer.Release(ctx) })
}

type recordingSettler struct {
	driver.Settler
	log              *eventLog
	destination, key string
}

// Start passes the claim on, because the core finds it by type assertion.
func (s *recordingSettler) Start() error {
	if starter, ok := s.Settler.(driver.Starter); ok {
		return starter.Start()
	}
	return nil
}

func (s *recordingSettler) Ack(ctx context.Context) error {
	return s.log.runCall(loggedEvent{kind: eventSettled, destination: s.destination, key: s.key}, func() error { return s.Settler.Ack(ctx) })
}

func (s *recordingSettler) Nack(ctx context.Context, opt driver.NackOptions) error {
	return s.log.runCall(loggedEvent{kind: eventNacked, destination: s.destination, key: s.key}, func() error { return s.Settler.Nack(ctx, opt) })
}

type recordingFixture struct {
	client         *brokerkit.Client
	log            *eventLog
	consumerErrors chan error
	attempts       int
}

func newRecordingFixture(t *testing.T) *recordingFixture {
	t.Helper()
	log := &eventLog{changed: make(chan struct{}), begun: map[eventKind]int{}, holds: map[call]*callHold{}}
	d := &recordingDriver{inmem.New(), log, make(chan error, 1)}
	return &recordingFixture{client: newOrdersClient(t, d), log: log, consumerErrors: d.consumerErrors}
}

// start returns once the consumer is open. Topology is declared before that, so a publish made after
// it cannot miss a destination.
func (f *recordingFixture) start(t *testing.T, sub brokerkit.Subscription) {
	t.Helper()
	runner, err := f.client.Subscribe(context.Background(), sub)
	require.NoError(t, err)
	go func() { _ = runner.Run(context.Background()) }()
	f.log.waitFor(t, eventConsumerCreated, 1)
}

func (f *recordingFixture) publish(t *testing.T, eventType, key string) string {
	t.Helper()
	id, err := f.client.Publisher().Publish(t.Context(), eventType, key, brokerkit.WithKey(key))
	require.NoError(t, err)
	return id
}

func (f *recordingFixture) failFirstAttempt(context.Context, *brokerkit.Event) error {
	f.attempts++
	if f.attempts == 1 {
		f.log.record(loggedEvent{kind: eventHandlerFailed})
		return errors.New("first attempt fails")
	}
	f.log.record(loggedEvent{kind: eventHandlerHandled})
	return nil
}

func (f *recordingFixture) close(t *testing.T) <-chan error {
	done := make(chan error, 1)
	go func() { done <- f.client.Close(t.Context()) }()
	return done
}

// requireStillClosing is called while something that Close must wait for is held.
func (f *recordingFixture) requireStillClosing(t *testing.T, closeDone <-chan error, because string) {
	t.Helper()
	synctest.Wait()
	require.Empty(t, closeDone, "Close returned while %s; log:%s", because, f.log)
	require.Zero(t, f.log.count(eventProducerClosing), "the producer was closed while %s; log:%s", because, f.log)
	require.Zero(t, f.log.count(eventConnClosed), "the connection was closed while %s; log:%s", because, f.log)
}

func newOrdersClient(t testing.TB, d driver.Driver, opts ...brokerkit.Option) *brokerkit.Client {
	t.Helper()
	client, err := brokerkit.New(context.Background(), brokerkit.Config{
		Env: "test", Service: "orders",
		Broker:    brokerkit.BrokerConfig{Driver: "inmem"},
		Topology:  brokerkit.TopologyConfig{Policy: brokerkit.TopologyDeclare},
		Lifecycle: brokerkit.LifecycleConfig{DrainTimeout: 10 * time.Second, HandlerGrace: time.Second, CloseTimeout: 5 * time.Second},
	}, append([]brokerkit.Option{
		brokerkit.WithDriver(d),
		brokerkit.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		brokerkit.WithPublishTopics("orders.created", "orders.audit"),
	}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
}

func orderSubscription(retry brokerkit.RetryConfig, handler brokerkit.HandlerFunc) brokerkit.Subscription {
	return brokerkit.Subscription{
		Name: "orders", Topics: []string{"orders.created"}, Concurrency: 1, Prefetch: 4,
		Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}, Retry: retry, HandlerTimeout: 2 * time.Second,
		Handlers: map[string]brokerkit.Handler{"orders.created.v1": handler},
	}
}
