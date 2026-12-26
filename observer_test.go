package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/codec"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
	"github.com/bktrung/brokerkit/internal/version"
)

type observerTestKey struct{}

type failEncodeCodec struct{}

func (failEncodeCodec) Name() string               { return "json" }
func (failEncodeCodec) ContentType() string        { return "application/json" }
func (failEncodeCodec) Encode(any) ([]byte, error) { return nil, errors.New("forced encode failure") }
func (failEncodeCodec) Decode([]byte, any) error   { return nil }

// TestObserverPanicsAreLoggedOncePerKind also pins that no observer panic fails a publish, and that a
// failed trace injection leaves the trace of the causing event in place.
func TestObserverPanicsAreLoggedOncePerKind(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		phase string
		kinds []ObserverKind
	}{
		{"start", []ObserverKind{ObserverPublish, ObserverMessageBuilt}},
		{"finish", []ObserverKind{ObserverMessageBuilt, ObserverPublish}},
		{"record", []ObserverKind{ObserverDriverSelected}},
		{"inject", []ObserverKind{ObserverMessageBuilt}},
	} {
		t.Run(tc.phase, func(t *testing.T) {
			t.Parallel()
			observer := &tracingStubObserver{}
			switch tc.phase {
			case "start":
				observer.onStart = func(context.Context, StartEvent, Token) context.Context { panic("start panic") }
			case "finish":
				observer.onFinish = func(Token, FinishEvent) { panic("finish panic") }
			case "record":
				observer.onRecord = func(PointEvent) { panic("record panic") }
			case "inject":
				observer.onInject = func(context.Context) (string, string) { panic("inject panic") }
			}
			var logs logSink
			producer := &recordingProducer{}
			client := newPublishClient(t, producer, WithObserver(observer), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
			cause := WithCausedBy(&Event{envelope: Envelope{ID: "cause-1", TraceParent: "00-parent-parent-01", TraceState: "parent=1"}})
			for range 3 {
				_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload", cause)
				require.NoError(t, err)
				headers := messageHeaders(producer.lastPublished(t))
				require.Equal(t, "00-parent-parent-01", headers["traceparent"])
				require.Equal(t, "parent=1", headers["tracestate"])
			}
			quiescePublishClient(t, client)
			require.Equal(t, len(tc.kinds), strings.Count(logs.String(), "brokerkit observer panicked"), logs.String())
			for _, kind := range tc.kinds {
				require.Contains(t, logs.String(), fmt.Sprintf("kind=%s phase=%s", kind, tc.phase))
			}
		})
	}
}

func TestObserverFinishGuardAbandonsExactlyOnce(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		run  func(*observerFinishGuard)
		want ObserverOutcome
	}{
		{"panic abandons", func(*observerFinishGuard) { panic("boom") }, ObserverOutcomeAbandoned},
		{"explicit finish wins", func(g *observerFinishGuard) {
			g.finishWith(FinishEvent{Outcome: ObserverOutcomeOK, Results: []ObserverMessageResult{{ID: "x"}}})
		}, ObserverOutcomeOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rec := &stubObserver{}
			client := newPublishClient(t, &recordingProducer{}, WithObserver(rec))
			_, token := client.observeStart(context.Background(), StartEvent{Kind: ObserverProcess, At: client.options.clock.Now()})
			func() {
				defer func() { _ = recover() }()
				guard := client.newObserverGuard(ObserverProcess, token)
				defer guard.abandon()
				tc.run(&guard)
			}()
			_, finishes, _ := rec.snapshot()
			if len(finishes) != 1 || finishes[0].Outcome != tc.want {
				t.Fatalf("finishes = %+v, want 1 with outcome %q", finishes, tc.want)
			}
		})
	}
}

func TestObserverStartNilContextFallsBack(t *testing.T) {
	t.Parallel()
	rec := &stubObserver{onStart: func(context.Context, StartEvent, Token) context.Context { return nil }}
	client := newPublishClient(t, &recordingProducer{}, WithObserver(rec))
	caller := context.WithValue(context.Background(), observerTestKey{}, "caller")
	got, _ := client.observeStart(caller, StartEvent{Kind: ObserverProcess, At: client.options.clock.Now()})
	if got != caller {
		t.Fatal("nil observer context did not fall back to caller context")
	}
}

func TestWithBacklogPollInterval(t *testing.T) {
	t.Parallel()
	for in, want := range map[time.Duration]time.Duration{0: 15 * time.Second, time.Second: time.Second, -1: -1} {
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}), WithBacklogPollInterval(in))
		require.NoError(t, err, in)
		require.Equal(t, want, client.backlogPollInterval, in)
		require.NoError(t, client.Close(context.Background()))
	}
	_, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}), WithBacklogPollInterval(500*time.Millisecond))
	require.ErrorContains(t, err, "WithBacklogPollInterval")
}

func TestWithObserverNilIsNoObserver(t *testing.T) {
	t.Parallel()
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}), WithObserver(nil))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	require.Nil(t, client.observer)
	require.Nil(t, client.traceInjector)
}

func TestObserverPublishSingle(t *testing.T) {
	t.Parallel()
	rec := &stubObserver{}
	client := newPublishClient(t, &recordingProducer{}, WithObserver(rec))
	id, err := client.Publisher().Publish(context.Background(), "orders.created", map[string]string{"id": "42"}, WithCorrelationID("corr-1"))
	if err != nil || id == "" {
		t.Fatalf("Publish() = (%q, %v)", id, err)
	}
	starts, finishes, _ := rec.snapshot()
	require.Equal(t, []string{"record driver_selected", "start publish", "start message_built", "finish message_built", "finish publish"}, rec.orders())
	require.Len(t, starts, 2)
	require.Len(t, finishes, 2)
	require.Equal(t, PublishRoutePrimary, starts[0].Route)
	require.Equal(t, 1, starts[0].BatchSize)
	require.Equal(t, id, starts[1].MessageID)
	require.Equal(t, "orders.created", starts[1].EventType)
	require.Equal(t, "orders.created", starts[1].Topic)
	require.Equal(t, PriorityMedium, starts[1].Priority)
	require.Equal(t, 1, starts[1].Attempt)
	require.Equal(t, "corr-1", starts[1].CorrelationID)
	require.Equal(t, ObserverOutcomeOK, finishes[0].Outcome)
	require.Equal(t, ObserverOutcomeOK, finishes[1].Outcome)
	require.Equal(t, []ObserverMessageResult{{ID: id}}, finishes[1].Results)
}

// TestObserverPublishBatchResults pins that the caller and the observer see the same result of each
// message, and that installing an observer does not change what the caller gets.
func TestObserverPublishBatchResults(t *testing.T) {
	t.Parallel()
	fatal := &driver.Error{Driver: "test", Op: "publish", K: driver.KindFatal, Err: errors.New("broker refused")}
	permission := &driver.Error{Driver: "test", Op: "publish", K: driver.KindPermission, Err: errors.New("permission denied")}
	partial := func(failed map[int]error) error { return &driver.PublishError{Failed: failed} }
	built := []string{"start message_built", "finish message_built"}
	for _, tc := range []struct {
		name       string
		publishErr error
		encoder    codec.Codec
		methodErr  error // the exact error the call returns, when it is the driver's
		errs       []error
		classes    []ErrorClass
		topClass   ErrorClass
		builds     int // messages that got as far as an envelope
	}{
		{"partial", partial(map[int]error{1: fatal, 2: permission}), codec.JSON{}, nil, []error{nil, fatal, permission}, []ErrorClass{"", ErrorClassDriverFatal, ErrorClassDriverPermission}, ErrorClassDriverFatal, 3},
		{"transport", fatal, codec.JSON{}, fatal, []error{fatal, fatal, fatal}, []ErrorClass{ErrorClassDriverFatal, ErrorClassDriverFatal, ErrorClassDriverFatal}, ErrorClassDriverFatal, 3},
		{"missing partial cause", partial(map[int]error{1: nil}), codec.JSON{}, nil, nil, []ErrorClass{"", ErrorClassOther, ""}, ErrorClassOther, 3},
		{"nothing attempted", nil, failEncodeCodec{}, nil, nil, []ErrorClass{"", "", ""}, ErrorClassOther, 0},
	} {
		for _, observed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/observed=%v", tc.name, observed), func(t *testing.T) {
				t.Parallel()
				rec := &stubObserver{}
				opts := []Option{WithCodec(tc.encoder)}
				if observed {
					opts = append(opts, WithObserver(rec))
				}
				client := newPublishClient(t, &recordingProducer{publishErr: tc.publishErr}, opts...)
				result, err := client.Publisher().PublishBatch(context.Background(), []Message{
					{EventType: "orders.created", Payload: "one"},
					{EventType: "orders.created", Payload: "two"},
					{EventType: "orders.created", Payload: "three"},
				})
				unattempted := tc.publishErr == nil
				switch {
				case tc.methodErr != nil:
					require.Same(t, tc.methodErr, err)
				case unattempted:
					require.ErrorContains(t, err, "forced encode failure")
				default:
					require.NoError(t, err)
				}
				for i, want := range tc.errs {
					if want == nil {
						require.NoError(t, result.Results[i].Err, "index %d", i)
					} else {
						require.Same(t, want, result.Results[i].Err, "index %d", i)
					}
				}
				if !observed {
					return
				}
				order := []string{"record driver_selected", "start publish"}
				for range tc.builds {
					order = append(order, built...)
				}
				require.Equal(t, append(order, "finish publish"), rec.orders())
				finish := rec.finishesOf(ObserverPublish)[0]
				require.Equal(t, ObserverOutcomeError, finish.Outcome)
				require.Equal(t, tc.topClass, finish.ErrorClass)
				require.Len(t, finish.Results, len(tc.classes))
				for i, got := range finish.Results {
					require.Equal(t, tc.classes[i], got.ErrorClass, "index %d", i)
					require.Equal(t, !unattempted && tc.classes[i] == "", got.ID != "", "index %d has an ID only when it was published", i)
					if !unattempted {
						require.Equal(t, result.Results[i].ID, got.ID, "index %d", i)
					}
				}
			})
		}
	}
}

func TestObserverPublishTraceInjection(t *testing.T) {
	t.Parallel()
	parent := &Event{envelope: Envelope{ID: "cause-1", TraceParent: "00-parent-parent-01", TraceState: "parent=1", CorrelationID: "corr-parent"}}
	for _, tc := range []struct {
		name     string
		injTP    string
		injTS    string
		causedBy *Event
		wantTP   string
		wantTS   string
	}{
		{"injector values land in headers", "00-abc-def-01", "rojo=1", nil, "00-abc-def-01", "rojo=1"},
		{"empty injector keeps caused-by copy", "", "", parent, "00-parent-parent-01", "parent=1"},
		{"injector replaces caused-by copy", "00-new-new-01", "new=1", parent, "00-new-new-01", "new=1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			producer := &recordingProducer{}
			rec := &tracingStubObserver{traceParent: tc.injTP, traceState: tc.injTS}
			client := newPublishClient(t, producer, WithObserver(rec))
			var opts []PublishOption
			if tc.causedBy != nil {
				opts = append(opts, WithCausedBy(tc.causedBy))
			}
			_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload", opts...)
			require.NoError(t, err)
			headers := messageHeaders(producer.messages[0])
			require.Equal(t, tc.wantTP, headers["traceparent"])
			require.Equal(t, tc.wantTS, headers["tracestate"])
		})
	}
	t.Run("a trace that does not fit is left out", func(t *testing.T) {
		t.Parallel()
		producer := &recordingProducer{}
		rec := &tracingStubObserver{}
		client := newPublishClient(t, producer, WithObserver(rec), withClock(clock.NewFake(time.Unix(1000, 0))))
		publish := func() map[string]string {
			_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
			require.NoError(t, err)
			return messageHeaders(producer.lastPublished(t))
		}
		size := 0
		for key, value := range publish() {
			size += len(key) + len(value)
		}
		client.config.Codec.MaxHeaderBytes = size
		rec.traceParent, rec.traceState = "00-abc-def-01", "rojo=1"
		headers := publish()
		require.NotContains(t, headers, "traceparent")
		require.NotContains(t, headers, "tracestate")
	})
}

func TestPublishedHeadersAreTheEncodedEnvelope(t *testing.T) {
	t.Parallel()
	fake := clock.NewFake(time.Unix(1000, 0))
	producer := &recordingProducer{}
	client := newPublishClient(t, producer, withClock(fake))
	id, err := client.Publisher().Publish(context.Background(), "orders.created", "payload", WithCorrelationID("corr-1"), WithKey("k1"))
	require.NoError(t, err)
	want, err := Envelope{
		SpecVersion: "1.0", ID: id, Source: client.source, Type: "orders.created", Time: fake.Now().UTC(),
		DataContentType: "application/json", Priority: PriorityMedium, Attempt: 1, IdempotencyKey: id,
		CorrelationID: "corr-1", Producer: client.producer, PartitionKey: "k1",
	}.EncodeHeaders(CoreMaxHeaderBytes)
	require.NoError(t, err)
	require.Equal(t, want, messageHeaders(producer.messages[0]))
}

func TestErrorClassOf(t *testing.T) {
	t.Parallel()
	driverError := func(kind driver.Kind) error {
		return &driver.Error{Driver: "test", Op: "publish", K: kind, Err: errors.New("x")}
	}
	for _, tc := range []struct {
		err  error
		want ErrorClass
	}{
		{nil, ""},
		{driverError(driver.KindTransient), ErrorClassDriverTransient},
		{driverError(driver.KindFatal), ErrorClassDriverFatal},
		{driverError(driver.KindNotFound), ErrorClassDriverNotFound},
		{driverError(driver.KindTooLarge), ErrorClassDriverTooLarge},
		{driverError(driver.KindPermission), ErrorClassDriverPermission},
		{driverError(driver.KindNotification), ErrorClassDriverNotification},
		{Terminal(errors.New("x")), ErrorClassTerminal},
		{Drop(errors.New("x")), ErrorClassDropped},
		{errors.New("plain"), ErrorClassOther},
	} {
		require.Equal(t, tc.want, errorClassOf(tc.err), "%v", tc.err)
	}
	// What the handler said outranks the kind of a driver error it wraps.
	for want, err := range map[ErrorClass]error{
		ErrorClassTerminal: Terminal(driverError(driver.KindFatal)),
		ErrorClassDropped:  Drop(driverError(driver.KindFatal)),
	} {
		require.Equal(t, want, errorClassOf(err))
		outcome, class, terminal := processOutcome(handlerResult{err: err}, nil)
		require.Equal(t, ObserverOutcomeError, outcome)
		require.Equal(t, want, class)
		require.True(t, terminal, want)
	}
}

func TestObserverBatchTopicIsSetOnlyWhenShared(t *testing.T) {
	t.Parallel()
	high := []PublishOption{WithPriority(PriorityHigh)}
	for second, want := range map[string]string{"orders.created": "orders.created", "payments.created": ""} {
		rec := &stubObserver{}
		client := newPublishClient(t, &recordingProducer{}, WithObserver(rec))
		_, err := client.Publisher().PublishBatch(context.Background(), []Message{
			{EventType: "orders.created", Payload: "one", Opts: high},
			{EventType: second, Payload: "two", Opts: high},
		})
		require.NoError(t, err)
		finish := rec.finishesOf(ObserverPublish)[0]
		require.Equal(t, want, finish.Topic, "second topic %s", second)
		require.Equal(t, PriorityHigh, finish.Priority)
	}
}

func TestObserverEventsCarryTopicAndPriority(t *testing.T) {
	rec := &stubObserver{}
	client := newConsumeObserverClient(t, rec)
	attempts := 0
	sub := consumeTestSubscription("orders", func(context.Context, *Event) error {
		attempts++
		if attempts == 1 {
			return errors.New("retry once")
		}
		return nil
	})
	sub.Priorities = []Priority{PriorityHigh}
	sub.Retry = RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Millisecond}}
	ctx, _, _, _ := startConsumeRunner(t, client, sub)
	publishConsumeOne(t, client, ctx, "payload", WithPriority(PriorityHigh))
	rec.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
		return len(rec.finishesOf(ObserverSettle)) == 2
	})
	received := rec.pointsOf(ObserverDeliveryReceived)
	require.Len(t, received, 2)
	for i, point := range received {
		require.Equal(t, "orders.created", point.Topic, "delivery %d", i)
		require.Equal(t, PriorityHigh, point.Priority, "delivery %d", i)
	}
	for i, start := range rec.startsOf(ObserverSettle) {
		require.Equal(t, "orders.created", start.Topic, "settle %d", i)
		require.Equal(t, PriorityHigh, start.Priority, "settle %d", i)
	}
	for i, finish := range rec.finishesOf(ObserverSettle) {
		require.Equal(t, "orders.created", finish.Topic, "settle %d", i)
	}
	for kind, atLeast := range map[ObserverKind]int{ObserverMessageBuilt: 1, ObserverPublish: 2, ObserverProcess: 2, ObserverSettle: 2} {
		finishes := rec.finishesOf(kind)
		require.GreaterOrEqual(t, len(finishes), atLeast, kind)
		for _, finish := range finishes {
			require.True(t, finish.PriorityKnown && finish.Priority == PriorityHigh, "%s: %+v", kind, finish)
		}
	}
}

func TestObserverEventsCarryEnqueueTime(t *testing.T) {
	enqueuedAt := time.Unix(200, 123)
	rec := &stubObserver{}
	result := errors.New("retry")
	_, runner, _ := successorObserverRunner(t, nil, rec, map[string]Handler{
		"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { return result }),
	})
	msg := retryBridgeMessage(t, successorTestEnvelope("enqueue"), &dispatchSettler{})
	msg.EnqueuedAt, msg.EnqueuedAtSource = enqueuedAt, driver.EnqueueSourceBroker
	for _, tc := range []struct {
		result error
		points []ObserverKind
	}{
		{errors.New("retry"), []ObserverKind{ObserverRetryScheduled}},
		{Terminal(errors.New("terminal")), []ObserverKind{ObserverDeadLetterDecided, ObserverDeadLetterPublished}},
	} {
		result = tc.result
		require.True(t, dispatchMessage(runner, context.Background(), msg, &Envelope{}, new(bool), &deliveryState{}))
		for _, kind := range tc.points {
			points := rec.pointsOf(kind)
			require.Len(t, points, 1, kind)
			require.Equal(t, enqueuedAt, points[0].EnqueuedAt, kind)
			require.Equal(t, EnqueuedAtBroker, points[0].EnqueuedAtSource, kind)
		}
	}
	processed := rec.startsOf(ObserverProcess)
	require.Len(t, processed, 2)
	require.Equal(t, enqueuedAt, processed[0].EnqueuedAt)
	require.Equal(t, EnqueuedAtBroker, processed[0].EnqueuedAtSource)
}

func TestObserverDeliveryReceivedFields(t *testing.T) {
	stamp := time.Unix(300, 0)
	ids := []driver.Header{{Key: "id", Value: []byte("id-1")}, {Key: "brokerkitcorrelationid", Value: []byte("corr-1")}}
	for _, tc := range []struct {
		name string
		msg  driver.InboundMessage
		want PointEvent
	}{
		{"nothing known", driver.InboundMessage{}, PointEvent{}},
		{"IDs come from the headers", driver.InboundMessage{Headers: ids}, PointEvent{MessageID: "id-1", CorrelationID: "corr-1"}},
		{"a source without a time", driver.InboundMessage{EnqueuedAtSource: driver.EnqueueSourceProducer}, PointEvent{}},
		{"a time without a source", driver.InboundMessage{EnqueuedAt: stamp}, PointEvent{EnqueuedAt: stamp}},
		{"producer time", driver.InboundMessage{EnqueuedAt: stamp, EnqueuedAtSource: driver.EnqueueSourceProducer}, PointEvent{EnqueuedAt: stamp, EnqueuedAtSource: EnqueuedAtProducer}},
		{"broker time", driver.InboundMessage{EnqueuedAt: stamp, EnqueuedAtSource: driver.EnqueueSourceBroker}, PointEvent{EnqueuedAt: stamp, EnqueuedAtSource: EnqueuedAtBroker}},
		{"unknown source", driver.InboundMessage{EnqueuedAt: stamp, EnqueuedAtSource: driver.EnqueueSource(99)}, PointEvent{EnqueuedAt: stamp}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &stubObserver{}
			_, runner, _ := successorObserverRunner(t, nil, rec, nil)
			ch := make(chan delivery, 1)
			require.True(t, enqueueDelivery(runner, context.Background(), ch, tc.msg))
			runner.inflight.Done()
			received := rec.pointsOf(ObserverDeliveryReceived)
			require.Len(t, received, 1)
			require.Equal(t, tc.want.MessageID, received[0].MessageID)
			require.Equal(t, tc.want.CorrelationID, received[0].CorrelationID)
			require.Equal(t, tc.want.EnqueuedAt, received[0].EnqueuedAt)
			require.Equal(t, tc.want.EnqueuedAtSource, received[0].EnqueuedAtSource)
		})
	}
}

func TestObserverDriverSelected(t *testing.T) {
	t.Parallel()
	rec := &stubObserver{}
	cfg := testClientConfig(t)
	cfg.Broker.Endpoints = []string{"amqp://user:pw@h:5672/vh"}
	client, err := New(context.Background(), cfg, WithDriver(&stubDriver{name: "test"}), WithObserver(rec))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	selected := rec.pointsOf(ObserverDriverSelected)
	require.Len(t, selected, 1)
	require.Equal(t, "test", selected[0].DriverName)
	require.Equal(t, "h", selected[0].ServerAddress)
	require.Equal(t, 5672, selected[0].ServerPort)
	require.NotEmpty(t, selected[0].SDKVersion)
	require.Equal(t, version.SDK(), selected[0].SDKVersion)
}

// startObservedReconnect loses the first connection and lets the first rebuild attempt run.
func startObservedReconnect(t *testing.T, maxAttempts, failOpens int, cause error) (*Client, *reconnectTestDriver, *stubObserver, error) {
	t.Helper()
	fake := &recordingClock{Fake: clock.NewFake(time.Unix(0, 0))}
	d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
	rec := &stubObserver{}
	cfg := testClientConfig(t)
	cfg.Broker.Endpoints = []string{"amqp://user:pw@h:5672/vh"}
	cfg.Broker.MaxReconnectAttempts = maxAttempts
	client, err := New(context.Background(), cfg, WithDriver(d), WithObserver(rec), withClock(fake))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	client.reconnectRandom = func() float64 { return 1 }
	d.setFailOpens(failOpens)
	require.NoError(t, client.requestReconnect(cause, 0))
	advanceReconnect(t, fake, 500*time.Millisecond, 1)
	return client, d, rec, client.awaitRebuild(context.Background(), nil, 0, nil)
}

func TestObserverReconnectLifecycle(t *testing.T) {
	t.Parallel()
	t.Run("one loss is reported once", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			cause := &driver.Error{Driver: "test", Op: "test", K: driver.KindTransient, Err: errors.New("boom")}
			client, d, rec, err := startObservedReconnect(t, 0, 0, cause)
			require.NoError(t, err)
			synctest.Wait()
			opens := d.OpenCount()
			client.mu.Lock()
			epoch := client.current.epoch
			client.mu.Unlock()
			// A late report about the connection that was already replaced.
			client.reconnectRequests <- reconnectRequest{cause: errors.New("stale"), epoch: epoch - 1}
			synctest.Wait()
			require.Empty(t, client.reconnectRequests)
			require.Equal(t, opens, d.OpenCount())
			lost, restored := rec.pointsOf(ObserverConnectionLost), rec.pointsOf(ObserverConnectionRestored)
			require.Len(t, lost, 1)
			require.Len(t, restored, 1)
			require.Equal(t, ErrorClassDriverTransient, lost[0].ErrorClass)
			require.Equal(t, 500*time.Millisecond, restored[0].Downtime)
			for _, point := range []PointEvent{lost[0], restored[0]} {
				require.Equal(t, "h", point.ServerAddress, point.Kind)
				require.Equal(t, 5672, point.ServerPort, point.Kind)
			}
		})
	})
	t.Run("a connection that stays lost is not restored", func(t *testing.T) {
		t.Parallel()
		_, _, rec, err := startObservedReconnect(t, 1, 1, errors.New("exhaust cause"))
		require.Error(t, err)
		require.Len(t, rec.pointsOf(ObserverConnectionLost), 1)
		require.Empty(t, rec.pointsOf(ObserverConnectionRestored))
	})
}

func newObservedDrainRunner(t *testing.T, rec Observer) *Runner {
	t.Helper()
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}), WithObserver(rec))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	client.config.Lifecycle.DrainTimeout = 5 * time.Second
	runner := &Runner{
		client:       client,
		subscription: Subscription{Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}},
		lifecycle:    lifecycle.New(),
		done:         make(chan struct{}),
		drainStarted: make(chan struct{}),
		started:      true,
	}
	require.NoError(t, runner.lifecycle.Transition(lifecycle.Ready))
	return runner
}

func TestObserverDrain(t *testing.T) {
	t.Parallel()
	t.Run("started runner", func(t *testing.T) {
		t.Parallel()
		rec := &stubObserver{}
		runner := newObservedDrainRunner(t, rec)
		runner.inflight.Add()
		drainDone := make(chan error, 1)
		go func() { drainDone <- runner.Drain(context.Background()) }()
		rec.waitFor(t, 2*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
			return len(rec.startsOf(ObserverDrain)) == 1
		})
		start := rec.startsOf(ObserverDrain)[0]
		require.Equal(t, 1, start.Drain.InFlight)
		require.Equal(t, 5*time.Second, start.Drain.Timeout)
		runner.inflight.Done()
		close(runner.done)
		require.NoError(t, waitCh(t, drainDone, 2*time.Second, "Drain"))
		finish := rec.finishesOf(ObserverDrain)[0]
		require.Equal(t, ObserverOutcomeOK, finish.Outcome)
		require.Equal(t, 1, finish.Drain.Drained)
		require.Equal(t, 0, finish.Drain.Remaining)
	})
	t.Run("not started records nothing", func(t *testing.T) {
		t.Parallel()
		rec := &stubObserver{}
		runner := newObservedDrainRunner(t, rec)
		runner.started = false
		require.NoError(t, runner.Drain(context.Background()))
		require.Empty(t, rec.startsOf(ObserverDrain))
		require.Empty(t, rec.finishesOf(ObserverDrain))
	})
	t.Run("context ends first", func(t *testing.T) {
		t.Parallel()
		rec := &stubObserver{}
		runner := newObservedDrainRunner(t, rec)
		runner.inflight.Add()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		require.ErrorIs(t, runner.Drain(ctx), context.Canceled)
		finish := rec.finishesOf(ObserverDrain)[0]
		require.Equal(t, ObserverOutcomeError, finish.Outcome)
		require.Equal(t, errorClassOf(context.Canceled), finish.ErrorClass)
	})
}

var errBindingObserverBound = errors.New("observer already bound")

// bindingObserver counts every unbind and is deliberately not idempotent, so a double release shows
// in unbinds.
type bindingObserver struct {
	stubObserver
	bindErr               error
	unbindStarted         chan struct{}
	unbindRelease         chan struct{}
	bindMu                sync.Mutex
	bound                 bool
	binds                 int
	unbinds               int
	boundAtDriverSelected []bool
}

func (o *bindingObserver) BindClient() (func(), error) {
	o.bindMu.Lock()
	defer o.bindMu.Unlock()
	if o.bindErr != nil {
		return nil, o.bindErr
	}
	if o.bound {
		return nil, errBindingObserverBound
	}
	o.bound = true
	o.binds++
	return func() {
		if o.unbindStarted != nil {
			close(o.unbindStarted)
			<-o.unbindRelease
		}
		o.bindMu.Lock()
		defer o.bindMu.Unlock()
		o.bound = false
		o.unbinds++
	}, nil
}

func (o *bindingObserver) Record(event PointEvent) {
	if event.Kind == ObserverDriverSelected {
		o.bindMu.Lock()
		o.boundAtDriverSelected = append(o.boundAtDriverSelected, o.bound)
		o.bindMu.Unlock()
	}
	o.stubObserver.Record(event)
}

func (o *bindingObserver) requireState(t *testing.T, wantBound bool, wantBinds, wantUnbinds int) {
	t.Helper()
	o.bindMu.Lock()
	defer o.bindMu.Unlock()
	require.Equal(t, wantBound, o.bound)
	require.Equal(t, wantBinds, o.binds)
	require.Equal(t, wantUnbinds, o.unbinds)
}

func TestObserverBinder(t *testing.T) {
	t.Parallel()
	open := func(t *testing.T, cfg Config, rec Observer, opts ...Option) (*Client, error) {
		client, err := New(context.Background(), cfg, append([]Option{WithDriver(&stubDriver{}), WithObserver(rec)}, opts...)...)
		if err == nil {
			t.Cleanup(func() { _ = client.Close(context.Background()) })
		}
		return client, err
	}
	t.Run("refusal opens nothing", func(t *testing.T) {
		t.Parallel()
		errRefused := errors.New("observer refused")
		rec := &bindingObserver{bindErr: errRefused}
		d := &stubDriver{}
		client, err := open(t, testClientConfig(t), rec, WithDriver(d))
		require.Nil(t, client)
		require.ErrorIs(t, err, errRefused)
		require.ErrorContains(t, err, "brokerkit: bind observer: ")
		require.Empty(t, d.opens())
		require.Empty(t, rec.orders())
	})
	t.Run("not called on validation failure", func(t *testing.T) {
		t.Parallel()
		missingCodec := testClientConfig(t)
		missingCodec.Codec.Default = "missing"
		missingEnv := testClientConfig(t)
		missingEnv.Env = ""
		for _, tc := range []struct {
			name string
			cfg  Config
			opts []Option
		}{
			{"option error", testClientConfig(t), []Option{WithLogger(nil)}},
			{"invalid config", missingEnv, nil},
			{"unregistered codec", missingCodec, nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rec := &bindingObserver{}
				_, err := open(t, tc.cfg, rec, tc.opts...)
				require.Error(t, err)
				rec.requireState(t, false, 0, 0)
			})
		}
	})
	t.Run("rolls back failed New", func(t *testing.T) {
		t.Parallel()
		failAdmin := &stubAdmin{onEnsureTopology: func(context.Context, driver.TopologySpec) (driver.TopologyDiff, error) {
			return driver.TopologyDiff{}, errors.New("topology boom")
		}}
		for _, tc := range []struct {
			name string
			drv  driver.Driver
		}{
			{"open error", &stubDriver{onOpen: func(context.Context, driver.Config) (driver.Conn, error) { return nil, errors.New("open boom") }}},
			{"nil conn", &stubDriver{onOpen: func(context.Context, driver.Config) (driver.Conn, error) { return nil, nil }}},
			{"topology without admin", &dispatchDriver{conn: &dispatchConn{}}},
			{"topology error", &stubDriver{conn: &stubConn{admin: failAdmin}}},
			{"topology and close error", &stubDriver{conn: &stubConn{admin: failAdmin, onClose: func(context.Context) error { return errors.New("close boom") }}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rec := &bindingObserver{}
				client, err := open(t, testClientConfig(t), rec, WithDriver(tc.drv), WithPublishTopics("orders.created"))
				require.Error(t, err)
				require.Nil(t, client)
				rec.requireState(t, false, 1, 1)
				require.Empty(t, rec.pointsOf(ObserverDriverSelected))
			})
		}
	})
	t.Run("bound from before driver_selected until close", func(t *testing.T) {
		t.Parallel()
		rec := &bindingObserver{}
		client, err := open(t, testClientConfig(t), rec)
		require.NoError(t, err)
		require.Equal(t, []bool{true}, rec.boundAtDriverSelected)
		_, err = open(t, testClientConfig(t), rec)
		require.ErrorIs(t, err, errBindingObserverBound)
		rec.requireState(t, true, 1, 0)
		for range 2 {
			require.NoError(t, client.Close(context.Background()))
			rec.requireState(t, false, 1, 1)
		}
	})
	t.Run("without binder is shareable", func(t *testing.T) {
		t.Parallel()
		rec := &stubObserver{}
		for range 2 {
			_, err := open(t, testClientConfig(t), rec)
			require.NoError(t, err)
		}
		require.Len(t, rec.pointsOf(ObserverDriverSelected), 2)
	})
}
