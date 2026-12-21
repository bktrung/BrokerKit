package brokerkit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/dispatch"
	"github.com/bktrung/brokerkit/internal/testhook"
)

type observerTestKey struct{}

type panickingObserver struct{}

func (panickingObserver) Start(context.Context, StartEvent) (context.Context, Token) {
	panic("observer start panic")
}
func (panickingObserver) Finish(Token, FinishEvent) { panic("observer finish panic") }
func (panickingObserver) Record(PointEvent)         { panic("observer record panic") }

type failEncodeCodec struct{ err error }

func (c failEncodeCodec) Name() string        { return "json" }
func (c failEncodeCodec) ContentType() string { return "application/json" }
func (c failEncodeCodec) Encode(any) ([]byte, error) {
	if c.err != nil {
		return nil, c.err
	}
	return nil, errors.New("encode payload: forced failure")
}
func (c failEncodeCodec) Decode([]byte, any) error { return nil }

func TestObserverRecoverKeepsGoingAndLogsOncePerKind(t *testing.T) {
	t.Parallel()
	var logs logSink
	client := newPublishClient(t, &recordingProducer{},
		WithObserver(panickingObserver{}),
		WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
	)
	basePanics := strings.Count(logs.String(), "brokerkit observer panicked")
	for _, kind := range []ObserverKind{ObserverProcess, ObserverProcess, ObserverPublish} {
		_, _ = client.observeStart(context.Background(), StartEvent{Kind: kind, At: client.options.clock.Now()})
	}
	quiescePublishClient(t, client)
	if got := strings.Count(logs.String(), "brokerkit observer panicked") - basePanics; got != 2 {
		t.Fatalf("panic log lines = %d, want 2; output=%q", got, logs.String())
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
	for _, tc := range []struct {
		name    string
		in      time.Duration
		want    time.Duration
		wantNeg bool
		wantErr bool
	}{
		{"zero resolves to 15s", 0, 15 * time.Second, false, false},
		{"1s accepted", time.Second, time.Second, false, false},
		{"500ms rejected", 500 * time.Millisecond, 0, false, true},
		{"minus one disables", -1, 0, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}), WithBacklogPollInterval(tc.in))
			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), "WithBacklogPollInterval") {
					t.Fatalf("error = %v, want WithBacklogPollInterval rejection", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close(context.Background()) })
			if tc.wantNeg {
				if client.backlogPollInterval >= 0 {
					t.Fatalf("interval = %v, want negative", client.backlogPollInterval)
				}
			} else if client.backlogPollInterval != tc.want {
				t.Fatalf("interval = %v, want %v", client.backlogPollInterval, tc.want)
			}
		})
	}
}

func TestWithObserverNilIsNoObserver(t *testing.T) {
	t.Parallel()
	client, err := New(context.Background(), testClientConfig(t),
		WithDriver(&stubDriver{}), WithObserver(nil), withClock(clock.NewFake(time.Unix(0, 0))))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	if client.observer != nil || client.traceInjector != nil {
		t.Fatalf("observer/injector = (%v, %v), want nil", client.observer, client.traceInjector)
	}
}

func TestObserverPublishSingle(t *testing.T) {
	t.Parallel()
	rec := &stubObserver{}
	client := newPublishClient(t, &recordingProducer{}, WithObserver(rec))
	id, err := client.Publisher().Publish(context.Background(), "orders.created", map[string]string{"id": "42"}, WithCorrelationID("corr-1"))
	if err != nil || id == "" {
		t.Fatalf("Publish() = (%q, %v)", id, err)
	}
	starts, finishes, _, order := rec.snapshotAll()
	require.Equal(t, []string{"record driver_selected", "start publish", "start message_built", "finish message_built", "finish publish"}, order)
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

func TestObserverPublishBatchPartialAndBuildFailure(t *testing.T) {
	t.Parallel()
	t.Run("partial failure", func(t *testing.T) {
		t.Parallel()
		classified := &driver.Error{Driver: "test", Op: "publish", K: driver.KindFatal, Err: errors.New("broker rejected index 1")}
		rec := &stubObserver{}
		client := newPublishClient(t, &recordingProducer{publishErr: &driver.PublishError{Failed: map[int]error{1: classified}}}, WithObserver(rec))
		result, err := client.Publisher().PublishBatch(context.Background(), []Message{
			{EventType: "orders.created", Payload: "one"},
			{EventType: "orders.created", Payload: "two"},
			{EventType: "orders.created", Payload: "three"},
		})
		require.NoError(t, err)
		require.Equal(t, []int{1}, failedIndexes(result))
		_, finishes, _, order := rec.snapshotAll()
		require.Equal(t, []string{
			"record driver_selected",
			"start publish",
			"start message_built", "finish message_built",
			"start message_built", "finish message_built",
			"start message_built", "finish message_built",
			"finish publish",
		}, order)
		pf := finishes[len(finishes)-1]
		require.Equal(t, ObserverOutcomeError, pf.Outcome)
		require.Equal(t, ErrorClassDriverFatal, pf.ErrorClass)
		require.Len(t, pf.Results, len(result.Results))
		for i, want := range result.Results {
			require.Equal(t, want.ID, pf.Results[i].ID)
			require.Equal(t, errorClassOf(want.Err), pf.Results[i].ErrorClass)
		}
	})
	t.Run("codec build failure", func(t *testing.T) {
		t.Parallel()
		rec := &stubObserver{}
		client := newPublishClient(t, &recordingProducer{}, WithObserver(rec), WithCodec(failEncodeCodec{}))
		_, err := client.Publisher().PublishBatch(context.Background(), []Message{{EventType: "orders.created", Payload: "boom"}})
		require.Error(t, err)
		pf := rec.finishesOf(ObserverPublish)
		require.Len(t, pf, 1)
		require.Equal(t, ObserverOutcomeError, pf[0].Outcome)
	})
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
	t.Run("injection never fails publish under header pressure", func(t *testing.T) {
		t.Parallel()
		cfg := testClientConfig(t)
		cfg.Codec.MaxHeaderBytes = 512
		big := strings.Repeat("x", 1000)
		mk := func(opts ...Option) error {
			c, err := New(context.Background(), cfg, append([]Option{WithDriver(&stubDriver{})}, opts...)...)
			require.NoError(t, err)
			t.Cleanup(func() { _ = c.Close(context.Background()) })
			_, err = c.Publisher().Publish(context.Background(), "orders.created", "payload", WithHeader("x-debug", big))
			return err
		}
		injectErr := mk(WithObserver(&tracingStubObserver{traceParent: "00-abc-def-01", traceState: "rojo=1"}))
		plainErr := mk()
		require.Equal(t, plainErr == nil, injectErr == nil)
	})
}

func TestObserverPublishNoObserverHeadersUnchanged(t *testing.T) {
	t.Parallel()
	fake := clock.NewFake(time.Unix(1000, 0))
	producer := &recordingProducer{}
	client := newPublishClient(t, producer, withClock(fake))
	id, err := client.Publisher().Publish(context.Background(), "orders.created", "payload",
		WithCorrelationID("corr-noobs"), WithKey("k1"))
	require.NoError(t, err)
	gotHeaders := messageHeaders(producer.messages[0])
	expectedEnvelope := Envelope{
		SpecVersion:     "1.0",
		ID:              id,
		Source:          client.source,
		Type:            "orders.created",
		Time:            fake.Now().UTC(),
		DataContentType: client.options.codec.ContentType(),
		Priority:        PriorityMedium,
		Attempt:         1,
		IdempotencyKey:  id,
		CorrelationID:   "corr-noobs",
		Producer:        client.producer,
		PartitionKey:    "k1",
	}
	expected, err := expectedEnvelope.EncodeHeaders(effectiveHeaderLimit(client.config.Codec.MaxHeaderBytes, client.effective.MaxHeaderBytes))
	require.NoError(t, err)
	require.True(t, maps.Equal(expected, gotHeaders), "headers mismatch: got=%v want=%v", gotHeaders, expected)
	_, hasTrace := gotHeaders["traceparent"]
	require.False(t, hasTrace)
}

func TestErrorClassOfTable(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		err  error
		want ErrorClass
	}{
		{"nil", nil, ""},
		{"transient", &driver.Error{Driver: "test", Op: "publish", K: driver.KindTransient, Err: errors.New("x")}, ErrorClassDriverTransient},
		{"fatal", &driver.Error{Driver: "test", Op: "publish", K: driver.KindFatal, Err: errors.New("x")}, ErrorClassDriverFatal},
		{"not found", &driver.Error{Driver: "test", Op: "publish", K: driver.KindNotFound, Err: errors.New("x")}, ErrorClassDriverNotFound},
		{"too large", &driver.Error{Driver: "test", Op: "publish", K: driver.KindTooLarge, Err: errors.New("x")}, ErrorClassDriverTooLarge},
		{"permission", &driver.Error{Driver: "test", Op: "publish", K: driver.KindPermission, Err: errors.New("x")}, ErrorClassDriverPermission},
		{"notification", &driver.Error{Driver: "test", Op: "publish", K: driver.KindNotification, Err: errors.New("x")}, ErrorClassDriverNotification},
		{"terminal", Terminal(errors.New("terminal")), ErrorClassTerminal},
		{"dropped", Drop(errors.New("dropped")), ErrorClassDropped},
		{"other", errors.New("plain"), ErrorClassOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, errorClassOf(tc.err))
		})
	}
	// Terminal and dropped markers outrank driver kind across both mappers.
	for _, tc := range []struct {
		name string
		err  error
		want ErrorClass
	}{
		{"terminal driver", Terminal(&driver.Error{Driver: "test", Op: "publish", K: driver.KindFatal, Err: errors.New("x")}), ErrorClassTerminal},
		{"dropped driver", Drop(&driver.Error{Driver: "test", Op: "publish", K: driver.KindFatal, Err: errors.New("x")}), ErrorClassDropped},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, errorClassOf(tc.err))
			outcome, class, terminal := processOutcome(handlerResult{err: tc.err}, nil)
			require.Equal(t, ObserverOutcomeError, outcome)
			require.Equal(t, tc.want, class)
			require.True(t, terminal)
		})
	}
}

func TestObserverPublishPanicLoggedOncePerKind(t *testing.T) {
	t.Parallel()
	t.Run("start panics once", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		rec := &stubObserver{onStart: func(ctx context.Context, e StartEvent, _ Token) context.Context {
			if e.Kind == ObserverMessageBuilt {
				panic("message_built start panic")
			}
			return ctx
		}}
		client := newPublishClient(t, &recordingProducer{}, WithObserver(rec), WithLogger(slog.New(slog.NewTextHandler(&buf, nil))))
		for i := range 5 {
			_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
			require.NoError(t, err, "publish %d", i)
		}
		quiescePublishClient(t, client)
		out := buf.String()
		require.Equal(t, 1, strings.Count(out, "brokerkit observer panicked"), out)
		require.Contains(t, out, "kind=message_built")
		require.Contains(t, out, "phase=start")
	})
	t.Run("inject panics once", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		producer := &recordingProducer{}
		rec := &tracingStubObserver{onInject: func(context.Context) (string, string) { panic("inject panic") }}
		client := newPublishClient(t, producer, WithObserver(rec), WithLogger(slog.New(slog.NewTextHandler(&buf, nil))))
		parent := &Event{envelope: Envelope{ID: "cause-1", TraceParent: "00-parent-parent-01", TraceState: "parent=1"}}
		for i := range 5 {
			_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload", WithCausedBy(parent))
			require.NoError(t, err, "publish %d", i)
		}
		quiescePublishClient(t, client)
		out := buf.String()
		require.Equal(t, 1, strings.Count(out, "brokerkit observer panicked"), out)
		require.Contains(t, out, "kind=message_built")
		require.Contains(t, out, "phase=inject")
		headers := messageHeaders(producer.messages[0])
		require.Equal(t, "00-parent-parent-01", headers["traceparent"])
		require.Equal(t, "parent=1", headers["tracestate"])
	})
}

func TestObserverPublishResultsCarryIDAndClass(t *testing.T) {
	t.Parallel()
	fatal := &driver.Error{Driver: "test", Op: "publish", K: driver.KindFatal, Err: errors.New("broker refused")}
	permission := &driver.Error{Driver: "test", Op: "publish", K: driver.KindPermission, Err: errors.New("permission denied")}
	for _, tc := range []struct {
		name       string
		publishErr error
		codecFail  bool
		methodErr  bool
		classes    []ErrorClass
		published  []bool
		topClass   ErrorClass
	}{
		{"partial", &driver.PublishError{Failed: map[int]error{1: fatal, 2: permission}}, false, false, []ErrorClass{"", ErrorClassDriverFatal, ErrorClassDriverPermission}, []bool{true, false, false}, ErrorClassDriverFatal},
		{"transport", fatal, false, true, []ErrorClass{ErrorClassDriverFatal, ErrorClassDriverFatal, ErrorClassDriverFatal}, []bool{false, false, false}, ErrorClassDriverFatal},
		{"missing partial cause", &driver.PublishError{Failed: map[int]error{1: nil}}, false, false, []ErrorClass{"", ErrorClassOther, ""}, []bool{true, false, true}, ErrorClassOther},
		{"unattempted codec failure", nil, true, true, []ErrorClass{"", "", ""}, []bool{false, false, false}, ErrorClassOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rec := &stubObserver{}
			opts := []Option{WithObserver(rec)}
			if tc.codecFail {
				opts = append(opts, WithCodec(failEncodeCodec{}))
			}
			client := newPublishClient(t, &recordingProducer{publishErr: tc.publishErr}, opts...)
			_, err := client.Publisher().PublishBatch(context.Background(), []Message{
				{EventType: "orders.created", Payload: "one"},
				{EventType: "orders.created", Payload: "two"},
				{EventType: "orders.created", Payload: "three"},
			})
			require.Equal(t, tc.methodErr, err != nil)
			pf := rec.finishesOf(ObserverPublish)
			require.Len(t, pf, 1)
			require.Equal(t, tc.topClass, pf[0].ErrorClass)
			require.Len(t, pf[0].Results, len(tc.classes))
			for i, r := range pf[0].Results {
				require.Equal(t, tc.classes[i], r.ErrorClass, "index %d", i)
				require.Equal(t, tc.published[i], r.ID != "", "index %d", i)
			}
		})
	}
}

func TestObserverPublishBatchPreservesCallerErrors(t *testing.T) {
	t.Parallel()
	cause := errors.New("broker refused")
	fatal := &driver.Error{Driver: "test", Op: "publish", K: driver.KindFatal, Err: cause}
	for _, observed := range []bool{false, true} {
		for _, transport := range []bool{false, true} {
			t.Run(fmt.Sprintf("observed=%v/transport=%v", observed, transport), func(t *testing.T) {
				t.Parallel()
				var publishErr error = &driver.PublishError{Failed: map[int]error{1: fatal}}
				if transport {
					publishErr = fatal
				}
				rec := &stubObserver{}
				var opts []Option
				if observed {
					opts = append(opts, WithObserver(rec))
				}
				client := newPublishClient(t, &recordingProducer{publishErr: publishErr}, opts...)
				result, err := client.Publisher().PublishBatch(context.Background(), []Message{
					{EventType: "orders.created", Payload: "one"},
					{EventType: "orders.created", Payload: "two"},
					{EventType: "orders.created", Payload: "three"},
				})
				if transport {
					require.Same(t, fatal, err)
					require.ErrorIs(t, err, cause)
				} else {
					require.NoError(t, err)
				}
				require.Len(t, result.Results, 3)
				for i, m := range result.Results {
					if transport || i == 1 {
						require.Same(t, fatal, m.Err)
						require.Empty(t, m.ID)
						require.ErrorIs(t, m.Err, cause)
					} else {
						require.NotEmpty(t, m.ID)
						require.NoError(t, m.Err)
					}
				}
				if observed {
					res := rec.finishesOf(ObserverPublish)[0].Results
					require.Len(t, res, 3)
					require.Equal(t, ErrorClassDriverFatal, res[1].ErrorClass)
					for i, m := range result.Results {
						require.Equal(t, m.ID, res[i].ID)
					}
				}
			})
		}
	}
}

func TestObserverSettleAndPublishTopicPriority(t *testing.T) {
	t.Run("settle carries topic and priority", func(t *testing.T) {
		rec := &stubObserver{}
		client := newConsumeObserverClient(t, rec)
		sub := consumeTestSubscription("orders", func(context.Context, *Event) error { return nil })
		sub.Priorities = []Priority{PriorityHigh}
		ctx, _, _, _ := startConsumeRunner(t, client, sub)
		publishConsumeOne(t, client, ctx, "payload", WithPriority(PriorityHigh))
		rec.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
			return len(rec.startsOf(ObserverSettle)) == 1 && len(rec.finishesOf(ObserverSettle)) == 1
		})
		s, f := rec.startsOf(ObserverSettle)[0], rec.finishesOf(ObserverSettle)[0]
		require.Equal(t, PriorityHigh, s.Priority)
		require.Equal(t, "orders.created", s.Topic)
		require.Equal(t, PriorityHigh, f.Priority)
		require.Equal(t, "orders.created", f.Topic)
	})
	for _, tc := range []struct {
		name      string
		msgs      []Message
		wantTopic string
	}{
		{"single topic", []Message{{EventType: "orders.created", Payload: "one", Opts: []PublishOption{WithPriority(PriorityHigh)}}}, "orders.created"},
		{"mixed topics", []Message{
			{EventType: "orders.created", Payload: "one", Opts: []PublishOption{WithPriority(PriorityHigh)}},
			{EventType: "payments.created", Payload: "two", Opts: []PublishOption{WithPriority(PriorityHigh)}},
		}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &stubObserver{}
			client := newPublishClient(t, &recordingProducer{}, WithObserver(rec))
			_, err := client.Publisher().PublishBatch(context.Background(), tc.msgs)
			require.NoError(t, err)
			pf := rec.finishesOf(ObserverPublish)
			require.NotEmpty(t, pf)
			require.Equal(t, tc.wantTopic, pf[0].Topic)
			require.Equal(t, PriorityHigh, pf[0].Priority)
		})
	}
}

func TestObserverDeliveryAndFinishesReportPriority(t *testing.T) {
	rec := &stubObserver{}
	client := newConsumeObserverClient(t, rec)
	var attempts atomic.Int32
	sub := consumeTestSubscription("orders", func(context.Context, *Event) error {
		if attempts.Add(1) == 1 {
			return errors.New("retry once")
		}
		return nil
	})
	sub.Priorities = []Priority{PriorityHigh}
	sub.Retry = RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Millisecond}}
	ctx, _, _, _ := startConsumeRunner(t, client, sub)
	publishConsumeOne(t, client, ctx, "payload", WithPriority(PriorityHigh))
	rec.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
		return len(rec.pointsOf(ObserverDeliveryReceived)) >= 2 && len(rec.finishesOf(ObserverSettle)) == 2
	})
	for i, d := range rec.pointsOf(ObserverDeliveryReceived)[:2] {
		require.Equal(t, "orders.created", d.Topic, "delivery %d", i)
		require.Equal(t, PriorityHigh, d.Priority, "delivery %d", i)
	}
	_, finishes, _ := rec.snapshot()
	seen := map[ObserverKind]int{}
	for _, f := range finishes {
		switch f.Kind {
		case ObserverMessageBuilt, ObserverPublish, ObserverProcess, ObserverSettle:
			seen[f.Kind]++
			require.True(t, f.PriorityKnown && f.Priority == PriorityHigh, "%s: %+v", f.Kind, f)
		}
	}
	require.Greater(t, seen[ObserverMessageBuilt], 0)
	require.GreaterOrEqual(t, seen[ObserverPublish], 2)
	require.GreaterOrEqual(t, seen[ObserverProcess], 2)
	require.GreaterOrEqual(t, seen[ObserverSettle], 2)
}

func TestObserverEnqueueFields(t *testing.T) {
	t.Run("inbound delivery and dead letter preserve broker enqueue fields", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			terminal bool
		}{
			{"delivery and process", false},
			{"dead letter", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				enqueuedAt := time.Unix(100, 0)
				fake := clock.NewFake(enqueuedAt)
				rec := &stubObserver{}
				client, err := New(context.Background(), testClientConfig(t),
					WithDriver(testhook.Driver(fake)), WithObserver(rec),
					WithPublishTopics("orders.created"), WithBacklogPollInterval(-1), withClock(fake))
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close(context.Background()) })
				ctx, _, runner, _ := startConsumeRunner(t, client, consumeTestSubscription("orders", func(context.Context, *Event) error {
					if tc.terminal {
						return Terminal(errors.New("terminal"))
					}
					return nil
				}))
				waitOwnerReady(t, runner)
				runner.mu.Lock()
				consumer := runner.consumer
				runner.mu.Unlock()
				require.NoError(t, consumer.(driver.Pauser).Pause())
				id := publishConsumeOne(t, client, ctx, map[string]string{"id": tc.name})
				fake.Advance(3 * time.Second)
				require.NoError(t, consumer.(driver.Pauser).Resume())
				if !tc.terminal {
					rec.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
						for _, s := range rec.startsOf(ObserverProcess) {
							if s.MessageID == id && len(rec.pointsOf(ObserverDeliveryReceived)) > 0 {
								return true
							}
						}
						return false
					})
					recv := rec.pointsOf(ObserverDeliveryReceived)[0]
					require.True(t, recv.EnqueuedAt.Equal(enqueuedAt))
					require.Equal(t, EnqueuedAtBroker, recv.EnqueuedAtSource)
					var found bool
					for _, s := range rec.startsOf(ObserverProcess) {
						if s.MessageID == id {
							require.True(t, s.EnqueuedAt.Equal(enqueuedAt))
							require.Equal(t, EnqueuedAtBroker, s.EnqueuedAtSource)
							found = true
						}
					}
					require.True(t, found)
					return
				}
				rec.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
					var dec, pub bool
					for _, p := range rec.pointsOf(ObserverDeadLetterDecided) {
						if p.MessageID == id {
							dec = true
						}
					}
					for _, p := range rec.pointsOf(ObserverDeadLetterPublished) {
						if p.MessageID == id {
							pub = true
						}
					}
					return dec && pub
				})
				for _, kind := range []ObserverKind{ObserverDeadLetterDecided, ObserverDeadLetterPublished} {
					var found bool
					for _, p := range rec.pointsOf(kind) {
						if p.MessageID == id {
							require.True(t, p.EnqueuedAt.Equal(enqueuedAt))
							require.Equal(t, EnqueuedAtBroker, p.EnqueuedAtSource)
							found = true
						}
					}
					require.True(t, found, "missing %s", kind)
				}
			})
		}
	})
	t.Run("successor preserves enqueue fields", func(t *testing.T) {
		enqueuedAt := time.Unix(200, 123)
		rec := &tracingStubObserver{}
		_, runner, _ := successorObserverRunner(t, &dispatchProducer{}, rec, map[string]Handler{
			"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { return errors.New("retry") }),
		})
		msg := retryBridgeMessage(t, successorTestEnvelope("enqueue-retry"), &dispatchSettler{})
		msg.EnqueuedAt, msg.EnqueuedAtSource = enqueuedAt, driver.EnqueueSourceBroker
		var abandoned bool
		var out Envelope
		require.True(t, dispatchMessage(runner, context.Background(), msg, &out, &abandoned, &deliveryState{}))
		retries := rec.pointsOf(ObserverRetryScheduled)
		require.Len(t, retries, 1)
		require.True(t, retries[0].EnqueuedAt.Equal(enqueuedAt))
		require.Equal(t, EnqueuedAtBroker, retries[0].EnqueuedAtSource)
	})
	t.Run("enqueue field source mapping", func(t *testing.T) {
		stamp := time.Unix(300, 0)
		for _, tc := range []struct {
			name       string
			enqueuedAt time.Time
			source     driver.EnqueueSource
			wantAt     time.Time
			wantSource EnqueuedAtSource
		}{
			{"zero producer", time.Time{}, driver.EnqueueSourceProducer, time.Time{}, EnqueuedAtUnknown},
			{"unknown", stamp, driver.EnqueueSource(0), stamp, EnqueuedAtUnknown},
			{"producer", stamp, driver.EnqueueSourceProducer, stamp, EnqueuedAtProducer},
			{"broker", stamp, driver.EnqueueSourceBroker, stamp, EnqueuedAtBroker},
			{"out of range", stamp, driver.EnqueueSource(99), stamp, EnqueuedAtUnknown},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rec := &stubObserver{}
				_, runner, _ := successorObserverRunner(t, &dispatchProducer{}, rec, nil)
				runner.inflight = dispatch.NewRegistry()
				ch := make(chan delivery, 1)
				require.True(t, enqueueDelivery(runner, context.Background(), ch, driver.InboundMessage{EnqueuedAt: tc.enqueuedAt, EnqueuedAtSource: tc.source}))
				runner.inflight.Remove((<-ch).id)
				recv := rec.pointsOf(ObserverDeliveryReceived)
				require.Len(t, recv, 1)
				require.True(t, recv[0].EnqueuedAt.Equal(tc.wantAt))
				require.Equal(t, tc.wantSource, recv[0].EnqueuedAtSource)
			})
		}
	})
}
