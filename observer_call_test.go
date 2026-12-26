package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	//nolint:depguard // consume observer tests exercise the runner through the in-memory driver.
	"github.com/bktrung/brokerkit/drivers/inmem"
)

func newConsumeObserverClient(t *testing.T, rec Observer) *Client {
	t.Helper()
	client, err := New(context.Background(), testClientConfig(t),
		WithDriver(inmem.New()), WithObserver(rec), WithPublishTopics("orders.created", "orders.custom"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
}

func consumeTestSubscription(name string, handler HandlerFunc) Subscription {
	return Subscription{
		Name:           name,
		Topics:         []string{"orders.created"},
		Concurrency:    1,
		Prefetch:       4,
		Priorities:     []Priority{PriorityMedium},
		Retry:          RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Second,
		Handlers:       map[string]Handler{"orders.created": handler},
	}
}

func startConsumeRunner(t *testing.T, client *Client, sub Subscription) (context.Context, context.CancelFunc, *Runner, chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	runner, err := client.Subscribe(ctx, sub)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		select {
		case <-runDone:
		case <-timer.C:
		}
	})
	return ctx, cancel, runner, runDone
}

func publishConsumeOne(t *testing.T, client *Client, ctx context.Context, payload any, opts ...PublishOption) string {
	t.Helper()
	msgs := []Message{{EventType: "orders.created", Payload: payload, Opts: opts}}
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		result, err := client.Publisher().PublishBatch(ctx, msgs)
		require.NoError(t, err)
		if len(failedIndexes(result)) == 0 {
			return result.Results[0].ID
		}
		select {
		case <-deadline.C:
			t.Fatalf("publish did not reach the topology: %v", result.Results[failedIndexes(result)[0]].Err)
			return ""
		case <-ticker.C:
		}
	}
}

func TestObserverConsumeHandledDelivery(t *testing.T) {
	rec := &stubObserver{}
	client := newConsumeObserverClient(t, rec)
	sub := consumeTestSubscription("orders", func(context.Context, *Event) error { return nil })
	sub.Topics = []string{"orders.custom"}
	ctx, _, _, _ := startConsumeRunner(t, client, sub)
	parent := &Event{envelope: Envelope{ID: "cause-1", TraceParent: "00-abc-def-01", TraceState: "rojo=1", CorrelationID: "corr-parent"}}
	id := publishConsumeOne(t, client, ctx, map[string]string{"id": "42"}, WithTopic("orders.custom"), WithCausedBy(parent))
	rec.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
		return len(rec.finishesOf(ObserverSettle)) == 1
	})
	received := rec.pointsOf(ObserverDeliveryReceived)
	require.Len(t, received, 1)
	require.Equal(t, id, received[0].MessageID)
	require.Equal(t, "corr-parent", received[0].CorrelationID)
	start := rec.startsOf(ObserverProcess)[0]
	require.Equal(t, id, start.MessageID)
	require.Equal(t, "orders.created", start.EventType)
	require.Equal(t, "orders.custom", start.Topic)
	require.Equal(t, "orders", start.Subscription)
	require.Equal(t, PriorityMedium, start.Priority)
	require.Equal(t, 1, start.Attempt)
	require.Equal(t, "00-abc-def-01", start.TraceParent)
	require.Equal(t, "rojo=1", start.TraceState)
	finish := rec.finishesOf(ObserverProcess)[0]
	require.Equal(t, "orders.custom", finish.Topic)
	require.Equal(t, ObserverOutcomeOK, finish.Outcome)
	require.True(t, finish.Terminal)
	require.Empty(t, finish.ErrorClass)
}

func TestObserverConsumeHandlerContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type runnerKey struct{}
		type obsKey struct{}
		rec := &stubObserver{onStart: func(ctx context.Context, _ StartEvent, _ Token) context.Context {
			return context.WithValue(ctx, obsKey{}, "observer-value")
		}}
		client := newConsumeObserverClient(t, rec)
		runner := &Runner{
			client:       client,
			subscription: Subscription{Name: "orders", HandlerTimeout: 2 * time.Second},
			handlerCtx:   context.WithValue(context.Background(), runnerKey{}, "runner-value"),
		}
		want := time.Now().Add(2 * time.Second)
		called := false
		res := invokeHandler(runner, context.Background(), HandlerFunc(func(ctx context.Context, _ *Event) error {
			called = ctx.Value(runnerKey{}) == "runner-value" && ctx.Value(obsKey{}) == "observer-value"
			deadline, ok := ctx.Deadline()
			if !ok || !deadline.Equal(want) {
				return fmt.Errorf("handler deadline = %v (set %v), want %v", deadline, ok, want)
			}
			return nil
		}), &Event{}, "", 0)
		require.False(t, res.stuck)
		require.Nil(t, res.panic)
		require.NoError(t, res.err)
		require.True(t, called, "the handler context must carry the values of the runner and the observer")
		require.Len(t, rec.finishesOf(ObserverProcess), 1)
	})
}

func TestObserverConsumeProcessOutcomes(t *testing.T) {
	retry := RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Millisecond}}
	once := RetryConfig{MaxAttempts: 1}
	for _, tc := range []struct {
		name     string
		retry    RetryConfig
		handler  HandlerFunc
		class    ErrorClass
		terminal bool
	}{
		{"retryable below max", retry, func(context.Context, *Event) error { return errors.New("boom") }, ErrorClassRetryable, false},
		{"terminal", retry, func(context.Context, *Event) error { return Terminal(errors.New("boom")) }, ErrorClassTerminal, true},
		{"dropped", once, func(context.Context, *Event) error { return Drop(errors.New("boom")) }, ErrorClassDropped, true},
		{"panic", once, func(context.Context, *Event) error { panic("boom") }, ErrorClassPanic, true},
		{"max attempts", once, func(context.Context, *Event) error { return errors.New("boom") }, ErrorClassMaxAttempts, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &stubObserver{}
			client := newConsumeObserverClient(t, rec)
			sub := consumeTestSubscription("orders", tc.handler)
			sub.Retry = tc.retry
			ctx, _, _, _ := startConsumeRunner(t, client, sub)
			publishConsumeOne(t, client, ctx, "payload")
			rec.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
				return len(rec.finishesOf(ObserverProcess)) >= 1
			})
			finish := rec.finishesOf(ObserverProcess)[0]
			require.Equal(t, ObserverOutcomeError, finish.Outcome)
			require.Equal(t, tc.class, finish.ErrorClass)
			require.Equal(t, tc.terminal, finish.Terminal)
		})
	}
}

func TestObserverConsumeStuckAbandoned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &stubObserver{}
		client := newConsumeObserverClient(t, rec)
		release := make(chan struct{})
		runner := &Runner{client: client, subscription: Subscription{Name: "orders", HandlerTimeout: 10 * time.Millisecond}}
		res := invokeHandler(runner, context.Background(), HandlerFunc(func(context.Context, *Event) error {
			<-release
			return nil
		}), &Event{}, "", 0)
		close(release)
		require.True(t, res.stuck)
		require.Len(t, rec.startsOf(ObserverProcess), 1)
		pf := rec.finishesOf(ObserverProcess)
		require.Len(t, pf, 1)
		require.Equal(t, ObserverOutcomeAbandoned, pf[0].Outcome)
	})
}

func TestObserverConsumeSettleRetry(t *testing.T) {
	rec := &stubObserver{}
	client := newConsumeObserverClient(t, rec)
	runner := &Runner{client: client, subscription: Subscription{Name: "orders"}}
	failErr := &driver.Error{Driver: "test", Op: "ack", K: driver.KindTransient, Err: errors.New("flaky")}
	calls := 0
	settler := &stubDelivery{
		onAck: func(context.Context) error {
			calls++
			if calls == 1 {
				return failErr
			}
			return nil
		},
		onNack: func(context.Context, driver.NackOptions) error { return errors.New("unexpected nack") },
	}
	msg := driver.InboundMessage{Destination: "orders.in", Settle: settler}
	require.False(t, ackDeliveryAs(runner, context.Background(), msg, true, &deliveryState{}))
	require.True(t, ackDeliveryAs(runner, context.Background(), msg, true, &deliveryState{}))
	finishes := rec.finishesOf(ObserverSettle)
	require.Len(t, rec.startsOf(ObserverSettle), 2)
	require.Len(t, finishes, 2)
	require.Equal(t, ObserverOutcomeError, finishes[0].Outcome)
	require.Equal(t, ErrorClassDriverTransient, finishes[0].ErrorClass)
	require.Equal(t, ObserverOutcomeOK, finishes[1].Outcome)
	require.Empty(t, finishes[1].ErrorClass)
}

func TestInvokeHandlerMessageSkipsProcessObserveWhenLeftoverLatched(t *testing.T) {
	rec := &stubObserver{}
	client := newConsumeObserverClient(t, rec)
	runner := &Runner{client: client, subscription: Subscription{Name: "orders", HandlerTimeout: time.Second}, handlerCtx: context.Background(), leftoverFailed: true}
	called := false
	res := invokeHandlerMessage(runner, context.Background(), HandlerFunc(func(context.Context, *Event) error {
		called = true
		return nil
	}), &Event{envelope: Envelope{ID: "evt-1", Type: "orders.created.v1", Priority: PriorityHigh, Attempt: 1}}, driver.InboundMessage{Destination: "orders.in"})
	require.True(t, res.stuck)
	require.False(t, called)
	require.Empty(t, rec.startsOf(ObserverProcess))
	require.Empty(t, rec.finishesOf(ObserverProcess))
}

// successorObserverRunner takes a nil producer for one that accepts everything.
func successorObserverRunner(t *testing.T, producer driver.Producer, rec Observer, handlers map[string]Handler) (*Client, *Runner, *dispatchProducer) {
	t.Helper()
	accepting := &dispatchProducer{}
	conn := &dispatchConn{admin: &dispatchAdmin{}, producer: accepting, producerOverride: producer}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: conn}), WithObserver(rec))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client, &Runner{
		client: client,
		subscription: Subscription{
			Name:           "orders",
			Topics:         []string{"orders.created"},
			Priorities:     []Priority{PriorityHigh},
			Retry:          RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}},
			HandlerTimeout: time.Second,
			Handlers:       handlers,
		},
	}, accepting
}

func failingPublishStub(kind driver.Kind) driver.Producer {
	return &stubProducer{onPublish: func(context.Context, ...driver.OutboundMessage) error {
		return &driver.PublishError{Failed: map[int]error{0: &driver.Error{Driver: "test", Op: "publish", K: kind, Err: errors.New("refused")}}}
	}}
}

func successorTestEnvelope(id string) Envelope {
	return Envelope{
		SpecVersion:   "1.0",
		ID:            id,
		Source:        "/test/orders",
		Type:          "orders.created.v1",
		Priority:      PriorityHigh,
		Attempt:       1,
		CorrelationID: "corr-" + id,
		MaxAttempts:   3,
	}
}

func TestObserverSuccessorRetryAndDeadLetter(t *testing.T) {
	type ctxKey struct{}
	run := func(t *testing.T, result error) (*stubObserver, driver.InboundMessage, driver.OutboundMessage) {
		publishSawProcess := false
		rec := &tracingStubObserver{traceParent: "00-new-trace-01", traceState: "new=1"}
		rec.onStart = func(ctx context.Context, e StartEvent, _ Token) context.Context {
			if e.Kind == ObserverPublish {
				publishSawProcess = ctx.Value(ctxKey{}) == "process-value"
			}
			return context.WithValue(ctx, ctxKey{}, "process-value")
		}
		_, runner, producer := successorObserverRunner(t, nil, rec, map[string]Handler{
			"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { return result }),
		})
		env := successorTestEnvelope("hop-1")
		env.TraceParent, env.TraceState = "00-inbound-01", "in=1"
		msg := retryBridgeMessage(t, env, &dispatchSettler{})
		require.True(t, dispatchMessage(runner, context.Background(), msg, &Envelope{}, new(bool), &deliveryState{}))
		require.True(t, publishSawProcess, "the copy must be published under the context of its process span")
		require.Len(t, producer.messages, 1)
		require.Equal(t, "00-new-trace-01", headerValue(producer.messages[0].Headers, "traceparent"))
		require.Equal(t, "new=1", headerValue(producer.messages[0].Headers, "tracestate"))
		return &rec.stubObserver, msg, producer.messages[0]
	}
	t.Run("retry", func(t *testing.T) {
		// A driver error from inside a handler is the handler's failure, not a failed publish.
		cause := &driver.Error{Driver: "test", Op: "publish", K: driver.KindTransient, Err: errors.New("x")}
		rec, msg, copied := run(t, fmt.Errorf("store: %w", cause))
		start, finish := rec.startsOf(ObserverPublish), rec.finishesOf(ObserverPublish)
		require.Len(t, start, 1)
		require.Equal(t, PublishRouteRetry, start[0].Route)
		require.Equal(t, 1, start[0].BatchSize)
		require.Equal(t, retryDestinationFor("/test/orders", "orders.created", PriorityHigh, 1, "orders"), start[0].Destination)
		require.Len(t, finish, 1)
		require.Equal(t, ObserverOutcomeOK, finish[0].Outcome)
		scheduled := rec.pointsOf(ObserverRetryScheduled)
		require.Len(t, scheduled, 1)
		require.Equal(t, 2, scheduled[0].NextAttempt)
		require.Equal(t, 3, scheduled[0].MaxAttempts)
		require.Equal(t, time.Second, scheduled[0].Backoff)
		require.Equal(t, ErrorClassRetryable, scheduled[0].ErrorClass)
		require.Equal(t, ErrorClassRetryable, rec.finishesOf(ObserverProcess)[0].ErrorClass)
		require.Equal(t, "hop-1", scheduled[0].MessageID)
		require.Equal(t, "corr-hop-1", scheduled[0].CorrelationID)
		require.Equal(t, msg.Destination, scheduled[0].Destination)
		require.Equal(t, "hop-1", headerValue(copied.Headers, "id"))
		require.Equal(t, "corr-hop-1", headerValue(copied.Headers, "brokerkitcorrelationid"))
	})
	t.Run("dead letter", func(t *testing.T) {
		rec, _, _ := run(t, Terminal(errors.New("bad")))
		decided := rec.pointsOf(ObserverDeadLetterDecided)
		require.Len(t, decided, 1)
		require.Equal(t, ReasonTerminal, decided[0].Reason)
		require.Equal(t, deadLetterDestinationFor("/test/orders", "orders.created", "orders"), decided[0].DeadLetterDestination)
		require.Equal(t, PublishRouteDeadLetter, rec.startsOf(ObserverPublish)[0].Route)
		require.Len(t, rec.pointsOf(ObserverDeadLetterPublished), 1)
	})
}

func TestObserverSuccessorPublishFailures(t *testing.T) {
	bad := errors.New("bad")
	fail := func(t *testing.T, kind driver.Kind, settle func(*Runner, context.Context, driver.InboundMessage, Envelope) bool) (*stubObserver, bool) {
		rec := &stubObserver{}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		_, runner, _ := successorObserverRunner(t, failingPublishStub(kind), rec, nil)
		env := successorTestEnvelope("failed-1")
		settled := settle(runner, ctx, retryBridgeMessage(t, env, &dispatchSettler{}), env)
		require.Empty(t, rec.pointsOf(ObserverDeadLetterPublished))
		require.Empty(t, rec.pointsOf(ObserverRetryScheduled))
		require.Equal(t, ObserverOutcomeError, rec.finishesOf(ObserverPublish)[0].Outcome)
		return rec, settled
	}
	deadLetter := func(runner *Runner, ctx context.Context, msg driver.InboundMessage, env Envelope) bool {
		return deadLetterAndSettle(runner, ctx, msg, env, ReasonTerminal, bad, &deliveryState{headerMaxBytes: CoreMaxHeaderBytes})
	}
	retry := func(runner *Runner, ctx context.Context, msg driver.InboundMessage, env Envelope) bool {
		return retryAndSettle(runner, ctx, msg, env, bad, &deliveryState{headerMaxBytes: CoreMaxHeaderBytes})
	}
	t.Run("dead letter transient failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rec, settled := fail(t, driver.KindTransient, deadLetter)
			require.False(t, settled)
			require.Equal(t, ErrorClassDriverTransient, rec.finishesOf(ObserverPublish)[0].ErrorClass)
			require.Greater(t, len(rec.finishesOf(ObserverPublish)), 1, "every round has its own publish event")
			failed := rec.pointsOf(ObserverDeadLetterFailed)
			require.Len(t, failed, 1)
			require.Equal(t, ErrorClassDriverTransient, failed[0].ErrorClass)
		})
	})
	t.Run("retry transient failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rec, settled := fail(t, driver.KindTransient, retry)
			require.False(t, settled)
			require.Empty(t, rec.pointsOf(ObserverDeadLetterFailed))
		})
	})
	t.Run("oversized dead letter drops once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rec, settled := fail(t, driver.KindTooLarge, deadLetter)
			require.True(t, settled)
			failed, rejected := rec.pointsOf(ObserverDeadLetterFailed), rec.pointsOf(ObserverPoisonRejected)
			require.Len(t, failed, 1)
			require.Equal(t, ErrorClassDriverTooLarge, failed[0].ErrorClass)
			require.Len(t, rejected, 1)
			require.Equal(t, ReasonTerminal, rejected[0].Reason)
			require.Equal(t, ErrorClassTerminal, rejected[0].ErrorClass)
		})
	})
	t.Run("poison without route", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rec := &stubObserver{}
			client, runner := noRoutePoisonRunner(t, &missingRouteProducer{}, WithObserver(rec))
			defer func() { _ = client.Close(context.Background()) }()
			msg := retryBridgeMessage(t, poisonEnvelope(), &dispatchSettler{})
			require.True(t, dispatchMessage(runner, context.Background(), msg, &Envelope{}, new(bool), &deliveryState{}))
			rejected := rec.pointsOf(ObserverPoisonRejected)
			require.Len(t, rejected, 1)
			require.Equal(t, ReasonPoison, rejected[0].Reason)
			require.Equal(t, ErrorClassPoison, rejected[0].ErrorClass)
		})
	})
}

// TestObserverRetryThatCannotBeEncodedFinishesBeforeDeadLetter uses a header limit that fits the
// inbound event but not its retry copy, which carries more headers.
func TestObserverRetryThatCannotBeEncodedFinishesBeforeDeadLetter(t *testing.T) {
	rec := &stubObserver{}
	_, runner, _ := successorObserverRunner(t, nil, rec, nil)
	env := Envelope{SpecVersion: "1.0", ID: "retry-encode-order", Source: "/test/orders", Type: "orders.created.v1", Priority: PriorityHigh, Attempt: 1, PartitionKey: strings.Repeat("k", 2000)}
	msg := retryBridgeMessage(t, env, &dispatchSettler{})
	headers, err := env.EncodeHeaders(0)
	require.NoError(t, err)
	limit := 0
	for key, value := range headers {
		limit += len(key) + len(value)
	}
	retryAndSettle(runner, context.Background(), msg, env, errors.New("boom"), &deliveryState{headerMaxBytes: limit})
	starts, finishes := rec.startsOf(ObserverPublish), rec.finishesOf(ObserverPublish)
	require.GreaterOrEqual(t, len(starts), 2)
	require.Equal(t, PublishRouteRetry, starts[0].Route)
	require.Equal(t, PublishRouteDeadLetter, starts[1].Route)
	require.Equal(t, ObserverOutcomeError, finishes[0].Outcome)
	require.Equal(t, []string{"record driver_selected", "start publish", "finish publish", "record dead_letter_decided", "start publish"}, rec.orders()[:5])
}

func TestDeathReasonClass(t *testing.T) {
	for reason, want := range map[DeathReason]ErrorClass{
		ReasonDecode:         ErrorClassDecode,
		ReasonPanic:          ErrorClassPanic,
		ReasonExpired:        ErrorClassExpired,
		ReasonUnmatched:      ErrorClassUnmatched,
		ReasonMaxAttempts:    ErrorClassMaxAttempts,
		ReasonTerminal:       ErrorClassTerminal,
		ReasonPoison:         ErrorClassPoison,
		ReasonUnspecified:    ErrorClassOther,
		DeathReason("bogus"): ErrorClassOther,
	} {
		require.Equal(t, want, deathReasonClass(reason), reason)
	}
}
