package brokerkit

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	//nolint:depguard // consume observer tests exercise the runner through the in-memory driver.
	"github.com/bktrung/brokerkit/drivers/inmem"
	"github.com/bktrung/brokerkit/internal/dispatch"
)

func newConsumeObserverClient(t *testing.T, rec Observer) *Client {
	t.Helper()
	return newConsumeObserverClientWithTopics(t, rec, "orders.created")
}

func newConsumeObserverClientWithTopics(t *testing.T, rec Observer, topics ...string) *Client {
	t.Helper()
	client, err := New(context.Background(), testClientConfig(t),
		WithDriver(inmem.New()),
		WithObserver(rec),
		WithPublishTopics(topics...),
	)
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
	handled := make(chan struct{}, 1)
	ctx, _, _, _ := startConsumeRunner(t, client, consumeTestSubscription("orders", func(context.Context, *Event) error {
		select {
		case handled <- struct{}{}:
		default:
		}
		return nil
	}))
	id := publishConsumeOne(t, client, ctx, map[string]string{"id": "42"})
	waitSignal(t, handled, 5*time.Second, "handler did not run")
	rec.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
		return len(rec.pointsOf(ObserverDeliveryReceived)) >= 1 && len(rec.finishesOf(ObserverSettle)) >= 1
	})
	var kept []string
	for _, entry := range rec.orders() {
		switch entry {
		case "record delivery_received", "start process", "finish process", "start settle", "finish settle":
			kept = append(kept, entry)
		}
	}
	require.Equal(t, []string{"record delivery_received", "start process", "finish process", "start settle", "finish settle"}, kept)
	ps := rec.startsOf(ObserverProcess)[0]
	require.Equal(t, id, ps.MessageID)
	require.Equal(t, "orders.created", ps.EventType)
	require.Equal(t, "orders.created", ps.Topic)
	require.Equal(t, "orders", ps.Subscription)
	require.Equal(t, PriorityMedium, ps.Priority)
	require.Equal(t, 1, ps.Attempt)
	require.Empty(t, ps.TraceParent)
	require.Empty(t, ps.TraceState)
	pf := rec.finishesOf(ObserverProcess)[0]
	require.Equal(t, ObserverOutcomeOK, pf.Outcome)
	require.True(t, pf.Terminal)
	require.Empty(t, pf.ErrorClass)
}

func TestObserverDeliveryReceivedIDs(t *testing.T) {
	t.Run("present headers", func(t *testing.T) {
		rec := &stubObserver{}
		client := newConsumeObserverClient(t, rec)
		ctx, _, _, _ := startConsumeRunner(t, client, consumeTestSubscription("orders", func(context.Context, *Event) error { return nil }))
		rootID := publishConsumeOne(t, client, ctx, "root")
		corrID := publishConsumeOne(t, client, ctx, "correlated", WithCorrelationID("corr-explicit"))
		rec.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
			return len(rec.pointsOf(ObserverDeliveryReceived)) >= 2
		})
		records := rec.pointsOf(ObserverDeliveryReceived)
		require.Len(t, records, 2)
		for _, r := range records {
			switch r.MessageID {
			case rootID:
				require.Equal(t, rootID, r.CorrelationID)
			case corrID:
				require.Equal(t, "corr-explicit", r.CorrelationID)
			default:
				t.Fatalf("unexpected MessageID %q", r.MessageID)
			}
		}
	})
	t.Run("missing headers", func(t *testing.T) {
		rec := &stubObserver{}
		_, runner, _ := successorObserverRunner(t, nil, rec, nil)
		runner.inflight = dispatch.NewRegistry()
		ch := make(chan delivery, 1)
		require.True(t, enqueueDelivery(runner, context.Background(), ch, driver.InboundMessage{}))
		runner.inflight.Remove((<-ch).id)
		records := rec.pointsOf(ObserverDeliveryReceived)
		require.Len(t, records, 1)
		require.Empty(t, records[0].MessageID)
		require.Empty(t, records[0].CorrelationID)
	})
}

func TestObserverConsumeHandlerContext(t *testing.T) {
	type runnerKey struct{}
	type obsKey struct{}
	rec := &stubObserver{onStart: func(ctx context.Context, _ StartEvent, _ Token) context.Context {
		return context.WithValue(ctx, obsKey{}, "observer-value")
	}}
	client := newConsumeObserverClient(t, rec)
	const timeout = 2 * time.Second
	runner := &Runner{client: client, subscription: Subscription{Name: "orders", HandlerTimeout: timeout}, handlerCtx: context.WithValue(context.Background(), runnerKey{}, "runner-value")}
	gotRunner, gotObs, gotTimeout := make(chan string, 1), make(chan string, 1), make(chan time.Duration, 1)
	start := time.Now()
	res := invokeHandler(runner, context.Background(), HandlerFunc(func(ctx context.Context, _ *Event) error {
		v, _ := ctx.Value(runnerKey{}).(string)
		gotRunner <- v
		o, _ := ctx.Value(obsKey{}).(string)
		gotObs <- o
		dl, ok := ctx.Deadline()
		if !ok {
			gotTimeout <- -1
		} else {
			gotTimeout <- dl.Sub(start)
		}
		return nil
	}), &Event{}, "", 0)
	require.False(t, res.stuck)
	require.NoError(t, res.err)
	require.Nil(t, res.panic)
	require.Equal(t, "runner-value", waitCh(t, gotRunner, 5*time.Second, "runner ctx"))
	require.Equal(t, "observer-value", waitCh(t, gotObs, 5*time.Second, "observer ctx"))
	rem := waitCh(t, gotTimeout, 5*time.Second, "deadline")
	require.InDelta(t, timeout, rem, float64(500*time.Millisecond))
	rec.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
		return len(rec.finishesOf(ObserverProcess)) >= 1
	})
}

func TestObserverConsumeProcessOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sub      string
		retry    RetryConfig
		handler  HandlerFunc
		wantCls  ErrorClass
		wantTerm bool
	}{
		{"retryable below max", "orders-retryable", RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Millisecond}}, func(context.Context, *Event) error { return errors.New("boom") }, ErrorClassRetryable, false},
		{"terminal", "orders-terminal", RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Millisecond}}, func(context.Context, *Event) error { return Terminal(errors.New("boom")) }, ErrorClassTerminal, true},
		{"dropped", "orders-dropped", RetryConfig{MaxAttempts: 1}, func(context.Context, *Event) error { return Drop(errors.New("boom")) }, ErrorClassDropped, true},
		{"panic", "orders-panic", RetryConfig{MaxAttempts: 1}, func(context.Context, *Event) error { panic("boom") }, ErrorClassPanic, true},
		{"max attempts", "orders-max", RetryConfig{MaxAttempts: 1}, func(context.Context, *Event) error { return errors.New("boom") }, ErrorClassMaxAttempts, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &stubObserver{}
			client := newConsumeObserverClient(t, rec)
			sub := consumeTestSubscription(tc.sub, tc.handler)
			sub.Retry = tc.retry
			ctx, _, _, _ := startConsumeRunner(t, client, sub)
			publishConsumeOne(t, client, ctx, "payload")
			rec.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
				return len(rec.finishesOf(ObserverProcess)) >= 1
			})
			f := rec.finishesOf(ObserverProcess)[0]
			require.Equal(t, ObserverOutcomeError, f.Outcome)
			require.Equal(t, tc.wantCls, f.ErrorClass)
			require.Equal(t, tc.wantTerm, f.Terminal)
		})
	}
}

func TestObserverConsumeStuckAbandoned(t *testing.T) {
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
}

func TestObserverConsumeTopicAndTrace(t *testing.T) {
	t.Run("topic override", func(t *testing.T) {
		rec := &stubObserver{}
		client := newConsumeObserverClientWithTopics(t, rec, "orders.created", "orders.custom")
		sub := consumeTestSubscription("orders-custom", func(context.Context, *Event) error { return nil })
		sub.Topics = []string{"orders.custom"}
		ctx, _, _, _ := startConsumeRunner(t, client, sub)
		publishConsumeOne(t, client, ctx, map[string]string{"id": "42"}, WithTopic("orders.custom"))
		rec.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
			return len(rec.finishesOf(ObserverProcess)) >= 1
		})
		require.Equal(t, "orders.custom", rec.startsOf(ObserverProcess)[0].Topic)
		require.Equal(t, "orders.custom", rec.finishesOf(ObserverProcess)[0].Topic)
	})
	t.Run("extracts trace", func(t *testing.T) {
		rec := &stubObserver{}
		client := newConsumeObserverClient(t, rec)
		ctx, _, _, _ := startConsumeRunner(t, client, consumeTestSubscription("orders-trace", func(context.Context, *Event) error { return nil }))
		parent := &Event{envelope: Envelope{ID: "cause-1", TraceParent: "00-abc-def-01", TraceState: "rojo=1", CorrelationID: "corr-parent"}}
		publishConsumeOne(t, client, ctx, map[string]string{"id": "43"}, WithCausedBy(parent))
		rec.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
			return len(rec.startsOf(ObserverProcess)) >= 1
		})
		ps := rec.startsOf(ObserverProcess)[0]
		require.Equal(t, "00-abc-def-01", ps.TraceParent)
		require.Equal(t, "rojo=1", ps.TraceState)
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
