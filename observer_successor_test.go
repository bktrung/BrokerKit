package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
)

func successorObserverRunner(t *testing.T, producer driver.Producer, rec Observer, handlers map[string]Handler) (*Client, *Runner, *dispatchProducer) {
	t.Helper()
	conn := &dispatchConn{admin: &dispatchAdmin{}}
	var dp *dispatchProducer
	if producer == nil {
		dp = &dispatchProducer{}
		conn.producer = dp
	} else if p, ok := producer.(*dispatchProducer); ok {
		dp = p
		conn.producer = p
	} else {
		conn.producerOverride = producer
	}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: conn}), WithObserver(rec))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	if handlers == nil {
		handlers = map[string]Handler{}
	}
	runner := &Runner{
		client: client,
		subscription: Subscription{
			Name:           "orders",
			Topics:         []string{"orders.created"},
			Priorities:     []Priority{PriorityHigh},
			Retry:          RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}},
			HandlerTimeout: time.Second,
			Handlers:       handlers,
		},
	}
	return client, runner, dp
}

func failingPublishStub(kind driver.Kind, cause error) driver.Producer {
	return &stubProducer{onPublish: func(_ context.Context, msgs ...driver.OutboundMessage) error {
		failed := make(map[int]error, len(msgs))
		for i := range msgs {
			failed[i] = &driver.Error{Driver: "test", Op: "publish", K: kind, Err: cause}
		}
		return &driver.PublishError{Failed: failed}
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
	t.Run("retry hop preserves identity and injects T2 trace", func(t *testing.T) {
		producer := &dispatchProducer{}
		rec := &tracingStubObserver{traceParent: "00-t2-trace-01", traceState: "t2=1"}
		_, runner, _ := successorObserverRunner(t, producer, rec, map[string]Handler{
			"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { return errors.New("boom") }),
		})
		env := successorTestEnvelope("retry-hop-1")
		env.TraceParent, env.TraceState = "00-inbound-01", "in=1"
		msg := retryBridgeMessage(t, env, &dispatchSettler{})
		require.True(t, dispatchMessage(runner, context.Background(), msg, &Envelope{}, new(bool), &deliveryState{}))
		pubStarts, pubFinishes := rec.startsOf(ObserverPublish), rec.finishesOf(ObserverPublish)
		require.Len(t, pubStarts, 1)
		require.Equal(t, PublishRouteRetry, pubStarts[0].Route)
		require.Equal(t, 1, pubStarts[0].BatchSize)
		require.Equal(t, retryDestinationFor("/test/orders", "orders.created", PriorityHigh, 1, "orders"), pubStarts[0].Destination)
		require.Len(t, pubFinishes, 1)
		require.Equal(t, ObserverOutcomeOK, pubFinishes[0].Outcome)
		retries := rec.pointsOf(ObserverRetryScheduled)
		require.Len(t, retries, 1)
		r := retries[0]
		require.Equal(t, 2, r.NextAttempt)
		require.Equal(t, 3, r.MaxAttempts)
		require.Equal(t, time.Second, r.Backoff)
		require.Equal(t, ErrorClassRetryable, r.ErrorClass)
		require.Equal(t, "retry-hop-1", r.MessageID)
		require.Equal(t, "corr-retry-hop-1", r.CorrelationID)
		require.Equal(t, msg.Destination, r.Destination)
		producer.mu.Lock()
		defer producer.mu.Unlock()
		require.Len(t, producer.messages, 1)
		require.Equal(t, "00-t2-trace-01", headerValue(producer.messages[0].Headers, "traceparent"))
		m := map[string]string{}
		for _, h := range producer.messages[0].Headers {
			m[h.Key] = string(h.Value)
		}
		decoded, err := DecodeHeaders(m)
		require.NoError(t, err)
		require.Equal(t, "retry-hop-1", decoded.ID)
		require.Equal(t, "corr-retry-hop-1", decoded.CorrelationID)
	})
	t.Run("terminal dead letter injects trace", func(t *testing.T) {
		producer := &dispatchProducer{}
		rec := &tracingStubObserver{traceParent: "00-dl-t2-01", traceState: "dl=1"}
		_, runner, _ := successorObserverRunner(t, producer, rec, map[string]Handler{
			"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { return Terminal(errors.New("bad")) }),
		})
		env := successorTestEnvelope("terminal-1")
		env.TraceParent = "00-inbound-01"
		msg := retryBridgeMessage(t, env, &dispatchSettler{})
		require.True(t, dispatchMessage(runner, context.Background(), msg, &Envelope{}, new(bool), &deliveryState{}))
		decided := rec.pointsOf(ObserverDeadLetterDecided)
		require.Len(t, decided, 1)
		require.Equal(t, ReasonTerminal, decided[0].Reason)
		require.Equal(t, deadLetterDestinationFor("/test/orders", "orders.created", "orders"), decided[0].DeadLetterDestination)
		require.Equal(t, PublishRouteDeadLetter, rec.startsOf(ObserverPublish)[0].Route)
		require.Len(t, rec.pointsOf(ObserverDeadLetterPublished), 1)
		producer.mu.Lock()
		defer producer.mu.Unlock()
		require.Equal(t, "00-dl-t2-01", headerValue(producer.messages[0].Headers, "traceparent"))
		require.Equal(t, "dl=1", headerValue(producer.messages[0].Headers, "tracestate"))
	})
}

func TestObserverSuccessorPublishFailures(t *testing.T) {
	t.Run("dead letter transient failure", func(t *testing.T) {
		rec := &stubObserver{}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		_, runner, _ := successorObserverRunner(t, failingPublishStub(driver.KindTransient, errors.New("broker busy")), rec, nil)
		env := successorTestEnvelope("dlq-fail-1")
		msg := retryBridgeMessage(t, env, &dispatchSettler{})
		require.False(t, deadLetterAndSettle(runner, ctx, msg, env, ReasonTerminal, errors.New("bad"), &deliveryState{headerMaxBytes: CoreMaxHeaderBytes}))
		pf := rec.finishesOf(ObserverPublish)[0]
		require.Equal(t, ObserverOutcomeError, pf.Outcome)
		require.Equal(t, ErrorClassDriverTransient, pf.ErrorClass)
		require.Greater(t, len(rec.finishesOf(ObserverPublish)), 1, "every round has its own publish event")
		failed := rec.pointsOf(ObserverDeadLetterFailed)
		require.Len(t, failed, 1)
		require.Equal(t, ErrorClassDriverTransient, failed[0].ErrorClass)
		require.Empty(t, rec.pointsOf(ObserverDeadLetterPublished))
		require.Empty(t, rec.pointsOf(ObserverRetryScheduled))
	})
	t.Run("retry transient failure", func(t *testing.T) {
		rec := &stubObserver{}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		_, runner, _ := successorObserverRunner(t, failingPublishStub(driver.KindTransient, errors.New("broker busy")), rec, nil)
		env := successorTestEnvelope("retry-fail-1")
		msg := retryBridgeMessage(t, env, &dispatchSettler{})
		require.False(t, retryAndSettle(runner, ctx, msg, env, errors.New("boom"), &deliveryState{headerMaxBytes: CoreMaxHeaderBytes}))
		require.Equal(t, ObserverOutcomeError, rec.finishesOf(ObserverPublish)[0].Outcome)
		require.Empty(t, rec.pointsOf(ObserverRetryScheduled))
		require.Empty(t, rec.pointsOf(ObserverDeadLetterFailed))
	})
	t.Run("oversized dead letter drops once", func(t *testing.T) {
		rec := &stubObserver{}
		_, runner, _ := successorObserverRunner(t, failingPublishStub(driver.KindTooLarge, errors.New("too large")), rec, nil)
		env := successorTestEnvelope("oversized-1")
		msg := retryBridgeMessage(t, env, &dispatchSettler{})
		require.True(t, deadLetterAndSettle(runner, context.Background(), msg, env, ReasonTerminal, errors.New("bad"), &deliveryState{headerMaxBytes: CoreMaxHeaderBytes}))
		failed, rejected := rec.pointsOf(ObserverDeadLetterFailed), rec.pointsOf(ObserverPoisonRejected)
		require.Len(t, failed, 1)
		require.Equal(t, ErrorClassDriverTooLarge, failed[0].ErrorClass)
		require.Len(t, rejected, 1)
		require.Equal(t, ReasonTerminal, rejected[0].Reason)
		require.Equal(t, ErrorClassTerminal, rejected[0].ErrorClass)
	})
	t.Run("poison without route", func(t *testing.T) {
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
}

func TestObserverSuccessorContextAndOrdering(t *testing.T) {
	t.Run("sees process context", func(t *testing.T) {
		type ctxKey struct{}
		var mu sync.Mutex
		var saw bool
		rec := &stubObserver{onStart: func(ctx context.Context, e StartEvent, _ Token) context.Context {
			if e.Kind == ObserverProcess {
				return context.WithValue(ctx, ctxKey{}, "process-value")
			}
			if e.Kind == ObserverPublish && ctx.Value(ctxKey{}) == "process-value" {
				mu.Lock()
				saw = true
				mu.Unlock()
			}
			return ctx
		}}
		_, runner, _ := successorObserverRunner(t, &dispatchProducer{}, rec, map[string]Handler{
			"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { return errors.New("boom") }),
		})
		msg := retryBridgeMessage(t, successorTestEnvelope("ctx-hop-1"), &dispatchSettler{})
		require.True(t, dispatchMessage(runner, context.Background(), msg, &Envelope{}, new(bool), &deliveryState{}))
		require.True(t, saw)
	})
	t.Run("retry encode failure ordering", func(t *testing.T) {
		var order []string
		rec := &stubObserver{
			onStart: func(ctx context.Context, e StartEvent, _ Token) context.Context {
				order = append(order, "start "+string(e.Kind)+"/"+string(e.Route))
				return ctx
			},
			onFinish: func(_ Token, e FinishEvent) {
				order = append(order, "finish "+string(e.Kind)+"/"+string(e.Outcome))
			},
			onRecord: func(e PointEvent) {
				order = append(order, "record "+string(e.Kind))
			},
		}
		_, runner, _ := successorObserverRunner(t, &dispatchProducer{}, rec, nil)
		env := Envelope{SpecVersion: "1.0", ID: "retry-encode-order", Source: "/test/orders", Type: "orders.created.v1", Priority: PriorityHigh, Attempt: 1, PartitionKey: "kkkkkkkkkkkkkkkkkkkk"}
		for len(env.PartitionKey) < 2000 {
			env.PartitionKey += env.PartitionKey
		}
		msg := retryBridgeMessage(t, env, &dispatchSettler{})
		limit := sort.Search(CoreMaxHeaderBytes, func(n int) bool { _, err := env.EncodeHeaders(n + 1); return err == nil }) + 1
		retryCopy := env
		retryCopy.OriginalDest, retryCopy.Attempt = msg.Destination, env.Attempt+1
		due := runner.client.options.clock.Now().UTC().Add(time.Second)
		retryCopy.DueTime = &due
		_, err := retryCopy.EncodeHeaders(limit)
		require.Error(t, err)
		retryAndSettle(runner, context.Background(), msg, env, errors.New("boom"), &deliveryState{headerMaxBytes: limit})
		retryFinish, decided, dlStart := -1, -1, -1
		for i, entry := range order {
			if entry == "finish publish/error" && retryFinish < 0 {
				retryFinish = i
			} else if entry == "record dead_letter_decided" && decided < 0 {
				decided = i
			} else if entry == "start publish/dead_letter" && dlStart < 0 {
				dlStart = i
			}
		}
		require.True(t, retryFinish >= 0 && retryFinish < decided && decided < dlStart, "order=%v", order)
	})
	t.Run("retry class matches process", func(t *testing.T) {
		rec := &stubObserver{}
		driverErr := &driver.Error{Driver: "test", Op: "publish", K: driver.KindTransient, Err: errors.New("x")}
		_, runner, _ := successorObserverRunner(t, &dispatchProducer{}, rec, map[string]Handler{
			"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { return fmt.Errorf("store: %w", driverErr) }),
		})
		msg := retryBridgeMessage(t, successorTestEnvelope("retry-class-1"), &dispatchSettler{})
		require.True(t, dispatchMessage(runner, context.Background(), msg, &Envelope{}, new(bool), &deliveryState{}))
		require.Equal(t, ErrorClassRetryable, rec.pointsOf(ObserverRetryScheduled)[0].ErrorClass)
		require.Equal(t, rec.finishesOf(ObserverProcess)[0].ErrorClass, rec.pointsOf(ObserverRetryScheduled)[0].ErrorClass)
	})
}

func TestDeathReasonClassTable(t *testing.T) {
	for _, tc := range []struct {
		reason DeathReason
		want   ErrorClass
	}{
		{ReasonDecode, ErrorClassDecode},
		{ReasonPanic, ErrorClassPanic},
		{ReasonExpired, ErrorClassExpired},
		{ReasonUnmatched, ErrorClassUnmatched},
		{ReasonMaxAttempts, ErrorClassMaxAttempts},
		{ReasonTerminal, ErrorClassTerminal},
		{ReasonPoison, ErrorClassPoison},
		{ReasonUnspecified, ErrorClassOther},
		{DeathReason("bogus"), ErrorClassOther},
	} {
		require.Equal(t, tc.want, deathReasonClass(tc.reason))
	}
}
