package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
)

func newRetryBridgeRunner(t *testing.T, producer *dispatchProducer, topic string, options ...Option) (*Client, *Runner) {
	t.Helper()
	options = append([]Option{WithDriver(&dispatchDriver{conn: &dispatchConn{producer: producer}})}, options...)
	client, err := New(context.Background(), testClientConfig(t), options...)
	require.NoError(t, err)
	return client, &Runner{
		client: client,
		subscription: Subscription{
			Name: "orders", Topics: []string{topic}, Priorities: []Priority{PriorityHigh},
			Retry: RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second, 2 * time.Second}}, HandlerTimeout: time.Second,
		},
	}
}

func retryBridgeMessage(t *testing.T, env Envelope, settler driver.Settler) driver.InboundMessage {
	t.Helper()
	headers, err := env.EncodeHeaders(CoreMaxHeaderBytes)
	require.NoError(t, err)
	return driver.InboundMessage{
		Destination: publishEntryPoint("/test/orders", topicFor(env.Type), env.Priority),
		Headers:     headerSlice(headers), Body: []byte("{}"), Settle: settler,
	}
}

func rbEnv(id string, attempt, maxAttempts int) Envelope {
	return Envelope{SpecVersion: "1.0", ID: id, Source: "/test/orders", Type: "orders.created.v1", Priority: PriorityHigh, Attempt: attempt, MaxAttempts: maxAttempts}
}

type missingRouteProducer struct {
	attempts int
	kindOnly bool
}

func (p *missingRouteProducer) Publish(_ context.Context, msgs ...driver.OutboundMessage) error {
	p.attempts += len(msgs)
	failed := make(map[int]error, len(msgs))
	for i := range msgs {
		cause := error(driver.ErrDestinationMissing)
		if p.kindOnly {
			cause = errors.New("dead-letter route missing")
		}
		failed[i] = &driver.Error{Driver: "test", Op: "publish", K: driver.KindNotFound, Err: cause}
	}
	return &driver.PublishError{Failed: failed}
}
func (*missingRouteProducer) Close(context.Context) error { return nil }

func noRoutePoisonRunner(t *testing.T, producer driver.Producer, options ...Option) (*Client, *Runner) {
	t.Helper()
	options = append([]Option{WithDriver(&dispatchDriver{conn: &dispatchConn{producerOverride: producer}})}, options...)
	client, err := New(context.Background(), testClientConfig(t), options...)
	require.NoError(t, err)
	return client, &Runner{
		client: client,
		subscription: Subscription{
			Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh},
			Retry: RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}}, HandlerTimeout: time.Second,
		},
	}
}

func poisonEnvelope() Envelope { return rbEnv("poison-no-route", 15, 0) }

func assertNoDeathDetailHeaders(t *testing.T, headers []driver.Header) {
	t.Helper()
	for _, h := range headers {
		require.False(t, strings.HasPrefix(h.Key, "brokerkitdetail"), "unexpected detail header %q", h.Key)
	}
}

func TestDispatchPoisonWithoutDLQRoute(t *testing.T) {
	t.Run("reports error handler and settles ack only", func(t *testing.T) {
		p := &missingRouteProducer{}
		rec := newErrorHandlerRecorder()
		client, runner := noRoutePoisonRunner(t, p, WithErrorHandler(rec.handle))
		defer func() { _ = client.Close(context.Background()) }()
		s := &dispatchSettler{}
		msg := retryBridgeMessage(t, poisonEnvelope(), s)
		require.True(t, dispatchMessage(runner, context.Background(), msg, &Envelope{}, new(bool), &deliveryState{}))
		require.True(t, s.acked && !s.nacked)
		require.Equal(t, maxSuccessorPublishAttempts, p.attempts)
		rec.waitForCall(t, time.Second)
		require.Equal(t, 1, rec.count())
		rec.mu.Lock()
		call := rec.calls[0]
		rec.mu.Unlock()
		require.Equal(t, poisonEnvelope().ID, call.event.ID())
		require.Equal(t, poisonEnvelope().Attempt, call.event.Attempt())
		for _, want := range []string{poisonEnvelope().ID, msg.Destination, "attempt=15", "no dead-letter route available"} {
			require.Contains(t, call.err.Error(), want)
		}
	})
	for _, kindOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("does not redeliver kindOnly=%v", kindOnly), func(t *testing.T) {
			client, runner := noRoutePoisonRunner(t, &missingRouteProducer{kindOnly: kindOnly})
			defer func() { _ = client.Close(context.Background()) }()
			s := &dispatchSettler{}
			require.True(t, dispatchMessage(runner, context.Background(), retryBridgeMessage(t, poisonEnvelope(), s), &Envelope{}, new(bool), &deliveryState{}))
			require.True(t, s.acked && !s.nacked)
		})
	}
	t.Run("last-resort logger", func(t *testing.T) {
		var logs logSink
		client, runner := noRoutePoisonRunner(t, &missingRouteProducer{}, WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
		defer func() { _ = client.Close(context.Background()) }()
		require.True(t, dispatchMessage(runner, context.Background(), retryBridgeMessage(t, poisonEnvelope(), &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{}))
		for _, want := range []string{"poison message dropped", poisonEnvelope().ID, "destination", "attempt", "no dead-letter route"} {
			require.Contains(t, logs.String(), want)
		}
	})
}

func TestDispatchDeathDetailsLogging(t *testing.T) {
	t.Run("configured logger caps keys and omits values", func(t *testing.T) {
		defaultOut := captureProcessDefault(t)
		var cfgOut logSink
		client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created", WithLogger(slog.New(slog.NewTextHandler(&cfgOut, nil))))
		defer func() { _ = client.Close(context.Background()) }()
		inner, outer := map[string]string{"tenant": "acme"}, map[string]string{}
		for i := range 5 {
			inner[fmt.Sprintf("BAD%02d", i)] = fmt.Sprintf("secret-%02d", i)
			outer[fmt.Sprintf("BAD%02d", i+5)] = fmt.Sprintf("secret-%02d", i+5)
		}
		runner.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(context.Context, *Event) error {
			return Terminal(WithDetails(WithDetails(errors.New("terminal"), inner), outer))
		})}
		require.True(t, dispatchMessage(runner, context.Background(), retryBridgeMessage(t, rbEnv("d1", 1, 0), &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{}))
		out := cfgOut.String()
		require.Equal(t, 1, strings.Count(out, "brokerkit death details discarded"))
		for i := range maxLoggedDeathDetailKeys {
			require.Contains(t, out, fmt.Sprintf("BAD%02d", i))
		}
		for i := maxLoggedDeathDetailKeys; i < 10; i++ {
			require.NotContains(t, out, fmt.Sprintf("BAD%02d", i))
		}
		for i := range 10 {
			require.NotContains(t, out, fmt.Sprintf("secret-%02d", i))
		}
		require.Contains(t, out, "subscription=orders")
		require.Contains(t, out, "count=10")
		require.Empty(t, defaultOut.String())
	})
	t.Run("process default without logger", func(t *testing.T) {
		defaultOut := captureProcessDefault(t)
		client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created")
		defer func() { _ = client.Close(context.Background()) }()
		runner.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(context.Context, *Event) error {
			return Terminal(WithDetails(errors.New("terminal"), map[string]string{"BAD_KEY": "secret"}))
		})}
		require.True(t, dispatchMessage(runner, context.Background(), retryBridgeMessage(t, rbEnv("d2", 1, 0), &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{}))
		out := defaultOut.String()
		for _, want := range []string{"brokerkit death details discarded", "keys=[BAD_KEY]", "count=1"} {
			require.Contains(t, out, want)
		}
		require.NotContains(t, out, "secret")
	})
	t.Run("custom carrier validates keys", func(t *testing.T) {
		var cfgOut logSink
		p := &dispatchProducer{}
		client, runner := newRetryBridgeRunner(t, p, "orders.created", WithLogger(slog.New(slog.NewTextHandler(&cfgOut, nil))))
		defer func() { _ = client.Close(context.Background()) }()
		runner.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(context.Context, *Event) error {
			return Terminal(customDeathDetailError{details: map[string]string{"tenant": "acme", "BAD_KEY": "secret"}})
		})}
		require.True(t, dispatchMessage(runner, context.Background(), retryBridgeMessage(t, rbEnv("d3", 1, 0), &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{}))
		require.Equal(t, "acme", headerValue(p.messages[0].Headers, "brokerkitdetailtenant"))
		require.Empty(t, headerValue(p.messages[0].Headers, "brokerkitdetailBAD_KEY"))
		require.Contains(t, cfgOut.String(), "keys=[BAD_KEY]")
		require.NotContains(t, cfgOut.String(), "secret")
	})
	t.Run("valid details do not warn", func(t *testing.T) {
		var cfgOut logSink
		client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created", WithLogger(slog.New(slog.NewTextHandler(&cfgOut, nil))))
		defer func() { _ = client.Close(context.Background()) }()
		runner.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(context.Context, *Event) error {
			return Terminal(WithDetails(errors.New("terminal"), map[string]string{"tenant": "acme"}))
		})}
		require.True(t, dispatchMessage(runner, context.Background(), retryBridgeMessage(t, rbEnv("d4", 1, 0), &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{}))
		require.NotContains(t, cfgOut.String(), "brokerkit death details discarded")
	})
}

type deadLetterTypedError struct{}

func (*deadLetterTypedError) Error() string { return "typed terminal failure" }

func TestDispatchRetryCapsAndDetails(t *testing.T) {
	t.Run("terminal carries details and untouched typed error", func(t *testing.T) {
		p := &dispatchProducer{}
		client, runner := newRetryBridgeRunner(t, p, "orders.created")
		defer func() { _ = client.Close(context.Background()) }()
		handlerErr := &deadLetterTypedError{}
		dl := make(chan DeadLettered, 1)
		runner.subscription.OnDeadLetter = func(_ context.Context, d DeadLettered) { dl <- d }
		runner.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(context.Context, *Event) error {
			return Terminal(WithDetails(handlerErr, map[string]string{"tenant": "acme"}))
		})}
		require.True(t, dispatchMessage(runner, context.Background(), retryBridgeMessage(t, rbEnv("term", 1, 0), &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{}))
		require.Equal(t, ReasonTerminal.String(), headerValue(p.messages[0].Headers, "brokerkitdeathreason"))
		require.Equal(t, "acme", headerValue(p.messages[0].Headers, "brokerkitdetailtenant"))
		var got *deadLetterTypedError
		require.True(t, errors.As(waitCh(t, dl, time.Second, "OnDeadLetter").LastErr, &got) && got == handlerErr)
	})

	for _, tc := range []struct {
		name            string
		subMax, attempt int
		envMax          int
		handler         HandlerFunc
		wantReason      string
		wantDetail      string
		wantHeaderMax   string
		wantErrText     string
	}{
		{"ladder exhaustion", 3, 3, 3, func(context.Context, *Event) error { return errors.New("tmp") }, ReasonMaxAttempts.String(), "", "", ""},
		{"max attempts details", 3, 1, 1, func(context.Context, *Event) error {
			return WithDetails(errors.New("tmp"), map[string]string{"tenant": "acme"})
		}, ReasonMaxAttempts.String(), "acme", "", ""},
		{"subscription ceiling", 2, 2, 100, func(context.Context, *Event) error { return errors.New("tmp") }, ReasonMaxAttempts.String(), "", "", ""},
		{"retry copy propagates cap", 2, 1, 100, func(context.Context, *Event) error { return errors.New("tmp") }, "", "", "2", ""},
		{"plain error preserved", 3, 1, 1, func(context.Context, *Event) error { return errors.New("plain tmp") }, "", "", "", "plain tmp"},
		{"panic drops details", 3, 1, 0, func(context.Context, *Event) error {
			panic(WithDetails(errors.New("p"), map[string]string{"tenant": "acme"}))
		}, ReasonPanic.String(), "", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &dispatchProducer{}
			client, runner := newRetryBridgeRunner(t, p, "orders.created")
			defer func() { _ = client.Close(context.Background()) }()
			runner.subscription.Retry.MaxAttempts = tc.subMax
			runner.subscription.Handlers = map[string]Handler{"orders.created.v1": tc.handler}
			require.True(t, dispatchMessage(runner, context.Background(), retryBridgeMessage(t, rbEnv(tc.name, tc.attempt, tc.envMax), &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{}))
			if tc.wantReason != "" {
				require.Equal(t, tc.wantReason, headerValue(p.messages[0].Headers, "brokerkitdeathreason"))
			}
			if tc.wantDetail != "" {
				require.Equal(t, tc.wantDetail, headerValue(p.messages[0].Headers, "brokerkitdetailtenant"))
			} else if tc.wantReason == ReasonPanic.String() {
				assertNoDeathDetailHeaders(t, p.messages[0].Headers)
			}
			if tc.wantHeaderMax != "" {
				require.Equal(t, tc.wantHeaderMax, headerValue(p.messages[0].Headers, "brokerkitmaxattempts"))
			}
			if tc.wantErrText != "" {
				require.Equal(t, tc.wantErrText, headerValue(p.messages[0].Headers, "brokerkitdeatherror"))
			}
		})
	}

	for _, tc := range []struct {
		name           string
		subMax, envMax int
		wantGot        int
	}{
		{"sub ceiling", 2, 100, 2},
		{"lower event cap", 3, 1, 1},
		{"absent event cap", 3, 0, 3},
	} {
		t.Run("handler sees "+tc.name, func(t *testing.T) {
			client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created")
			defer func() { _ = client.Close(context.Background()) }()
			runner.subscription.Retry.MaxAttempts = tc.subMax
			var got int
			runner.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(_ context.Context, e *Event) error { got = e.MaxAttempts(); return nil })}
			var dispatched Envelope
			require.True(t, dispatchMessage(runner, context.Background(), retryBridgeMessage(t, rbEnv(tc.name, 1, tc.envMax), &dispatchSettler{}), &dispatched, new(bool), &deliveryState{}))
			require.Equal(t, tc.wantGot, got)
			require.Equal(t, tc.envMax, dispatched.MaxAttempts)
		})
	}

	t.Run("error handler uses effective cap", func(t *testing.T) {
		rec := newErrorHandlerRecorder()
		client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created", WithErrorHandler(rec.handle))
		defer func() { _ = client.Close(context.Background()) }()
		client.producerHandle = &retryBridgeFailingProducer{}
		runner.subscription.Retry.MaxAttempts = 2
		env := rbEnv("eh-cap", 1, 100)
		require.False(t, retryAndSettle(runner, context.Background(), retryBridgeMessage(t, env, &stubDelivery{}), env, errors.New("tmp"), &deliveryState{}))
		rec.waitForCall(t, time.Second)
		rec.mu.Lock()
		defer rec.mu.Unlock()
		require.Equal(t, 2, rec.calls[0].event.MaxAttempts())
	})

	t.Run("retry exhaustion carries details and non-handler deaths drop them", func(t *testing.T) {
		p := &dispatchProducer{}
		client, runner := newRetryBridgeRunner(t, p, "orders.created")
		defer func() { _ = client.Close(context.Background()) }()
		runner.subscription.Retry.MaxAttempts, runner.subscription.Retry.Tiers = 1, nil
		env := rbEnv("rexh", 1, 0)
		require.True(t, retryAndSettle(runner, context.Background(), retryBridgeMessage(t, env, &dispatchSettler{}), env, WithDetails(errors.New("tmp"), map[string]string{"tenant": "acme"}), &deliveryState{}))
		require.Equal(t, ReasonMaxAttempts.String(), headerValue(p.messages[0].Headers, "brokerkitdeathreason"))
		require.Equal(t, "acme", headerValue(p.messages[0].Headers, "brokerkitdetailtenant"))

		for _, kind := range []string{"decode", "expired", "unmatched"} {
			p2 := &dispatchProducer{}
			c2, r2 := newRetryBridgeRunner(t, p2, "orders.created")
			e := rbEnv(kind, 1, 0)
			e.DeathDetails = map[string]string{"tenant": "acme"}
			switch kind {
			case "expired":
				exp := time.Unix(1, 0).UTC()
				e.Expiry = &exp
			case "unmatched":
				r2.subscription.UnmatchedPolicy = DeadLetter
				e.Type = "orders.unknown.v1"
			}
			msg := retryBridgeMessage(t, e, &dispatchSettler{})
			if kind == "decode" {
				for i := range msg.Headers {
					if msg.Headers[i].Key == "time" {
						msg.Headers[i].Value = []byte("not-a-time")
					}
				}
			}
			require.True(t, dispatchMessage(r2, context.Background(), msg, &Envelope{}, new(bool), &deliveryState{}))
			assertNoDeathDetailHeaders(t, p2.messages[0].Headers)
			_ = c2.Close(context.Background())
		}
	})
}

func TestDispatchRunawayAndRetryCopies(t *testing.T) {
	t.Run("runaway counter dead-letters as poison", func(t *testing.T) {
		p := &dispatchProducer{}
		client, runner := newRetryBridgeRunner(t, p, "orders.created")
		defer func() { _ = client.Close(context.Background()) }()
		s := &dispatchSettler{}
		require.True(t, dispatchMessage(runner, context.Background(), retryBridgeMessage(t, rbEnv("runaway", 15, 0), s), &Envelope{}, new(bool), &deliveryState{}))
		require.True(t, s.acked)
		require.Equal(t, ReasonPoison.String(), headerValue(p.messages[0].Headers, "brokerkitdeathreason"))
	})
	t.Run("retry copy lane follows destination tier and increments attempt and drops details", func(t *testing.T) {
		p := &dispatchProducer{}
		client, runner := newRetryBridgeRunner(t, p, "orders.retry.created")
		defer func() { _ = client.Close(context.Background()) }()
		env := Envelope{SpecVersion: "1.0", ID: "second", Source: "/test/orders", Type: "orders.retry.created.v1", Priority: PriorityHigh, Attempt: 2, DeathDetails: map[string]string{"tenant": "acme"}}
		require.True(t, retryAndSettle(runner, context.Background(), retryBridgeMessage(t, env, &dispatchSettler{}), env, errors.New("slow"), &deliveryState{}))
		dest := p.messages[0].Destination
		require.Equal(t, "brokerkit.test.orders.retry.created.orders.high.retry.2", dest)
		headers := inboundHeaders(p.messages[0].Headers)
		_, hasDetail := headers["brokerkitdetailtenant"]
		require.False(t, hasDetail)
		decoded, err := DecodeHeaders(headers)
		require.NoError(t, err)
		require.Equal(t, 3, decoded.Attempt)
		require.Empty(t, decoded.DeathDetails)
		setPlanLanes(runner, map[string]runnerLane{dest: {topic: "orders.retry.created", priority: PriorityHigh, tier: 2}})
		in := driver.InboundMessage{Destination: dest, Headers: p.messages[0].Headers}
		require.Equal(t, schedulerLaneID("orders.retry.created", PriorityHigh, 2), deliveryLane(runner, in))
		setPlanLanes(runner, map[string]runnerLane{dest: {topic: "orders.retry.created", priority: PriorityHigh, tier: 1}})
		require.Equal(t, schedulerLaneID("orders.retry.created", PriorityHigh, 1), deliveryLane(runner, in))
	})
	t.Run("runWithClockTimeout zero and negative", func(t *testing.T) {
		want := errors.New("ok")
		require.ErrorIs(t, runWithClockTimeout(context.Background(), nil, 0, "flush", func(ctx context.Context) error {
			require.NoError(t, ctx.Err())
			return want
		}), want)
		called := false
		require.Error(t, runWithClockTimeout(context.Background(), nil, -time.Second, "flush", func(context.Context) error { called = true; return nil }))
		require.False(t, called)
	})
	t.Run("destination metadata map and retry tiers", func(t *testing.T) {
		consumer := newDispatchConsumer()
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}, consumer: consumer, admin: &dispatchAdmin{}}}))
		require.NoError(t, err)
		defer func() { _ = client.Close(context.Background()) }()
		runner := &Runner{client: client, subscription: Subscription{Name: "orders", Topics: []string{"orders.created"}, Prefetch: 1, Priorities: []Priority{PriorityHigh}, Retry: RetryConfig{MaxAttempts: 3}}}
		_, err = openRunnerConsumerForTest(runner, context.Background())
		require.NoError(t, err)
		require.Equal(t, 2, runner.currentPlan().byDestination["brokerkit.test.orders.created.orders.high.retry.2"].tier)
		got := map[string]int{}
		for d, m := range newConsumePlan(&Runner{client: &Client{}, subscription: Subscription{
			Name: "orders", Topics: []string{"orders.created", "payments.created"}, Priorities: []Priority{PriorityHigh, PriorityMedium},
			Retry: RetryConfig{Tiers: []time.Duration{time.Second, 2 * time.Second}},
		}}, driver.Capabilities{}, "/test/orders").byDestination {
			if m.tier > 0 {
				got[d] = m.tier
			}
		}
		require.Len(t, got, 8)
	})
}

type retryBridgeFailingProducer struct{}

func (*retryBridgeFailingProducer) Publish(context.Context, ...driver.OutboundMessage) error {
	return errors.New("successor publish failed")
}
func (*retryBridgeFailingProducer) Close(context.Context) error { return nil }

// TestFailedSuccessorHandoffAndRelease pins that the original stays unsettled, neither acked nor
// nacked, until its successor is durable. The consumer is released instead, so the broker
// redelivers the original.
func TestFailedSuccessorHandoffAndRelease(t *testing.T) {
	for _, kind := range []string{"retry", "dead-letter"} {
		t.Run(kind+" leaves original unsettled", func(t *testing.T) {
			client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created")
			defer func() { _ = client.Close(context.Background()) }()
			client.producerHandle = &retryBridgeFailingProducer{}
			consumer := newDispatchConsumer()
			runner.consumer = consumer
			s := &stubDelivery{}
			env := rbEnv("hf", 1, 0)
			msg := retryBridgeMessage(t, env, s)
			var ok bool
			if kind == "retry" {
				ok = retryAndSettle(runner, context.Background(), msg, env, errors.New("tmp"), &deliveryState{})
			} else {
				ok = deadLetterAndSettle(runner, context.Background(), msg, env, ReasonTerminal, errors.New("term"), &deliveryState{})
			}
			require.False(t, ok)
			require.Zero(t, s.acks())
			require.Empty(t, s.nacks())
			require.True(t, consumer.stopped)
		})
	}
	t.Run("runner releases delivery after budget exhausted", func(t *testing.T) {
		consumer := newDispatchConsumer()
		consumer.releasedMessages = make(chan driver.InboundMessage, 1)
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}, consumer: consumer, admin: &dispatchAdmin{}}}))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		env := rbEnv("rel-hf", 1, 0)
		msg := retryBridgeMessage(t, env, &stubDelivery{})
		consumer.open, consumer.outstanding = 1, []driver.InboundMessage{msg}
		consumer.messages <- msg
		runner, err := client.Subscribe(context.Background(), Subscription{
			Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh},
			Retry: RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}}, HandlerTimeout: time.Second,
			Handlers: map[string]Handler{"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { return errors.New("tmp") })},
		})
		require.NoError(t, err)
		client.producerHandle = &retryBridgeFailingProducer{}
		done := make(chan error, 1)
		go func() { done <- runner.Run(context.Background()) }()
		released := waitCh(t, consumer.releasedMessages, time.Second, "released message")
		got, err := DecodeHeaders(inboundHeaders(released.Headers))
		require.NoError(t, err)
		require.Equal(t, env.ID, got.ID)
		require.Error(t, waitCh(t, done, time.Second, "Run"))
		require.True(t, consumer.stopped)
	})
	// A transient failure on a successor publish says as much about the connection as one on a
	// caller's publish.
	t.Run("retry republish transient failures request reconnect", func(t *testing.T) {
		for _, producerErr := range []bool{true, false} {
			name := "publish failure"
			if producerErr {
				name = "producer creation failure"
			}
			t.Run(name, func(t *testing.T) {
				var logs logSink
				cause := &driver.Error{Driver: "test", Op: "op", K: driver.KindTransient, Err: errors.New("broken")}
				prod := &recordingProducer{}
				conn := &publishConn{producer: prod, info: driver.BrokerInfo{Kind: "test", Version: "1"}}
				if producerErr {
					conn.producerErr = cause
				} else {
					prod.publishErr = cause
				}
				client := newPublishClientWithConn(t, conn, WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
				runner := &Runner{client: client, subscription: Subscription{Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}, Retry: RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}}, HandlerTimeout: time.Second}}
				env := rbEnv("repub", 1, 0)
				require.False(t, retryAndSettle(runner, context.Background(), retryBridgeMessage(t, env, &stubDelivery{}), env, errors.New("tmp"), &deliveryState{}))
				quiescePublishClient(t, client)
				require.True(t, reconnectRequested(client, logs.String()), logs.String())
			})
		}
	})
	t.Run("releaseRunnerConsumer surfaces ErrUnsupported without Stop", func(t *testing.T) {
		c := newStubConsumer()
		c.onRelease = func(context.Context) error { return driver.ErrUnsupported }
		require.ErrorIs(t, releaseRunnerConsumer(&Runner{consumer: c}, context.Background()), driver.ErrUnsupported)
		require.Zero(t, c.stops())
	})
	t.Run("deliveryLane malformed header fallback and spoofed priority ignored", func(t *testing.T) {
		client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created")
		defer func() { _ = client.Close(context.Background()) }()
		lowDest := consumeDestination(runner.client.effective, runner.client.source, "orders.created", PriorityLow, runner.subscription.Name)
		require.Equal(t, schedulerLaneID("orders.created", runner.subscription.Priorities[0], 0), deliveryLane(runner, driver.InboundMessage{
			Destination: lowDest,
			Headers:     headerSlice(map[string]string{"specversion": "1.0", "source": "/test/orders", "type": "orders.created.v1", "brokerkitpriority": "low"}),
		}))
		setPlanLanes(runner, map[string]runnerLane{lowDest: {topic: "orders.created", priority: PriorityLow}})
		require.Equal(t, schedulerLaneID("orders.created", PriorityLow, 0), deliveryLane(runner, driver.InboundMessage{
			Destination: lowDest,
			Headers:     headerSlice(map[string]string{"specversion": "1.0", "id": "s", "source": "/test/orders", "type": "orders.created.v1", "brokerkitpriority": "high", "brokerkitattempt": "1"}),
		}))
	})
}
