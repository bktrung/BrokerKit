package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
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

// newDispatchRunner is newRetryBridgeRunner for a handler of orders.created. The test closes its client.
func newDispatchRunner(t *testing.T, producer *dispatchProducer, handler HandlerFunc, options ...Option) *Runner {
	t.Helper()
	client, runner := newRetryBridgeRunner(t, producer, "orders.created", options...)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner.subscription.Handlers = map[string]Handler{"orders.created.v1": handler}
	return runner
}

// dispatchEnvelope runs a message through the runner, which has to settle it with an ack.
func dispatchEnvelope(t *testing.T, runner *Runner, env Envelope) {
	t.Helper()
	settler := &stubDelivery{}
	require.True(t, dispatchMessage(runner, context.Background(), retryBridgeMessage(t, env, settler), &Envelope{}, new(bool), &deliveryState{}))
	require.Equal(t, 1, settler.acks())
	require.Empty(t, settler.nacks())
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
	for _, kindOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("reports to the error handler, kindOnly=%v", kindOnly), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				producer, rec := &missingRouteProducer{kindOnly: kindOnly}, newErrorHandlerRecorder()
				client, runner := noRoutePoisonRunner(t, producer, WithErrorHandler(rec.handle))
				defer func() { _ = client.Close(context.Background()) }()
				dispatchEnvelope(t, runner, poisonEnvelope())
				require.Equal(t, maxSuccessorPublishAttempts, producer.attempts)
				synctest.Wait()
				require.Equal(t, 1, rec.count())
				call := rec.calls[0]
				require.Equal(t, poisonEnvelope().ID, call.event.ID())
				require.Equal(t, poisonEnvelope().Attempt, call.event.Attempt())
				for _, want := range []string{poisonEnvelope().ID, "brokerkit.test.orders.created.high", "attempt=15", "no dead-letter route available"} {
					require.ErrorContains(t, call.err, want)
				}
			})
		})
	}
	t.Run("logs without an error handler", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logs logSink
			client, runner := noRoutePoisonRunner(t, &missingRouteProducer{}, WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
			defer func() { _ = client.Close(context.Background()) }()
			dispatchEnvelope(t, runner, poisonEnvelope())
			for _, want := range []string{"poison message dropped", poisonEnvelope().ID, "destination", "attempt", "no dead-letter route"} {
				require.Contains(t, logs.String(), want)
			}
		})
	})
}

func TestDispatchDeathDetailsLogging(t *testing.T) {
	inner, outer := map[string]string{"tenant": "acme"}, map[string]string{}
	var logged, unlogged []string
	for i := range 10 {
		key := fmt.Sprintf("BAD%02d", i)
		[]map[string]string{inner, outer}[i%2][key] = "secret"
		if i < maxLoggedDeathDetailKeys {
			logged = append(logged, key)
		} else {
			unlogged = append(unlogged, key)
		}
	}
	for _, tc := range []struct {
		name         string
		noLogger     bool // so the process default gets the log
		err          error
		wantTenant   string
		wants, omits []string // no wants when nothing may be logged
	}{
		{
			name: "caps the keys", err: WithDetails(WithDetails(errors.New("terminal"), inner), outer), wantTenant: "acme",
			wants: append(logged, "subscription=orders", "count=10"), omits: unlogged,
		},
		{
			name: "process default without a logger", noLogger: true, err: WithDetails(errors.New("terminal"), map[string]string{"BAD_KEY": "secret"}),
			wants: []string{"keys=[BAD_KEY]", "count=1"},
		},
		{
			name: "custom carrier", err: customDeathDetailError{details: map[string]string{"tenant": "acme", "BAD_KEY": "secret"}}, wantTenant: "acme",
			wants: []string{"keys=[BAD_KEY]"},
		},
		{name: "valid details", err: WithDetails(errors.New("terminal"), map[string]string{"tenant": "acme"}), wantTenant: "acme"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var configured logSink
			output, other := &configured, captureProcessDefault(t)
			options := []Option{WithLogger(slog.New(slog.NewTextHandler(&configured, nil)))}
			if tc.noLogger {
				output, other, options = other, output, nil
			}
			producer := &dispatchProducer{}
			runner := newDispatchRunner(t, producer, func(context.Context, *Event) error { return Terminal(tc.err) }, options...)
			dispatchEnvelope(t, runner, rbEnv("details", 1, 0))
			require.Equal(t, min(len(tc.wants), 1), strings.Count(output.String(), "brokerkit death details discarded"))
			for _, want := range tc.wants {
				require.Contains(t, output.String(), want)
			}
			for _, omitted := range append(tc.omits, "secret") {
				require.NotContains(t, output.String(), omitted)
			}
			require.Empty(t, other.String())
			require.Equal(t, tc.wantTenant, headerValue(producer.messages[0].Headers, "brokerkitdetailtenant"))
			require.Empty(t, headerValue(producer.messages[0].Headers, "brokerkitdetailBAD_KEY"))
		})
	}
}

func TestTerminalErrorReachesOnDeadLetterUntouched(t *testing.T) {
	cause := errors.New("typed terminal failure")
	producer, reported := &dispatchProducer{}, make(chan DeadLettered, 1)
	runner := newDispatchRunner(t, producer, func(context.Context, *Event) error {
		return Terminal(WithDetails(cause, map[string]string{"tenant": "acme"}))
	})
	runner.subscription.OnDeadLetter = func(_ context.Context, d DeadLettered) { reported <- d }
	dispatchEnvelope(t, runner, rbEnv("terminal", 1, 0))
	require.Equal(t, ReasonTerminal.String(), headerValue(producer.messages[0].Headers, "brokerkitdeathreason"))
	require.Equal(t, "acme", headerValue(producer.messages[0].Headers, "brokerkitdetailtenant"))
	require.ErrorIs(t, waitCh(t, reported, time.Second, "OnDeadLetter").LastErr, cause)
}

// Kafka reads a null value as a delete marker on a compacted topic, so copying an
// empty body must not turn it into a missing one.
func TestRetryAndDeadLetterCopiesKeepAnEmptyBody(t *testing.T) {
	for name, handlerErr := range map[string]error{"retry": errors.New("again"), "dead letter": Terminal(errors.New("stop"))} {
		t.Run(name, func(t *testing.T) {
			client, runner, producer := newCodecSelectionRunner(t, testClientConfig(t))
			defer func() { _ = client.Close(context.Background()) }()
			runner.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { return handlerErr })}
			message := codecSelectionMessage(t, "application/json", []byte{}, &dispatchSettler{})
			require.True(t, dispatchMessage(runner, context.Background(), message, &Envelope{}, new(bool), &deliveryState{}))
			require.Len(t, producer.messages, 1)
			require.NotNil(t, producer.messages[0].Body)
			require.Empty(t, producer.messages[0].Body)
			require.Equal(t, "application/json", headerValue(producer.messages[0].Headers, "datacontenttype"))
		})
	}
}

// The lower of the subscription's attempts and those of the event decides when a message dies.
func TestDispatchRetryCapsAndDetails(t *testing.T) {
	plain := errors.New("tmp")
	detailed := WithDetails(plain, map[string]string{"tenant": "acme"})
	for _, tc := range []struct {
		name            string
		subMax, attempt int
		envMax          int
		err             error
		panics          bool
		wantMax         int
		wantReason      string // of a dead-letter copy, or empty for a retry copy
		wantTenant      string
	}{
		{"last attempt", 3, 3, 3, plain, false, 3, ReasonMaxAttempts.String(), ""},
		{"event allows one attempt", 3, 1, 1, detailed, false, 1, ReasonMaxAttempts.String(), "acme"},
		{"subscription allows one attempt", 1, 1, 0, detailed, false, 1, ReasonMaxAttempts.String(), "acme"},
		{"subscription allows less than the event", 2, 2, 100, plain, false, 2, ReasonMaxAttempts.String(), ""},
		{"retry copy carries the lower cap", 2, 1, 100, plain, false, 2, "", ""},
		{"panic drops details", 3, 1, 0, detailed, true, 3, ReasonPanic.String(), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			producer, seenMax := &dispatchProducer{}, 0
			runner := newDispatchRunner(t, producer, func(_ context.Context, event *Event) error {
				seenMax = event.MaxAttempts()
				if tc.panics {
					panic(tc.err)
				}
				return tc.err
			})
			runner.subscription.Retry.MaxAttempts = tc.subMax
			var dispatched Envelope
			message := retryBridgeMessage(t, rbEnv("caps", tc.attempt, tc.envMax), &stubDelivery{})
			require.True(t, dispatchMessage(runner, context.Background(), message, &dispatched, new(bool), &deliveryState{}))
			require.Equal(t, tc.wantMax, seenMax)
			require.Equal(t, tc.envMax, dispatched.MaxAttempts)
			headers := producer.messages[0].Headers
			require.Equal(t, tc.wantReason, headerValue(headers, "brokerkitdeathreason"))
			if tc.wantTenant == "" {
				assertNoDeathDetailHeaders(t, headers)
			}
			require.Equal(t, tc.wantTenant, headerValue(headers, "brokerkitdetailtenant"))
			switch tc.wantReason {
			case "":
				require.Equal(t, "2", headerValue(headers, "brokerkitmaxattempts"))
			case ReasonMaxAttempts.String():
				require.Equal(t, "tmp", headerValue(headers, "brokerkitdeatherror"))
			}
		})
	}

	t.Run("error handler sees the lower cap", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rec := newErrorHandlerRecorder()
			runner := newDispatchRunner(t, &dispatchProducer{}, nil, WithErrorHandler(rec.handle))
			runner.client.producerHandle = &retryBridgeFailingProducer{}
			runner.subscription.Retry.MaxAttempts = 2
			env := rbEnv("eh-cap", 1, 100)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			require.False(t, retryAndSettle(runner, ctx, retryBridgeMessage(t, env, &stubDelivery{}), env, plain, &deliveryState{}))
			synctest.Wait()
			require.Equal(t, 2, rec.calls[0].event.MaxAttempts())
		})
	})
}

// The details that a message arrives with are from an earlier death.
func TestDeathOutsideTheHandlerCarriesNoDetails(t *testing.T) {
	for _, kind := range []string{"decode", "expired", "unmatched"} {
		t.Run(kind, func(t *testing.T) {
			producer := &dispatchProducer{}
			runner := newDispatchRunner(t, producer, func(context.Context, *Event) error { return nil })
			runner.subscription.UnmatchedPolicy = DeadLetter
			env := rbEnv(kind, 1, 0)
			env.DeathDetails = map[string]string{"tenant": "acme"}
			switch kind {
			case "expired":
				expiry := time.Unix(1, 0).UTC()
				env.Expiry = &expiry
			case "unmatched":
				env.Type = "orders.unknown.v1"
			}
			message := retryBridgeMessage(t, env, &stubDelivery{})
			if kind == "decode" {
				i := slices.IndexFunc(message.Headers, func(h driver.Header) bool { return h.Key == "time" })
				message.Headers[i].Value = []byte("not-a-time")
			}
			require.True(t, dispatchMessage(runner, context.Background(), message, &Envelope{}, new(bool), &deliveryState{}))
			require.NotEmpty(t, headerValue(producer.messages[0].Headers, "brokerkitdeathreason"))
			assertNoDeathDetailHeaders(t, producer.messages[0].Headers)
		})
	}
}

func TestRunawayAttemptCounterIsPoison(t *testing.T) {
	producer := &dispatchProducer{}
	dispatchEnvelope(t, newDispatchRunner(t, producer, nil), rbEnv("runaway", 15, 0))
	require.Equal(t, ReasonPoison.String(), headerValue(producer.messages[0].Headers, "brokerkitdeathreason"))
}

func TestRetryCopyFollowsTheTierOfItsDestination(t *testing.T) {
	p := &dispatchProducer{}
	client, runner := newRetryBridgeRunner(t, p, "orders.retry.created")
	defer func() { _ = client.Close(context.Background()) }()
	env := Envelope{SpecVersion: "1.0", ID: "second", Source: "/test/orders", Type: "orders.retry.created.v1", Priority: PriorityHigh, Attempt: 2, DeathDetails: map[string]string{"tenant": "acme"}}
	require.True(t, retryAndSettle(runner, context.Background(), retryBridgeMessage(t, env, &stubDelivery{}), env, errors.New("slow"), &deliveryState{}))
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
}

func TestRunWithClockTimeoutBounds(t *testing.T) {
	want := errors.New("ok")
	require.ErrorIs(t, runWithClockTimeout(context.Background(), nil, 0, "flush", func(ctx context.Context) error {
		require.NoError(t, ctx.Err())
		return want
	}), want)
	called := false
	require.Error(t, runWithClockTimeout(context.Background(), nil, -time.Second, "flush", func(context.Context) error { called = true; return nil }))
	require.False(t, called)

	fake := clock.NewFake(time.Unix(0, 0))
	require.NoError(t, runWithClockTimeout(context.Background(), fake, time.Minute, "flush", func(context.Context) error { return nil }))
	require.Zero(t, fake.NumWaiters(), "the timer outlives the phase")
}

func TestConsumePlanHoldsTheRetryTiers(t *testing.T) {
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
}

type retryBridgeFailingProducer struct{}

func (*retryBridgeFailingProducer) Publish(context.Context, ...driver.OutboundMessage) error {
	return errors.New("successor publish failed")
}
func (*retryBridgeFailingProducer) Close(context.Context) error { return nil }

// TestSuccessorPublishFailures pins that the original is never acked before its successor is
// durable. When its subscription ends first, the original goes back to the broker.
func TestSuccessorPublishFailures(t *testing.T) {
	for _, kind := range []string{"retry", "dead-letter"} {
		t.Run(kind+" requeues the original", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created")
				defer func() { _ = client.Close(context.Background()) }()
				client.producerHandle = &retryBridgeFailingProducer{}
				consumer := newDispatchConsumer()
				runner.consumer = consumer
				s := &stubDelivery{}
				env := rbEnv("hf", 1, 0)
				msg := retryBridgeMessage(t, env, s)
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				var ok bool
				if kind == "retry" {
					ok = retryAndSettle(runner, ctx, msg, env, errors.New("tmp"), &deliveryState{})
				} else {
					ok = deadLetterAndSettle(runner, ctx, msg, env, ReasonTerminal, errors.New("term"), &deliveryState{})
				}
				require.False(t, ok)
				requireRequeuedOnce(t, s)
				require.False(t, consumer.stopped)
			})
		})
	}
	// A failed copy says something about its destination first. The connection is replaced only when
	// it does not answer a ping either.
	t.Run("retry republish transient failures and the connection", func(t *testing.T) {
		for _, tc := range []struct {
			name          string
			producerErr   bool
			pingErr       error
			wantReconnect bool
		}{
			{"producer creation failure, ping fails", true, errors.New("no answer"), true},
			{"publish failure, ping fails", false, errors.New("no answer"), true},
			{"producer creation failure, ping succeeds", true, nil, false},
			{"publish failure, ping succeeds", false, nil, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var logs logSink
					cause := &driver.Error{Driver: "test", Op: "op", K: driver.KindTransient, Err: errors.New("broken")}
					prod := &recordingProducer{}
					conn := &publishConn{producer: prod, info: driver.BrokerInfo{Kind: "test", Version: "1"}, pingErr: tc.pingErr}
					if tc.producerErr {
						conn.producerErr = cause
					} else {
						prod.publishErr = cause
					}
					client := newPublishClientWithConn(t, conn, WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
					runner := &Runner{client: client, subscription: Subscription{Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}, Retry: RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}}, HandlerTimeout: time.Second}}
					env := rbEnv("repub", 1, 0)
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					require.False(t, retryAndSettle(runner, ctx, retryBridgeMessage(t, env, &stubDelivery{}), env, errors.New("tmp"), &deliveryState{}))
					quiescePublishClient(t, client)
					require.Equal(t, tc.wantReconnect, reconnectRequested(client, logs.String()), logs.String())
				})
			})
		}
	})
}

func TestUnsupportedReleaseDoesNotFallBackToStop(t *testing.T) {
	c := newStubConsumer()
	c.onRelease = func(context.Context) error { return driver.ErrUnsupported }
	require.ErrorIs(t, releaseRunnerConsumer(&Runner{consumer: c}, context.Background()), driver.ErrUnsupported)
	require.Zero(t, c.stops())
}

func TestDeliveryLaneComesFromTheDestination(t *testing.T) {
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
}

// publishFanoutDriver reports a fan-out at publish time, as RabbitMQ does. Every subscription receives
// on its own consumeDestination then, and never on the shared publish entry point.
type publishFanoutDriver struct{ conn *dispatchConn }

func (*publishFanoutDriver) Name() string { return "inmem" }

func (*publishFanoutDriver) Capabilities() driver.Capabilities {
	return driver.Capabilities{Fanout: driver.FanoutAtPublish, MaxHeaderBytes: CoreMaxHeaderBytes}
}

func (d *publishFanoutDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	return &publishFanoutDispatchConn{dispatchConn: d.conn}, nil
}

type publishFanoutDispatchConn struct {
	*dispatchConn
}

func (*publishFanoutDispatchConn) Capabilities() driver.Capabilities {
	return driver.Capabilities{Fanout: driver.FanoutAtPublish, MaxHeaderBytes: CoreMaxHeaderBytes}
}

// newPublishFanoutRunner is newRetryBridgeRunner for a driver that fans out at publish time.
func newPublishFanoutRunner(t *testing.T, producer *dispatchProducer, topic string) (*Client, *Runner) {
	t.Helper()
	return newRetryBridgeRunner(t, producer, topic, WithDriver(&publishFanoutDriver{conn: &dispatchConn{producer: producer}}))
}

// WithTopic sends an event to a topic that its type does not derive to. The copies stay in the family
// of the topic the message came from. Only a message from a destination that the subscription does not
// declare has no such family, and follows its type.
func TestSuccessorStaysInTheConsumingTopicFamily(t *testing.T) {
	entry := publishEntryPoint("/test/orders", "orders.created", PriorityHigh)
	for _, tc := range []struct {
		name, eventType, destination, family string
		runner                               func(*testing.T, *dispatchProducer, string) (*Client, *Runner)
	}{
		{"type derives to the topic", "orders.created.v1", entry, "orders.created", nil},
		{"type derives to another topic", "payments.charged.v2", entry, "orders.created", nil},
		{"type derives to another topic, fan-out at publish", "payments.charged.v2", "brokerkit.test.orders.created.orders.high", "orders.created", newPublishFanoutRunner},
		{"undeclared destination", "payments.charged.v2", "outside.declared.family", "payments.charged", nil},
	} {
		for _, successor := range []struct {
			name, suffix string
			settle       func(*Runner, driver.InboundMessage, Envelope) bool
		}{
			{"retry", ".orders.high.retry.1", func(r *Runner, m driver.InboundMessage, e Envelope) bool {
				return retryAndSettle(r, context.Background(), m, e, errors.New("temporary"), &deliveryState{})
			}},
			{"dead letter", ".dlq.orders", func(r *Runner, m driver.InboundMessage, e Envelope) bool {
				return deadLetterAndSettle(r, context.Background(), m, e, ReasonTerminal, errors.New("terminal"), &deliveryState{})
			}},
		} {
			t.Run(tc.name+"/"+successor.name, func(t *testing.T) {
				producer := &dispatchProducer{}
				runner := newDispatchRunner(t, producer, nil)
				if tc.runner != nil {
					var client *Client
					client, runner = tc.runner(t, producer, "orders.created")
					defer func() { _ = client.Close(context.Background()) }()
					require.Equal(t, driver.FanoutAtPublish, client.effective.Fanout)
				}
				env := rbEnv("family", 1, 0)
				env.Type = tc.eventType
				message := retryBridgeMessage(t, env, &stubDelivery{})
				message.Destination = tc.destination
				require.True(t, successor.settle(runner, message, env))
				require.Len(t, producer.messages, 1)
				require.Equal(t, "brokerkit.test."+tc.family+successor.suffix, producer.messages[0].Destination)
			})
		}
	}
}

// Headers that did not decode leave a zero envelope, whose priority is medium. The message still
// belongs to the topic of its destination, so its dead-letter copy does not go to the unknown one.
func TestSuccessorTopicIgnoresHeaderPriority(t *testing.T) {
	runner := newDispatchRunner(t, &dispatchProducer{}, nil)
	message := driver.InboundMessage{Destination: publishEntryPoint("/test/orders", "orders.created", PriorityHigh)}
	require.Equal(t, "orders.created", resolveDeliveryTopic(runner, Envelope{}, message))
	setPlanLanes(runner, map[string]runnerLane{message.Destination: {topic: "orders.created", priority: PriorityHigh}})
	require.Equal(t, "orders.created", resolveDeliveryTopic(runner, Envelope{Type: "payments.charged.v1", Priority: PriorityLow}, message))
}

const (
	containmentSubscription = "orders"
	containmentTopic        = "orders.created"
	containmentSource       = "/test/orders"
	containmentRetryID      = "containment-retry"
	containmentTerminalID   = "containment-terminal"
	containmentTimeout      = 3 * time.Second
)

func containmentRetryDest() string {
	return retryDestinationFor(containmentSource, containmentTopic, PriorityHigh, 1, containmentSubscription)
}

func containmentDLQDest() string {
	return deadLetterDestinationFor(containmentSource, containmentTopic, containmentSubscription)
}

func containmentDeliveryDest() string {
	return publishEntryPoint(containmentSource, containmentTopic, PriorityHigh)
}

func containmentEnv(id string) Envelope {
	return Envelope{SpecVersion: "1.0", ID: id, Source: containmentSource, Type: containmentTopic + ".v1", Priority: PriorityHigh, Attempt: 1}
}

type destRefusal struct {
	dest  string
	kind  driver.Kind
	cause error
}

type successorContainment struct {
	client   *Client
	runner   *Runner
	consumer *dispatchConsumer
	producer *dispatchProducer
	recorder *errorHandlerRecorder
	handled  chan string
	runDone  chan error
	cancel   context.CancelFunc
	mu       sync.Mutex
	refused  []string
}

func newContainment(t *testing.T, headerMax int, refusals ...destRefusal) *successorContainment {
	t.Helper()
	cfg := testClientConfig(t)
	if headerMax > 0 {
		cfg.Codec.MaxHeaderBytes = headerMax
	}
	refusalMap := map[string]destRefusal{}
	for _, r := range refusals {
		refusalMap[r.dest] = r
	}
	sc := &successorContainment{
		consumer: newDispatchConsumer(),
		producer: &dispatchProducer{},
		recorder: newErrorHandlerRecorder(),
		handled:  make(chan string, 8),
		runDone:  make(chan error, 1),
	}
	prod := &stubProducer{onPublish: func(ctx context.Context, msgs ...driver.OutboundMessage) error {
		failed := map[int]error{}
		for i, m := range msgs {
			if r, ok := refusalMap[m.Destination]; ok {
				sc.mu.Lock()
				sc.refused = append(sc.refused, m.Destination)
				sc.mu.Unlock()
				failed[i] = &driver.Error{Driver: "inmem", Op: "publish", K: r.kind, Err: r.cause}
				continue
			}
			if err := sc.producer.Publish(ctx, m); err != nil {
				failed[i] = err
			}
		}
		if len(failed) == 0 {
			return nil
		}
		return &driver.PublishError{Failed: failed}
	}}
	conn := &stubConn{
		onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) { return prod, nil },
		onConsume:  func(context.Context, driver.ConsumerConfig) (driver.Consumer, error) { return sc.consumer, nil },
	}
	client, err := New(context.Background(), cfg, WithDriver(&stubDriver{name: "inmem", conn: conn}), WithErrorHandler(sc.recorder.handle))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	require.Equal(t, containmentSource, client.source)
	sc.client = client
	runner, err := client.Subscribe(context.Background(), Subscription{
		Name: containmentSubscription, Topics: []string{containmentTopic}, Priorities: []Priority{PriorityHigh},
		Retry: RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}}, HandlerTimeout: time.Second,
		Handlers: map[string]Handler{containmentTopic + ".v1": HandlerFunc(func(_ context.Context, e *Event) error {
			switch e.ID() {
			case containmentTerminalID:
				return Terminal(errors.New("handler will not retry"))
			case containmentRetryID:
				return errors.New("handler failed")
			default:
				sc.handled <- e.ID()
				return nil
			}
		})},
	})
	require.NoError(t, err)
	sc.runner = runner
	ctx, cancel := context.WithCancel(context.Background())
	sc.cancel = cancel
	go func() { sc.runDone <- runner.Run(ctx) }()
	return sc
}

func (c *successorContainment) refusedDests() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Compact(slices.Sorted(slices.Values(c.refused)))
}

func (c *successorContainment) deliver(t *testing.T, env Envelope) *stubDelivery {
	t.Helper()
	settler := &stubDelivery{}
	c.consumer.messages <- retryBridgeMessage(t, env, settler)
	return settler
}

func (c *successorContainment) requireContainmentContinues(t *testing.T, tag string) {
	t.Helper()
	c.deliver(t, containmentEnv("after-"+tag))
	require.Equal(t, "after-"+tag, waitCh(t, c.handled, containmentTimeout, "follow-up event"))
	require.NoError(t, c.client.Health(context.Background()))
	c.cancel()
	require.NoError(t, waitCh(t, c.runDone, containmentTimeout, "Run stop"))
}

func (c *successorContainment) waitReport(t *testing.T) (*Event, error) {
	t.Helper()
	c.recorder.waitForCall(t, containmentTimeout)
	c.recorder.mu.Lock()
	defer c.recorder.mu.Unlock()
	return c.recorder.calls[0].event, c.recorder.calls[0].err
}

// A copy that can never be published goes to the dead-letter destination. If that is impossible too,
// the message is dropped and reported. The original is acked, so one message cannot stop the
// subscription.
func TestSuccessorContainmentDropsAndContinues(t *testing.T) {
	cause := errors.New("message body exceeds the broker size limit")
	retry, dead := containmentRetryDest(), containmentDLQDest()
	reason := "death reason " + ReasonTerminal.String()
	for _, tc := range []struct {
		name      string
		headerMax int
		tooLarge  []string // the destinations that refuse the copy
		eventID   string
		wantErr   error // of the drop, or nil when the message is dead-lettered
		wantIn    []string
	}{
		{"retry copy too large", 0, []string{retry}, containmentRetryID, nil, nil},
		{"dead-letter copy too large", 0, []string{dead}, containmentTerminalID, cause, []string{reason, cause.Error()}},
		{"dead-letter copy cannot be encoded", 512, nil, containmentTerminalID, ErrEnvelopeTooLarge, []string{reason, "cannot be encoded"}},
		{"both copies too large", 0, []string{dead, retry}, containmentRetryID, cause, []string{reason}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var refusals []destRefusal
				for _, dest := range tc.tooLarge {
					refusals = append(refusals, destRefusal{dest, driver.KindTooLarge, cause})
				}
				sc := newContainment(t, tc.headerMax, refusals...)
				env := containmentEnv(tc.eventID)
				if tc.headerMax > 0 {
					// The partition key is never shed from the headers, so this copy cannot fit the cap
					// on any redelivery.
					env.PartitionKey = strings.Repeat("k", 2000)
				}
				settler := sc.deliver(t, env)
				synctest.Sleep(time.Second) // for the attempts of a refused copy
				require.Equal(t, 1, settler.acks())
				require.Empty(t, settler.nacks())
				require.Equal(t, tc.tooLarge, sc.refusedDests())
				if tc.wantErr == nil {
					require.Len(t, sc.producer.messages, 1)
					require.Equal(t, dead, sc.producer.messages[0].Destination)
					require.Equal(t, ReasonTerminal.String(), headerValue(sc.producer.messages[0].Headers, "brokerkitdeathreason"))
					require.Zero(t, sc.recorder.count())
				} else {
					require.Empty(t, sc.producer.messages)
					require.Equal(t, 1, sc.recorder.count())
					event, err := sc.waitReport(t)
					require.Equal(t, tc.eventID, event.ID())
					require.True(t, strings.HasPrefix(err.Error(), fmt.Sprintf("brokerkit: message dropped: event_id=%q", tc.eventID)), err.Error())
					require.ErrorIs(t, err, tc.wantErr)
					for _, want := range append(tc.wantIn, containmentDeliveryDest()) {
						require.ErrorContains(t, err, want)
					}
				}
				sc.requireContainmentContinues(t, "follow-up")
			})
		})
	}
}
