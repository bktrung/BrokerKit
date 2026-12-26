package brokerkit

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/wire"
)

var errSettleTransient = &driver.Error{Driver: "test", Op: "settle", K: driver.KindTransient, Err: errors.New("transient settlement")}

func newSettlementOrderingRunner(t *testing.T) (*Client, *Runner, *dispatchConsumer) {
	t.Helper()
	consumer := newDispatchConsumer()
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}, consumer: consumer}}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner := &Runner{client: client, subscription: Subscription{Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}}, consumer: consumer}
	return client, runner, consumer
}

func newSettlementContextObserver(next context.Context) *stubObserver {
	return &stubObserver{onStart: func(context.Context, StartEvent, Token) context.Context { return next }}
}

func settleEnv(id string) Envelope {
	return Envelope{SpecVersion: "1.0", ID: id, Source: "/test/orders", Type: "orders.created.v1", Priority: PriorityHigh, Attempt: 1}
}

func canceledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func TestObserverSettleContextIsolation(t *testing.T) {
	type callerKey struct{}
	for _, op := range []SettleOperation{SettleAck, SettleNack} {
		t.Run("canceled observer ctx does not control "+string(op), func(t *testing.T) {
			client, runner, _ := newSettlementOrderingRunner(t)
			observer := newSettlementContextObserver(canceledContext())
			client.observer = observer
			ctx, cancelCaller := context.WithTimeout(context.WithValue(t.Context(), callerKey{}, "caller"), time.Minute)
			defer cancelCaller()
			var got context.Context
			settler := &stubDelivery{
				onAck:  func(ctx context.Context) error { got = ctx; return ctx.Err() },
				onNack: func(ctx context.Context, _ driver.NackOptions) error { got = ctx; return ctx.Err() },
			}
			message, state := driver.InboundMessage{Destination: "orders.in", Settle: settler}, &deliveryState{}
			if op == SettleAck {
				require.True(t, ackDeliveryAs(runner, ctx, message, false, state))
				require.Equal(t, 1, settler.acks())
				require.Empty(t, settler.nacks())
			} else {
				options := driver.NackOptions{Requeue: true}
				require.NoError(t, nackDelivery(runner, ctx, message, options, state))
				require.Zero(t, settler.acks())
				require.Equal(t, []driver.NackOptions{options}, settler.nacks())
			}
			require.True(t, state.attempted && state.settled)
			require.Equal(t, "caller", got.Value(callerKey{}))
			want, _ := ctx.Deadline()
			deadline, ok := got.Deadline()
			require.True(t, ok && deadline.Equal(want))
			require.Len(t, observer.startsOf(ObserverSettle), 1)
			require.Equal(t, ObserverOutcomeOK, observer.finishesOf(ObserverSettle)[0].Outcome)
		})
	}
	t.Run("live observer ctx does not override caller cancel", func(t *testing.T) {
		live, canceled := newSettlementContextObserver(context.Background()), canceledContext()
		producer := &recordingProducer{}
		_, err := newPublishClient(t, producer, WithObserver(live)).Publisher().Publish(canceled, "orders.created.v1", "payload")
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, producer.messages)

		client, runner, _ := newSettlementOrderingRunner(t)
		client.observer = live
		var settleErr error
		settler := &stubDelivery{onAck: func(ctx context.Context) error { settleErr = ctx.Err(); return settleErr }}
		state := &deliveryState{}
		require.False(t, ackDeliveryAs(runner, canceled, driver.InboundMessage{Settle: settler}, false, state))
		require.True(t, state.attempted && !state.settled)
		require.ErrorIs(t, settleErr, context.Canceled)
	})
}

func TestSettlementWindowLifecycle(t *testing.T) {
	// Cancelling a window a settlement has captured would turn a settle about to reach the driver
	// into a failure the runner caused itself.
	t.Run("drain setup keeps installed window live", func(t *testing.T) {
		_, r, c := newSettlementOrderingRunner(t)
		fb := canceledContext()
		installed := runnerSettlementContext(r, fb)
		require.NoError(t, fetchRunnerAfterCancel(r, fb, c.Messages(), make(chan delivery, 1)))
		require.NoError(t, installed.Err())
	})
	t.Run("expired window replaced", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, r, _ := newSettlementOrderingRunner(t)
			r.client.config.Lifecycle.DrainTimeout = 30 * time.Millisecond
			fb := canceledContext()
			first := runnerSettlementContext(r, fb)
			require.NoError(t, first.Err())
			waitUntil(t, 2*time.Second, func() bool { return first.Err() != nil })
			require.ErrorIs(t, first.Err(), context.DeadlineExceeded)
			second := runnerSettlementContext(r, fb)
			require.NotSame(t, first, second)
			require.NoError(t, second.Err())
		})
	})
	// A cleanup goroutine holds the window's value and not the field, so replacing the field must
	// leave the old window running to its own deadline.
	t.Run("replacing live window drops without canceling", func(t *testing.T) {
		_, r, _ := newSettlementOrderingRunner(t)
		r.client.config.Lifecycle.DrainTimeout = time.Minute
		fin := canceledContext()
		retired := runnerSettlementContext(r, fin)
		r.beginSettlementWindow(context.Background())
		cur := runnerSettlementContext(r, fin)
		require.NotSame(t, retired, cur)
		require.NoError(t, cur.Err())
		require.NoError(t, retired.Err())
		finishRunner(r)
		require.Error(t, cur.Err())
		require.NoError(t, retired.Err())
	})
}

// A delivery counts as in flight until the driver no longer owns it, or a drain would finish early. A
// nack that the driver never accepts must still end, or a drain would never finish.
func TestAbandonedDeliveryStaysInFlightUntilItsNackIsAccepted(t *testing.T) {
	canceled := canceledContext()
	process := func(t *testing.T, r *Runner, message driver.InboundMessage) {
		processDelivery(r, canceled, acceptDelivery(r, message))
	}
	for _, tc := range []struct {
		name             string
		abandon          func(*testing.T, *Runner, driver.InboundMessage)
		failures, wanted int
	}{
		{"cancelled handler", process, 2, 3},
		{"cancelled handler and a nack that never succeeds", process, 99, 1 + settlementRetryAttempts},
		{"cancelled hand-over", func(t *testing.T, r *Runner, message driver.InboundMessage) {
			require.False(t, enqueueDelivery(r, canceled, make(chan delivery), message))
		}, 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, r, _ := newSettlementOrderingRunner(t)
				r.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(ctx context.Context, _ *Event) error { <-ctx.Done(); return ctx.Err() })}
				fail := failTimes(tc.failures, errSettleTransient)
				settler := &stubDelivery{onNack: func(ctx context.Context, _ driver.NackOptions) error {
					require.Equal(t, 1, r.inflight.Len())
					return fail(ctx)
				}}
				tc.abandon(t, r, retryBridgeMessage(t, settleEnv("abandoned"), settler))
				require.Len(t, settler.nacks(), tc.wanted)
				require.Zero(t, settler.acks())
				require.Zero(t, r.inflight.Len())
			})
		})
	}
}

func TestDiscardCallbackSettlementOrdering(t *testing.T) {
	settleErr := func(cause error) error {
		return &driver.Error{Driver: "test", Op: "ack", K: driver.KindFatal, Err: cause}
	}
	for _, tc := range []struct {
		name        string
		ackErr      error
		wantAcks    int
		wantReports int
		unconfirmed bool
	}{
		{"ack keeps failing", errSettleTransient, 1 + settlementRetryAttempts, 1, true},
		{"already settled", settleErr(driver.ErrAlreadySettled), 1, 1, false},
		{"delivery lost", settleErr(driver.ErrDeliveryLost), 1, 0, false},
	} {
		settler := func() *stubDelivery {
			return &stubDelivery{onAck: func(context.Context) error { return tc.ackErr }}
		}
		check := func(t *testing.T, r *Runner, s *stubDelivery, reports int) {
			t.Helper()
			require.Equal(t, tc.wantAcks, s.acks())
			require.Empty(t, s.nacks())
			require.Zero(t, r.inflight.Len())
			require.Equal(t, tc.wantReports, reports)
			require.False(t, r.handled.Load())
		}
		t.Run("discard, "+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, r, _ := newSettlementOrderingRunner(t)
				r.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { return Drop(errors.New("drop")) })}
				callbacks := 0
				r.subscription.OnDiscarded = func(context.Context, Discarded) { callbacks++ }
				s := settler()
				processDelivery(r, t.Context(), acceptDelivery(r, retryBridgeMessage(t, settleEnv("dr"), s)))
				synctest.Wait()
				check(t, r, s, callbacks)
			})
		})
		t.Run("poison drop, "+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, r, _ := newSettlementOrderingRunner(t)
				var reports []error
				client.options.errorHandler = func(_ context.Context, _ *Event, err error) { reports = append(reports, err) }
				s := settler()
				message := retryBridgeMessage(t, settleEnv("pd"), s)
				acceptDelivery(r, message)
				state := &deliveryState{poisonDrop: &poisonDropReport{envelope: settleEnv("pd"), headline: "message dropped", description: "too large", cause: errors.New("too large")}}
				require.False(t, ackDelivery(r, t.Context(), message, state))
				retryDeliverySettlement(r, t.Context(), message, state)
				r.inflight.Done()
				synctest.Wait()
				check(t, r, s, len(reports))
				if tc.wantReports > 0 {
					require.Equal(t, tc.unconfirmed, strings.Contains(reports[0].Error(), "not confirmed"))
				}
			})
		})
	}
	t.Run("fires once after deferred ack success", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, r, _ := newSettlementOrderingRunner(t)
			cause := errors.New("discard")
			r.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { return Drop(cause) })}
			var reports []Discarded
			r.subscription.OnDiscarded = func(_ context.Context, p Discarded) { reports = append(reports, p) }
			fail := failTimes(1, errSettleTransient)
			s := &stubDelivery{onAck: func(ctx context.Context) error {
				synctest.Wait()
				require.Empty(t, reports, "reported before the ack succeeded")
				return fail(ctx)
			}}
			processDelivery(r, t.Context(), acceptDelivery(r, retryBridgeMessage(t, settleEnv("dd"), s)))
			synctest.Wait()
			require.Equal(t, 2, s.acks())
			require.Len(t, reports, 1)
			require.Equal(t, "dd", reports[0].Envelope.ID)
			require.Equal(t, DiscardDropped, reports[0].Reason)
			require.ErrorIs(t, reports[0].Err, cause)
		})
	})
}

// A handled delivery restores the runner's repair budget. Publishing a copy is not useful work and
// must not restore it. The first ack fails in the deferred cases, and only another ack may follow.
func TestOnlyAHandledDeliveryCountsAsHandled(t *testing.T) {
	for _, tc := range []struct {
		name        string
		settle      func(*Runner, driver.InboundMessage, Envelope, *deliveryState) bool
		wantHandled bool
	}{
		{"dead-letter", func(r *Runner, m driver.InboundMessage, e Envelope, s *deliveryState) bool {
			return deadLetterAndSettle(r, context.Background(), m, e, ReasonTerminal, errors.New("b"), s)
		}, false},
		{"retry", func(r *Runner, m driver.InboundMessage, e Envelope, s *deliveryState) bool {
			return retryAndSettle(r, context.Background(), m, e, errors.New("t"), s)
		}, false},
		{"handled", func(r *Runner, m driver.InboundMessage, _ Envelope, s *deliveryState) bool {
			return ackDelivery(r, context.Background(), m, s)
		}, true},
	} {
		for _, deferred := range []bool{false, true} {
			name := tc.name
			if deferred {
				name += ", deferred ack"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					producer := &dispatchProducer{}
					client, r := newRetryBridgeRunner(t, producer, "orders.created")
					defer func() { _ = client.Close(context.Background()) }()
					settler, wantAcks := &stubDelivery{}, 1
					if deferred {
						settler.onAck, wantAcks = failTimes(1, errSettleTransient), 2
					}
					message, state := retryBridgeMessage(t, settleEnv("dh"), settler), &deliveryState{}
					require.Equal(t, !deferred, tc.settle(r, message, settleEnv("dh"), state))
					if deferred {
						require.False(t, r.handled.Load())
						retryDeliverySettlement(r, context.Background(), message, state)
					}
					require.True(t, state.settled)
					require.Equal(t, tc.wantHandled, r.handled.Load())
					require.Equal(t, wantAcks, settler.acks())
					require.Empty(t, settler.nacks())
					require.Equal(t, tc.wantHandled, len(producer.messages) == 0)
				})
			})
		}
	}
}

// The destination a message came from decides the priority of its copy, whatever its header says.
func TestRetryAndSettleUsesConsumingDestinationPriority(t *testing.T) {
	high := []Priority{PriorityHigh}
	for _, tc := range []struct {
		name       string
		priorities []Priority
		eventType  string
		external   bool     // the message is from a destination the subscription did not declare
		header     Priority // no header when 0
		want       string
	}{
		{"omitted priority", high, "orders.created.v1", false, 0, "brokerkit.test.orders.created.orders.high.retry.1"},
		{"spoofed priority not subscribed to", high, "orders.created.v1", false, PriorityLow, "brokerkit.test.orders.created.orders.high.retry.1"},
		{"spoofed priority of another lane", []Priority{PriorityHigh, PriorityLow}, "orders.created.v1", false, PriorityLow, "brokerkit.test.orders.created.orders.high.retry.1"},
		{"undeclared destination falls back to the header", high, "other.event.v1", true, PriorityLow, "brokerkit.test.other.event.orders.low.retry.1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			producer := &dispatchProducer{}
			client, runner := newPublishFanoutRunner(t, producer, "orders.created")
			t.Cleanup(func() { _ = client.Close(context.Background()) })
			runner.subscription.Priorities = tc.priorities
			env := Envelope{SpecVersion: "1.0", ID: "prio-test", Source: client.source, Type: tc.eventType, Priority: tc.header, Attempt: 1}
			headers, err := env.EncodeHeaders(CoreMaxHeaderBytes)
			require.NoError(t, err)
			if tc.header == 0 {
				delete(headers, wire.Priority)
				env.Priority = PriorityMedium // what a missing header decodes to
			}
			destination := consumeDestination(client.effective, client.source, "orders.created", PriorityHigh, "orders")
			if tc.external {
				destination = "external.unbound.queue"
			}
			message := driver.InboundMessage{Destination: destination, Headers: headerSlice(headers), Body: []byte("{}"), Settle: &stubDelivery{}}
			require.True(t, retryAndSettle(runner, context.Background(), message, env, errors.New("boom"), &deliveryState{headerMaxBytes: CoreMaxHeaderBytes}))
			require.Len(t, producer.messages, 1)
			require.Equal(t, tc.want, producer.messages[0].Destination)
			decoded, err := DecodeHeaders(inboundHeaders(producer.messages[0].Headers))
			require.NoError(t, err)
			require.Contains(t, tc.want, "."+decoded.Priority.String()+".")
		})
	}
}
