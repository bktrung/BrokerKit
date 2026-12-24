package brokerkit

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/wire"
)

// scriptedNackSettler fails a nack before recording it, so the driver still owns the delivery.
type scriptedNackSettler struct {
	mu          sync.Mutex
	failFirst   int
	nackCalls   int
	ackCalls    int
	outstanding bool
	onAck       func()
	onNack      func()
}

func (s *scriptedNackSettler) Ack(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ackCalls++
	if s.onAck != nil {
		s.onAck()
	}
	return nil
}

func (s *scriptedNackSettler) Nack(context.Context, driver.NackOptions) error {
	s.mu.Lock()
	s.nackCalls++
	hook := s.onNack
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nackCalls <= s.failFirst {
		s.outstanding = true
		return &driver.Error{Driver: "test", Op: "nack", K: driver.KindTransient, Err: errors.New("transient nack")}
	}
	s.outstanding = false
	return nil
}

func (s *scriptedNackSettler) state() (nacks, acks int, outstanding bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nackCalls, s.ackCalls, s.outstanding
}

type contextCheckingSettler struct {
	scriptedNackSettler
	ctx     context.Context
	options driver.NackOptions
}

func (s *contextCheckingSettler) Ack(ctx context.Context) error {
	s.ctx = ctx
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.scriptedNackSettler.Ack(ctx)
}

func (s *contextCheckingSettler) Nack(ctx context.Context, opt driver.NackOptions) error {
	s.ctx, s.options = ctx, opt
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.scriptedNackSettler.Nack(ctx, opt)
}

// ackRetrySettler fails its first Ack and every Nack, so only a retry in kind settles the delivery.
type ackRetrySettler struct {
	mu        sync.Mutex
	ackCalls  int
	nackCalls int
	acked     bool
}

func (s *ackRetrySettler) Ack(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ackCalls++
	if s.ackCalls == 1 {
		return &driver.Error{Driver: "test", Op: "ack", K: driver.KindTransient, Err: errors.New("transient ack")}
	}
	s.acked = true
	return nil
}

func (s *ackRetrySettler) Nack(context.Context, driver.NackOptions) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nackCalls++
	return &driver.Error{Driver: "test", Op: "nack", K: driver.KindTransient, Err: errors.New("transient nack")}
}

type discardAckSettler struct {
	scriptedNackSettler
	failAcks int
	ackErr   error // what a failing ack returns; a transient error when nil
}

func (s *discardAckSettler) Ack(context.Context) error {
	s.mu.Lock()
	s.ackCalls++
	call, hook := s.ackCalls, s.onAck
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if call <= s.failAcks {
		s.outstanding = true
		if s.ackErr != nil {
			return s.ackErr
		}
		return &driver.Error{Driver: "test", Op: "ack", K: driver.KindTransient, Err: errors.New("transient ack")}
	}
	s.outstanding = false
	return nil
}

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

func TestObserverSettleContextIsolation(t *testing.T) {
	type callerKey struct{}
	for _, op := range []SettleOperation{SettleAck, SettleNack} {
		t.Run("canceled observer ctx does not control "+string(op), func(t *testing.T) {
			client, runner, _ := newSettlementOrderingRunner(t)
			canceled, cancel := context.WithCancel(context.Background())
			cancel()
			obs := newSettlementContextObserver(canceled)
			client.observer = obs
			ctx, cancelCaller := context.WithTimeout(context.WithValue(t.Context(), callerKey{}, "caller"), time.Minute)
			defer cancelCaller()
			s := &contextCheckingSettler{}
			state, opt := &deliveryState{}, driver.NackOptions{Requeue: true}
			if op == SettleAck {
				require.True(t, ackDeliveryAs(runner, ctx, driver.InboundMessage{Destination: "orders.in", Settle: s}, false, state))
			} else {
				require.NoError(t, nackDelivery(runner, ctx, driver.InboundMessage{Destination: "orders.in", Settle: s}, opt, state))
			}
			require.True(t, state.attempted && state.settled)
			nacks, acks, _ := s.state()
			if op == SettleAck {
				require.Equal(t, [2]int{0, 1}, [2]int{nacks, acks})
			} else {
				require.Equal(t, [2]int{1, 0}, [2]int{nacks, acks})
				require.Equal(t, opt, s.options)
			}
			dl, _ := ctx.Deadline()
			gotDL, ok := s.ctx.Deadline()
			require.True(t, s.ctx.Err() == nil && s.ctx.Value(callerKey{}) == "caller" && ok && gotDL.Equal(dl))
			require.Len(t, obs.startsOf(ObserverSettle), 1)
			require.Equal(t, ObserverOutcomeOK, obs.finishesOf(ObserverSettle)[0].Outcome)
		})
	}
	t.Run("live observer ctx does not override caller cancel", func(t *testing.T) {
		p := &recordingProducer{}
		client := newPublishClient(t, p, WithObserver(newSettlementContextObserver(context.Background())))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := client.Publisher().Publish(ctx, "orders.created.v1", "payload")
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, p.messages)

		c2, r2, _ := newSettlementOrderingRunner(t)
		c2.observer = newSettlementContextObserver(context.Background())
		s, state := &contextCheckingSettler{}, &deliveryState{}
		require.False(t, ackDeliveryAs(r2, ctx, driver.InboundMessage{Settle: s}, false, state))
		require.True(t, state.attempted && !state.settled)
		require.ErrorIs(t, s.ctx.Err(), context.Canceled)
		_, acks, _ := s.state()
		require.Zero(t, acks)
	})
}

// TestRetriedDeliveryDoesNotCountAsHandled matters because a handled delivery restores the runner's
// repair budget. Publishing a retry copy is not useful work and must not restore it.
func TestRetriedDeliveryDoesNotCountAsHandled(t *testing.T) {
	for _, tc := range []struct {
		name        string
		handlerErr  error
		wantPub     int
		wantHandled int
	}{
		{"retried", errors.New("handler failed"), 1, 0},
		{"handled", nil, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &dispatchProducer{}
			client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: p}}))
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close(context.Background()) })
			runner := &Runner{
				client: client,
				subscription: Subscription{
					Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh},
					Retry: RetryConfig{MaxAttempts: 2, InitialInterval: time.Second}, HandlerTimeout: time.Second,
					Handlers: map[string]Handler{"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { return tc.handlerErr })},
				},
			}
			s := &dispatchSettler{}
			processDelivery(runner, context.Background(), acceptDelivery(runner, retryBridgeMessage(t, settleEnv(tc.name), s)))
			require.Len(t, p.messages, tc.wantPub)
			if tc.wantPub == 1 {
				require.Contains(t, p.messages[0].Destination, "."+retryDestinationSegment+".")
			}
			require.True(t, s.acked && !s.nacked)
			require.Equal(t, tc.wantHandled == 1, runner.handled.Load())
		})
	}
}

func TestSettlementWindowLifecycle(t *testing.T) {
	// Cancelling a window a settlement has captured would turn a settle about to reach the driver
	// into a failure the runner caused itself.
	t.Run("drain setup keeps installed window live", func(t *testing.T) {
		_, r, c := newSettlementOrderingRunner(t)
		fb, cancel := context.WithCancel(context.Background())
		cancel()
		installed := runnerSettlementContext(r, fb)
		require.NoError(t, fetchRunnerAfterCancel(r, fb, c.Messages(), make(chan delivery, 1)))
		require.NoError(t, installed.Err())
	})
	t.Run("expired window replaced", func(t *testing.T) {
		_, r, _ := newSettlementOrderingRunner(t)
		r.client.config.Lifecycle.DrainTimeout = 30 * time.Millisecond
		fb, cancel := context.WithCancel(context.Background())
		cancel()
		first := runnerSettlementContext(r, fb)
		require.NoError(t, first.Err())
		waitUntil(t, 2*time.Second, func() bool { return first.Err() != nil })
		require.ErrorIs(t, first.Err(), context.DeadlineExceeded)
		second := runnerSettlementContext(r, fb)
		require.NotSame(t, first, second)
		require.NoError(t, second.Err())
	})
	// A cleanup goroutine holds the window's value and not the field, so replacing the field must
	// leave the old window running to its own deadline.
	t.Run("replacing live window drops without canceling", func(t *testing.T) {
		_, r, _ := newSettlementOrderingRunner(t)
		r.client.config.Lifecycle.DrainTimeout = time.Minute
		fin, cancel := context.WithCancel(context.Background())
		cancel()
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
	// A runner that was healthy for longer than DrainTimeout must still drain on a live window.
	t.Run("drain window computed at drain start", func(t *testing.T) {
		_, r, _ := newSettlementOrderingRunner(t)
		r.client.config.Lifecycle.DrainTimeout = 30 * time.Millisecond
		time.Sleep(50 * time.Millisecond)
		r.beginSettlementWindow(context.Background())
		w := runnerSettlementContext(r, context.Background())
		require.NoError(t, w.Err())
		_, ok := w.Deadline()
		require.True(t, ok)
	})
	t.Run("generation start leaves drain window alone", func(t *testing.T) {
		_, r, _ := newSettlementOrderingRunner(t)
		captured := t.Context()
		r.beginSettlementWindow(captured)
		w := runnerSettlementContext(r, captured)
		require.Same(t, w, runnerSettlementContext(r, captured))
		require.NoError(t, w.Err())
		finishRunner(r)
		require.NoError(t, captured.Err())
	})
}

func TestCleanupSettlementAccounting(t *testing.T) {
	// The in-flight count may reach zero only once the driver no longer owns the delivery.
	// Otherwise a drain finishes early.
	t.Run("retries unsettled nack and keeps inflight until settled", func(t *testing.T) {
		_, r, _ := newSettlementOrderingRunner(t)
		var lenDuring int
		var waitErr error
		s := &scriptedNackSettler{failFirst: 2}
		s.onNack = func() {
			s.mu.Lock()
			first := s.nackCalls == 1
			s.mu.Unlock()
			if first {
				lenDuring = r.inflight.Len()
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				waitErr = r.inflight.WaitZero(ctx)
			}
		}
		r.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(ctx context.Context, _ *Event) error { <-ctx.Done(); return ctx.Err() })}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		processDelivery(r, ctx, acceptDelivery(r, retryBridgeMessage(t, settleEnv("u"), s)))
		nacks, acks, out := s.state()
		require.Zero(t, acks)
		require.GreaterOrEqual(t, nacks, 3)
		require.False(t, out)
		require.Equal(t, 1, lenDuring)
		require.ErrorIs(t, waitErr, context.Canceled)
		require.Zero(t, r.inflight.Len())
		require.NoError(t, r.inflight.WaitZero(context.Background()))
	})
	// The driver never accepts this nack, and a drain must still terminate.
	t.Run("removes delivery only when budget exhausts", func(t *testing.T) {
		_, r, _ := newSettlementOrderingRunner(t)
		s := &scriptedNackSettler{failFirst: 99}
		var lens []int
		s.onNack = func() { lens = append(lens, r.inflight.Len()) }
		r.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(ctx context.Context, _ *Event) error { <-ctx.Done(); return ctx.Err() })}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		processDelivery(r, ctx, acceptDelivery(r, retryBridgeMessage(t, settleEnv("b"), s)))
		nacks, _, out := s.state()
		require.Equal(t, 1+settlementRetryAttempts, nacks)
		require.True(t, out)
		require.Len(t, lens, 1+settlementRetryAttempts)
		for _, l := range lens {
			require.Equal(t, 1, l)
		}
		require.Zero(t, r.inflight.Len())
	})
	// A delivery whose hand-over was cancelled gets the same bounded cleanup.
	t.Run("cancel path requeues until settled", func(t *testing.T) {
		_, r, _ := newSettlementOrderingRunner(t)
		s := &scriptedNackSettler{failFirst: 1}
		var lens []int
		s.onNack = func() { lens = append(lens, r.inflight.Len()) }
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		require.False(t, enqueueDelivery(r, ctx, make(chan delivery), retryBridgeMessage(t, settleEnv("c"), s)))
		nacks, acks, out := s.state()
		require.Equal(t, [2]int{2, 0}, [2]int{nacks, acks})
		require.False(t, out)
		require.Equal(t, []int{1, 1}, lens)
		require.Zero(t, r.inflight.Len())
	})
	t.Run("retries failed ack in kind", func(t *testing.T) {
		_, r, _ := newSettlementOrderingRunner(t)
		s := &ackRetrySettler{}
		state := &deliveryState{attempted: true, operation: settlementOperationAck}
		retryDeliverySettlement(r, context.Background(), retryBridgeMessage(t, settleEnv("a"), s), state)
		require.True(t, s.acked && state.settled)
	})
}

func TestDiscardCallbackSettlementOrdering(t *testing.T) {
	lost := &driver.Error{Driver: "test", Op: "ack", K: driver.KindFatal, Err: driver.ErrDeliveryLost}
	already := &driver.Error{Driver: "test", Op: "ack", K: driver.KindFatal, Err: driver.ErrAlreadySettled}
	for _, tc := range []struct {
		name        string
		ackErr      error // nil fails every attempt with a transient error
		wantAcks    int
		wantReports int
		unconfirmed bool
	}{
		{"ack keeps failing", nil, 1 + settlementRetryAttempts, 1, true},
		{"already settled", already, 1, 1, false},
		{"delivery lost", lost, 1, 0, false},
	} {
		settler := func() *discardAckSettler {
			return &discardAckSettler{failAcks: 1 + settlementRetryAttempts, ackErr: tc.ackErr}
		}
		check := func(t *testing.T, r *Runner, s *discardAckSettler, reports int) {
			t.Helper()
			nacks, acks, _ := s.state()
			require.Equal(t, tc.wantAcks, acks)
			require.Zero(t, nacks)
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
			started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			s := &discardAckSettler{failAcks: 1}
			s.onAck = func() {
				if _, acks, _ := s.state(); acks == 2 {
					close(started)
					<-release
				}
			}
			env := settleEnv("dd")
			msg := retryBridgeMessage(t, env, s)
			go func() {
				defer close(done)
				processDelivery(r, t.Context(), acceptDelivery(r, msg))
			}()
			<-started
			synctest.Wait()
			before := len(reports)
			close(release)
			<-done
			synctest.Wait()
			require.Zero(t, before)
			require.Len(t, reports, 1)
			require.Equal(t, env.ID, reports[0].Envelope.ID)
			require.Equal(t, DiscardDropped, reports[0].Reason)
			require.ErrorIs(t, reports[0].Err, cause)
		})
	})
}

func TestDeferredAckRetryPreservesHandledFlag(t *testing.T) {
	for _, tc := range []struct {
		name        string
		run         func(*Runner, driver.InboundMessage, Envelope, *deliveryState) bool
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
		t.Run(tc.name, func(t *testing.T) {
			client, r := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created")
			defer func() { _ = client.Close(context.Background()) }()
			env := settleEnv("dh")
			msg := retryBridgeMessage(t, env, &ackRetrySettler{})
			state := &deliveryState{}
			require.False(t, tc.run(r, msg, env, state))
			require.Equal(t, tc.wantHandled, state.handled)
			retryDeliverySettlement(r, context.Background(), msg, state)
			require.True(t, state.settled)
			require.Equal(t, tc.wantHandled, r.handled.Load())
		})
	}
}

func TestRetryAndSettleUsesConsumingDestinationPriority(t *testing.T) {
	newRunner := func(t *testing.T, priorities []Priority) (*Client, *Runner, *dispatchProducer) {
		t.Helper()
		prod := &dispatchProducer{}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&publishFanoutDriver{conn: &dispatchConn{producer: prod}}))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		return client, &Runner{
			client: client,
			subscription: Subscription{
				Name:           "orders",
				Topics:         []string{"orders.created"},
				Priorities:     priorities,
				Retry:          RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}},
				HandlerTimeout: time.Second,
			},
		}, prod
	}

	for _, tc := range []struct {
		name         string
		priorities   []Priority
		deliveryPrio Priority
		headerPrio   Priority
		omitHeader   bool
		wantPrio     Priority
	}{
		{"high-only omitted priority retries to high", []Priority{PriorityHigh}, PriorityHigh, 0, true, PriorityHigh},
		{"high-only spoofed low retries to high", []Priority{PriorityHigh}, PriorityHigh, PriorityLow, false, PriorityHigh},
		{"multi-priority spoofed low on high lane retries to high", []Priority{PriorityHigh, PriorityLow}, PriorityHigh, PriorityLow, false, PriorityHigh},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, runner, prod := newRunner(t, tc.priorities)
			env := Envelope{SpecVersion: "1.0", ID: "prio-test", Source: client.source, Type: "orders.created.v1", Priority: tc.headerPrio, Attempt: 1}
			headers, err := env.EncodeHeaders(CoreMaxHeaderBytes)
			require.NoError(t, err)
			if tc.omitHeader {
				delete(headers, wire.Priority)
				env.Priority = PriorityMedium
			}
			dest := consumeDestination(client.effective, client.source, "orders.created", tc.deliveryPrio, "orders")
			msg := driver.InboundMessage{Destination: dest, Headers: headerSlice(headers), Body: []byte("{}"), Settle: &dispatchSettler{}}
			require.True(t, retryAndSettle(runner, context.Background(), msg, env, errors.New("boom"), &deliveryState{headerMaxBytes: CoreMaxHeaderBytes}))

			prod.mu.Lock()
			require.Len(t, prod.messages, 1)
			published := prod.messages[0]
			prod.mu.Unlock()
			require.Equal(t, retryDestinationFor(client.source, "orders.created", tc.wantPrio, 1, "orders"), published.Destination)
			decoded, err := DecodeHeaders(inboundHeaders(published.Headers))
			require.NoError(t, err)
			require.Equal(t, tc.wantPrio, decoded.Priority)
		})
	}

	t.Run("undeclared destination falls back to envelope priority", func(t *testing.T) {
		client, runner, prod := newRunner(t, []Priority{PriorityHigh})
		env := Envelope{SpecVersion: "1.0", ID: "undeclared", Source: client.source, Type: "other.event.v1", Priority: PriorityLow, Attempt: 1}
		msg := driver.InboundMessage{Destination: "external.unbound.queue", Body: []byte("{}"), Settle: &dispatchSettler{}}
		require.True(t, retryAndSettle(runner, context.Background(), msg, env, errors.New("boom"), &deliveryState{headerMaxBytes: CoreMaxHeaderBytes}))
		prod.mu.Lock()
		require.Len(t, prod.messages, 1)
		gotDest := prod.messages[0].Destination
		prod.mu.Unlock()
		require.Equal(t, retryDestinationFor(client.source, "other.event", PriorityLow, 1, "orders"), gotDest)
	})
}
