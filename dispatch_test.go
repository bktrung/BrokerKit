package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/sched"
)

// TestPendingDeliveryKeepsItsChannelEnqueueStamp pins that the promotion budget starts when a
// delivery leaves the fetch channel. One delivery is dispatched, three fill the lane and the fifth
// waits in the pending slot, so its reported wait must include that time. The pending delivery
// names a type no lane feeds: its fallback warning is logged after the stamp and shows when the
// clock can move.
func TestPendingDeliveryKeepsItsChannelEnqueueStamp(t *testing.T) {
	const holdDuration, handlerAdvance, deliveries = 30 * time.Minute, 20 * time.Second, 5
	start := time.Unix(0, 0)
	fake := clock.NewFake(start)
	rec := &stubObserver{}
	var output logSink
	client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created",
		WithObserver(rec), withClock(fake), WithLogger(slog.New(slog.NewTextHandler(&output, nil))))
	defer func() { _ = client.Close(context.Background()) }()
	runner.subscription.Concurrency, runner.subscription.Prefetch, runner.subscription.HandlerTimeout = 1, 1, time.Hour
	runner.subscription.Retry = RetryConfig{MaxAttempts: 1}
	runner.subscription.Fairness = FairnessConfig{Weights: map[Priority]int{PriorityHigh: 1}, Budgets: map[Priority]time.Duration{PriorityHigh: time.Second}, PrefetchFactor: 1}
	held := make(chan struct{})
	var first atomic.Bool
	handler := HandlerFunc(func(ctx context.Context, _ *Event) error {
		if first.CompareAndSwap(false, true) {
			if err := fake.SleepWithRegistration(ctx, holdDuration, func() { close(held) }); err != nil {
				return err
			}
		}
		fake.Advance(handlerAdvance)
		return nil
	})
	runner.subscription.Handlers = map[string]Handler{"orders.created": handler, "payments.charged": handler}
	msgs := make([]driver.InboundMessage, 0, deliveries)
	for i := range deliveries {
		et := "orders.created"
		if i == deliveries-1 {
			et = "payments.charged"
		}
		msgs = append(msgs, retryBridgeMessage(t, Envelope{SpecVersion: "1.0", ID: fmt.Sprintf("evt-stamp-%d", i), Source: "/test/orders", Type: et, Priority: PriorityHigh, Attempt: 1}, &dispatchSettler{}))
	}
	ch := make(chan delivery)
	go func() {
		for _, m := range msgs {
			ch <- acceptDelivery(runner, m)
		}
		close(ch)
	}()
	done := make(chan error, 1)
	go func() { done <- runDispatchPipeline(runner, context.Background(), ch, runner.subscription.Prefetch) }()
	select {
	case <-held:
	case err := <-done:
		t.Fatalf("pipeline exited early: %v", err)
	case <-time.After(time.Second):
		t.Fatal("handler did not hold worker")
	}
	waitUntil(t, time.Second, func() bool {
		select {
		case err := <-done:
			t.Fatalf("pipeline exited before pending delivery: %v", err)
		default:
		}
		return strings.Contains(output.String(), "routing to fallback lane")
	})
	fake.Advance(holdDuration)
	require.NoError(t, waitCh(t, done, time.Second, "pipeline"))
	promotions := promotionPoints(rec)
	require.NotEmpty(t, promotions)
	for i, p := range promotions {
		require.Equal(t, p.At.Sub(start), p.LaneWait, "promotion %d", i)
	}
}

func TestDispatchDecodeAndOversizeDeadLetter(t *testing.T) {
	t.Run("oversize body", func(t *testing.T) {
		p := &dispatchProducer{}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: p}}))
		require.NoError(t, err)
		defer func() { _ = client.Close(context.Background()) }()
		client.config.Codec.MaxBodyBytes = 3
		handled := false
		runner := &Runner{client: client, subscription: Subscription{Name: "orders", HandlerTimeout: time.Second, Handlers: map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error { handled = true; return nil })}}}
		headers, err := (Envelope{SpecVersion: "1.0", ID: "evt-1", Source: "/test/orders", Type: "orders.created", Attempt: 1}).EncodeHeaders(CoreMaxHeaderBytes)
		require.NoError(t, err)
		s := &dispatchSettler{}
		require.True(t, dispatchMessage(runner, context.Background(), driver.InboundMessage{Destination: "brokerkit.test.orders.created.medium", Headers: headerSlice(headers), Body: []byte("oversize"), Settle: s}, &Envelope{}, new(bool), &deliveryState{}))
		require.False(t, handled)
		require.True(t, s.acked)
		require.Len(t, p.messages, 1)
		require.Equal(t, ReasonDecode.String(), headerValue(p.messages[0].Headers, "brokerkitdeathreason"))
	})
	t.Run("malformed headers", func(t *testing.T) {
		p := &dispatchProducer{}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: p}}))
		require.NoError(t, err)
		defer func() { _ = client.Close(context.Background()) }()
		handled := false
		runner := &Runner{client: client, subscription: Subscription{Name: "orders", HandlerTimeout: time.Second, Handlers: map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error { handled = true; return nil })}}}
		s := &dispatchSettler{}
		msg := driver.InboundMessage{Destination: "brokerkit.test.orders.created.medium", Headers: headerSlice(map[string]string{"specversion": "1.0", "source": "/test/orders", "type": "orders.created"}), Body: []byte(`{"id":"evt-1"}`), Settle: s}
		require.True(t, dispatchMessage(runner, context.Background(), msg, &Envelope{}, new(bool), &deliveryState{}))
		require.False(t, handled)
		require.True(t, s.acked)
		require.Len(t, p.messages, 1)
		require.Equal(t, ReasonDecode.String(), headerValue(p.messages[0].Headers, "brokerkitdeathreason"))
	})
	t.Run("settles with and without delivery count", func(t *testing.T) {
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}}}))
		require.NoError(t, err)
		defer func() { _ = client.Close(context.Background()) }()
		runner := &Runner{client: client, subscription: Subscription{Name: "orders", Topics: []string{"orders.created", "payments.created"}, Priorities: []Priority{PriorityHigh, PriorityMedium}, Handlers: map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error { return nil })}}}
		headers, err := (Envelope{SpecVersion: "1.0", ID: "evt-s", Source: "/test/orders", Type: "orders.created", Priority: PriorityHigh, Attempt: 5}).EncodeHeaders(CoreMaxHeaderBytes)
		require.NoError(t, err)
		for _, dc := range []int{1, -1} {
			s := &dispatchSettler{}
			require.True(t, dispatchMessage(runner, context.Background(), driver.InboundMessage{Destination: "brokerkit.test.orders.created.medium", Headers: headerSlice(headers), Body: []byte(`{}`), DeliveryCount: dc, Settle: s}, &Envelope{}, new(bool), &deliveryState{}))
			require.True(t, s.acked)
		}
	})
}

func TestTerminalNotificationsCannotBlockSettlement(t *testing.T) {
	for _, kind := range []string{"dead-letter", "discarded"} {
		t.Run(kind, func(t *testing.T) {
			entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var once sync.Once
			rel := func() { once.Do(func() { close(release) }) }
			t.Cleanup(rel)
			cb := func(context.Context) { close(entered); <-release; close(finished) }
			client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}}}))
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close(context.Background()) })
			runner := &Runner{client: client, subscription: Subscription{Name: "orders"}}
			result := make(chan bool, 1)
			if kind == "dead-letter" {
				runner.subscription.OnDeadLetter = func(ctx context.Context, _ DeadLettered) { cb(ctx) }
				go func() {
					result <- deadLetterAndSettle(runner, context.Background(), driver.InboundMessage{Destination: "orders", Settle: &dispatchSettler{}}, Envelope{SpecVersion: "1.0", ID: "b", Source: "/test/orders", Type: "orders.created", Attempt: 1}, ReasonTerminal, errors.New("bad"), &deliveryState{})
				}()
			} else {
				runner.subscription.OnDiscarded = func(ctx context.Context, _ Discarded) { cb(ctx) }
				headers, err := (Envelope{SpecVersion: "1.0", ID: "d", Source: "/test/orders", Type: "orders.unmatched", Attempt: 1}).EncodeHeaders(CoreMaxHeaderBytes)
				require.NoError(t, err)
				go func() {
					result <- dispatchMessage(runner, context.Background(), driver.InboundMessage{Destination: "orders", Headers: headerSlice(headers), Body: []byte(`{}`), Settle: &dispatchSettler{}}, &Envelope{}, new(bool), &deliveryState{})
				}()
			}
			waitSignal(t, entered, time.Second, "callback start")
			require.True(t, waitCh(t, result, time.Second, "settlement"))
			require.Empty(t, finished)
			rel()
			waitSignal(t, finished, time.Second, "callback finish")
		})
	}
}

func TestInvokeHandlerStuckAndCancelled(t *testing.T) {
	t.Run("non-cooperative handler stuck", func(t *testing.T) {
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}))
		require.NoError(t, err)
		defer func() { _ = client.Close(context.Background()) }()
		release := make(chan struct{})
		res := invokeHandler(&Runner{client: client, subscription: Subscription{Name: "orders", HandlerTimeout: 10 * time.Millisecond}}, context.Background(), HandlerFunc(func(context.Context, *Event) error { <-release; return nil }), &Event{}, "", 0)
		close(release)
		require.True(t, res.stuck)
	})
	t.Run("cancelled parent returns stuck without running", func(t *testing.T) {
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		handled := false
		runner := &Runner{client: client, subscription: Subscription{Name: "orders", HandlerTimeout: time.Second}}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		res := invokeHandler(runner, ctx, HandlerFunc(func(ctx context.Context, _ *Event) error { handled = true; return ctx.Err() }), &Event{}, "", 0)
		runner.asyncGroup.Wait()
		require.True(t, res.stuck)
		require.False(t, handled)
	})
	t.Run("sequential stuck thresholds", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(0, 0))
		var output logSink
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}), withClock(fake), WithLogger(slog.New(slog.NewTextHandler(&output, nil))))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		const timeout = 10 * time.Millisecond
		release, exited := make(chan struct{}), make(chan struct{})
		var once sync.Once
		rel := func() { once.Do(func() { close(release) }) }
		t.Cleanup(func() { rel(); waitSignal(t, exited, time.Second, "handler exit") })
		result := make(chan handlerResult, 1)
		go func() {
			result <- invokeHandler(&Runner{client: client, subscription: Subscription{Name: "orders", HandlerTimeout: timeout}}, context.Background(), HandlerFunc(func(context.Context, *Event) error { defer close(exited); <-release; return nil }), &Event{}, "", 0)
		}()
		fake.BlockUntil(1)
		require.Empty(t, result)
		fake.Advance(2 * timeout)
		fake.BlockUntil(1)
		require.Equal(t, 1, strings.Count(output.String(), "brokerkit stuck worker"))
		require.Empty(t, result)
		fake.Advance(2 * timeout)
		require.True(t, waitCh(t, result, time.Second, "stuck result").stuck)
		require.Equal(t, 1, strings.Count(output.String(), "brokerkit worker exceeded stuck threshold"))
		rel()
		<-exited
	})
}

func TestDispatchRunnerAndAttemptCap(t *testing.T) {
	t.Run("producer attempt cap creates no retry.0", func(t *testing.T) {
		p := &dispatchProducer{}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: p}}))
		require.NoError(t, err)
		defer func() { _ = client.Close(context.Background()) }()
		runner := &Runner{client: client, subscription: Subscription{Name: "orders", Retry: RetryConfig{MaxAttempts: 1}}}
		require.True(t, retryAndSettle(runner, context.Background(), driver.InboundMessage{Destination: "orders", Settle: &dispatchSettler{}}, Envelope{SpecVersion: "1.0", ID: "cap", Source: "/test/orders", Type: "orders.created", Attempt: 1, MaxAttempts: 3}, errors.New("tmp"), &deliveryState{}))
		require.Len(t, p.messages, 1)
		require.Contains(t, p.messages[0].Destination, ".dlq.")
		require.NotContains(t, p.messages[0].Destination, ".retry.0")
	})
	t.Run("Run rejected while client closing", func(t *testing.T) {
		conn := &dispatchConn{producer: &dispatchProducer{}, consumer: newDispatchConsumer(), closeStarted: make(chan struct{}), closeRelease: make(chan struct{})}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: conn}))
		require.NoError(t, err)
		runner := &Runner{client: client, subscription: Subscription{Name: "orders", Topics: []string{"orders.created"}, Concurrency: 1, Prefetch: 1, Priorities: []Priority{PriorityMedium}, Retry: RetryConfig{MaxAttempts: 1}, HandlerTimeout: time.Second}}
		client.mu.Lock()
		client.runners[runner] = struct{}{}
		client.mu.Unlock()
		closeDone := make(chan error, 1)
		go func() { closeDone <- client.Close(context.Background()) }()
		waitSignal(t, conn.closeStarted, time.Second, "Close entered")
		close(conn.closeRelease)
		require.ErrorContains(t, runner.Run(context.Background()), "closing")
		require.NoError(t, waitCh(t, closeDone, time.Second, "Close"))
	})
	t.Run("dispatches handler and drains", func(t *testing.T) {
		consumer := newDispatchConsumer()
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}, consumer: consumer, admin: &dispatchAdmin{}}}))
		require.NoError(t, err)
		defer func() { _ = client.Close(context.Background()) }()
		settled := make(chan struct{})
		headers, err := (Envelope{SpecVersion: "1.0", ID: "evt-3", Source: "/test/orders", Type: "orders.created", Attempt: 1}).EncodeHeaders(CoreMaxHeaderBytes)
		require.NoError(t, err)
		consumer.messages <- driver.InboundMessage{Destination: "brokerkit.test.orders.created.medium", Headers: headerSlice(headers), Body: []byte(`{}`), Settle: &dispatchSettler{onSettle: func() { close(settled) }}}
		runner := &Runner{client: client, subscription: Subscription{Name: "orders", Topics: []string{"orders.created"}, Concurrency: 1, Prefetch: 1, Priorities: []Priority{PriorityMedium}, Retry: RetryConfig{MaxAttempts: 1}, HandlerTimeout: time.Second, Handlers: map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error { return nil })}}}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- runner.Run(ctx) }()
		waitSignal(t, settled, time.Second, "settlement")
		cancel()
		require.NoError(t, waitCh(t, done, time.Second, "Run"))
	})
	t.Run("deadline retried and panic dead-lettered", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			handler HandlerFunc
			wantSub string
			reason  string
		}{
			{"deadline", func(context.Context, *Event) error { return context.DeadlineExceeded }, "." + retryDestinationSegment + ".", ""},
			{"panic", func(context.Context, *Event) error { panic("boom") }, ".dlq.", ReasonPanic.String()},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p := &dispatchProducer{}
				client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: p}}))
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close(context.Background()) })
				runner := &Runner{client: client, subscription: Subscription{Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}, Retry: RetryConfig{MaxAttempts: 2, InitialInterval: time.Second}, HandlerTimeout: time.Second, Handlers: map[string]Handler{"orders.created.v1": tc.handler}}}
				s := &dispatchSettler{}
				processDelivery(runner, context.Background(), acceptDelivery(runner, retryBridgeMessage(t, Envelope{SpecVersion: "1.0", ID: tc.name, Source: "/test/orders", Type: "orders.created.v1", Priority: PriorityHigh, Attempt: 1}, s)))
				require.Len(t, p.messages, 1)
				require.Contains(t, p.messages[0].Destination, tc.wantSub)
				if tc.reason != "" {
					require.Equal(t, tc.reason, headerValue(p.messages[0].Headers, "brokerkitdeathreason"))
				}
				require.True(t, s.acked && !s.nacked)
			})
		}
	})
}

func headerValue(headers []driver.Header, key string) string {
	for _, h := range headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

type dispatchDriver struct{ conn *dispatchConn }

func (*dispatchDriver) Name() string { return "inmem" }

func (*dispatchDriver) Capabilities() driver.Capabilities { return driver.Capabilities{} }

func (d *dispatchDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	return d.conn, nil
}

type dispatchConn struct {
	mu               sync.Mutex
	producer         *dispatchProducer
	producerOverride driver.Producer
	consumer         *dispatchConsumer
	generationCtx    context.Context
	admin            driver.Admin
	closed           bool
	closeCalls       int
	closeStarted     chan struct{}
	closeRelease     chan struct{}
}

func (*dispatchConn) Capabilities() driver.Capabilities { return driver.Capabilities{} }
func (*dispatchConn) BrokerInfo() driver.BrokerInfo     { return driver.BrokerInfo{Kind: "test"} }
func (c *dispatchConn) Admin() driver.Admin             { return c.admin }
func (*dispatchConn) Ping(context.Context) error        { return nil }
func (c *dispatchConn) Producer(context.Context, driver.ProducerConfig) (driver.Producer, error) {
	if c.producerOverride != nil {
		return c.producerOverride, nil
	}
	return c.producer, nil
}

func (c *dispatchConn) Consumer(ctx context.Context, _ driver.ConsumerConfig) (driver.Consumer, error) {
	if c.consumer == nil {
		return nil, errors.New("consumer not used by direct dispatch test")
	}
	c.mu.Lock()
	c.generationCtx = ctx
	c.mu.Unlock()
	return c.consumer, nil
}

func (c *dispatchConn) Close(context.Context) error {
	c.mu.Lock()
	c.closed = true
	c.closeCalls++
	started, release := c.closeStarted, c.closeRelease
	c.mu.Unlock()
	if started != nil {
		close(started)
	}
	if release != nil {
		<-release
	}
	return nil
}

func (c *dispatchConn) closeCount() int { c.mu.Lock(); defer c.mu.Unlock(); return c.closeCalls }

// dispatchAdmin is a no-op. The consumer path requires a non-nil Admin, so tests that are not about
// topology use this one.
type dispatchAdmin struct{}

func (*dispatchAdmin) EnsureTopology(context.Context, driver.TopologySpec) (driver.TopologyDiff, error) {
	return driver.TopologyDiff{}, nil
}

func (*dispatchAdmin) DescribeTopology(context.Context, []string) (driver.TopologyState, error) {
	return driver.TopologyState{}, driver.ErrUnsupported
}

func (*dispatchAdmin) Purge(context.Context, string) (int64, error) { return 0, driver.ErrUnsupported }

func (*dispatchAdmin) Prune(context.Context, []string) ([]driver.PruneResult, error) {
	return nil, driver.ErrUnsupported
}

type dispatchProducer struct {
	mu         sync.Mutex
	messages   []driver.OutboundMessage
	closed     bool
	closeCalls int
}

func (p *dispatchProducer) Publish(_ context.Context, msgs ...driver.OutboundMessage) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, m := range msgs {
		m.Headers = append([]driver.Header(nil), m.Headers...)
		p.messages = append(p.messages, m)
	}
	return nil
}

func (p *dispatchProducer) Close(context.Context) error {
	p.mu.Lock()
	p.closed = true
	p.closeCalls++
	p.mu.Unlock()
	return nil
}

func (p *dispatchProducer) closeCount() int { p.mu.Lock(); defer p.mu.Unlock(); return p.closeCalls }

type dispatchSettler struct {
	mu       sync.Mutex
	acked    bool
	nacked   bool
	onSettle func()
}

func (s *dispatchSettler) Ack(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.acked = true
	if s.onSettle != nil {
		s.onSettle()
	}
	return nil
}

func (s *dispatchSettler) Nack(context.Context, driver.NackOptions) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nacked = true
	if s.onSettle != nil {
		s.onSettle()
	}
	return nil
}

type dispatchConsumer struct {
	mu               sync.Mutex
	messages         chan driver.InboundMessage
	errs             chan error
	drained, stopped bool
	released         bool
	open             int
	outstanding      []driver.InboundMessage
	releasedMessages chan driver.InboundMessage
}

func newDispatchConsumer() *dispatchConsumer {
	return &dispatchConsumer{messages: make(chan driver.InboundMessage, 1), errs: make(chan error, 1)}
}
func (c *dispatchConsumer) Messages() <-chan driver.InboundMessage { return c.messages }
func (c *dispatchConsumer) Errors() <-chan error                   { return c.errs }
func (*dispatchConsumer) Pause(...string) error                    { return nil }
func (*dispatchConsumer) Resume(...string) error                   { return nil }
func (*dispatchConsumer) Lag(context.Context) (map[string]int64, error) {
	return nil, driver.ErrUnsupported
}

func (c *dispatchConsumer) Drain(context.Context) error {
	c.mu.Lock()
	c.drained = true
	c.mu.Unlock()
	return nil
}

func (c *dispatchConsumer) Stop(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.open != 0 {
		return errors.New("outstanding dispatch message")
	}
	if !c.stopped {
		c.stopped = true
		close(c.messages)
		close(c.errs)
	}
	return nil
}

func (c *dispatchConsumer) Release(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.stopped {
		c.released = true
		for _, m := range c.outstanding {
			if c.releasedMessages != nil {
				c.releasedMessages <- m
			}
		}
		c.outstanding, c.open, c.stopped = nil, 0, true
		close(c.messages)
		close(c.errs)
	}
	return nil
}

func invokeHandler(r *Runner, parent context.Context, handler Handler, event *Event, destination string, deliveryCount int) handlerResult {
	return invokeHandlerMessage(r, parent, handler, event, driver.InboundMessage{Destination: destination, DeliveryCount: deliveryCount})
}

func TestRunnerLanePlanSaturatesRetryBudgetOnOverflow(t *testing.T) {
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}}}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner := &Runner{
		client: client,
		subscription: Subscription{
			Name:        "orders",
			Topics:      []string{"orders.created"},
			Priorities:  []Priority{PriorityMedium},
			Concurrency: 1,
			Fairness:    FairnessConfig{Budgets: map[Priority]time.Duration{PriorityMedium: math.MaxInt64/2 + 10}},
			Retry:       RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Second}},
		},
	}
	foundRetry := false
	for _, lane := range runner.currentPlan().lanes {
		if strings.Contains(lane.id, retryDestinationSegment) {
			foundRetry = true
			require.Equal(t, time.Duration(math.MaxInt64), lane.budget)
		}
	}
	require.True(t, foundRetry)
}

func collidingOrderedKeys(t *testing.T, workers int) (string, string) {
	t.Helper()
	hash := func(s string) uint32 {
		h := fnv.New32a()
		_, _ = h.Write([]byte(s))
		return h.Sum32() % uint32(workers) //nolint:gosec // tiny test worker count.
	}
	bucket := hash("k-0")
	for i := 1; i < 10000; i++ {
		if candidate := "k-" + strconv.Itoa(i); hash(candidate) == bucket {
			return "k-0", candidate
		}
	}
	t.Fatalf("could not find colliding keys for %d workers", workers)
	return "", ""
}

func orderedTestMessage(t *testing.T, id, key string, priority Priority) driver.InboundMessage {
	t.Helper()
	msg := retryBridgeMessage(t, Envelope{SpecVersion: "1.0", ID: id, Source: "/test/orders", Type: "orders.created", Priority: priority, Attempt: 1}, &dispatchSettler{})
	msg.Key = []byte(key)
	msg.Body = []byte(fmt.Sprintf(`{"id":%q}`, id))
	return msg
}

func newOrderedTestRunner(t *testing.T, clk clock.Clock, obs Observer, concurrency int, budgets map[Priority]time.Duration, handler HandlerFunc) *Runner {
	t.Helper()
	opts := []Option{WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}}}), withClock(clk)}
	if obs != nil {
		opts = append(opts, WithObserver(obs))
	}
	client, err := New(context.Background(), testClientConfig(t), opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner := &Runner{
		client: client,

		subscription: Subscription{
			Name:           "orders",
			Topics:         []string{"orders.created"},
			Mode:           OrderedByKey,
			Concurrency:    concurrency,
			Prefetch:       64,
			Priorities:     []Priority{PriorityHigh, PriorityLow},
			Fairness:       FairnessConfig{Weights: map[Priority]int{PriorityHigh: 8, PriorityLow: 1}, Budgets: budgets, DisableDeadlinePromotion: budgets == nil, PrefetchFactor: 2},
			Retry:          RetryConfig{MaxAttempts: 1},
			HandlerTimeout: 5 * time.Second,
			Handlers:       map[string]Handler{"orders.created": handler},
		},
	}
	meta := map[string]runnerLane{}
	for _, p := range runner.subscription.Priorities {
		meta["brokerkit.test.orders.created."+p.String()] = runnerLane{topic: "orders.created", priority: p}
	}
	setPlanLanes(runner, meta)
	return runner
}

func TestOrderedDispatchCollidingHighPriorityRunsImmediatelyOnIdleWorker(t *testing.T) {
	k1, k2 := collidingOrderedKeys(t, 2)
	k1Started, k2Started, releaseK1 := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(releaseK1) }) }
	t.Cleanup(unblock)
	runner := newOrderedTestRunner(t, clock.NewFake(time.Unix(0, 0)), nil, 2, nil, func(_ context.Context, ev *Event) error {
		switch ev.ID() {
		case "k1-0":
			close(k1Started)
			<-releaseK1
		case "k2-high":
			close(k2Started)
		}
		return nil
	})
	deliveries, done := make(chan delivery, 32), make(chan error, 1)
	go func() {
		done <- runDispatchPipeline(runner, context.Background(), deliveries, runner.subscription.Prefetch)
	}()
	deliveries <- acceptDelivery(runner, orderedTestMessage(t, "k1-0", k1, PriorityLow))
	waitSignal(t, k1Started, 2*time.Second, "k1-0 did not start")
	for i := 1; i <= 8; i++ {
		deliveries <- acceptDelivery(runner, orderedTestMessage(t, fmt.Sprintf("k1-%d", i), k1, PriorityLow))
	}
	deliveries <- acceptDelivery(runner, orderedTestMessage(t, "k2-high", k2, PriorityHigh))
	close(deliveries)
	waitSignal(t, k2Started, 2*time.Second, "colliding PriorityHigh k2 was blocked behind PriorityLow burst on k1")
	unblock()
	require.NoError(t, waitCh(t, done, 2*time.Second, "ordered dispatch pipeline"))
}

func TestOrderedDispatchPriorityAndDeadlinePromotionWhenWorkersSaturated(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	rec := &stubObserver{}
	w0Started, w1Started, releaseW0, releaseW1 := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	var o0, o1, allOnce sync.Once
	unblockW0 := func() { o0.Do(func() { close(releaseW0) }) }
	unblockW1 := func() { o1.Do(func() { close(releaseW1) }) }
	t.Cleanup(func() { unblockW0(); unblockW1() })
	var mu sync.Mutex
	var order []string
	firstQueued := make(chan string, 1)
	allDone := make(chan struct{})
	runner := newOrderedTestRunner(t, fake, rec, 2, map[Priority]time.Duration{PriorityHigh: time.Hour, PriorityLow: 50 * time.Millisecond}, func(_ context.Context, ev *Event) error {
		switch ev.ID() {
		case "sat-0":
			close(w0Started)
			<-releaseW0
			return nil
		case "sat-1":
			close(w1Started)
			<-releaseW1
			return nil
		}
		select {
		case firstQueued <- ev.ID():
		default:
		}
		mu.Lock()
		if order = append(order, ev.ID()); len(order) == 4 {
			allOnce.Do(func() { close(allDone) })
		}
		mu.Unlock()
		return nil
	})
	deliveries, done := make(chan delivery, 32), make(chan error, 1)
	go func() {
		done <- runDispatchPipeline(runner, context.Background(), deliveries, runner.subscription.Prefetch)
	}()
	for i := range 2 {
		deliveries <- acceptDelivery(runner, orderedTestMessage(t, fmt.Sprintf("sat-%d", i), fmt.Sprintf("sat-key-%d", i), PriorityHigh))
	}
	waitSignal(t, w0Started, 2*time.Second, "sat-0 did not start")
	waitSignal(t, w1Started, 2*time.Second, "sat-1 did not start")
	kLow, kHigh := collidingOrderedKeys(t, 2)
	deliveries <- acceptDelivery(runner, orderedTestMessage(t, "low-overdue", "low-"+kLow, PriorityLow))
	for i := 1; i <= 3; i++ {
		deliveries <- acceptDelivery(runner, orderedTestMessage(t, fmt.Sprintf("high-%d", i), fmt.Sprintf("h%d-%s", i, kHigh), PriorityHigh))
	}
	close(deliveries)
	waitUntil(t, 2*time.Second, func() bool { return len(deliveries) == 0 })
	time.Sleep(20 * time.Millisecond)
	fake.Advance(200 * time.Millisecond)
	unblockW0()
	require.Equal(t, "low-overdue", waitCh(t, firstQueued, 2*time.Second, "promoted item"))
	unblockW1()
	waitSignal(t, allDone, 2*time.Second, "queued ordered items")
	require.NoError(t, waitCh(t, done, 2*time.Second, "ordered dispatch pipeline"))
	promos := promotionPoints(rec)
	require.NotEmpty(t, promos)
	require.Equal(t, ObserverDeadlinePromoted, promos[0].Kind)
}

func TestOrderedDispatchPriorityHighOvertakesLowWhenWorkersSaturated(t *testing.T) {
	w0Started, w1Started, releaseW0, releaseW1 := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	var o0, o1, allOnce sync.Once
	unblockW0 := func() { o0.Do(func() { close(releaseW0) }) }
	unblockW1 := func() { o1.Do(func() { close(releaseW1) }) }
	t.Cleanup(func() { unblockW0(); unblockW1() })
	var mu sync.Mutex
	var order []string
	allDone := make(chan struct{})
	runner := newOrderedTestRunner(t, clock.NewFake(time.Unix(0, 0)), nil, 2, nil, func(_ context.Context, ev *Event) error {
		switch ev.ID() {
		case "sat-0":
			close(w0Started)
			<-releaseW0
			return nil
		case "sat-1":
			close(w1Started)
			<-releaseW1
			return nil
		}
		mu.Lock()
		if order = append(order, ev.ID()); len(order) == 4 {
			allOnce.Do(func() { close(allDone) })
		}
		mu.Unlock()
		return nil
	})
	deliveries, done := make(chan delivery, 32), make(chan error, 1)
	go func() {
		done <- runDispatchPipeline(runner, context.Background(), deliveries, runner.subscription.Prefetch)
	}()
	for i := range 2 {
		deliveries <- acceptDelivery(runner, orderedTestMessage(t, fmt.Sprintf("sat-%d", i), fmt.Sprintf("sat-key-%d", i), PriorityHigh))
	}
	waitSignal(t, w0Started, 2*time.Second, "sat-0 did not start")
	waitSignal(t, w1Started, 2*time.Second, "sat-1 did not start")
	deliveries <- acceptDelivery(runner, orderedTestMessage(t, "low-1", "lk-1", PriorityLow))
	for i := 1; i <= 3; i++ {
		deliveries <- acceptDelivery(runner, orderedTestMessage(t, fmt.Sprintf("high-%d", i), fmt.Sprintf("hk-%d", i), PriorityHigh))
	}
	close(deliveries)
	waitUntil(t, 2*time.Second, func() bool { return len(deliveries) == 0 })
	time.Sleep(20 * time.Millisecond)
	unblockW0()
	waitSignal(t, allDone, 2*time.Second, "queued ordered items")
	unblockW1()
	require.NoError(t, waitCh(t, done, 2*time.Second, "ordered dispatch pipeline"))
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"high-1", "high-2", "high-3", "low-1"}, order)
}

func TestOrderedDispatchSameKeyStrictArrivalOrderAcrossMixedPriorities(t *testing.T) {
	firstStarted, releaseFirst := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(releaseFirst) }) }
	t.Cleanup(unblock)
	var mu sync.Mutex
	active, overlap := 0, false
	var order []string
	runner := newOrderedTestRunner(t, clock.NewFake(time.Unix(0, 0)), nil, 2, nil, func(_ context.Context, ev *Event) error {
		mu.Lock()
		active++
		overlap = overlap || active > 1
		mu.Unlock()
		if ev.ID() == "k1-1" {
			close(firstStarted)
			<-releaseFirst
		} else {
			time.Sleep(time.Millisecond)
		}
		mu.Lock()
		order = append(order, ev.ID())
		active--
		mu.Unlock()
		return nil
	})
	deliveries, done := make(chan delivery, 16), make(chan error, 1)
	go func() {
		done <- runDispatchPipeline(runner, context.Background(), deliveries, runner.subscription.Prefetch)
	}()
	deliveries <- acceptDelivery(runner, orderedTestMessage(t, "k1-1", "K1", PriorityLow))
	waitSignal(t, firstStarted, 2*time.Second, "k1-1 did not start")
	for _, tc := range []struct {
		id   string
		prio Priority
	}{{"k1-2", PriorityLow}, {"k1-3", PriorityHigh}, {"k1-4", PriorityLow}, {"k1-5", PriorityHigh}} {
		deliveries <- acceptDelivery(runner, orderedTestMessage(t, tc.id, "K1", tc.prio))
	}
	close(deliveries)
	time.Sleep(20 * time.Millisecond)
	unblock()
	require.NoError(t, waitCh(t, done, 2*time.Second, "ordered dispatch pipeline"))
	mu.Lock()
	defer mu.Unlock()
	require.False(t, overlap, "same-key deliveries overlapped")
	require.Equal(t, []string{"k1-1", "k1-2", "k1-3", "k1-4", "k1-5"}, order)
}

func TestOrderedDispatchBlockedDeferredKeyNotOvertakenByHigherPriority(t *testing.T) {
	k1ZeroStarted, releaseK1Zero := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(releaseK1Zero) }) }
	t.Cleanup(unblock)
	var mu sync.Mutex
	var order []string
	runner := newOrderedTestRunner(t, clock.NewFake(time.Unix(0, 0)), nil, 1, nil, func(_ context.Context, ev *Event) error {
		if ev.ID() == "k1-0" {
			close(k1ZeroStarted)
			<-releaseK1Zero
		}
		mu.Lock()
		order = append(order, ev.ID())
		mu.Unlock()
		return nil
	})
	deliveries, done := make(chan delivery, 16), make(chan error, 1)
	go func() {
		done <- runDispatchPipeline(runner, context.Background(), deliveries, runner.subscription.Prefetch)
	}()
	deliveries <- acceptDelivery(runner, orderedTestMessage(t, "k1-0", "K1", PriorityHigh))
	waitSignal(t, k1ZeroStarted, 2*time.Second, "k1-0 did not start")
	for _, tc := range []struct {
		id, key string
		prio    Priority
	}{
		{"other-low-1", "L1", PriorityLow},
		{"other-low-2", "L2", PriorityLow},
		{"k1-low", "K1", PriorityLow},
		{"k1-high", "K1", PriorityHigh},
	} {
		deliveries <- acceptDelivery(runner, orderedTestMessage(t, tc.id, tc.key, tc.prio))
	}
	close(deliveries)
	waitUntil(t, 2*time.Second, func() bool { return len(deliveries) == 0 })
	time.Sleep(20 * time.Millisecond)
	unblock()
	require.NoError(t, waitCh(t, done, 2*time.Second, "ordered dispatch pipeline"))
	mu.Lock()
	defer mu.Unlock()
	lowIdx, highIdx := -1, -1
	for i, id := range order {
		if id == "k1-low" {
			lowIdx = i
		}
		if id == "k1-high" {
			highIdx = i
		}
	}
	require.NotEqual(t, -1, lowIdx, "k1-low missing from %v", order)
	require.NotEqual(t, -1, highIdx, "k1-high missing from %v", order)
	require.Less(t, lowIdx, highIdx, "k1-high overtook k1-low: %v", order)
}

// A key whose lane is full when its turn comes must keep its place and enter
// the lane once there is room, or its remaining deliveries are never handled.
func TestOrderedDispatchKeepsAKeyWhoseLaneIsFull(t *testing.T) {
	scheduler, err := sched.New([]sched.LaneSpec{{ID: "lane", Group: "lane", Weight: 1, Capacity: 1}}, clock.NewFake(time.Unix(0, 0)), false)
	require.NoError(t, err)
	ordered := &orderedDispatch{queues: make(map[string][]*delivery)}
	item := func(key string) *delivery {
		return &delivery{message: driver.InboundMessage{Key: []byte(key)}, lane: "lane"}
	}
	next := func() *delivery {
		picked, _, ok := scheduler.Next()
		require.True(t, ok)
		return picked.Value.(*delivery)
	}
	first, second, other := item("a"), item("a"), item("b")
	for _, step := range []*delivery{first, second} {
		placed, err := ordered.admit(nil, scheduler, step)
		require.NoError(t, err)
		require.True(t, placed)
	}
	require.Same(t, first, next())
	placed, err := ordered.admit(nil, scheduler, other)
	require.NoError(t, err)
	require.True(t, placed)

	require.NoError(t, ordered.finish(nil, scheduler, "a"))
	require.Equal(t, 1, ordered.waiting, "the lane is full, so the key still waits")
	require.Same(t, other, next())
	require.NoError(t, ordered.promote(nil, scheduler))
	require.Zero(t, ordered.waiting)
	require.Same(t, second, next())
}

// Deliveries waiting behind a busy key count against the prefetch budget, so a
// hot key cannot make the runner hold an unbounded backlog in memory.
func TestOrderedDispatchStopsReadingAtThePrefetchBudget(t *testing.T) {
	const budget = 4
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	runner := newOrderedTestRunner(t, clock.NewFake(time.Unix(0, 0)), nil, 2, nil, func(context.Context, *Event) error {
		<-release
		return nil
	})
	deliveries, done := make(chan delivery), make(chan error, 1)
	go func() { done <- runDispatchPipeline(runner, context.Background(), deliveries, budget) }()
	next := func(i int) delivery {
		runner.inflight.Add()
		return delivery{message: orderedTestMessage(t, fmt.Sprintf("hot-%d", i), "hot", PriorityLow)}
	}
	for i := range budget {
		select {
		case deliveries <- next(i):
		case <-time.After(2 * time.Second):
			t.Fatalf("delivery %d was not read", i)
		}
	}
	extra := next(budget)
	select {
	case deliveries <- extra:
		t.Fatal("read past the prefetch budget")
	case <-time.After(50 * time.Millisecond):
	}
	unblock()
	select {
	case deliveries <- extra:
	case <-time.After(2 * time.Second):
		t.Fatal("reading did not resume after the key's deliveries finished")
	}
	close(deliveries)
	require.NoError(t, waitCh(t, done, 2*time.Second, "ordered dispatch pipeline"))
}
