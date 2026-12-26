package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/sched"
	"github.com/bktrung/brokerkit/internal/wire"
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

// TestDispatchSettlesUnreadableMessages pins that a message no handler can read is dead-lettered
// with reason decode instead of being delivered again.
func TestDispatchSettlesUnreadableMessages(t *testing.T) {
	for _, tc := range []struct {
		name     string
		edit     func(*Client, *driver.InboundMessage)
		readable bool
	}{
		{"body over the limit", func(client *Client, _ *driver.InboundMessage) { client.config.Codec.MaxBodyBytes = 3 }, false},
		{"no event ID", func(_ *Client, message *driver.InboundMessage) {
			message.Headers = slices.DeleteFunc(message.Headers, func(header driver.Header) bool { return header.Key == wire.ID })
		}, false},
		{"unknown content type", func(_ *Client, message *driver.InboundMessage) {
			message.Headers = append(message.Headers, driver.Header{Key: wire.DataContentType, Value: []byte("application/unknown")})
		}, false},
		{"readable", func(*Client, *driver.InboundMessage) {}, true},
		{"readable, broker has no delivery count", func(_ *Client, message *driver.InboundMessage) { message.DeliveryCount = -1 }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			producer, settler := &dispatchProducer{}, &dispatchSettler{}
			client, runner := newRetryBridgeRunner(t, producer, "orders.created")
			defer func() { _ = client.Close(context.Background()) }()
			handled := false
			runner.subscription.Handlers = map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error { handled = true; return nil })}
			message := retryBridgeMessage(t, Envelope{SpecVersion: "1.0", ID: "evt-1", Source: "/test/orders", Type: "orders.created", Priority: PriorityHigh, Attempt: 1}, settler)
			message.Body, message.DeliveryCount = []byte(`{"id":"evt-1"}`), 1
			tc.edit(client, &message)
			require.True(t, dispatchMessage(runner, context.Background(), message, &Envelope{}, new(bool), &deliveryState{}))
			require.True(t, settler.acked)
			require.Equal(t, tc.readable, handled)
			if tc.readable {
				require.Empty(t, producer.messages)
				return
			}
			require.Len(t, producer.messages, 1)
			require.Equal(t, ReasonDecode.String(), headerValue(producer.messages[0].Headers, wire.DeathReason))
		})
	}
}

// TestTerminalNotificationsCannotBlockSettlement also pins that the callback gets a deadline, so
// one that honours its context cannot hold up a shutdown.
func TestTerminalNotificationsCannotBlockSettlement(t *testing.T) {
	for _, kind := range []string{"dead-letter", "discarded"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release, finished := make(chan struct{}), make(chan struct{})
				callback := func(ctx context.Context) {
					defer close(finished)
					deadline, ok := ctx.Deadline()
					if !ok || time.Until(deadline) <= 0 || time.Until(deadline) > terminalNotificationTimeout {
						t.Errorf("callback deadline = %v, %t", deadline, ok)
					}
					<-release
				}
				client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created")
				defer func() { _ = client.Close(context.Background()) }()
				runner.subscription.OnDeadLetter = func(ctx context.Context, _ DeadLettered) { callback(ctx) }
				runner.subscription.OnDiscarded = func(ctx context.Context, _ Discarded) { callback(ctx) }
				envelope := Envelope{SpecVersion: "1.0", ID: "terminal", Source: "/test/orders", Type: "orders.unmatched", Priority: PriorityHigh, Attempt: 1}
				message := retryBridgeMessage(t, envelope, &dispatchSettler{})
				settled := make(chan bool, 1)
				go func() {
					if kind == "dead-letter" {
						settled <- deadLetterAndSettle(runner, context.Background(), message, envelope, ReasonTerminal, errors.New("bad"), &deliveryState{})
					} else {
						settled <- dispatchMessage(runner, context.Background(), message, &Envelope{}, new(bool), &deliveryState{})
					}
				}()
				synctest.Wait()
				require.Len(t, settled, 1, "the callback held up settlement")
				require.True(t, <-settled)
				close(release)
				<-finished
			})
		})
	}
}

func TestInvokeHandlerCancelledParentDoesNotRunHandler(t *testing.T) {
	client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created")
	defer func() { _ = client.Close(context.Background()) }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	handled := false
	result := invokeHandler(runner, ctx, HandlerFunc(func(context.Context, *Event) error { handled = true; return nil }), &Event{}, "", 0)
	runner.asyncGroup.Wait()
	require.True(t, result.stuck)
	require.False(t, handled)
}

func TestInvokeHandlerStuckThresholds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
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

func TestDispatchFailuresGoToTheRightDestination(t *testing.T) {
	for _, tc := range []struct {
		name        string
		envelopeMax int
		retryMax    int
		handler     HandlerFunc
		destination string
		reason      string
	}{
		{"deadline is retried", 0, 2, func(context.Context, *Event) error { return context.DeadlineExceeded }, "." + retryDestinationSegment + ".1", ""},
		{"panic is dead-lettered", 0, 2, func(context.Context, *Event) error { panic("boom") }, ".dlq.", ReasonPanic.String()},
		// The message allows more attempts than the subscription has retry tiers for.
		{"no tier for the producer's attempts", 3, 1, func(context.Context, *Event) error { return errors.New("temporary") }, ".dlq.", ReasonMaxAttempts.String()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			producer, settler := &dispatchProducer{}, &dispatchSettler{}
			client, runner := newRetryBridgeRunner(t, producer, "orders.created")
			defer func() { _ = client.Close(context.Background()) }()
			runner.subscription.Retry = RetryConfig{MaxAttempts: tc.retryMax, InitialInterval: time.Second}
			runner.subscription.Handlers = map[string]Handler{"orders.created.v1": tc.handler}
			envelope := Envelope{SpecVersion: "1.0", ID: "failed", Source: "/test/orders", Type: "orders.created.v1", Priority: PriorityHigh, Attempt: 1, MaxAttempts: tc.envelopeMax}
			processDelivery(runner, context.Background(), acceptDelivery(runner, retryBridgeMessage(t, envelope, settler)))
			require.Len(t, producer.messages, 1)
			require.Contains(t, producer.messages[0].Destination, tc.destination)
			require.Equal(t, tc.reason, headerValue(producer.messages[0].Headers, wire.DeathReason))
			require.True(t, settler.acked && !settler.nacked)
		})
	}
}

func TestRunIsRejectedWhileClientCloses(t *testing.T) {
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
	require.ErrorContains(t, runner.Run(context.Background()), "closing")
	close(conn.closeRelease)
	require.NoError(t, waitCh(t, closeDone, time.Second, "Close"))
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
	client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created")
	defer func() { _ = client.Close(context.Background()) }()
	runner.subscription.Retry = RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Second}}
	runner.subscription.Fairness.Budgets = map[Priority]time.Duration{PriorityHigh: math.MaxInt64/2 + 10}
	var retryBudgets []time.Duration
	for _, lane := range runner.currentPlan().lanes {
		if strings.Contains(lane.id, retryDestinationSegment) {
			retryBudgets = append(retryBudgets, lane.budget)
		}
	}
	require.Equal(t, []time.Duration{math.MaxInt64}, retryBudgets)
}

// orderedRun drives the dispatch pipeline of an OrderedByKey runner. The handler records each start,
// then holds the deliveries named in newOrderedRun until release. Use it in a synctest bubble.
type orderedRun struct {
	runner     *Runner
	deliveries chan delivery
	done       chan error
	held       map[string]chan struct{}

	mu      sync.Mutex
	started []string
	active  map[string]bool // by key
}

func newOrderedRun(t *testing.T, concurrency, prefetch int, fairness FairnessConfig, opts []Option, hold ...string) *orderedRun {
	t.Helper()
	client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created", opts...)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	run := &orderedRun{runner: runner, deliveries: make(chan delivery), done: make(chan error, 1), held: map[string]chan struct{}{}, active: map[string]bool{}}
	for _, id := range hold {
		run.held[id] = make(chan struct{})
	}
	fairness.Weights, fairness.PrefetchFactor = map[Priority]int{PriorityHigh: 8, PriorityLow: 1}, 2
	runner.subscription.Mode, runner.subscription.Concurrency, runner.subscription.Fairness = OrderedByKey, concurrency, fairness
	runner.subscription.Priorities = []Priority{PriorityHigh, PriorityLow}
	runner.subscription.Retry, runner.subscription.HandlerTimeout = RetryConfig{MaxAttempts: 1}, time.Hour
	runner.subscription.Handlers = map[string]Handler{"orders.created": HandlerFunc(func(_ context.Context, event *Event) error {
		run.mu.Lock()
		run.started = append(run.started, event.ID())
		if run.active[event.envelope.PartitionKey] {
			t.Errorf("%s started while another delivery of its key was handled", event.ID())
		}
		run.active[event.envelope.PartitionKey] = true
		run.mu.Unlock()
		if release := run.held[event.ID()]; release != nil {
			<-release
		} else {
			<-time.After(time.Millisecond) // long enough for a wrong overlap to show
		}
		run.mu.Lock()
		run.active[event.envelope.PartitionKey] = false
		run.mu.Unlock()
		return nil
	})}
	go func() { run.done <- runDispatchPipeline(runner, context.Background(), run.deliveries, prefetch) }()
	return run
}

func (r *orderedRun) send(t *testing.T, id, key string, priority Priority) {
	t.Helper()
	message := retryBridgeMessage(t, Envelope{SpecVersion: "1.0", ID: id, Source: "/test/orders", Type: "orders.created", Priority: priority, PartitionKey: key, Attempt: 1}, &dispatchSettler{})
	message.Key = []byte(key)
	r.deliveries <- acceptDelivery(r.runner, message)
	synctest.Wait()
}

func (r *orderedRun) startedIDs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.started)
}

// finish waits for every delivery and returns the order in which they started.
func (r *orderedRun) finish(t *testing.T) []string {
	t.Helper()
	close(r.deliveries)
	require.NoError(t, <-r.done)
	return r.startedIDs()
}

func TestOrderedDispatchHighPriorityRunsAtOnceOnIdleWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newOrderedRun(t, 2, 64, FairnessConfig{DisableDeadlinePromotion: true}, nil, "burst-0")
		for i := range 9 {
			run.send(t, fmt.Sprintf("burst-%d", i), "k-0", PriorityLow)
		}
		// k-0 and k-2 have the same FNV hash modulo two workers. A key must not be tied to a worker
		// by its hash, or this delivery would wait behind the burst.
		run.send(t, "high", "k-2", PriorityHigh)
		require.Equal(t, []string{"burst-0", "high"}, run.startedIDs())
		close(run.held["burst-0"])
		require.Len(t, run.finish(t), 10)
	})
}

func TestOrderedDispatchPicksByPriorityWhenWorkersAreBusy(t *testing.T) {
	for _, tc := range []struct {
		name       string
		promote    bool
		wantQueued []string
	}{
		{"high overtakes low", false, []string{"high-1", "high-2", "high-3", "low"}},
		{"an overdue low delivery is promoted", true, []string{"low", "high-1", "high-2", "high-3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fake, rec := clock.NewFake(time.Unix(0, 0)), &stubObserver{}
				fairness := FairnessConfig{DisableDeadlinePromotion: !tc.promote, Budgets: map[Priority]time.Duration{PriorityHigh: time.Hour, PriorityLow: 50 * time.Millisecond}}
				run := newOrderedRun(t, 2, 64, fairness, []Option{withClock(fake), WithObserver(rec)}, "busy-0", "busy-1")
				run.send(t, "busy-0", "b0", PriorityHigh)
				run.send(t, "busy-1", "b1", PriorityHigh)
				run.send(t, "low", "l", PriorityLow)
				for i := 1; i <= 3; i++ {
					run.send(t, fmt.Sprintf("high-%d", i), fmt.Sprintf("h%d", i), PriorityHigh)
				}
				fake.Advance(200 * time.Millisecond)
				close(run.held["busy-0"]) // one worker takes the queue, so the order is exact
				<-time.After(time.Second)
				require.Equal(t, append([]string{"busy-0", "busy-1"}, tc.wantQueued...), run.startedIDs())
				close(run.held["busy-1"])
				run.finish(t)
				require.Equal(t, tc.promote, len(promotionPoints(rec)) > 0)
			})
		})
	}
}

func TestOrderedDispatchKeepsArrivalOrderOfAKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newOrderedRun(t, 2, 64, FairnessConfig{DisableDeadlinePromotion: true}, nil, "1")
		for i, priority := range []Priority{PriorityLow, PriorityLow, PriorityHigh, PriorityLow, PriorityHigh} {
			run.send(t, strconv.Itoa(i+1), "key", priority)
		}
		require.Equal(t, []string{"1"}, run.startedIDs())
		close(run.held["1"])
		require.Equal(t, []string{"1", "2", "3", "4", "5"}, run.finish(t))
	})
	// Here the key's next delivery also waits behind other low deliveries, which a later high one
	// could pass.
	synctest.Test(t, func(t *testing.T) {
		run := newOrderedRun(t, 1, 64, FairnessConfig{DisableDeadlinePromotion: true}, nil, "first")
		run.send(t, "first", "key", PriorityHigh)
		run.send(t, "other-1", "other-1", PriorityLow)
		run.send(t, "other-2", "other-2", PriorityLow)
		run.send(t, "low", "key", PriorityLow)
		run.send(t, "high", "key", PriorityHigh)
		close(run.held["first"])
		order := run.finish(t)
		require.Len(t, order, 5)
		require.Less(t, slices.Index(order, "low"), slices.Index(order, "high"), "%v", order)
	})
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
	synctest.Test(t, func(t *testing.T) {
		const budget = 4
		run := newOrderedRun(t, 2, budget, FairnessConfig{DisableDeadlinePromotion: true}, nil, "hot-0")
		for i := range budget {
			run.send(t, fmt.Sprintf("hot-%d", i), "hot", PriorityLow)
		}
		read := make(chan struct{})
		go func() {
			defer close(read)
			run.send(t, "extra", "hot", PriorityLow)
		}()
		<-time.After(time.Second)
		select {
		case <-read:
			t.Fatal("read past the prefetch budget")
		default:
		}
		close(run.held["hot-0"])
		<-read
		require.Len(t, run.finish(t), budget+1)
	})
}
