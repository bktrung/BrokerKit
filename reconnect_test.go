package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
	"github.com/bktrung/brokerkit/internal/sched"
)

// reconnectTestDriver opens a new connection for every attempt, and keeps them all.
type reconnectTestDriver struct {
	mu               sync.Mutex
	opens            int
	failOpens        int
	openErr          error
	failConsumers    int
	consumerErr      error
	openHook         func() // runs in every reconnect's Open
	consumerOpenHook func(ctx context.Context, group string) error
	onCreate         func(*reconnectTestConsumer)    // before the runner gets the consumer
	refuseTopology   func(driver.TopologySpec) error // not asked on the first connection
	connections      []*reconnectTestConn
	closeOrder       []int // the index of the connection, for every Close call
	created          chan *reconnectTestConsumer
}

func (*reconnectTestDriver) Name() string { return "reconnect-test" }
func (*reconnectTestDriver) Capabilities() driver.Capabilities {
	return driver.Capabilities{PerMessageAck: true, NativeDeliveryCount: true}
}

func (d *reconnectTestDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	d.mu.Lock()
	d.opens++
	first, hook := d.opens == 1, d.openHook
	d.mu.Unlock()
	if !first && hook != nil {
		hook()
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !first && d.failOpens > 0 {
		d.failOpens--
		if d.openErr != nil {
			return nil, d.openErr
		}
		return nil, &driver.Error{Driver: d.Name(), Op: "open", K: driver.KindTransient, Err: errors.New("open failed")}
	}
	conn := &reconnectTestConn{driver: d, index: len(d.connections), admin: &reconnectTestAdmin{}}
	if !first {
		conn.admin.refuse = d.refuseTopology
	}
	d.connections = append(d.connections, conn)
	return conn, nil
}

func (d *reconnectTestDriver) OpenCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.opens
}

func (d *reconnectTestDriver) setFailOpens(n int) { d.setFailOpensWithError(n, nil) }

func (d *reconnectTestDriver) setFailOpensWithError(n int, err error) {
	d.mu.Lock()
	d.failOpens, d.openErr = n, err
	d.mu.Unlock()
}

func (d *reconnectTestDriver) setFailConsumersWithError(n int, err error) {
	d.mu.Lock()
	d.failConsumers, d.consumerErr = n, err
	d.mu.Unlock()
}

func (d *reconnectTestDriver) connAt(i int) *reconnectTestConn {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.connections[i]
}

// onConnClose sets what a Close of the connection i does from now on, or nothing when hook is nil.
func (d *reconnectTestDriver) onConnClose(i int, hook func(context.Context) error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.connections[i].onClose = hook
}

func (d *reconnectTestDriver) closes() []int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.closeOrder)
}

type reconnectTestConn struct {
	driver          *reconnectTestDriver
	index           int
	admin           *reconnectTestAdmin
	onPublish       func(context.Context) error
	onProducerClose func(context.Context) error
	onClose         func(context.Context) error
	configs         []driver.ConsumerConfig
	closed          atomic.Bool // a Close succeeded
	producers       atomic.Int32
	consumers       atomic.Int32
	publishes       atomic.Int32
	producerCloses  atomic.Int32
}

func (c *reconnectTestConn) Capabilities() driver.Capabilities { return c.driver.Capabilities() }
func (*reconnectTestConn) BrokerInfo() driver.BrokerInfo {
	return driver.BrokerInfo{Kind: "reconnect-test", Version: "1"}
}
func (c *reconnectTestConn) Admin() driver.Admin      { return c.admin }
func (*reconnectTestConn) Ping(context.Context) error { return nil }

func (c *reconnectTestConn) Producer(context.Context, driver.ProducerConfig) (driver.Producer, error) {
	c.producers.Add(1)
	return &reconnectTestProducer{conn: c}, nil
}

func (c *reconnectTestConn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	d := c.driver
	d.mu.Lock()
	c.configs = append(c.configs, cfg)
	failing, err, hook := d.failConsumers > 0, d.consumerErr, d.consumerOpenHook
	if failing {
		d.failConsumers--
	}
	d.mu.Unlock()
	if failing {
		return nil, &driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindTransient, Err: err}
	}
	if hook != nil {
		if err := hook(ctx, cfg.Group); err != nil {
			return nil, err
		}
	}
	consumer := &reconnectTestConsumer{conn: c, group: cfg.Group, messages: make(chan driver.InboundMessage, 8), errors: make(chan error, 8)}
	if d.onCreate != nil {
		d.onCreate(consumer)
	}
	c.consumers.Add(1)
	d.created <- consumer
	return consumer, nil
}

// Close refuses while the connection carries a producer or a consumer, as a real driver does.
func (c *reconnectTestConn) Close(ctx context.Context) error {
	c.driver.mu.Lock()
	c.driver.closeOrder = append(c.driver.closeOrder, c.index)
	hook := c.onClose
	c.driver.mu.Unlock()
	if p, n := c.producers.Load(), c.consumers.Load(); p+n > 0 {
		return fmt.Errorf("%w: closed with %d producers and %d consumers", driver.ErrResourcesOutstanding, p, n)
	}
	if hook != nil {
		if err := hook(ctx); err != nil {
			return err
		}
	}
	c.closed.Store(true)
	return nil
}

type reconnectTestAdmin struct {
	stubAdmin
	refuse func(driver.TopologySpec) error
}

func (a *reconnectTestAdmin) EnsureTopology(ctx context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	if a.refuse != nil {
		if err := a.refuse(spec); err != nil {
			return driver.TopologyDiff{}, err
		}
	}
	return a.stubAdmin.EnsureTopology(ctx, spec)
}

type reconnectTestProducer struct {
	conn *reconnectTestConn
	once sync.Once
}

func (p *reconnectTestProducer) Publish(ctx context.Context, _ ...driver.OutboundMessage) error {
	p.conn.publishes.Add(1)
	if p.conn.onPublish != nil {
		return p.conn.onPublish(ctx)
	}
	return nil
}

func (p *reconnectTestProducer) Close(ctx context.Context) error {
	p.conn.producerCloses.Add(1)
	if p.conn.onProducerClose != nil {
		if err := p.conn.onProducerClose(ctx); err != nil {
			return err
		}
	}
	p.once.Do(func() { p.conn.producers.Add(-1) })
	return nil
}

type reconnectTestConsumer struct {
	conn         *reconnectTestConn
	group        string
	messages     chan driver.InboundMessage
	errors       chan error
	onDrain      func(context.Context) error
	onStop       func(context.Context) error
	onRelease    func(context.Context) error
	drainCalls   atomic.Int32
	stopCalls    atomic.Int32
	releaseCalls atomic.Int32
	closed       atomic.Bool
	once         sync.Once
}

func (c *reconnectTestConsumer) Messages() <-chan driver.InboundMessage { return c.messages }
func (c *reconnectTestConsumer) Errors() <-chan error                   { return c.errors }
func (*reconnectTestConsumer) Pause(...string) error                    { return nil }
func (*reconnectTestConsumer) Resume(...string) error                   { return nil }
func (*reconnectTestConsumer) Lag(context.Context) (map[string]int64, error) {
	return nil, driver.ErrUnsupported
}

func (c *reconnectTestConsumer) Drain(ctx context.Context) error {
	c.drainCalls.Add(1)
	if c.onDrain != nil {
		return c.onDrain(ctx)
	}
	return nil
}

func (c *reconnectTestConsumer) Stop(ctx context.Context) error {
	c.stopCalls.Add(1)
	if c.onStop != nil {
		if err := c.onStop(ctx); err != nil {
			return err
		}
	}
	c.close()
	return nil
}

func (c *reconnectTestConsumer) Release(ctx context.Context) error {
	c.releaseCalls.Add(1)
	if c.onRelease != nil {
		if err := c.onRelease(ctx); err != nil {
			return err
		}
	}
	c.close()
	return nil
}

func (c *reconnectTestConsumer) close() {
	c.once.Do(func() {
		c.closed.Store(true)
		close(c.messages)
		close(c.errors)
		c.conn.consumers.Add(-1)
	})
}

func (c *reconnectTestConsumer) sendError(err error)            { c.errors <- err }
func (c *reconnectTestConsumer) send(msg driver.InboundMessage) { c.messages <- msg }

// failTimes returns a hook that fails n times and then succeeds.
func failTimes(n int, err error) func(context.Context) error {
	var calls atomic.Int32
	return func(context.Context) error {
		if int(calls.Add(1)) <= n {
			return err
		}
		return nil
	}
}

// holdGate holds every caller of pass until the test calls open, or ends.
type holdGate struct {
	entered     chan struct{} // closed by the first pass
	opened      chan struct{}
	enter, open func()
}

func newHoldGate(t *testing.T) *holdGate {
	g := &holdGate{entered: make(chan struct{}), opened: make(chan struct{})}
	g.enter = sync.OnceFunc(func() { close(g.entered) })
	g.open = sync.OnceFunc(func() { close(g.opened) })
	t.Cleanup(g.open)
	return g
}

func (g *holdGate) pass()                      { g.enter(); <-g.opened }
func (g *holdGate) hold(context.Context) error { g.pass(); return nil }

type recordingClock struct {
	*clock.Fake
	mu           sync.Mutex
	sleeps       []time.Duration
	timerStarted chan time.Duration
}

func (c *recordingClock) Timer(d time.Duration) clock.Timer {
	t := c.Fake.Timer(d)
	if c.timerStarted != nil {
		c.timerStarted <- d
	}
	return t
}

func (c *recordingClock) Sleep(ctx context.Context, d time.Duration) error {
	c.mu.Lock()
	c.sleeps = append(c.sleeps, d)
	c.mu.Unlock()
	return c.Fake.Sleep(ctx, d)
}

func (c *recordingClock) sleepCount() int { c.mu.Lock(); defer c.mu.Unlock(); return len(c.sleeps) }

func nextRetirementTimer(t *testing.T, recorded *recordingClock) time.Duration {
	t.Helper()
	return waitCh(t, recorded.timerStarted, 2*time.Second, "retirement timer")
}

func newReconnectTestClient(t *testing.T, d *reconnectTestDriver, c clock.Clock, maxAttempts int, extra ...Option) *Client {
	t.Helper()
	cfg := testClientConfig(t)
	cfg.Broker.MaxReconnectAttempts = maxAttempts
	cfg.Lifecycle.DrainTimeout = 500 * time.Millisecond
	cfg.Lifecycle.HandlerGrace = 100 * time.Millisecond
	cfg.Lifecycle.CloseTimeout = 100 * time.Millisecond
	opts := append([]Option{WithDriver(d), WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))}, extra...)
	if c != nil {
		opts = append(opts, withClock(c))
	}
	client, err := New(context.Background(), cfg, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
}

// newReconnectTest is for a synctest bubble. The backoff has no jitter, so the attempts of a
// reconnect wait 500ms, 1s, 2s and so on.
func newReconnectTest(t *testing.T, maxAttempts int, extra ...Option) (*reconnectTestDriver, *Client) {
	t.Helper()
	d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 16)}
	client := newReconnectTestClient(t, d, nil, maxAttempts, extra...)
	client.reconnectRandom = func() float64 { return 1 }
	return d, client
}

func newReconnectSupervisorTestClient() (*Client, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	return &Client{
		lifecycle:         lifecycleIn(lifecycle.Ready),
		reconnectRequests: make(chan reconnectRequest, 1),
		supervisorCtx:     ctx,
		supervisorCancel:  cancel,
		supervisorDone:    make(chan struct{}),
		attempt:           &rebuildAttempt{done: make(chan struct{})},
	}, cancel
}

func waitReconnectCondition(t *testing.T, condition func() bool) {
	t.Helper()
	waitUntil(t, 2*time.Second, condition)
}

func advanceReconnect(t *testing.T, c *recordingClock, d time.Duration, expectedSleeps int) {
	t.Helper()
	waitReconnectCondition(t, func() bool { return c.sleepCount() >= expectedSleeps })
	c.BlockUntil(1)
	c.Advance(d)
}

func reconnectSub(t *testing.T, client *Client, name string, fn HandlerFunc, modify ...func(*Subscription)) *Runner {
	t.Helper()
	sub := Subscription{
		Name: name, Topics: []string{"orders.created"}, Prefetch: 12, HandlerTimeout: 10 * time.Millisecond,
		Handlers: map[string]Handler{"orders.created": fn},
	}
	for _, m := range modify {
		m(&sub)
	}
	r, err := client.Subscribe(context.Background(), sub)
	require.NoError(t, err)
	return r
}

// namedRunner subscribes name to orders.created and counts the messages in handled.
func namedRunner(t *testing.T, client *Client, name string, handled *atomic.Int32) *Runner {
	return reconnectSub(t, client, name, func(context.Context, *Event) error {
		handled.Add(1)
		return nil
	})
}

func subscribeOrders(t *testing.T, client *Client) *Runner {
	return namedRunner(t, client, "orders", new(atomic.Int32))
}

func runnerState(r *Runner) lifecycle.State {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lifecycle == nil {
		return lifecycle.Starting
	}
	return r.lifecycle.State()
}

func clientState(c *Client) lifecycle.State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lifecycleLocked()
}

func consumerTransient(d *reconnectTestDriver, msg string) *driver.Error {
	return &driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindTransient, Err: errors.New(msg)}
}

func consumerFatal(msg string) *driver.Error {
	return &driver.Error{Driver: "reconnect-test", Op: "consumer", K: driver.KindFatal, Err: errors.New(msg)}
}

// goRun runs runner until the test ends, and returns Run's result.
func goRun(t *testing.T, runner *Runner) (<-chan error, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	return done, cancel
}

// startConsuming runs runner in a bubble until it consumes, and returns its consumer.
func startConsuming(t *testing.T, d *reconnectTestDriver, runner *Runner) (*reconnectTestConsumer, <-chan error, context.CancelFunc) {
	t.Helper()
	done, cancel := goRun(t, runner)
	consumer := <-d.created
	synctest.Wait()
	require.Equal(t, lifecycle.Ready, runnerState(runner))
	return consumer, done, cancel
}

func ordersMessage(t *testing.T, id string, settler driver.Settler) driver.InboundMessage {
	t.Helper()
	env := Envelope{SpecVersion: "1.0", ID: id, Source: "/test/orders", Type: "orders.created", Priority: PriorityMedium}
	headers, err := env.EncodeHeaders(CoreMaxHeaderBytes)
	require.NoError(t, err)
	return driver.InboundMessage{Destination: "brokerkit.test.orders.created.medium", Headers: headerSlice(headers), Settle: settler}
}

// requireHandles checks that the subscription handles a message that consumer receives now.
func requireHandles(t *testing.T, consumer *reconnectTestConsumer, handled *atomic.Int32) {
	t.Helper()
	before := handled.Load()
	settler := &stubDelivery{}
	consumer.send(ordersMessage(t, "message", settler))
	synctest.Wait()
	require.Equal(t, before+1, handled.Load())
	require.Equal(t, 1, settler.acks())
}

// startReconnect asks for a reconnect and returns once it waits in its first backoff.
func startReconnect(t *testing.T, client *Client) {
	t.Helper()
	require.NoError(t, client.requestReconnect(errors.New("connection lost"), 0))
	synctest.Wait()
	require.True(t, client.isReconnecting())
}

func requireFatal(t *testing.T, err error) {
	t.Helper()
	kind, ok := driver.Classify(err)
	require.True(t, ok && kind == driver.KindFatal, "%v", err)
}

func TestReconnectStartIsLoggedOnceForASharedAttempt(t *testing.T) {
	logs := captureProcessDefault(t)
	synctest.Test(t, func(t *testing.T) {
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&reconnectTestDriver{}))
		require.NoError(t, err)
		defer func() { _ = client.Close(context.Background()) }()
		results := make(chan error, 8)
		for range cap(results) {
			go func() { results <- client.awaitRebuild(context.Background(), errors.New("shared cause"), 1, nil) }()
		}
		synctest.Wait()
		// Epoch 0 names no connection, so nothing but the running attempt can absorb this request.
		require.NoError(t, client.requestReconnect(errors.New("late cause"), 0))
		for range cap(results) {
			require.NoError(t, <-results)
		}
		synctest.Wait() // a second attempt would start now
	})
	require.Equal(t, 1, strings.Count(logs.String(), "brokerkit reconnect started"), logs.String())
	require.Contains(t, logs.String(), "shared cause")
}

// Once a reconnect has given up, its error reaches everyone who depends on the connection: the
// runner that waited, a runner started later, publishers, Health, and the next request.
func TestReconnectThatGivesUpFailsItsUsers(t *testing.T) {
	rejected := &driver.Error{Driver: "reconnect-test", Op: "open", K: driver.KindFatal, Err: errors.New("credentials rejected")}
	for _, tc := range []struct {
		name    string
		budget  int
		openErr error
		lose    func(*testing.T, *reconnectTestDriver, *Client, *reconnectTestConsumer)
	}{
		{"fatal error", 0, rejected, func(t *testing.T, _ *reconnectTestDriver, client *Client, _ *reconnectTestConsumer) {
			startReconnect(t, client)
		}},
		{"fatal error before the last handler returned", 0, rejected, func(t *testing.T, _ *reconnectTestDriver, client *Client, consumer *reconnectTestConsumer) {
			client.reconnectRandom = func() float64 { return 0 } // fail at once, while the handler still runs
			consumer.send(ordersMessage(t, "slow", &stubDelivery{}))
			synctest.Wait()
			require.NoError(t, client.requestReconnect(errors.New("connection lost"), 0))
			synctest.Wait()
			require.False(t, client.isReconnecting(), "the reconnect has already failed")
		}},
		{"attempts exhausted", 1, nil, func(_ *testing.T, d *reconnectTestDriver, _ *Client, consumer *reconnectTestConsumer) {
			d.setFailConsumersWithError(1, errors.New("consumer refused"))
			consumer.sendError(consumerTransient(d, "disconnected"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, client := newReconnectTest(t, tc.budget)
				runner := reconnectSub(t, client, "orders", func(context.Context, *Event) error { <-time.After(5 * time.Millisecond); return nil })
				consumer, done, _ := startConsuming(t, d, runner)
				d.setFailOpensWithError(1, tc.openErr)
				tc.lose(t, d, client, consumer)

				runErr := <-done
				requireFatal(t, runErr)
				if tc.openErr != nil {
					require.ErrorIs(t, runErr, tc.openErr)
				}
				require.Equal(t, 2, d.OpenCount())
				require.Equal(t, lifecycle.Closed, runnerState(runner))
				require.Equal(t, lifecycle.Ready, clientState(client))
				health := client.Health(context.Background())
				require.ErrorIs(t, health, runErr)
				require.ErrorContains(t, health, "subscription orders failed")
				_, err := client.Publisher().Publish(context.Background(), "orders.created", "after")
				require.ErrorIs(t, err, runErr)
				require.Zero(t, d.connAt(0).producers.Load())
				require.ErrorIs(t, client.requestReconnect(errors.New("again"), 0), runErr)
				require.ErrorIs(t, client.awaitRebuild(context.Background(), errors.New("again"), 0, nil), runErr)

				late, _ := goRun(t, namedRunner(t, client, "late", new(atomic.Int32)))
				require.Same(t, runErr, <-late)
				require.Empty(t, d.created)
				require.NoError(t, client.Close(context.Background()))
			})
		})
	}
}

func TestRunnerPostRunDrainUsesGenerationContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		runner := subscribeOrders(t, client)
		type key struct{}
		done := make(chan error, 1)
		go func() { done <- runner.Run(context.WithValue(context.Background(), key{}, "run-value")) }()
		(<-d.created).close()
		require.NoError(t, <-done)
		require.NotNil(t, runner.settleCtx)
		require.Equal(t, "run-value", runner.settleCtx.Value(key{}))
		_, bounded := runner.settleCtx.Deadline()
		require.True(t, bounded)
	})
}

func TestFatalConsumerErrorStopsOnlyItsRunner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := newErrorHandlerRecorder()
		d, client := newReconnectTest(t, 0, WithErrorHandler(rec.handle))
		var handled atomic.Int32
		failing, healthy := subscribeOrders(t, client), namedRunner(t, client, "healthy", &handled)
		failed, failedDone, _ := startConsuming(t, d, failing)
		live, liveDone, _ := startConsuming(t, d, healthy)

		denied := consumerFatal("permission denied")
		failed.sendError(denied)
		require.ErrorIs(t, <-failedDone, denied)
		require.Equal(t, lifecycle.Failed, runnerState(failing))
		require.True(t, failed.closed.Load())
		synctest.Wait()
		require.Equal(t, 1, rec.count())
		require.ErrorContains(t, client.Health(context.Background()), "subscription orders failed")

		require.Equal(t, 1, d.OpenCount())
		require.False(t, client.isReconnecting())
		require.Equal(t, lifecycle.Ready, runnerState(healthy))
		requireHandles(t, live, &handled)
		require.Empty(t, liveDone)
	})
}

// The runner must keep reading Errors after a report it survives, or a later fatal error never
// arrives.
func TestFatalConsumerErrorAfterAReportFailsTheRunner(t *testing.T) {
	for _, kind := range []driver.Kind{driver.KindFatal, driver.KindNotFound, driver.KindPermission} {
		t.Run(kind.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rec := newErrorHandlerRecorder()
				d, client := newReconnectTest(t, 0, WithErrorHandler(rec.handle))
				runner := subscribeOrders(t, client)
				consumer, done, _ := startConsuming(t, d, runner)
				consumer.sendError(&driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindTooLarge, Err: errors.New("message too large")})
				synctest.Wait()
				require.Equal(t, 1, rec.count())
				require.Equal(t, lifecycle.Ready, runnerState(runner))

				fatal := &driver.Error{Driver: d.Name(), Op: "consumer", K: kind, Err: errors.New("refused")}
				consumer.sendError(fatal)
				require.ErrorIs(t, <-done, fatal)
				synctest.Wait()
				require.Equal(t, 2, rec.count())
				require.Equal(t, lifecycle.Failed, runnerState(runner))
				require.ErrorIs(t, client.Health(context.Background()), fatal)
				require.ErrorIs(t, client.Ready(context.Background()), fatal)
			})
		})
	}
}

// newRetirementTest returns a client that has published, so its first connection carries a producer.
func newRetirementTest(t *testing.T) (*reconnectTestDriver, *Client) {
	t.Helper()
	d, client := newReconnectTest(t, 0)
	publishSeed(t, client)
	return d, client
}

func publishSeed(t *testing.T, client *Client) {
	t.Helper()
	_, err := client.Publisher().Publish(context.Background(), "orders.created", "seed")
	require.NoError(t, err)
}

// reconnectNow replaces the connection. The old one may still be closing afterwards.
func reconnectNow(t *testing.T, client *Client) {
	t.Helper()
	startReconnect(t, client)
	require.NoError(t, client.awaitRebuild(context.Background(), nil, 0, nil))
	for client.isReconnecting() { // the supervisor waits for the old connection up to CloseTimeout
		synctest.Sleep(10 * time.Millisecond)
	}
}

func keepConsumer(t *testing.T, client *Client, conn *reconnectTestConn) *reconnectTestConsumer {
	t.Helper()
	consumer, err := conn.Consumer(context.Background(), driver.ConsumerConfig{Group: "kept"})
	require.NoError(t, err)
	client.keepUnreleasedConsumer(consumer, 1)
	return consumer.(*reconnectTestConsumer)
}

func heldRetirementCount(client *Client) int {
	client.mu.Lock()
	defer client.mu.Unlock()
	return len(client.retirements)
}

func TestRetirementBackoffIsCapped(t *testing.T) {
	for retries, want := range map[int]time.Duration{
		0: 100 * time.Millisecond, 1: 200 * time.Millisecond, 9: 51200 * time.Millisecond,
		10: maxRetirementRetryInterval, 11: maxRetirementRetryInterval,
	} {
		require.Equal(t, want, retirementBackoff(retries, 100*time.Millisecond), "retry %d", retries)
	}
}

// A replaced connection closes in order: its producer, its consumers, then the connection itself.
func TestRetiredConnection(t *testing.T) {
	t.Run("hung close is joined by every Close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newRetirementTest(t)
			hung := newHoldGate(t)
			d.connAt(0).onClose = hung.hold
			reconnectNow(t, client)
			require.Equal(t, int32(1), d.connAt(0).producerCloses.Load())
			require.ErrorIs(t, client.Close(context.Background()), context.DeadlineExceeded)
			require.Equal(t, []int{0}, d.closes())

			closed := make(chan error, 1)
			go func() { closed <- client.Close(context.Background()) }()
			synctest.Wait()
			require.Empty(t, closed)
			require.Equal(t, []int{0}, d.closes())
			hung.open()
			require.NoError(t, <-closed)
			require.Equal(t, []int{0, 1}, d.closes())
		})
	})
	t.Run("hung producers keep every connection owned", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newRetirementTest(t)
			kept := keepConsumer(t, client, d.connAt(0))
			first, second := newHoldGate(t), newHoldGate(t)
			d.connAt(0).onProducerClose = first.hold
			reconnectNow(t, client)
			publishSeed(t, client)
			d.connAt(1).onProducerClose = second.hold
			reconnectNow(t, client)
			publishSeed(t, client)
			require.Empty(t, d.closes())
			require.Zero(t, kept.releaseCalls.Load())

			second.open()
			synctest.Wait()
			require.Equal(t, []int{1}, d.closes())
			require.ErrorIs(t, client.Close(context.Background()), context.DeadlineExceeded)
			require.Equal(t, []int{1}, d.closes())
			require.Zero(t, d.connAt(2).producerCloses.Load())

			first.open()
			require.NoError(t, client.Close(context.Background()))
			require.Equal(t, []int{1, 0, 2}, d.closes())
			require.Equal(t, int32(1), kept.releaseCalls.Load())
			for i := range 3 {
				require.Equal(t, int32(1), d.connAt(i).producerCloses.Load(), "connection %d", i)
			}
		})
	})
	for _, stage := range []string{"producer", "consumer", "connection"} {
		// Each Close retries the failed stage once. The retry loop, which would do it after a
		// minute, has ended by then.
		t.Run("failed "+stage+" is retried by Close", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, client := newRetirementTest(t)
				client.config.Lifecycle.CloseTimeout = time.Minute
				old := d.connAt(0)
				kept := keepConsumer(t, client, old)
				failure := errors.New(stage + " refused")
				fail := failTimes(3, failure)
				switch stage {
				case "producer":
					old.onProducerClose = fail
				case "consumer":
					kept.onRelease = fail
				case "connection":
					old.onClose = fail
				}
				reconnectNow(t, client)
				publishSeed(t, client)
				requireAttempts := func(n int) {
					t.Helper()
					want := map[string][3]int{"producer": {n, 0, 0}, "consumer": {1, n, 0}, "connection": {1, 1, n}}[stage]
					require.Equal(t, want, [3]int{int(old.producerCloses.Load()), int(kept.releaseCalls.Load()), len(d.closes())})
					require.Zero(t, d.connAt(1).producerCloses.Load())
				}
				requireAttempts(1)
				for n := 2; n <= 3; n++ {
					require.ErrorIs(t, client.Close(context.Background()), failure)
					requireAttempts(n)
					synctest.Sleep(time.Hour)
					requireAttempts(n)
				}
				require.NoError(t, client.Close(context.Background()))
				require.True(t, old.closed.Load())
				require.True(t, d.connAt(1).closed.Load())
				require.Equal(t, 2, d.OpenCount())
			})
		})
	}
	t.Run("failed close is retried with growing waits", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newRetirementTest(t)
			fail := failTimes(3, errors.New("close refused"))
			var attempts []time.Time
			d.connAt(0).onClose = func(ctx context.Context) error {
				attempts = append(attempts, time.Now())
				return fail(ctx)
			}
			reconnectNow(t, client)
			require.Equal(t, 1, heldRetirementCount(client))
			synctest.Sleep(time.Hour)
			require.Zero(t, heldRetirementCount(client))
			var waits []time.Duration
			for i := range attempts[1:] {
				waits = append(waits, attempts[i+1].Sub(attempts[i]))
			}
			require.Equal(t, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond}, waits)
		})
	})
	t.Run("failed discarded producer is held and retried", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newRetirementTest(t)
			conn := d.connAt(0)
			producer, err := conn.Producer(context.Background(), driver.ProducerConfig{})
			require.NoError(t, err)
			conn.onProducerClose = failTimes(1, errors.New("producer refused"))
			closeDiscardedProducer(client, producer, 1, context.Background())
			require.Equal(t, 1, heldRetirementCount(client))
			require.Equal(t, int32(1), conn.producerCloses.Load())
			synctest.Sleep(100 * time.Millisecond)
			require.Zero(t, heldRetirementCount(client))
			require.Equal(t, int32(2), conn.producerCloses.Load())
		})
	})
	t.Run("Close joins a running retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newRetirementTest(t)
			d.connAt(0).onClose = func(context.Context) error { return errors.New("close refused") }
			reconnectNow(t, client)
			retry := newHoldGate(t)
			d.onConnClose(0, retry.hold)
			synctest.Sleep(100 * time.Millisecond)
			closed := make(chan error, 1)
			go func() { closed <- client.Close(context.Background()) }()
			synctest.Wait()
			require.Equal(t, []int{0, 0}, d.closes())
			retry.open()
			require.NoError(t, <-closed)
			require.Equal(t, []int{0, 0, 1}, d.closes())
		})
	})
	// At the ceiling an attempt is refused before it opens anything. Releasing one connection later
	// lowers the count but does not clear the failed state.
	t.Run("ceiling refuses the next reconnect", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logs logSink
			d, client := newReconnectTest(t, 0, WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
			publishSeed(t, client)
			client.config.Lifecycle.CloseTimeout = time.Minute
			for i := range retirementCeiling {
				d.connAt(i).onClose = func(context.Context) error { return errors.New("close refused") }
				reconnectNow(t, client)
				require.Equal(t, i+1, heldRetirementCount(client))
			}
			opens := d.OpenCount()
			require.Equal(t, retirementCeiling+1, opens)
			requireRefused := func() {
				t.Helper()
				require.ErrorIs(t, client.Health(context.Background()), errRetirementsExhausted)
				require.Equal(t, opens, d.OpenCount())
			}
			require.NoError(t, client.requestReconnect(errors.New("connection lost"), 0))
			synctest.Wait()
			requireRefused()
			require.Contains(t, logs.String(), "reconnect refused: retirement ceiling reached")
			_, err := client.Publisher().Publish(context.Background(), "orders.created", "refused")
			require.ErrorIs(t, err, errRetirementsExhausted)

			d.onConnClose(0, nil)
			synctest.Sleep(time.Minute)
			require.Equal(t, retirementCeiling-1, heldRetirementCount(client))
			require.True(t, d.connAt(0).closed.Load())
			requireRefused()
		})
	})
}

// A drain lets a running handler finish. One that outlasts the grace period is cancelled, and its
// message moves to the retry destination.
func TestDrainGivesTheHandlerItsGrace(t *testing.T) {
	for _, tc := range []struct {
		name         string
		grace, needs time.Duration
		copies       []string
	}{
		{"finishes in time", 100 * time.Millisecond, 50 * time.Millisecond, nil},
		{"outlasts the grace", 100 * time.Millisecond, time.Hour, []string{"brokerkit.test.orders.created.orders.medium.retry.1"}},
		{"a grace as long as the drain takes nothing from the handler", 500 * time.Millisecond, 50 * time.Millisecond, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				producer, consumer := &stubProducer{}, newStubConsumer()
				cfg := testClientConfig(t)
				cfg.Lifecycle.DrainTimeout, cfg.Lifecycle.HandlerGrace = 500*time.Millisecond, tc.grace
				client, err := New(context.Background(), cfg, WithDriver(&stubDriver{conn: &stubConn{producer: producer, consumer: consumer}}))
				require.NoError(t, err)
				defer func() { _ = client.Close(context.Background()) }()
				var handlerErr error
				runner := reconnectSub(t, client, "orders", func(ctx context.Context, _ *Event) error {
					select {
					case <-time.After(tc.needs):
					case <-ctx.Done():
						handlerErr = ctx.Err()
					}
					return handlerErr
				}, func(s *Subscription) {
					s.HandlerTimeout = 450 * time.Millisecond
					s.Retry = RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Second}}
				})
				done, _ := goRun(t, runner)
				settler := &stubDelivery{}
				consumer.messages <- ordersMessage(t, "in-flight", settler)
				synctest.Wait()
				require.NoError(t, runner.Drain(context.Background()))
				require.NoError(t, <-done)
				require.Equal(t, 1, settler.acks())
				require.Empty(t, settler.nacks())
				var copies []string
				for _, batch := range producer.published() {
					copies = append(copies, batch[0].Destination)
				}
				require.Equal(t, tc.copies, copies)
				require.Equal(t, tc.copies != nil, handlerErr != nil)
			})
		})
	}
}

// The reconnect that another runner caused cancels the open that a repair was waiting for. The
// victim keeps running and opens on the new connection.
// The driver may take longer to notice the cancellation than the whole reconnect needs. The runner was
// abandoned all the same, so the error of the open is not its own.
func TestReconnectCancelsAConsumerOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		var causingHandled, victimHandled atomic.Int32
		_, causingDone, _ := startConsuming(t, d, namedRunner(t, client, "causing", &causingHandled))
		victim, victimDone, _ := startConsuming(t, d, namedRunner(t, client, "victim", &victimHandled))
		cancelled := false
		d.consumerOpenHook = func(ctx context.Context, group string) error {
			if group != "victim" || cancelled {
				return nil
			}
			<-ctx.Done()
			cancelled = true
			<-time.After(time.Second)
			return &driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindTransient, Err: ctx.Err()}
		}
		victim.sendError(consumerTransient(d, "victim disconnected"))
		synctest.Wait()
		start := time.Now()
		require.NoError(t, client.awaitRebuild(context.Background(), errors.New("causing reconnect"), 0, nil))
		require.Equal(t, 500*time.Millisecond, time.Since(start))
		handled := map[string]*atomic.Int32{"causing": &causingHandled, "victim": &victimHandled}
		for range handled {
			consumer := <-d.created
			require.Same(t, d.connAt(1), consumer.conn)
			requireHandles(t, consumer, handled[consumer.group])
		}
		require.True(t, cancelled)
		require.Equal(t, 2, d.OpenCount())
		require.NoError(t, client.Health(context.Background()))
		require.Empty(t, causingDone)
		require.Empty(t, victimDone)
	})
}

// No consumer may stay on a connection that is being replaced, whenever its open began.
func TestConsumerOpenAroundAReconnect(t *testing.T) {
	t.Run("runner started during the reconnect waits for the new connection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newReconnectTest(t, 0)
			startReconnect(t, client)
			done, _ := goRun(t, subscribeOrders(t, client))
			synctest.Wait()
			require.Empty(t, d.created)
			consumer := <-d.created
			require.Same(t, d.connAt(1), consumer.conn)
			require.Empty(t, d.connAt(0).configs)
			require.Empty(t, done)
		})
	})
	// The reconnect has already abandoned this runner when the open returns, so only the runner
	// itself can release the consumer.
	t.Run("consumer opened as the reconnect begins is released", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newReconnectTest(t, 0)
			runner := subscribeOrders(t, client)
			consumer, done, _ := startConsuming(t, d, runner)
			asked := false
			d.consumerOpenHook = func(context.Context, string) error {
				if !asked {
					asked = true
					go func() { _ = client.requestReconnect(errors.New("open lost the connection"), 0) }()
					<-time.After(10 * time.Millisecond) // the reconnect is in its backoff
				}
				return nil
			}
			consumer.sendError(consumerTransient(d, "disconnected"))
			stale := <-d.created
			require.Same(t, d.connAt(0), stale.conn)
			live := <-d.created
			require.Same(t, d.connAt(1), live.conn)
			synctest.Wait()
			require.True(t, stale.closed.Load())
			require.True(t, d.connAt(0).closed.Load())
			require.Equal(t, 2, d.OpenCount())
			require.Same(t, live, runner.consumer)
			require.Empty(t, done)
		})
	})
	// The connection is swapped after the runner captured it and before the consumer is admitted.
	// The runner repairs this itself, so it is a debug entry and not a Health failure.
	t.Run("consumer opened across the swap is discarded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logs logSink
			d, client := newReconnectTest(t, 0, WithLogger(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))))
			var handled atomic.Int32
			consumer, done, _ := startConsuming(t, d, namedRunner(t, client, "orders", &handled))
			d.consumerOpenHook = func(ctx context.Context, _ string) error {
				if d.OpenCount() == 1 {
					replacement, err := d.Open(ctx, driver.Config{})
					if err != nil {
						return err
					}
					client.mu.Lock()
					client.current = currentConnection{conn: replacement, epoch: client.current.epoch + 1}
					client.mu.Unlock()
				}
				return nil
			}
			consumer.sendError(consumerTransient(d, "disconnected"))
			stale, live := <-d.created, <-d.created
			require.Same(t, d.connAt(0), stale.conn)
			require.Same(t, d.connAt(1), live.conn)
			require.True(t, stale.closed.Load())
			requireHandles(t, live, &handled)
			require.Equal(t, 1, strings.Count(logs.String(), "brokerkit consumer discarded after the connection was replaced"))
			for _, want := range []string{"level=DEBUG", "subscription=orders", "opened_epoch=1", "current_epoch=2"} {
				require.Contains(t, logs.String(), want)
			}
			require.NoError(t, client.Health(context.Background()))
			require.Empty(t, done)
		})
	})
}

func TestPublishAroundAReconnect(t *testing.T) {
	encoding := func() blockingCodec {
		return blockingCodec{encodeStarted: make(chan struct{}), encodeStartedOnce: make(chan struct{}), encodeRelease: make(chan struct{})}
	}
	publish := func(client *Client) <-chan error {
		done := make(chan error, 1)
		go func() { _, err := client.Publisher().Publish(context.Background(), "orders.created", "x"); done <- err }()
		return done
	}
	requireReconnecting := func(t *testing.T, err error) {
		t.Helper()
		require.ErrorIs(t, err, errClientReconnecting)
		kind, ok := driver.Classify(err)
		require.True(t, ok && kind == driver.KindTransient)
	}
	// If the second publish counted as running, callers retrying in a loop could keep the reconnect
	// from ever starting.
	t.Run("refused at entry while an earlier publish is encoding", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			codec := encoding()
			d, client := newReconnectTest(t, 0, WithCodec(codec))
			first := publish(client)
			<-codec.encodeStarted
			startReconnect(t, client)
			second := publish(client)
			synctest.Wait()
			require.Len(t, second, 1)
			requireReconnecting(t, <-second)
			require.Empty(t, first)
			close(codec.encodeRelease)
			requireReconnecting(t, <-first)
			require.Zero(t, d.connAt(0).producers.Load())
		})
	})
	t.Run("refused after the connection it began on was replaced", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			codec := encoding()
			d, client := newReconnectTest(t, 0, WithCodec(codec))
			done := publish(client)
			<-codec.encodeStarted
			replacement, err := d.Open(context.Background(), driver.Config{})
			require.NoError(t, err)
			client.mu.Lock()
			client.current = currentConnection{conn: replacement, epoch: client.current.epoch + 1}
			client.mu.Unlock()
			close(codec.encodeRelease)
			requireReconnecting(t, <-done)
			require.Zero(t, d.connAt(0).producers.Load())
			require.Zero(t, d.connAt(1).producers.Load())
		})
	})
}

// A cancelled caller says nothing about the connection. A deadline does, because a broker that
// stopped confirming causes it, and so does a transport error even if the caller has cancelled.
func TestImpliesBrokenConnection(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancelExpired()
	for _, tc := range []struct {
		name  string
		ctx   context.Context
		cause error
		want  bool
	}{
		{"cancelled", cancelled, context.Canceled, false},
		{"deadline", expired, context.DeadlineExceeded, true},
		{"transport error of a cancelled caller", cancelled, errors.New("connection reset by peer"), true},
	} {
		err := &driver.Error{Driver: "test", Op: "publish", K: driver.KindTransient, Err: tc.cause}
		require.Equal(t, tc.want, impliesBrokenConnection(tc.ctx, err), tc.name)
	}
}

func TestReconnectBackoffHasJitterAndABudget(t *testing.T) {
	require.Equal(t, 30*time.Second, reconnectPolicy.DelayFor(100))
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 3)
		samples := []float64{0.25, 0.5, 0.75}
		client.reconnectRandom = func() float64 { next := samples[0]; samples = samples[1:]; return next }
		d.setFailOpens(3)
		last := time.Now()
		var waits []time.Duration
		d.openHook = func() { waits = append(waits, time.Since(last)); last = time.Now() }
		requireFatal(t, client.awaitRebuild(context.Background(), errors.New("connection lost"), 0, nil))
		require.Equal(t, []time.Duration{125 * time.Millisecond, 500 * time.Millisecond, 1500 * time.Millisecond}, waits)
	})
}

func TestCloseDuringAReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, client := newReconnectTest(t, 0)
		startReconnect(t, client)
		require.ErrorContains(t, client.Health(context.Background()), "client is reconnecting")
		require.Equal(t, lifecycle.Ready, clientState(client))
		require.NoError(t, client.Close(context.Background()))
		require.ErrorIs(t, client.awaitRebuild(context.Background(), nil, 0, nil), context.Canceled)
		<-client.supervisorDone
	})
}

func TestSubscriptionFailureRecording(t *testing.T) {
	t.Run("only a new start clears a failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newReconnectTest(t, 0)
			fail := func(cause error) {
				t.Helper()
				consumer, done, _ := startConsuming(t, d, subscribeOrders(t, client))
				consumer.sendError(cause)
				require.ErrorIs(t, <-done, cause)
				require.ErrorIs(t, client.Health(context.Background()), cause)
			}
			fail(consumerFatal("permission denied"))
			live := subscribeOrders(t, client)
			startConsuming(t, d, live)
			require.NoError(t, client.Health(context.Background()))

			quota := consumerFatal("quota exceeded")
			fail(quota)
			reconnectNow(t, client)
			synctest.Wait()
			require.Equal(t, lifecycle.Ready, runnerState(live))
			require.ErrorIs(t, client.Health(context.Background()), quota)
		})
	})
	refused := errors.New("open refused")
	for _, tc := range []struct {
		name    string
		openErr error
		stop    func(*Client, context.CancelFunc) error
		health  string // "" when Health passes
		failed  bool
	}{
		{"open refused", refused, func(*Client, context.CancelFunc) error { return nil }, "subscription orders failed", true},
		{"caller cancelled", context.Canceled, func(_ *Client, cancel context.CancelFunc) error { cancel(); return nil }, "", false},
		{"client closed", context.Canceled, func(c *Client, _ context.CancelFunc) error { return c.Close(context.Background()) }, "closed", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, client := newReconnectTest(t, 0)
				d.consumerOpenHook = func(ctx context.Context, _ string) error {
					if !tc.failed {
						<-ctx.Done()
					}
					return tc.openErr
				}
				done, cancel := goRun(t, subscribeOrders(t, client))
				synctest.Wait()
				require.NoError(t, tc.stop(client, cancel))
				<-done
				if tc.health == "" {
					require.NoError(t, client.Health(context.Background()))
				} else {
					require.ErrorContains(t, client.Health(context.Background()), tc.health)
				}
				require.Equal(t, tc.failed, client.failedSubscriptions["orders"].err != nil)
			})
		})
	}
	t.Run("second Run is refused", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newReconnectTest(t, 0)
			runner := subscribeOrders(t, client)
			startConsuming(t, d, runner)
			require.ErrorContains(t, runner.Run(context.Background()), "already running")
			require.NoError(t, client.Health(context.Background()))
			require.Empty(t, client.failedSubscriptions)
		})
	})
	// The failed runner's teardown is held while a second runner of the same name starts. The late
	// exit must neither mark the live name failed nor overwrite a newer failure.
	for _, newerFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("late exit after a newer runner started, newer fails %v", newerFails), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, client := newReconnectTest(t, 0)
				client.config.Lifecycle.CloseTimeout = time.Hour
				old, oldDone, _ := startConsuming(t, d, subscribeOrders(t, client))
				stop := newHoldGate(t)
				old.onStop = stop.hold
				denied, quota := consumerFatal("permission denied"), consumerFatal("quota exceeded")
				old.sendError(denied)
				<-stop.entered
				require.ErrorIs(t, client.Health(context.Background()), denied)
				newer, newerDone, _ := startConsuming(t, d, subscribeOrders(t, client))
				require.NoError(t, client.Health(context.Background()))
				if newerFails {
					newer.sendError(quota)
					require.ErrorIs(t, <-newerDone, quota)
				}
				stop.open()
				require.ErrorIs(t, <-oldDone, denied)
				health := client.Health(context.Background())
				if newerFails {
					require.ErrorIs(t, health, quota)
					require.NotErrorIs(t, health, denied)
				} else {
					require.NoError(t, health)
				}
			})
		})
	}
}

func TestReconnectRebuildsEverySubscription(t *testing.T) {
	// One release fails, so the reconnect must go on to the other runner and retry the release
	// later. The connection refuses to close before that.
	t.Run("after a failed release and a slow open", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logs logSink
			d, client := newReconnectTest(t, 0, WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
			var alphaHandled, betaHandled atomic.Int32
			alpha, alphaDone, _ := startConsuming(t, d, namedRunner(t, client, "alpha", &alphaHandled))
			_, betaDone, _ := startConsuming(t, d, namedRunner(t, client, "beta", &betaHandled))
			alpha.onRelease = failTimes(1, errors.New("release refused"))
			slow := newHoldGate(t)
			d.consumerOpenHook = func(_ context.Context, group string) error {
				if group == "beta" {
					slow.pass()
				}
				return nil
			}
			reconnectNow(t, client)
			<-slow.entered
			require.NoError(t, client.Health(context.Background()))
			require.True(t, d.connAt(0).closed.Load())
			slow.open()
			handled := map[string]*atomic.Int32{"alpha": &alphaHandled, "beta": &betaHandled}
			for range handled {
				consumer := <-d.created
				require.Same(t, d.connAt(1), consumer.conn)
				requireHandles(t, consumer, handled[consumer.group])
			}
			require.Equal(t, 2, d.OpenCount())
			require.Empty(t, alphaDone)
			require.Empty(t, betaDone)
			require.NoError(t, client.Health(context.Background()))
			for _, want := range []string{"level=WARN", "subscription=alpha", "release refused"} {
				require.Contains(t, logs.String(), want)
			}
		})
	})
	t.Run("after the first new connection failed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logs logSink
			d, client := newReconnectTest(t, 0, WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
			var handled atomic.Int32
			consumer, _, _ := startConsuming(t, d, namedRunner(t, client, "orders", &handled))
			d.setFailConsumersWithError(1, errors.New("consumer unavailable"))
			d.setFailOpens(1)
			consumer.sendError(consumerTransient(d, "disconnected"))
			requireHandles(t, <-d.created, &handled)
			require.Equal(t, 3, d.OpenCount())
			require.Equal(t, 1, strings.Count(logs.String(), "brokerkit reconnect started"))
			require.Contains(t, logs.String(), "consumer unavailable", "the log names what the runner reported")
			require.NoError(t, client.Health(context.Background()))
		})
	})
}

func TestRunnersWaitingForAReconnectStop(t *testing.T) {
	t.Run("on their drain", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newReconnectTest(t, 0)
			startReconnect(t, client)
			waiting := subscribeOrders(t, client)
			done, _ := goRun(t, waiting)
			synctest.Wait()
			start := time.Now()
			require.NoError(t, waiting.Drain(context.Background()))
			require.NoError(t, <-done)
			require.Zero(t, time.Since(start))
			require.Empty(t, d.created)
		})
	})
	t.Run("when their context ends", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newReconnectTest(t, 0)
			startReconnect(t, client)
			start := time.Now()
			done, cancel := goRun(t, subscribeOrders(t, client))
			synctest.Wait()
			cancel()
			<-done
			require.Zero(t, time.Since(start))
			require.Empty(t, d.created)
			require.ErrorIs(t, client.awaitRebuild(canceledContext(), nil, 0, nil), context.Canceled)
		})
	})
	t.Run("when the supervisor ends", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newReconnectTest(t, 0)
			causing, causingDone, _ := startConsuming(t, d, namedRunner(t, client, "causing", new(atomic.Int32)))
			_, victimDone, _ := startConsuming(t, d, namedRunner(t, client, "victim", new(atomic.Int32)))
			d.setFailConsumersWithError(1, errors.New("consumer refused"))
			causing.sendError(consumerTransient(d, "disconnected"))
			synctest.Wait()
			require.True(t, client.isReconnecting())
			client.supervisorCancel()
			<-causingDone
			<-victimDone
			<-client.supervisorDone
			require.False(t, client.isReconnecting())
		})
	})
}

// The backoff starts only after every runner gave its consumer back.
func TestReconnectWaitsForAnAbandonedRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		consumer, _, _ := startConsuming(t, d, subscribeOrders(t, client))
		consumer.onRelease = func(context.Context) error { <-time.After(50 * time.Millisecond); return nil }
		start := time.Now()
		var opened time.Duration
		d.openHook = func() { opened = time.Since(start) }
		reconnectNow(t, client)
		require.Equal(t, 550*time.Millisecond, opened)
		require.True(t, d.connAt(0).closed.Load())
	})
}

func TestReconnectReplaysTopology(t *testing.T) {
	// A handler still running at the swap publishes its retry copy on the new connection before its
	// runner reopens there, and a driver learns delayed destinations only from EnsureTopology. These
	// runners never run, so only the reconnect can make that call. A refused subscription must not
	// keep the client off the new connection: its own runner reports the refusal when it reopens.
	t.Run("of the other subscriptions when one is refused", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newReconnectTest(t, 0)
			retried := func(s *Subscription) {
				s.Retry = RetryConfig{MaxAttempts: 2, InitialInterval: 250 * time.Millisecond}
			}
			orders := reconnectSub(t, client, "orders", nil, retried)
			reconnectSub(t, client, "billing", nil, retried, func(s *Subscription) {
				s.Topics, s.Handlers = []string{"billing.charged"}, map[string]Handler{"billing.charged": HandlerFunc(nil)}
			})
			d.refuseTopology = func(spec driver.TopologySpec) error {
				for _, dest := range spec.Destinations {
					if strings.Contains(dest.Name, "billing") {
						return &driver.Error{Driver: d.Name(), Op: "ensure_topology", K: driver.KindFatal, Err: errors.New("precondition failed")}
					}
				}
				return nil
			}
			reconnectNow(t, client)
			require.Same(t, d.connAt(1), client.current.conn)
			require.Equal(t, uint64(2), client.current.epoch)
			require.False(t, d.connAt(1).closed.Load())
			ensured := map[string]bool{}
			for _, spec := range d.connAt(1).admin.ensureCalls {
				for _, dest := range spec.Destinations {
					ensured[dest.Name] = true
				}
			}
			delayed := 0
			for _, dest := range subscriptionTopologySpecs(client.effective, client.source, orders.subscription).Destinations {
				require.True(t, ensured[dest.Name], "missing %q", dest.Name)
				if dest.Delay > 0 {
					delayed++
				}
			}
			require.NotZero(t, delayed)
		})
	})
	t.Run("of several subscriptions at once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const subscriptions = topologyReplayConcurrency + 2
			d, client := newReconnectTest(t, 0)
			replay := newHoldGate(t)
			var asked atomic.Int32
			d.refuseTopology = func(driver.TopologySpec) error { asked.Add(1); replay.pass(); return nil }
			for i := range subscriptions {
				namedRunner(t, client, fmt.Sprintf("orders-%d", i), nil)
			}
			startReconnect(t, client)
			<-replay.entered
			synctest.Wait()
			require.Equal(t, int32(topologyReplayConcurrency), asked.Load())
			replay.open()
			require.NoError(t, client.awaitRebuild(context.Background(), nil, 0, nil))
			require.Equal(t, int32(subscriptions), asked.Load())
		})
	})
}

// The capabilities change during the open's topology call. Caps and lanes must come from the plan
// made with the captured connection, or they would name destinations the consumer was never given.
func TestConsumerCapsAndLanesMatchDeclaredDestinations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		runner := reconnectSub(t, client, "orders", nil, func(s *Subscription) {
			s.Priorities = []Priority{PriorityHigh, PriorityLow}
			s.Retry = RetryConfig{MaxAttempts: 2, InitialInterval: 250 * time.Millisecond}
		})
		d.connAt(0).admin.refuse = func(driver.TopologySpec) error {
			client.mu.Lock()
			defer client.mu.Unlock()
			client.effective.Fanout = driver.FanoutAtPublish
			return nil
		}
		startConsuming(t, d, runner)
		cfg := d.connAt(0).configs[0]
		for dest := range cfg.PerDestination {
			require.Contains(t, cfg.Destinations, dest)
		}
		lanes := runner.currentPlan().lanes
		require.NotEmpty(t, lanes)
		scheduler, err := newRunnerScheduler(runner)
		require.NoError(t, err)
		for _, lane := range lanes {
			require.Contains(t, cfg.Destinations, lane.destination)
			require.NoError(t, scheduler.Enqueue(lane.id, sched.Item{}))
		}
		for _, lane := range newPromotionLimiter(runner).lanes {
			require.Contains(t, cfg.Destinations, lane.destination)
		}
	})
}

// A draining runner is leaving, so its failed consumer release must not rebuild
// the connection the client's other runners are using.
func TestDrainingRunnerDoesNotRequestReconnect(t *testing.T) {
	client, cancel := newReconnectSupervisorTestClient()
	defer cancel()
	drain := make(chan struct{})
	close(drain)
	require.ErrorIs(t, client.awaitRebuild(context.Background(), errors.New("release failed"), 0, drain), errRunnerDraining)
	require.Empty(t, client.reconnectRequests)
	require.False(t, client.isReconnecting())
}

// A drain can arrive while the runner waits for a failed consumer's release. The runner then
// leaves: it neither opens another consumer nor rebuilds the connection, and Drain and Run report a
// release that failed. The repair owns the teardown, so the drain joins it and calls no Stop.
func TestDrainDuringARepairRelease(t *testing.T) {
	for _, want := range []error{nil, errors.New("release refused")} {
		t.Run(fmt.Sprintf("release error %v", want), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, client := newReconnectTest(t, 0)
				runner := subscribeOrders(t, client)
				consumer, done, _ := startConsuming(t, d, runner)
				release, fail := newHoldGate(t), failTimes(1, want)
				consumer.onRelease = func(ctx context.Context) error { release.pass(); return fail(ctx) }
				consumer.sendError(consumerTransient(d, "disconnected"))
				<-release.entered

				drained := make(chan error, 1)
				go func() { drained <- runner.Drain(context.Background()) }()
				synctest.Wait()
				require.Empty(t, drained)
				release.open()
				require.ErrorIs(t, <-drained, want)
				require.ErrorIs(t, <-done, want)
				requireTeardowns(t, consumer, 0, 1)
				if want == nil {
					require.Equal(t, lifecycle.Closed, runnerState(runner))
				}
				require.Empty(t, d.created, "a draining runner opened another consumer")
				require.Equal(t, 1, d.OpenCount())
				require.False(t, client.isReconnecting())
				require.NoError(t, client.Close(context.Background()))
				require.True(t, consumer.closed.Load(), "Close must finish a release the drain could not")
			})
		})
	}
}

// A request that no supervisor will serve fails instead of leaving its caller waiting.
func TestReconnectRequestAfterSupervisorExit(t *testing.T) {
	client, cancel := newReconnectSupervisorTestClient()
	client.current.epoch = 7
	parked := client.attempt.done
	cancel()
	require.ErrorIs(t, client.requestReconnect(errors.New("failed"), 7), context.Canceled, "before the supervisor sees it")
	client.reconnectSupervisor()
	waitSignal(t, parked, time.Second, "supervisor exit wake")
	require.ErrorIs(t, client.requestReconnect(errors.New("failed"), 7), context.Canceled)
	require.ErrorIs(t, client.awaitRebuild(context.Background(), errors.New("failed"), 7, nil), context.Canceled)
}

func TestReconnectRequestRacingCloseNeverStrandsAWaiter(t *testing.T) {
	for range 3000 {
		client, cancel := newReconnectSupervisorTestClient()
		client.current.epoch = 7
		client.options.clock = clock.NewReal()
		client.reconnectRandom = func() float64 { return 1 }
		go client.reconnectSupervisor()
		done := make(chan error, 4)
		for range cap(done) {
			go func() { done <- client.awaitRebuild(context.Background(), errors.New("lost"), 7, nil) }()
		}
		cancel() // harsher than Close, which also leaves Ready under the same lock
		for range cap(done) {
			require.Error(t, waitCh(t, done, 5*time.Second, "awaitRebuild"))
		}
		<-client.supervisorDone
	}
}

// Nothing else owns a new connection that the attempt could not install, so the attempt closes it on
// a context that is still live. If that fails, Client.Close retries it before the current connection.
func TestReplacementThatIsNotInstalledIsClosed(t *testing.T) {
	for _, reason := range []string{"publisher topology fails", "subscription topology fails", "client closes"} {
		for _, closeErr := range []error{nil, errors.New("close refused")} {
			t.Run(fmt.Sprintf("%s, close error %v", reason, closeErr), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var options []Option
					if reason == "publisher topology fails" {
						options = append(options, WithPublishTopics("orders.created"))
					}
					d, client := newReconnectTest(t, 0, options...)
					if reason != "publisher topology fails" {
						subscribeOrders(t, client)
					}
					opening := newHoldGate(t)
					d.openHook = opening.pass
					fail := failTimes(1, closeErr)
					var contexts []error
					d.refuseTopology = func(driver.TopologySpec) error {
						d.connAt(1).onClose = func(ctx context.Context) error {
							contexts = append(contexts, ctx.Err())
							return fail(ctx)
						}
						if reason == "client closes" {
							return nil
						}
						return errors.New("topology refused")
					}
					startReconnect(t, client)
					<-opening.entered
					if reason == "client closes" {
						ctx, cancel := context.WithCancel(context.Background())
						cancel()
						require.Error(t, client.Close(ctx))
						require.Equal(t, lifecycle.Aborted, clientState(client))
					}
					opening.open()
					synctest.Wait()
					require.Equal(t, []int{1}, d.closes())
					require.Equal(t, []error{nil}, contexts)
					require.Equal(t, uint64(1), client.current.epoch)
					client.supervisorCancel()
					<-client.supervisorDone
					require.NoError(t, client.Close(context.Background()))
					want := []int{1, 0}
					if closeErr != nil {
						want = []int{1, 1, 0}
					}
					require.Equal(t, want, d.closes())
				})
			})
		}
	}
}

// Shutdown ends the supervisor while the attempt is inside the driver. On the supervisor's context,
// a driver that returns early when cancelled would leave the old connection up.
func TestRetiredConnectionClosesOnALiveContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		opening := newHoldGate(t)
		d.openHook = opening.pass
		var closeErr error
		d.connAt(0).onClose = func(ctx context.Context) error { closeErr = ctx.Err(); return nil }
		startReconnect(t, client)
		<-opening.entered
		client.supervisorCancel()
		opening.open()
		<-client.supervisorDone
		require.Equal(t, []int{0}, d.closes())
		require.True(t, d.connAt(0).closed.Load())
		require.NoError(t, closeErr)
		require.Equal(t, uint64(2), client.current.epoch)
	})
}

// A replacement's Close ignores its context. The bound frees the supervisor for the next attempt. It
// ends neither the hung Close nor the client's ownership of that connection.
func TestHungReplacementCloseKeepsSupervisorBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		subscribeOrders(t, client)
		hung, next := newHoldGate(t), newHoldGate(t)
		var closeCtx context.Context
		d.refuseTopology = func(driver.TopologySpec) error {
			d.connAt(1).onClose = func(ctx context.Context) error { closeCtx = ctx; hung.pass(); return nil }
			return errors.New("topology refused")
		}
		d.openHook = func() {
			if d.OpenCount() == 3 {
				next.pass()
			}
		}
		startReconnect(t, client)
		<-hung.entered
		require.NoError(t, closeCtx.Err())
		start := time.Now()
		<-next.entered
		require.Equal(t, 1100*time.Millisecond, time.Since(start), "the close timeout and the second backoff")
		require.ErrorIs(t, closeCtx.Err(), context.Canceled)
		d.setFailOpens(1)
		client.supervisorCancel()
		next.open()
		<-client.supervisorDone

		require.ErrorIs(t, client.Close(context.Background()), context.DeadlineExceeded)
		require.Equal(t, []int{1}, d.closes())
		hung.open()
		require.NoError(t, client.Close(context.Background()))
		require.Equal(t, []int{1, 0}, d.closes())
	})
}

// The reconnect may still use its connections, so none is closed before it ends.
func TestCloseGivesUpOnAReconnectThatHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		open := newHoldGate(t)
		d.openHook = open.pass
		startReconnect(t, client)
		<-open.entered
		err := client.Close(context.Background())
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "reconnect phase")
		require.Empty(t, d.closes())
		open.open()
		require.NoError(t, client.Close(context.Background()))
		require.Equal(t, []int{1, 0}, d.closes())
	})
}
