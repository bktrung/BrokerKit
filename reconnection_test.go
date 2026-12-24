package brokerkit

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
	"github.com/bktrung/brokerkit/internal/sched"
)

type reconnectTestDriver struct {
	mu               sync.Mutex
	opens            int
	failOpens        int
	openErr          error
	failConsumers    int
	consumerErr      error
	publishErr       error
	consumerOpenHook func(context.Context, string) error
	connections      []*reconnectTestConn
	created          chan *reconnectTestConsumer
	prefetches       []int
	consumerConfigs  []driver.ConsumerConfig
	refuseTopology   func(driver.TopologySpec) error
	// Holds the first connection's Close, like a teardown hung on a dead broker.
	firstCloseGate       chan struct{}
	firstCloseEntered    atomic.Bool
	newConnCloseFailures int
	newConnCloseErr      error
}

func (d *reconnectTestDriver) Name() string { return "reconnect-test" }
func (d *reconnectTestDriver) Capabilities() driver.Capabilities {
	return driver.Capabilities{PerMessageAck: true, NativeDeliveryCount: true}
}

func (d *reconnectTestDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.opens++
	if d.opens > 1 && d.failOpens > 0 {
		d.failOpens--
		if d.openErr != nil {
			return nil, d.openErr
		}
		return nil, &driver.Error{Driver: d.Name(), Op: "open", K: driver.KindTransient, Err: errors.New("open failed")}
	}
	admin := &reconnectTestAdmin{}
	if d.opens > 1 {
		admin.refuse = d.refuseTopology
	}
	conn := &reconnectTestConn{driver: d, admin: admin}
	if d.newConnCloseFailures > 0 {
		conn.closeFailures, conn.closeErr = d.newConnCloseFailures, d.newConnCloseErr
	}
	d.connections = append(d.connections, conn)
	return conn, nil
}

func (d *reconnectTestDriver) OpenCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.opens
}

func (d *reconnectTestDriver) prefetchesSnapshot() []int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]int(nil), d.prefetches...)
}

func (d *reconnectTestDriver) setFailOpens(n int) { d.setFailOpensWithError(n, nil) }

func (d *reconnectTestDriver) setFailOpensWithError(n int, e error) {
	d.mu.Lock()
	d.failOpens, d.openErr = n, e
	d.mu.Unlock()
}

func (d *reconnectTestDriver) setPublishError(e error) { d.mu.Lock(); d.publishErr = e; d.mu.Unlock() }

func (d *reconnectTestDriver) publishError() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.publishErr
}

func (d *reconnectTestDriver) setFailConsumers(n int) { d.setFailConsumersWithError(n, nil) }

func (d *reconnectTestDriver) setFailConsumersWithError(n int, e error) {
	d.mu.Lock()
	d.failConsumers, d.consumerErr = n, e
	d.mu.Unlock()
}

func (d *reconnectTestDriver) connAt(i int) *reconnectTestConn {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.connections[i]
}

func (d *reconnectTestDriver) connCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.connections)
}

type reconnectTestConn struct {
	driver        *reconnectTestDriver
	admin         *reconnectTestAdmin
	closed        atomic.Bool
	producer      atomic.Int32
	openConsumers atomic.Int32
	openAtClose   atomic.Int32
	// Real drivers refuse to close a connection that still carries a consumer.
	refuseCloseWithConsumers atomic.Bool
	producerCloseCalls       atomic.Int32
	closeCalls               atomic.Int32
	producersAtClose         atomic.Int32
	previousOpenAtClose      atomic.Int32
	closeMu                  sync.Mutex
	producerGate             <-chan struct{}
	producerEntered          chan struct{}
	producerFailures         int
	producerErr              error
	closeFailures            int
	closeErr                 error
	closeGate                *attemptGate
	closeHook                func()
	closeContext             context.Context
	closeGateHold            *chan struct{}
	closeInFlight            atomic.Int32
}

func (c *reconnectTestConn) Capabilities() driver.Capabilities { return c.driver.Capabilities() }
func (*reconnectTestConn) BrokerInfo() driver.BrokerInfo {
	return driver.BrokerInfo{Kind: "reconnect-test", Version: "1"}
}
func (c *reconnectTestConn) Admin() driver.Admin      { return c.admin }
func (*reconnectTestConn) Ping(context.Context) error { return nil }

func (c *reconnectTestConn) Producer(context.Context, driver.ProducerConfig) (driver.Producer, error) {
	if c.closed.Load() {
		return nil, &driver.Error{Driver: c.driver.Name(), Op: "producer", K: driver.KindTransient, Err: errors.New("connection closed")}
	}
	c.producer.Add(1)
	return &reconnectTestProducer{conn: c}, nil
}

func (c *reconnectTestConn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	c.driver.mu.Lock()
	c.driver.prefetches = append(c.driver.prefetches, cfg.Prefetch)
	c.driver.consumerConfigs = append(c.driver.consumerConfigs, cfg)
	if c.driver.failConsumers > 0 {
		c.driver.failConsumers--
		err := c.driver.consumerErr
		c.driver.mu.Unlock()
		if err == nil {
			err = errors.New("consumer failed")
		}
		return nil, &driver.Error{Driver: c.driver.Name(), Op: "consumer", K: driver.KindTransient, Err: err}
	}
	openHook := c.driver.consumerOpenHook
	c.driver.mu.Unlock()
	if openHook != nil {
		if err := openHook(ctx, cfg.Group); err != nil {
			return nil, err
		}
	}
	if c.closed.Load() {
		return nil, &driver.Error{Driver: c.driver.Name(), Op: "consumer", K: driver.KindTransient, Err: errors.New("connection closed")}
	}
	consumer := &reconnectTestConsumer{conn: c, group: cfg.Group, messages: make(chan driver.InboundMessage, 8), errors: make(chan error, 8)}
	// Counted before the consumer is handed out, so whoever receives it already sees it in the
	// count.
	c.openConsumers.Add(1)
	select {
	case c.driver.created <- consumer:
	default:
	}
	return consumer, nil
}

func (c *reconnectTestConn) Close(ctx context.Context) error {
	c.closeCalls.Add(1)
	c.closeInFlight.Add(1)
	defer c.closeInFlight.Add(-1)
	c.closeMu.Lock()
	closeGate, closeHook, closeGateHold := c.closeGate, c.closeHook, c.closeGateHold
	c.closeContext = ctx
	c.closeMu.Unlock()
	if closeHook != nil {
		closeHook()
	}
	if closeGate != nil {
		closeGate.hold()
	}
	if closeGateHold != nil {
		<-*closeGateHold
	}
	c.driver.mu.Lock()
	gate := c.driver.firstCloseGate
	first := len(c.driver.connections) > 0 && c.driver.connections[0] == c
	for _, prev := range c.driver.connections {
		if prev == c {
			break
		}
		if !prev.closed.Load() {
			c.previousOpenAtClose.Add(1)
		}
	}
	c.driver.mu.Unlock()
	if gate != nil && first {
		c.driver.firstCloseEntered.Store(true)
		<-gate
	}
	c.producersAtClose.Store(c.producer.Load())
	c.closeMu.Lock()
	if c.closeFailures > 0 {
		c.closeFailures--
		err := c.closeErr
		c.closeMu.Unlock()
		return err
	}
	c.closeMu.Unlock()
	c.openAtClose.Store(c.openConsumers.Load())
	if c.refuseCloseWithConsumers.Load() && c.openConsumers.Load() > 0 {
		return &driver.Error{Driver: c.driver.Name(), Op: "close", K: driver.KindTransient, Err: errors.New("connection still carries a consumer")}
	}
	c.closed.Store(true)
	return nil
}

type reconnectTestAdmin struct {
	ensures atomic.Int32
	mu      sync.Mutex
	specs   []driver.TopologySpec
	refuse  func(driver.TopologySpec) error
}

func (a *reconnectTestAdmin) EnsureTopology(_ context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	a.ensures.Add(1)
	if a.refuse != nil {
		if err := a.refuse(spec); err != nil {
			return driver.TopologyDiff{}, err
		}
	}
	a.mu.Lock()
	a.specs = append(a.specs, spec)
	a.mu.Unlock()
	return driver.TopologyDiff{}, nil
}

func (a *reconnectTestAdmin) ensuredDestinations() map[string]struct{} {
	a.mu.Lock()
	defer a.mu.Unlock()
	names := make(map[string]struct{})
	for _, spec := range a.specs {
		for _, dest := range spec.Destinations {
			names[dest.Name] = struct{}{}
		}
	}
	return names
}

func (*reconnectTestAdmin) DescribeTopology(context.Context, []string) (driver.TopologyState, error) {
	return driver.TopologyState{}, driver.ErrUnsupported
}

func (*reconnectTestAdmin) Purge(context.Context, string) (int64, error) {
	return 0, driver.ErrUnsupported
}

func (*reconnectTestAdmin) Prune(context.Context, []string) ([]driver.PruneResult, error) {
	return nil, driver.ErrUnsupported
}

type reconnectTestProducer struct {
	conn *reconnectTestConn
	once sync.Once
}

func (p *reconnectTestProducer) Publish(context.Context, ...driver.OutboundMessage) error {
	return p.conn.driver.publishError()
}

func (p *reconnectTestProducer) Close(context.Context) error {
	c := p.conn
	c.producerCloseCalls.Add(1)
	c.closeMu.Lock()
	gate, entered := c.producerGate, c.producerEntered
	c.producerEntered = nil
	failing := c.producerFailures > 0
	if failing {
		c.producerFailures--
	}
	err := c.producerErr
	c.closeMu.Unlock()
	if entered != nil {
		close(entered)
	}
	if gate != nil {
		<-gate
	}
	if failing {
		return err
	}
	p.once.Do(func() { c.producer.Add(-1) })
	return nil
}

type reconnectTestConsumer struct {
	conn            *reconnectTestConn
	group           string
	messages        chan driver.InboundMessage
	errors          chan error
	drainStarted    chan struct{}
	drainRelease    <-chan struct{}
	drainOnce       sync.Once
	once            sync.Once
	mu              sync.RWMutex
	closed          atomic.Bool
	releaseFailures int
	releaseErr      error
	stopHold        chan struct{}
	stopEntered     chan struct{}
	releaseHold     chan struct{}
	releaseEntered  chan struct{}
	releaseCalls    atomic.Int32
}

func (c *reconnectTestConsumer) Messages() <-chan driver.InboundMessage { return c.messages }
func (c *reconnectTestConsumer) Errors() <-chan error                   { return c.errors }
func (*reconnectTestConsumer) Pause(...string) error                    { return nil }
func (*reconnectTestConsumer) Resume(...string) error                   { return nil }
func (*reconnectTestConsumer) Lag(context.Context) (map[string]int64, error) {
	return nil, driver.ErrUnsupported
}

func (c *reconnectTestConsumer) Drain(context.Context) error {
	if c.drainStarted == nil {
		return nil
	}
	c.drainOnce.Do(func() { close(c.drainStarted) })
	<-c.drainRelease
	c.close()
	return nil
}

func (c *reconnectTestConsumer) holdGate(stop bool) (<-chan struct{}, func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	held, signal := make(chan struct{}), make(chan struct{})
	if stop {
		c.stopHold, c.stopEntered = held, signal
	} else {
		c.releaseHold, c.releaseEntered = held, signal
	}
	var once sync.Once
	return signal, func() { once.Do(func() { close(held) }) }
}

func (c *reconnectTestConsumer) holdStop() (<-chan struct{}, func())    { return c.holdGate(true) }
func (c *reconnectTestConsumer) holdRelease() (<-chan struct{}, func()) { return c.holdGate(false) }

func (c *reconnectTestConsumer) Stop(context.Context) error {
	c.mu.Lock()
	held, entered := c.stopHold, c.stopEntered
	c.stopHold, c.stopEntered = nil, nil
	c.mu.Unlock()
	if held != nil {
		close(entered)
		<-held
	}
	c.close()
	return nil
}

func (c *reconnectTestConsumer) Release(context.Context) error {
	c.releaseCalls.Add(1)
	if c.drainRelease != nil {
		return nil
	}
	c.mu.Lock()
	held, entered := c.releaseHold, c.releaseEntered
	c.releaseHold, c.releaseEntered = nil, nil
	failing := c.releaseFailures > 0
	var err error
	if failing {
		c.releaseFailures--
		err = c.releaseErr
	}
	c.mu.Unlock()
	if held != nil {
		close(entered)
		<-held
	}
	if failing {
		return err
	}
	c.close()
	return nil
}

func (c *reconnectTestConsumer) setFailRelease(n int, err error) {
	c.mu.Lock()
	c.releaseFailures, c.releaseErr = n, err
	c.mu.Unlock()
}

func (c *reconnectTestConsumer) close() {
	c.once.Do(func() {
		c.mu.Lock()
		c.closed.Store(true)
		close(c.messages)
		close(c.errors)
		c.mu.Unlock()
		if c.conn != nil {
			c.conn.openConsumers.Add(-1)
		}
	})
}

func (c *reconnectTestConsumer) sendError(err error) { c.errors <- err }
func (c *reconnectTestConsumer) send(msg driver.InboundMessage) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed.Load() {
		return false
	}
	c.messages <- msg
	return true
}

type reconnectTestSettler struct{}

func (*reconnectTestSettler) Ack(ctx context.Context) error { return ctx.Err() }

func (*reconnectTestSettler) Nack(ctx context.Context, _ driver.NackOptions) error { return ctx.Err() }

type recordingClock struct {
	*clock.Fake
	mu           sync.Mutex
	sleeps       []time.Duration
	sleepStarted chan chan struct{}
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
	started := c.sleepStarted
	c.mu.Unlock()
	var reg func()
	if started != nil {
		tok := make(chan struct{})
		reg = func() { close(tok); started <- tok }
	}
	return c.SleepWithRegistration(ctx, d, reg)
}

func (c *recordingClock) sleepCount() int { c.mu.Lock(); defer c.mu.Unlock(); return len(c.sleeps) }

func (c *recordingClock) sleepAt(i int) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sleeps[i]
}

func newReconnectTestClient(t *testing.T, d *reconnectTestDriver, c clock.Clock, maxAttempts int, extra ...Option) *Client {
	return newReconnectTestClientWithLogger(t, d, c, maxAttempts, slog.New(slog.NewTextHandler(io.Discard, nil)), extra...)
}

func newReconnectTestClientWithLogger(t *testing.T, d *reconnectTestDriver, c clock.Clock, maxAttempts int, logger *slog.Logger, extra ...Option) *Client {
	t.Helper()
	cfg := testClientConfig(t)
	cfg.Broker.MaxReconnectAttempts = maxAttempts
	cfg.Lifecycle.DrainTimeout = 500 * time.Millisecond
	cfg.Lifecycle.HandlerGrace = 100 * time.Millisecond
	cfg.Lifecycle.CloseTimeout = 100 * time.Millisecond
	if d != nil && d.newConnCloseFailures > 0 {
		cfg.Lifecycle.CloseTimeout = time.Minute
	}
	opts := []Option{WithDriver(d)}
	if logger != nil {
		opts = append(opts, WithLogger(logger))
	}
	opts = append(opts, extra...)
	if c != nil {
		opts = append(opts, withClock(c))
	}
	client, err := New(context.Background(), cfg, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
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

func assertReconnectStartedLog(t *testing.T, output string, cause error) {
	t.Helper()
	require.Equal(t, 1, strings.Count(output, "brokerkit reconnect started"), output)
	require.Contains(t, output, cause.Error())
}

func assertNoRecordedFailure(t *testing.T, client *Client, name string) {
	t.Helper()
	client.mu.Lock()
	defer client.mu.Unlock()
	require.NotContains(t, client.failedSubscriptions, name)
}

func reconnectSub(t *testing.T, client *Client, name, topic string, fn HandlerFunc, modify ...func(*Subscription)) *Runner {
	t.Helper()
	if fn == nil {
		fn = func(context.Context, *Event) error { return nil }
	}
	sub := Subscription{
		Name: name, Topics: []string{topic}, Prefetch: 12, HandlerTimeout: 10 * time.Millisecond,
		Handlers: map[string]Handler{topic: fn},
	}
	for _, m := range modify {
		m(&sub)
	}
	r, err := client.Subscribe(context.Background(), sub)
	require.NoError(t, err)
	return r
}

func subscribeOrders(t *testing.T, client *Client) *Runner {
	return reconnectSub(t, client, "orders", "orders.created", nil)
}

func namedRunner(t *testing.T, client *Client, name string, handled *atomic.Int32) *Runner {
	return reconnectSub(t, client, name, "orders.created", func(context.Context, *Event) error {
		handled.Add(1)
		return nil
	})
}

func runnerState(r *Runner) lifecycle.State {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lifecycle == nil {
		return lifecycle.Starting
	}
	return r.lifecycle.State()
}

func consumerTransient(d *reconnectTestDriver, msg string) *driver.Error {
	return &driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindTransient, Err: errors.New(msg)}
}

func startRunners(t *testing.T, d *reconnectTestDriver, runners map[string]*Runner) (map[string]*reconnectTestConsumer, map[string]chan error) {
	t.Helper()
	done := make(map[string]chan error, len(runners))
	for name, r := range runners {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		ch := make(chan error, 1)
		done[name] = ch
		go func(r *Runner, ctx context.Context, ch chan error) { ch <- r.Run(ctx) }(r, ctx, ch)
	}
	return waitConsumers(t, d, len(runners)), done
}

func waitConsumers(t *testing.T, d *reconnectTestDriver, count int) map[string]*reconnectTestConsumer {
	t.Helper()
	out := make(map[string]*reconnectTestConsumer, count)
	for len(out) < count {
		c := waitCh(t, d.created, 2*time.Second, "consumer open")
		out[c.group] = c
	}
	return out
}

func reconnectMessage(t *testing.T, id string, settler driver.Settler) driver.InboundMessage {
	t.Helper()
	env := Envelope{SpecVersion: "1.0", ID: id, Source: "/test/orders", Type: "orders.created", Priority: PriorityMedium}
	headers, err := env.EncodeHeaders(CoreMaxHeaderBytes)
	require.NoError(t, err)
	return driver.InboundMessage{Destination: "brokerkit.test.orders.created.medium", Headers: headerSlice(headers), Settle: settler}
}

func validReconnectMessage(t *testing.T, id string) driver.InboundMessage {
	return reconnectMessage(t, id, &reconnectTestSettler{})
}

func secondConsumerOpenGate(group string, started chan struct{}, release <-chan struct{}, returnCtxErr bool, canceled *atomic.Bool) func(context.Context, string) error {
	var opens atomic.Int32
	return func(ctx context.Context, openedGroup string) error {
		if openedGroup != group || opens.Add(1) != 2 {
			return nil
		}
		close(started)
		<-release
		if !returnCtxErr {
			return nil
		}
		if ctx.Err() == nil {
			return errors.New("consumer open gate was not canceled")
		}
		if canceled != nil {
			canceled.Store(true)
		}
		return &driver.Error{Driver: "reconnect-test", Op: "consumer", K: driver.KindTransient, Err: ctx.Err()}
	}
}

func TestRequestReconnectGuards(t *testing.T) {
	t.Run("refused while shutting down", func(t *testing.T) {
		client, runner, fake, _ := newBudgetTestClient(t)
		client.config.Lifecycle.ConsumerDrainTimeout = 5 * time.Second
		client.mu.Lock()
		client.runners[runner] = struct{}{}
		client.mu.Unlock()
		closed := make(chan error, 1)
		go func() { closed <- client.Close(context.Background()) }()
		waitForFakeTimer(t, fake)
		fake.Advance(5 * time.Second)
		require.ErrorContains(t, waitCh(t, closed, 2*time.Second, "Close"), "consumer drain")
		client.mu.Lock()
		life := client.lifecycleLocked()
		client.mu.Unlock()
		require.Equal(t, lifecycle.Aborted, life)
		require.ErrorContains(t, client.requestReconnect(errors.New("during shutdown"), 0), "client is closing")
		client.mu.Lock()
		defer client.mu.Unlock()
		require.NotEqual(t, connReconnecting, client.conn)
	})
	t.Run("canceled supervisor fails waiter", func(t *testing.T) {
		supCtx, supCancel := context.WithCancel(context.Background())
		client := &Client{lifecycle: lifecycleIn(lifecycle.Ready), supervisorCtx: supCtx, reconnectRequests: make(chan reconnectRequest, 1), attempt: &rebuildAttempt{done: make(chan struct{})}}
		supCancel()
		waitCtx, waitCancel := context.WithTimeout(context.Background(), time.Second)
		defer waitCancel()
		require.ErrorIs(t, client.awaitRebuild(waitCtx, errors.New("canceled"), 0, nil), context.Canceled)
	})
	t.Run("awaitRebuild prefers request error", func(t *testing.T) {
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)}
		client := newReconnectTestClient(t, d, nil, 0)
		reqErr := errors.New("request reconnect failed")
		client.mu.Lock()
		client.reconnectErr = reqErr
		client.mu.Unlock()
		require.ErrorIs(t, client.awaitRebuild(context.Background(), errors.New("cause"), 0, nil), reqErr)
		client.mu.Lock()
		defer client.mu.Unlock()
		require.NotEqual(t, connReconnecting, client.conn)
	})
}

func TestReconnectStartLogging(t *testing.T) {
	for _, configured := range []bool{true, false} {
		name := "process default"
		if configured {
			name = "configured logger"
		}
		t.Run(name, func(t *testing.T) {
			defaultOut := captureProcessDefault(t)
			var cfgOut logSink
			var logger *slog.Logger
			if configured {
				logger = slog.New(slog.NewTextHandler(&cfgOut, nil))
			}
			recorded := &recordingClock{Fake: clock.NewFake(time.Unix(450, 0))}
			d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)}
			client := newReconnectTestClientWithLogger(t, d, recorded, 0, logger)
			cause := errors.New("reconnect cause for " + name)
			require.NoError(t, client.requestReconnect(cause, 0))
			advanceReconnect(t, recorded, 500*time.Millisecond, 1)
			require.NoError(t, client.awaitRebuild(context.Background(), nil, 0, nil))
			if configured {
				assertReconnectStartedLog(t, cfgOut.String(), cause)
				require.Empty(t, defaultOut.String())
			} else {
				assertReconnectStartedLog(t, defaultOut.String(), cause)
			}
		})
	}
	t.Run("runner reports generation cause", func(t *testing.T) {
		defaultOut := captureProcessDefault(t)
		var cfgOut logSink
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(450, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		cause := errors.New("runner generation cause")
		client := newReconnectTestClientWithLogger(t, d, recorded, 0, slog.New(slog.NewTextHandler(&cfgOut, nil)))
		runner := subscribeOrders(t, client)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		done := make(chan error, 1)
		go func() { done <- runner.Run(ctx) }()
		first := <-d.created
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		d.setFailConsumersWithError(1, cause)
		first.sendError(consumerTransient(d, "runner failure signal"))
		advanceReconnect(t, recorded, 500*time.Millisecond, 1)
		waitReconnectCondition(t, func() bool {
			return d.OpenCount() >= 2 && runnerState(runner) == lifecycle.Ready && !client.isReconnecting()
		})
		assertReconnectStartedLog(t, cfgOut.String(), cause)
		require.Empty(t, defaultOut.String())
		cancel()
		_ = waitCh(t, done, time.Second, "runner stop")
	})
	t.Run("logged once for shared attempt", func(t *testing.T) {
		var cfgOut logSink
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(450, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)}
		client := newReconnectTestClientWithLogger(t, d, recorded, 0, slog.New(slog.NewTextHandler(&cfgOut, nil)))
		cause := errors.New("shared reconnect cause")
		first := make(chan error, 1)
		go func() { first <- client.awaitRebuild(context.Background(), cause, 0, nil) }()
		waitReconnectCondition(t, func() bool { return recorded.sleepCount() == 1 })
		results := make(chan error, 8)
		for range 8 {
			// Requested while the attempt is in flight, so every caller joins that attempt.
			require.NoError(t, client.requestReconnect(cause, 0))
			go func() { results <- client.awaitRebuild(context.Background(), nil, 0, nil) }()
		}
		advanceReconnect(t, recorded, 500*time.Millisecond, 1)
		require.NoError(t, waitCh(t, first, time.Second, "first waiter"))
		for range 8 {
			require.NoError(t, waitCh(t, results, time.Second, "shared waiter"))
		}
		assertReconnectStartedLog(t, cfgOut.String(), cause)
	})
}

func TestRunReturnsFailedPreRunReconnectOwner(t *testing.T) {
	recorded := &recordingClock{Fake: clock.NewFake(time.Unix(350, 0)), sleepStarted: make(chan chan struct{}, 8)}
	d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
	client := newReconnectTestClient(t, d, recorded, 1)
	client.reconnectRandom = func() float64 { return 1 }
	runner := subscribeOrders(t, client)
	d.setFailOpens(1)
	require.NoError(t, client.requestReconnect(errors.New("pre-run reconnect"), 0))
	waitSignal(t, waitCh(t, recorded.sleepStarted, 2*time.Second, "sleep token"), 2*time.Second, "sleep reg")
	recorded.Advance(reconnectDriverInitialInterval)
	wantErr := client.awaitRebuild(context.Background(), nil, 0, nil)
	require.Error(t, wantErr)
	done := make(chan error, 1)
	go func() { done <- runner.Run(context.Background()) }()
	select {
	case c := <-d.created:
		t.Fatalf("Run opened consumer %p before returning failed pre-run reconnect", c)
	case err := <-done:
		require.Same(t, wantErr, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return failed pre-run reconnect")
	}
	require.ErrorIs(t, client.Health(context.Background()), wantErr)
}

func TestRunnerPostRunDrainUsesGenerationContext(t *testing.T) {
	d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)}
	client := newReconnectTestClient(t, d, nil, 0)
	runner := subscribeOrders(t, client)
	type key struct{}
	done := make(chan error, 1)
	go func() { done <- runner.Run(context.WithValue(context.Background(), key{}, "run-value")) }()
	(<-d.created).close()
	require.NoError(t, waitCh(t, done, 2*time.Second, "Run"))
	runner.mu.Lock()
	settleCtx := runner.settleCtx
	runner.mu.Unlock()
	require.NotNil(t, settleCtx)
	require.Equal(t, "run-value", settleCtx.Value(key{}))
	_, ok := settleCtx.Deadline()
	require.True(t, ok)
	require.NotNil(t, runnerSettlementContext(runner, context.Background()))
}

func TestConsumerErrorsAndSevereReader(t *testing.T) {
	t.Run("fatal stops only its runner", func(t *testing.T) {
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		rec := newErrorHandlerRecorder()
		client := newReconnectTestClient(t, d, nil, 0, WithErrorHandler(rec.handle))
		var healthyHandled atomic.Int32
		fatalRunner := reconnectSub(t, client, "fatal", "orders.created", func(context.Context, *Event) error {
			t.Fatal("fatal handler received a message")
			return nil
		})
		healthyRunner := namedRunner(t, client, "healthy", &healthyHandled)
		consumers, done := startRunners(t, d, map[string]*Runner{"fatal": fatalRunner, "healthy": healthyRunner})
		waitReconnectCondition(t, func() bool {
			return runnerState(fatalRunner) == lifecycle.Ready && runnerState(healthyRunner) == lifecycle.Ready
		})
		cause := &driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindFatal, Err: errors.New("permission denied")}
		consumers["fatal"].sendError(cause)
		waitReconnectCondition(t, func() bool { return runnerState(fatalRunner) == lifecycle.Failed })
		require.ErrorIs(t, waitCh(t, done["fatal"], 2*time.Second, "fatal runner"), cause)
		require.False(t, consumers["fatal"].send(validReconnectMessage(t, "must-not-consume")))
		require.Equal(t, 1, d.OpenCount())
		require.False(t, client.isReconnecting())
		require.Equal(t, lifecycle.Ready, runnerState(healthyRunner))
		require.True(t, consumers["healthy"].send(validReconnectMessage(t, "healthy-after-fatal")))
		waitReconnectCondition(t, func() bool { return healthyHandled.Load() == 1 })
		rec.waitForCall(t, time.Second)
		require.Equal(t, 1, rec.count())
		require.ErrorContains(t, client.Health(context.Background()), "subscription fatal failed")
		select {
		case err := <-done["healthy"]:
			t.Fatalf("healthy runner stopped: %v", err)
		default:
		}
	})
	// The reader must keep draining Errors after a severe report, or the later fatal never arrives.
	t.Run("severe keeps error reader alive", func(t *testing.T) {
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)}
		rec := newErrorHandlerRecorder()
		client := newReconnectTestClient(t, d, nil, 0, WithErrorHandler(rec.handle))
		runner := reconnectSub(t, client, "severe", "orders.created", nil)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		done := make(chan error, 1)
		go func() { done <- runner.Run(ctx) }()
		c := waitCh(t, d.created, 2*time.Second, "consumer")
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		c.sendError(&driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindTooLarge, Err: errors.New("message too large")})
		rec.waitForCall(t, time.Second)
		require.Equal(t, lifecycle.Ready, runnerState(runner))
		c.sendError(&driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindFatal, Err: errors.New("permission denied")})
		require.Error(t, waitCh(t, done, 2*time.Second, "severe then fatal"))
		require.Equal(t, lifecycle.Failed, runnerState(runner))
	})
	t.Run("not found and permission fail runner", func(t *testing.T) {
		for _, kind := range []driver.Kind{driver.KindNotFound, driver.KindPermission} {
			t.Run(kind.String(), func(t *testing.T) {
				d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)}
				rec := newErrorHandlerRecorder()
				client := newReconnectTestClient(t, d, nil, 0, WithErrorHandler(rec.handle))
				runner := reconnectSub(t, client, "fatal-kind", "orders.created", nil)
				ctx, cancel := context.WithCancel(context.Background())
				t.Cleanup(cancel)
				done := make(chan error, 1)
				go func() { done <- runner.Run(ctx) }()
				c := waitCh(t, d.created, 2*time.Second, "consumer")
				waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
				reported := &driver.Error{Driver: d.Name(), Op: "consumer", K: kind, Err: errors.New("consumer fatal")}
				c.sendError(reported)
				rec.waitForCall(t, time.Second)
				require.ErrorIs(t, waitCh(t, done, 2*time.Second, "not found/permission fatal"), reported)
				require.Equal(t, lifecycle.Failed, runnerState(runner))
				require.ErrorIs(t, client.Health(context.Background()), reported)
				require.ErrorIs(t, client.Ready(context.Background()), reported)
			})
		}
	})
}

func newRetirementTestClient(t *testing.T) (*Client, *reconnectTestDriver, *recordingClock) {
	return newRetirementTestClientWithCloseTimeout(t, 100*time.Millisecond)
}

func newRetirementTestClientWithCloseTimeout(t *testing.T, closeTimeout time.Duration) (*Client, *reconnectTestDriver, *recordingClock) {
	t.Helper()
	recorded := &recordingClock{
		Fake:         clock.NewFake(time.Unix(940, 0)),
		sleepStarted: make(chan chan struct{}, 8),
		timerStarted: make(chan time.Duration, 64),
	}
	d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
	client := newReconnectTestClient(t, d, recorded, 0)
	client.config.Lifecycle.CloseTimeout = closeTimeout
	client.reconnectRandom = func() float64 { return 1 }
	publishRetirementMessage(t, client)
	return client, d, recorded
}

func publishRetirementMessage(t *testing.T, client *Client) {
	t.Helper()
	_, err := client.Publisher().Publish(context.Background(), "orders.created", map[string]string{"value": "retirement"})
	require.NoError(t, err)
}

func retirementConnection(d *reconnectTestDriver, index int) *reconnectTestConn {
	return d.connAt(index)
}

func holdRetirementProducer(t *testing.T, conn *reconnectTestConn) (<-chan struct{}, func()) {
	t.Helper()
	gate, entered := make(chan struct{}), make(chan struct{})
	conn.closeMu.Lock()
	conn.producerGate, conn.producerEntered = gate, entered
	conn.closeMu.Unlock()
	var once sync.Once
	release := func() { once.Do(func() { close(gate) }) }
	t.Cleanup(release)
	return entered, release
}

// waitRetirementScheduled waits for the state from which the retry loop registers its timer.
func waitRetirementScheduled(t *testing.T, client *Client) {
	t.Helper()
	waitReconnectCondition(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		for _, e := range client.retirements {
			if e.attempt == nil && !e.retryAt.IsZero() {
				return true
			}
		}
		return false
	})
}

func nextRetirementTimer(t *testing.T, recorded *recordingClock) time.Duration {
	t.Helper()
	return waitCh(t, recorded.timerStarted, 2*time.Second, "retirement timer")
}

func beginRetirementReconnect(t *testing.T, client *Client, recorded *recordingClock) {
	t.Helper()
	client.mu.Lock()
	epoch := client.current.epoch
	client.mu.Unlock()
	require.NoError(t, client.requestReconnect(errors.New("retirement transport failure"), epoch))
	waitSignal(t, waitCh(t, recorded.sleepStarted, 2*time.Second, "sleep token"), 2*time.Second, "sleep reg")
	for len(recorded.timerStarted) > 0 {
		<-recorded.timerStarted
	}
	recorded.Advance(reconnectDriverInitialInterval)
}

func expireRetirementWait(t *testing.T, client *Client, recorded *recordingClock) {
	t.Helper()
	require.Equal(t, 100*time.Millisecond, nextRetirementTimer(t, recorded))
	waitReconnectCondition(t, func() bool { return recorded.NumWaiters() == 1 })
	recorded.Advance(100 * time.Millisecond)
	waitReconnectCondition(t, func() bool { return !client.isReconnecting() })
}

func timedRetirementClose(t *testing.T, client *Client, recorded *recordingClock) error {
	t.Helper()
	closed := make(chan error, 1)
	go func() { closed <- client.Close(context.Background()) }()
	waitSignal(t, client.supervisorDone, 2*time.Second, "supervisorDone")
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case err := <-closed:
			return err
		case d := <-recorded.timerStarted:
			if d == 100*time.Millisecond {
				recorded.Advance(100 * time.Millisecond)
			}
		case <-deadline.C:
			t.Fatal("timed out after 2s waiting for Close")
		}
	}
}

func keptRetirementConsumer(t *testing.T, client *Client, conn *reconnectTestConn, epoch uint64) *reconnectTestConsumer {
	t.Helper()
	c, err := conn.Consumer(context.Background(), driver.ConsumerConfig{Group: "kept"})
	require.NoError(t, err)
	client.keepUnreleasedConsumer(c, epoch)
	t.Cleanup(func() { _ = c.Release(context.Background()) })
	return c.(*reconnectTestConsumer)
}

func armRetirementFailures(d *reconnectTestDriver, pass int) {
	d.newConnCloseFailures, d.newConnCloseErr = pass, errors.New("connection close failed")
	initial := retirementConnection(d, 0)
	initial.closeMu.Lock()
	initial.closeFailures, initial.closeErr = pass, errors.New("connection close failed")
	initial.closeMu.Unlock()
}

func heldRetirementCount(client *Client) int {
	client.mu.Lock()
	defer client.mu.Unlock()
	return len(client.retirements)
}

func waitHeldRetirements(t *testing.T, client *Client, want int) {
	t.Helper()
	waitReconnectCondition(t, func() bool { return heldRetirementCount(client) == want })
}

func driveRetirementReconnect(t *testing.T, client *Client, recorded *recordingClock) {
	t.Helper()
	client.mu.Lock()
	epoch := client.current.epoch
	client.mu.Unlock()
	require.NoError(t, client.requestReconnect(errors.New("retirement transport failure"), epoch))
	waitSignal(t, waitCh(t, recorded.sleepStarted, 2*time.Second, "sleep token"), 2*time.Second, "sleep reg")
	recorded.Advance(reconnectDriverInitialInterval)
	waitReconnectCondition(t, func() bool { return !client.isReconnecting() })
}

func reconnectLeavingRetirement(t *testing.T, client *Client, recorded *recordingClock) {
	t.Helper()
	before := heldRetirementCount(client)
	driveRetirementReconnect(t, client, recorded)
	waitReconnectCondition(t, func() bool { return heldRetirementCount(client) > before })
}

func requestRefusedReconnect(t *testing.T, client *Client) error {
	t.Helper()
	client.mu.Lock()
	epoch := client.current.epoch
	client.mu.Unlock()
	err := client.requestReconnect(errors.New("ceiling reconnect"), epoch)
	waitReconnectCondition(t, func() bool { return !client.isReconnecting() })
	if errors.Is(err, errRetirementsExhausted) {
		return err
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	return client.reconnectErr
}

func TestRetirementLifecycle(t *testing.T) {
	t.Run("hung retired close blocks Close", func(t *testing.T) {
		client, d, recorded := newRetirementTestClient(t)
		d.firstCloseGate = make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(d.firstCloseGate) }) }
		t.Cleanup(release)
		old := retirementConnection(d, 0)
		beginRetirementReconnect(t, client, recorded)
		waitReconnectCondition(t, d.firstCloseEntered.Load)
		expireRetirementWait(t, client, recorded)
		require.ErrorIs(t, timedRetirementClose(t, client, recorded), context.DeadlineExceeded)
		require.Zero(t, retirementConnection(d, 1).closeCalls.Load())
		release()
		require.NoError(t, client.Close(context.Background()))
		require.Equal(t, int32(1), old.closeCalls.Load())
		require.True(t, old.closed.Load())
		require.Zero(t, retirementConnection(d, 1).previousOpenAtClose.Load())
	})
	t.Run("backoff caps at retry limit", func(t *testing.T) {
		want := []time.Duration{
			100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond,
			1600 * time.Millisecond, 3200 * time.Millisecond, 6400 * time.Millisecond, 12800 * time.Millisecond,
			25600 * time.Millisecond, 51200 * time.Millisecond, maxRetirementRetryInterval, maxRetirementRetryInterval,
		}
		for i, w := range want {
			require.Equal(t, w, retirementBackoff(i, 100*time.Millisecond), "retry %d", i)
		}
	})
	t.Run("producer timeout keeps close ordered", func(t *testing.T) {
		client, d, recorded := newRetirementTestClient(t)
		old := retirementConnection(d, 0)
		consumer := keptRetirementConsumer(t, client, old, 1)
		entered, release := holdRetirementProducer(t, old)
		beginRetirementReconnect(t, client, recorded)
		waitSignal(t, entered, 2*time.Second, "producer close entered")
		expireRetirementWait(t, client, recorded)
		require.Equal(t, 2, d.OpenCount())
		require.Equal(t, int32(1), old.producerCloseCalls.Load())
		require.Zero(t, consumer.releaseCalls.Load())
		require.Zero(t, old.closeCalls.Load())
		release()
		require.NoError(t, client.Close(context.Background()))
		require.Equal(t, int32(1), consumer.releaseCalls.Load())
		require.Equal(t, int32(1), old.closeCalls.Load())
		require.Zero(t, old.producersAtClose.Load())
		require.Zero(t, old.openAtClose.Load())
	})
	t.Run("close rejoins pending retirement", func(t *testing.T) {
		before := moduleGoroutineIDs()
		client, d, recorded := newRetirementTestClient(t)
		old := retirementConnection(d, 0)
		entered, release := holdRetirementProducer(t, old)
		beginRetirementReconnect(t, client, recorded)
		waitSignal(t, entered, 2*time.Second, "producer close entered")
		expireRetirementWait(t, client, recorded)
		publishRetirementMessage(t, client)
		cur := retirementConnection(d, 1)
		require.ErrorIs(t, timedRetirementClose(t, client, recorded), context.DeadlineExceeded)
		require.Equal(t, int32(1), old.producerCloseCalls.Load())
		require.Zero(t, old.closeCalls.Load())
		require.Zero(t, cur.producerCloseCalls.Load())
		require.Zero(t, cur.closeCalls.Load())
		release()
		require.NoError(t, client.Close(context.Background()))
		require.Equal(t, int32(1), old.closeCalls.Load())
		require.Equal(t, int32(1), cur.closeCalls.Load())
		require.Zero(t, cur.previousOpenAtClose.Load())
		assertNoNewModuleGoroutines(t, before, 2*time.Second)
	})
	t.Run("retries failed retirement per stage", func(t *testing.T) {
		for _, stage := range []string{"producer", "consumer release", "connection"} {
			t.Run(stage, func(t *testing.T) {
				client, d, recorded := newRetirementTestClientWithCloseTimeout(t, 2*time.Hour)
				old := retirementConnection(d, 0)
				consumer := keptRetirementConsumer(t, client, old, 1)
				failure := errors.New(stage + " retirement failed")
				switch stage {
				case "producer":
					old.producerFailures, old.producerErr = 3, failure
				case "consumer release":
					consumer.setFailRelease(3, failure)
				case "connection":
					old.closeFailures, old.closeErr = 3, failure
				}
				t.Cleanup(func() {
					old.closeMu.Lock()
					old.producerFailures, old.closeFailures = 0, 0
					old.closeMu.Unlock()
					consumer.setFailRelease(0, nil)
				})
				beginRetirementReconnect(t, client, recorded)
				waitReconnectCondition(t, func() bool { return !client.isReconnecting() })
				publishRetirementMessage(t, client)
				cur := retirementConnection(d, 1)
				check := func(attempt int32) {
					p, r, c := int32(1), int32(1), int32(0)
					switch stage {
					case "producer":
						p, r = attempt, 0
					case "consumer release":
						r = attempt
					case "connection":
						c = attempt
					}
					require.Equal(t, [3]int32{p, r, c}, [3]int32{old.producerCloseCalls.Load(), consumer.releaseCalls.Load(), old.closeCalls.Load()})
					require.Zero(t, cur.producerCloseCalls.Load())
					require.Zero(t, cur.closeCalls.Load())
				}
				check(1)
				recorded.Advance(time.Hour)
				check(1)
				for attempt := int32(2); attempt <= 3; attempt++ {
					require.ErrorIs(t, client.Close(context.Background()), failure)
					check(attempt)
					recorded.Advance(time.Hour)
					check(attempt)
				}
				require.NoError(t, client.Close(context.Background()))
				require.True(t, old.closed.Load())
				require.Equal(t, int32(1), cur.closeCalls.Load())
				require.Zero(t, old.producersAtClose.Load())
				require.Zero(t, old.openAtClose.Load())
				require.Equal(t, 2, d.OpenCount())
			})
		}
	})
	t.Run("keeps every epoch owned", func(t *testing.T) {
		client, d, recorded := newRetirementTestClient(t)
		first := retirementConnection(d, 0)
		fe, rf := holdRetirementProducer(t, first)
		beginRetirementReconnect(t, client, recorded)
		waitSignal(t, fe, 2*time.Second, "first producer close")
		expireRetirementWait(t, client, recorded)
		publishRetirementMessage(t, client)
		second := retirementConnection(d, 1)
		se, rs := holdRetirementProducer(t, second)
		beginRetirementReconnect(t, client, recorded)
		waitSignal(t, se, 2*time.Second, "second producer close")
		expireRetirementWait(t, client, recorded)
		require.Zero(t, first.closeCalls.Load())
		require.Zero(t, second.closeCalls.Load())
		rs()
		waitReconnectCondition(t, second.closed.Load)
		cur := retirementConnection(d, 2)
		require.ErrorIs(t, timedRetirementClose(t, client, recorded), context.DeadlineExceeded)
		require.Zero(t, first.closeCalls.Load())
		require.Zero(t, cur.closeCalls.Load())
		rf()
		require.NoError(t, client.Close(context.Background()))
		for _, c := range []*reconnectTestConn{first, second} {
			require.Equal(t, int32(1), c.closeCalls.Load())
			require.True(t, c.closed.Load())
		}
		require.Equal(t, int32(1), cur.closeCalls.Load())
		require.Zero(t, cur.previousOpenAtClose.Load())
	})
	t.Run("close joins between producer and connection", func(t *testing.T) {
		client, d, recorded := newRetirementTestClient(t)
		d.firstCloseGate = make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(d.firstCloseGate) }) }
		t.Cleanup(release)
		old := retirementConnection(d, 0)
		beginRetirementReconnect(t, client, recorded)
		waitReconnectCondition(t, d.firstCloseEntered.Load)
		require.Equal(t, int32(1), old.producerCloseCalls.Load())
		require.Zero(t, old.producer.Load())
		expireRetirementWait(t, client, recorded)
		closed := make(chan error, 1)
		go func() { closed <- client.Close(context.Background()) }()
		_ = nextRetirementTimer(t, recorded)
		waitSignal(t, client.supervisorDone, 2*time.Second, "supervisorDone")
		waitReconnectCondition(t, func() bool { return len(recorded.timerStarted) > 0 || len(closed) > 0 })
		require.Empty(t, closed)
		_ = nextRetirementTimer(t, recorded)
		require.Equal(t, int32(1), old.closeCalls.Load())
		require.Zero(t, retirementConnection(d, 1).closeCalls.Load())
		release()
		require.NoError(t, waitCh(t, closed, 2*time.Second, "Close"))
		require.True(t, old.closed.Load())
		require.Zero(t, retirementConnection(d, 1).previousOpenAtClose.Load())
	})
}

func TestDrainGraceAndRetryLane(t *testing.T) {
	t.Run("gives in-flight handler its grace budget", func(t *testing.T) {
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)}
		client := newReconnectTestClient(t, d, nil, 0)
		started, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var sOnce, cOnce sync.Once
		runner := reconnectSub(t, client, "orders", "orders.created", func(ctx context.Context, _ *Event) error {
			sOnce.Do(func() { close(started) })
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				cOnce.Do(func() { close(canceled) })
				return ctx.Err()
			}
		}, func(s *Subscription) { s.HandlerTimeout = 100 * time.Millisecond })
		runDone := make(chan error, 1)
		go func() { runDone <- runner.Run(context.Background()) }()
		c := <-d.created
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		require.True(t, c.send(validReconnectMessage(t, "drain-grace-in-flight")))
		waitSignal(t, started, time.Second, "handler start")
		drainDone := make(chan error, 1)
		go func() { drainDone <- runner.Drain(context.Background()) }()
		select {
		case err := <-drainDone:
			t.Fatalf("Drain returned early: %v", err)
		case <-canceled:
			t.Fatal("handler canceled immediately")
		case <-time.After(50 * time.Millisecond):
		}
		close(release)
		require.NoError(t, waitCh(t, drainDone, 2*time.Second, "Drain"))
		require.NoError(t, waitCh(t, runDone, 2*time.Second, "Run"))
	})
	t.Run("cancels into retry lane at grace deadline", func(t *testing.T) {
		producer, consumer := &dispatchProducer{}, newDispatchConsumer()
		client, err := New(context.Background(), testClientConfig(t),
			WithDriver(&dispatchDriver{conn: &dispatchConn{producer: producer, consumer: consumer, admin: &dispatchAdmin{}}}),
			WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
		require.NoError(t, err)
		client.config.Lifecycle.DrainTimeout, client.config.Lifecycle.HandlerGrace = 50*time.Millisecond, 10*time.Millisecond
		started, canceled := make(chan struct{}), make(chan struct{})
		var sOnce, cOnce sync.Once
		runner := reconnectSub(t, client, "orders", "orders.created", nil, func(s *Subscription) {
			s.Priorities = []Priority{PriorityHigh}
			s.Retry = RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Second}}
			s.HandlerTimeout = 45 * time.Millisecond
			s.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(ctx context.Context, _ *Event) error {
				sOnce.Do(func() { close(started) })
				<-ctx.Done()
				cOnce.Do(func() { close(canceled) })
				return ctx.Err()
			})}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- runner.Run(context.Background()) }()
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		settler := &stubDelivery{}
		consumer.messages <- retryBridgeMessage(t, Envelope{SpecVersion: "1.0", ID: "drain-grace-retry", Source: "/test/orders", Type: "orders.created.v1", Priority: PriorityHigh, Attempt: 1}, settler)
		waitSignal(t, started, time.Second, "handler start")
		require.NoError(t, runner.Drain(context.Background()))
		require.NoError(t, waitCh(t, runDone, 2*time.Second, "Run"))
		waitSignal(t, canceled, time.Second, "handler cancel")
		require.Equal(t, 1, settler.acks())
		require.Empty(t, settler.nacks())
		require.Len(t, producer.messages, 1)
		require.Equal(t, "brokerkit.test.orders.created.orders.high.retry.1", producer.messages[0].Destination)
		require.NoError(t, client.Close(context.Background()))
	})
}

func TestRunnerRepairsAndPreservesOwner(t *testing.T) {
	t.Run("repairs consumer without client reconnect", func(t *testing.T) {
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, nil, 0)
		var handled atomic.Int32
		runner := namedRunner(t, client, "orders", &handled)
		runDone := make(chan error, 1)
		go func() { runDone <- runner.Run(context.Background()) }()
		first := <-d.created
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		first.sendError(consumerTransient(d, "transient"))
		second := <-d.created
		require.NotSame(t, first, second)
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		require.False(t, client.isReconnecting())
		require.NoError(t, client.Health(context.Background()))
		require.NoError(t, publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "test"}))
		require.Equal(t, 1, d.OpenCount())
		second.send(validReconnectMessage(t, "after-reconnect"))
		waitReconnectCondition(t, func() bool { return handled.Load() == 1 })
		require.NoError(t, client.Close(context.Background()))
		require.NoError(t, waitCh(t, runDone, 2*time.Second, "Run"))
	})
	t.Run("preserves owner through consumer open cancellation", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(350, 0))
		recorded := &recordingClock{Fake: fake, sleepStarted: make(chan chan struct{}, 8)}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 16)}
		client := newReconnectTestClient(t, d, recorded, 0)
		client.reconnectRandom = func() float64 { return 1 }
		var causingHandled, victimHandled atomic.Int32
		causing := namedRunner(t, client, "causing", &causingHandled)
		victim := namedRunner(t, client, "victim", &victimHandled)
		openStarted, openRelease := make(chan struct{}), make(chan struct{})
		var openCanceled atomic.Bool
		var releaseOnce sync.Once
		d.consumerOpenHook = secondConsumerOpenGate("victim", openStarted, openRelease, true, &openCanceled)
		t.Cleanup(func() { releaseOnce.Do(func() { close(openRelease) }) })
		initial, done := startRunners(t, d, map[string]*Runner{"causing": causing, "victim": victim})
		waitReconnectCondition(t, func() bool {
			return runnerState(causing) == lifecycle.Ready && runnerState(victim) == lifecycle.Ready
		})
		initial["victim"].sendError(consumerTransient(d, "victim disconnected"))
		waitSignal(t, openStarted, 2*time.Second, "victim open blocked")
		reconnDone := make(chan error, 1)
		go func() {
			reconnDone <- client.awaitRebuild(context.Background(), errors.New("causing reconnect"), 0, nil)
		}()
		waitSignal(t, waitCh(t, recorded.sleepStarted, 2*time.Second, "sleep token"), 2*time.Second, "sleep reg")
		fake.Advance(reconnectDriverInitialInterval)
		require.NoError(t, waitCh(t, reconnDone, 2*time.Second, "awaitRebuild"))
		svcCtx, stopSvc := context.WithCancel(context.Background())
		svcDone := make(chan struct{})
		go func() {
			defer close(svcDone)
			sent := map[*reconnectTestConsumer]bool{}
			for {
				select {
				case <-svcCtx.Done():
					return
				case c := <-d.created:
					if !sent[c] {
						sent[c] = true
						c.send(validReconnectMessage(t, c.group+"-after"))
					}
				case tok := <-recorded.sleepStarted:
					<-tok
					fake.Advance(reconnectDriverMaxInterval)
				}
			}
		}()
		releaseOnce.Do(func() { close(openRelease) })
		waitReconnectCondition(t, func() bool {
			return causingHandled.Load() >= 1 && victimHandled.Load() >= 1 && !client.isReconnecting()
		})
		stopSvc()
		<-svcDone
		require.True(t, openCanceled.Load())
		require.Equal(t, 1, recorded.sleepCount())
		require.Equal(t, 2, d.OpenCount())
		require.NoError(t, client.Health(context.Background()))
		require.Empty(t, done["victim"])
		require.Empty(t, done["causing"])
	})
}

func TestConsumerOpenAndSwapContainment(t *testing.T) {
	// The supervisor is parked in its backoff and the current connection is still the one it will
	// retire, so a consumer opened now would land there.
	t.Run("runner started during reconnect opens on replacement", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(400, 0))
		recorded := &recordingClock{Fake: fake, sleepStarted: make(chan chan struct{}, 4)}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 4)}
		client := newReconnectTestClient(t, d, recorded, 0)
		client.reconnectRandom = func() float64 { return 1 }
		require.NoError(t, client.requestReconnect(errors.New("supervisor reconnect"), 0))
		waitSignal(t, waitCh(t, recorded.sleepStarted, 2*time.Second, "sleep token"), 2*time.Second, "sleep reg")
		runner := subscribeOrders(t, client)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		done := make(chan error, 1)
		go func() { done <- runner.Run(ctx) }()
		waitReconnectCondition(t, func() bool { runner.mu.Lock(); defer runner.mu.Unlock(); return runner.started })
		fake.Advance(reconnectDriverInitialInterval)
		waitReconnectCondition(t, func() bool { return !client.isReconnecting() })
		require.Equal(t, 2, d.connCount())
		c := waitCh(t, d.created, 2*time.Second, "consumer")
		require.Same(t, d.connAt(1), c.conn)
		require.Zero(t, d.connAt(0).openAtClose.Load())
		require.Empty(t, done)
	})
	// The open straddles the start of the reconnect. The hook requests the reconnect and waits for
	// its backoff, which follows the abandon, so the abandon has already passed this runner and
	// nothing but the runner itself would release the consumer.
	t.Run("consumer opened as reconnect begins is released", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(400, 0))
		recorded := &recordingClock{Fake: fake, sleepStarted: make(chan chan struct{}, 4)}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 4)}
		client := newReconnectTestClient(t, d, recorded, 0)
		client.reconnectRandom = func() float64 { return 1 }
		runner := subscribeOrders(t, client)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		done := make(chan error, 1)
		go func() { done <- runner.Run(ctx) }()
		failing := <-d.created
		retiring := d.connAt(0)
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		var once sync.Once
		var gateFailed atomic.Bool
		d.mu.Lock()
		d.consumerOpenHook = func(context.Context, string) error {
			once.Do(func() {
				if err := client.requestReconnect(errors.New("open requested reconnect"), 0); err != nil {
					gateFailed.Store(true)
					return
				}
				select {
				case tok := <-recorded.sleepStarted:
					<-tok
				case <-time.After(time.Second):
					gateFailed.Store(true)
				}
			})
			return nil
		}
		d.mu.Unlock()
		failing.sendError(consumerTransient(d, "disconnected"))
		repl := waitCh(t, d.created, 2*time.Second, "replacement")
		require.Same(t, retiring, repl.conn)
		// Wait until the runner has either released or adopted the consumer, so the count below
		// reflects its decision and not goroutine order.
		waitReconnectCondition(t, func() bool {
			if retiring.openConsumers.Load() == 0 {
				return true
			}
			runner.mu.Lock()
			defer runner.mu.Unlock()
			return runner.consumer == repl
		})
		fake.Advance(reconnectDriverInitialInterval)
		waitReconnectCondition(t, func() bool { return !client.isReconnecting() })
		require.Zero(t, retiring.openAtClose.Load())
		require.Equal(t, 2, d.connCount())
		waitReconnectCondition(t, func() bool {
			runner.mu.Lock()
			defer runner.mu.Unlock()
			c, ok := runner.consumer.(*reconnectTestConsumer)
			return ok && c.conn == d.connAt(1)
		})
		require.False(t, gateFailed.Load())
		require.Empty(t, done)
	})
	// The swap is installed from inside the open: after the runner captured its connection and
	// epoch, and before the consumer is admitted. The runner repairs this discard itself, so it is
	// a debug entry and not a Health failure.
	t.Run("consumer opened after swap is released and debug-logged", func(t *testing.T) {
		var output logSink
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClientWithLogger(t, d, &recordingClock{Fake: clock.NewFake(time.Unix(500, 0)), sleepStarted: make(chan chan struct{}, 4)}, 0,
			slog.New(slog.NewTextHandler(&output, &slog.HandlerOptions{Level: slog.LevelDebug})))
		client.reconnectRandom = func() float64 { return 0 }
		var delivered atomic.Int32
		runner := namedRunner(t, client, "orders", &delivered)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		done := make(chan error, 1)
		go func() { done <- runner.Run(ctx) }()
		initial := <-d.created
		retiring := d.connAt(0)
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		var once sync.Once
		var gateFailed atomic.Bool
		d.mu.Lock()
		d.consumerOpenHook = func(ctx context.Context, _ string) error {
			once.Do(func() {
				repl, err := d.Open(ctx, driver.Config{})
				if err != nil {
					gateFailed.Store(true)
					return
				}
				client.mu.Lock()
				client.current = currentConnection{conn: repl, epoch: client.current.epoch + 1}
				client.mu.Unlock()
			})
			return nil
		}
		d.mu.Unlock()
		initial.sendError(consumerTransient(d, "disconnected"))
		stale := waitCh(t, d.created, 2*time.Second, "stale consumer")
		live := waitCh(t, d.created, 2*time.Second, "live consumer")
		require.Same(t, retiring, stale.conn)
		require.NotSame(t, retiring, live.conn)
		require.True(t, stale.closed.Load())
		require.True(t, live.send(validReconnectMessage(t, "after-swap")))
		waitReconnectCondition(t, func() bool { return delivered.Load() == 1 })
		require.False(t, gateFailed.Load())
		require.Equal(t, 1, strings.Count(output.String(), "brokerkit consumer discarded after the connection was replaced"))
		for _, want := range []string{"level=DEBUG", "subscription=orders", "opened_epoch=1", "current_epoch=2"} {
			require.Contains(t, output.String(), want)
		}
		require.NoError(t, client.Health(context.Background()))
		require.Empty(t, done)
	})
}

func TestPublishDuringReconnectAndStaleEpoch(t *testing.T) {
	t.Run("fails fast during reconnect", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(150, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, recorded, 0)
		client.reconnectRandom = func() float64 { return 1 }
		require.NoError(t, client.requestReconnect(errors.New("transient"), 0))
		waitReconnectCondition(t, func() bool { return recorded.sleepCount() == 1 })
		done := make(chan error, 1)
		go func() { _, err := client.Publisher().Publish(context.Background(), "orders.created", "x"); done <- err }()
		err := waitCh(t, done, 200*time.Millisecond, "fail-fast publish")
		k, ok := driver.Classify(err)
		require.True(t, ok && k == driver.KindTransient)
		require.ErrorIs(t, err, errClientReconnecting)
		require.True(t, client.isReconnecting())
		require.Zero(t, d.connAt(0).producer.Load())
	})
	t.Run("refuses stale connection after swap", func(t *testing.T) {
		cf := blockingCodec{encodeStarted: make(chan struct{}), encodeStartedOnce: make(chan struct{}), encodeRelease: make(chan struct{})}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, nil, 0, WithCodec(cf))
		old := d.connAt(0)
		done := make(chan error, 1)
		go func() { _, err := client.Publisher().Publish(context.Background(), "orders.created", "x"); done <- err }()
		waitSignal(t, cf.encodeStarted, time.Second, "encode start")
		repl := &reconnectTestConn{driver: d, admin: &reconnectTestAdmin{}}
		client.mu.Lock()
		client.current = currentConnection{conn: repl, epoch: client.current.epoch + 1}
		client.mu.Unlock()
		require.NoError(t, old.Close(context.Background()))
		close(cf.encodeRelease)
		err := waitCh(t, done, time.Second, "stale publish")
		k, ok := driver.Classify(err)
		require.True(t, ok && k == driver.KindTransient)
		require.ErrorIs(t, err, errClientReconnecting)
		require.Zero(t, old.producer.Load())
		require.Zero(t, repl.producer.Load())
	})
	// If the second publish were counted it would hold the reconnect's quiescence wait open, and
	// callers retrying in a loop could keep the reconnect from ever finishing.
	t.Run("started during reconnect refused at entry", func(t *testing.T) {
		cf := blockingCodec{encodeStarted: make(chan struct{}), encodeStartedOnce: make(chan struct{}), encodeRelease: make(chan struct{})}
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(160, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, recorded, 0, WithCodec(cf))
		client.reconnectRandom = func() float64 { return 1 }
		first := make(chan error, 1)
		go func() {
			_, err := client.Publisher().Publish(context.Background(), "orders.created", "first")
			first <- err
		}()
		waitSignal(t, cf.encodeStarted, time.Second, "first encode")
		require.NoError(t, client.requestReconnect(errors.New("transient"), 0))
		second := make(chan error, 1)
		go func() {
			_, err := client.Publisher().Publish(context.Background(), "orders.created", "second")
			second <- err
		}()
		require.ErrorIs(t, waitCh(t, second, time.Second, "second publish"), errClientReconnecting)
		close(cf.encodeRelease)
		require.ErrorIs(t, waitCh(t, first, time.Second, "first publish"), errClientReconnecting)
		waitReconnectCondition(t, func() bool { return recorded.sleepCount() == 1 })
	})
	// A cancellation says nothing about the connection, so an application shutting down must not
	// start a reconnect. An expired deadline does count, because a broker that stopped confirming
	// causes it. A transport error counts even when the caller has also cancelled.
	t.Run("caller cancellation vs transport failure", func(t *testing.T) {
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 4)}
		client := newReconnectTestClient(t, d, &recordingClock{Fake: clock.NewFake(time.Unix(500, 0))}, 0)
		transient := &driver.Error{Driver: d.Name(), Op: "publish", K: driver.KindTransient, Err: context.Canceled}
		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		requestReconnectOnTransient(canceled, client, transient, 1)
		require.False(t, client.isReconnecting())
		expired, cancelExp := context.WithDeadline(context.Background(), time.Unix(0, 0))
		defer cancelExp()
		requestReconnectOnTransient(expired, client, transient, 1)
		require.True(t, client.isReconnecting())

		client2 := newReconnectTestClient(t, &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 4)}, &recordingClock{Fake: clock.NewFake(time.Unix(505, 0))}, 0)
		transport := &driver.Error{Driver: d.Name(), Op: "publish", K: driver.KindTransient, Err: errors.New("connection reset by peer")}
		requestReconnectOnTransient(canceled, client2, transport, 1)
		require.True(t, client2.isReconnecting())
	})
}

func TestReconnectBackoffBudgetHealthAndClose(t *testing.T) {
	require.Equal(t, 30*time.Second, reconnectPolicy.DelayFor(100))

	t.Run("backoff budget and jitter", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(100, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, recorded, 3)
		samples := []float64{0.25, 0.5, 0.75}
		var idx atomic.Int32
		client.reconnectRandom = func() float64 { return samples[idx.Add(1)-1] }
		d.setFailOpens(3)
		require.NoError(t, client.requestReconnect(errors.New("transient"), 0))
		for i, nom := range []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second} {
			want := time.Duration(float64(nom) * samples[i])
			advanceReconnect(t, recorded, want, i+1)
			require.Equal(t, want, recorded.sleepAt(i))
		}
		err := client.awaitRebuild(context.Background(), nil, 0, nil)
		k, ok := driver.Classify(err)
		require.True(t, ok && k == driver.KindFatal)
	})
	t.Run("publish-only surfaces exhaustion", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(225, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, recorded, 1)
		client.reconnectRandom = func() float64 { return 1 }
		d.setFailOpens(1)
		require.NoError(t, client.requestReconnect(errors.New("transient"), 0))
		advanceReconnect(t, recorded, 500*time.Millisecond, 1)
		reconnErr := client.awaitRebuild(context.Background(), nil, 0, nil)
		k, ok := driver.Classify(reconnErr)
		require.True(t, ok && k == driver.KindFatal)
		require.ErrorIs(t, client.Health(context.Background()), reconnErr)
		_, pubErr := client.Publisher().Publish(context.Background(), "orders.created", "x")
		require.ErrorIs(t, pubErr, reconnErr)
		client.mu.Lock()
		life := client.lifecycleLocked()
		client.mu.Unlock()
		require.Equal(t, lifecycle.Ready, life)
		require.NoError(t, client.Close(context.Background()))
	})
	t.Run("unlimited budget", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(200, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, recorded, 0)
		client.reconnectRandom = func() float64 { return 1 }
		d.setFailOpens(2)
		require.NoError(t, client.requestReconnect(errors.New("transient"), 0))
		for i, dur := range []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second} {
			advanceReconnect(t, recorded, dur, i+1)
		}
		require.NoError(t, client.awaitRebuild(context.Background(), nil, 0, nil))
		require.Equal(t, 4, d.OpenCount())
	})
	t.Run("finite budget drains runner", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(250, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, recorded, 1)
		runner := subscribeOrders(t, client)
		done := make(chan error, 1)
		go func() { done <- runner.Run(context.Background()) }()
		first := <-d.created
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		d.setFailConsumers(1)
		d.setFailOpens(1)
		first.sendError(consumerTransient(d, "transient"))
		advanceReconnect(t, recorded, 500*time.Millisecond, 1)
		err := waitCh(t, done, 2*time.Second, "runner exhaustion")
		k, ok := driver.Classify(err)
		require.True(t, ok && k == driver.KindFatal)
		require.Equal(t, lifecycle.Closed, runnerState(runner))
	})
	t.Run("close keeps shutdown separate and health reports reconnecting", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(300, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, recorded, 0)
		client.reconnectRandom = func() float64 { return 1 }
		require.NoError(t, client.requestReconnect(errors.New("transient"), 0))
		waitReconnectCondition(t, func() bool { return client.isReconnecting() && recorded.sleepCount() == 1 })
		require.ErrorContains(t, client.Health(context.Background()), "client is reconnecting")
		client.mu.Lock()
		life := client.lifecycleLocked()
		client.mu.Unlock()
		require.Equal(t, lifecycle.Ready, life)
		require.NoError(t, client.Close(context.Background()))
		require.ErrorIs(t, client.awaitRebuild(context.Background(), nil, 0, nil), context.Canceled)
		waitSignal(t, client.supervisorDone, time.Second, "supervisorDone")
	})
}

func TestSubscriptionFailureRecording(t *testing.T) {
	t.Run("a copy that cannot be published is no subscription failure", func(t *testing.T) {
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, nil, 0)
		runner := reconnectSub(t, client, "orders", "orders.created", func(context.Context, *Event) error { return errors.New("handler failed") }, func(s *Subscription) { s.Retry = RetryConfig{MaxAttempts: 1} })
		pubErr := errors.New("dead-letter publish failed")
		d.setPublishError(pubErr)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		done := make(chan error, 1)
		go func() { done <- runner.Run(ctx) }()
		c := <-d.created
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		require.True(t, c.send(validReconnectMessage(t, "succ-fail")))
		waitReconnectCondition(t, func() bool { return errors.Is(client.Ready(context.Background()), pubErr) })
		require.NoError(t, client.Health(context.Background()))
		require.Empty(t, done)
		cancel()
		require.NoError(t, waitCh(t, done, 3*time.Second, "Run"))
		require.NoError(t, client.Health(context.Background()))
	})
	t.Run("fatal reconnect failure recorded", func(t *testing.T) {
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, nil, 0)
		client.reconnectRandom = func() float64 { return 0 }
		runner := subscribeOrders(t, client)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		done := make(chan error, 1)
		go func() { done <- runner.Run(ctx) }()
		<-d.created
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		openErr := &driver.Error{Driver: d.Name(), Op: "open", K: driver.KindFatal, Err: errors.New("credentials rejected")}
		d.setFailOpensWithError(1, openErr)
		require.NoError(t, client.requestReconnect(errors.New("connection lost"), 0))
		require.ErrorIs(t, waitCh(t, done, 3*time.Second, "Run"), openErr)
		h := client.Health(context.Background())
		require.ErrorIs(t, h, openErr)
		require.ErrorContains(t, h, "subscription orders failed")
	})
	t.Run("clears only on fresh start and one entry per name", func(t *testing.T) {
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, nil, 0)
		client.reconnectRandom = func() float64 { return 0 }
		start := func(r *Runner) <-chan error {
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			ch := make(chan error, 1)
			go func() { ch <- r.Run(ctx) }()
			return ch
		}
		firstDone := start(subscribeOrders(t, client))
		f1 := &driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindFatal, Err: errors.New("permission denied")}
		(<-d.created).sendError(f1)
		require.ErrorIs(t, waitCh(t, firstDone, 2*time.Second, "first"), f1)
		require.ErrorIs(t, client.Health(context.Background()), f1)
		second := subscribeOrders(t, client)
		start(second)
		<-d.created
		waitReconnectCondition(t, func() bool { return runnerState(second) == lifecycle.Ready })
		require.NoError(t, client.Health(context.Background()))
		thirdDone := start(subscribeOrders(t, client))
		c3 := <-d.created
		f3 := &driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindFatal, Err: errors.New("quota exceeded")}
		c3.sendError(f3)
		require.ErrorIs(t, waitCh(t, thirdDone, 2*time.Second, "third"), f3)
		require.NoError(t, client.requestReconnect(errors.New("lost"), 0))
		waitReconnectCondition(t, func() bool {
			return d.OpenCount() == 2 && runnerState(second) == lifecycle.Ready && !client.isReconnecting()
		})
		require.ErrorIs(t, client.Health(context.Background()), f3)

		// One entry per name when two runners fail fatally.
		d2 := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		c2 := newReconnectTestClient(t, d2, nil, 0)
		rA, rB := subscribeOrders(t, c2), subscribeOrders(t, c2)
		dA, dB := make(chan error, 1), make(chan error, 1)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		go func() { dA <- rA.Run(ctx) }()
		go func() { dB <- rB.Run(ctx) }()
		cs := []*reconnectTestConsumer{waitCh(t, d2.created, 2*time.Second, "c0"), waitCh(t, d2.created, 2*time.Second, "c1")}
		waitReconnectCondition(t, func() bool { return runnerState(rA) == lifecycle.Ready && runnerState(rB) == lifecycle.Ready })
		cs[0].sendError(&driver.Error{Driver: d2.Name(), Op: "consumer", K: driver.KindFatal, Err: errors.New("e1")})
		cs[1].sendError(&driver.Error{Driver: d2.Name(), Op: "consumer", K: driver.KindFatal, Err: errors.New("e2")})
		require.Error(t, waitCh(t, dA, 2*time.Second, "rA"))
		require.Error(t, waitCh(t, dB, 2*time.Second, "rB"))
		require.Equal(t, 1, strings.Count(c2.Health(context.Background()).Error(), "brokerkit: subscription orders failed"))
	})
	t.Run("cancelled drained and refused runs do not record", func(t *testing.T) {
		// Ordinary failure IS recorded.
		d0 := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		c0 := newReconnectTestClient(t, d0, nil, 0)
		r0 := subscribeOrders(t, c0)
		fatal := errors.New("ordinary runner failure")
		r0.recordRunExit(context.Background(), fatal)
		require.ErrorIs(t, c0.Health(context.Background()), fatal)

		for _, tc := range []struct {
			name string
			stop func(*testing.T, *Client, context.CancelFunc)
			want string
		}{
			{"caller cancel", func(_ *testing.T, _ *Client, cancel context.CancelFunc) { cancel() }, ""},
			{"client close", func(t *testing.T, c *Client, _ context.CancelFunc) { require.NoError(t, c.Close(context.Background())) }, "closed"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				entered := make(chan struct{})
				d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
				d.consumerOpenHook = func(ctx context.Context, _ string) error { close(entered); <-ctx.Done(); return context.Canceled }
				c := newReconnectTestClient(t, d, nil, 0)
				r := subscribeOrders(t, c)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- r.Run(ctx) }()
				waitSignal(t, entered, 2*time.Second, "open entered")
				tc.stop(t, c, cancel)
				_ = waitCh(t, done, 2*time.Second, "Run")
				if tc.want == "" {
					require.NoError(t, c.Health(context.Background()))
				} else {
					require.ErrorContains(t, c.Health(context.Background()), tc.want)
				}
				assertNoRecordedFailure(t, c, "orders")
			})
		}
		t.Run("second run refused", func(t *testing.T) {
			d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
			c := newReconnectTestClient(t, d, nil, 0)
			r := subscribeOrders(t, c)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			go func() { _ = r.Run(ctx) }()
			<-d.created
			waitReconnectCondition(t, func() bool { return runnerState(r) == lifecycle.Ready })
			require.ErrorContains(t, r.Run(context.Background()), "already running")
			require.NoError(t, c.Health(context.Background()))
			assertNoRecordedFailure(t, c, "orders")
		})
	})
	// The failed runner's teardown is held while a second runner of the same name starts. The late
	// exit must neither mark the live name failed nor overwrite a newer failure.
	t.Run("late exit does not restore failure cleared or replaced", func(t *testing.T) {
		for _, replace := range []bool{false, true} {
			name := "cleared"
			if replace {
				name = "replaced"
			}
			t.Run(name, func(t *testing.T) {
				d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
				client := newReconnectTestClient(t, d, nil, 0)
				oldR := subscribeOrders(t, client)
				oldCtx, cancelOld := context.WithCancel(context.Background())
				t.Cleanup(cancelOld)
				oldDone := make(chan error, 1)
				go func() { oldDone <- oldR.Run(oldCtx) }()
				oldC := <-d.created
				entered, release := oldC.holdStop()
				t.Cleanup(release)
				waitReconnectCondition(t, func() bool { return runnerState(oldR) == lifecycle.Ready })
				fatal := &driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindFatal, Err: errors.New("permission denied")}
				oldC.sendError(fatal)
				waitReconnectCondition(t, func() bool { return errors.Is(client.Health(context.Background()), fatal) })
				waitSignal(t, entered, 2*time.Second, "old stop held")
				newR := subscribeOrders(t, client)
				newCtx, cancelNew := context.WithCancel(context.Background())
				t.Cleanup(cancelNew)
				newDone := make(chan error, 1)
				go func() { newDone <- newR.Run(newCtx) }()
				newC := <-d.created
				waitReconnectCondition(t, func() bool { return runnerState(newR) == lifecycle.Ready })
				require.NoError(t, client.Health(context.Background()))
				var newFatal error
				if replace {
					newFatal = &driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindFatal, Err: errors.New("quota exceeded")}
					newC.sendError(newFatal)
					require.ErrorIs(t, waitCh(t, newDone, 2*time.Second, "new runner"), newFatal)
				}
				release()
				require.ErrorIs(t, waitCh(t, oldDone, 2*time.Second, "old runner"), fatal)
				if replace {
					h := client.Health(context.Background())
					require.ErrorIs(t, h, newFatal)
					require.NotErrorIs(t, h, fatal)
				} else {
					require.NoError(t, client.Health(context.Background()))
				}
			})
		}
	})
}

func TestReconnectProtocolBehaviour(t *testing.T) {
	t.Run("release failure still abandons every subscription", func(t *testing.T) {
		var sink logSink
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClientWithLogger(t, d, nil, 0, slog.New(slog.NewTextHandler(&sink, nil)))
		client.reconnectRandom = func() float64 { return 0 }
		var aH, bH atomic.Int32
		alpha, beta := namedRunner(t, client, "alpha", &aH), namedRunner(t, client, "beta", &bH)
		initial, done := startRunners(t, d, map[string]*Runner{"alpha": alpha, "beta": beta})
		waitReconnectCondition(t, func() bool { return runnerState(alpha) == lifecycle.Ready && runnerState(beta) == lifecycle.Ready })
		releaseErr := errors.New("release failed")
		initial["alpha"].setFailRelease(1, releaseErr)
		require.NoError(t, client.requestReconnect(errors.New("lost"), 0))
		rebuilt := waitConsumers(t, d, 2)
		waitReconnectCondition(t, func() bool { return runnerState(alpha) == lifecycle.Ready && runnerState(beta) == lifecycle.Ready })
		require.True(t, rebuilt["alpha"].send(validReconnectMessage(t, "a")))
		require.True(t, rebuilt["beta"].send(validReconnectMessage(t, "b")))
		waitReconnectCondition(t, func() bool { return aH.Load() == 1 && bH.Load() == 1 })
		require.Empty(t, done["alpha"])
		require.Empty(t, done["beta"])
		require.NoError(t, client.Health(context.Background()))
		for _, want := range []string{"level=WARN", "subscription=alpha", releaseErr.Error()} {
			require.Contains(t, sink.String(), want)
		}
	})
	// The runner's own repair cannot open, and the first replacement connection fails too. The
	// rebuild must still report the runner's cause.
	t.Run("survives failed replacement", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(810, 0))
		recorded := &recordingClock{Fake: fake, sleepStarted: make(chan chan struct{}, 4)}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		var output logSink
		client := newReconnectTestClientWithLogger(t, d, recorded, 0, slog.New(slog.NewTextHandler(&output, nil)))
		client.reconnectRandom = func() float64 { return 1 }
		var handled atomic.Int32
		runner := namedRunner(t, client, "orders", &handled)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		go func() { _ = runner.Run(ctx) }()
		first := <-d.created
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		d.setFailConsumersWithError(1, errors.New("consumer unavailable"))
		d.setFailOpens(1)
		first.sendError(consumerTransient(d, "disconnected"))
		advanceReconnect(t, recorded, reconnectDriverInitialInterval, 1)
		advanceReconnect(t, recorded, 2*reconnectDriverInitialInterval, 2)
		repl := waitCh(t, d.created, 2*time.Second, "replacement")
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready && !client.isReconnecting() })
		require.Equal(t, 3, d.OpenCount())
		require.Equal(t, 1, strings.Count(output.String(), "brokerkit reconnect started"))
		require.Contains(t, output.String(), "consumer unavailable")
		require.True(t, repl.send(validReconnectMessage(t, "after")))
		waitReconnectCondition(t, func() bool { return handled.Load() == 1 })
		require.NoError(t, client.Health(context.Background()))
	})
	// This runner starts during a rebuild and waits for it. Draining must end that wait.
	t.Run("drain ends reconnect wait before consumer opens", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(820, 0)), sleepStarted: make(chan chan struct{}, 4)}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, recorded, 0)
		client.reconnectRandom = func() float64 { return 1 }
		var cH, wH atomic.Int32
		causing, waiting := namedRunner(t, client, "causing", &cH), namedRunner(t, client, "waiting", &wH)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		cDone := make(chan error, 1)
		go func() { cDone <- causing.Run(ctx) }()
		cc := <-d.created
		waitReconnectCondition(t, func() bool { return runnerState(causing) == lifecycle.Ready })
		d.setFailConsumers(1)
		cc.sendError(consumerTransient(d, "disconnected"))
		waitReconnectCondition(t, func() bool { return client.isReconnecting() && recorded.sleepCount() == 1 })
		wDone := make(chan error, 1)
		go func() { wDone <- waiting.Run(context.Background()) }()
		waitReconnectCondition(t, func() bool { waiting.mu.Lock(); defer waiting.mu.Unlock(); return waiting.started })
		dDone := make(chan error, 1)
		go func() { dDone <- waiting.Drain(context.Background()) }()
		require.NoError(t, waitCh(t, dDone, 2*time.Second, "Drain"))
		require.NoError(t, waitCh(t, wDone, 2*time.Second, "Run"))
		require.Empty(t, d.created)
		cancel()
		_ = waitCh(t, cDone, 2*time.Second, "causing")
	})
	t.Run("rebuilds every abandoned runner and retires cleanly", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(830, 0)), sleepStarted: make(chan chan struct{}, 4)}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, recorded, 0)
		client.reconnectRandom = func() float64 { return 1 }
		openStarted, openRelease := make(chan struct{}), make(chan struct{})
		var releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(openRelease) }) })
		d.consumerOpenHook = secondConsumerOpenGate("victim", openStarted, openRelease, false, nil)
		var cH, vH atomic.Int32
		causing, victim := namedRunner(t, client, "causing", &cH), namedRunner(t, client, "victim", &vH)
		consumers, done := startRunners(t, d, map[string]*Runner{"causing": causing, "victim": victim})
		waitReconnectCondition(t, func() bool { return runnerState(causing) == lifecycle.Ready && runnerState(victim) == lifecycle.Ready })
		d.setFailConsumers(1)
		consumers["causing"].sendError(consumerTransient(d, "disconnected"))
		advanceReconnect(t, recorded, reconnectDriverInitialInterval, 1)
		waitSignal(t, openStarted, 2*time.Second, "victim open")
		require.Equal(t, 2, d.OpenCount())
		require.Zero(t, d.connAt(0).openAtClose.Load())
		require.NoError(t, client.Health(context.Background()))
		releaseOnce.Do(func() { close(openRelease) })
		live := waitConsumers(t, d, 2)
		for name, c := range live {
			require.NotSame(t, consumers[name], c)
			require.Same(t, d.connAt(1), c.conn)
		}
		waitReconnectCondition(t, func() bool {
			return runnerState(causing) == lifecycle.Ready && runnerState(victim) == lifecycle.Ready && !client.isReconnecting()
		})
		require.True(t, live["victim"].send(validReconnectMessage(t, "v")))
		waitReconnectCondition(t, func() bool { return vH.Load() == 1 })
		require.Empty(t, done["causing"])
		require.Empty(t, done["victim"])
	})
	// No rebuild is left to wait for.
	t.Run("supervisor exit stops waiting runners", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(840, 0)), sleepStarted: make(chan chan struct{}, 4)}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, recorded, 0)
		client.reconnectRandom = func() float64 { return 1 }
		var cH, vH atomic.Int32
		causing, victim := namedRunner(t, client, "causing", &cH), namedRunner(t, client, "victim", &vH)
		consumers, done := startRunners(t, d, map[string]*Runner{"causing": causing, "victim": victim})
		waitReconnectCondition(t, func() bool { return runnerState(causing) == lifecycle.Ready && runnerState(victim) == lifecycle.Ready })
		d.setFailConsumers(1)
		consumers["causing"].sendError(consumerTransient(d, "disconnected"))
		waitReconnectCondition(t, func() bool { return client.isReconnecting() && recorded.sleepCount() == 1 })
		client.supervisorCancel()
		for _, ch := range done {
			_ = waitCh(t, ch, 2*time.Second, "runner stop")
		}
		waitSignal(t, client.supervisorDone, time.Second, "supervisorDone")
		require.False(t, client.isReconnecting())
	})
	t.Run("finite budget stops waiting runner", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(850, 0)), sleepStarted: make(chan chan struct{}, 4)}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, recorded, 1)
		client.reconnectRandom = func() float64 { return 1 }
		var handled atomic.Int32
		runner := namedRunner(t, client, "orders", &handled)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		done := make(chan error, 1)
		go func() { done <- runner.Run(ctx) }()
		first := <-d.created
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		d.setFailConsumers(1)
		d.setFailOpens(1)
		first.sendError(consumerTransient(d, "disconnected"))
		advanceReconnect(t, recorded, reconnectDriverInitialInterval, 1)
		runErr := waitCh(t, done, 2*time.Second, "Run")
		k, ok := driver.Classify(runErr)
		require.True(t, ok && k == driver.KindFatal)
		client.mu.Lock()
		ex := client.reconnectErr
		recErr := client.failedSubscriptions["orders"].err
		client.mu.Unlock()
		require.ErrorIs(t, runErr, ex)
		require.ErrorIs(t, recErr, ex)
		require.ErrorIs(t, client.Health(context.Background()), ex)
		require.NotEqual(t, lifecycle.Ready, runnerState(runner))
	})
	// The connection refuses Close while it carries a consumer, so the reconnect waits for the
	// release and retries one that failed.
	t.Run("retired close waits for abandoned release and retries failed release", func(t *testing.T) {
		for _, failFirst := range []bool{false, true} {
			name := "holds release"
			if failFirst {
				name = "retries failed release"
			}
			t.Run(name, func(t *testing.T) {
				recorded := &recordingClock{Fake: clock.NewFake(time.Unix(860, 0)), sleepStarted: make(chan chan struct{}, 4)}
				d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
				client := newReconnectTestClient(t, d, recorded, 0)
				client.reconnectRandom = func() float64 { return 1 }
				var cH, vH atomic.Int32
				causing, victim := namedRunner(t, client, "causing", &cH), namedRunner(t, client, "victim", &vH)
				consumers, _ := startRunners(t, d, map[string]*Runner{"causing": causing, "victim": victim})
				for _, pf := range d.prefetchesSnapshot() {
					require.Positive(t, pf)
				}
				waitReconnectCondition(t, func() bool { return runnerState(causing) == lifecycle.Ready && runnerState(victim) == lifecycle.Ready })
				retiring := d.connAt(0)
				retiring.refuseCloseWithConsumers.Store(true)
				d.setFailConsumers(1)
				if failFirst {
					consumers["victim"].setFailRelease(1, errors.New("release failed"))
					consumers["causing"].sendError(consumerTransient(d, "disconnected"))
				} else {
					entered, release := consumers["victim"].holdRelease()
					t.Cleanup(release)
					consumers["causing"].sendError(consumerTransient(d, "disconnected"))
					waitSignal(t, entered, 2*time.Second, "release held")
					// The backoff starts only after the release returns, so a reconnect that runs
					// ahead shows here.
					require.Zero(t, recorded.sleepCount())
					require.Equal(t, int32(1), retiring.openConsumers.Load())
					release()
				}
				advanceReconnect(t, recorded, reconnectDriverInitialInterval, 1)
				waitReconnectCondition(t, func() bool { return !client.isReconnecting() })
				require.True(t, retiring.closed.Load())
				require.Zero(t, retiring.openAtClose.Load())
				require.Zero(t, retiring.openConsumers.Load())
				require.NoError(t, client.Health(context.Background()))
			})
		}
	})
}

func TestTopologyReplayAndDeclaredDestinations(t *testing.T) {
	// A handler still running at the swap publishes its retry copy on the new connection before its
	// runner reopens there. A driver learns delayed destinations only from EnsureTopology on that
	// connection. This runner never runs, so only the reconnect can make that call.
	t.Run("replays subscription topology on replacement", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(510, 0)), sleepStarted: make(chan chan struct{}, 4)}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 4)}
		client := newReconnectTestClient(t, d, recorded, 0)
		client.reconnectRandom = func() float64 { return 1 }
		runner := reconnectSub(t, client, "orders", "orders.created", nil, func(s *Subscription) {
			s.Retry = RetryConfig{MaxAttempts: 2, InitialInterval: 250 * time.Millisecond}
		})
		client.mu.Lock()
		want := subscriptionTopologySpecs(client.effective, client.source, runner.subscription)
		client.mu.Unlock()
		var delayed []string
		for _, dest := range want.Destinations {
			if dest.Delay > 0 {
				delayed = append(delayed, dest.Name)
			}
		}
		require.NotEmpty(t, delayed)
		require.NoError(t, client.requestReconnect(errors.New("transient"), 0))
		waitSignal(t, waitCh(t, recorded.sleepStarted, 2*time.Second, "sleep token"), 2*time.Second, "sleep reg")
		recorded.Advance(reconnectDriverInitialInterval)
		waitReconnectCondition(t, func() bool { return !client.isReconnecting() })
		ensured := d.connAt(1).admin.ensuredDestinations()
		for _, name := range delayed {
			_, ok := ensured[name]
			require.True(t, ok, "missing %q", name)
		}
	})
	// The gate holds every replay, so a serial replay never reaches the second one.
	t.Run("replays topologies concurrently", func(t *testing.T) {
		const subs = 6
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(530, 0)), sleepStarted: make(chan chan struct{}, 4)}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 4)}
		client := newReconnectTestClient(t, d, recorded, 0)
		client.reconnectRandom = func() float64 { return 1 }
		gate := make(chan struct{})
		entered := make(chan struct{}, subs)
		var conc, peak atomic.Int32
		d.refuseTopology = func(driver.TopologySpec) error {
			cur := conc.Add(1)
			for {
				p := peak.Load()
				if cur <= p || peak.CompareAndSwap(p, cur) {
					break
				}
			}
			entered <- struct{}{}
			<-gate
			conc.Add(-1)
			return nil
		}
		for _, name := range []string{"orders-a", "orders-b", "orders-c", "orders-d", "orders-e", "orders-f"} {
			reconnectSub(t, client, name, "orders.created", nil)
		}
		require.NoError(t, client.requestReconnect(errors.New("lost"), 0))
		advanceReconnect(t, recorded, reconnectDriverInitialInterval, 1)
		for range topologyReplayConcurrency {
			waitSignal(t, entered, 2*time.Second, "concurrent replay")
		}
		close(gate)
		waitReconnectCondition(t, func() bool { return !client.isReconnecting() })
		require.Equal(t, int32(topologyReplayConcurrency), peak.Load())
		d.connAt(1).admin.mu.Lock()
		replays := len(d.connAt(1).admin.specs)
		d.connAt(1).admin.mu.Unlock()
		require.Equal(t, subs, replays)
	})
	// One refused subscription must not keep the whole client off the new connection. Its own
	// runner reports the refusal when it reopens.
	t.Run("installs replacement when one topology is refused", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(520, 0)), sleepStarted: make(chan chan struct{}, 4)}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 4)}
		client := newReconnectTestClient(t, d, recorded, 0)
		client.reconnectRandom = func() float64 { return 1 }
		orders := reconnectSub(t, client, "orders", "orders.created", nil, func(s *Subscription) {
			s.Retry = RetryConfig{MaxAttempts: 2, InitialInterval: 250 * time.Millisecond}
		})
		reconnectSub(t, client, "billing", "billing.charged", nil, func(s *Subscription) {
			s.Retry = RetryConfig{MaxAttempts: 2, InitialInterval: 250 * time.Millisecond}
		})
		refused := &driver.Error{Driver: d.Name(), Op: "ensure_topology", K: driver.KindFatal, Err: errors.New("precondition failed")}
		d.refuseTopology = func(spec driver.TopologySpec) error {
			for _, dest := range spec.Destinations {
				if strings.Contains(dest.Name, "billing") {
					return refused
				}
			}
			return nil
		}
		require.NoError(t, client.requestReconnect(errors.New("transient"), 0))
		waitSignal(t, waitCh(t, recorded.sleepStarted, 2*time.Second, "sleep token"), 2*time.Second, "sleep reg")
		recorded.Advance(reconnectDriverInitialInterval)
		waitReconnectCondition(t, func() bool { return !client.isReconnecting() })
		client.mu.Lock()
		installed, epoch := client.current.conn == driver.Conn(d.connAt(1)), client.current.epoch
		want := subscriptionTopologySpecs(client.effective, client.source, orders.subscription)
		client.mu.Unlock()
		require.True(t, installed && epoch == 2)
		require.False(t, d.connAt(1).closed.Load())
		ensured := d.connAt(1).admin.ensuredDestinations()
		for _, dest := range want.Destinations {
			_, ok := ensured[dest.Name]
			require.True(t, ok, "missing %q", dest.Name)
		}
	})
	// The capabilities change during the open's topology call. Caps and lanes must come from the
	// plan made with the captured connection, or they would name destinations the consumer was
	// never given.
	t.Run("consumer caps and scheduler lanes match declared destinations", func(t *testing.T) {
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 4)}
		client := newReconnectTestClient(t, d, clock.NewReal(), 0)
		runner := reconnectSub(t, client, "orders", "orders.created", nil, func(s *Subscription) {
			s.Priorities = []Priority{PriorityHigh, PriorityLow}
			s.Retry = RetryConfig{MaxAttempts: 2, InitialInterval: 250 * time.Millisecond}
		})
		d.connAt(0).admin.refuse = func(driver.TopologySpec) error {
			client.mu.Lock()
			client.effective.Fanout = driver.FanoutAtPublish
			client.mu.Unlock()
			return nil
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- runner.Run(ctx) }()
		waitCh(t, d.created, time.Second, "consumer")
		d.mu.Lock()
		cfg := d.consumerConfigs[0]
		d.mu.Unlock()
		declared := map[string]bool{}
		for _, dest := range cfg.Destinations {
			declared[dest] = true
		}
		for dest := range cfg.PerDestination {
			require.True(t, declared[dest], "cap keyed on undeclared %q", dest)
		}
		plan := runner.currentPlan().lanes
		require.NotEmpty(t, plan)
		scheduler, err := newRunnerScheduler(runner)
		require.NoError(t, err)
		for _, lane := range plan {
			require.True(t, declared[lane.destination])
			require.NoError(t, scheduler.Enqueue(lane.id, sched.Item{}))
		}
		for _, lane := range newPromotionLimiter(runner).lanes {
			require.True(t, declared[lane.destination])
		}
		cancel()
		<-done
	})
}

func TestRetirementCeilingAndRetryLoop(t *testing.T) {
	// Each reconnect retires one connection whose close fails. At the ceiling an attempt is refused
	// before it opens anything. Releasing one later lowers the count but does not clear the failed
	// state.
	t.Run("ceiling refuses ninth reconnect and retry releases without recovering", func(t *testing.T) {
		client, d, recorded := newRetirementTestClientWithCloseTimeout(t, time.Minute)
		armRetirementFailures(d, 1000)
		for range retirementCeiling - 1 {
			reconnectLeavingRetirement(t, client, recorded)
		}
		require.Equal(t, retirementCeiling-1, heldRetirementCount(client))
		require.Equal(t, retirementCeiling, d.OpenCount())
		driveRetirementReconnect(t, client, recorded)
		waitHeldRetirements(t, client, retirementCeiling)
		opensAtCeiling := d.OpenCount()
		require.ErrorIs(t, requestRefusedReconnect(t, client), errRetirementsExhausted)
		require.Equal(t, opensAtCeiling, d.OpenCount())
		require.ErrorIs(t, client.Health(context.Background()), errRetirementsExhausted)
		_, pubErr := client.Publisher().Publish(context.Background(), "orders.created", "refused")
		require.ErrorIs(t, pubErr, errRetirementsExhausted)
		released := retirementConnection(d, 0)
		released.closeMu.Lock()
		released.closeFailures, released.closeErr = 0, nil
		released.closeMu.Unlock()
		recorded.Advance(time.Minute)
		waitHeldRetirements(t, client, retirementCeiling-1)
		require.True(t, released.closed.Load())
		require.ErrorIs(t, client.Health(context.Background()), errRetirementsExhausted)
		require.Equal(t, opensAtCeiling, d.OpenCount())
	})
	t.Run("failed discarded producer held counted and retried", func(t *testing.T) {
		client, d, recorded := newRetirementTestClient(t)
		old := retirementConnection(d, 0)
		p, err := old.Producer(context.Background(), driver.ProducerConfig{})
		require.NoError(t, err)
		old.closeMu.Lock()
		old.producerFailures, old.producerErr = 1, errors.New("discarded producer close failed")
		old.closeMu.Unlock()
		closeDiscardedProducer(client, p, 1, context.Background())
		require.Equal(t, 1, heldRetirementCount(client))
		require.Equal(t, int32(1), old.producerCloseCalls.Load())
		waitReconnectCondition(t, func() bool { return recorded.NumWaiters() == 1 })
		recorded.Advance(100 * time.Millisecond)
		waitHeldRetirements(t, client, 0)
		require.Equal(t, int32(2), old.producerCloseCalls.Load())
	})
	t.Run("retry succeeds while client runs", func(t *testing.T) {
		client, d, recorded := newRetirementTestClient(t)
		old := retirementConnection(d, 0)
		old.closeMu.Lock()
		old.closeFailures, old.closeErr = 1, errors.New("connection close failed")
		old.closeMu.Unlock()
		driveRetirementReconnect(t, client, recorded)
		recorded.Advance(time.Minute)
		waitHeldRetirements(t, client, 0)
		require.Equal(t, int32(2), old.closeCalls.Load())
		require.NoError(t, client.Close(context.Background()))
	})
	t.Run("retry backs off on fake clock", func(t *testing.T) {
		client, d, recorded := newRetirementTestClient(t)
		initial := retirementConnection(d, 0)
		initial.closeMu.Lock()
		initial.closeFailures, initial.closeErr = 1000, errors.New("connection close failed")
		initial.closeMu.Unlock()
		driveRetirementReconnect(t, client, recorded)
		waitHeldRetirements(t, client, 1)
		step := 100 * time.Millisecond
		// Each retry is scheduled from the time its failure is recorded. Advancing before that
		// would move the deadline instead of expiring it.
		waitRetirementScheduled(t, client)
		recorded.Advance(step)
		waitReconnectCondition(t, func() bool { return initial.closeCalls.Load() >= 2 })
		waitRetirementScheduled(t, client)
		recorded.Advance(step)
		require.Equal(t, int32(2), initial.closeCalls.Load())
		recorded.Advance(step)
		waitReconnectCondition(t, func() bool { return initial.closeCalls.Load() >= 3 })
		waitRetirementScheduled(t, client)
		for range 3 {
			recorded.Advance(step)
		}
		require.Equal(t, int32(3), initial.closeCalls.Load())
		recorded.Advance(step)
		waitReconnectCondition(t, func() bool { return initial.closeCalls.Load() >= 4 })
	})
	// Close must join the held retry and not start a second close beside it.
	t.Run("never closes one connection concurrently", func(t *testing.T) {
		client, d, recorded := newRetirementTestClient(t)
		armRetirementFailures(d, 1000)
		reconnectLeavingRetirement(t, client, recorded)
		old := retirementConnection(d, 0)
		gate := make(chan struct{})
		var once sync.Once
		t.Cleanup(func() { once.Do(func() { close(gate) }) })
		old.closeMu.Lock()
		old.closeGateHold = &gate
		old.closeMu.Unlock()
		recorded.Advance(100 * time.Millisecond)
		waitReconnectCondition(t, func() bool { return old.closeInFlight.Load() == 1 })
		for _, c := range d.connections {
			c.closeMu.Lock()
			c.closeFailures, c.closeErr = 0, nil
			c.closeMu.Unlock()
		}
		closed := make(chan error, 1)
		go func() { closed <- client.Close(context.Background()) }()
		time.Sleep(50 * time.Millisecond)
		require.Equal(t, int32(1), old.closeInFlight.Load())
		once.Do(func() { close(gate) })
		require.NoError(t, waitCh(t, closed, 2*time.Second, "Close"))
		require.Equal(t, int32(2), old.closeCalls.Load())
	})
	t.Run("stops at close", func(t *testing.T) {
		before := moduleGoroutineIDs()
		client, d, recorded := newRetirementTestClient(t)
		armRetirementFailures(d, 1000)
		reconnectLeavingRetirement(t, client, recorded)
		closed := make(chan error, 1)
		go func() { closed <- client.Close(context.Background()) }()
		require.Equal(t, 100*time.Millisecond, nextRetirementTimer(t, recorded))
		recorded.Advance(100 * time.Millisecond)
		_ = waitCh(t, closed, 2*time.Second, "Close")
		beforeCalls := retirementConnection(d, 0).closeCalls.Load()
		recorded.Advance(time.Hour)
		require.Equal(t, beforeCalls, retirementConnection(d, 0).closeCalls.Load())
		assertNoNewModuleGoroutines(t, before, 2*time.Second)
	})
}

func TestWakeWaiters(t *testing.T) {
	client := &Client{current: currentConnection{epoch: 1}, attempt: &rebuildAttempt{done: make(chan struct{})}}
	errFirst := errors.New("first attempt failed")
	client.mu.Lock()
	first := client.attempt
	client.wakeWaitersLocked(errFirst)
	second := client.attempt
	client.wakeWaitersLocked(nil)
	client.mu.Unlock()
	require.ErrorIs(t, first.err, errFirst)
	require.NoError(t, second.err)
	waitSignal(t, first.done, time.Second, "first wake")
	waitSignal(t, second.done, time.Second, "second wake")
}

// A draining runner is leaving, so its failed consumer release must not rebuild
// the connection the client's other runners are using.
func TestDrainingRunnerDoesNotRequestReconnect(t *testing.T) {
	t.Parallel()
	client := &Client{lifecycle: lifecycleIn(lifecycle.Ready), supervisorCtx: context.Background(), reconnectRequests: make(chan reconnectRequest, 1)}
	drain := make(chan struct{})
	close(drain)
	require.ErrorIs(t, client.awaitRebuild(context.Background(), errors.New("release failed"), 0, drain), errRunnerDraining)
	require.Empty(t, client.reconnectRequests)
	require.False(t, client.isReconnecting())
}

// A drain can arrive while the runner waits for a failed consumer's release.
// The runner then leaves: it neither opens another consumer nor rebuilds the
// connection, and Drain and Run report a release that failed.
func TestDrainDuringARepairRelease(t *testing.T) {
	refused := errors.New("release refused")
	for _, tc := range []struct {
		name     string
		failures int
		want     error
	}{
		{"release succeeds", 0, nil},
		{"release fails", 1, refused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
			client := newReconnectTestClient(t, d, nil, 0)
			var handled atomic.Int32
			runner := namedRunner(t, client, "orders", &handled)
			runDone := make(chan error, 1)
			go func() { runDone <- runner.Run(context.Background()) }()
			consumer := waitCh(t, d.created, 2*time.Second, "consumer")
			waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
			consumer.setFailRelease(tc.failures, refused)
			entered, let := consumer.holdRelease()
			t.Cleanup(let)
			consumer.sendError(consumerTransient(d, "transient"))
			waitSignal(t, entered, 2*time.Second, "repair release")

			drainDone := make(chan error, 1)
			go func() { drainDone <- runner.Drain(context.Background()) }()
			waitSignal(t, runner.drainStarted, 2*time.Second, "drain")
			let()

			drainErr := waitCh(t, drainDone, 5*time.Second, "Drain")
			runErr := waitCh(t, runDone, 5*time.Second, "Run")
			require.ErrorIs(t, drainErr, tc.want)
			require.ErrorIs(t, runErr, tc.want)
			require.Empty(t, d.created, "a draining runner opened another consumer")
			require.Equal(t, 1, d.OpenCount())
			require.False(t, client.isReconnecting())
			require.NoError(t, client.Close(context.Background()))
			require.True(t, consumer.closed.Load(), "Close must finish a release the drain could not")
		})
	}
}
