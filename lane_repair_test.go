package brokerkit

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

// laneRepairReleaseGate is shared by every consumer the driver opened.
type laneRepairReleaseGate struct {
	started, held chan struct{}
	once          sync.Once
}

func (g *laneRepairReleaseGate) enter() { g.once.Do(func() { close(g.started) }); <-g.held }

type laneRepairDriver struct {
	mu                                               sync.Mutex
	opens                                            int
	connections                                      []*laneRepairConn
	created                                          chan *laneRepairConsumer
	failNext, blockNext                              bool
	blockStarted, blockRelease                       chan struct{}
	publishedConn                                    *laneRepairConn
	pending                                          map[string][]*laneRepairConsumer
	publishCalls                                     int
	firstPublishStarted, firstPublishRelease         chan struct{}
	successorPublishStarted, successorPublishRelease chan struct{}
	drainStarted, drainRelease                       chan struct{}
	releaseGate                                      *laneRepairReleaseGate
}

func (d *laneRepairDriver) Name() string { return "lane-repair-test" }
func (*laneRepairDriver) Capabilities() driver.Capabilities {
	return driver.Capabilities{PerMessageAck: true, NativeDeliveryCount: true}
}

func (d *laneRepairDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.opens++
	conn := &laneRepairConn{driver: d, admin: &stubAdmin{}}
	d.connections = append(d.connections, conn)
	return conn, nil
}

func (d *laneRepairDriver) openCount() int { d.mu.Lock(); defer d.mu.Unlock(); return d.opens }
func (d *laneRepairDriver) blockNextConsumer() (<-chan struct{}, func()) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.blockNext, d.blockStarted, d.blockRelease = true, make(chan struct{}), make(chan struct{})
	rel := d.blockRelease
	var once sync.Once
	return d.blockStarted, func() { once.Do(func() { close(rel) }) }
}

type laneRepairConn struct {
	driver   *laneRepairDriver
	admin    driver.Admin
	producer atomic.Int32
}

func (c *laneRepairConn) Capabilities() driver.Capabilities { return c.driver.Capabilities() }
func (*laneRepairConn) BrokerInfo() driver.BrokerInfo {
	return driver.BrokerInfo{Kind: "lane-repair-test", Version: "1"}
}
func (c *laneRepairConn) Admin() driver.Admin       { return c.admin }
func (*laneRepairConn) Ping(context.Context) error  { return nil }
func (*laneRepairConn) Close(context.Context) error { return nil }
func (c *laneRepairConn) Producer(context.Context, driver.ProducerConfig) (driver.Producer, error) {
	c.producer.Add(1)
	return &laneRepairProducer{conn: c}, nil
}

func (c *laneRepairConn) Consumer(_ context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	d := c.driver
	d.mu.Lock()
	if d.failNext {
		d.failNext = false
		d.mu.Unlock()
		return nil, &driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindTransient, Err: errors.New("replacement consumer failed")}
	}
	if d.blockNext {
		d.blockNext = false
		started, release := d.blockStarted, d.blockRelease
		d.mu.Unlock()
		close(started)
		<-release
	} else {
		d.mu.Unlock()
	}
	con := &laneRepairConsumer{
		group: cfg.Group, conn: c, messages: make(chan driver.InboundMessage, 8), errors: make(chan error, 8),
		drainStarted: d.drainStarted, drainRelease: d.drainRelease, releaseGate: d.releaseGate,
	}
	d.created <- con
	return con, nil
}

type laneRepairProducer struct{ conn *laneRepairConn }

func (p *laneRepairProducer) Close(context.Context) error { p.conn.producer.Add(-1); return nil }
func (p *laneRepairProducer) Publish(context.Context, ...driver.OutboundMessage) error {
	d := p.conn.driver
	d.mu.Lock()
	d.publishedConn = p.conn
	d.publishCalls++
	call := d.publishCalls
	fs, fr, ss, sr := d.firstPublishStarted, d.firstPublishRelease, d.successorPublishStarted, d.successorPublishRelease
	d.mu.Unlock()
	if call == 1 && fs != nil {
		close(fs)
		<-fr
	}
	if call == 2 && ss != nil {
		close(ss)
		<-sr
	}
	return nil
}

type laneRepairConsumer struct {
	group                      string
	conn                       *laneRepairConn
	messages                   chan driver.InboundMessage
	errors                     chan error
	drainStarted, drainRelease chan struct{}
	released                   atomic.Bool
	once                       sync.Once
	stopCalls, releaseCalls    atomic.Int32
	releaseGate                *laneRepairReleaseGate
}

func (c *laneRepairConsumer) Messages() <-chan driver.InboundMessage { return c.messages }
func (c *laneRepairConsumer) Errors() <-chan error                   { return c.errors }
func (*laneRepairConsumer) Pause(...string) error                    { return nil }
func (*laneRepairConsumer) Resume(...string) error                   { return nil }
func (*laneRepairConsumer) Lag(context.Context) (map[string]int64, error) {
	return nil, driver.ErrUnsupported
}

func (c *laneRepairConsumer) close()                         { c.once.Do(func() { close(c.messages); close(c.errors) }) }
func (c *laneRepairConsumer) sendError(err error)            { c.errors <- err }
func (c *laneRepairConsumer) send(msg driver.InboundMessage) { c.messages <- msg }
func (c *laneRepairConsumer) Stop(context.Context) error     { c.stopCalls.Add(1); c.close(); return nil }

func (c *laneRepairConsumer) Drain(ctx context.Context) error {
	if c.drainStarted == nil {
		return nil
	}
	close(c.drainStarted)
	select {
	case <-c.drainRelease:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *laneRepairConsumer) Release(context.Context) error {
	c.releaseCalls.Add(1)
	if c.releaseGate != nil {
		c.releaseGate.enter()
	}
	c.released.Store(true)
	c.close()
	return nil
}

func waitLaneConsumer(t *testing.T, d *laneRepairDriver, group string) *laneRepairConsumer {
	t.Helper()
	d.mu.Lock()
	if pending := d.pending[group]; len(pending) > 0 {
		c := pending[0]
		d.pending[group] = pending[1:]
		d.mu.Unlock()
		return c
	}
	d.mu.Unlock()
	for {
		c := waitCh(t, d.created, 2*time.Second, "consumer "+group)
		if c.group == group {
			return c
		}
		d.mu.Lock()
		if d.pending == nil {
			d.pending = map[string][]*laneRepairConsumer{}
		}
		d.pending[c.group] = append(d.pending[c.group], c)
		d.mu.Unlock()
	}
}

func laneRepairMessage(t *testing.T, id, eventType string) driver.InboundMessage {
	t.Helper()
	headers, err := (Envelope{SpecVersion: "1.0", ID: id, Source: "/test/orders", Type: eventType, Priority: PriorityMedium}).EncodeHeaders(CoreMaxHeaderBytes)
	require.NoError(t, err)
	return driver.InboundMessage{Destination: "brokerkit.test." + eventType + ".medium", Headers: headerSlice(headers), Settle: &stubDelivery{}}
}

func laneRepairSubscription(name string, handled *atomic.Int32) Subscription {
	et := name + ".created"
	return Subscription{
		Name: name, Topics: []string{et}, Concurrency: 1, Prefetch: 12, HandlerTimeout: time.Second,
		Handlers: map[string]Handler{et: HandlerFunc(func(context.Context, *Event) error { handled.Add(1); return nil })},
	}
}

func startLaneRunner(t *testing.T, client *Client, sub Subscription) (*Runner, <-chan error) {
	t.Helper()
	runner, err := client.Subscribe(context.Background(), sub)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	t.Cleanup(func() { cancel(); _ = waitCh(t, done, 2*time.Second, "runner "+sub.Name) })
	return runner, done
}

func newLaneRepairClient(t *testing.T, d *laneRepairDriver) *Client {
	t.Helper()
	c, err := New(context.Background(), testClientConfig(t), WithDriver(d))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

func waitAtomicCount(t *testing.T, count *atomic.Int32, want int32) {
	t.Helper()
	waitUntil(t, 2*time.Second, func() bool { return count.Load() >= want })
}

func transientLaneError(d *laneRepairDriver) error {
	return &driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindTransient, Err: errors.New("lane closed")}
}

func TestCloseDrainsRunnerBeforeWaitingForPublishIdle(t *testing.T) {
	d := &laneRepairDriver{
		created:             make(chan *laneRepairConsumer, 8),
		firstPublishStarted: make(chan struct{}), firstPublishRelease: make(chan struct{}),
		successorPublishStarted: make(chan struct{}), successorPublishRelease: make(chan struct{}),
		drainStarted: make(chan struct{}), drainRelease: make(chan struct{}),
	}
	client := newLaneRepairClient(t, d)
	client.config.Lifecycle.DrainTimeout = 2 * time.Second
	sub := laneRepairSubscription("orders", new(atomic.Int32))
	sub.Retry = RetryConfig{MaxAttempts: 3, InitialInterval: time.Second, Tiers: []time.Duration{time.Second}}
	sub.Handlers["orders.created"] = HandlerFunc(func(context.Context, *Event) error { return errors.New("retry during drain") })
	runner, err := client.Subscribe(context.Background(), sub)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()
	var finished atomic.Bool
	var rF, rS, rD sync.Once
	release := func() {
		rD.Do(func() { close(d.drainRelease) })
		rS.Do(func() { close(d.successorPublishRelease) })
		rF.Do(func() { close(d.firstPublishRelease) })
	}
	t.Cleanup(func() {
		release()
		cancel()
		if !finished.Load() {
			_ = waitCh(t, runDone, 2*time.Second, "runner cleanup")
		}
	})
	consumer := waitLaneConsumer(t, d, "orders")
	waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
	pubDone := make(chan error, 1)
	go func() {
		_, err := client.Publisher().Publish(context.Background(), "orders.created", "in-flight")
		pubDone <- err
	}()
	waitSignal(t, d.firstPublishStarted, 2*time.Second, "first publish")
	client.mu.Lock()
	idle := make(chan struct{})
	client.publishIdle = idle
	client.mu.Unlock()
	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close(context.Background()) }()
	waitSignal(t, d.drainStarted, 2*time.Second, "drain start")
	consumer.send(laneRepairMessage(t, "drain-retry", "orders.created"))
	rD.Do(func() { close(d.drainRelease) })
	waitSignal(t, d.successorPublishStarted, 2*time.Second, "successor publish")
	select {
	case <-idle:
		t.Fatal("publish idle closed before successor publish accounted for")
	default:
	}
	rS.Do(func() { close(d.successorPublishRelease) })
	rF.Do(func() { close(d.firstPublishRelease) })
	require.NoError(t, waitCh(t, pubDone, 2*time.Second, "publish"))
	require.NoError(t, waitCh(t, closeDone, 2*time.Second, "Close"))
	cancel()
	require.NoError(t, waitCh(t, runDone, 2*time.Second, "Run"))
	finished.Store(true)
}

func TestSourceFailureTakesPrecedenceOverConsumerReport(t *testing.T) {
	release := make(chan struct{})
	consumer := &ownerPanicMessagesConsumer{ownerProbeConsumer: newOwnerProbeConsumer(), release: release}
	rec := newErrorHandlerRecorder()
	client, err := New(context.Background(), testClientConfig(t),
		WithDriver(&ownerProbeDriver{conn: &ownerProbeConn{consumer: consumer, producer: &dispatchProducer{}}}),
		withClock(clock.NewFake(time.Unix(0, 0))), WithErrorHandler(rec.handle))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner, err := client.Subscribe(context.Background(), ownerProbeSubscription())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var runErr error
	go func() { runErr = runner.Run(ctx); close(done) }()
	var once sync.Once
	t.Cleanup(func() {
		once.Do(func() { close(release) })
		cancel()
		waitSignal(t, done, 2*time.Second, "runner stop")
	})
	waitOwnerReady(t, runner)
	report := &driver.Error{Driver: "owner-probe", Op: "consumer", K: driver.KindTooLarge, Err: errors.New("message exceeds broker limit")}
	consumer.errors <- report
	rec.waitForCall(t, time.Second)
	once.Do(func() { close(release) })
	waitSignal(t, done, 2*time.Second, "source panic exit")
	require.ErrorContains(t, runErr, "owner test: messages channel is not available")
	require.NotErrorIs(t, runErr, report)
	h := client.Health(context.Background())
	require.ErrorIs(t, h, runErr)
	require.NotErrorIs(t, h, report)
}

func TestConsumerReportBelongsToGeneration(t *testing.T) {
	for _, ending := range []string{"live", "repaired-drain", "repaired-close"} {
		t.Run(driver.KindTooLarge.String()+"/"+ending, func(t *testing.T) {
			repaired := ending != "live"
			d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 8)}
			rec := newErrorHandlerRecorder()
			client, err := New(context.Background(), testClientConfig(t), WithDriver(d), withClock(clock.NewFake(time.Unix(940, 0))), WithErrorHandler(rec.handle))
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close(context.Background()) })
			var handled atomic.Int32
			runner, _ := startLaneRunner(t, client, laneRepairSubscription("orders", &handled))
			consumer := waitLaneConsumer(t, d, "orders")
			report := &driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindTooLarge, Err: errors.New("consumer report")}
			consumer.sendError(report)
			rec.waitForCall(t, time.Second)
			rec.mu.Lock()
			got := rec.calls[0].err
			rec.mu.Unlock()
			require.ErrorIs(t, got, report)
			if repaired {
				consumer.sendError(transientLaneError(d))
				waitLaneConsumer(t, d, "orders").send(laneRepairMessage(t, "after", "orders.created"))
				waitAtomicCount(t, &handled, 1)
			}
			if ending == "repaired-close" {
				require.NoError(t, client.Close(context.Background()))
			}
			err = runner.Drain(context.Background())
			if repaired {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, report)
			}
			require.NoError(t, client.Close(context.Background()))
		})
	}
	for _, kind := range []driver.Kind{driver.KindNotFound, driver.KindPermission} {
		t.Run(kind.String()+"/fails-runner-and-health", func(t *testing.T) {
			d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 8)}
			rec := newErrorHandlerRecorder()
			client, err := New(context.Background(), testClientConfig(t), WithDriver(d), withClock(clock.NewFake(time.Unix(940, 0))), WithErrorHandler(rec.handle))
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close(context.Background()) })
			var handled atomic.Int32
			runner, err := client.Subscribe(context.Background(), laneRepairSubscription("orders", &handled))
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			done := make(chan error, 1)
			go func() { done <- runner.Run(ctx) }()
			consumer := waitLaneConsumer(t, d, "orders")
			report := &driver.Error{Driver: d.Name(), Op: "consumer", K: kind, Err: errors.New("fatal consumer error")}
			consumer.sendError(report)
			rec.waitForCall(t, time.Second)
			runErr := waitCh(t, done, 2*time.Second, "runner exit")
			require.ErrorIs(t, runErr, report)
			require.Equal(t, lifecycle.Failed, runnerState(runner))
			require.ErrorIs(t, client.Health(context.Background()), report)
			require.ErrorIs(t, client.Ready(context.Background()), report)
		})
	}
}

func TestLaneRepairLifecycle(t *testing.T) {
	t.Run("repairs without replacing connection and keeps admission", func(t *testing.T) {
		defaultOut := captureProcessDefault(t)
		d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 16)}
		client := newLaneRepairClient(t, d)
		var oH, bH atomic.Int32
		orders, _ := startLaneRunner(t, client, laneRepairSubscription("orders", &oH))
		billing, _ := startLaneRunner(t, client, laneRepairSubscription("billing", &bH))
		firstO, firstB := waitLaneConsumer(t, d, "orders"), waitLaneConsumer(t, d, "billing")
		waitReconnectCondition(t, func() bool { return runnerState(orders) == lifecycle.Ready && runnerState(billing) == lifecycle.Ready })
		started, release := d.blockNextConsumer()
		defer release()
		firstO.sendError(transientLaneError(d))
		waitSignal(t, started, 2*time.Second, "blocked repair")
		require.Equal(t, lifecycle.Ready, runnerState(orders))
		require.False(t, client.isReconnecting())
		_, err := client.Publisher().Publish(context.Background(), "orders.created", "during-repair")
		require.NoError(t, err)
		release()
		repaired := waitLaneConsumer(t, d, "orders")
		require.Equal(t, 1, d.openCount())
		require.True(t, firstO.released.Load())
		require.NotSame(t, firstO, repaired)
		repaired.send(laneRepairMessage(t, "o", "orders.created"))
		firstB.send(laneRepairMessage(t, "b", "billing.created"))
		waitAtomicCount(t, &oH, 1)
		waitAtomicCount(t, &bH, 1)
		require.Contains(t, defaultOut.String(), "brokerkit consumer repaired")
		d.mu.Lock()
		require.Same(t, d.connections[0], d.publishedConn)
		d.mu.Unlock()
	})
	t.Run("repairs an unclassified error before replacing the connection", func(t *testing.T) {
		d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 16)}
		client := newLaneRepairClient(t, d)
		runner, _ := startLaneRunner(t, client, laneRepairSubscription("orders", new(atomic.Int32)))
		consumer := waitLaneConsumer(t, d, "orders")
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		for range maxConsumerRepairs {
			consumer.sendError(errors.New("unclassified"))
			consumer = waitLaneConsumer(t, d, "orders")
			require.Equal(t, 1, d.openCount())
		}
		consumer.sendError(errors.New("unclassified"))
		waitReconnectCondition(t, func() bool { return d.openCount() >= 2 })
	})
	t.Run("escalates when repair cannot open", func(t *testing.T) {
		d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 16)}
		client := newLaneRepairClient(t, d)
		runner, _ := startLaneRunner(t, client, laneRepairSubscription("orders", new(atomic.Int32)))
		first := waitLaneConsumer(t, d, "orders")
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		d.mu.Lock()
		d.failNext = true
		d.mu.Unlock()
		first.sendError(transientLaneError(d))
		require.NotNil(t, waitLaneConsumer(t, d, "orders"))
		waitReconnectCondition(t, func() bool { return d.openCount() >= 2 })
	})
	t.Run("two rebuilds before escalation and useful delivery restores budget", func(t *testing.T) {
		d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 16)}
		client := newLaneRepairClient(t, d)
		var handled atomic.Int32
		runner, _ := startLaneRunner(t, client, laneRepairSubscription("orders", &handled))
		first := waitLaneConsumer(t, d, "orders")
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		first.sendError(transientLaneError(d))
		waitLaneConsumer(t, d, "orders").sendError(transientLaneError(d))
		third := waitLaneConsumer(t, d, "orders")
		require.Equal(t, 1, d.openCount())
		third.send(laneRepairMessage(t, "useful", "orders.created"))
		waitAtomicCount(t, &handled, 1)
		third.sendError(transientLaneError(d))
		waitLaneConsumer(t, d, "orders").sendError(transientLaneError(d))
		fifth := waitLaneConsumer(t, d, "orders")
		require.Equal(t, 1, d.openCount())
		fifth.sendError(transientLaneError(d))
		waitReconnectCondition(t, func() bool { return d.openCount() >= 2 })
	})
	// The repair owns the consumer's teardown, so the drain joins it: one Release and no Stop.
	t.Run("drain joins repair release instead of stopping", func(t *testing.T) {
		d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 16), releaseGate: &laneRepairReleaseGate{started: make(chan struct{}), held: make(chan struct{})}}
		client := newLaneRepairClient(t, d)
		var once sync.Once
		t.Cleanup(func() { once.Do(func() { close(d.releaseGate.held) }) })
		runner, _ := startLaneRunner(t, client, laneRepairSubscription("orders", new(atomic.Int32)))
		failed := waitLaneConsumer(t, d, "orders")
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		failed.sendError(transientLaneError(d))
		waitForSignal(t, d.releaseGate.started, "releaseStarted")
		require.Equal(t, int32(1), failed.releaseCalls.Load())
		drained := make(chan error, 1)
		go func() { drained <- runner.Drain(context.Background()) }()
		// The owner installs the settlement window while it handles the drain. Opening the gate
		// earlier could let the repair start a new generation before the drain is handled.
		waitReconnectCondition(t, func() bool { runner.mu.Lock(); defer runner.mu.Unlock(); return runner.settleCtx != nil })
		require.Empty(t, drained)
		once.Do(func() { close(d.releaseGate.held) })
		require.NoError(t, waitCh(t, drained, 2*time.Second, "Drain"))
		require.Zero(t, failed.stopCalls.Load())
		require.Equal(t, int32(1), failed.releaseCalls.Load())
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Closed })
		require.Equal(t, 1, d.openCount())
	})
}

func TestRepairAbandonedUncooperativeHandlerTripsLeftoverBudget(t *testing.T) {
	started, release := make(chan struct{}, 1), make(chan struct{})
	t.Cleanup(func() { close(release) })
	sub := pipelineTestSubscription(func(context.Context, *Event) error {
		started <- struct{}{}
		<-release
		return nil
	})
	sub.Concurrency, sub.Prefetch, sub.HandlerTimeout = 1, 1, 10*time.Millisecond
	f := newLeftoverRunnerFixture(t, sub)

	requeued := make(chan struct{})
	f.consumer.send(leftoverMessage(t, "stuck-across-repair", &dispatchSettler{onSettle: func() { close(requeued) }}))
	waitSignal(t, started, time.Second, "handler start")

	waitUntil(t, time.Second, func() bool { return f.clock.NumWaiters() >= 1 })
	f.consumer.sendError(transientLaneError(f.driver))
	waitUntil(t, time.Second, func() bool { return f.clock.NumWaiters() >= 2 })
	f.clock.Advance(10 * time.Millisecond)
	waitSignal(t, requeued, time.Second, "requeue after grace")
	waitLaneConsumer(t, f.driver, sub.Name)
	require.NoError(t, f.client.Health(context.Background()))

	waitUntil(t, time.Second, func() bool { return f.clock.NumWaiters() >= 1 })
	f.clock.Advance(30 * time.Millisecond)
	assertLeftoverFailure(t, f)
}

func TestRepairAbandonedCooperativeHandlerDoesNotOverlapOrCountLeftover(t *testing.T) {
	var active, maxActive atomic.Int32
	gen1Started, gen1Cancelled, gen2Handled := make(chan struct{}, 1), make(chan struct{}, 1), make(chan struct{}, 1)
	gen1Release := make(chan struct{})
	sub := pipelineTestSubscription(func(ctx context.Context, ev *Event) error {
		cur := active.Add(1)
		for prev := maxActive.Load(); cur > prev && !maxActive.CompareAndSwap(prev, cur); prev = maxActive.Load() {
		}
		defer active.Add(-1)
		if ev.ID() == "gen1" {
			gen1Started <- struct{}{}
			<-ctx.Done()
			gen1Cancelled <- struct{}{}
			<-gen1Release
			return ctx.Err()
		}
		gen2Handled <- struct{}{}
		return nil
	})
	sub.Mode, sub.Concurrency, sub.Prefetch, sub.HandlerTimeout = OrderedByKey, 1, 1, 200*time.Millisecond

	d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 4)}
	client := newLaneRepairClient(t, d)
	client.mu.Lock()
	client.effective.OrderedByKey = true
	client.mu.Unlock()
	runner, err := client.Subscribe(context.Background(), sub)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()

	gen1 := waitLaneConsumer(t, d, sub.Name)
	gen1Settled := make(chan struct{})
	gen1Msg := laneRepairMessage(t, "gen1", "orders.created")
	gen1Settler := &dispatchSettler{onSettle: func() { close(gen1Settled) }}
	gen1Msg.Settle = gen1Settler
	gen1.send(gen1Msg)
	waitSignal(t, gen1Started, time.Second, "gen1 handler started")

	gen1.sendError(transientLaneError(d))
	waitSignal(t, gen1Cancelled, time.Second, "gen1 cancelled by repair")

	select {
	case c := <-d.created:
		t.Fatalf("gen2 consumer opened while gen1 handler was still running: %p", c)
	case <-time.After(30 * time.Millisecond):
	}

	close(gen1Release)
	waitSignal(t, gen1Settled, time.Second, "gen1 requeued")
	gen1Settler.mu.Lock()
	require.True(t, gen1Settler.nacked && !gen1Settler.acked)
	gen1Settler.mu.Unlock()

	gen2 := waitLaneConsumer(t, d, sub.Name)
	gen2.send(laneRepairMessage(t, "gen2", "orders.created"))
	waitSignal(t, gen2Handled, time.Second, "gen2 handled")

	require.Equal(t, int32(1), maxActive.Load(), "gen1 and gen2 handlers overlapped under OrderedByKey/Concurrency=1")
	require.NoError(t, client.Health(context.Background()))
	require.NoError(t, runner.Drain(context.Background()))
	require.NoError(t, waitCh(t, runDone, time.Second, "runner exit"))
}

func TestReconnectOrderedByKeyLossFailsRunnerAndHealth(t *testing.T) {
	d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 4)}
	client := newLaneRepairClient(t, d)
	client.mu.Lock()
	client.effective.OrderedByKey = true
	client.mu.Unlock()

	sub := laneRepairSubscription("orders", new(atomic.Int32))
	sub.Mode = OrderedByKey
	runner, err := client.Subscribe(context.Background(), sub)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()
	gen1 := waitLaneConsumer(t, d, "orders")
	waitOwnerReady(t, runner)

	client.mu.Lock()
	client.effective.OrderedByKey = false
	client.mu.Unlock()
	gen1.sendError(transientLaneError(d))

	runErr := waitCh(t, runDone, 2*time.Second, "runner stop after OrderedByKey loss")
	kind, classified := driver.Classify(runErr)
	require.True(t, classified)
	require.Equal(t, driver.KindFatal, kind)
	require.ErrorContains(t, runErr, "ordered_by_key")
	require.ErrorContains(t, client.Health(context.Background()), "ordered_by_key")
}
