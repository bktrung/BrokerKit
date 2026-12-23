package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

func TestNewValidatesOptionsAndNilConnection(t *testing.T) {
	t.Parallel()
	cfg := testClientConfig(t)
	_, err := New(context.Background(), cfg)
	require.ErrorContains(t, err, "WithDriver")
	_, err = New(context.Background(), cfg, WithDriver((*testDriver)(nil)))
	require.ErrorContains(t, err, "non-nil")
	d := &testDriver{}
	_, err = New(context.Background(), cfg, WithDriver(d), WithLogger(nil))
	require.Error(t, err)
	require.False(t, d.opened)
	d2 := &testDriver{}
	_, err = New(context.Background(), cfg, WithDriver(d2), withClock(nil))
	require.ErrorContains(t, err, "withClock")
	require.False(t, d2.opened)

	client, err := New(context.Background(), cfg, WithDriver(nilConnectionDriver{}))
	require.Nil(t, client)
	require.EqualError(t, err, "brokerkit: open nil-connection driver: driver returned a nil connection")
}

func TestNewDriverIdentitySafeguards(t *testing.T) {
	t.Parallel()
	t.Run("rejects_prod_inmem_injection", func(t *testing.T) {
		cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: prod\n  service: orders\n  broker:\n    driver: rabbitmq\n    endpoints: [amqp://broker:5672/]\n    rabbitmq:\n      queueType: quorum\n"))
		require.NoError(t, err)
		var logs logSink
		_, err = New(context.Background(), cfg, WithDriver(&testDriver{name: "inmem", conn: &testConn{}}), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
		require.EqualError(t, err, "brokerkit: broker.driver inmem is not allowed in prod")
		require.Equal(t, 1, strings.Count(logs.String(), "brokerkit driver identity mismatch"))
		require.Contains(t, logs.String(), "configured_driver=rabbitmq")
		require.Contains(t, logs.String(), "injected_driver=inmem")
	})
	t.Run("rejects_prod_rabbitmq_rail_for_injected", func(t *testing.T) {
		cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: prod\n  service: orders\n  broker:\n    driver: kafka\n    endpoints: [localhost:19092]\n"))
		require.NoError(t, err)
		_, err = New(context.Background(), cfg, WithDriver(&testDriver{name: "rabbitmq", conn: &testConn{}}))
		require.EqualError(t, err, "brokerkit: broker.rabbitmq.queueType must be quorum in prod")
	})
	t.Run("rejects_tls_for_injected_rabbitmq", func(t *testing.T) {
		cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: kafka\n    endpoints: [amqp://broker:5672/]\n    tls:\n      enabled: true\n"))
		require.NoError(t, err)
		_, err = New(context.Background(), cfg, WithDriver(&testDriver{name: "rabbitmq", conn: &testConn{}}))
		require.ErrorContains(t, err, "amqps://")
	})
	t.Run("allows_third_party_identity", func(t *testing.T) {
		cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: prod\n  service: orders\n  broker:\n    driver: kafka\n    endpoints: [localhost:19092]\n"))
		require.NoError(t, err)
		client, err := New(context.Background(), cfg, WithDriver(&testDriver{name: "third-party", conn: &testConn{}}))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
	})
}

func TestLogCapabilitiesLevelForOrderedByKey(t *testing.T) {
	assertOrdered := func(t *testing.T, output, wantLevel string) {
		t.Helper()
		var matches []string
		for line := range strings.SplitSeq(output, "\n") {
			if strings.Contains(line, "feature=ordered_by_key") {
				matches = append(matches, line)
			}
		}
		require.Len(t, matches, 1)
		require.Contains(t, matches[0], "level="+wantLevel+" ")
	}
	var logs logSink
	cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  subscriptions:\n    orders:\n      topics: [orders.created]\n      mode: orderedByKey\n"))
	require.NoError(t, err)
	client, err := New(context.Background(), cfg, WithDriver(&testDriver{conn: &testConn{info: driver.BrokerInfo{Kind: "test", Version: "1"}}}), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	assertOrdered(t, logs.String(), "WARN")

	var logs2 logSink
	client2, err := New(context.Background(), testClientConfig(t), WithDriver(&testDriver{conn: &testConn{info: driver.BrokerInfo{Kind: "test", Version: "1"}}}), WithLogger(slog.New(slog.NewTextHandler(&logs2, nil))))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client2.Close(context.Background()) })
	assertOrdered(t, logs2.String(), "INFO")
}

func TestCloseRefusesWithResourcesOutstanding(t *testing.T) {
	t.Parallel()
	d := &testDriver{conn: &testConn{closeErr: driver.ErrResourcesOutstanding}}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(d))
	require.NoError(t, err)
	require.ErrorIs(t, client.Close(context.Background()), driver.ErrResourcesOutstanding)
	d.conn.closeErr = nil
	require.NoError(t, client.Close(context.Background()))
	require.NoError(t, client.Close(context.Background()))
	require.Equal(t, 2, d.conn.closeCalls)
}

func TestNewStrictPortabilityKeepsConsumerScaling(t *testing.T) {
	t.Parallel()
	caps := driver.Capabilities{PerMessageAck: true, OrderedByKey: true, NativeDelay: true, ConsumerScaling: driver.ScalingFree, MaxMessageBytes: 10, MaxHeaderBytes: 20}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&testDriver{conn: &testConn{caps: caps, info: driver.BrokerInfo{Kind: "test", Version: "1"}}}), WithStrictPortability())
	require.NoError(t, err)
	limits := client.Limits()
	require.Equal(t, FeatureNative, featureStatus(limits, "ordered_by_key").Mode)
	require.Equal(t, "free", featureStatus(limits, "consumer_scaling").Detail)
	require.Equal(t, FeatureEmulated, featureStatus(limits, "per_message_ack").Mode)
	require.NoError(t, client.Health(context.Background()))
}

func TestHealthAndReadyBasics(t *testing.T) {
	t.Parallel()
	want := errors.New("broker unavailable")
	c1, err := New(context.Background(), testClientConfig(t), WithDriver(&testDriver{conn: &testConn{pingErr: want}}))
	require.NoError(t, err)
	require.ErrorIs(t, c1.Health(context.Background()), want)

	c2, err := New(context.Background(), testClientConfig(t), WithDriver(&testDriver{conn: &testConn{}}))
	require.NoError(t, err)
	require.NoError(t, c2.Ready(context.Background()))
	require.NoError(t, c2.Close(context.Background()))
	require.ErrorContains(t, c2.Health(context.Background()), "closed")
}

func TestCloseDrainsAllRunnersAfterOneFails(t *testing.T) {
	t.Parallel()
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&testDriver{conn: &testConn{}}))
	require.NoError(t, err)
	firstErr, middleErr := errors.New("first runner failed"), errors.New("middle runner failed")
	var drainCalls atomic.Int32
	firstDone, middleDone, lastDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var release sync.Once
	makeRunner := func(runErr error, done chan struct{}) *Runner {
		return &Runner{client: client, started: true, done: done, runErr: runErr, cancel: func() {
			if drainCalls.Add(1) == 3 {
				release.Do(func() { close(firstDone); close(middleDone); close(lastDone) })
			}
		}}
	}
	first, middle, last := makeRunner(firstErr, firstDone), makeRunner(middleErr, middleDone), makeRunner(nil, lastDone)
	client.mu.Lock()
	client.runners[first], client.runners[middle], client.runners[last] = struct{}{}, struct{}{}, struct{}{}
	client.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err = client.Close(ctx)
	require.ErrorIs(t, err, middleErr)
	require.ErrorIs(t, err, firstErr)
	require.Equal(t, int32(3), drainCalls.Load())
	for _, r := range []*Runner{first, middle} {
		r.mu.Lock()
		r.runErr = nil
		r.mu.Unlock()
	}
	require.NoError(t, client.Close(context.Background()))
}

func TestCloseDoesNotWaitForHealthProbe(t *testing.T) {
	t.Parallel()
	conn := &testConn{pingStarted: make(chan struct{}), pingRelease: make(chan struct{})}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&testDriver{conn: conn}), withClock(clock.NewReal()))
	require.NoError(t, err)
	healthDone := make(chan error, 1)
	go func() { healthDone <- client.Health(context.Background()) }()
	waitSignal(t, conn.pingStarted, time.Second, "ping start")
	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close(context.Background()) }()
	require.NoError(t, waitCh(t, closeDone, time.Second, "close while health blocked"))
	close(conn.pingRelease)
	require.NoError(t, waitCh(t, healthDone, time.Second, "health"))
}

// TestReadyRequiresEveryRunnerToConsume separates Ready from Health. Health stays nil while a
// runner is unstarted or opening, so Ready is what tells a live client from one that can receive
// traffic.
func TestReadyRequiresEveryRunnerToConsume(t *testing.T) {
	recorded := &recordingClock{Fake: clock.NewFake(time.Unix(950, 0))}
	d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
	client := newReconnectTestClient(t, d, recorded, 0)
	client.reconnectRandom = func() float64 { return 1 }
	runner := namedRunner(t, client, "orders", new(atomic.Int32))
	ctx := context.Background()

	require.NoError(t, client.Health(ctx))
	assertNotConsuming(t, client, "not started")

	openEntered, openRelease := make(chan struct{}), make(chan struct{})
	var enterOnce sync.Once
	d.consumerOpenHook = func(context.Context, string) error {
		enterOnce.Do(func() { close(openEntered) })
		<-openRelease
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(runCtx) }()
	waitSignal(t, openEntered, time.Second, "consumer open")
	require.NoError(t, client.Health(ctx))
	assertNotConsuming(t, client, "starting")

	close(openRelease)
	first := <-d.created
	waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
	require.NoError(t, client.Ready(ctx))

	d.setFailConsumersWithError(1, errors.New("consumer unavailable"))
	first.sendError(consumerTransient(d, "consumer disconnected"))
	waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Reconnecting })
	assertNotConsuming(t, client, "reconnecting")

	advanceReconnect(t, recorded, 500*time.Millisecond, 1)
	waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready && !client.isReconnecting() })
	require.NoError(t, client.Ready(ctx))
	cancel()
	_ = waitCh(t, runDone, time.Second, "runner stop")
}

func assertNotConsuming(t *testing.T, client *Client, state string) {
	t.Helper()
	err := client.Ready(context.Background())
	require.ErrorContains(t, err, "orders")
	require.ErrorContains(t, err, state)
}

func featureStatus(limits Limits, name string) FeatureStatus {
	for _, f := range limits.Features {
		if f.Feature == name {
			return f
		}
	}
	return FeatureStatus{Feature: name, Mode: FeatureUnavailable}
}

func testClientConfig(t *testing.T) Config {
	t.Helper()
	cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n"))
	require.NoError(t, err)
	cfg.Topology.Policy = TopologyDeclare
	return cfg
}

type testDriver struct {
	conn   *testConn
	name   string
	opened bool
}

type nilConnectionDriver struct{}

func (nilConnectionDriver) Name() string                      { return "nil-connection" }
func (nilConnectionDriver) Capabilities() driver.Capabilities { return driver.Capabilities{} }
func (nilConnectionDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	return nil, nil
}

func (d *testDriver) Name() string {
	if d.name != "" {
		return d.name
	}
	return "test"
}
func (*testDriver) Capabilities() driver.Capabilities { return driver.Capabilities{} }
func (d *testDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	d.opened = true
	if d.conn == nil {
		d.conn = &testConn{}
	}
	return d.conn, nil
}

type testConn struct {
	caps        driver.Capabilities
	info        driver.BrokerInfo
	closeErr    error
	pingErr     error
	pingStarted chan struct{}
	pingRelease chan struct{}
	closeCalls  int
}

func (c *testConn) Capabilities() driver.Capabilities { return c.caps }
func (c *testConn) BrokerInfo() driver.BrokerInfo     { return c.info }
func (*testConn) Producer(context.Context, driver.ProducerConfig) (driver.Producer, error) {
	return nil, errors.New("not implemented")
}

func (*testConn) Consumer(context.Context, driver.ConsumerConfig) (driver.Consumer, error) {
	return nil, errors.New("not implemented")
}
func (*testConn) Admin() driver.Admin { return nil }
func (c *testConn) Ping(context.Context) error {
	if c.pingStarted != nil {
		close(c.pingStarted)
	}
	if c.pingRelease != nil {
		<-c.pingRelease
	}
	return c.pingErr
}
func (c *testConn) Close(context.Context) error { c.closeCalls++; return c.closeErr }

func TestDriverConfigForwardingAndFallback(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	for _, tc := range []struct {
		name, instance, wantClient string
		timeout                    time.Duration
		endpoints                  []string
	}{
		{"explicit_instance", "order-worker-1", "order-worker-1", 12 * time.Second, []string{"127.0.0.1:9092"}},
		{"fallback_to_service", "", "order-service", 18 * time.Second, []string{"127.0.0.1:9092"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{Service: "order-service", InstanceID: tc.instance, Lifecycle: LifecycleConfig{RebalanceDrainTimeout: tc.timeout}, Broker: BrokerConfig{Endpoints: tc.endpoints, ConnectTimeout: 5 * time.Second}}
			got := driverConfig(cfg, logger)
			require.Equal(t, tc.wantClient, got.ClientID)
			require.Equal(t, logger, got.Logger)
			require.Equal(t, tc.instance, got.InstanceID)
			require.Equal(t, tc.timeout, got.RebalanceDrainTimeout)
		})
	}
}

func TestCloseObserverBindingLifecycle(t *testing.T) {
	t.Run("retryable_close_keeps_binding", func(t *testing.T) {
		rec := &bindingObserver{}
		d := &testDriver{conn: &testConn{closeErr: driver.ErrResourcesOutstanding}}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(d), WithObserver(rec))
		require.NoError(t, err)
		require.ErrorIs(t, client.Close(context.Background()), driver.ErrResourcesOutstanding)
		rec.requireState(t, true, 1, 0)
		_, err = New(context.Background(), testClientConfig(t), WithDriver(&testDriver{conn: &testConn{}}), WithObserver(rec))
		require.ErrorIs(t, err, errBindingObserverBound)
		d.conn.closeErr = nil
		require.NoError(t, client.Close(context.Background()))
		rec.requireState(t, false, 1, 1)
	})
	t.Run("terminal_producer_error_releases_binding", func(t *testing.T) {
		rec := &bindingObserver{}
		errClose := errors.New("producer close boom")
		client := newPublishClient(t, &recordingProducer{closeErr: errClose}, WithObserver(rec))
		_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
		require.NoError(t, err)
		require.ErrorIs(t, client.Close(context.Background()), errClose)
		rec.requireState(t, false, 1, 1)
		require.NoError(t, client.Close(context.Background()))
		rec.requireState(t, false, 1, 1)
	})
	t.Run("concurrent_close_keeps_binding", func(t *testing.T) {
		rec := &bindingObserver{}
		p := &recordingProducer{closeStarted: make(chan struct{}), closeRelease: make(chan struct{})}
		client := newPublishClient(t, p, WithObserver(rec))
		_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
		require.NoError(t, err)
		var once sync.Once
		rel := func() { once.Do(func() { close(p.closeRelease) }) }
		t.Cleanup(rel)
		done := make(chan error, 1)
		go func() { done <- client.Close(context.Background()) }()
		waitSignal(t, p.closeStarted, time.Second, "producer close start")
		require.ErrorContains(t, client.Close(context.Background()), "client is closing")
		rec.requireState(t, true, 1, 0)
		rel()
		require.NoError(t, waitCh(t, done, time.Second, "first close"))
		rec.requireState(t, false, 1, 1)
	})
	t.Run("stays_draining_while_unbind_runs", func(t *testing.T) {
		rec := &bindingObserver{unbindStarted: make(chan struct{}), unbindRelease: make(chan struct{})}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&testDriver{conn: &testConn{}}), WithObserver(rec))
		require.NoError(t, err)
		var once sync.Once
		rel := func() { once.Do(func() { close(rec.unbindRelease) }) }
		t.Cleanup(rel)
		done := make(chan error, 1)
		go func() { done <- client.Close(context.Background()) }()
		select {
		case <-rec.unbindStarted:
		case err := <-done:
			t.Fatalf("Close() = %v returned without releasing observer binding", err)
		}
		require.ErrorContains(t, client.Close(context.Background()), "client is closing")
		rel()
		require.NoError(t, waitCh(t, done, time.Second, "first close"))
		rec.requireState(t, false, 1, 1)
	})
}

type rollbackRecordingConn struct {
	driver.Conn
	admin        driver.Admin
	closeErr     error
	closeStarted chan struct{}
	closeRelease <-chan struct{}
	closeDone    chan struct{}
	mu           sync.Mutex
	contexts     []error
	closed       atomic.Bool
}

func (c *rollbackRecordingConn) Admin() driver.Admin { return c.admin }
func (c *rollbackRecordingConn) Close(ctx context.Context) error {
	c.mu.Lock()
	c.contexts = append(c.contexts, ctx.Err())
	c.mu.Unlock()
	close(c.closeStarted)
	if c.closeRelease != nil {
		<-c.closeRelease
	}
	if ctx.Err() == nil {
		c.closed.Store(true)
	}
	close(c.closeDone)
	return c.closeErr
}

func TestCancelledNewBoundsRollbackAndJoinsErrors(t *testing.T) {
	for _, hung := range []bool{false, true} {
		name := "cleanup_failure"
		if hung {
			name = "hung_raw_close"
		}
		t.Run(name, func(t *testing.T) {
			topologyErr, cleanupErr := errors.New("topology refused after cancellation"), errors.New("rollback close failed")
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			topologyEntered, topologyRelease, rawRelease := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var topoOnce, rawOnce sync.Once
			relTopo := func() { topoOnce.Do(func() { close(topologyRelease) }) }
			relRaw := func() { rawOnce.Do(func() { close(rawRelease) }) }
			t.Cleanup(relTopo)
			t.Cleanup(relRaw)
			conn := &rollbackRecordingConn{
				Conn: &testConn{}, closeErr: cleanupErr, closeStarted: make(chan struct{}), closeDone: make(chan struct{}),
				admin: &reconnectTestAdmin{refuse: func(driver.TopologySpec) error { close(topologyEntered); <-topologyRelease; return topologyErr }},
			}
			if hung {
				conn.closeRelease = rawRelease
			}
			fake := clock.NewFake(time.Unix(940, 0))
			recorded := &recordingClock{Fake: fake, timerStarted: make(chan time.Duration, 32)}
			cfg := testClientConfig(t)
			cfg.Lifecycle.CloseTimeout = 100 * time.Millisecond
			type newResult struct {
				client *Client
				err    error
			}
			result := make(chan newResult, 1)
			go func() {
				c, err := New(ctx, cfg, WithDriver(&stubDriver{onOpen: func(context.Context, driver.Config) (driver.Conn, error) { return conn, nil }}), WithPublishTopics("orders.created"), withClock(recorded))
				result <- newResult{c, err}
			}()
			waitForSignal(t, topologyEntered, "initial topology after Open")
			cancel()
			relTopo()
			waitForSignal(t, conn.closeStarted, "rollback raw Close")
			if hung {
				require.Equal(t, cfg.Lifecycle.CloseTimeout, nextRetirementTimer(t, recorded))
				fake.Advance(cfg.Lifecycle.CloseTimeout)
			}
			got := waitCh(t, result, time.Second, "New rollback")
			require.Nil(t, got.client)
			require.ErrorIs(t, got.err, topologyErr)
			conn.mu.Lock()
			contexts := append([]error(nil), conn.contexts...)
			conn.mu.Unlock()
			require.Equal(t, []error{nil}, contexts)
			if hung {
				require.ErrorIs(t, got.err, context.DeadlineExceeded)
				relRaw()
				waitForSignal(t, conn.closeDone, "hung rollback cleanup")
			} else {
				require.ErrorIs(t, got.err, cleanupErr)
				require.True(t, conn.closed.Load())
			}
		})
	}
}

func TestEndpointAddress(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		endpoint, host string
		port           int
	}{
		{"h:5672", "h", 5672},
		{"amqp://user:pw@h:5672/vh?x=y", "h", 5672},
		{"amqps://h", "h", 0},
		{"kafka-1:9092", "kafka-1", 9092},
		{"[::1]:5672", "::1", 5672},
		{"h", "h", 0},
		{"", "", 0},
		{"h:notaport", "", 0},
		{":5672", "", 0},
		{"http://[::1", "", 0},
		{"user:pw@h:5672", "h", 5672},
		{"h:9092/path", "h", 9092},
		{"[::1]", "::1", 0},
		{"::1", "", 0},
		{"2001:db8::1", "", 0},
		{"a:9092,b:9092", "", 0},
	} {
		host, port := endpointAddress(tc.endpoint)
		require.Equal(t, tc.host, host, tc.endpoint)
		require.Equal(t, tc.port, port, tc.endpoint)
		require.NotContains(t, host, "user")
		require.NotContains(t, host, "pw")
	}
}

func reportedLimits(t *testing.T, caps driver.Capabilities, options ...Option) Limits {
	t.Helper()
	client, err := New(context.Background(), testClientConfig(t), append([]Option{WithDriver(&stubDriver{name: "test", caps: caps})}, options...)...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client.Limits()
}

func TestLimitsReportsCoreFeatureDetails(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		feature    string
		caps       driver.Capabilities
		wantMode   FeatureMode
		wantDetail string
	}{
		{"per_message_ack", driver.Capabilities{}, FeatureEmulated, "the core settles each message itself; settlement order is the core's, so a slow message holds its lane's in-flight budget"},
		{"per_message_ack", driver.Capabilities{PerMessageAck: true}, FeatureNative, "the broker settles each message independently, so a slow message does not hold its lane's in-flight budget"},
		{"delivery_count", driver.Capabilities{}, FeatureEmulated, "the core counts handler attempts in the envelope; retry copies increment that count, broker redeliveries do not, and a new publish resets it to one"},
		{"delivery_count", driver.Capabilities{NativeDeliveryCount: true}, FeatureNative, "the broker supplies a redelivery count to observer events, but handler code reads the core's one-based attempt count instead"},
		{"dlq_backstop", driver.Capabilities{}, FeatureUnavailable, "the core's dead-letter path publishes a successor and settles the source after publication; this feature reports only broker-native dead-letter routing"},
		{"dlq_backstop", driver.Capabilities{NativeDLQ: true}, FeatureNative, "the broker routes an exhausted message to its dead-letter destination; the core also has a successor publish path, but this feature reports only broker-native dead-letter routing"},
		{"native_delay", driver.Capabilities{}, FeatureEmulated, "the driver holds each message on a delayed destination for that destination's delay, in a parking queue or on the consumer"},
		{"native_delay", driver.Capabilities{NativeDelay: true}, FeatureNative, "the broker holds each message on a delayed destination for that destination's delay"},
		{"priority_fairness", driver.Capabilities{PerMessageAck: true, NativeDeliveryCount: true, NativeDLQ: true}, FeatureEmulated, "the core's scheduler substitutes weighted lanes, so fairness is per lane and not per broker"},
	} {
		status := featureStatus(reportedLimits(t, tc.caps), tc.feature)
		require.Equal(t, tc.wantMode, status.Mode, tc.feature)
		require.Equal(t, tc.wantDetail, status.Detail, tc.feature)
	}
	got := featureStatus(reportedLimits(t, driver.Capabilities{NativeDelay: true, ConsumerScaling: driver.ScalingFree}, WithStrictPortability()), "native_delay")
	require.Equal(t, FeatureEmulated, got.Mode)
	require.Contains(t, got.Detail, "the driver holds each message")
	limits := limitsFor("test", driver.BrokerInfo{Kind: "test"}, driver.Capabilities{})
	require.Equal(t, FeatureUnavailable, featureStatus(limits, "ordered_by_key").Mode)
	require.Equal(t, FeatureUnavailable, featureStatus(limits, "lag_metrics").Mode)
}

func TestSubscribeRejectsMalformedEnvironmentValues(t *testing.T) {
	isNumErr := func(err error) bool { var t *strconv.NumError; return errors.As(err, &t) }
	isDurErr := func(err error) bool { return strings.Contains(err.Error(), "time: invalid duration") }
	isPrioErr := func(err error) bool { var t *UnrecognisedValueError; return errors.As(err, &t) }
	for _, tc := range []struct {
		key, value string
		wantCause  func(error) bool
	}{
		{"mode", "bogus", nil},
		{"concurrency", "not-an-int", isNumErr},
		{"prefetch", "not-an-int", isNumErr},
		{"priorities", "bogus", isPrioErr},
		{"handlerTimeout", "not-a-duration", isDurErr},
		{"unmatchedPolicy", "bogus", nil},
		{"fairness.retryWeightDivisor", "not-an-int", isNumErr},
		{"fairness.prefetchFactor", "not-an-int", isNumErr},
		{"fairness.disableDeadlinePromotion", "not-a-bool", isNumErr},
		{"fairness.weights.high", "not-an-int", isNumErr},
		{"fairness.weights.medium", "not-an-int", isNumErr},
		{"fairness.weights.low", "not-an-int", isNumErr},
		{"fairness.budgets.high", "not-a-duration", isDurErr},
		{"fairness.budgets.medium", "not-a-duration", isDurErr},
		{"fairness.budgets.low", "not-a-duration", isDurErr},
		{"retry.maxAttempts", "not-an-int", isNumErr},
		{"retry.initialInterval", "not-a-duration", isDurErr},
		{"retry.multiplier", "not-a-float", isNumErr},
		{"retry.maxInterval", "not-a-duration", isDurErr},
		{"retry.tiers", "not-a-duration", isDurErr},
	} {
		t.Run(tc.key, func(t *testing.T) {
			const subName = "environmentErrors"
			fullKey := envKey(subscriptionEnvPrefix(subName), tc.key)
			t.Setenv(fullKey, tc.value)
			client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}))
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close(context.Background()) })
			runner, err := client.Subscribe(context.Background(), Subscription{Name: subName, Topics: []string{"orders.created"}})
			require.Nil(t, runner)
			require.Error(t, err)
			require.True(t, strings.HasPrefix(err.Error(), "brokerkit: "+fullKey+": "), err.Error())
			if tc.key == "unmatchedPolicy" {
				require.ErrorContains(t, err, "unsupported unmatched policy")
			}
			if tc.wantCause != nil {
				require.True(t, tc.wantCause(err), err.Error())
			}
		})
	}
}

type customDeathDetailError struct{ details map[string]string }

func (e customDeathDetailError) Error() string                   { return "custom failure" }
func (e customDeathDetailError) DeathDetails() map[string]string { return e.details }

type nilAsClassifiedError struct{ setNil bool }

func (e nilAsClassifiedError) Error() string { return "nil as target" }
func (e nilAsClassifiedError) As(target any) bool {
	if p, ok := target.(**classifiedError); ok {
		if e.setNil {
			*p = nil
		}
		return true
	}
	return false
}

func TestCollectDeathDetailsAndTerminal(t *testing.T) {
	base := errors.New("failure")
	for _, tc := range []struct {
		name          string
		err           error
		want          map[string]string
		wantDiscarded []string
	}{
		{"nil", nil, nil, nil},
		{"nested", WithDetails(WithDetails(base, map[string]string{"a": "1"}), map[string]string{"b": "2"}), map[string]string{"a": "1", "b": "2"}, nil},
		{"outer_wins", WithDetails(WithDetails(base, map[string]string{"a": "1"}), map[string]string{"a": "2"}), map[string]string{"a": "2"}, nil},
		{"terminal_inside_details", Terminal(WithDetails(base, map[string]string{"a": "1"})), map[string]string{"a": "1"}, nil},
		{"details_around_terminal", WithDetails(Terminal(base), map[string]string{"a": "1"}), map[string]string{"a": "1"}, nil},
		{"custom_carrier", customDeathDetailError{details: map[string]string{"tenant": "acme", "BAD_KEY": "discard"}}, map[string]string{"tenant": "acme"}, []string{"BAD_KEY"}},
		{"details_discard", WithDetails(base, map[string]string{"tenant": "acme", "BAD_KEY": "discard"}), map[string]string{"tenant": "acme"}, []string{"BAD_KEY"}},
		{"joined", errors.Join(WithDetails(errors.New("left"), map[string]string{"tenant": "acme"}), WithDetails(errors.New("right"), map[string]string{"step": "charge"})), map[string]string{"tenant": "acme", "step": "charge"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, discarded := collectDeathDetails(tc.err)
			slices.Sort(discarded)
			require.True(t, maps.Equal(got, tc.want))
			require.True(t, slices.Equal(discarded, tc.wantDiscarded))
		})
	}
	t.Run("bounds", func(t *testing.T) {
		input := map[string]string{"tenant": "acme", "BAD_KEY": "discard"}
		for i := range maxDeathDetailKeys {
			input[string(rune('a'+i))] = "value"
		}
		de, ok := errors.AsType[*detailsError](WithDetails(base, input))
		require.True(t, ok)
		require.Nil(t, de.details)
		slices.Sort(de.discarded)
		require.Equal(t, slices.Sorted(maps.Keys(input)), de.discarded)

		left, right := make(map[string]string, 9), make(map[string]string, 9)
		for i := range 9 {
			left[fmt.Sprintf("left%d", i)], right[fmt.Sprintf("right%d", i)] = "v", "v"
		}
		d, disc := collectDeathDetails(errors.Join(WithDetails(errors.New("l"), left), WithDetails(errors.New("r"), right)))
		require.Nil(t, d)
		require.Len(t, disc, 18)

		d, disc = collectDeathDetails(WithDetails(WithDetails(errors.New("i"), map[string]string{"a": strings.Repeat("x", 600)}), map[string]string{"b": strings.Repeat("y", 600)}))
		require.Nil(t, d)
		require.Len(t, disc, 2)

		inner, outer := make(map[string]string, 10), make(map[string]string, 10)
		for i := range 10 {
			inner[fmt.Sprintf("k%d", i)] = "inner"
		}
		for i := 8; i < 12; i++ {
			outer[fmt.Sprintf("k%d", i)] = "outer"
		}
		d, disc = collectDeathDetails(WithDetails(WithDetails(base, inner), outer))
		require.Empty(t, disc)
		require.Len(t, d, 12)
		require.Equal(t, "outer", d["k8"])
		require.Equal(t, "inner", d["k0"])
	})
	require.False(t, IsTerminal(nilAsClassifiedError{}))
	require.False(t, IsTerminal(nilAsClassifiedError{setNil: true}))
}
