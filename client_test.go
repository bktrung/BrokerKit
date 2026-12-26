package brokerkit

import (
	"context"
	"errors"
	"log/slog"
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
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

func testClientConfig(t *testing.T) Config {
	t.Helper()
	cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n"))
	require.NoError(t, err)
	cfg.Topology.Policy = TopologyDeclare
	return cfg
}

func TestNewValidatesOptionsAndNilConnection(t *testing.T) {
	t.Parallel()
	cfg := testClientConfig(t)
	d := &stubDriver{}
	for _, tc := range []struct {
		wantErr string
		opts    []Option
	}{
		{"WithDriver", nil},
		{"non-nil", []Option{WithDriver((*stubDriver)(nil))}},
		{"WithLogger", []Option{WithDriver(d), WithLogger(nil)}},
		{"withClock", []Option{WithDriver(d), withClock(nil)}},
	} {
		_, err := New(context.Background(), cfg, tc.opts...)
		require.ErrorContains(t, err, tc.wantErr)
	}
	require.Empty(t, d.opens())

	client, err := New(context.Background(), cfg, WithDriver(&stubDriver{name: "nil-connection", onOpen: func(context.Context, driver.Config) (driver.Conn, error) { return nil, nil }}))
	require.Nil(t, client)
	require.EqualError(t, err, "brokerkit: open nil-connection driver: driver returned a nil connection")

	refused := errors.New("refused")
	client, err = New(context.Background(), cfg, WithDriver(&stubDriver{onOpen: func(context.Context, driver.Config) (driver.Conn, error) { return nil, refused }}))
	require.Nil(t, client)
	require.ErrorIs(t, err, refused)
}

// TestNewDriverIdentitySafeguards injects a driver other than the configured one. The production
// and TLS rules follow the injected driver, which is the one that will connect.
func TestNewDriverIdentitySafeguards(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, injected, wantErr, env, broker string }{
		{"in-memory driver in prod", "inmem", "brokerkit: broker.driver inmem is not allowed in prod", "prod", "driver: rabbitmq\n    endpoints: [amqp://broker:5672/]\n    rabbitmq:\n      queueType: quorum"},
		{"RabbitMQ rules in prod", "rabbitmq", "brokerkit: broker.rabbitmq.queueType must be quorum in prod", "prod", "driver: kafka\n    endpoints: [localhost:19092]"},
		{"RabbitMQ TLS endpoints", "rabbitmq", `brokerkit: broker.tls.enabled requires an amqps:// endpoint; got "amqp"`, "test", "driver: kafka\n    endpoints: [amqp://broker:5672/]\n    tls:\n      enabled: true"},
		{"third-party driver", "third-party", "", "prod", "driver: kafka\n    endpoints: [localhost:19092]"},
	} {
		cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: "+tc.env+"\n  service: orders\n  broker:\n    "+tc.broker+"\n"))
		require.NoError(t, err, tc.name)
		var logs logSink
		client, err := New(context.Background(), cfg, WithDriver(&stubDriver{name: tc.injected}), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
		if tc.wantErr == "" {
			require.NoError(t, err, tc.name)
			require.NoError(t, client.Close(context.Background()), tc.name)
		} else {
			require.EqualError(t, err, tc.wantErr, tc.name)
		}
		require.Equal(t, 1, strings.Count(logs.String(), "brokerkit driver identity mismatch"), tc.name)
		require.Contains(t, logs.String(), "configured_driver="+cfg.Broker.Driver, tc.name)
		require.Contains(t, logs.String(), "injected_driver="+tc.injected, tc.name)
	}
}

// TestNewLogsNonNativeCapabilities pins that missing ordering is a warning only for a client that
// has an ordered subscription.
func TestNewLogsNonNativeCapabilities(t *testing.T) {
	t.Parallel()
	for level, mode := range map[string]Mode{"WARN": OrderedByKey, "INFO": Unordered} {
		var logs logSink
		cfg := testClientConfig(t)
		subscription := defaultSubscription()
		subscription.Topics, subscription.Mode = []string{"orders.created"}, mode
		cfg.Subscriptions = map[string]SubscriptionConfig{"orders": subscription}
		client, err := New(context.Background(), cfg, WithDriver(&stubDriver{}), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
		require.NoError(t, err)
		require.NoError(t, client.Close(context.Background()))
		var ordered []string
		for line := range strings.Lines(logs.String()) {
			if strings.Contains(line, "feature=ordered_by_key") {
				ordered = append(ordered, line)
			}
		}
		require.Len(t, ordered, 1)
		require.Contains(t, ordered[0], "level="+level+" ")
		require.Contains(t, logs.String(), "brokerkit capability emulated")
		require.Contains(t, logs.String(), "brokerkit capability unavailable")
	}
}

func TestHealthAndReadyBasics(t *testing.T) {
	t.Parallel()
	pingErr := errors.New("broker unavailable")
	conn := &stubConn{onPing: func(context.Context) error { return pingErr }}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{conn: conn}))
	require.NoError(t, err)
	require.ErrorIs(t, client.Health(context.Background()), pingErr)
	require.ErrorIs(t, client.Ready(context.Background()), pingErr)
	pingErr = nil
	require.NoError(t, client.Health(context.Background()))
	require.NoError(t, client.Ready(context.Background()), "there is no runner to wait for")
	require.NoError(t, client.Close(context.Background()))
	require.ErrorContains(t, client.Health(context.Background()), "closed")
}

func TestCloseDrainsAllRunnersAfterOneFails(t *testing.T) {
	t.Parallel()
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}))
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
	pingStarted, pingRelease := make(chan struct{}), make(chan struct{})
	conn := &stubConn{onPing: func(context.Context) error { close(pingStarted); <-pingRelease; return nil }}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{conn: conn}))
	require.NoError(t, err)
	healthDone, closeDone := make(chan error, 1), make(chan error, 1)
	go func() { healthDone <- client.Health(context.Background()) }()
	waitSignal(t, pingStarted, time.Second, "ping start")
	go func() { closeDone <- client.Close(context.Background()) }()
	require.NoError(t, waitCh(t, closeDone, time.Second, "close while health blocked"))
	close(pingRelease)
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

func TestDriverConfigForwardingAndFallback(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	for instance, wantClient := range map[string]string{"order-worker-1": "order-worker-1", "": "order-service"} {
		got := driverConfig(Config{Service: "order-service", InstanceID: instance, Lifecycle: LifecycleConfig{RebalanceDrainTimeout: 12 * time.Second}}, logger)
		require.Equal(t, wantClient, got.ClientID)
		require.Equal(t, instance, got.InstanceID)
		require.Equal(t, logger, got.Logger)
		require.Equal(t, 12*time.Second, got.RebalanceDrainTimeout)
	}
}

func TestCloseObserverBindingLifecycle(t *testing.T) {
	newBound := func(t *testing.T, conn *stubConn, rec *bindingObserver) (*Client, error) {
		t.Helper()
		return New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{conn: conn}), WithObserver(rec))
	}
	t.Run("a close that can be retried keeps the binding", func(t *testing.T) {
		rec := &bindingObserver{}
		closeErr := driver.ErrResourcesOutstanding
		conn := &stubConn{onClose: func(context.Context) error { return closeErr }}
		client, err := newBound(t, conn, rec)
		require.NoError(t, err)
		require.ErrorIs(t, client.Close(context.Background()), driver.ErrResourcesOutstanding)
		rec.requireState(t, true, 1, 0)
		_, err = newBound(t, &stubConn{}, rec)
		require.ErrorIs(t, err, errBindingObserverBound)

		closeErr = nil
		for range 2 { // the second Close has nothing left to do
			require.NoError(t, client.Close(context.Background()))
			require.Equal(t, 2, conn.closes())
			rec.requireState(t, false, 1, 1)
		}
	})
	t.Run("a second close is refused while the first runs", func(t *testing.T) {
		rec := &bindingObserver{unbindStarted: make(chan struct{}), unbindRelease: make(chan struct{})}
		closeStarted, closeRelease := make(chan struct{}), make(chan struct{})
		client, err := newBound(t, &stubConn{onClose: func(context.Context) error { close(closeStarted); <-closeRelease; return nil }}, rec)
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() { done <- client.Close(context.Background()) }()
		waitSignal(t, closeStarted, time.Second, "connection close")
		require.ErrorContains(t, client.Close(context.Background()), "client is closing")
		rec.requireState(t, true, 1, 0)
		close(closeRelease)
		waitSignal(t, rec.unbindStarted, time.Second, "observer release")
		require.ErrorContains(t, client.Close(context.Background()), "client is closing")
		close(rec.unbindRelease)
		require.NoError(t, waitCh(t, done, time.Second, "first close"))
		rec.requireState(t, false, 1, 1)
	})
}

// TestCancelledNewBoundsRollbackAndJoinsErrors pins that a cancelled New still closes the
// connection it opened, on a context that has not ended, and does not wait for a close that hangs.
func TestCancelledNewBoundsRollbackAndJoinsErrors(t *testing.T) {
	for _, hung := range []bool{false, true} {
		name := "cleanup_failure"
		if hung {
			name = "hung_raw_close"
		}
		t.Run(name, func(t *testing.T) {
			topologyErr, cleanupErr := errors.New("topology refused after cancellation"), errors.New("rollback close failed")
			topologyEntered, topologyRelease := make(chan struct{}), make(chan struct{})
			closeContexts, closeRelease, closeDone := make(chan error, 2), make(chan struct{}), make(chan struct{})
			if !hung {
				close(closeRelease)
			}
			conn := &stubConn{
				admin: &stubAdmin{onEnsureTopology: func(context.Context, driver.TopologySpec) (driver.TopologyDiff, error) {
					close(topologyEntered)
					<-topologyRelease
					return driver.TopologyDiff{}, topologyErr
				}},
				onClose: func(ctx context.Context) error {
					defer close(closeDone)
					closeContexts <- ctx.Err()
					<-closeRelease
					return cleanupErr
				},
			}
			recorded := &recordingClock{Fake: clock.NewFake(time.Unix(940, 0)), timerStarted: make(chan time.Duration, 32)}
			cfg := testClientConfig(t)
			cfg.Lifecycle.CloseTimeout = 100 * time.Millisecond
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			result := make(chan error, 1)
			go func() {
				client, err := New(ctx, cfg, WithDriver(&stubDriver{conn: conn}), WithPublishTopics("orders.created"), withClock(recorded))
				if client != nil {
					err = errors.New("New returned a client")
				}
				result <- err
			}()
			waitForSignal(t, topologyEntered, "initial topology after Open")
			cancel()
			close(topologyRelease)
			require.NoError(t, waitCh(t, closeContexts, time.Second, "rollback close"))
			if hung {
				require.Equal(t, cfg.Lifecycle.CloseTimeout, nextRetirementTimer(t, recorded))
				recorded.Advance(cfg.Lifecycle.CloseTimeout)
				cleanupErr = context.DeadlineExceeded
			}
			err := waitCh(t, result, time.Second, "New rollback")
			require.ErrorIs(t, err, topologyErr)
			require.ErrorIs(t, err, cleanupErr)
			if hung {
				close(closeRelease)
			}
			waitForSignal(t, closeDone, "rollback cleanup")
			require.Equal(t, 1, conn.closes())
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

	// WithStrictPortability turns off what another driver may lack, but reports the rest as it is.
	strict := reportedLimits(t, driver.Capabilities{PerMessageAck: true, OrderedByKey: true, NativeDelay: true, ConsumerScaling: driver.ScalingFree}, WithStrictPortability())
	require.Equal(t, FeatureEmulated, featureStatus(strict, "native_delay").Mode)
	require.Contains(t, featureStatus(strict, "native_delay").Detail, "the driver holds each message")
	require.Equal(t, FeatureEmulated, featureStatus(strict, "per_message_ack").Mode)
	require.Equal(t, FeatureNative, featureStatus(strict, "ordered_by_key").Mode)
	require.Equal(t, "free", featureStatus(strict, "consumer_scaling").Detail)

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

func waitForSignal(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()
	waitSignal(t, signal, 2*time.Second, what)
}

// admissionProducer fails its first Close with firstCloseErr, if set.
type admissionProducer struct {
	stubProducer
	firstCloseErr error
	closed        atomic.Bool
}

func (p *admissionProducer) Close(ctx context.Context) error {
	_ = p.stubProducer.Close(ctx)
	if p.closes() == 1 && p.firstCloseErr != nil {
		return p.firstCloseErr
	}
	p.closed.Store(true)
	return nil
}

func (p *admissionProducer) requireCounts(t *testing.T, publishes, closes int) {
	t.Helper()
	require.Len(t, p.published(), publishes, "publishes")
	require.Equal(t, closes, p.closes(), "closes")
}

func newAdmissionClient(t *testing.T, conn *stubConn, opts ...Option) *Client {
	t.Helper()
	client, err := New(context.Background(), testClientConfig(t), append([]Option{WithDriver(&stubDriver{name: "producer-admission-test", conn: conn})}, opts...)...)
	require.NoError(t, err)
	return client
}

// firstPublishes are the two ways to the shared producer: a successor copy the core sends, and an
// application's publish.
var firstPublishes = map[string]func(*Client) error{
	"successor copy": func(client *Client) error {
		return publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created"})
	},
	"batch": func(client *Client) error {
		result, err := client.Publisher().PublishBatch(context.Background(), []Message{{EventType: "orders.created", Payload: "1"}, {EventType: "orders.created", Payload: "2"}})
		if len(result.Results) != 2 {
			return errors.New("want one result per message")
		}
		for _, message := range result.Results {
			if (message.ID != "") != (err == nil) || message.Err != nil {
				return errors.New("want an ID exactly for each published message")
			}
		}
		return err
	},
}

func TestPublishProducerBuildAdmission(t *testing.T) {
	t.Run("does not hold client lock", func(t *testing.T) {
		buildStarted, buildRelease := make(chan struct{}), make(chan struct{})
		built := &admissionProducer{}
		var once sync.Once
		conn := &stubConn{onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) {
			once.Do(func() { close(buildStarted) })
			<-buildRelease
			return built, nil
		}}
		client := newAdmissionClient(t, conn)
		publishDone, finished := make(chan error, 1), make(chan struct{})
		var relOnce sync.Once
		release := func() { relOnce.Do(func() { close(buildRelease) }) }
		t.Cleanup(func() {
			release()
			waitSignal(t, finished, time.Second, "publish cleanup")
			_ = client.Close(context.Background())
		})
		go func() {
			defer close(finished)
			publishDone <- publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created"})
		}()
		waitForSignal(t, buildStarted, "producer construction")
		healthDone, closeDone, limitsDone := make(chan error, 1), make(chan error, 1), make(chan struct{})
		go func() { healthDone <- client.Health(context.Background()) }()
		require.NoError(t, waitCh(t, healthDone, time.Second, "Health"))
		go func() { _ = client.Limits(); close(limitsDone) }()
		waitSignal(t, limitsDone, time.Second, "Limits")
		go func() { closeDone <- client.Close(context.Background()) }()
		require.NoError(t, waitCh(t, closeDone, time.Second, "Close"))
		release()
		require.Error(t, waitCh(t, publishDone, time.Second, "publish"))
		built.requireCounts(t, 0, 1)
	})
	t.Run("rejects producer when close or epoch swap wins", func(t *testing.T) {
		for name, publish := range firstPublishes {
			for _, swap := range []bool{false, true} {
				t.Run(name+map[bool]string{false: "/close wins", true: "/retired connection"}[swap], func(t *testing.T) {
					built := &admissionProducer{}
					var client *Client
					client = newAdmissionClient(t, &stubConn{onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) {
						if swap {
							client.mu.Lock()
							client.current = currentConnection{conn: &stubConn{}, epoch: client.current.epoch + 1}
							client.mu.Unlock()
						} else {
							setClientLifecycle(client, lifecycle.Closed)
						}
						return built, nil
					}})
					defer func() { _ = client.Close(context.Background()) }()
					err := publish(client)
					if swap {
						require.ErrorContains(t, err, "reconnecting")
						kind, ok := driver.Classify(err)
						require.True(t, ok)
						require.Equal(t, driver.KindTransient, kind)
					} else {
						require.ErrorContains(t, err, "brokerkit: client is closed")
					}
					built.requireCounts(t, 0, 1)
				})
			}
		}
	})
}

// TestConcurrentFirstPublishesShareOneProducer pins that of two producers built at once one is
// kept. The other is closed, and since that close fails here, Close must retry it before it closes
// the connection.
func TestConcurrentFirstPublishesShareOneProducer(t *testing.T) {
	for name, publish := range firstPublishes {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var mu sync.Mutex
				var producers []*admissionProducer
				release := make(chan struct{})
				conn := &stubConn{
					onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) {
						producer := &admissionProducer{firstCloseErr: errors.New("discarded producer first close failed")}
						mu.Lock()
						producers = append(producers, producer)
						mu.Unlock()
						<-release
						return producer, nil
					},
					onClose: func(context.Context) error {
						for _, producer := range producers {
							if !producer.closed.Load() {
								return driver.ErrResourcesOutstanding
							}
						}
						return nil
					},
				}
				client := newAdmissionClient(t, conn, withClock(clock.NewFake(time.Unix(950, 0))))
				results := make(chan error, 2)
				for range 2 {
					go func() { results <- publish(client) }()
				}
				synctest.Wait()
				require.Len(t, producers, 2)
				close(release)
				require.NoError(t, <-results)
				require.NoError(t, <-results)

				winner, loser := producers[0], producers[1]
				if client.producerHandle != winner {
					winner, loser = loser, winner
				}
				winner.requireCounts(t, 2, 0)
				loser.requireCounts(t, 0, 1)
				require.NoError(t, publish(client))
				winner.requireCounts(t, 3, 0)
				require.Len(t, conn.producers(), 2)

				winner.firstCloseErr = nil // a failure below is then the loser's
				require.NoError(t, client.Close(context.Background()))
				winner.requireCounts(t, 3, 1)
				loser.requireCounts(t, 0, 2)
				require.Equal(t, 1, conn.closes())
			})
		})
	}
}

func TestDiscardedProducerRetirements(t *testing.T) {
	t.Run("returns after close timeout", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(0, 0))
		started, release := make(chan struct{}), make(chan struct{})
		built := &admissionProducer{}
		built.onClose = func(context.Context) error { close(started); <-release; return nil }
		var client *Client
		conn := &stubConn{onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) {
			setClientLifecycle(client, lifecycle.Closed)
			return built, nil
		}}
		cfg := testClientConfig(t)
		cfg.Lifecycle.CloseTimeout = time.Second
		var err error
		client, err = New(context.Background(), cfg, WithDriver(&stubDriver{conn: conn}), withClock(fake))
		require.NoError(t, err)
		done, finished := make(chan error, 1), make(chan struct{})
		t.Cleanup(func() {
			close(release)
			waitForSignal(t, finished, "caller cleanup")
			_ = client.Close(context.Background())
		})
		go func() {
			defer close(finished)
			done <- publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created"})
		}()
		waitForSignal(t, started, "discarded producer close")
		waitUntil(t, time.Second, func() bool {
			if fake.NumWaiters() > 0 {
				fake.Advance(cfg.Lifecycle.CloseTimeout + time.Nanosecond)
			}
			select {
			case err := <-done:
				require.EqualError(t, err, "brokerkit: client is closed")
				return true
			default:
				return false
			}
		})
		built.requireCounts(t, 0, 1)
	})
	t.Run("during draining retries before conn close", func(t *testing.T) {
		discarded := &admissionProducer{firstCloseErr: errors.New("discarded producer close failed")}
		conn := &stubConn{onClose: func(context.Context) error {
			if !discarded.closed.Load() {
				return driver.ErrResourcesOutstanding
			}
			return nil
		}}
		logs := newLevelRecorder()
		client := newAdmissionClient(t, conn, withClock(clock.NewFake(time.Unix(960, 0))), WithLogger(slog.New(logs)))
		client.mu.Lock()
		_ = client.lifecycle.Transition(lifecycle.Draining)
		client.producerTeardown = true
		client.mu.Unlock()
		closeDiscardedProducer(client, discarded, 1, context.Background())
		require.Len(t, recordsWithMessage(logs.snapshot(), "brokerkit discarded producer close failed"), 1)
		client.mu.Lock()
		require.Len(t, client.retirements, 1)
		client.mu.Unlock()
		require.NoError(t, client.closeConnection(context.Background(), conn, nil))
		require.Equal(t, 2, discarded.closes())
		require.True(t, discarded.closed.Load())
		require.Equal(t, 1, conn.closes())
	})
	t.Run("during conn close does not orphan retirement", func(t *testing.T) {
		discarded := &admissionProducer{}
		client := newAdmissionClient(t, &stubConn{}, withClock(clock.NewFake(time.Unix(961, 0))))
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		client.mu.Lock()
		_ = client.lifecycle.Transition(lifecycle.Draining)
		client.producerTeardown = true
		client.connCloseWait = make(chan error)
		client.mu.Unlock()
		closeDiscardedProducer(client, discarded, 1, context.Background())
		client.mu.Lock()
		re := len(client.retirements)
		client.connCloseWait = nil
		_ = client.lifecycle.Transition(lifecycle.Aborted)
		client.mu.Unlock()
		require.Zero(t, re)
		require.True(t, discarded.closed.Load())
	})
}
