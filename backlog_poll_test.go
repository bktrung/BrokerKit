package brokerkit

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	//nolint:depguard // backlog panic test drives deliveries through the in-memory driver.
	"github.com/bktrung/brokerkit/drivers/inmem"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/testhook"
)

type backlogConsumer struct {
	*stubConsumer
	mu           sync.Mutex
	lagMap       map[string]int64
	lagErr       error
	backlogMap   map[string]driver.BacklogSample
	backlogCalls int
}

func newBacklogConsumer(lagMap map[string]int64) *backlogConsumer {
	c := &backlogConsumer{stubConsumer: newStubConsumer(), lagMap: lagMap}
	c.onLag = func(context.Context) (map[string]int64, error) {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.lagErr != nil {
			return nil, c.lagErr
		}
		return maps.Clone(c.lagMap), nil
	}
	return c
}

type backlogReaderConsumer struct{ *backlogConsumer }

func (c *backlogReaderConsumer) Backlog(context.Context) (map[string]driver.BacklogSample, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.backlogCalls++
	return maps.Clone(c.backlogMap), nil
}

type panicLagConsumer struct{ driver.Consumer }

func (*panicLagConsumer) Lag(context.Context) (map[string]int64, error) {
	panic("backlog poll test panic")
}

func backlogTestSubscription() Subscription {
	return Subscription{
		Name: "orders", Topics: []string{"orders.created"}, Concurrency: 1, Prefetch: 4,
		Priorities: []Priority{PriorityMedium}, Retry: RetryConfig{MaxAttempts: 1}, HandlerTimeout: 50 * time.Millisecond,
		Handlers: map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error { return nil })},
	}
}

func newBacklogClient(t *testing.T, fake *clock.Fake, observer Observer, interval time.Duration, consumer driver.Consumer) *Client {
	t.Helper()
	conn := &stubConn{
		onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) {
			return nil, errors.New("backlog probe has no producer")
		},
		onConsume: func(context.Context, driver.ConsumerConfig) (driver.Consumer, error) { return consumer, nil },
	}
	opts := []Option{WithDriver(&stubDriver{name: "inmem", conn: conn}), withClock(fake), WithBacklogPollInterval(interval)}
	if observer != nil {
		opts = append(opts, WithObserver(observer))
	}
	client, err := New(context.Background(), testClientConfig(t), opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
}

func startBacklogRunnerSub(t *testing.T, client *Client, sub Subscription) (*Runner, context.CancelFunc, chan error) {
	t.Helper()
	runner, err := client.Subscribe(context.Background(), sub)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-runDone:
		case <-time.After(5 * time.Second):
		}
	})
	waitOwnerReady(t, runner)
	return runner, cancel, runDone
}

func newInmemBacklogClient(t *testing.T, fake *clock.Fake, interval time.Duration) (*Client, *stubObserver) {
	t.Helper()
	obs := &stubObserver{}
	client, err := New(context.Background(), testClientConfig(t),
		WithDriver(testhook.Driver(fake)), WithObserver(obs),
		WithPublishTopics("orders.created"), WithBacklogPollInterval(interval), withClock(fake))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client, obs
}

func TestBacklogPollOneTick(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	obs := &stubObserver{}
	consumer := newBacklogConsumer(nil)
	client := newBacklogClient(t, fake, obs, time.Second, consumer)
	lagMap := map[string]int64{}
	type want struct {
		topic    string
		priority Priority
		backlog  int64
	}
	wants := map[string]want{}
	backlogs := []int64{7, 8, 9, 11}
	i := 0
	for _, tp := range []string{"orders.created", "orders.updated"} {
		for _, pr := range []Priority{PriorityHigh, PriorityMedium} {
			dest := consumeDestination(client.effective, client.source, tp, pr, "orders")
			lagMap[dest], wants[dest] = backlogs[i], want{tp, pr, backlogs[i]}
			i++
		}
	}
	lagMap[retryDestinationFor(client.source, "orders.created", PriorityMedium, 1, "orders")] = 99
	lagMap["unknown-dest"] = 5
	consumer.lagMap = lagMap
	sub := Subscription{
		Name: "orders", Topics: []string{"orders.created", "orders.updated"}, Concurrency: 1, Prefetch: 12,
		Priorities: []Priority{PriorityHigh, PriorityMedium}, Retry: RetryConfig{MaxAttempts: 1}, HandlerTimeout: 50 * time.Millisecond,
		Handlers: map[string]Handler{
			"orders.created": HandlerFunc(func(context.Context, *Event) error { return nil }),
			"orders.updated": HandlerFunc(func(context.Context, *Event) error { return nil }),
		},
	}
	startBacklogRunnerSub(t, client, sub)
	waitForFakeTimer(t, fake)
	wantAt := fake.Now().Add(time.Second)
	fake.Advance(time.Second)
	obs.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
		return len(obs.pointsOf(ObserverBacklogSampled)) >= 4
	})
	points := obs.pointsOf(ObserverBacklogSampled)
	require.Len(t, points, 4)
	seen := map[string]bool{}
	for _, p := range points {
		var matched bool
		for dest, w := range wants {
			if !seen[dest] && p.Topic == w.topic && p.Priority == w.priority {
				require.Equal(t, "orders", p.Subscription)
				require.Equal(t, w.backlog, p.Backlog)
				require.False(t, p.HeadAgeKnown)
				require.Zero(t, p.HeadAge)
				require.True(t, p.At.Equal(wantAt))
				seen[dest], matched = true, true
				break
			}
		}
		require.True(t, matched, "unexpected sample %+v", p)
	}
}

func TestBacklogPollInmemHeadAgeAndEmpty(t *testing.T) {
	t.Run("head age", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(1000, 0))
		client, obs := newInmemBacklogClient(t, fake, 5*time.Second)
		runner, _, _ := startBacklogRunnerSub(t, client, backlogTestSubscription())
		waitForFakeTimer(t, fake)
		runner.mu.Lock()
		consumer := runner.consumer
		runner.mu.Unlock()
		require.NoError(t, consumer.(driver.Pauser).Pause())
		_, err := client.Publisher().Publish(context.Background(), "orders.created", map[string]string{"id": "first"})
		require.NoError(t, err)
		fake.Advance(time.Second)
		_, err = client.Publisher().Publish(context.Background(), "orders.created", map[string]string{"id": "second"})
		require.NoError(t, err)
		fake.Advance(4 * time.Second)
		obs.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
			return len(obs.pointsOf(ObserverBacklogSampled)) >= 1
		})
		p := obs.pointsOf(ObserverBacklogSampled)[0]
		require.Equal(t, int64(2), p.Backlog)
		require.True(t, p.HeadAgeKnown)
		require.Equal(t, 5*time.Second, p.HeadAge)
		require.Equal(t, EnqueuedAtBroker, p.EnqueuedAtSource)
	})
	t.Run("empty unknown", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(1100, 0))
		client, obs := newInmemBacklogClient(t, fake, time.Second)
		startBacklogRunnerSub(t, client, backlogTestSubscription())
		waitForFakeTimer(t, fake)
		fake.Advance(time.Second)
		obs.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
			return len(obs.pointsOf(ObserverBacklogSampled)) >= 1
		})
		p := obs.pointsOf(ObserverBacklogSampled)[0]
		require.Zero(t, p.Backlog)
		require.False(t, p.HeadAgeKnown)
		require.Zero(t, p.HeadAge)
		require.Equal(t, EnqueuedAtUnknown, p.EnqueuedAtSource)
	})
}

func TestBacklogPollBacklogReaderAndFutureClamp(t *testing.T) {
	for _, tc := range []struct {
		name       string
		offset     time.Duration
		source     driver.EnqueueSource
		wantAge    time.Duration
		wantSource EnqueuedAtSource
		wantLag    int64
	}{
		{"backlog reader preferred", -2 * time.Second, driver.EnqueueSourceProducer, 3 * time.Second, EnqueuedAtProducer, 9},
		{"future head clamps age", 2 * time.Second, driver.EnqueueSourceBroker, 0, EnqueuedAtBroker, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := clock.NewFake(time.Unix(1200, 0))
			obs := &stubObserver{}
			consumer := &backlogReaderConsumer{backlogConsumer: newBacklogConsumer(nil)}
			client := newBacklogClient(t, fake, obs, time.Second, consumer)
			dest := consumeDestination(client.effective, client.source, "orders.created", PriorityMedium, "orders")
			consumer.backlogMap = map[string]driver.BacklogSample{dest: {Lag: tc.wantLag, HeadEnqueuedAt: fake.Now().Add(tc.offset), HeadSource: tc.source}}
			startBacklogRunnerSub(t, client, backlogTestSubscription())
			waitForFakeTimer(t, fake)
			fake.Advance(time.Second)
			obs.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
				return len(obs.pointsOf(ObserverBacklogSampled)) >= 1
			})
			require.Equal(t, 1, consumer.backlogCalls)
			require.Zero(t, consumer.lags())
			p := obs.pointsOf(ObserverBacklogSampled)[0]
			require.Equal(t, tc.wantLag, p.Backlog)
			require.True(t, p.HeadAgeKnown)
			require.Equal(t, tc.wantAge, p.HeadAge)
			require.Equal(t, tc.wantSource, p.EnqueuedAtSource)
		})
	}
}

func TestBacklogPollInactiveModes(t *testing.T) {
	// Control verifies polling fires with observer and positive interval.
	fake := clock.NewFake(time.Unix(0, 0))
	controlConsumer := newBacklogConsumer(nil)
	controlClient := newBacklogClient(t, fake, &stubObserver{}, time.Second, controlConsumer)
	mainDest := consumeDestination(controlClient.effective, controlClient.source, "orders.created", PriorityMedium, "orders")
	controlConsumer.lagMap = map[string]int64{mainDest: 3}
	_, controlCancel, _ := startBacklogRunnerSub(t, controlClient, backlogTestSubscription())
	waitForFakeTimer(t, fake)
	fake.Advance(time.Second)
	waitUntil(t, 5*time.Second, func() bool { return controlConsumer.lags() >= 1 })
	controlCancel()

	for _, tc := range []struct {
		name     string
		obs      Observer
		interval time.Duration
	}{
		{"no observer", nil, time.Second},
		{"disabled interval", &stubObserver{}, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := clock.NewFake(time.Unix(0, 0))
			c := newBacklogConsumer(map[string]int64{mainDest: 3})
			client := newBacklogClient(t, f, tc.obs, tc.interval, c)
			_, cancel, _ := startBacklogRunnerSub(t, client, backlogTestSubscription())
			defer cancel()
			for range 3 {
				f.Advance(time.Second)
			}
			time.Sleep(100 * time.Millisecond)
			require.Zero(t, c.lags())
			if s, ok := tc.obs.(*stubObserver); ok {
				require.Empty(t, s.pointsOf(ObserverBacklogSampled))
			}
		})
	}
}

func TestBacklogPollLagErrorSkipsTickAndRecovers(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	obs := &stubObserver{}
	consumer := newBacklogConsumer(nil)
	client := newBacklogClient(t, fake, obs, time.Second, consumer)
	consumer.lagMap = map[string]int64{consumeDestination(client.effective, client.source, "orders.created", PriorityMedium, "orders"): 11}
	consumer.lagErr = errors.New("lag boom")
	startBacklogRunnerSub(t, client, backlogTestSubscription())
	waitForFakeTimer(t, fake)
	fake.Advance(time.Second)
	waitUntil(t, 5*time.Second, func() bool { return consumer.lags() >= 1 })
	time.Sleep(50 * time.Millisecond)
	require.Empty(t, obs.pointsOf(ObserverBacklogSampled))
	consumer.mu.Lock()
	consumer.lagErr = nil
	consumer.mu.Unlock()
	fake.Advance(time.Second)
	obs.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
		return len(obs.pointsOf(ObserverBacklogSampled)) >= 1
	})
	require.Equal(t, int64(11), obs.pointsOf(ObserverBacklogSampled)[0].Backlog)
}

func TestBacklogPollStopsAndJoinsOnDrain(t *testing.T) {
	t.Run("stops after drain", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(0, 0))
		obs := &stubObserver{}
		consumer := newBacklogConsumer(nil)
		client := newBacklogClient(t, fake, obs, time.Second, consumer)
		consumer.lagMap = map[string]int64{consumeDestination(client.effective, client.source, "orders.created", PriorityMedium, "orders"): 4}
		runner, cancel, runDone := startBacklogRunnerSub(t, client, backlogTestSubscription())
		defer cancel()
		waitForFakeTimer(t, fake)
		fake.Advance(time.Second)
		obs.waitFor(t, 5*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
			return len(obs.pointsOf(ObserverBacklogSampled)) >= 1
		})
		require.NoError(t, runner.Drain(context.Background()))
		_ = waitCh(t, runDone, 5*time.Second, "Run after Drain")
		runDone <- nil
		callsAfter := consumer.lags()
		for range 3 {
			fake.Advance(time.Second)
		}
		time.Sleep(100 * time.Millisecond)
		require.Equal(t, callsAfter, consumer.lags())
	})
	t.Run("join waits for in-flight Lag", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(0, 0))
		obs := &stubObserver{}
		consumer := newBacklogConsumer(nil)
		gate := make(chan struct{})
		var gateOnce sync.Once
		openGate := func() { gateOnce.Do(func() { close(gate) }) }
		t.Cleanup(openGate)
		var entered atomic.Bool
		consumer.onLag = func(ctx context.Context) (map[string]int64, error) {
			entered.Store(true)
			<-ctx.Done()
			<-gate
			return maps.Clone(consumer.lagMap), nil
		}
		client := newBacklogClient(t, fake, obs, time.Second, consumer)
		consumer.lagMap = map[string]int64{consumeDestination(client.effective, client.source, "orders.created", PriorityMedium, "orders"): 4}
		runner, cancel, runDone := startBacklogRunnerSub(t, client, backlogTestSubscription())
		defer cancel()
		waitForFakeTimer(t, fake)
		fake.Advance(time.Second)
		waitUntil(t, 5*time.Second, entered.Load)
		drainDone := make(chan error, 1)
		go func() { drainDone <- runner.Drain(context.Background()) }()
		select {
		case err := <-runDone:
			t.Fatalf("Run returned while gate shut: %v", err)
		case err := <-drainDone:
			t.Fatalf("Drain returned while gate shut: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		openGate()
		require.NoError(t, waitCh(t, runDone, 5*time.Second, "Run"))
		runDone <- nil
		require.NoError(t, waitCh(t, drainDone, 5*time.Second, "Drain"))
	})
}

func TestBacklogPollLagPanicKeepsGoing(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	var logs logSink
	innerDrv := inmem.New()
	drv := &stubDriver{name: innerDrv.Name(), caps: innerDrv.Capabilities(), onOpen: func(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
		conn, err := innerDrv.Open(ctx, cfg)
		if err != nil {
			return nil, err
		}
		return &panicLagConn{Conn: conn}, nil
	}}
	client, err := New(context.Background(), testClientConfig(t),
		WithDriver(drv), WithObserver(&stubObserver{}), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
		withClock(fake), WithBacklogPollInterval(time.Second), WithPublishTopics("orders.created"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	handled := make(chan struct{})
	var handledOnce sync.Once
	sub := backlogTestSubscription()
	sub.Handlers = map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error {
		handledOnce.Do(func() { close(handled) })
		return nil
	})}
	runner, _, runDone := startBacklogRunnerSub(t, client, sub)
	waitForFakeTimer(t, fake)
	fake.Advance(time.Second)
	waitUntil(t, 5*time.Second, func() bool { return strings.Count(logs.String(), "backlog poll panicked") >= 1 })
	fake.Advance(time.Second)
	fake.Advance(time.Second)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, 1, strings.Count(logs.String(), "backlog poll panicked"))
	publishConsumeOne(t, client, context.Background(), map[string]string{"id": "after-panic"})
	waitSignal(t, handled, 5*time.Second, "handler after panic")
	require.NoError(t, runner.Drain(context.Background()))
	require.NoError(t, waitCh(t, runDone, 5*time.Second, "Run after Drain"))
	runDone <- nil
}

type panicLagConn struct{ driver.Conn }

func (c *panicLagConn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	consumer, err := c.Conn.Consumer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &panicLagConsumer{Consumer: consumer}, nil
}

func TestBacklogPollTransitionLogging(t *testing.T) {
	t.Run("logs one warn on failure transition and info on recovery", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(0, 0))
		var logs logSink
		consumer := newBacklogConsumer(nil)
		conn := &stubConn{
			onConsume: func(context.Context, driver.ConsumerConfig) (driver.Consumer, error) { return consumer, nil },
		}
		client, err := New(context.Background(), testClientConfig(t),
			WithDriver(&stubDriver{name: "inmem", conn: conn}),
			WithObserver(&stubObserver{}),
			WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
			withClock(fake),
			WithBacklogPollInterval(time.Second),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		dest := consumeDestination(client.effective, client.source, "orders.created", PriorityMedium, "orders")
		consumer.lagMap = map[string]int64{dest: 5}
		consumer.lagErr = errors.New("mgmt auth failed")

		startBacklogRunnerSub(t, client, backlogTestSubscription())
		waitForFakeTimer(t, fake)
		fake.Advance(time.Second)
		waitUntil(t, 2*time.Second, func() bool { return consumer.lags() >= 1 })
		waitUntil(t, 2*time.Second, func() bool { return strings.Count(logs.String(), "backlog poll failed") == 1 })
		fake.Advance(time.Second)
		waitUntil(t, 2*time.Second, func() bool { return consumer.lags() >= 2 })
		time.Sleep(30 * time.Millisecond)
		require.Equal(t, 1, strings.Count(logs.String(), "backlog poll failed"))

		consumer.mu.Lock()
		consumer.lagErr = nil
		consumer.mu.Unlock()
		fake.Advance(time.Second)
		waitUntil(t, 2*time.Second, func() bool { return strings.Count(logs.String(), "backlog poll recovered") == 1 })
	})

	t.Run("ignores ErrUnsupported and context cancellation", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
		}{
			{"unsupported", driver.ErrUnsupported},
			{"canceled", context.Canceled},
		} {
			t.Run(tc.name, func(t *testing.T) {
				fake := clock.NewFake(time.Unix(0, 0))
				var logs logSink
				consumer := newBacklogConsumer(nil)
				consumer.lagErr = tc.err
				conn := &stubConn{
					onConsume: func(context.Context, driver.ConsumerConfig) (driver.Consumer, error) { return consumer, nil },
				}
				client, err := New(context.Background(), testClientConfig(t),
					WithDriver(&stubDriver{name: "inmem", conn: conn}),
					WithObserver(&stubObserver{}),
					WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
					withClock(fake),
					WithBacklogPollInterval(time.Second),
				)
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close(context.Background()) })
				if tc.name == "canceled" {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					pollBacklog(&Runner{client: client, subscription: backlogTestSubscription()}, ctx, consumer)
				} else {
					startBacklogRunnerSub(t, client, backlogTestSubscription())
					waitForFakeTimer(t, fake)
					fake.Advance(time.Second)
					waitUntil(t, 2*time.Second, func() bool { return consumer.lags() >= 1 })
					time.Sleep(30 * time.Millisecond)
				}
				require.NotContains(t, logs.String(), "backlog poll failed")
			})
		}
	})
}
