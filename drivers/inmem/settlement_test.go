package inmem

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/testhook"
)

func (c *conn) failNextAckForTest() {
	c.mu.Lock()
	c.failNextAck = true
	c.mu.Unlock()
}

func (c *conn) failNextNackForTest() {
	c.mu.Lock()
	c.failNextNack = true
	c.mu.Unlock()
}

func (c *conn) settlementFailureCountsForTest() (ack, nack uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ackFailures, c.nackFailures
}

type settlementDriver struct {
	conn *conn
}

func (*settlementDriver) Name() string                      { return "inmem" }
func (*settlementDriver) Capabilities() driver.Capabilities { return testCaps() }

func (d *settlementDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	raw, err := (Driver{}).Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	d.conn = raw.(*conn)
	return raw, nil
}

func newSettlementClient(t *testing.T, d driver.Driver, drainTimeout, handlerGrace time.Duration, opts ...brokerkit.Option) *brokerkit.Client {
	t.Helper()
	cfg := testBrokerConfig("settlement", "settlement-test", drainTimeout, handlerGrace, time.Second)
	cfg.Broker.DefaultPrefetch = 1
	allOpts := append([]brokerkit.Option{
		brokerkit.WithDriver(d),
		brokerkit.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	}, opts...)
	client, err := brokerkit.New(context.Background(), cfg, allOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
}

func newSettlementRunner(t *testing.T, handler func(context.Context, *brokerkit.Event) error) (*brokerkit.Client, *brokerkit.Runner, *conn) {
	t.Helper()
	d := &settlementDriver{}
	client := newSettlementClient(t, d, 500*time.Millisecond, 499*time.Millisecond)
	runner, err := client.Subscribe(context.Background(), settlementSubscription(handler))
	require.NoError(t, err)
	return client, runner, d.conn
}

func settlementSubscription(handler func(context.Context, *brokerkit.Event) error) brokerkit.Subscription {
	return brokerkit.Subscription{
		Name:           "orders",
		Topics:         []string{"orders.created"},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: 20 * time.Millisecond,
		Handlers: map[string]brokerkit.Handler{
			"orders.created.v1": brokerkit.HandlerFunc(handler),
		},
	}
}

func runSettlementRunner(runner *brokerkit.Runner) <-chan error {
	done := make(chan error, 1)
	go func() { done <- runner.Run(context.Background()) }()
	return done
}

func runSettlementRunnerWithCancel(runner *brokerkit.Runner) (<-chan error, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	return done, cancel
}

func publishSettlementEvent(t *testing.T, client *brokerkit.Client, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var last error
	waitUntil(t, time.Second, func() bool {
		_, last = client.Publisher().Publish(ctx, "orders.created.v1", map[string]string{"id": id})
		return last == nil
	}, "publish "+id)
}

func waitSettlementSignal(t *testing.T, sig <-chan struct{}, msg string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	select {
	case <-sig:
	case <-ctx.Done():
		t.Fatal(msg)
	}
}

func waitSettlementCount(t *testing.T, calls *atomic.Int32, want int32, msg string) {
	t.Helper()
	waitUntil(t, time.Second, func() bool { return calls.Load() >= want }, msg)
}

func waitSettlementFailure(t *testing.T, c *conn, wantAck, wantNack uint64) {
	t.Helper()
	waitUntil(t, time.Second, func() bool {
		ack, nack := c.settlementFailureCountsForTest()
		return ack >= wantAck && nack >= wantNack
	}, "settlement failure count did not reach expected threshold")
}

func TestSettlementHookFailsExactlyOneAck(t *testing.T) {
	ctx, c, p := openConn(t, clock.NewReal(), driver.DestinationSpec{Name: "orders"})
	cs := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 1, Effective: testCapsPtr()})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("one")})
	msg := receiveTest(t, cs)
	c.failNextAckForTest()
	err := msg.Settle.Ack(ctx)
	kind, classified := driver.Classify(err)
	require.True(t, classified)
	require.Equal(t, driver.KindTransient, kind)
	ackF, nackF := c.settlementFailureCountsForTest()
	require.Equal(t, uint64(1), ackF)
	require.Zero(t, nackF)

	require.NoError(t, msg.Settle.Ack(ctx))
	ackF, nackF = c.settlementFailureCountsForTest()
	require.Equal(t, uint64(1), ackF)
	require.Zero(t, nackF)
	closeTest(t, ctx, c, p, cs)
}

func TestRunnerRecoversFromInjectedAckFailure(t *testing.T) {
	handled := make(chan struct{})
	client, runner, c := newSettlementRunner(t, func(context.Context, *brokerkit.Event) error {
		select {
		case <-handled:
		default:
			close(handled)
		}
		return nil
	})
	c.failNextAckForTest()
	runDone, cancelRun := runSettlementRunnerWithCancel(runner)
	publishSettlementEvent(t, client, "ack-failure")
	waitSettlementSignal(t, handled, "handler did not run")
	waitSettlementFailure(t, c, 1, 0)
	waitInmemOutstandingZero(t, c)
	cancelRun()
	require.NoError(t, <-runDone)
	require.NoError(t, runner.Drain(context.Background()))
	ackF, nackF := c.settlementFailureCountsForTest()
	require.Equal(t, uint64(1), ackF)
	require.Zero(t, nackF)
	require.NoError(t, client.Close(context.Background()))
}

func TestRunnerRecoversFromInjectedNackFailure(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	client, runner, c := newSettlementRunner(t, func(context.Context, *brokerkit.Event) error {
		select {
		case <-started:
		default:
			close(started)
		}
		<-release
		return nil
	})
	c.failNextNackForTest()
	runDone := runSettlementRunner(runner)
	publishSettlementEvent(t, client, "nack-failure")
	waitSettlementSignal(t, started, "handler did not start")
	require.NoError(t, runner.Drain(context.Background()))
	require.NoError(t, <-runDone)
	close(release)
	ackF, nackF := c.settlementFailureCountsForTest()
	require.Zero(t, ackF)
	require.Equal(t, uint64(1), nackF)
	require.NoError(t, client.Close(context.Background()))
}

func TestRunnerRedeliversAbandonedMessageAfterFreshConsumer(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	client, first, _ := newSettlementRunner(t, func(context.Context, *brokerkit.Event) error {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
		return nil
	})
	firstDone := runSettlementRunner(first)
	publishSettlementEvent(t, client, "redelivery")
	waitSettlementSignal(t, started, "first handler did not start")
	require.NoError(t, first.Drain(context.Background()))
	require.NoError(t, <-firstDone)
	close(release)

	second, err := client.Subscribe(context.Background(), settlementSubscription(func(context.Context, *brokerkit.Event) error {
		calls.Add(1)
		return nil
	}))
	require.NoError(t, err)
	runSettlementRunner(second)
	waitSettlementCount(t, &calls, 2, "message was not redelivered to a fresh consumer")
	require.NoError(t, client.Close(context.Background()))
}

// graceClock reports when a timer of one specific duration is armed. Counting timers would
// not do: the runner arms others, and a count cannot tell which one appeared.
type graceClock struct {
	*clock.Fake
	delay time.Duration
	armed chan struct{}
	once  sync.Once
}

func (c *graceClock) Timer(d time.Duration) clock.Timer {
	if d == c.delay {
		c.once.Do(func() { close(c.armed) })
	}
	return c.Fake.Timer(d)
}

// TestDrainCompletesWithoutFiringTheHandlerGraceTimer proves that Drain costs the work and
// not the grace delay. Finishing the runner is what ends Drain's timers, so a runner that
// waited for them first would wait for itself until the delay was spent. The clock never
// advances, so such a Drain fails on its context deadline. The handler is released only
// after the timer is armed, so the runner cannot finish before the timer exists.
func TestDrainCompletesWithoutFiringTheHandlerGraceTimer(t *testing.T) {
	const (
		drainTimeout = 2 * time.Second
		handlerGrace = 200 * time.Millisecond
	)
	clk := &graceClock{Fake: clock.NewFake(time.Unix(0, 0)), delay: drainTimeout - handlerGrace, armed: make(chan struct{})}
	client := newSettlementClient(t, &settlementDriver{}, drainTimeout, handlerGrace, testhook.ClientOption(clk).(brokerkit.Option))
	started, release := make(chan struct{}), make(chan struct{})
	sub := settlementSubscription(func(context.Context, *brokerkit.Event) error {
		close(started)
		<-release
		return nil
	})
	sub.HandlerTimeout = time.Second
	runner, err := client.Subscribe(context.Background(), sub)
	require.NoError(t, err)

	runDone := runSettlementRunner(runner)
	publishSettlementEvent(t, client, "drain-grace")
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	drainDone := make(chan error, 1)
	go func() { drainDone <- runner.Drain(ctx) }()

	<-clk.armed
	close(release)
	require.NoError(t, <-drainDone, "Drain did not finish while its grace timer was still unfired")
	<-runDone
}
