package brokerkit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

type ownerProbeConsumer struct {
	mu          sync.Mutex
	stops       int
	releases    int
	stopStarted chan struct{}
	stopRelease chan struct{}
	stopOnce    sync.Once
	messages    chan driver.InboundMessage
	errors      chan error
}

func newOwnerProbeConsumer() *ownerProbeConsumer {
	return &ownerProbeConsumer{messages: make(chan driver.InboundMessage, 8), errors: make(chan error, 8)}
}

func (c *ownerProbeConsumer) Messages() <-chan driver.InboundMessage { return c.messages }
func (c *ownerProbeConsumer) Errors() <-chan error                   { return c.errors }
func (*ownerProbeConsumer) Pause(...string) error                    { return nil }
func (*ownerProbeConsumer) Resume(...string) error                   { return nil }
func (*ownerProbeConsumer) Drain(context.Context) error              { return nil }
func (*ownerProbeConsumer) Lag(context.Context) (map[string]int64, error) {
	return nil, driver.ErrUnsupported
}

func (c *ownerProbeConsumer) Stop(context.Context) error {
	c.mu.Lock()
	c.stops++
	started, release := c.stopStarted, c.stopRelease
	c.mu.Unlock()
	if started != nil {
		c.stopOnce.Do(func() { close(started) })
	}
	if release != nil {
		<-release
	}
	return nil
}

func (c *ownerProbeConsumer) Release(context.Context) error {
	c.mu.Lock()
	c.releases++
	c.mu.Unlock()
	return nil
}

func (c *ownerProbeConsumer) counts() (int, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stops, c.releases
}

// ownerPanicMessagesConsumer panics inside a source goroutine, after a release, so the runner is
// already serving.
type ownerPanicMessagesConsumer struct {
	*ownerProbeConsumer
	release <-chan struct{}
}

func (c *ownerPanicMessagesConsumer) Messages() <-chan driver.InboundMessage {
	<-c.release
	panic("owner test: messages channel is not available")
}

type ownerProbeConn struct {
	consumer driver.Consumer
	producer driver.Producer
}

func (*ownerProbeConn) Capabilities() driver.Capabilities {
	return driver.Capabilities{PerMessageAck: true}
}

func (*ownerProbeConn) BrokerInfo() driver.BrokerInfo { return driver.BrokerInfo{Kind: "owner-probe"} }

func (c *ownerProbeConn) Producer(context.Context, driver.ProducerConfig) (driver.Producer, error) {
	return c.producer, nil
}

func (c *ownerProbeConn) Consumer(context.Context, driver.ConsumerConfig) (driver.Consumer, error) {
	return c.consumer, nil
}
func (*ownerProbeConn) Admin() driver.Admin         { return &dispatchAdmin{} }
func (*ownerProbeConn) Ping(context.Context) error  { return nil }
func (*ownerProbeConn) Close(context.Context) error { return nil }

type ownerProbeDriver struct{ conn *ownerProbeConn }

func (*ownerProbeDriver) Name() string { return "owner-probe" }
func (*ownerProbeDriver) Capabilities() driver.Capabilities {
	return driver.Capabilities{PerMessageAck: true}
}

func (d *ownerProbeDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	return d.conn, nil
}

func ownerProbeSubscription() Subscription {
	return Subscription{
		Name: "orders", Topics: []string{"orders.created"}, Concurrency: 1, Prefetch: 12,
		HandlerTimeout: 50 * time.Millisecond,
		Handlers:       map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error { return nil })},
	}
}

type ownerRunner struct {
	runner  *Runner
	client  *Client
	fake    *clock.Fake
	runDone <-chan error
	cancel  context.CancelFunc
}

func startOwnerRunner(t *testing.T, consumer driver.Consumer) *ownerRunner {
	t.Helper()
	fake := clock.NewFake(time.Unix(0, 0))
	client, err := New(context.Background(), testClientConfig(t),
		WithDriver(&ownerProbeDriver{conn: &ownerProbeConn{consumer: consumer, producer: &dispatchProducer{}}}),
		withClock(fake))
	require.NoError(t, err)
	runner, err := client.Subscribe(context.Background(), ownerProbeSubscription())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	var stopped sync.WaitGroup
	stopped.Go(func() {
		select {
		case runDone <- runner.Run(ctx):
		default:
		}
	})
	t.Cleanup(func() {
		cancel()
		finished := make(chan struct{})
		go func() { stopped.Wait(); close(finished) }()
		waitSignal(t, finished, 2*time.Second, "runner did not stop")
	})
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	waitOwnerReady(t, runner)
	return &ownerRunner{runner: runner, client: client, fake: fake, runDone: runDone, cancel: cancel}
}

func waitOwnerReady(t *testing.T, runner *Runner) {
	t.Helper()
	waitUntil(t, 2*time.Second, func() bool {
		runner.mu.Lock()
		defer runner.mu.Unlock()
		return runner.lifecycle.State() == lifecycle.Ready
	})
}

// TestThreeRequestsToEndLeaveOneDrain holds Stop while the other requests to end arrive. A second
// teardown would take work back after the first handed it away.
func TestThreeRequestsToEndLeaveOneDrain(t *testing.T) {
	consumer := newOwnerProbeConsumer()
	consumer.stopStarted = make(chan struct{})
	consumer.stopRelease = make(chan struct{})
	run := startOwnerRunner(t, consumer)

	firstDone := make(chan error, 1)
	go func() { firstDone <- run.runner.Drain(context.Background()) }()
	waitSignal(t, consumer.stopStarted, 2*time.Second, "runner never reached its drain")

	closeDone, secondDone := make(chan error, 1), make(chan error, 1)
	var requests sync.WaitGroup
	requests.Add(3)
	go func() { defer requests.Done(); closeDone <- run.client.Close(context.Background()) }()
	go func() { defer requests.Done(); run.client.abandonRunners(context.Background()) }()
	go func() { defer requests.Done(); run.cancel() }()
	go func() { secondDone <- run.runner.Drain(context.Background()) }()

	// Gives a wrong second teardown time to reach the consumer.
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		stops, releases := consumer.counts()
		require.LessOrEqual(t, stops, 1)
		require.Zero(t, releases)
		time.Sleep(2 * time.Millisecond)
	}
	stops, releases := consumer.counts()
	require.Equal(t, 1, stops)
	require.Zero(t, releases)

	close(consumer.stopRelease)
	requests.Wait()
	for name, done := range map[string]<-chan error{"close": closeDone, "drain": secondDone, "first drain": firstDone, "run": run.runDone} {
		require.NoError(t, waitCh(t, done, 2*time.Second, name))
	}
	run.runner.mu.Lock()
	state := run.runner.lifecycle.State()
	run.runner.mu.Unlock()
	require.Equal(t, lifecycle.Closed, state)
}

// TestPanickingSourceEndsTheGeneration pins that a source reports its end from a deferred function.
// Reported only on the success path, a panic would never arrive and the runner would wait forever.
func TestPanickingSourceEndsTheGeneration(t *testing.T) {
	release := make(chan struct{})
	run := startOwnerRunner(t, &ownerPanicMessagesConsumer{ownerProbeConsumer: newOwnerProbeConsumer(), release: release})
	close(release)
	require.Error(t, waitCh(t, run.runDone, 2*time.Second, "run after source panic"))
	run.runner.mu.Lock()
	state := run.runner.lifecycle.State()
	run.runner.mu.Unlock()
	require.Contains(t, []lifecycle.State{lifecycle.Closed, lifecycle.Failed}, state)
}

// TestLateSettlementAfterTheDrainDeadlineIsRefused pins that a late settlement is refused with the
// deadline and never with a cancellation, which a driver reports as transient and the runner would
// retry against itself.
func TestLateSettlementAfterTheDrainDeadlineIsRefused(t *testing.T) {
	consumer := newOwnerProbeConsumer()
	consumer.stopStarted = make(chan struct{})
	consumer.stopRelease = make(chan struct{})
	run := startOwnerRunner(t, consumer)
	t.Cleanup(func() { close(consumer.stopRelease) })
	run.client.config.Lifecycle.DrainTimeout = 20 * time.Millisecond

	run.runner.inflight.Add()
	go func() { _ = run.runner.Drain(context.Background()) }()

	cancelled, cancelCancelled := context.WithCancel(context.Background())
	cancelCancelled()
	waitUntil(t, 2*time.Second, func() bool {
		return errors.Is(runnerSettlementContext(run.runner, cancelled).Err(), context.DeadlineExceeded)
	})
	waitSignal(t, consumer.stopStarted, 2*time.Second, "drain never reached its release")

	var ctxErr error
	var settled bool
	settler := &stubDelivery{
		onAck: func(ctx context.Context) error {
			ctxErr = ctx.Err()
			if ctxErr == nil {
				settled = true
			}
			return ctxErr
		},
		onNack: func(ctx context.Context, _ driver.NackOptions) error {
			ctxErr = ctx.Err()
			if ctxErr == nil {
				settled = true
			}
			return ctxErr
		},
	}
	env := Envelope{SpecVersion: "1.0", ID: "owner-probe-1", Source: "/test/orders", Type: "orders.created", Priority: PriorityMedium}
	headers, err := env.EncodeHeaders(CoreMaxHeaderBytes)
	require.NoError(t, err)
	msg := driver.InboundMessage{Destination: "brokerkit.test.orders.created.medium", Headers: headerSlice(headers), Body: []byte(`{"id":"owner-probe-1"}`), Settle: settler}
	processDelivery(run.runner, cancelled, acceptDelivery(run.runner, msg))
	require.ErrorIs(t, ctxErr, context.DeadlineExceeded)
	require.False(t, settled)
}
