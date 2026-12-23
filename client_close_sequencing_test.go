package brokerkit

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

// TestClientCloseDefersConnCloseUntilProducerCloseReturns pins that Conn.Close does not run while
// Producer.Close may still be using the connection. The first Close times out without touching the
// connection. A retry joins the same producer close and then closes the connection once.
func TestClientCloseDefersConnCloseUntilProducerCloseReturns(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	producer := &recordingProducer{closeStarted: make(chan struct{}), closeRelease: make(chan struct{})}
	conn := &publishConn{producer: producer, info: driver.BrokerInfo{Kind: "test", Version: "1"}, closeStarted: make(chan struct{})}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&publishDriver{conn: conn}), withClock(fake))
	require.NoError(t, err)
	client.config.Lifecycle.CloseTimeout = 5 * time.Second
	client.producerHandle = producer

	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close(context.Background()) }()
	waitSignal(t, producer.closeStarted, time.Second, "producer close start")
	waitForFakeTimer(t, fake)
	fake.Advance(5 * time.Second)
	firstErr := <-closeDone
	require.ErrorIs(t, firstErr, context.DeadlineExceeded)
	require.ErrorContains(t, firstErr, "close phase")
	requireNoSignal(t, conn.closeStarted, 100*time.Millisecond, "Conn.Close started before Producer.Close returned")

	close(producer.closeRelease)
	require.NoError(t, client.Close(context.Background()))
	conn.mu.Lock()
	require.Equal(t, 1, conn.closeCalls)
	conn.mu.Unlock()
	producer.mu.Lock()
	require.Equal(t, 1, producer.closeCalls)
	producer.mu.Unlock()
}

type failingCloseConn struct {
	publishConn
	closeErr error
}

func (c *failingCloseConn) Close(context.Context) error { return c.closeErr }

type failingCloseDriver struct{ conn driver.Conn }

func (*failingCloseDriver) Name() string                      { return "test" }
func (*failingCloseDriver) Capabilities() driver.Capabilities { return driver.Capabilities{} }
func (d *failingCloseDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	return d.conn, nil
}

// TestClientCloseReturnsBareConnCloseErrorWhenProducerCloseSucceeds checks identity and not only
// errors.Is, so joining the connection error with a nil producer error fails here.
func TestClientCloseReturnsBareConnCloseErrorWhenProducerCloseSucceeds(t *testing.T) {
	connErr := errors.New("conn close failed")
	conn := &failingCloseConn{publishConn{producer: &recordingProducer{}, info: driver.BrokerInfo{Kind: "test", Version: "1"}}, connErr}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&failingCloseDriver{conn: conn}))
	require.NoError(t, err)
	_, err = client.Publisher().Publish(context.Background(), "orders.created", "payload")
	require.NoError(t, err)
	err = client.Close(context.Background())
	require.ErrorIs(t, err, connErr)
	require.True(t, err == connErr, "expected bare error identity, got %T(%v)", err, err) //nolint:errorlint // identity assertion
	var joined interface{ Unwrap() []error }
	require.False(t, errors.As(err, &joined))
}

func TestPublishRejectedAfterProducerCloseTimeout(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	producer := &recordingProducer{closeStarted: make(chan struct{}), closeRelease: make(chan struct{})}
	client := newPublishClient(t, producer, withClock(fake))
	client.config.Lifecycle.CloseTimeout = 5 * time.Second
	client.producerHandle = producer
	released := false
	release := func() {
		if !released {
			close(producer.closeRelease)
			released = true
		}
	}
	t.Cleanup(func() { release(); _ = client.Close(context.Background()) })
	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close(context.Background()) }()
	waitSignal(t, producer.closeStarted, time.Second, "producer close start")
	waitForFakeTimer(t, fake)
	fake.Advance(5 * time.Second)
	firstErr := <-closeDone
	require.ErrorIs(t, firstErr, context.DeadlineExceeded)
	require.ErrorContains(t, firstErr, "close phase")

	client.mu.Lock()
	require.Same(t, producer, client.producerHandle)
	require.NotNil(t, client.producerCloseWait)
	client.mu.Unlock()
	_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
	require.ErrorContains(t, err, "client is closed")
	producer.mu.Lock()
	require.Empty(t, producer.messages)
	producer.mu.Unlock()
	release()
	require.NoError(t, client.Close(context.Background()))
}

type drainOnceConsumer struct {
	*laneRepairConsumer
	err    error
	drains atomic.Int32
}

func (c *drainOnceConsumer) Drain(context.Context) error {
	if c.drains.Add(1) == 1 {
		return c.err
	}
	return nil
}

func TestClientCloseSucceedsAfterTransientReconnectDrainError(t *testing.T) {
	created := make(chan *drainOnceConsumer, 4)
	prod := &dispatchProducer{}
	var connCloses atomic.Int32
	var pendingErr atomic.Pointer[error]
	drainErr := errors.New("transient gen1 consumer drain failed")
	pendingErr.Store(&drainErr)
	conn := &stubConn{
		info:       driver.BrokerInfo{Kind: "test"},
		admin:      &stubAdmin{},
		onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) { return prod, nil },
		onClose:    func(context.Context) error { connCloses.Add(1); return nil },
		onConsume: func(_ context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
			var err error
			if p := pendingErr.Swap(nil); p != nil {
				err = *p
			}
			c := &drainOnceConsumer{
				laneRepairConsumer: &laneRepairConsumer{group: cfg.Group, messages: make(chan driver.InboundMessage, 8), errors: make(chan error, 8)},
				err:                err,
			}
			created <- c
			return c, nil
		},
	}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{name: "inmem", conn: conn}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })

	_, err = client.Publisher().Publish(context.Background(), "orders.created", "seed")
	require.NoError(t, err)

	var handled atomic.Int32
	runner, err := client.Subscribe(context.Background(), laneRepairSubscription("orders", &handled))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()

	gen1 := waitCh(t, created, 2*time.Second, "gen1 consumer")
	waitOwnerReady(t, runner)
	gen1.sendError(&driver.Error{Driver: "inmem", Op: "consumer", K: driver.KindTransient, Err: errors.New("transient consumer error")})

	gen2 := waitCh(t, created, 2*time.Second, "gen2 consumer")
	require.GreaterOrEqual(t, gen1.drains.Load(), int32(1))
	gen2.send(laneRepairMessage(t, "after-reconnect", "orders.created"))
	waitAtomicCount(t, &handled, 1)

	require.NoError(t, client.Close(context.Background()))
	require.NoError(t, waitCh(t, runDone, 2*time.Second, "runner exit"))
	require.Equal(t, 1, prod.closeCount())
	require.Equal(t, int32(1), connCloses.Load())
}

func TestClientCloseClosesResourcesWhenRunnerExitedWithStopRefusal(t *testing.T) {
	consumer := newAbortTeardownConsumer(outstandingStopError(2), nil)
	prod := &dispatchProducer{}
	var connCloses atomic.Int32
	conn := &stubConn{
		info:       driver.BrokerInfo{Kind: "test"},
		admin:      &stubAdmin{},
		onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) { return prod, nil },
		onConsume: func(context.Context, driver.ConsumerConfig) (driver.Consumer, error) {
			consumer.openedOnce.Do(func() { close(consumer.opened) })
			return consumer, nil
		},
		onClose: func(context.Context) error { connCloses.Add(1); return nil },
	}
	cfg := testClientConfig(t)
	cfg.Lifecycle.DrainTimeout = 20 * time.Millisecond
	cfg.Lifecycle.HandlerGrace = 0
	cfg.Lifecycle.CloseTimeout = time.Second
	client, err := New(context.Background(), cfg, WithDriver(&stubDriver{name: "abort-test", conn: conn}))
	require.NoError(t, err)
	_, err = client.Publisher().Publish(context.Background(), "orders.created", "seed")
	require.NoError(t, err)

	runner, err := client.Subscribe(context.Background(), abortTeardownSub())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()
	waitSignal(t, consumer.opened, time.Second, "consumer opened")
	runner.mu.Lock()
	runner.inflight.Add()
	runner.mu.Unlock()

	require.ErrorIs(t, client.Close(context.Background()), driver.ErrResourcesOutstanding)
	require.ErrorIs(t, waitCh(t, runDone, time.Second, "runner stopped"), driver.ErrResourcesOutstanding)
	require.Equal(t, 1, prod.closeCount())
	require.Equal(t, int32(1), connCloses.Load())
	client.mu.Lock()
	require.Equal(t, lifecycle.Closed, client.lifecycleLocked())
	client.mu.Unlock()
}

func TestClientCloseAbortsWithoutClosingWhenRunnerStillAlive(t *testing.T) {
	fake := clock.NewFake(time.Unix(100, 0))
	prod := &dispatchProducer{}
	var connCloses atomic.Int32
	conn := &stubConn{
		info:       driver.BrokerInfo{Kind: "test"},
		admin:      &stubAdmin{},
		onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) { return prod, nil },
		onClose:    func(context.Context) error { connCloses.Add(1); return nil },
	}
	cfg := testClientConfig(t)
	cfg.Lifecycle.ConsumerDrainTimeout = 50 * time.Millisecond
	client, err := New(context.Background(), cfg, WithDriver(&stubDriver{name: "inmem", conn: conn}), withClock(fake))
	require.NoError(t, err)
	_, err = client.Publisher().Publish(context.Background(), "orders.created", "seed")
	require.NoError(t, err)

	runner := parkedRunner(t, client)
	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close(context.Background()) }()
	waitForFakeTimer(t, fake)
	fake.Advance(50 * time.Millisecond)

	require.ErrorIs(t, waitCh(t, closeDone, time.Second, "Close timeout"), context.DeadlineExceeded)
	require.Zero(t, prod.closeCount())
	require.Zero(t, connCloses.Load())
	client.mu.Lock()
	require.Equal(t, lifecycle.Aborted, client.lifecycleLocked())
	client.mu.Unlock()

	close(runner.done)
	require.NoError(t, client.Close(context.Background()))
	require.Equal(t, 1, prod.closeCount())
	require.Equal(t, int32(1), connCloses.Load())
}
