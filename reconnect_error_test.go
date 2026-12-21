package brokerkit

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

type attemptGate struct {
	mu               sync.Mutex
	entered, release chan struct{}
}

func (g *attemptGate) armed() (<-chan struct{}, func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.entered, g.release = make(chan struct{}), make(chan struct{})
	e, r := g.entered, g.release
	var once sync.Once
	return e, func() { once.Do(func() { close(r) }) }
}

func (g *attemptGate) hold() {
	g.mu.Lock()
	e, r := g.entered, g.release
	g.entered, g.release = nil, nil
	g.mu.Unlock()
	if e != nil {
		close(e)
		<-r
	}
}

type attemptConn struct {
	driver.Conn
	raw           *reconnectTestConn
	admin         driver.Admin
	mu            sync.Mutex
	closeContexts []error
}

func (c *attemptConn) Admin() driver.Admin {
	if c.admin != nil {
		return c.admin
	}
	return c.Conn.Admin()
}

func (c *attemptConn) Close(ctx context.Context) error {
	c.mu.Lock()
	c.closeContexts = append(c.closeContexts, ctx.Err())
	c.mu.Unlock()
	return c.Conn.Close(ctx)
}
func (c *attemptConn) closed() bool { return c.raw.closed.Load() }
func (c *attemptConn) contexts() []error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]error(nil), c.closeContexts...)
}

type attemptDriver struct {
	*reconnectTestDriver
	gate     *attemptGate
	adminFor func(open int) driver.Admin
	mu       sync.Mutex
	conns    []*attemptConn
}

func (d *attemptDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	conn, err := d.reconnectTestDriver.Open(ctx, cfg)
	if err != nil || conn == nil {
		return conn, err
	}
	opened := &attemptConn{Conn: conn, raw: conn.(*reconnectTestConn)}
	if d.adminFor != nil {
		opened.admin = d.adminFor(d.OpenCount())
	}
	d.mu.Lock()
	d.conns = append(d.conns, opened)
	gate := d.gate
	d.mu.Unlock()
	if gate != nil {
		gate.hold()
	}
	return opened, nil
}

func (d *attemptDriver) opened() []*attemptConn {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]*attemptConn(nil), d.conns...)
}

func newAttemptTestClient(t *testing.T, d *attemptDriver, c clock.Clock, extra ...Option) *Client {
	t.Helper()
	cfg := testClientConfig(t)
	cfg.Lifecycle.DrainTimeout, cfg.Lifecycle.CloseTimeout = 500*time.Millisecond, 100*time.Millisecond
	opts := append([]Option{WithDriver(d), WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))}, extra...)
	if c != nil {
		opts = append(opts, withClock(c))
	}
	client, err := New(context.Background(), cfg, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
}

func failTopologyAdmin() *stubAdmin {
	return &stubAdmin{onEnsureTopology: func(context.Context, driver.TopologySpec) (driver.TopologyDiff, error) {
		return driver.TopologyDiff{}, errors.New("topology boom")
	}}
}

func waitReplacementCloseTimer(t *testing.T, recorded *recordingClock, want time.Duration) {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	for {
		select {
		case got := <-recorded.timerStarted:
			if got == want {
				return
			}
		case <-timer.C:
			t.Fatalf("replacement Close did not register %v bound", want)
		}
	}
}

func TestFatalReconnectFailureRefusesPublish(t *testing.T) {
	recorded := &recordingClock{Fake: clock.NewFake(time.Unix(940, 0))}
	d := &attemptDriver{reconnectTestDriver: &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)}}
	client := newAttemptTestClient(t, d, recorded, WithPublishTopics("orders.created"))
	client.reconnectRandom = func() float64 { return 1 }
	cause := errors.New("credentials rejected")
	fatal := &driver.Error{Driver: d.Name(), Op: "open", K: driver.KindFatal, Err: cause}
	d.setFailOpensWithError(1, fatal)
	require.NoError(t, client.requestReconnect(errors.New("lost"), 0))
	advanceReconnect(t, recorded, 500*time.Millisecond, 1)
	require.ErrorIs(t, client.awaitRebuild(context.Background(), nil, 0, nil), fatal)
	waitReconnectCondition(t, func() bool { return !client.isReconnecting() })
	_, err := client.Publisher().Publish(context.Background(), "orders.created", "after-fatal")
	require.ErrorIs(t, err, fatal)
	require.ErrorIs(t, err, cause)
	var cls *driver.Error
	require.True(t, errors.As(err, &cls) && cls == fatal)
	require.Zero(t, d.opened()[0].raw.producer.Load())
	require.ErrorIs(t, client.Health(context.Background()), fatal)
	require.ErrorIs(t, client.requestReconnect(errors.New("retry"), 0), fatal)
}

func TestUnservedReconnectRequests(t *testing.T) {
	t.Run("releases waiters with own error", func(t *testing.T) {
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)}
		client, cancel := newReconnectSupervisorTestClient()
		client.mu.Lock()
		client.current = currentConnection{conn: &reconnectTestConn{driver: d, admin: &reconnectTestAdmin{}}, epoch: 7}
		epoch, parked := client.epochLocked()
		client.mu.Unlock()
		cancel()
		require.ErrorIs(t, client.requestReconnect(errors.New("failed"), epoch), context.Canceled)
		waitSignal(t, parked, time.Second, "unserved wake")
		require.ErrorIs(t, client.awaitRebuild(context.Background(), nil, epoch, nil), context.Canceled)
	})
	t.Run("leaves replaced claim alone", func(t *testing.T) {
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)}
		client, cancel := newReconnectSupervisorTestClient()
		client.mu.Lock()
		client.current = currentConnection{conn: &reconnectTestConn{driver: d, admin: &reconnectTestAdmin{}}, epoch: 7}
		client.mu.Unlock()
		client.reconnectRequests <- reconnectRequest{cause: errors.New("queued"), epoch: 6}
		reqErr := make(chan error, 1)
		go func() { reqErr <- client.requestReconnect(errors.New("failed"), 7) }()
		waitReconnectCondition(t, func() bool { client.mu.Lock(); defer client.mu.Unlock(); return client.conn == connReconnecting })
		client.mu.Lock()
		client.current = currentConnection{conn: &reconnectTestConn{driver: d, admin: &reconnectTestAdmin{}}, epoch: 8}
		client.mu.Unlock()
		cancel()
		require.ErrorIs(t, waitCh(t, reqErr, 2*time.Second, "requestReconnect"), context.Canceled)
		require.ErrorContains(t, client.Health(context.Background()), "client is reconnecting")
	})
}

func TestReconnectAttemptCleanup(t *testing.T) {
	t.Run("refused by closing client closes connection on live context", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(910, 0))}
		gate := &attemptGate{}
		d := &attemptDriver{reconnectTestDriver: &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)}, gate: gate}
		client := newAttemptTestClient(t, d, recorded)
		client.reconnectRandom = func() float64 { return 1 }
		entered, release := gate.armed()
		client.mu.Lock()
		epoch := client.current.epoch
		client.mu.Unlock()
		require.NoError(t, client.requestReconnect(errors.New("transient"), epoch))
		advanceReconnect(t, recorded, reconnectDriverInitialInterval, 1)
		waitSignal(t, entered, 2*time.Second, "attempt Open")
		closed := make(chan error, 1)
		go func() { closed <- client.Close(context.Background()) }()
		waitReconnectCondition(t, func() bool {
			client.mu.Lock()
			defer client.mu.Unlock()
			return client.lifecycleLocked() != lifecycle.Ready
		})
		release()
		require.NoError(t, waitCh(t, closed, 2*time.Second, "Close"))
		waitReconnectCondition(t, func() bool { return !client.isReconnecting() })
		opened := d.opened()
		require.Len(t, opened, 2)
		require.True(t, opened[1].closed())
		require.Equal(t, []error{nil}, opened[1].contexts())
		client.mu.Lock()
		require.Equal(t, epoch, client.current.epoch)
		client.mu.Unlock()
	})
	t.Run("failed topology closes replacement before backoff", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(920, 0))}
		d := &attemptDriver{
			reconnectTestDriver: &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)},
			adminFor: func(open int) driver.Admin {
				if open > 1 {
					return failTopologyAdmin()
				}
				return nil
			},
		}
		client := newAttemptTestClient(t, d, recorded, WithPublishTopics("orders.created"))
		client.reconnectRandom = func() float64 { return 1 }
		client.mu.Lock()
		epoch := client.current.epoch
		client.mu.Unlock()
		require.NoError(t, client.requestReconnect(errors.New("transient"), epoch))
		advanceReconnect(t, recorded, reconnectDriverInitialInterval, 1)
		waitReconnectCondition(t, func() bool { return recorded.sleepCount() >= 2 })
		require.Len(t, d.opened(), 2)
		require.True(t, d.opened()[1].closed())
	})
	t.Run("retired connection closed on context supervisor cannot cancel", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(930, 0))}
		gate := &attemptGate{}
		d := &attemptDriver{reconnectTestDriver: &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)}, gate: gate}
		client := newAttemptTestClient(t, d, recorded)
		client.reconnectRandom = func() float64 { return 1 }
		entered, release := gate.armed()
		client.mu.Lock()
		epoch := client.current.epoch
		client.mu.Unlock()
		require.NoError(t, client.requestReconnect(errors.New("transient"), epoch))
		advanceReconnect(t, recorded, reconnectDriverInitialInterval, 1)
		waitSignal(t, entered, 2*time.Second, "attempt Open")
		client.supervisorCancel()
		release()
		waitSignal(t, client.supervisorDone, 2*time.Second, "supervisorDone")
		opened := d.opened()
		require.Len(t, opened, 2)
		require.True(t, opened[0].closed())
		require.Equal(t, []error{nil}, opened[0].contexts())
		client.mu.Lock()
		require.Equal(t, epoch+1, client.current.epoch)
		client.mu.Unlock()
	})
}

func TestHungReplacementCloseKeepsSupervisorBounded(t *testing.T) {
	fake := clock.NewFake(time.Unix(950, 0))
	recorded := &recordingClock{Fake: fake, timerStarted: make(chan time.Duration, 32)}
	openGate := &attemptGate{}
	d := &attemptDriver{
		reconnectTestDriver: &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)},
		gate:                openGate,
		adminFor: func(open int) driver.Admin {
			if open > 1 {
				return failTopologyAdmin()
			}
			return nil
		},
	}
	client := newAttemptTestClient(t, d, recorded, WithPublishTopics("orders.created"))
	client.reconnectRandom = func() float64 { return 1 }
	openEntered, releaseOpen := openGate.armed()
	t.Cleanup(releaseOpen)
	client.mu.Lock()
	epoch := client.current.epoch
	client.mu.Unlock()
	require.NoError(t, client.requestReconnect(errors.New("transient"), epoch))
	advanceReconnect(t, recorded, 500*time.Millisecond, 1)
	waitForSignal(t, openEntered, "replacement Open")
	opened := d.opened()
	require.Len(t, opened, 2)
	repl := opened[1].raw
	closeGate := &attemptGate{}
	closeEntered, releaseClose := closeGate.armed()
	t.Cleanup(releaseClose)
	repl.closeMu.Lock()
	repl.closeGate = closeGate
	repl.closeMu.Unlock()
	releaseOpen()
	waitForSignal(t, closeEntered, "replacement Close")
	repl.closeMu.Lock()
	closeCtx := repl.closeContext
	repl.closeMu.Unlock()
	require.NoError(t, closeCtx.Err())
	waitReplacementCloseTimer(t, recorded, client.config.Lifecycle.CloseTimeout)
	fake.Advance(client.config.Lifecycle.CloseTimeout)
	waitReconnectCondition(t, func() bool { return recorded.sleepCount() >= 2 })
	require.ErrorIs(t, closeCtx.Err(), context.Canceled)
	require.False(t, repl.closed.Load())
	client.supervisorCancel()
	waitForSignal(t, client.supervisorDone, "reconnect supervisor")
	for len(recorded.timerStarted) > 0 {
		<-recorded.timerStarted
	}
	client.config.Lifecycle.ConsumerDrainTimeout = 0
	closed := make(chan error, 1)
	go func() { closed <- client.Close(context.Background()) }()
	waitReplacementCloseTimer(t, recorded, client.config.Lifecycle.CloseTimeout)
	waitReplacementCloseTimer(t, recorded, client.config.Lifecycle.CloseTimeout)
	fake.Advance(client.config.Lifecycle.CloseTimeout)
	require.ErrorIs(t, assertReturns(t, closed, "replacement shutdown"), context.DeadlineExceeded)
	require.Equal(t, int32(1), repl.closeCalls.Load())
	require.Zero(t, opened[0].raw.closeCalls.Load())
	releaseClose()
	waitReconnectCondition(t, repl.closed.Load)
	require.NoError(t, client.Close(context.Background()))
	require.Equal(t, int32(1), repl.closeCalls.Load())
	require.Equal(t, int32(1), opened[0].raw.closeCalls.Load())
}

func TestFailedReplacementCloseIsRetriedByClientClose(t *testing.T) {
	for _, exit := range []string{"topology-failure", "installation-refused"} {
		t.Run(exit, func(t *testing.T) {
			recorded := &recordingClock{Fake: clock.NewFake(time.Unix(960, 0))}
			openGate := &attemptGate{}
			d := &attemptDriver{
				reconnectTestDriver: &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)},
				gate:                openGate,
				adminFor: func(open int) driver.Admin {
					if open > 1 && exit == "topology-failure" {
						return failTopologyAdmin()
					}
					return nil
				},
			}
			client := newAttemptTestClient(t, d, recorded, WithPublishTopics("orders.created"))
			client.reconnectRandom = func() float64 { return 1 }
			entered, release := openGate.armed()
			t.Cleanup(release)
			client.mu.Lock()
			epoch := client.current.epoch
			client.mu.Unlock()
			require.NoError(t, client.requestReconnect(errors.New("transient"), epoch))
			advanceReconnect(t, recorded, 500*time.Millisecond, 1)
			waitForSignal(t, entered, "replacement Open")
			opened := d.opened()
			require.Len(t, opened, 2)
			var orderMu sync.Mutex
			var order []string
			for i, conn := range opened {
				name := "current"
				if i == 1 {
					name = "replacement"
				}
				conn.raw.closeMu.Lock()
				conn.raw.closeHook = func() { orderMu.Lock(); order = append(order, name); orderMu.Unlock() }
				conn.raw.closeMu.Unlock()
			}
			repl := opened[1].raw
			repl.closeMu.Lock()
			repl.closeFailures, repl.closeErr = 1, errors.New("replacement close failed once")
			repl.closeMu.Unlock()
			if exit == "installation-refused" {
				ctx, cancel := context.WithCancel(context.Background())
				t.Cleanup(cancel)
				closed := make(chan error, 1)
				go func() { closed <- client.Close(ctx) }()
				waitReconnectCondition(t, func() bool {
					client.mu.Lock()
					defer client.mu.Unlock()
					return client.lifecycleLocked() != lifecycle.Ready
				})
				cancel()
				require.Error(t, assertReturns(t, closed, "replacement shutdown"))
			}
			release()
			if exit == "topology-failure" {
				waitReconnectCondition(t, func() bool { return recorded.sleepCount() >= 2 })
				client.supervisorCancel()
			}
			waitForSignal(t, client.supervisorDone, "reconnect supervisor")
			require.Equal(t, int32(1), repl.closeCalls.Load())
			require.False(t, repl.closed.Load())
			require.NoError(t, client.Close(context.Background()))
			require.True(t, repl.closed.Load())
			require.Equal(t, int32(2), repl.closeCalls.Load())
			orderMu.Lock()
			require.Equal(t, "replacement,replacement,current", strings.Join(order, ","))
			orderMu.Unlock()
		})
	}
}
