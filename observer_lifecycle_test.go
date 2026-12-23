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
	"github.com/bktrung/brokerkit/internal/version"
)

func TestObserverDriverSelected(t *testing.T) {
	t.Parallel()
	t.Run("records driver and version", func(t *testing.T) {
		t.Parallel()
		rec := &stubObserver{}
		cfg := testClientConfig(t)
		cfg.Broker.Endpoints = []string{"amqp://user:pw@h:5672/vh"}
		client, err := New(context.Background(), cfg, WithDriver(&stubDriver{name: "test"}), WithObserver(rec))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		selected := rec.pointsOf(ObserverDriverSelected)
		require.Len(t, selected, 1)
		require.Equal(t, "test", selected[0].DriverName)
		require.Equal(t, "h", selected[0].ServerAddress)
		require.Equal(t, 5672, selected[0].ServerPort)
		require.NotEmpty(t, selected[0].SDKVersion)
		require.Equal(t, version.SDK(), selected[0].SDKVersion)
	})
	t.Run("topology error records none", func(t *testing.T) {
		t.Parallel()
		rec := &stubObserver{}
		cfg := testClientConfig(t)
		cfg.Broker.Endpoints = []string{"amqp://user:pw@h:5672/vh"}
		conn := &stubConn{admin: &stubAdmin{onEnsureTopology: func(context.Context, driver.TopologySpec) (driver.TopologyDiff, error) {
			return driver.TopologyDiff{}, errors.New("topology boom")
		}}}
		_, err := New(context.Background(), cfg, WithDriver(&stubDriver{name: "test", conn: conn}), WithObserver(rec), WithPublishTopics("orders.created"))
		require.Error(t, err)
		_, _, points := rec.snapshot()
		require.Empty(t, points)
	})
}

func newLifecycleReconnectClient(t *testing.T, d *reconnectTestDriver, c clock.Clock, maxAttempts int, rec Observer) *Client {
	t.Helper()
	cfg := testClientConfig(t)
	cfg.Broker.Endpoints = []string{"amqp://user:pw@h:5672/vh"}
	cfg.Broker.MaxReconnectAttempts = maxAttempts
	cfg.Lifecycle.DrainTimeout = 500 * time.Millisecond
	cfg.Lifecycle.HandlerGrace = 100 * time.Millisecond
	cfg.Lifecycle.CloseTimeout = 100 * time.Millisecond
	client, err := New(context.Background(), cfg, WithDriver(d), WithObserver(rec), withClock(c))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
}

func TestObserverReconnectLifecycle(t *testing.T) {
	t.Parallel()
	t.Run("lost and restored", func(t *testing.T) {
		t.Parallel()
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(0, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		rec := &stubObserver{}
		client := newLifecycleReconnectClient(t, d, recorded, 0, rec)
		client.reconnectRandom = func() float64 { return 1 }
		cause := &driver.Error{Driver: d.Name(), Op: "test", K: driver.KindTransient, Err: errors.New("boom")}
		require.NoError(t, client.requestReconnect(cause, 0))
		advanceReconnect(t, recorded, 500*time.Millisecond, 1)
		require.NoError(t, client.awaitRebuild(context.Background(), nil, 0, nil))
		rec.waitFor(t, 2*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
			return len(rec.pointsOf(ObserverConnectionLost)) == 1 && len(rec.pointsOf(ObserverConnectionRestored)) == 1
		})
		lost, restored := rec.pointsOf(ObserverConnectionLost)[0], rec.pointsOf(ObserverConnectionRestored)[0]
		require.Equal(t, errorClassOf(cause), lost.ErrorClass)
		require.Equal(t, "h", lost.ServerAddress)
		require.Equal(t, 5672, lost.ServerPort)
		require.Equal(t, "h", restored.ServerAddress)
		require.Equal(t, 5672, restored.ServerPort)
		require.Equal(t, 500*time.Millisecond, restored.Downtime)
	})
	t.Run("stale request records neither", func(t *testing.T) {
		t.Parallel()
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(0, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		rec := &stubObserver{}
		client := newLifecycleReconnectClient(t, d, recorded, 0, rec)
		client.reconnectRandom = func() float64 { return 1 }
		require.NoError(t, client.requestReconnect(errors.New("stale test cause"), 0))
		advanceReconnect(t, recorded, 500*time.Millisecond, 1)
		require.NoError(t, client.awaitRebuild(context.Background(), nil, 0, nil))
		rec.waitFor(t, 2*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
			return len(rec.pointsOf(ObserverConnectionLost)) == 1 && len(rec.pointsOf(ObserverConnectionRestored)) == 1
		})
		opens := d.OpenCount()
		client.mu.Lock()
		epoch := client.current.epoch
		client.mu.Unlock()
		require.GreaterOrEqual(t, epoch, uint64(2))
		client.reconnectRequests <- reconnectRequest{cause: errors.New("stale"), epoch: epoch - 1}
		waitUntil(t, 500*time.Millisecond, func() bool {
			client.mu.Lock()
			defer client.mu.Unlock()
			return len(client.reconnectRequests) == 0
		})
		time.Sleep(50 * time.Millisecond)
		require.Len(t, rec.pointsOf(ObserverConnectionLost), 1)
		require.Len(t, rec.pointsOf(ObserverConnectionRestored), 1)
		require.Equal(t, opens, d.OpenCount())
	})
	t.Run("exhausted", func(t *testing.T) {
		t.Parallel()
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(0, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		rec := &stubObserver{}
		client := newLifecycleReconnectClient(t, d, recorded, 1, rec)
		client.reconnectRandom = func() float64 { return 1 }
		d.setFailOpens(1)
		require.NoError(t, client.requestReconnect(errors.New("exhaust cause"), 0))
		advanceReconnect(t, recorded, 500*time.Millisecond, 1)
		require.Error(t, client.awaitRebuild(context.Background(), nil, 0, nil))
		require.Len(t, rec.pointsOf(ObserverConnectionLost), 1)
		require.Empty(t, rec.pointsOf(ObserverConnectionRestored))
	})
}

func newLifecycleDrainRunner(t *testing.T, rec Observer, drainTimeout time.Duration) *Runner {
	t.Helper()
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}), WithObserver(rec), withClock(clock.NewFake(time.Unix(0, 0))))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	client.config.Lifecycle.DrainTimeout = drainTimeout
	runner := &Runner{
		client:       client,
		subscription: Subscription{Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}},

		lifecycle:    lifecycle.New(),
		done:         make(chan struct{}),
		drainStarted: make(chan struct{}),
		started:      true,
	}
	require.NoError(t, runner.lifecycle.Transition(lifecycle.Ready))
	return runner
}

func TestObserverDrain(t *testing.T) {
	t.Parallel()
	t.Run("started runner", func(t *testing.T) {
		t.Parallel()
		rec := &stubObserver{}
		runner := newLifecycleDrainRunner(t, rec, 5*time.Second)
		runner.inflight.Add()
		drainDone := make(chan error, 1)
		go func() { drainDone <- runner.Drain(context.Background()) }()
		rec.waitFor(t, 2*time.Second, func([]StartEvent, []FinishEvent, []PointEvent) bool {
			return len(rec.startsOf(ObserverDrain)) == 1
		})
		start := rec.startsOf(ObserverDrain)[0]
		require.Equal(t, 1, start.Drain.InFlight)
		require.Equal(t, 5*time.Second, start.Drain.Timeout)
		runner.inflight.Done()
		close(runner.done)
		require.NoError(t, waitCh(t, drainDone, 2*time.Second, "Drain"))
		finish := rec.finishesOf(ObserverDrain)[0]
		require.Equal(t, ObserverOutcomeOK, finish.Outcome)
		require.Equal(t, 1, finish.Drain.Drained)
		require.Equal(t, 0, finish.Drain.Remaining)
	})
	t.Run("not started records nothing", func(t *testing.T) {
		t.Parallel()
		rec := &stubObserver{}
		runner := newLifecycleDrainRunner(t, rec, 5*time.Second)
		runner.started = false
		require.NoError(t, runner.Drain(context.Background()))
		require.Empty(t, rec.startsOf(ObserverDrain))
		require.Empty(t, rec.finishesOf(ObserverDrain))
	})
	t.Run("context ends first", func(t *testing.T) {
		t.Parallel()
		rec := &stubObserver{}
		runner := newLifecycleDrainRunner(t, rec, 5*time.Second)
		runner.inflight.Add()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		require.ErrorIs(t, runner.Drain(ctx), context.Canceled)
		finish := rec.finishesOf(ObserverDrain)[0]
		require.Equal(t, ObserverOutcomeError, finish.Outcome)
		require.Equal(t, errorClassOf(context.Canceled), finish.ErrorClass)
	})
}

var errBindingObserverBound = errors.New("observer already bound")

// bindingObserver counts every unbind and is deliberately not idempotent, so a double release shows
// in unbinds.
type bindingObserver struct {
	stubObserver
	bindErr               error
	unbindStarted         chan struct{}
	unbindRelease         chan struct{}
	bindMu                sync.Mutex
	bound                 bool
	binds                 int
	unbinds               int
	boundAtDriverSelected []bool
}

func (o *bindingObserver) BindClient() (func(), error) {
	o.bindMu.Lock()
	defer o.bindMu.Unlock()
	if o.bindErr != nil {
		return nil, o.bindErr
	}
	if o.bound {
		return nil, errBindingObserverBound
	}
	o.bound = true
	o.binds++
	return func() {
		if o.unbindStarted != nil {
			close(o.unbindStarted)
			<-o.unbindRelease
		}
		o.bindMu.Lock()
		defer o.bindMu.Unlock()
		o.bound = false
		o.unbinds++
	}, nil
}

func (o *bindingObserver) Record(event PointEvent) {
	if event.Kind == ObserverDriverSelected {
		o.bindMu.Lock()
		o.boundAtDriverSelected = append(o.boundAtDriverSelected, o.bound)
		o.bindMu.Unlock()
	}
	o.stubObserver.Record(event)
}

func (o *bindingObserver) requireState(t *testing.T, wantBound bool, wantBinds, wantUnbinds int) {
	t.Helper()
	o.bindMu.Lock()
	defer o.bindMu.Unlock()
	require.Equal(t, wantBound, o.bound)
	require.Equal(t, wantBinds, o.binds)
	require.Equal(t, wantUnbinds, o.unbinds)
}

func TestObserverBinder(t *testing.T) {
	t.Parallel()
	t.Run("refusal opens nothing", func(t *testing.T) {
		t.Parallel()
		errRefused := errors.New("observer refused")
		rec := &bindingObserver{bindErr: errRefused}
		d := &stubDriver{}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(d), WithObserver(rec))
		require.Nil(t, client)
		require.ErrorIs(t, err, errRefused)
		require.Contains(t, err.Error(), "brokerkit: bind observer: ")
		require.Empty(t, d.opens())
		s, f, p := rec.snapshot()
		require.Empty(t, s)
		require.Empty(t, f)
		require.Empty(t, p)
	})
	t.Run("bound before driver_selected", func(t *testing.T) {
		t.Parallel()
		rec := &bindingObserver{}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}), WithObserver(rec))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		rec.requireState(t, true, 1, 0)
		require.Equal(t, []bool{true}, rec.boundAtDriverSelected)
	})
	t.Run("not called on validation failure", func(t *testing.T) {
		t.Parallel()
		missingCodec := testClientConfig(t)
		missingCodec.Codec.Default = "missing"
		missingEnv := testClientConfig(t)
		missingEnv.Env = ""
		for _, tc := range []struct {
			name string
			cfg  Config
			opts []Option
		}{
			{"option error", testClientConfig(t), []Option{WithLogger(nil)}},
			{"invalid config", missingEnv, nil},
			{"unregistered codec", missingCodec, nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rec := &bindingObserver{}
				_, err := New(context.Background(), tc.cfg, append([]Option{WithDriver(&stubDriver{}), WithObserver(rec)}, tc.opts...)...)
				require.Error(t, err)
				rec.requireState(t, false, 0, 0)
			})
		}
	})
	t.Run("rolls back failed New", func(t *testing.T) {
		t.Parallel()
		failAdmin := &stubAdmin{onEnsureTopology: func(context.Context, driver.TopologySpec) (driver.TopologyDiff, error) {
			return driver.TopologyDiff{}, errors.New("topology boom")
		}}
		for _, tc := range []struct {
			name string
			drv  driver.Driver
		}{
			{"open error", &stubDriver{onOpen: func(context.Context, driver.Config) (driver.Conn, error) { return nil, errors.New("open boom") }}},
			{"nil conn", nilConnectionDriver{}},
			{"topology without admin", &testDriver{conn: &testConn{}}},
			{"topology error", &stubDriver{conn: &stubConn{admin: failAdmin}}},
			{"topology and close error", &stubDriver{conn: &stubConn{admin: failAdmin, onClose: func(context.Context) error { return errors.New("close boom") }}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rec := &bindingObserver{}
				client, err := New(context.Background(), testClientConfig(t), WithDriver(tc.drv), WithObserver(rec), WithPublishTopics("orders.created"))
				require.Error(t, err)
				require.Nil(t, client)
				rec.requireState(t, false, 1, 1)
				require.Empty(t, rec.pointsOf(ObserverDriverSelected))
				next, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}), WithObserver(rec))
				require.NoError(t, err)
				rec.requireState(t, true, 2, 1)
				require.NoError(t, next.Close(context.Background()))
				rec.requireState(t, false, 2, 2)
			})
		}
	})
	t.Run("released on terminal close", func(t *testing.T) {
		t.Parallel()
		rec := &bindingObserver{}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}), WithObserver(rec))
		require.NoError(t, err)
		_, err = New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}), WithObserver(rec))
		require.ErrorIs(t, err, errBindingObserverBound)
		require.NoError(t, client.Close(context.Background()))
		rec.requireState(t, false, 1, 1)
		require.NoError(t, client.Close(context.Background()))
		rec.requireState(t, false, 1, 1)
		next, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}), WithObserver(rec))
		require.NoError(t, err)
		t.Cleanup(func() { _ = next.Close(context.Background()) })
		rec.requireState(t, true, 2, 1)
	})
	t.Run("without binder is shareable", func(t *testing.T) {
		t.Parallel()
		rec := &stubObserver{}
		for range 2 {
			client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}), WithObserver(rec))
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close(context.Background()) })
		}
		require.Len(t, rec.pointsOf(ObserverDriverSelected), 2)
	})
}
