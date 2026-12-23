package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

// drainProbeConsumer records ctx.Err inside Stop, because the teardown after a failed wait must not
// inherit the context that ended the wait.
type drainProbeConsumer struct {
	mu                 sync.Mutex
	stops              int
	releases           int
	stopContext        error
	stopErr            error
	stopStarted        chan struct{}
	stopRelease        chan struct{}
	stopCompleted      bool
	stopHonoursContext bool
	releaseErr         error
	releaseStarted     chan struct{}
	releaseRelease     chan struct{}
	releaseOnce        sync.Once
	messages           chan driver.InboundMessage
	errs               chan error
}

func newDrainProbeConsumer() *drainProbeConsumer                     { return &drainProbeConsumer{} }
func (c *drainProbeConsumer) Messages() <-chan driver.InboundMessage { return c.messages }
func (c *drainProbeConsumer) Errors() <-chan error                   { return c.errs }
func (*drainProbeConsumer) Pause(...string) error                    { return nil }
func (*drainProbeConsumer) Resume(...string) error                   { return nil }
func (*drainProbeConsumer) Drain(context.Context) error              { return nil }
func (*drainProbeConsumer) Lag(context.Context) (map[string]int64, error) {
	return nil, driver.ErrUnsupported
}

func (c *drainProbeConsumer) Stop(ctx context.Context) error {
	c.mu.Lock()
	c.stops++
	started, release, err, honour := c.stopStarted, c.stopRelease, c.stopErr, c.stopHonoursContext
	c.mu.Unlock()
	if started != nil {
		close(started)
	}
	if honour {
		<-ctx.Done()
	}
	if release != nil {
		<-release
	}
	c.mu.Lock()
	c.stopContext, c.stopCompleted = ctx.Err(), true
	c.mu.Unlock()
	return err
}

func (c *drainProbeConsumer) Release(context.Context) error {
	c.mu.Lock()
	c.releases++
	started, release, err := c.releaseStarted, c.releaseRelease, c.releaseErr
	c.mu.Unlock()
	if started != nil {
		c.releaseOnce.Do(func() { close(started) })
	}
	if release != nil {
		<-release
	}
	return err
}

func (c *drainProbeConsumer) probes() (stops, releases int, stopCtx error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stops, c.releases, c.stopContext
}

func newDrainRunner(t *testing.T, consumer driver.Consumer, ready bool) (*Runner, *Client, *clock.Fake) {
	t.Helper()
	fake := clock.NewFake(time.Unix(0, 0))
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}), withClock(fake))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner := &Runner{
		client:       client,
		subscription: Subscription{Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}},

		lifecycle: lifecycle.New(),
		consumer:  consumer,
	}
	if ready {
		require.NoError(t, runner.lifecycle.Transition(lifecycle.Ready))
	}
	return runner, client, fake
}

func drainTestGate(t *testing.T) (chan struct{}, func()) {
	t.Helper()
	gate := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(gate) }) }
	t.Cleanup(release)
	return gate, release
}

func reachDrainStart(t *testing.T, m *lifecycle.Machine, from lifecycle.State) {
	t.Helper()
	if from == lifecycle.Starting {
		return
	}
	require.NoError(t, m.Transition(lifecycle.Ready))
	switch from {
	case lifecycle.Reconnecting, lifecycle.Draining, lifecycle.Failed, lifecycle.Aborted:
		require.NoError(t, m.Transition(from))
	case lifecycle.Closed:
		require.NoError(t, m.Transition(lifecycle.Draining))
		require.NoError(t, m.Transition(lifecycle.Closed))
	}
}

func TestDrainAfterRunBehaviours(t *testing.T) {
	t.Run("releases then closes on live context", func(t *testing.T) {
		p := newDrainProbeConsumer()
		r, _, _ := newDrainRunner(t, p, true)
		require.NoError(t, r.drainAfterRun(context.Background()))
		stops, releases, stopCtx := p.probes()
		require.Equal(t, [2]int{1, 0}, [2]int{stops, releases})
		require.NoError(t, stopCtx)
		require.Equal(t, lifecycle.Closed, r.lifecycle.State())
	})
	t.Run("gives in-flight work its grace budget", func(t *testing.T) {
		p := newDrainProbeConsumer()
		r, c, _ := newDrainRunner(t, p, true)
		c.config.Lifecycle.DrainTimeout = time.Minute
		r.inflight.Add()
		done := make(chan error, 1)
		go func() { done <- r.drainAfterRun(context.Background()) }()
		select {
		case err := <-done:
			t.Fatalf("drainAfterRun returned early: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		stops, _, _ := p.probes()
		require.Zero(t, stops)
		r.inflight.Done()
		require.NoError(t, waitCh(t, done, 2*time.Second, "drainAfterRun"))
		require.Equal(t, lifecycle.Closed, r.lifecycle.State())
	})
	t.Run("releases on live context after wait timeout", func(t *testing.T) {
		p := newDrainProbeConsumer()
		r, c, fake := newDrainRunner(t, p, true)
		c.config.Lifecycle.DrainTimeout, c.config.Lifecycle.CloseTimeout = 5*time.Second, time.Minute
		r.inflight.Add()
		done := make(chan error, 1)
		go func() { done <- r.drainAfterRun(context.Background()) }()
		waitForFakeTimer(t, fake)
		fake.Advance(5 * time.Second)
		err := waitCh(t, done, 2*time.Second, "drainAfterRun")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "drain phase")
		stops, _, stopCtx := p.probes()
		require.Equal(t, 1, stops)
		require.NoError(t, stopCtx)
		require.Equal(t, lifecycle.Aborted, r.lifecycle.State())
	})
	// A release on the cancelled context would give the broker nothing back.
	t.Run("release outlives cancelled parent", func(t *testing.T) {
		p := newDrainProbeConsumer()
		r, c, fake := newDrainRunner(t, p, true)
		c.config.Lifecycle.DrainTimeout, c.config.Lifecycle.CloseTimeout = time.Minute, time.Minute
		r.inflight.Add()
		dead, cancelDead := context.WithCancel(context.Background())
		cancelDead()
		window := runnerSettlementContext(r, dead)
		r.mu.Lock()
		cancelWindow := r.settleCancel
		r.mu.Unlock()
		done := make(chan error, 1)
		go func() { done <- r.drainAfterRun(context.Background()) }()
		waitForFakeTimer(t, fake)
		cancelWindow()
		require.ErrorIs(t, waitCh(t, done, 2*time.Second, "drainAfterRun"), context.Canceled)
		require.ErrorIs(t, window.Err(), context.Canceled)
		stops, _, stopCtx := p.probes()
		require.Equal(t, 1, stops)
		require.NoError(t, stopCtx)
		require.Equal(t, lifecycle.Aborted, r.lifecycle.State())
	})
	// Only the failure path detaches from the settlement context.
	t.Run("success-path release honours settlement context", func(t *testing.T) {
		p := newDrainProbeConsumer()
		p.stopStarted, p.stopHonoursContext = make(chan struct{}), true
		r, c, _ := newDrainRunner(t, p, true)
		c.config.Lifecycle.DrainTimeout, c.config.Lifecycle.CloseTimeout = 0, 0
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- r.drainAfterRun(ctx) }()
		waitSignal(t, p.stopStarted, 2*time.Second, "stopStarted")
		cancel()
		require.NoError(t, waitCh(t, done, 2*time.Second, "drainAfterRun"))
		_, _, stopCtx := p.probes()
		require.ErrorIs(t, stopCtx, context.Canceled)
		require.Equal(t, lifecycle.Closed, r.lifecycle.State())
	})
	t.Run("bounds release with CloseTimeout", func(t *testing.T) {
		p := newDrainProbeConsumer()
		p.stopStarted, p.stopRelease = make(chan struct{}), make(chan struct{})
		defer close(p.stopRelease)
		r, c, fake := newDrainRunner(t, p, true)
		c.config.Lifecycle.CloseTimeout = 5 * time.Second
		done := make(chan error, 1)
		go func() { done <- r.drainAfterRun(context.Background()) }()
		waitSignal(t, p.stopStarted, 2*time.Second, "stopStarted")
		waitForFakeTimer(t, fake)
		fake.Advance(5 * time.Second)
		err := waitCh(t, done, 2*time.Second, "drainAfterRun")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "close phase")
		require.Equal(t, lifecycle.Aborted, r.lifecycle.State())
	})
	t.Run("release error and negative drain timeout abort", func(t *testing.T) {
		relErr := errors.New("consumer release failed")
		p := newDrainProbeConsumer()
		p.stopErr = relErr
		r, _, _ := newDrainRunner(t, p, true)
		require.ErrorIs(t, r.drainAfterRun(context.Background()), relErr)
		require.Equal(t, lifecycle.Aborted, r.lifecycle.State())

		p2 := newDrainProbeConsumer()
		r2, c2, _ := newDrainRunner(t, p2, true)
		c2.config.Lifecycle.DrainTimeout = -time.Second
		r2.inflight.Add()
		done := make(chan error, 1)
		go func() { done <- r2.drainAfterRun(context.Background()) }()
		require.ErrorContains(t, waitCh(t, done, 2*time.Second, "drainAfterRun"), "must not be negative")
		stops, _, _ := p2.probes()
		require.Equal(t, 1, stops)
		require.Equal(t, lifecycle.Aborted, r2.lifecycle.State())
	})
	t.Run("start states", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			from      lifecycle.State
			wantErr   bool
			wantState lifecycle.State
		}{
			{"ready", lifecycle.Ready, false, lifecycle.Closed},
			{"reconnecting", lifecycle.Reconnecting, false, lifecycle.Closed},
			{"draining", lifecycle.Draining, false, lifecycle.Closed},
			{"failed", lifecycle.Failed, false, lifecycle.Failed},
			{"starting", lifecycle.Starting, true, lifecycle.Starting},
			{"closed", lifecycle.Closed, true, lifecycle.Closed},
			{"aborted", lifecycle.Aborted, true, lifecycle.Aborted},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p := newDrainProbeConsumer()
				r, _, _ := newDrainRunner(t, p, false)
				reachDrainStart(t, r.lifecycle, tc.from)
				err := r.drainAfterRun(context.Background())
				stops, releases, _ := p.probes()
				if tc.wantErr {
					require.Error(t, err)
					require.Equal(t, [2]int{0, 0}, [2]int{stops, releases})
					return
				}
				require.NoError(t, err)
				require.Equal(t, tc.wantState, r.lifecycle.State())
				require.Equal(t, 1, stops)
			})
		}
	})
}

// rebuildDrainContext blocks the rebuild waiter in Err before it can report, so Drain's event can
// reach the owner first.
type rebuildDrainContext struct {
	context.Context
	ready   func() bool
	entered chan struct{}
	resume  chan struct{}
	unblock func()
	once    sync.Once
}

func (c *rebuildDrainContext) Err() error {
	if c.ready() {
		c.once.Do(func() { close(c.entered); <-c.resume })
	}
	return c.Context.Err()
}

// newRebuildDrainObserver holds Drain after it closed drainStarted and before it sends its event,
// so the rebuild waiter's report arrives first.
func newRebuildDrainObserver(entered, resume chan struct{}) *stubObserver {
	return &stubObserver{onStart: func(ctx context.Context, e StartEvent, _ Token) context.Context {
		if e.Kind == ObserverDrain {
			close(entered)
			<-resume
		}
		return ctx
	}}
}

// startRebuildDrainRunner leaves the reconnecting state to its callers, which set it by hand with
// no attempt behind it. A real attempt would abandon the runner and could release the consumer
// first.
func startRebuildDrainRunner(t *testing.T, probe *drainProbeConsumer, observer Observer, open func(context.Context) (driver.Consumer, error)) (*Runner, *Client, *rebuildDrainContext, <-chan error, <-chan struct{}) {
	t.Helper()
	conn := &stubConn{onConsume: func(ctx context.Context, _ driver.ConsumerConfig) (driver.Consumer, error) { return open(ctx) }}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{conn: conn}), WithObserver(observer), withClock(clock.NewFake(time.Unix(0, 0))))
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = client.Close(ctx)
	})
	runner, err := client.Subscribe(context.Background(), Subscription{
		Name: "orders", Topics: []string{"orders.created"}, Concurrency: 1,
		Handlers: map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error { return nil })},
	})
	require.NoError(t, err)
	base, cancel := context.WithCancel(context.Background())
	resume, release := drainTestGate(t)
	ctx := &rebuildDrainContext{Context: base, entered: make(chan struct{}), resume: resume, unblock: release, ready: func() bool { return runnerState(runner) == lifecycle.Reconnecting }}
	result, finished := make(chan error, 1), make(chan struct{})
	go func() {
		err := runner.Run(ctx)
		probe.mu.Lock()
		completed := probe.stopCompleted
		probe.mu.Unlock()
		if probe.stopStarted != nil && !completed {
			err = errors.Join(err, errors.New("Run returned before consumer Stop completed"))
		}
		result <- err
		close(finished)
	}()
	t.Cleanup(func() { release(); cancel(); waitSignal(t, finished, 2*time.Second, "finished") })
	return runner, client, ctx, result, finished
}

func TestRunnerDrainDuringRebuildWait(t *testing.T) {
	for _, order := range []string{"rebuilt-first", "drain-first"} {
		t.Run("held consumer "+order, func(t *testing.T) {
			probe := newDrainProbeConsumer()
			probe.errs, probe.stopStarted = make(chan error, 1), make(chan struct{})
			obsEntered := make(chan struct{})
			obsResume, releaseObs := drainTestGate(t)
			runner, client, ctx, result, finished := startRebuildDrainRunner(t, probe, newRebuildDrainObserver(obsEntered, obsResume),
				func(context.Context) (driver.Consumer, error) { return probe, nil })
			t.Cleanup(releaseObs)
			stopResume, releaseStop := drainTestGate(t)
			probe.mu.Lock()
			probe.stopRelease = stopResume
			probe.mu.Unlock()
			waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
			client.mu.Lock()
			client.conn = connReconnecting
			client.mu.Unlock()
			probe.errs <- &driver.Error{Driver: "inmem", Op: "consumer", K: driver.KindTransient, Err: errors.New("generation failed")}
			waitSignal(t, ctx.entered, 2*time.Second, "ctx.entered")
			drained := make(chan error, 1)
			go func() { drained <- runner.Drain(context.Background()) }()
			waitSignal(t, obsEntered, 2*time.Second, "obsEntered")
			if order == "drain-first" {
				releaseObs()
				waitReconnectCondition(t, func() bool { runner.mu.Lock(); defer runner.mu.Unlock(); return runner.settleCtx != nil })
			}
			ctx.unblock()
			select {
			case <-probe.stopStarted:
			case <-finished:
				t.Fatalf("Run ended before terminal drain: %v", <-result)
			case <-time.After(2 * time.Second):
				t.Fatal("terminal Stop did not start")
			}
			releaseStop()
			waitSignal(t, finished, 2*time.Second, "finished")
			require.NoError(t, <-result)
			releaseObs()
			require.NoError(t, waitCh(t, drained, 2*time.Second, "drained"))
			stops, _, stopCtx := probe.probes()
			require.Equal(t, 1, stops)
			require.NoError(t, stopCtx)
		})
	}
	t.Run("shares teardown with abandon", func(t *testing.T) {
		probe := newDrainProbeConsumer()
		probe.errs = make(chan error, 1)
		obsEntered := make(chan struct{})
		obsResume, releaseObs := drainTestGate(t)
		runner, client, ctx, result, finished := startRebuildDrainRunner(t, probe, newRebuildDrainObserver(obsEntered, obsResume),
			func(context.Context) (driver.Consumer, error) { return probe, nil })
		t.Cleanup(releaseObs)
		waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
		client.mu.Lock()
		client.conn = connReconnecting
		client.mu.Unlock()
		probe.errs <- &driver.Error{Driver: "inmem", Op: "consumer", K: driver.KindTransient, Err: errors.New("generation failed")}
		waitSignal(t, ctx.entered, 2*time.Second, "ctx.entered")
		require.NoError(t, runner.abandonForReconnect(context.Background()))
		stops, releases, _ := probe.probes()
		require.Equal(t, [2]int{0, 1}, [2]int{stops, releases})
		drained := make(chan error, 1)
		go func() { drained <- runner.Drain(context.Background()) }()
		waitSignal(t, obsEntered, 2*time.Second, "obsEntered")
		ctx.unblock()
		waitSignal(t, finished, 2*time.Second, "finished")
		require.NoError(t, <-result)
		releaseObs()
		require.NoError(t, waitCh(t, drained, 2*time.Second, "drained"))
		stops, releases, _ = probe.probes()
		require.Equal(t, [2]int{0, 1}, [2]int{stops, releases})
		require.Equal(t, lifecycle.Closed, runnerState(runner))
	})
	for _, drainFirst := range []bool{false, true} {
		for _, failure := range []string{"abandoned-open", "transient-open"} {
			t.Run(fmt.Sprintf("failed open %s drainFirst=%v", failure, drainFirst), func(t *testing.T) {
				probe := newDrainProbeConsumer()
				probe.errs = make(chan error, 1)
				opened, obsEntered := make(chan struct{}), make(chan struct{})
				openResume, releaseOpen := drainTestGate(t)
				obsResume, releaseObs := drainTestGate(t)
				opens := 0
				runner, client, ctx, result, finished := startRebuildDrainRunner(t, probe, newRebuildDrainObserver(obsEntered, obsResume),
					func(openCtx context.Context) (driver.Consumer, error) {
						opens++
						if opens == 1 {
							return probe, nil
						}
						close(opened)
						<-openResume
						if failure == "abandoned-open" {
							return nil, openCtx.Err()
						}
						return nil, &driver.Error{Driver: "inmem", Op: "consumer", K: driver.KindTransient, Err: errors.New("replacement open failed")}
					})
				drainFinished, drainLaunched := make(chan struct{}), false
				t.Cleanup(func() {
					releaseOpen()
					releaseObs()
					ctx.unblock()
					waitSignal(t, finished, 2*time.Second, "finished")
					if drainLaunched {
						waitSignal(t, drainFinished, 2*time.Second, "drainFinished")
					}
					joined := make(chan struct{})
					go func() { runner.asyncGroup.Wait(); close(joined) }()
					for {
						select {
						case <-joined:
							return
						case <-runner.events:
						}
					}
				})
				waitReconnectCondition(t, func() bool { return runnerState(runner) == lifecycle.Ready })
				probe.errs <- &driver.Error{Driver: "inmem", Op: "consumer", K: driver.KindTransient, Err: errors.New("generation failed")}
				waitSignal(t, opened, 2*time.Second, "opened")
				client.mu.Lock()
				client.conn = connReconnecting
				client.mu.Unlock()
				if failure == "abandoned-open" {
					require.NoError(t, runner.abandonForReconnect(context.Background()))
				}
				releaseOpen()
				waitSignal(t, ctx.entered, 2*time.Second, "ctx.entered")
				stopsBefore, releasesBefore, _ := probe.probes()
				drained, drainLaunched := make(chan error, 1), true
				go func() { drained <- runner.Drain(context.Background()); close(drainFinished) }()
				waitSignal(t, obsEntered, 2*time.Second, "obsEntered")
				if drainFirst {
					releaseObs()
					waitReconnectCondition(t, func() bool { runner.mu.Lock(); defer runner.mu.Unlock(); return runner.settleCtx != nil })
				}
				ctx.unblock()
				waitSignal(t, finished, 2*time.Second, "finished")
				require.NoError(t, <-result)
				if !drainFirst {
					releaseObs()
				}
				waitSignal(t, drainFinished, 2*time.Second, "drainFinished")
				require.NoError(t, <-drained)
				stops, releases, _ := probe.probes()
				require.Equal(t, [2]int{stopsBefore, releasesBefore}, [2]int{stops, releases})
				if drainFirst {
					require.Equal(t, lifecycle.Closed, runnerState(runner))
					runner.asyncGroup.Wait()
				}
			})
		}
	}
	t.Run("initial open failure cancels generation context", func(t *testing.T) {
		openErr := errors.New("initial open failed")
		var genCtx context.Context
		_, _, ctx, result, finished := startRebuildDrainRunner(t, newDrainProbeConsumer(), nil,
			func(openCtx context.Context) (driver.Consumer, error) { genCtx = openCtx; return nil, openErr })
		waitSignal(t, finished, 2*time.Second, "finished")
		require.ErrorIs(t, <-result, openErr)
		require.NoError(t, ctx.Context.Err())
		require.ErrorIs(t, genCtx.Err(), context.Canceled)
	})
}

var (
	// Distinct errors, so a caller that returns the owner's result differs from one that returns
	// its own.
	errTeardownStopRefused    = errors.New("consumer stop refused")
	errTeardownReleaseRefused = errors.New("consumer release refused")
)

func sameTeardownResult(t *testing.T, a, b error) {
	t.Helper()
	if a == nil || b == nil {
		require.Equal(t, a, b)
		return
	}
	require.ErrorIs(t, b, a)
	require.ErrorIs(t, a, b)
}

// waitForTeardownJoin waits for the second clock waiter, which is the loser's own bound. If the
// loser returns first, it went to the driver itself.
func waitForTeardownJoin(t *testing.T, fake *clock.Fake, loser <-chan error, what string) {
	t.Helper()
	waitUntil(t, 2*time.Second, func() bool {
		select {
		case err := <-loser:
			t.Fatalf("%s returned %v instead of joining", what, err)
		default:
		}
		return fake.NumWaiters() >= 2
	})
}

// TestConsumerTeardownOwnership pins that the first of Stop and Release to arrive owns the
// teardown. The other joins it under its own budget and reports the same result.
func TestConsumerTeardownOwnership(t *testing.T) {
	t.Run("drain-first", func(t *testing.T) {
		p := newDrainProbeConsumer()
		r, _, fake := newDrainRunner(t, p, true)
		p.stopStarted, p.stopErr = make(chan struct{}), errTeardownStopRefused
		stopResume, releaseStop := drainTestGate(t)
		p.mu.Lock()
		p.stopRelease = stopResume
		p.mu.Unlock()
		drained, abandoned := make(chan error, 1), make(chan error, 1)
		go func() { drained <- r.drainAfterRun(context.Background()) }()
		waitSignal(t, p.stopStarted, 2*time.Second, "stopStarted")
		go func() { abandoned <- r.abandonForReconnect(context.Background()) }()
		waitForTeardownJoin(t, fake, abandoned, "abandonForReconnect")
		releaseStop()
		de, ae := waitCh(t, drained, 2*time.Second, "drain"), waitCh(t, abandoned, 2*time.Second, "abandon")
		require.ErrorIs(t, de, errTeardownStopRefused)
		sameTeardownResult(t, de, ae)
		stops, releases, _ := p.probes()
		require.Equal(t, [2]int{1, 1}, [2]int{stops, releases})
	})
	t.Run("abandon-first", func(t *testing.T) {
		p := newDrainProbeConsumer()
		r, c, fake := newDrainRunner(t, p, true)
		p.releaseStarted, p.releaseErr = make(chan struct{}), errTeardownReleaseRefused
		relResume, releaseRel := drainTestGate(t)
		p.mu.Lock()
		p.releaseRelease = relResume
		p.mu.Unlock()
		drained, abandoned := make(chan error, 1), make(chan error, 1)
		go func() { abandoned <- r.abandonForReconnect(context.Background()) }()
		waitSignal(t, p.releaseStarted, 2*time.Second, "releaseStarted")
		go func() { drained <- r.drainAfterRun(context.Background()) }()
		waitForTeardownJoin(t, fake, drained, "drainAfterRun")
		releaseRel()
		ae, de := waitCh(t, abandoned, 2*time.Second, "abandon"), waitCh(t, drained, 2*time.Second, "drain")
		require.ErrorIs(t, ae, errTeardownReleaseRefused)
		sameTeardownResult(t, ae, de)
		stops, releases, _ := p.probes()
		require.Equal(t, [2]int{0, 1}, [2]int{stops, releases})
		require.Equal(t, lifecycle.Aborted, runnerState(r))
		r.mu.Lock()
		epoch := r.consumerEpoch
		r.mu.Unlock()
		c.mu.Lock()
		defer c.mu.Unlock()
		require.Len(t, c.unreleasedConsumers, 1)
		require.Equal(t, epoch, c.unreleasedConsumers[0].epoch)
	})
	// One advance expires both budgets. The owner's call is held so it cannot finish first.
	t.Run("loser waits within own budget", func(t *testing.T) {
		p := newDrainProbeConsumer()
		r, _, fake := newDrainRunner(t, p, true)
		p.stopStarted, p.releaseStarted = make(chan struct{}), make(chan struct{})
		stopResume, _ := drainTestGate(t)
		relResume, releaseRel := drainTestGate(t)
		p.mu.Lock()
		p.stopRelease, p.releaseRelease = stopResume, relResume
		p.mu.Unlock()
		drained, abandoned := make(chan error, 1), make(chan error, 1)
		go func() { drained <- r.drainAfterRun(context.Background()) }()
		waitSignal(t, p.stopStarted, 2*time.Second, "stopStarted")
		go func() { abandoned <- r.abandonForReconnect(context.Background()) }()
		waitForTeardownJoin(t, fake, abandoned, "abandonForReconnect")
		fake.Advance(r.client.config.Lifecycle.CloseTimeout)
		require.ErrorContains(t, waitCh(t, abandoned, 2*time.Second, "abandon"), "consumer teardown phase timed out")
		waitSignal(t, p.releaseStarted, 2*time.Second, "releaseStarted")
		stops, releases, _ := p.probes()
		require.Equal(t, [2]int{1, 1}, [2]int{stops, releases})
		require.Empty(t, drained)
		releaseRel()
		de := waitCh(t, drained, 2*time.Second, "drain")
		require.ErrorContains(t, de, "shutdown close phase timed out")
		require.ErrorIs(t, releaseRunnerConsumer(r, context.Background()), de)
		stops, releases, _ = p.probes()
		require.Equal(t, [2]int{1, 1}, [2]int{stops, releases})
	})
	t.Run("concurrent teardowns leave one sequence", func(t *testing.T) {
		for round := range 25 {
			t.Run(fmt.Sprintf("round-%d", round), func(t *testing.T) {
				p := newDrainProbeConsumer()
				p.stopErr, p.releaseErr = errTeardownStopRefused, errTeardownReleaseRefused
				r, c, _ := newDrainRunner(t, p, true)
				start, drained, abandoned := make(chan struct{}), make(chan error, 1), make(chan error, 1)
				go func() { <-start; drained <- r.drainAfterRun(context.Background()) }()
				go func() { <-start; abandoned <- r.abandonForReconnect(context.Background()) }()
				close(start)
				sameTeardownResult(t, waitCh(t, drained, 2*time.Second, "drain"), waitCh(t, abandoned, 2*time.Second, "abandon"))
				stops, releases, _ := p.probes()
				require.True(t, stops <= 1 && releases <= 1 && stops+releases > 0)
				c.mu.Lock()
				kept := len(c.unreleasedConsumers)
				c.mu.Unlock()
				require.Equal(t, 1, kept)
			})
		}
	})
	// The consumer pointer is never cleared, so a late abandon still reaches a drained runner. It
	// must report the finished teardown and not start another.
	t.Run("abandon after terminal drain joins missed teardown", func(t *testing.T) {
		p := newDrainProbeConsumer()
		r, _, _ := newDrainRunner(t, p, true)
		require.NoError(t, r.drainAfterRun(context.Background()))
		require.NoError(t, r.abandonForReconnect(context.Background()))
		stops, releases, _ := p.probes()
		require.Equal(t, [2]int{1, 0}, [2]int{stops, releases})
	})
}
