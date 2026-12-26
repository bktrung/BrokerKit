package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

func requireTeardowns(t *testing.T, consumer *reconnectTestConsumer, stops, releases int32) {
	t.Helper()
	require.Equal(t, [2]int32{stops, releases}, [2]int32{consumer.stopCalls.Load(), consumer.releaseCalls.Load()}, "[stops, releases]")
}

// A second teardown would take work back after the first handed it away.
func TestSeveralRequestsToEndLeaveOneDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		runner := subscribeOrders(t, client)
		consumer, done, cancel := startConsuming(t, d, runner)
		stop := newHoldGate(t)
		consumer.onStop = stop.hold

		results := make(chan error, 3)
		go func() { results <- runner.Drain(context.Background()) }()
		<-stop.entered
		go func() { results <- client.Close(context.Background()) }()
		go func() { results <- runner.Drain(context.Background()) }()
		go client.abandonRunners(context.Background())
		cancel()
		synctest.Wait()
		requireTeardowns(t, consumer, 1, 0)

		stop.open()
		for range cap(results) {
			require.NoError(t, <-results)
		}
		require.NoError(t, <-done)
		requireTeardowns(t, consumer, 1, 0)
		require.Equal(t, lifecycle.Closed, runnerState(runner))
	})
}

type panickingMessagesConsumer struct {
	*reconnectTestConsumer
	gate *holdGate
}

func (c *panickingMessagesConsumer) Messages() <-chan driver.InboundMessage {
	c.gate.pass()
	panic("messages channel is not available")
}

// A source reports its end from a deferred function. Reported only on the success path, a panic
// would leave the runner waiting forever. The panic also wins over a report the runner survived.
func TestPanickingSourceEndsTheRunner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := newErrorHandlerRecorder()
		consumer := &panickingMessagesConsumer{gate: newHoldGate(t)}
		consumer.reconnectTestConsumer = &reconnectTestConsumer{conn: &reconnectTestConn{}, messages: make(chan driver.InboundMessage), errors: make(chan error, 1)}
		conn := &stubConn{onConsume: func(context.Context, driver.ConsumerConfig) (driver.Consumer, error) { return consumer, nil }}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{conn: conn}), WithErrorHandler(rec.handle))
		require.NoError(t, err)
		defer func() { _ = client.Close(context.Background()) }()
		runner := subscribeOrders(t, client)
		done, _ := goRun(t, runner)
		<-consumer.gate.entered
		report := &driver.Error{Driver: "stub", Op: "consumer", K: driver.KindTooLarge, Err: errors.New("message exceeds broker limit")}
		consumer.errors <- report
		synctest.Wait()
		require.Equal(t, 1, rec.count())
		require.Empty(t, done)

		consumer.gate.open()
		runErr := <-done
		require.ErrorContains(t, runErr, "messages channel is not available")
		require.NotErrorIs(t, runErr, report)
		health := client.Health(context.Background())
		require.ErrorIs(t, health, runErr)
		require.NotErrorIs(t, health, report)
		require.Contains(t, []lifecycle.State{lifecycle.Closed, lifecycle.Failed}, runnerState(runner))
	})
}

// A late settlement is refused with the deadline and never with a cancellation, which a driver
// reports as transient and the runner would retry against itself.
func TestLateSettlementAfterTheDrainDeadlineIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		client.config.Lifecycle.CloseTimeout = time.Hour
		runner := subscribeOrders(t, client)
		consumer, _, _ := startConsuming(t, d, runner)
		stop := newHoldGate(t)
		consumer.onStop = stop.hold
		runner.inflight.Add()
		go func() { _ = runner.Drain(context.Background()) }()
		<-stop.entered // the drain has given up on the in-flight message
		synctest.Sleep(client.config.Lifecycle.DrainTimeout)

		var settled []error
		settler := &stubDelivery{
			onAck: func(ctx context.Context) error { settled = append(settled, ctx.Err()); return ctx.Err() },
			onNack: func(ctx context.Context, _ driver.NackOptions) error {
				settled = append(settled, ctx.Err())
				return ctx.Err()
			},
		}
		cancelled, cancel := context.WithCancel(context.Background())
		cancel()
		processDelivery(runner, cancelled, acceptDelivery(runner, ordersMessage(t, "late", settler)))
		require.NotEmpty(t, settled)
		for _, err := range settled {
			require.ErrorIs(t, err, context.DeadlineExceeded)
		}
	})
}

// newDrainRunner returns a runner whose generation has just ended, and its consumer. It is for a
// synctest bubble. The drain may take 500ms and the release 100ms.
func newDrainRunner(t *testing.T) (*Runner, *Client, *reconnectTestConsumer) {
	t.Helper()
	d, client := newReconnectTest(t, 0)
	consumer, err := d.connAt(0).Consumer(context.Background(), driver.ConsumerConfig{})
	require.NoError(t, err)
	return &Runner{
		client:       client,
		subscription: Subscription{Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}},
		lifecycle:    lifecycleIn(lifecycle.Ready),
		consumer:     consumer,
	}, client, consumer.(*reconnectTestConsumer)
}

func TestDrainAfterRun(t *testing.T) {
	t.Run("waits for in-flight work", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			runner, _, consumer := newDrainRunner(t)
			runner.inflight.Add()
			done := make(chan error, 1)
			go func() { done <- runner.drainAfterRun(context.Background()) }()
			synctest.Sleep(499 * time.Millisecond)
			require.Empty(t, done)
			requireTeardowns(t, consumer, 0, 0)
			runner.inflight.Done()
			require.NoError(t, <-done)
			requireTeardowns(t, consumer, 1, 0)
			require.Equal(t, lifecycle.Closed, runnerState(runner))
		})
	})
	// The context that ended the wait is over. A teardown on it would give the broker nothing back.
	for _, tc := range []struct {
		name       string
		loseWindow bool
		want       error
	}{
		{"times out", false, context.DeadlineExceeded},
		{"loses its settlement window", true, context.Canceled},
	} {
		t.Run("stops on a live context when the wait "+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runner, _, consumer := newDrainRunner(t)
				var stopCtx error
				consumer.onStop = func(ctx context.Context) error { stopCtx = ctx.Err(); return nil }
				runner.inflight.Add()
				if tc.loseWindow {
					runner.beginSettlementWindow(context.Background())
				}
				done := make(chan error, 1)
				go func() { done <- runner.drainAfterRun(context.Background()) }()
				synctest.Wait()
				if tc.loseWindow {
					runner.settleCancel()
				}
				err := <-done
				require.ErrorIs(t, err, tc.want)
				if !tc.loseWindow {
					require.ErrorContains(t, err, "drain phase")
				}
				require.NoError(t, stopCtx)
				requireTeardowns(t, consumer, 1, 0)
				require.Equal(t, lifecycle.Aborted, runnerState(runner))
			})
		})
	}
	t.Run("stops on the settlement context when the wait succeeds", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			runner, client, consumer := newDrainRunner(t)
			client.config.Lifecycle.DrainTimeout, client.config.Lifecycle.CloseTimeout = 0, 0
			var stopCtx error
			consumer.onStop = func(ctx context.Context) error { <-ctx.Done(); stopCtx = ctx.Err(); return nil }
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- runner.drainAfterRun(ctx) }()
			synctest.Wait()
			require.Empty(t, done)
			cancel()
			require.NoError(t, <-done)
			require.ErrorIs(t, stopCtx, context.Canceled)
			require.Equal(t, lifecycle.Closed, runnerState(runner))
		})
	})
	t.Run("bounds a hung stop", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			runner, _, consumer := newDrainRunner(t)
			consumer.onStop = newHoldGate(t).hold
			err := runner.drainAfterRun(context.Background())
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.ErrorContains(t, err, "close phase")
			require.Equal(t, lifecycle.Aborted, runnerState(runner))
		})
	})
	t.Run("releases after any failed stop", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			runner, _, consumer := newDrainRunner(t)
			refused := consumerTransient(&reconnectTestDriver{}, "leave group: connection refused")
			consumer.onStop = failTimes(1, refused)
			require.ErrorIs(t, runner.drainAfterRun(context.Background()), refused)
			requireTeardowns(t, consumer, 1, 1)
			require.Equal(t, lifecycle.Aborted, runnerState(runner))
		})
	})
	t.Run("still stops with a negative timeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			runner, client, consumer := newDrainRunner(t)
			client.config.Lifecycle.DrainTimeout = -time.Second
			runner.inflight.Add()
			require.ErrorContains(t, runner.drainAfterRun(context.Background()), "must not be negative")
			requireTeardowns(t, consumer, 1, 0)
			require.Equal(t, lifecycle.Aborted, runnerState(runner))
		})
	})
	for _, tc := range []struct {
		from  []lifecycle.State
		stops int32
		end   lifecycle.State
	}{
		{[]lifecycle.State{lifecycle.Ready}, 1, lifecycle.Closed},
		{[]lifecycle.State{lifecycle.Ready, lifecycle.Reconnecting}, 1, lifecycle.Closed},
		{[]lifecycle.State{lifecycle.Ready, lifecycle.Draining}, 1, lifecycle.Closed},
		{[]lifecycle.State{lifecycle.Ready, lifecycle.Failed}, 1, lifecycle.Failed},
		{nil, 0, lifecycle.Starting},
		{[]lifecycle.State{lifecycle.Ready, lifecycle.Draining, lifecycle.Closed}, 0, lifecycle.Closed},
		{[]lifecycle.State{lifecycle.Ready, lifecycle.Aborted}, 0, lifecycle.Aborted},
	} {
		t.Run(fmt.Sprintf("from %v", tc.from), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runner, _, consumer := newDrainRunner(t)
				runner.lifecycle = lifecycle.New()
				for _, state := range tc.from {
					require.NoError(t, runner.lifecycle.Transition(state))
				}
				err := runner.drainAfterRun(context.Background())
				require.Equal(t, tc.stops == 1, err == nil, "%v", err)
				requireTeardowns(t, consumer, tc.stops, 0)
				require.Equal(t, tc.end, runnerState(runner))
			})
		})
	}
}

// rebuildDrainContext holds the goroutine that waits for the rebuild before it can report.
type rebuildDrainContext struct {
	context.Context
	runner *Runner
	gate   *holdGate
}

func (c *rebuildDrainContext) Err() error {
	if runnerState(c.runner) == lifecycle.Reconnecting {
		c.gate.pass()
	}
	return c.Context.Err()
}

// The runner's generation has failed and it waits for a rebuild when the drain arrives. The end of
// that wait and the drain can reach the runner in either order. Whichever it is, the runner ends
// cleanly, and its consumer is torn down once. The reconnecting state is set by hand, because a real
// attempt would abandon the runner and could release the consumer first.
func TestDrainDuringARebuildWait(t *testing.T) {
	for _, tc := range []struct {
		name            string
		reopens         bool // the runner's own repair has released the consumer and is opening another
		abandoned       bool
		stops, releases int32
	}{
		{"holding the consumer", false, false, 1, 0},
		{"after the consumer was abandoned", false, true, 0, 1},
		{"after a failed open", true, false, 0, 1},
		{"after an abandoned open", true, true, 0, 1},
	} {
		for _, drainFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, drain first %v", tc.name, drainFirst), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					waiting, draining, opening := newHoldGate(t), newHoldGate(t), newHoldGate(t)
					observer := &stubObserver{onStart: func(ctx context.Context, e StartEvent, _ Token) context.Context {
						if e.Kind == ObserverDrain { // Drain was called, and has not told the runner yet
							draining.pass()
						}
						return ctx
					}}
					d, client := newReconnectTest(t, 0, WithObserver(observer))
					runner := subscribeOrders(t, client)
					done := make(chan error, 1)
					ctx := &rebuildDrainContext{Context: t.Context(), runner: runner, gate: waiting}
					go func() { done <- runner.Run(ctx) }()
					consumer := <-d.created
					synctest.Wait()
					stopped := false
					consumer.onStop = func(context.Context) error { <-time.After(50 * time.Millisecond); stopped = true; return nil }
					d.consumerOpenHook = func(ctx context.Context, _ string) error {
						opening.pass()
						if tc.abandoned {
							return ctx.Err()
						}
						return consumerTransient(d, "replacement refused")
					}
					setReconnecting := func() { client.mu.Lock(); client.conn = connReconnecting; client.mu.Unlock() }

					if !tc.reopens {
						setReconnecting()
					}
					consumer.sendError(consumerTransient(d, "generation failed"))
					if tc.reopens {
						<-opening.entered
						setReconnecting()
					} else {
						<-waiting.entered
					}
					if tc.abandoned {
						require.NoError(t, runner.abandonForReconnect(context.Background()))
					}
					opening.open()
					<-waiting.entered

					drained := make(chan error, 1)
					go func() { drained <- runner.Drain(context.Background()) }()
					<-draining.entered
					if drainFirst {
						draining.open()
						synctest.Wait()
					}
					waiting.open()
					require.NoError(t, <-done)
					require.Equal(t, tc.stops == 1, stopped, "Run returns after Stop does")
					draining.open()
					require.NoError(t, <-drained)
					requireTeardowns(t, consumer, tc.stops, tc.releases)
					require.Equal(t, lifecycle.Closed, runnerState(runner))
				})
			})
		}
	}
}

func TestFailedFirstOpenCancelsTheGenerationContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		refused := errors.New("first open refused")
		var generation context.Context
		d.consumerOpenHook = func(ctx context.Context, _ string) error { generation = ctx; return refused }
		done, _ := goRun(t, subscribeOrders(t, client))
		require.ErrorIs(t, <-done, refused)
		require.ErrorIs(t, generation.Err(), context.Canceled)
	})
}

// Distinct errors, so a caller that returns the owner's result differs from one that returns its own.
var (
	errStopRefused    = errors.New("consumer stop refused")
	errReleaseRefused = errors.New("consumer release refused")
)

func requireSameError(t *testing.T, a, b error) {
	t.Helper()
	require.ErrorIs(t, a, b)
	require.ErrorIs(t, b, a)
}

// The first of a drain and a reconnect to arrive owns the consumer's teardown. The other joins it
// under its own budget and reports the same result.
func TestConsumerTeardownOwnership(t *testing.T) {
	for _, drainFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("drain first %v", drainFirst), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runner, client, consumer := newDrainRunner(t)
				teardown := newHoldGate(t)
				consumer.onStop = func(context.Context) error { teardown.pass(); return errStopRefused }
				consumer.onRelease = func(context.Context) error { teardown.pass(); return errReleaseRefused }
				owner, other, want := runner.drainAfterRun, runner.abandonForReconnect, errStopRefused
				if !drainFirst {
					owner, other, want = other, owner, errReleaseRefused
				}
				owned, joined := make(chan error, 1), make(chan error, 1)
				go func() { owned <- owner(context.Background()) }()
				<-teardown.entered
				go func() { joined <- other(context.Background()) }()
				synctest.Wait()
				require.Empty(t, joined)
				teardown.open()
				ownedErr := <-owned
				require.ErrorIs(t, ownedErr, want)
				requireSameError(t, ownedErr, <-joined)
				if drainFirst {
					requireTeardowns(t, consumer, 1, 1)
				} else {
					requireTeardowns(t, consumer, 0, 1)
				}
				require.Equal(t, lifecycle.Aborted, runnerState(runner))
				require.Len(t, client.unreleasedConsumers, 1)
				require.Equal(t, runner.consumerEpoch, client.unreleasedConsumers[0].epoch)
				consumer.onRelease = nil
			})
		})
	}
	t.Run("the other waits within its own budget", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			runner, client, consumer := newDrainRunner(t)
			stop, release := newHoldGate(t), newHoldGate(t)
			consumer.onStop, consumer.onRelease = stop.hold, release.hold
			start := time.Now()
			drained := make(chan error, 1)
			go func() { drained <- runner.drainAfterRun(context.Background()) }()
			<-stop.entered
			require.ErrorContains(t, runner.abandonForReconnect(context.Background()), "consumer teardown phase timed out")
			require.Equal(t, client.config.Lifecycle.CloseTimeout, time.Since(start))
			<-release.entered
			requireTeardowns(t, consumer, 1, 1)
			require.Empty(t, drained)
			release.open()
			drainErr := <-drained
			require.ErrorContains(t, drainErr, "shutdown close phase timed out")
			require.ErrorIs(t, releaseRunnerConsumer(runner, context.Background()), drainErr)
			requireTeardowns(t, consumer, 1, 1)
		})
	})
	t.Run("racing teardowns leave one sequence", func(t *testing.T) {
		for range 25 {
			runner, client, consumer := newDrainRunner(t)
			consumer.onStop, consumer.onRelease = failTimes(1, errStopRefused), failTimes(1, errReleaseRefused)
			start, drained, abandoned := make(chan struct{}), make(chan error, 1), make(chan error, 1)
			go func() { <-start; drained <- runner.drainAfterRun(context.Background()) }()
			go func() { <-start; abandoned <- runner.abandonForReconnect(context.Background()) }()
			close(start)
			requireSameError(t, <-drained, <-abandoned)
			stops, releases := consumer.stopCalls.Load(), consumer.releaseCalls.Load()
			require.True(t, stops <= 1 && releases == 1, "%d stops, %d releases", stops, releases)
			client.mu.Lock()
			kept := len(client.unreleasedConsumers)
			client.mu.Unlock()
			require.Equal(t, 1, kept)
		}
	})
	// The consumer pointer is never cleared, so a late abandon still reaches a drained runner.
	t.Run("abandon after the drain finished", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			runner, _, consumer := newDrainRunner(t)
			require.NoError(t, runner.drainAfterRun(context.Background()))
			require.NoError(t, runner.abandonForReconnect(context.Background()))
			requireTeardowns(t, consumer, 1, 0)
		})
	})
	t.Run("abandoned release is bounded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			runner, client, consumer := newDrainRunner(t)
			hang := true
			consumer.onRelease = func(ctx context.Context) error {
				if !hang {
					return nil
				}
				<-ctx.Done()
				return ctx.Err()
			}
			start := time.Now()
			require.ErrorIs(t, runner.abandonForReconnect(context.Background()), context.DeadlineExceeded)
			require.Equal(t, client.config.Lifecycle.CloseTimeout, time.Since(start))
			hang = false
		})
	})
}

func outstandingStopError(count int) error {
	return &driver.Error{
		Driver: "reconnect-test", Op: "stop", K: driver.KindFatal,
		Err: fmt.Errorf("%w: %d outstanding messages", driver.ErrResourcesOutstanding, count),
	}
}

// A drain that gives up on a message leaves the consumer refusing to stop. The runner releases it, so
// the connection can close. Real drivers and the one here refuse to close under a live consumer.
func TestAbortedDrainReleasesTheConsumer(t *testing.T) {
	refuse := func(context.Context) error { return outstandingStopError(1) }
	hang := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	cancelRun := func(_ *Client, _ *Runner, cancel context.CancelFunc) error { cancel(); return nil }
	for _, tc := range []struct {
		name string
		stop func(context.Context) error
		end  func(*Client, *Runner, context.CancelFunc) error
		// want is in Run's error, and in the error of end when that waits for the runner.
		want     error
		endWaits bool
	}{
		{"run cancelled", refuse, cancelRun, driver.ErrResourcesOutstanding, false},
		{"run cancelled and stop hangs", hang, cancelRun, context.DeadlineExceeded, false},
		{"drained", refuse, func(_ *Client, r *Runner, _ context.CancelFunc) error { return r.Drain(context.Background()) }, driver.ErrResourcesOutstanding, true},
		{"client closed", refuse, func(c *Client, _ *Runner, _ context.CancelFunc) error { return c.Close(context.Background()) }, driver.ErrResourcesOutstanding, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				observer := &stubObserver{}
				d, client := newReconnectTest(t, 0, WithObserver(observer))
				publishSeed(t, client)
				runner := subscribeOrders(t, client)
				consumer, done, cancel := startConsuming(t, d, runner)
				consumer.onStop = tc.stop
				runner.inflight.Add()

				endErr := tc.end(client, runner, cancel)
				runErr := <-done
				require.ErrorIs(t, runErr, context.DeadlineExceeded)
				require.ErrorIs(t, runErr, tc.want)
				if tc.endWaits {
					require.ErrorIs(t, endErr, tc.want)
					require.ErrorContains(t, runErr, "1 outstanding messages")
					drains := observer.finishesOf(ObserverDrain)
					require.Len(t, drains, 1)
					require.Equal(t, DrainCounts{InFlight: 1, Remaining: 1, Timeout: client.config.Lifecycle.DrainTimeout}, drains[0].Drain)
				}
				requireTeardowns(t, consumer, 1, 1)
				require.NoError(t, client.Close(context.Background()))
				require.Equal(t, lifecycle.Closed, clientState(client))
				require.Equal(t, int32(1), d.connAt(0).producerCloses.Load())
				require.Equal(t, []int{0}, d.closes())
			})
		})
	}
}

// A consumer whose Release failed stays with the client. Otherwise every later Close would fail with
// outstanding resources and nothing left to release.
func TestCloseRetriesAConsumerReleaseThatFailed(t *testing.T) {
	t.Run("after the stop was refused", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newReconnectTest(t, 0)
			runner := subscribeOrders(t, client)
			consumer, done, _ := startConsuming(t, d, runner)
			consumer.onStop = func(context.Context) error { return outstandingStopError(3) }
			consumer.onRelease = failTimes(2, errReleaseRefused) // for the runner and for the first Close
			runner.inflight.Add()
			require.ErrorIs(t, client.Close(context.Background()), errReleaseRefused)
			runErr := <-done
			require.ErrorIs(t, runErr, driver.ErrResourcesOutstanding)
			require.ErrorIs(t, runErr, errReleaseRefused)
			require.ErrorContains(t, runErr, "3 outstanding messages")
			require.Empty(t, d.closes(), "the consumer still uses the connection")
			require.NoError(t, client.Close(context.Background()))
			requireTeardowns(t, consumer, 1, 3)
		})
	})
	t.Run("of a consumer that opened during the drain", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newReconnectTest(t, 0)
			opening := newHoldGate(t)
			d.consumerOpenHook = func(context.Context, string) error { opening.pass(); return nil }
			runner := subscribeOrders(t, client)
			goRun(t, runner)
			<-opening.entered
			drained := make(chan error, 1)
			go func() { drained <- runner.Drain(context.Background()) }()
			synctest.Wait()
			d.onCreate = func(c *reconnectTestConsumer) { c.onRelease = failTimes(1, errReleaseRefused) }
			opening.open()
			require.ErrorIs(t, <-drained, errReleaseRefused)
			require.NoError(t, client.Close(context.Background()))
			require.True(t, (<-d.created).closed.Load())
		})
	})
}
