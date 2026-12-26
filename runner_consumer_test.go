package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

// A handler that runs during the drain publishes a retry copy. Close waits for the runner first, so
// the wait for publishes still covers that copy.
func TestCloseDrainsRunnerBeforeWaitingForPublishIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		drain, publish, retry := newHoldGate(t), newHoldGate(t), newHoldGate(t)
		conn := d.connAt(0)
		conn.onPublish = func(ctx context.Context) error {
			if conn.publishes.Load() == 1 {
				return publish.hold(ctx)
			}
			return retry.hold(ctx)
		}
		runner := reconnectSub(t, client, "orders", func(context.Context, *Event) error { return errors.New("retry during drain") },
			func(s *Subscription) {
				s.Retry = RetryConfig{MaxAttempts: 3, InitialInterval: time.Second, Tiers: []time.Duration{time.Second}}
			})
		consumer, runDone, _ := startConsuming(t, d, runner)
		consumer.onDrain = drain.hold

		published := make(chan error, 1)
		go func() {
			_, err := client.Publisher().Publish(context.Background(), "orders.created", "in-flight")
			published <- err
		}()
		<-publish.entered
		client.mu.Lock()
		idle := make(chan struct{})
		client.publishIdle = idle
		client.mu.Unlock()
		closed := make(chan error, 1)
		go func() { closed <- client.Close(context.Background()) }()
		<-drain.entered
		consumer.send(ordersMessage(t, "drain-retry", &stubDelivery{}))
		drain.open()
		<-retry.entered
		publish.open()
		require.NoError(t, <-published)
		requireNoSignal(t, idle, 0, "publishes counted as idle while the retry copy is being published")
		require.Empty(t, closed)
		retry.open()
		require.NoError(t, <-closed)
		require.NoError(t, <-runDone)
	})
}

// A report that does not end the consumer belongs to its generation. A repair leaves it behind.
func TestConsumerReportBelongsToGeneration(t *testing.T) {
	for _, tc := range []struct {
		name             string
		repaired, closed bool
	}{
		{name: "live generation"},
		{name: "drain after a repair", repaired: true},
		{name: "close after a repair", repaired: true, closed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rec := newErrorHandlerRecorder()
				d, client := newReconnectTest(t, 0, WithErrorHandler(rec.handle))
				var handled atomic.Int32
				runner := namedRunner(t, client, "orders", &handled)
				consumer, _, _ := startConsuming(t, d, runner)
				report := &driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindTooLarge, Err: errors.New("consumer report")}
				consumer.sendError(report)
				synctest.Wait()
				require.Equal(t, 1, rec.count())
				require.ErrorIs(t, rec.calls[0].err, report)
				if tc.repaired {
					consumer.sendError(consumerTransient(d, "lane closed"))
					requireHandles(t, <-d.created, &handled)
				}
				if tc.closed {
					require.NoError(t, client.Close(context.Background()))
				}
				err := runner.Drain(context.Background())
				if tc.repaired {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, report)
				}
				require.NoError(t, client.Close(context.Background()))
			})
		})
	}
}

func TestConsumerRepairKeepsTheConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var output logSink
		d, client := newReconnectTest(t, 0, WithLogger(slog.New(slog.NewTextHandler(&output, nil))))
		var orders, billing atomic.Int32
		runner := namedRunner(t, client, "orders", &orders)
		failed, _, _ := startConsuming(t, d, runner)
		other, _, _ := startConsuming(t, d, namedRunner(t, client, "billing", &billing))
		opening := newHoldGate(t)
		d.consumerOpenHook = func(context.Context, string) error { opening.pass(); return nil }

		failed.sendError(consumerTransient(d, "lane closed"))
		<-opening.entered
		require.Equal(t, lifecycle.Ready, runnerState(runner))
		require.False(t, client.isReconnecting())
		require.NoError(t, client.Health(context.Background()))
		publishSeed(t, client)
		opening.open()
		requireHandles(t, <-d.created, &orders)
		requireHandles(t, other, &billing)
		requireTeardowns(t, failed, 0, 1)
		require.Equal(t, 1, d.OpenCount())
		require.Contains(t, output.String(), "brokerkit consumer repaired")
	})
}

// A consumer that keeps failing without handling anything points at the connection.
func TestConsumerRepairBudget(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"transient", consumerTransient(&reconnectTestDriver{}, "lane closed")},
		{"unclassified", errors.New("lane closed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, client := newReconnectTest(t, 0)
				var handled atomic.Int32
				consumer, _, _ := startConsuming(t, d, namedRunner(t, client, "orders", &handled))
				for range 2 {
					for range maxConsumerRepairs {
						consumer.sendError(tc.err)
						consumer = <-d.created
						require.Equal(t, 1, d.OpenCount())
					}
					if handled.Load() == 0 {
						requireHandles(t, consumer, &handled) // which restores the budget
					}
				}
				consumer.sendError(tc.err)
				<-d.created
				require.Equal(t, 2, d.OpenCount())
			})
		})
	}
	t.Run("a repair that cannot open", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, client := newReconnectTest(t, 0)
			consumer, _, _ := startConsuming(t, d, subscribeOrders(t, client))
			d.setFailConsumersWithError(1, errors.New("replacement consumer failed"))
			consumer.sendError(consumerTransient(d, "lane closed"))
			<-d.created
			require.Equal(t, 2, d.OpenCount())
		})
	})
}

// The repair waits HandlerTimeout for the handler of the failed generation, and then gives its message
// back. The handler still counts as leftover at four times HandlerTimeout from its start.
func TestRepairAbandonedUncooperativeHandlerTripsLeftoverBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hang := newHoldGate(t)
		f := newLeftoverFixture(t, 1, func(context.Context, *Event) error { hang.pass(); return nil })
		settler := f.send(t, "stuck-across-repair")
		f.consumer.sendError(consumerTransient(f.driver, "lane closed"))
		synctest.Sleep(f.timeout)
		require.Equal(t, []driver.NackOptions{{Requeue: true}}, settler.nacks())
		require.Len(t, f.driver.created, 1)
		synctest.Sleep(3*f.timeout - time.Nanosecond)
		f.requireRunning(t)
		f.consumer = <-f.driver.created
		synctest.Sleep(time.Nanosecond)
		f.requireFailed(t)
	})
}

// A repair settles the message of an abandoned handler before its settlement window ends, or the
// broker would refuse the settlement.
func TestRepairDoesNotWaitForAHandlerPastTheSettlementWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hang := newHoldGate(t)
		f := newLeftoverFixture(t, 2, func(context.Context, *Event) error { hang.pass(); return nil },
			func(s *Subscription) { s.HandlerTimeout = 200 * time.Millisecond })
		f.send(t, "first")
		f.repair(t) // which opens the window that the second repair finds
		window, ok := f.runner.settleCtx.Deadline()
		require.True(t, ok)
		second := f.send(t, "second")
		synctest.Sleep(time.Until(window) - 10*time.Millisecond)
		f.consumer.sendError(consumerTransient(f.driver, "lane closed"))
		synctest.Sleep(10 * time.Millisecond)
		require.Len(t, second.nacks(), 1)
	})
}

// A handler that a repair cancels may still finish, and then its result counts. No message of the next
// generation is handled before that.
func TestRepairWaitsForACooperativeHandler(t *testing.T) {
	for _, finishes := range []bool{false, true} {
		t.Run(fmt.Sprintf("finishes %v", finishes), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, client := newReconnectTest(t, 0)
				client.mu.Lock()
				client.effective.OrderedByKey = true
				client.mu.Unlock()
				var active, maxActive atomic.Int32
				cancelled, returning := newHoldGate(t), newHoldGate(t)
				runner := reconnectSub(t, client, "orders", func(ctx context.Context, ev *Event) error {
					maxActive.Store(max(maxActive.Load(), active.Add(1)))
					defer active.Add(-1)
					if ev.ID() == "second" {
						return nil
					}
					<-ctx.Done()
					cancelled.enter()
					returning.pass()
					if finishes {
						return nil
					}
					return ctx.Err()
				}, func(s *Subscription) {
					s.Mode, s.Concurrency, s.Prefetch, s.HandlerTimeout = OrderedByKey, 1, 1, 200*time.Millisecond
				})
				consumer, done, _ := startConsuming(t, d, runner)
				first, second := &stubDelivery{}, &stubDelivery{}
				consumer.send(ordersMessage(t, "first", first))
				synctest.Wait()
				consumer.sendError(consumerTransient(d, "lane closed"))
				<-cancelled.entered
				synctest.Sleep(30 * time.Millisecond)
				require.Empty(t, d.created, "a new consumer opened while the first handler was running")

				returning.open()
				(<-d.created).send(ordersMessage(t, "second", second))
				synctest.Wait()
				if finishes {
					require.Equal(t, 1, first.acks())
					require.Empty(t, first.nacks())
				} else {
					requireRequeuedOnce(t, first)
				}
				require.Equal(t, 1, second.acks())
				require.Equal(t, int32(1), maxActive.Load())
				require.NoError(t, client.Health(context.Background()))
				require.NoError(t, runner.Drain(context.Background()))
				require.NoError(t, <-done)
			})
		})
	}
}

func TestReconnectOrderedByKeyLossFailsRunnerAndHealth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		setOrdered := func(ordered bool) {
			client.mu.Lock()
			client.effective.OrderedByKey = ordered
			client.mu.Unlock()
		}
		setOrdered(true)
		runner := reconnectSub(t, client, "orders", func(context.Context, *Event) error { return nil }, func(s *Subscription) { s.Mode = OrderedByKey })
		consumer, done, _ := startConsuming(t, d, runner)
		setOrdered(false)
		consumer.sendError(consumerTransient(d, "lane closed"))
		err := <-done
		requireFatal(t, err)
		require.ErrorContains(t, err, "ordered_by_key")
		require.ErrorContains(t, client.Health(context.Background()), "ordered_by_key")
	})
}
