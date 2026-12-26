package rabbitmq

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

// newTestConsumer builds a registered consumer without lanes or a broker. The cleanup lets a failed
// test end inside synctest.Test, which waits for the forwarders.
func newTestConsumer(t *testing.T) *consumer {
	c := &consumer{
		clock:    clock.NewReal(),
		messages: make(chan driver.InboundMessage, 1), errors: newErrorBuffer(),
		stoppedC: make(chan struct{}), forwarderStopC: make(chan struct{}),
		settlers: make(map[*settler]struct{}),
	}
	c.conn = &conn{active: map[*consumer]struct{}{c: {}}}
	t.Cleanup(c.stopSignals)
	return c
}

// assertTeardownState checks that a finished teardown has unregistered the consumer and closed its
// outputs, and that an unfinished one has done neither.
func assertTeardownState(t *testing.T, c *consumer, complete bool) {
	t.Helper()
	c.conn.mu.RLock()
	_, registered := c.conn.active[c]
	c.conn.mu.RUnlock()
	if registered == complete {
		t.Errorf("consumer registered = %v, want %v", registered, !complete)
	}
	if closed := messagesClosed(c); closed != complete {
		t.Errorf("Messages closed = %v, want %v", closed, complete)
	}
	select {
	case err, open := <-c.Errors():
		if open || !complete {
			t.Errorf("Errors = (%v, open=%v), want closed=%v", err, open, complete)
		}
	default:
		if complete {
			t.Error("Errors still open after successful teardown")
		}
	}
}

func messagesClosed(c *consumer) bool {
	select {
	case _, open := <-c.Messages():
		return !open
	default:
		return false
	}
}

// startTeardown runs a Stop or Release. One that reports success must have finished the teardown by
// then, or have waited for the call that did.
func startTeardown(t *testing.T, c *consumer, call func(context.Context) error, ctx context.Context) <-chan error {
	return async(func() error {
		err := call(ctx)
		if err == nil {
			assertTeardownState(t, c, true)
		}
		return err
	})
}

// holdLaneClose keeps every channel close of c from finishing until finish is called.
func holdLaneClose(t *testing.T, c *consumer) (finish func(), closes *atomic.Int32) {
	held := make(chan struct{})
	finish, closes = sync.OnceFunc(func() { close(held) }), new(atomic.Int32)
	t.Cleanup(finish)
	c.channelCloseHook = func(*lane) error { closes.Add(1); <-held; return nil }
	return finish, closes
}

// addLaneDuringDrain adds a lane once Drain has listed the lanes to cancel, because this lane has no
// AMQP channel to send a cancel on. Drain waits for the forwarder, whose exit adds the lane.
func addLaneDuringDrain(c *consumer) {
	c.forwarderExitHook = func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.lanes = []*lane{{owner: c, destination: "orders"}}
	}
	c.forward.Go(func() { c.emitMessages(&lane{owner: c, pending: make(chan laneDelivery)}) })
}

// errContext lets a test act at an Err check, the only point between two steps of a teardown.
type errContext struct {
	context.Context
	err func() error
}

func (c errContext) Err() error { return c.err() }

func isTransient(err, cause error) bool {
	kind, ok := driver.Classify(err)
	return ok && kind == driver.KindTransient && errors.Is(err, cause)
}

// The delivery is either parked on a full application buffer or held back by a paused lane. Stop must
// not wait for the application to make room, and the parked delivery must not count as outstanding.
func TestStopFreesABlockedForwarder(t *testing.T) {
	for _, paused := range []bool{false, true} {
		t.Run(map[bool]string{false: "full buffer", true: "paused lane"}[paused], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newTestConsumer(t)
				registered := 0
				if !paused {
					c.messages <- driver.InboundMessage{}
					c.settlers[&settler{owner: c}] = struct{}{}
					registered = 2
				}
				l := &lane{owner: c, destination: "orders", pending: make(chan laneDelivery, 1), paused: paused}
				l.pending <- laneDelivery{DeliveryTag: 1}
				c.forward.Go(func() { c.emitMessages(l) })
				synctest.Wait()
				if len(l.pending) != 0 || len(c.settlers) != registered {
					t.Fatalf("pending=%d settlers=%d before Stop, want 0 and %d", len(l.pending), len(c.settlers), registered)
				}
				err := c.Stop(t.Context())
				if paused {
					if err != nil {
						t.Fatalf("Stop() = %v", err)
					}
					assertTeardownState(t, c, true)
				} else if !errors.Is(err, driver.ErrResourcesOutstanding) || len(c.settlers) != 1 {
					t.Fatalf("Stop() = %v with %d outstanding, want ErrResourcesOutstanding for the delivered message only", err, len(c.settlers))
				}
			})
		})
	}
}

func TestDrainWaitsForItsForwarders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTestConsumer(t)
		exit := make(chan struct{})
		c.forwarderExitHook = func() { <-exit }
		c.messages <- driver.InboundMessage{}
		l := &lane{owner: c, pending: make(chan laneDelivery, 1)}
		l.pending <- laneDelivery{DeliveryTag: 1}
		c.forward.Go(func() { c.emitMessages(l) })
		synctest.Wait()
		if len(c.settlers) != 1 {
			t.Fatal("the forwarder is not blocked on the full buffer")
		}
		drain := async(func() error { return c.Drain(t.Context()) })
		synctest.Wait()
		early := len(drain)
		close(exit)
		if err := <-drain; err != nil || early != 0 {
			t.Fatalf("Drain() = %v, returned before its forwarder: %t", err, early != 0)
		}
	})
}

// Each case holds up one thing Release waits for. A Release that gave up must leave the consumer
// registered and Messages open: if it reported a release that never happened, the connection's Close
// would meet an outstanding consumer.
func TestReleaseIsBoundedAndCanBeRetried(t *testing.T) {
	for name, hold := range map[string]func(*testing.T, *consumer) (free func()){
		"readers":    func(_ *testing.T, c *consumer) func() { c.readers.Add(1); return c.readers.Done },
		"forwarders": func(_ *testing.T, c *consumer) func() { c.forward.Add(1); return c.forward.Done },
		"watchers":   func(_ *testing.T, c *consumer) func() { c.events.Add(1); return c.events.Done },
		"lane close": func(t *testing.T, c *consumer) func() {
			c.lanes = []*lane{{owner: c, destination: "orders"}}
			finish, _ := holdLaneClose(t, c)
			return finish
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newTestConsumer(t)
				free := hold(t, c)
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				err := c.Release(ctx)
				assertTeardownState(t, c, false)
				free()
				if !isTransient(err, context.DeadlineExceeded) || errors.Is(err, driver.ErrDrainTimeout) {
					t.Fatalf("Release() = %v, want a transient deadline error", err)
				}
				if err := c.Release(t.Context()); err != nil {
					t.Fatalf("retried Release() = %v", err)
				}
				assertTeardownState(t, c, true)
			})
		})
	}
}

// While one call tears the consumer down, every other call waits for it under its own context. One
// that reported success early would let the caller close a connection that still counts the consumer.
func TestStopAndReleaseWaitForTheTeardownInProgress(t *testing.T) {
	for _, owner := range []string{"stop", "release"} {
		t.Run("owned by "+owner, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newTestConsumer(t)
				finish, closes := holdLaneClose(t, c)
				call := c.Stop
				if owner == "stop" {
					addLaneDuringDrain(c)
				} else {
					call = c.Release
					c.lanes = []*lane{{owner: c, destination: "orders"}}
					// Release abandons this delivery, so a Stop that waits must not refuse because of it.
					c.settlers[&settler{owner: c}] = struct{}{}
				}
				calls := map[string]<-chan error{"owner": startTeardown(t, c, call, t.Context())}
				synctest.Wait()

				stopCtx, cancelStop := context.WithTimeout(t.Context(), time.Second)
				defer cancelStop()
				if err := c.Stop(stopCtx); !isTransient(err, context.DeadlineExceeded) || !errors.Is(err, driver.ErrDrainTimeout) {
					t.Fatalf("bounded Stop = %v, want a transient drain timeout", err)
				}
				releaseCtx, cancelRelease := context.WithTimeout(t.Context(), time.Second)
				defer cancelRelease()
				if err := c.Release(releaseCtx); !isTransient(err, context.DeadlineExceeded) {
					t.Fatalf("bounded Release = %v, want a transient deadline error", err)
				}

				calls["Stop"] = startTeardown(t, c, c.Stop, t.Context())
				calls["Release"] = startTeardown(t, c, c.Release, t.Context())
				synctest.Wait()
				for name, result := range calls {
					requirePending(t, name, result)
				}
				assertTeardownState(t, c, false)
				finish()
				for name, result := range calls {
					if err := <-result; err != nil {
						t.Errorf("%s = %v", name, err)
					}
				}
				if closes.Load() != 1 {
					t.Errorf("lane closes = %d, want 1", closes.Load())
				}
			})
		})
	}
}

// A Release that gave up left a lane close running and a watcher unjoined. Stop must wait for that
// same close and then for the watcher, each under its own deadline.
func TestStopTakesOverAFailedRelease(t *testing.T) {
	for _, last := range []string{"stop", "release"} {
		t.Run("finished by "+last, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newTestConsumer(t)
				c.lanes = []*lane{{owner: c, destination: "orders"}}
				c.settlers[&settler{owner: c}] = struct{}{}
				c.events.Add(1)
				watcherExits := sync.OnceFunc(c.events.Done)
				t.Cleanup(watcherExits)
				finishClose, closes := holdLaneClose(t, c)
				ctx, cancel := context.WithCancel(t.Context())
				release := startTeardown(t, c, c.Release, ctx)
				synctest.Wait()
				cancel()
				if err := <-release; !isTransient(err, context.Canceled) {
					t.Fatalf("Release = %v, want a transient cancellation", err)
				}
				assertTeardownState(t, c, false)
				if len(c.settlers) != 1 {
					t.Fatalf("outstanding = %d, want the unsettled delivery kept", len(c.settlers))
				}

				started := c.lanes[0].closeDone
				stopGivesUp := func(waitingFor string) {
					t.Helper()
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					err := c.Stop(ctx)
					var classified, nested *driver.Error
					if !isTransient(err, context.DeadlineExceeded) || !errors.Is(err, driver.ErrDrainTimeout) ||
						!errors.As(err, &classified) || classified.Op != "stop" || errors.As(classified.Err, &nested) {
						t.Fatalf("Stop waiting for the %s = %v, want one transient stop error for the drain timeout", waitingFor, err)
					}
					assertTeardownState(t, c, false)
					if started == nil || c.lanes[0].closeDone != started || closes.Load() != 1 {
						t.Fatalf("Stop waiting for the %s replaced or repeated the lane close", waitingFor)
					}
				}
				stopGivesUp("lane close")
				finishClose()
				synctest.Wait()
				stopGivesUp("watcher")
				watcherExits()

				calls := []func(context.Context) error{c.Stop, c.Release}
				if last == "release" {
					calls = []func(context.Context) error{c.Release, c.Stop}
				}
				for _, call := range calls {
					if err := <-startTeardown(t, c, call, t.Context()); err != nil || closes.Load() != 1 {
						t.Fatalf("last teardown = %v after %d lane closes, want one", err, closes.Load())
					}
				}
			})
		})
	}
}

// A Release claims the teardown after Stop has looked at the state and before Stop's drain, and then
// fails with one lane still open. That drain did nothing, so Stop must close the second lane itself,
// and its deadline must bound the wait for that lane's reader.
func TestStopTakesOverAReleaseThatOvertookItsDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTestConsumer(t)
		deliveries := make(chan amqp.Delivery)
		second := &lane{owner: c, destination: "second", deliveries: deliveries, generation: 1, pending: make(chan laneDelivery)}
		c.lanes = []*lane{{owner: c, destination: "first"}, second}
		finishFirst := make(chan struct{})
		var firstCloses, secondCloses atomic.Int32
		c.channelCloseHook = func(l *lane) error {
			if l == second {
				secondCloses.Add(1)
				return nil
			}
			firstCloses.Add(1)
			<-finishFirst
			return nil
		}
		c.readers.Go(func() { c.readDeliveries(second) })

		stopCtx, cancelStop := context.WithTimeout(t.Context(), time.Second)
		defer cancelStop()
		allowDrain := make(chan struct{})
		checks := 0
		stop := startTeardown(t, c, c.Stop, errContext{stopCtx, func() error {
			// The second check is the first thing Drain does.
			if checks++; checks == 2 {
				<-allowDrain
			}
			return stopCtx.Err()
		}})
		synctest.Wait()
		releaseCtx, cancelRelease := context.WithCancel(t.Context())
		release := startTeardown(t, c, c.Release, releaseCtx)
		synctest.Wait()
		close(allowDrain)
		synctest.Wait()
		cancelRelease()
		releaseErr := <-release
		closesByRelease := secondCloses.Load()
		close(finishFirst)
		stopErr := <-stop
		closesByStop := secondCloses.Load()
		assertTeardownState(t, c, false)
		close(deliveries)
		if !errors.Is(releaseErr, context.Canceled) || closesByRelease != 0 {
			t.Fatalf("Release = %v after %d closes of the second lane, want a cancellation and none", releaseErr, closesByRelease)
		}
		// The reader can only end once its lane closes, so Stop must close it before it waits.
		if !errors.Is(stopErr, driver.ErrDrainTimeout) || closesByStop != 1 {
			t.Fatalf("Stop with a reader still running = %v after %d closes of its lane, want %v after one", stopErr, closesByStop, driver.ErrDrainTimeout)
		}
		if err := c.Stop(t.Context()); err != nil {
			t.Fatalf("Stop retry = %v", err)
		}
		if firstCloses.Load() != 1 || secondCloses.Load() != 1 {
			t.Fatalf("lane closes = (%d, %d), want one each", firstCloses.Load(), secondCloses.Load())
		}
		assertTeardownState(t, c, true)
	})
}

// The deadline passes right after a successful drain. Giving up then would leave a drained consumer
// registered, so Stop still closes the lane and waits for that close without a bound.
func TestStopFinishesWhenItsDeadlinePassesAfterTheDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTestConsumer(t)
		addLaneDuringDrain(c)
		finishClose, closes := holdLaneClose(t, c)
		// The watcher ends only at the stop signal, which must come before Stop waits for it.
		c.events.Add(1)
		go c.watchClose(make(chan *amqp.Error))
		stop := startTeardown(t, c, c.Stop, errContext{t.Context(), func() error {
			select {
			case <-c.stoppedC:
				return context.DeadlineExceeded
			default:
				return nil
			}
		}})
		synctest.Wait()
		requirePending(t, "Stop", stop)
		if closes.Load() != 1 {
			t.Fatalf("lane closes = %d, want 1", closes.Load())
		}
		finishClose()
		if err := <-stop; err != nil {
			t.Fatalf("Stop() = %v, want nil", err)
		}
	})
}

func TestLockBeforeContextAcquiresLockReleasedDuringFinalSleep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		mu.Lock()
		// The lock is released inside the first 1ms sleep, and that sleep ends past the deadline.
		time.AfterFunc(250*time.Microsecond, mu.Unlock)
		clk := clock.NewReal()
		if locked, reached := lockBeforeContext(t.Context(), clk, &mu, clk.Now().Add(500*time.Microsecond)); !locked || reached {
			t.Fatalf("lockBeforeContext = (%t, %t), want (true, false)", locked, reached)
		}
	})
}

type noopAcknowledger struct{}

func (noopAcknowledger) Ack(uint64, bool) error        { return nil }
func (noopAcknowledger) Nack(uint64, bool, bool) error { return nil }
func (noopAcknowledger) Reject(uint64, bool) error     { return nil }

func TestConsumerAdmissionRefillsOnlyAfterSettlement(t *testing.T) {
	for _, tc := range []struct {
		name    string
		total   int
		windows []int
		want    int
	}{
		{"aggregate", 2, []int{2, 2}, 2},
		{"destination", 3, []int{1}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newTestConsumer(t)
				c.cfg.Prefetch = tc.total
				c.messages = make(chan driver.InboundMessage, 8)
				for _, window := range tc.windows {
					l := &lane{owner: c, pending: make(chan laneDelivery, 4), admissionLimit: window, admissionWake: make(chan struct{}, 1)}
					c.lanes = append(c.lanes, l)
					for tag := range uint64(4) {
						l.pending <- laneDelivery{DeliveryTag: tag + 1, Acknowledger: noopAcknowledger{}}
					}
				}
				for _, l := range c.lanes {
					c.forward.Go(func() { c.emitMessages(l) })
				}
				synctest.Wait()
				if len(c.messages) != tc.want {
					t.Fatalf("admitted %d deliveries, want %d", len(c.messages), tc.want)
				}
				held := make([]driver.InboundMessage, tc.want)
				for i := range held {
					held[i] = <-c.messages
				}
				if err := held[0].Settle.Ack(t.Context()); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if len(c.messages) != 1 {
					t.Fatalf("one ack admitted %d deliveries, want 1", len(c.messages))
				}
				refill := <-c.messages
				if err := held[0].Settle.Ack(t.Context()); !errors.Is(err, driver.ErrAlreadySettled) {
					t.Fatalf("duplicate Ack = %v, want ErrAlreadySettled", err)
				}
				c.stopSignals()
				c.forward.Wait()
				if err := refill.Settle.Ack(t.Context()); err != nil {
					t.Fatalf("settlement after stop: %v", err)
				}
			})
		})
	}
}

// With a window of 1, the held delivery stands for a handler past the broker's consumer timeout.
// The broker took it back, so it must not block the replacement's first delivery, and settling it
// late must not free a place it no longer holds.
func TestConsumerReattachReleasesCancelledAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTestConsumer(t)
		c.cfg.Prefetch = 1
		l := &lane{owner: c, pending: make(chan laneDelivery, 1), admissionLimit: 1, admissionWake: make(chan struct{}, 1), generation: 1}
		c.lanes = []*lane{l}
		c.forward.Go(func() { c.emitMessages(l) })
		deliver := func(generation uint64) driver.InboundMessage {
			l.pending <- laneDelivery{Acknowledger: noopAcknowledger{}, generation: generation}
			return <-c.Messages()
		}
		assertAdmitted := func(when string, want int) {
			t.Helper()
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.admitted != want || l.admitted != want {
				t.Fatalf("admitted %s = (%d, %d), want %d in both", when, c.admitted, l.admitted, want)
			}
		}

		held := deliver(1)
		c.attachReplacement(l, make(chan amqp.Delivery))
		fresh := deliver(2)
		stale := deliver(1)
		assertAdmitted("after the reattach", 1)
		for _, step := range []struct {
			name    string
			message driver.InboundMessage
			want    int
		}{{"held", held, 1}, {"stale", stale, 1}, {"fresh", fresh, 0}} {
			if err := step.message.Settle.Ack(t.Context()); err != nil {
				t.Fatalf("Ack of the %s delivery: %v", step.name, err)
			}
			assertAdmitted("after settling the "+step.name+" delivery", step.want)
		}
	})
}
