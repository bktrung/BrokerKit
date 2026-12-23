package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func newForwarderTestConsumer() *consumer {
	return &consumer{
		conn: &conn{}, clock: clock.NewReal(),
		messages: make(chan driver.InboundMessage, 1), errors: newErrorBuffer(),
		stoppedC: make(chan struct{}), forwarderStopC: make(chan struct{}),
		settlers: make(map[*settler]struct{}),
	}
}

func waitForwarderState(t *testing.T, what string, ready func() bool) {
	t.Helper()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for !ready() {
		select {
		case <-deadline.C:
			t.Fatalf("timed out waiting for %s", what)
		default:
			time.Sleep(time.Millisecond)
		}
	}
}

func waitForwarderDone(t *testing.T, c *consumer) {
	t.Helper()
	done := make(chan struct{})
	go func() { c.forward.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("forwarder did not stop")
	}
}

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
	case _, ok := <-c.Errors():
		if ok || !complete {
			t.Errorf("Errors open=%v, want closed=%v", ok, complete)
		}
	default:
		if complete {
			t.Error("Errors still open after successful teardown")
		}
	}
}

func teardownResult(t *testing.T, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(time.Second):
		t.Fatal("teardown call did not return")
		return nil
	}
}

func startTeardownCall(t *testing.T, c *consumer, calls *sync.WaitGroup, call func() error) <-chan error {
	result := make(chan error, 1)
	calls.Go(func() {
		err := call()
		if err == nil {
			assertTeardownState(t, c, true)
		}
		result <- err
	})
	return result
}

func joinTeardownFixture(t *testing.T, c *consumer, calls *sync.WaitGroup) {
	t.Helper()
	done := make(chan error, 1)
	go func() { calls.Wait(); c.conn.detachWatch.Wait(); done <- nil }()
	_ = teardownResult(t, done)
}

func awaitTeardownSignal(t *testing.T, sig <-chan struct{}, result <-chan error, what string) {
	t.Helper()
	select {
	case <-sig:
	case err := <-result:
		t.Fatalf("%s: teardown returned %v before signal", what, err)
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func awaitTeardownWait(t *testing.T, ctx *teardownWaitContext, result <-chan error) {
	t.Helper()
	awaitTeardownSignal(t, ctx.arrived, result, "context-aware wait")
}

// requireTeardownPending needs no wait: its caller has already seen the call reach the wait that
// only the end of the teardown attempt can end.
func requireTeardownPending(t *testing.T, name string, result <-chan error) {
	t.Helper()
	select {
	case err := <-result:
		t.Fatalf("%s returned %v while teardown incomplete", name, err)
	default:
	}
}

// teardownWaitContext closes arrived when a teardown call first asks for Done, which is where it
// starts to wait, and expires only when the test says so. postDrainForConsumer makes it expire at
// the first Err check after that consumer's drain has closed stoppedC. holdBeforeDrain stops the
// call at its second Err check, after Stop has looked at the state and before Drain takes mu.
type teardownWaitContext struct {
	context.Context
	arrived, expired     chan struct{}
	once, expireOnce     sync.Once
	postDrainForConsumer *consumer
	holdBeforeDrain      bool
	checks               atomic.Int32
	beforeDrain          chan struct{}
	allowDrain           chan struct{}
}

func newTeardownWaitContext() *teardownWaitContext {
	return &teardownWaitContext{Context: context.Background(), arrived: make(chan struct{}), expired: make(chan struct{})}
}

func (ctx *teardownWaitContext) expire() { ctx.expireOnce.Do(func() { close(ctx.expired) }) }

func (ctx *teardownWaitContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.arrived) })
	return ctx.expired
}

func (ctx *teardownWaitContext) Err() error {
	if ctx.postDrainForConsumer != nil {
		select {
		case <-ctx.postDrainForConsumer.stoppedC:
			ctx.expire()
		default:
		}
	}
	if ctx.holdBeforeDrain && ctx.checks.Add(1) == 2 {
		close(ctx.beforeDrain)
		<-ctx.allowDrain
	}
	select {
	case <-ctx.expired:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

type admissionAcknowledger struct{}

func (admissionAcknowledger) Ack(uint64, bool) error        { return nil }
func (admissionAcknowledger) Nack(uint64, bool, bool) error { return nil }
func (admissionAcknowledger) Reject(uint64, bool) error     { return nil }

func TestConsumerStopReleasesParkedForwarder(t *testing.T) {
	c := newForwarderTestConsumer()
	c.messages <- driver.InboundMessage{}
	c.settlers[&settler{owner: c}] = struct{}{}
	l := &lane{owner: c, destination: "stop-forwarder", pending: make(chan laneDelivery, 1)}
	l.pending <- laneDelivery{DeliveryTag: 1, Body: []byte("parked")}
	c.forward.Go(func() { c.emitMessages(l) })
	waitForwarderState(t, "parked delivery", func() bool { c.mu.Lock(); defer c.mu.Unlock(); return len(c.settlers) == 2 })

	result := make(chan error, 1)
	go func() { result <- c.Stop(context.Background()) }()
	select {
	case err := <-result:
		if !errors.Is(err, driver.ErrResourcesOutstanding) {
			t.Fatalf("Stop() = %v, want ErrResourcesOutstanding", err)
		}
		c.mu.Lock()
		got := len(c.settlers)
		c.mu.Unlock()
		if got != 1 {
			t.Fatalf("outstanding = %d, want 1", got)
		}
	case <-time.After(100 * time.Millisecond):
		c.stopSignals()
		<-result
		t.Fatal("Stop() blocked waiting for parked forwarder")
	}
}

func TestConsumerStoppedAndPausedForwarders(t *testing.T) {
	t.Run("stopped releases settler", func(t *testing.T) {
		c := newForwarderTestConsumer()
		c.messages <- driver.InboundMessage{}
		l := &lane{owner: c, destination: "stopped-forwarder", pending: make(chan laneDelivery, 1)}
		l.pending <- laneDelivery{DeliveryTag: 2, Body: []byte("stopped")}
		c.forward.Go(func() { c.emitMessages(l) })
		waitForwarderState(t, "settler registration", func() bool { c.mu.Lock(); defer c.mu.Unlock(); return len(c.settlers) == 1 })
		c.stopSignals()
		waitForwarderDone(t, c)
		c.mu.Lock()
		out := len(c.settlers)
		c.mu.Unlock()
		if out != 0 {
			t.Fatalf("outstanding = %d, want 0", out)
		}
	})
	t.Run("paused decrements emission", func(t *testing.T) {
		c := newForwarderTestConsumer()
		l := &lane{owner: c, destination: "paused-forwarder", pending: make(chan laneDelivery, 1), paused: true}
		l.pending <- laneDelivery{DeliveryTag: 3, Body: []byte("paused")}
		c.forward.Go(func() { c.emitMessages(l) })
		waitForwarderState(t, "dequeue", func() bool { return len(l.pending) == 0 })
		c.stopSignals()
		waitForwarderDone(t, c)
		c.mu.Lock()
		out := len(c.settlers)
		c.mu.Unlock()
		if out != 0 || len(c.messages) != 0 {
			t.Fatalf("outstanding=%d buffered=%d", out, len(c.messages))
		}
	})
}

// The consumer stays registered until the first Release ends. A second one that reported success
// early would let the caller close a connection that still refuses to close.
func TestSecondReleaseWaitsForTheReleaseInProgress(t *testing.T) {
	c := newForwarderTestConsumer()
	c.forward.Add(1)
	first := make(chan error, 1)
	go func() { first <- c.Release(context.Background()) }()
	waitForwarderState(t, "first Release", func() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.state >= teardownStopped })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := c.Release(ctx); err == nil {
		t.Fatal("second Release() = nil while first active")
	}
	c.forward.Done()
	if err := <-first; err != nil {
		t.Fatalf("first Release() = %v", err)
	}
	if err := c.Release(context.Background()); err != nil {
		t.Fatalf("final Release() = %v", err)
	}
}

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
			c := newForwarderTestConsumer()
			c.cfg.Prefetch = tc.total
			c.messages = make(chan driver.InboundMessage, 8)
			c.byName = make(map[string]*lane)
			for i, w := range tc.windows {
				dest := string(rune('a' + i))
				l := &lane{owner: c, destination: dest, pending: make(chan laneDelivery, 4), admissionLimit: w, admissionWake: make(chan struct{}, 1)}
				c.lanes = append(c.lanes, l)
				c.byName[dest] = l
				for tag := range 4 {
					l.pending <- laneDelivery{DeliveryTag: uint64(tag + 1), Acknowledger: admissionAcknowledger{}}
				}
			}
			t.Cleanup(func() { c.stopSignals(); waitForwarderDone(t, c) })
			for _, l := range c.lanes {
				c.forward.Go(func() { c.emitMessages(l) })
			}
			read := func() driver.InboundMessage {
				select {
				case msg := <-c.Messages():
					return msg
				case <-time.After(time.Second):
					t.Fatal("admission did not progress")
					return driver.InboundMessage{}
				}
			}
			assertFull := func() {
				select {
				case msg := <-c.Messages():
					t.Fatalf("admission exceeded cap: %q", msg.Destination)
				case <-time.After(10 * time.Millisecond):
				}
			}
			held := make([]driver.InboundMessage, tc.want)
			for i := range held {
				held[i] = read()
			}
			assertFull()
			if err := held[0].Settle.Ack(context.Background()); err != nil {
				t.Fatal(err)
			}
			refill := read()
			assertFull()
			if err := held[0].Settle.Ack(context.Background()); !errors.Is(err, driver.ErrAlreadySettled) {
				t.Fatalf("duplicate Ack = %v", err)
			}
			c.stopSignals()
			waitForwarderDone(t, c)
			if err := refill.Settle.Ack(context.Background()); err != nil {
				t.Fatalf("settlement after stop: %v", err)
			}
		})
	}
}

// With a window of 1, the held delivery stands for a handler past the broker's consumer timeout.
// The broker took it back, so it must not block the replacement's first delivery, and settling it
// late must not free a place it no longer holds.
func TestConsumerReattachReleasesCancelledAdmission(t *testing.T) {
	c := newForwarderTestConsumer()
	c.cfg.Prefetch = 1
	c.messages = make(chan driver.InboundMessage, 8)
	l := &lane{owner: c, destination: "cancelled", pending: make(chan laneDelivery, 4), admissionLimit: 1, admissionWake: make(chan struct{}, 1), generation: 1}
	c.lanes = []*lane{l}
	c.byName = map[string]*lane{l.destination: l}
	t.Cleanup(func() { c.stopSignals(); waitForwarderDone(t, c) })
	c.forward.Go(func() { c.emitMessages(l) })
	push := func(tag, gen uint64) {
		l.pending <- laneDelivery{DeliveryTag: tag, Acknowledger: admissionAcknowledger{}, generation: gen}
	}
	read := func(what string) driver.InboundMessage {
		select {
		case msg := <-c.Messages():
			return msg
		case <-time.After(time.Second):
			t.Fatalf("%s not admitted", what)
			return driver.InboundMessage{}
		}
	}
	counts := func() (int, int) { c.mu.Lock(); defer c.mu.Unlock(); return c.admitted, l.admitted }

	push(1, 1)
	held := read("first")
	c.attachReplacement(l, make(chan amqp.Delivery))
	push(2, 2)
	fresh := read("replacement")
	push(3, 1)
	stale := read("stale")
	if total, lc := counts(); total != 1 || lc != 1 {
		t.Fatalf("admitted = (%d, %d), want (1, 1)", total, lc)
	}
	for _, msg := range []driver.InboundMessage{held, stale} {
		if err := msg.Settle.Ack(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if total, lc := counts(); total != 1 || lc != 1 {
		t.Fatalf("admitted after stale settle = (%d, %d), want (1, 1)", total, lc)
	}
	if err := fresh.Settle.Ack(context.Background()); err != nil {
		t.Fatal(err)
	}
	if total, lc := counts(); total != 0 || lc != 0 {
		t.Fatalf("admitted after all settled = (%d, %d), want (0, 0)", total, lc)
	}
}

// blockedStopFixture leaves a Stop holding the teardown inside closeLanesWithContext. The lane is
// added after Drain has copied the empty lane list, so Drain sends no Cancel. The lane's channelMu
// is held and the clock is frozen, so the lock wait never reaches its forced close.
func blockedStopFixture(t *testing.T) (*consumer, <-chan error, *sync.WaitGroup, func(), *atomic.Int32) {
	t.Helper()
	c := newForwarderTestConsumer()
	c.conn.active = map[*consumer]struct{}{c: {}}
	fake := clock.NewFake(time.Unix(0, 0))
	c.clock = fake
	l := &lane{owner: c, destination: "shared-stop"}
	l.channelMu.Lock()
	var unlockOnce, forwardOnce sync.Once
	var starts atomic.Int32
	c.channelCloseHook = func(*lane) error { starts.Add(1); return nil }
	var calls sync.WaitGroup
	c.forward.Add(1)
	unblock := func() {
		forwardOnce.Do(c.forward.Done)
		unlockOnce.Do(func() { l.channelMu.Unlock(); fake.Advance(closeLockWait) })
	}
	t.Cleanup(func() { unblock(); joinTeardownFixture(t, c, &calls) })
	first := startTeardownCall(t, c, &calls, func() error { return c.Stop(context.Background()) })
	waitForwarderState(t, "Stop Drain snapshot", func() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.state == teardownDraining })
	c.mu.Lock()
	c.lanes = []*lane{l}
	c.mu.Unlock()
	forwardOnce.Do(c.forward.Done)
	waitForwarderState(t, "Stop RPC lock wait", func() bool { return fake.NumWaiters() > 0 })
	assertTeardownState(t, c, false)
	return c, first, &calls, unblock, &starts
}

func blockedReleaseFixture(t *testing.T) (*consumer, <-chan error, *sync.WaitGroup, context.CancelFunc, func(), *atomic.Int32) {
	t.Helper()
	c := newForwarderTestConsumer()
	c.clock = clock.NewFake(time.Unix(0, 0))
	c.conn.active = map[*consumer]struct{}{c: {}}
	c.settlers[&settler{owner: c}] = struct{}{}
	c.lanes = []*lane{{owner: c, destination: "release-first"}}
	started, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var starts atomic.Int32
	c.channelCloseHook = func(*lane) error {
		if starts.Add(1) == 1 {
			close(started)
		}
		<-resume
		return nil
	}
	unblock := func() { once.Do(func() { close(resume) }) }
	ctx, cancel := context.WithCancel(context.Background())
	var calls sync.WaitGroup
	t.Cleanup(func() { cancel(); unblock(); joinTeardownFixture(t, c, &calls) })
	first := startTeardownCall(t, c, &calls, func() error { return c.Release(ctx) })
	awaitTeardownSignal(t, started, first, "Release broker close")
	assertTeardownState(t, c, false)
	return c, first, &calls, cancel, unblock, &starts
}

func TestConsumerStopFinishesAfterSuccessfulDrainDeadline(t *testing.T) {
	c := newForwarderTestConsumer()
	c.conn.active = map[*consumer]struct{}{c: {}}
	ctx := newTeardownWaitContext()
	ctx.postDrainForConsumer = c
	if err := c.Stop(ctx); err != nil {
		t.Errorf("Stop() = %v, want nil", err)
	}
	assertTeardownState(t, c, true)
}

func TestConsumerStopWaitsForSharedTeardown(t *testing.T) {
	c, first, calls, unblock, starts := blockedStopFixture(t)
	sCtx, rCtx := newTeardownWaitContext(), newTeardownWaitContext()
	second := startTeardownCall(t, c, calls, func() error { return c.Stop(sCtx) })
	release := startTeardownCall(t, c, calls, func() error { return c.Release(rCtx) })
	awaitTeardownWait(t, sCtx, second)
	awaitTeardownWait(t, rCtx, release)
	requireTeardownPending(t, "first", first)
	requireTeardownPending(t, "second", second)
	requireTeardownPending(t, "release", release)
	unblock()
	for _, res := range []<-chan error{first, second, release} {
		if err := teardownResult(t, res); err != nil {
			t.Errorf("teardown = %v", err)
		}
	}
	assertTeardownState(t, c, true)
	if starts.Load() != 1 {
		t.Errorf("lane close starts = %d, want 1", starts.Load())
	}
}

func TestSecondStopBoundsItsWaitForTeardown(t *testing.T) {
	c, first, calls, unblock, starts := blockedStopFixture(t)
	ctx := newTeardownWaitContext()
	second := startTeardownCall(t, c, calls, func() error { return c.Stop(ctx) })
	awaitTeardownWait(t, ctx, second)
	ctx.expire()
	err := teardownResult(t, second)
	if kind, ok := driver.Classify(err); !errors.Is(err, driver.ErrDrainTimeout) || !errors.Is(err, context.DeadlineExceeded) || !ok || kind != driver.KindTransient {
		t.Fatalf("second Stop = %v", err)
	}
	requireTeardownPending(t, "first", first)
	unblock()
	if err := teardownResult(t, first); err != nil || starts.Load() != 1 {
		t.Fatalf("first Stop = %v starts=%d", err, starts.Load())
	}
	assertTeardownState(t, c, true)
}

func TestStopWaitsForReleaseTeardown(t *testing.T) {
	c, release, calls, _, unblock, starts := blockedReleaseFixture(t)
	ctx := newTeardownWaitContext()
	stop := startTeardownCall(t, c, calls, func() error { return c.Stop(ctx) })
	awaitTeardownWait(t, ctx, stop)
	requireTeardownPending(t, "Stop", stop)
	unblock()
	if err := teardownResult(t, release); err != nil {
		t.Errorf("Release = %v", err)
	}
	if err := teardownResult(t, stop); err != nil || starts.Load() != 1 {
		t.Errorf("Stop = %v starts=%d", err, starts.Load())
	}
	assertTeardownState(t, c, true)
}

func TestConsumerStopBoundsFailedReleaseTakeover(t *testing.T) {
	for _, retry := range []string{"stop", "release"} {
		t.Run(retry, func(t *testing.T) {
			c := newForwarderTestConsumer()
			c.clock = clock.NewFake(time.Unix(0, 0))
			c.conn.active = map[*consumer]struct{}{c: {}}
			l := &lane{owner: c, destination: "retained-close"}
			c.lanes = []*lane{l}
			started, allowClose := make(chan struct{}), make(chan struct{})
			var starts atomic.Int32
			var closeOnce sync.Once
			unblock := func() { closeOnce.Do(func() { close(allowClose) }) }
			c.channelCloseHook = func(*lane) error { starts.Add(1); close(started); <-allowClose; return nil }
			releaseCtx, cancel := context.WithCancel(context.Background())
			var calls sync.WaitGroup
			t.Cleanup(func() { cancel(); unblock(); joinTeardownFixture(t, c, &calls) })
			release := startTeardownCall(t, c, &calls, func() error { return c.Release(releaseCtx) })
			awaitTeardownSignal(t, started, release, "Release lane close")
			cancel()
			if err := teardownResult(t, release); !errors.Is(err, context.Canceled) {
				t.Fatalf("Release = %v", err)
			}
			retained := l.closeDone
			if retained == nil {
				t.Fatal("failed Release did not retain lane close")
			}
			ctx := newTeardownWaitContext()
			stop := startTeardownCall(t, c, &calls, func() error { return c.Stop(ctx) })
			awaitTeardownWait(t, ctx, stop)
			ctx.expire()
			err := teardownResult(t, stop)
			var classified, nested *driver.Error
			if !errors.Is(err, driver.ErrDrainTimeout) || !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &classified) || classified.Op != "stop" || classified.K != driver.KindTransient || errors.As(classified.Err, &nested) {
				t.Fatalf("Stop = %v", err)
			}
			assertTeardownState(t, c, false)
			same := l.closeDone == retained
			if !same || starts.Load() != 1 {
				t.Fatal("takeover replaced or restarted retained lane close")
			}
			unblock()
			fn := func() error { return c.Stop(context.Background()) }
			if retry == "release" {
				fn = func() error { return c.Release(context.Background()) }
			}
			if err := teardownResult(t, startTeardownCall(t, c, &calls, fn)); err != nil || starts.Load() != 1 {
				t.Fatalf("retry %s = %v starts=%d", retry, err, starts.Load())
			}
			assertTeardownState(t, c, true)
		})
	}
}

// TestConsumerStopTakeoverHonorsItsDeadline has a Release claim the teardown before Stop's drain and
// then fail. Stop's drain did nothing, so Stop must still join the readers, and its deadline must
// bound both that join and the closes.
func TestConsumerStopTakeoverHonorsItsDeadline(t *testing.T) {
	for _, closeStuck := range []bool{false, true} {
		t.Run(fmt.Sprintf("closeStuck=%t", closeStuck), func(t *testing.T) { testStopTakeoverDeadline(t, closeStuck) })
	}
}

func testStopTakeoverDeadline(t *testing.T, closeStuck bool) {
	t.Helper()
	c := newForwarderTestConsumer()
	c.clock = clock.NewFake(time.Unix(0, 0))
	c.conn.active = map[*consumer]struct{}{c: {}}
	deliveries := make(chan amqp.Delivery)
	first := &lane{owner: c, destination: "first-close"}
	second := &lane{owner: c, destination: "reader-left-open", deliveries: deliveries, generation: 1, pending: make(chan laneDelivery)}
	c.lanes = []*lane{first, second}
	firstStarted, secondStarted, allowFirst, allowSecond := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	var firstStarts, secondStarts atomic.Int32
	var firstOnce, secondOnce, deliveriesOnce, drainOnce sync.Once
	unblockFirst := func() { firstOnce.Do(func() { close(allowFirst) }) }
	unblockSecond := func() { secondOnce.Do(func() { close(allowSecond) }) }
	closeDeliveries := func() { deliveriesOnce.Do(func() { close(deliveries) }) }
	c.channelCloseHook = func(l *lane) error {
		if l == first {
			firstStarts.Add(1)
			close(firstStarted)
			<-allowFirst
		} else {
			secondStarts.Add(1)
			close(secondStarted)
			if closeStuck {
				<-allowSecond
			}
		}
		return nil
	}
	ctx := newTeardownWaitContext()
	ctx.holdBeforeDrain = true
	ctx.beforeDrain, ctx.allowDrain = make(chan struct{}), make(chan struct{})
	allowDrain := func() { drainOnce.Do(func() { close(ctx.allowDrain) }) }
	releaseCtx, cancel := context.WithCancel(context.Background())
	var calls sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		allowDrain()
		unblockFirst()
		unblockSecond()
		closeDeliveries()
		joinTeardownFixture(t, c, &calls)
		c.readers.Wait()
	})
	c.readers.Go(func() { c.readDeliveries(second) })
	stop := startTeardownCall(t, c, &calls, func() error { return c.Stop(ctx) })
	awaitTeardownSignal(t, ctx.beforeDrain, stop, "Stop before Drain")
	release := startTeardownCall(t, c, &calls, func() error { return c.Release(releaseCtx) })
	awaitTeardownSignal(t, firstStarted, release, "Release first close")
	allowDrain()
	awaitTeardownWait(t, ctx, stop)
	cancel()
	if err := teardownResult(t, release); !errors.Is(err, context.Canceled) || secondStarts.Load() != 0 {
		t.Fatalf("Release = %v secondStarts=%d", err, secondStarts.Load())
	}
	unblockFirst()
	awaitTeardownSignal(t, secondStarted, stop, "Stop remaining close")
	if !closeStuck {
		<-second.closeDone
	}
	ctx.expire()
	if err := teardownResult(t, stop); !errors.Is(err, driver.ErrDrainTimeout) {
		t.Fatalf("Stop with a reader still running = %v, want %v", err, driver.ErrDrainTimeout)
	}
	assertTeardownState(t, c, false)
	unblockSecond()
	closeDeliveries()
	if err := c.Stop(context.Background()); err != nil {
		t.Fatalf("Stop retry = %v", err)
	}
	if firstStarts.Load() != 1 || secondStarts.Load() != 1 {
		t.Fatalf("lane closes = (%d,%d), want one each", firstStarts.Load(), secondStarts.Load())
	}
	assertTeardownState(t, c, true)
}

func TestConsumerStopKeepsSuccessfulDrainCloseUnbounded(t *testing.T) {
	c := newForwarderTestConsumer()
	c.clock = clock.NewFake(time.Unix(0, 0))
	c.conn.active = map[*consumer]struct{}{c: {}}
	exiting, allowExit, started, allowClose := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	var exitOnce, closeOnce sync.Once
	unblockExit := func() { exitOnce.Do(func() { close(allowExit) }) }
	unblockClose := func() { closeOnce.Do(func() { close(allowClose) }) }
	c.forwarderExitHook = func() { close(exiting); <-allowExit }
	c.channelCloseHook = func(*lane) error { close(started); <-allowClose; return nil }
	ctx := newTeardownWaitContext()
	ctx.postDrainForConsumer = c
	var calls sync.WaitGroup
	t.Cleanup(func() { unblockExit(); unblockClose(); joinTeardownFixture(t, c, &calls); c.forward.Wait() })
	c.forward.Go(func() { c.emitMessages(&lane{owner: c, pending: make(chan laneDelivery)}) })
	stop := startTeardownCall(t, c, &calls, func() error { return c.Stop(ctx) })
	awaitTeardownSignal(t, exiting, stop, "Drain stopping forwarder")
	// Drain has already copied its lanes, so this one gets no Cancel, only the final close.
	c.mu.Lock()
	c.lanes = []*lane{{owner: c, destination: "post-drain-close"}}
	c.mu.Unlock()
	unblockExit()
	awaitTeardownSignal(t, started, stop, "final close")
	select {
	case <-ctx.expired:
	default:
		t.Fatal("final lane close started before post-drain deadline")
	}
	unblockClose()
	if err := teardownResult(t, stop); err != nil {
		t.Fatalf("Stop = %v", err)
	}
	assertTeardownState(t, c, true)
}
