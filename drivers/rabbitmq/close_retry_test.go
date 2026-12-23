package rabbitmq

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

type closeBarrierConn struct {
	net.Conn
	entered, release, finished         chan struct{}
	enterOnce, releaseOnce, finishOnce sync.Once
}

func (c *closeBarrierConn) Close() error {
	c.enterOnce.Do(func() { close(c.entered) })
	<-c.release
	err := c.Conn.Close()
	c.finishOnce.Do(func() { close(c.finished) })
	return err
}

func (c *closeBarrierConn) unblock() { c.releaseOnce.Do(func() { close(c.release) }) }

func newCloseBarrierPeer(t *testing.T) (*conn, *channelOpenPeer, *closeBarrierConn) {
	t.Helper()
	b := &closeBarrierConn{entered: make(chan struct{}), release: make(chan struct{}), finished: make(chan struct{})}
	c, peer := newChannelOpenPeer(t, func(s net.Conn) net.Conn { b.Conn = s; return b })
	t.Cleanup(b.unblock)
	return c, peer, b
}

func waitCloseSignal(t *testing.T, sig <-chan struct{}) {
	t.Helper()
	timer := clock.NewReal().Timer(channelOpenTestLimit)
	defer timer.Stop()
	select {
	case <-sig:
	case <-timer.C:
		t.Fatal("close barrier did not complete")
	}
}

func closeWithin(t *testing.T, c *conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), channelOpenTestLimit)
	defer cancel()
	if err := c.Close(ctx); err != nil {
		t.Fatalf("Close after release: %v", err)
	}
}

type closeObservedCtx struct {
	context.Context
	doneObserved     chan struct{}
	deadlineObserved chan struct{}
	doneOnce         sync.Once
	deadlineOnce     sync.Once
}

func (c *closeObservedCtx) Done() <-chan struct{} {
	if c.doneObserved != nil {
		c.doneOnce.Do(func() { close(c.doneObserved) })
	}
	return c.Context.Done()
}

func (c *closeObservedCtx) Deadline() (time.Time, bool) {
	if c.deadlineObserved != nil {
		c.deadlineOnce.Do(func() { close(c.deadlineObserved) })
	}
	return c.Context.Deadline()
}

func TestCloseRetryJoinsCancelledAttempt(t *testing.T) {
	c, peer := newChannelOpenPeer(t)
	peer.ignoreClose.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- c.Close(ctx) }()
	peer.next(t, 10, 50)
	cancel()
	assertChannelOpenTransient(t, channelOpenOutcome(t, result), context.Canceled)
	retryCtx, cancelRetry := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancelRetry()
	assertChannelOpenTransient(t, c.Close(retryCtx), context.DeadlineExceeded)
	if err := peer.reply(0, 10, 51, nil); err != nil {
		t.Fatal(err)
	}
	closeWithin(t, c)
	waitCloseSignal(t, peer.done)
}

func TestConcurrentCloseJoinsRunningAttempt(t *testing.T) {
	t.Run("joiner_deadline", func(t *testing.T) {
		c, peer := newChannelOpenPeer(t)
		peer.ignoreClose.Store(true)
		result := make(chan error, 1)
		go func() { result <- c.Close(context.Background()) }()
		peer.next(t, 10, 50)
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		assertChannelOpenTransient(t, c.Close(ctx), context.DeadlineExceeded)
		if err := peer.reply(0, 10, 51, nil); err != nil {
			t.Fatal(err)
		}
		if err := channelOpenOutcome(t, result); err != nil {
			t.Fatalf("initiating Close: %v", err)
		}
		closeWithin(t, c)
		waitCloseSignal(t, peer.done)
	})
	t.Run("initiator_deadline", func(t *testing.T) {
		c, peer, barrier := newCloseBarrierPeer(t)
		peer.ignoreClose.Store(true)
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		result := make(chan error, 1)
		go func() { result <- c.Close(ctx) }()
		peer.next(t, 10, 50)
		joinCtx, cancelJoin := context.WithTimeout(context.Background(), channelOpenTestLimit)
		defer cancelJoin()
		obs := &closeObservedCtx{Context: joinCtx, doneObserved: make(chan struct{})}
		joined := make(chan error, 1)
		go func() { joined <- c.Close(obs) }()
		// Close asks for Done only after it has joined the running attempt, so from here on the
		// second caller is known to be waiting.
		waitCloseSignal(t, obs.doneObserved)
		waitCloseSignal(t, barrier.entered)
		assertChannelOpenTransient(t, channelOpenOutcome(t, result), context.DeadlineExceeded)
		select {
		case err := <-joined:
			t.Fatalf("joiner escaped blocked transport Close: %v", err)
		default:
		}
		barrier.unblock()
		if err := channelOpenOutcome(t, joined); err != nil {
			t.Fatalf("joiner inherited initiating Close timeout: %v", err)
		}
		waitCloseSignal(t, barrier.finished)
		waitCloseSignal(t, peer.done)
	})
}

func TestCloseDeadlineCancellationKeepsAttemptOwned(t *testing.T) {
	c, peer, barrier := newCloseBarrierPeer(t)
	ctx, cancel := context.WithTimeout(context.Background(), channelOpenTestLimit)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- c.Close(ctx) }()
	peer.next(t, 10, 50)
	waitCloseSignal(t, barrier.entered)
	cancel()
	assertChannelOpenTransient(t, channelOpenOutcome(t, result), context.Canceled)
	retryCtx, cancelRetry := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancelRetry()
	assertChannelOpenTransient(t, c.Close(retryCtx), context.DeadlineExceeded)
	barrier.unblock()
	closeWithin(t, c)
	waitCloseSignal(t, barrier.finished)
	waitCloseSignal(t, peer.done)
}

func TestCloseJoinsTransportShutdownBeforeDetachedWork(t *testing.T) {
	c, peer, barrier := newCloseBarrierPeer(t)
	release, finished := make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	c.startChannelCloseWithFinish(func() error { <-release; return nil }, func(error) { close(finished) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- c.Close(ctx) }()
	peer.next(t, 10, 50)
	waitCloseSignal(t, barrier.entered)
	cancel()
	assertChannelOpenTransient(t, channelOpenOutcome(t, result), context.Canceled)
	once.Do(func() { close(release) })
	// The detached work is done, but a retry must still wait for the transport to close.
	waitCloseSignal(t, finished)
	retryCtx, cancelRetry := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancelRetry()
	go func() { result <- c.Close(retryCtx) }()
	assertChannelOpenTransient(t, channelOpenOutcome(t, result), context.DeadlineExceeded)
	barrier.unblock()
	closeWithin(t, c)
	waitCloseSignal(t, barrier.finished)
	waitCloseSignal(t, peer.done)
}

func TestCloseFaultRetryPreservesAdmission(t *testing.T) {
	for _, name := range []string{"no_deadline", "deadline"} {
		t.Run(name, func(t *testing.T) {
			c, peer := newChannelOpenPeer(t)
			c.closeFault.Store(true)
			ctx := context.Background()
			cancel := func() {}
			if name == "deadline" {
				ctx, cancel = context.WithTimeout(ctx, channelOpenTestLimit)
			}
			defer cancel()
			obs := &closeObservedCtx{Context: ctx, deadlineObserved: make(chan struct{})}
			result := make(chan error, 1)
			go func() { result <- c.Close(obs) }()
			waitCloseSignal(t, obs.deadlineObserved)
			if name == "deadline" {
				joinCtx, cancelJoin := context.WithTimeout(context.Background(), 20*time.Millisecond)
				defer cancelJoin()
				assertChannelOpenTransient(t, c.Close(joinCtx), context.DeadlineExceeded)
				cancel()
				assertChannelOpenTransient(t, channelOpenOutcome(t, result), context.Canceled)
			} else {
				err := channelOpenOutcome(t, result)
				if kind, ok := driver.Classify(err); err == nil || !ok || kind != driver.KindTransient {
					t.Fatalf("injected Close = %v, want classified transient", err)
				}
			}
			if _, err := c.Producer(context.Background(), driver.ProducerConfig{}); err == nil {
				t.Fatal("Producer admitted after failed teardown")
			}
			closeWithin(t, c)
			peer.next(t, 10, 50)
			waitCloseSignal(t, peer.done)
		})
	}
}
