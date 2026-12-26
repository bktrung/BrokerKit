package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

// expires is a deadline that the test expects to pass.
const expires = 40 * time.Millisecond

// channelOpenPeer completes the client's handshake but answers channel.open only when a test does
// so. It answers and records channel closes, so a test can see that a late channel was really
// closed.
type channelOpenPeer struct {
	socket      net.Conn
	writeMu     sync.Mutex
	frames      chan amqpFrame
	done        chan struct{}
	ignoreClose atomic.Bool
}

func newChannelOpenPeer(t *testing.T, wrap ...func(net.Conn) net.Conn) (*conn, *channelOpenPeer) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	peer := &channelOpenPeer{frames: make(chan amqpFrame, 32), done: make(chan struct{})}
	accepted := make(chan error, 1)
	go func() {
		sock, acceptErr := ln.Accept()
		if acceptErr != nil {
			accepted <- acceptErr
			close(peer.done)
			return
		}
		peer.socket = sock
		accepted <- nil
		defer close(peer.done)
		if readConnectionOpen(sock) != nil || peer.reply(0, 10, 41, []byte{0}) != nil {
			_ = sock.Close()
			return
		}
		for {
			frame, err := readAMQPFrame(sock)
			if err != nil {
				return
			}
			peer.frames <- frame
			switch {
			case frame.class == 20 && frame.method == 40:
				if peer.reply(frame.channel, 20, 41, nil) != nil {
					return
				}
			case frame.class == 10 && frame.method == 50 && !peer.ignoreClose.Load():
				if peer.reply(0, 10, 51, nil) != nil {
					return
				}
			case frame.class == 85 && frame.method == 10:
				if peer.reply(frame.channel, 85, 11, nil) != nil {
					return
				}
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), giveUp)
	defer cancel()
	// heartbeat=0 must be in the URI: a zero in Config selects the client's default. With heartbeats
	// on, the last handshake frame can queue a read-deadline reset that lands after CloseDeadline has
	// set its own bound and replaces it with a longer one.
	raw, dialErr := amqp.DialConfig("amqp://guest:guest@"+ln.Addr().String()+"/?heartbeat=0", amqp.Config{
		Dial: func(network, address string) (net.Conn, error) {
			sock, err := (&net.Dialer{}).DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			if dl, ok := ctx.Deadline(); ok {
				if err := sock.SetDeadline(dl); err != nil {
					_ = sock.Close()
					return nil, err
				}
			}
			if len(wrap) != 0 {
				return wrap[0](sock), nil
			}
			return sock, nil
		},
	})
	_ = ln.Close()
	acceptErr := <-accepted
	t.Cleanup(func() {
		if acceptErr == nil {
			_ = peer.socket.Close()
		}
		await(t, peer.done, "the AMQP peer to exit")
		if raw != nil {
			_ = raw.CloseDeadline(time.Now().Add(giveUp))
		}
	})
	if dialErr != nil {
		t.Fatalf("dial channel-open peer: %v", dialErr)
	}
	if acceptErr != nil {
		t.Fatal(acceptErr)
	}
	return &conn{
		amqp: raw, queueKind: queueKindQuorum,
		active: make(map[*consumer]struct{}), producers: make(map[*producer]struct{}),
		deferred: make(map[string]time.Duration),
	}, peer
}

func (p *channelOpenPeer) reply(channel, class, method uint16, body []byte) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	return writeAMQPMethod(p.socket, channel, class, method, body)
}

func (p *channelOpenPeer) next(t *testing.T, class, method uint16) amqpFrame {
	t.Helper()
	frame := await(t, p.frames, "an AMQP frame at the peer")
	if frame.class != class || frame.method != method {
		t.Fatalf("AMQP frame = %d,%d, want %d,%d", frame.class, frame.method, class, method)
	}
	return frame
}

func (p *channelOpenPeer) answerOpen(t *testing.T, opened amqpFrame) {
	t.Helper()
	if err := p.reply(opened.channel, 20, 11, []byte{0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
}

func (p *channelOpenPeer) answerClose(t *testing.T) {
	t.Helper()
	if err := p.reply(0, 10, 51, nil); err != nil {
		t.Fatal(err)
	}
}

func assertTransient(t *testing.T, err, cause error) {
	t.Helper()
	if kind, ok := driver.Classify(err); !ok || kind != driver.KindTransient || !errors.Is(err, cause) {
		t.Fatalf("error = %v (kind %v, ok %t), want transient %v", err, kind, ok, cause)
	}
}

func startClose(ctx context.Context, c *conn) <-chan error {
	return async(func() error { return c.Close(ctx) })
}

// finishClose closes c with nothing left in the way.
func finishClose(t *testing.T, c *conn, peer *channelOpenPeer) {
	t.Helper()
	if err := c.Close(within(t, giveUp)); err != nil {
		t.Fatalf("final Close: %v", err)
	}
	await(t, peer.done, "the connection to end")
}

// holdDetachedWork gives c one detached channel close that lasts until finish is called.
func holdDetachedWork(t *testing.T, c *conn) (finish func(), finished <-chan struct{}) {
	release, done := make(chan struct{}), make(chan struct{})
	finish = sync.OnceFunc(func() { close(release) })
	t.Cleanup(finish)
	c.startChannelCloseWithFinish(func() error { <-release; return nil }, func(error) { close(done) })
	return finish, done
}

func TestChannelOpenDeadlineBoundsOperations(t *testing.T) {
	for name, run := range map[string]func(context.Context, *conn) error{
		"ping": func(ctx context.Context, c *conn) error { return c.Ping(ctx) },
		"ensure topology": func(ctx context.Context, c *conn) error {
			_, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
				Policy:    driver.TopologyDeclare,
				Exchanges: []driver.ExchangeSpec{{Name: "orders", Kind: "fanout", Durable: true}},
			})
			return err
		},
		"producer construction": func(ctx context.Context, c *conn) error {
			_, err := c.Producer(ctx, driver.ProducerConfig{})
			return err
		},
		"consumer construction": func(ctx context.Context, c *conn) error {
			_, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{"orders"}})
			return err
		},
		"publish on an empty slot": func(ctx context.Context, c *conn) error {
			p := &producer{conn: c}
			for slot := range p.opening {
				p.opening[slot] = make(chan struct{}, 1)
			}
			err := p.Publish(ctx, driver.OutboundMessage{Destination: "orders", Body: []byte("body")})
			if publishErr, ok := errors.AsType[*driver.PublishError](err); ok {
				return publishErr.Failed[0]
			}
			return fmt.Errorf("got %w, want a PublishError", err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, peer := newChannelOpenPeer(t)
			ctx := within(t, expires)
			result := async(func() error { return run(ctx, c) })
			peer.next(t, 20, 10)
			assertTransient(t, await(t, result, name), context.DeadlineExceeded)
			c.mu.RLock()
			defer c.mu.RUnlock()
			if len(c.producers) != 0 || len(c.active) != 0 {
				t.Fatal("cancelled construction installed a resource")
			}
		})
	}
}

func TestChannelOpenedAfterCancellationIsClosed(t *testing.T) {
	c, peer := newChannelOpenPeer(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ping := async(func() error { return c.Ping(ctx) })
	late := peer.next(t, 20, 10)
	cancel()
	assertTransient(t, await(t, ping, "Ping"), context.Canceled)
	peer.answerOpen(t, late)
	if closed := peer.next(t, 20, 40); closed.channel != late.channel {
		t.Fatalf("closed channel %d, want late channel %d", closed.channel, late.channel)
	}
	ping = async(func() error { return c.Ping(within(t, giveUp)) })
	peer.answerOpen(t, peer.next(t, 20, 10))
	peer.next(t, 20, 40)
	if err := await(t, ping, "Ping"); err != nil {
		t.Fatalf("Ping after the late cleanup: %v", err)
	}
}

func TestChannelOpenRejectsClosingAdmission(t *testing.T) {
	t.Run("close after the open started", func(t *testing.T) {
		c, peer := newChannelOpenPeer(t)
		ping := async(func() error { return c.Ping(within(t, giveUp)) })
		opened := peer.next(t, 20, 10)
		c.mu.Lock()
		c.closing = true
		c.mu.Unlock()
		peer.answerOpen(t, opened)
		assertTransient(t, await(t, ping, "Ping"), amqp.ErrClosed)
		peer.next(t, 20, 40)
	})
	// These connections have no transport, so an attempt to open a channel anyway panics.
	t.Run("close before the open", func(t *testing.T) {
		_, err := (&producer{conn: &conn{closing: true}}).openChannel(t.Context())
		assertTransient(t, err, amqp.ErrClosed)
	})
	t.Run("context ended before the open", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := (&producer{conn: &conn{}}).openChannel(ctx)
		assertTransient(t, err, context.Canceled)
	})
}

// closeBarrierConn holds the client's close of its socket until unblock is called.
type closeBarrierConn struct {
	net.Conn
	entered, release chan struct{}
	enter, unblock   func()
}

func (c *closeBarrierConn) Close() error {
	c.enter()
	<-c.release
	return c.Conn.Close()
}

func newCloseBarrierPeer(t *testing.T) (*conn, *channelOpenPeer, *closeBarrierConn) {
	t.Helper()
	b := &closeBarrierConn{entered: make(chan struct{}), release: make(chan struct{})}
	b.enter = sync.OnceFunc(func() { close(b.entered) })
	b.unblock = sync.OnceFunc(func() { close(b.release) })
	c, peer := newChannelOpenPeer(t, func(s net.Conn) net.Conn { b.Conn = s; return b })
	t.Cleanup(b.unblock)
	return c, peer, b
}

func TestCloseDeadlineBoundsStalledChannelOpen(t *testing.T) {
	c, peer := newChannelOpenPeer(t)
	peer.ignoreClose.Store(true)
	ping := async(func() error { return c.Ping(within(t, giveUp)) })
	peer.next(t, 20, 10)
	err := await(t, startClose(within(t, expires), c), "Close")
	// The deadline is also set on the socket, so the client may report its own timeout first.
	netErr, isNet := errors.AsType[net.Error](err)
	amqpErr, isAMQP := errors.AsType[*amqp.Error](err)
	timedOut := errors.Is(err, context.DeadlineExceeded) || isNet && netErr.Timeout() || isAMQP && amqpErr.Code == amqp.FrameError
	if kind, ok := driver.Classify(err); !ok || kind != driver.KindTransient || !timedOut {
		t.Fatalf("Close = %v, want a transient timeout", err)
	}
	peer.next(t, 10, 50)
	finishClose(t, c, peer)
	if !c.amqp.IsClosed() || await(t, ping, "Ping") == nil {
		t.Fatal("Close deadline did not shut down the transport and fail the stalled Ping")
	}
}

func TestCloseWaitsForDetachedWork(t *testing.T) {
	c, peer := newChannelOpenPeer(t)
	finishWork, finished := holdDetachedWork(t, c)
	bounded := startClose(within(t, expires), c)
	peer.next(t, 10, 50)
	assertTransient(t, await(t, bounded, "Close"), context.DeadlineExceeded)
	ctx, waiting, _ := observeClose(t.Context())
	unbounded := startClose(ctx, c)
	await(t, waiting, "Close to wait")
	requirePending(t, "Close", unbounded)
	finishWork()
	if err := await(t, unbounded, "Close"); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-finished:
	default:
		t.Fatal("Close did not join detached work")
	}
}

// A cancelled Close leaves its attempt running. A retry must wait for the transport of that attempt
// and not start another, even when all detached work has finished.
func TestCloseRetryJoinsACancelledAttempt(t *testing.T) {
	for _, tc := range []struct {
		name            string
		deadline        bool
		withholdCloseOK bool
	}{
		{"transport close blocked", false, false},
		{"transport close blocked under a deadline", true, false},
		{"close-ok withheld", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, peer, barrier := newCloseBarrierPeer(t)
			peer.ignoreClose.Store(tc.withholdCloseOK)
			finishWork, finished := holdDetachedWork(t, c)
			parent := t.Context()
			if tc.deadline {
				parent = within(t, giveUp)
			}
			ctx, cancel := context.WithCancel(parent)
			defer cancel()
			first := startClose(ctx, c)
			peer.next(t, 10, 50)
			unblock := barrier.unblock
			if tc.withholdCloseOK {
				barrier.unblock()
				unblock = func() { peer.answerClose(t) }
			} else {
				await(t, barrier.entered, "the transport close")
			}
			cancel()
			assertTransient(t, await(t, first, "the cancelled Close"), context.Canceled)
			finishWork()
			await(t, finished, "the detached work")
			assertTransient(t, await(t, startClose(within(t, expires), c), "the retry"), context.DeadlineExceeded)
			unblock()
			finishClose(t, c, peer)
		})
	}
}

// closeObservedCtx reports when Close asks for the deadline and when it starts to wait.
type closeObservedCtx struct {
	context.Context
	onDone, onDeadline func()
}

func (c closeObservedCtx) Done() <-chan struct{} {
	c.onDone()
	return c.Context.Done()
}

func (c closeObservedCtx) Deadline() (time.Time, bool) {
	c.onDeadline()
	return c.Context.Deadline()
}

func observeClose(ctx context.Context) (observed context.Context, waiting, deadlineRead <-chan struct{}) {
	done, deadline := make(chan struct{}), make(chan struct{})
	return closeObservedCtx{ctx, sync.OnceFunc(func() { close(done) }), sync.OnceFunc(func() { close(deadline) })}, done, deadline
}

func TestConcurrentCloseJoinsRunningAttempt(t *testing.T) {
	t.Run("joiner deadline", func(t *testing.T) {
		c, peer := newChannelOpenPeer(t)
		peer.ignoreClose.Store(true)
		first := startClose(t.Context(), c)
		peer.next(t, 10, 50)
		assertTransient(t, c.Close(within(t, expires)), context.DeadlineExceeded)
		peer.answerClose(t)
		if err := await(t, first, "the first Close"); err != nil {
			t.Fatalf("first Close: %v", err)
		}
		finishClose(t, c, peer)
	})
	t.Run("initiator deadline", func(t *testing.T) {
		c, peer, barrier := newCloseBarrierPeer(t)
		peer.ignoreClose.Store(true)
		first := startClose(within(t, expires), c)
		peer.next(t, 10, 50)
		ctx, waiting, _ := observeClose(within(t, giveUp))
		joined := startClose(ctx, c)
		// Close asks for Done only after it has joined the running attempt.
		await(t, waiting, "the second Close to join")
		await(t, barrier.entered, "the transport close")
		assertTransient(t, await(t, first, "the first Close"), context.DeadlineExceeded)
		requirePending(t, "the joined Close", joined)
		barrier.unblock()
		if err := await(t, joined, "the joined Close"); err != nil {
			t.Fatalf("the joined Close inherited the first one's timeout: %v", err)
		}
		await(t, peer.done, "the connection to end")
	})
}

func TestCloseFaultRetryPreservesAdmission(t *testing.T) {
	for _, bounded := range []bool{false, true} {
		t.Run(fmt.Sprintf("bounded=%t", bounded), func(t *testing.T) {
			c, peer := newChannelOpenPeer(t)
			c.closeFault.Store(true)
			parent := t.Context()
			if bounded {
				parent = within(t, giveUp)
			}
			parent, cancel := context.WithCancel(parent)
			defer cancel()
			ctx, _, deadlineRead := observeClose(parent)
			first := startClose(ctx, c)
			await(t, deadlineRead, "Close to start")
			if bounded {
				assertTransient(t, c.Close(within(t, 20*time.Millisecond)), context.DeadlineExceeded)
				cancel()
				assertTransient(t, await(t, first, "the faulted Close"), context.Canceled)
			} else {
				err := await(t, first, "the faulted Close")
				if kind, ok := driver.Classify(err); !ok || kind != driver.KindTransient {
					t.Fatalf("injected Close = %v, want a transient error", err)
				}
			}
			if _, err := c.Producer(t.Context(), driver.ProducerConfig{}); err == nil {
				t.Fatal("Producer admitted after a failed Close")
			}
			finishClose(t, c, peer)
			peer.next(t, 10, 50)
		})
	}
}
