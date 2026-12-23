package inmem

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

// armingClock reports every timer the pump arms, after registering it, so a test can read
// the arms. With an unbuffered arms channel the pump and the test run in lockstep. Closing
// stop releases a pump blocked on a report nobody will read.
type armingClock struct {
	*clock.Fake
	arms chan time.Duration
	stop chan struct{}
}

func (c *armingClock) Timer(d time.Duration) clock.Timer {
	timer := c.Fake.Timer(d)
	select {
	case c.arms <- d:
	case <-c.stop:
	}
	return timer
}

// pumpWatchdog bounds the waits here, so a pump that sleeps without a timer fails the test
// instead of hanging it.
const pumpWatchdog = 2 * time.Second

// awaitArm requires the pump's next arm to be want, allowing one stale arm first. A pass
// reads the clock and its deadline under c.mu but arms after unlocking, so a pass that
// straddles Advance arms a duration measured from the old time. The pump runs one pass at a
// time, so at most one arm is stale: the test wakes the pump after it, and the next arm
// comes from a fresh pass. A fresh zero-length arm is the spin these tests guard against.
func awaitArm(t *testing.T, clk *armingClock, c *conn, want time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), pumpWatchdog)
	defer cancel()
	stale := true
	for {
		select {
		case d := <-clk.arms:
			if d == want {
				return
			}
			if !stale {
				require.NotZero(t, d, "pump re-armed a zero-length timer while waiting to arm %s", want)
				t.Fatalf("pump armed a %s timer, want %s", d, want)
			}
			stale = false
			c.signalWake()
		case <-ctx.Done():
			t.Fatalf("timed out waiting for the pump to arm a %s timer", want)
		}
	}
}

// receivePumped waits for a delivery while answering the pump's arms. Any arm may be stale,
// as awaitArm explains, and would sleep past the due time, so each one wakes the pump to
// recompute.
func receivePumped(t *testing.T, clk *armingClock, c *conn, cs driver.Consumer, what string) driver.InboundMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), pumpWatchdog)
	defer cancel()
	for {
		select {
		case msg := <-cs.Messages():
			return msg
		case <-clk.arms:
			c.signalWake()
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", what)
			return driver.InboundMessage{}
		}
	}
}

func TestPump_DoesNotRearmZeroTimerForIneligibleDueMessage(t *testing.T) {
	cases := map[string]struct {
		attach  func(*testing.T, context.Context, driver.Conn) []driver.Consumer
		release func(*testing.T, context.Context, *armingClock, *conn, []driver.Consumer) driver.Consumer
	}{
		"paused-consumer": {
			attach: func(t *testing.T, ctx context.Context, raw driver.Conn) []driver.Consumer {
				cs := mustConsumer(t, ctx, raw, driver.ConsumerConfig{Destinations: []string{"a"}, Prefetch: 1, Effective: testCapsPtr()})
				require.NoError(t, cs.(driver.Pauser).Pause())
				return []driver.Consumer{cs}
			},
			release: func(t *testing.T, _ context.Context, _ *armingClock, _ *conn, consumers []driver.Consumer) driver.Consumer {
				require.NoError(t, consumers[0].(driver.Pauser).Resume())
				return consumers[0]
			},
		},
		"departed-group": {
			attach: func(t *testing.T, ctx context.Context, raw driver.Conn) []driver.Consumer {
				g1 := mustConsumer(t, ctx, raw, driver.ConsumerConfig{Group: "g1", Destinations: []string{"a"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})
				g2 := mustConsumer(t, ctx, raw, driver.ConsumerConfig{Group: "g2", Destinations: []string{"a"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})
				require.NoError(t, g2.Stop(ctx))
				return []driver.Consumer{g1}
			},
			release: func(t *testing.T, ctx context.Context, clk *armingClock, c *conn, consumers []driver.Consumer) driver.Consumer {
				msg := receivePumped(t, clk, c, consumers[0], "g1 to receive a's message")
				require.Equal(t, []byte("a"), msg.Body)
				require.NoError(t, msg.Settle.Ack(ctx))
				// Ack dispatches under the connection lock, so a second copy would be here.
				require.Empty(t, consumers[0].Messages())
				// The settle woke the pump, which must not spin on the copy that only the
				// departed g2 is owed.
				awaitArm(t, clk, c, 9*time.Second)
				return mustConsumer(t, ctx, c, driver.ConsumerConfig{Group: "g2", Destinations: []string{"a"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			clk := &armingClock{Fake: clock.NewFake(time.Unix(0, 0)), arms: make(chan time.Duration), stop: make(chan struct{})}
			ctx, c, p := openConn(t, clk,
				driver.DestinationSpec{Name: "a", Delay: time.Second},
				driver.DestinationSpec{Name: "b", Delay: 10 * time.Second})
			csB := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"b"}, Prefetch: 1, Effective: testCapsPtr()})
			consumers := tc.attach(t, ctx, c)

			mustPublish(t, ctx, p,
				driver.OutboundMessage{Destination: "a", Body: []byte("a")},
				driver.OutboundMessage{Destination: "b", Body: []byte("b")})
			awaitArm(t, clk, c, time.Second)
			clk.Advance(time.Second)
			awaitArm(t, clk, c, 9*time.Second)

			receiver := tc.release(t, ctx, clk, c, consumers)
			msg := receivePumped(t, clk, c, receiver, "a's message after it became takeable")
			require.Equal(t, []byte("a"), msg.Body)
			require.NoError(t, msg.Settle.Ack(ctx))
			if receiver != consumers[0] {
				consumers = append(consumers, receiver)
			}

			clk.Advance(9 * time.Second)
			msg = receivePumped(t, clk, c, csB, "b's delayed message")
			require.Equal(t, []byte("b"), msg.Body)
			require.NoError(t, msg.Settle.Ack(ctx))

			close(clk.stop)
			closeTest(t, ctx, c, p, append(consumers, csB)...)
		})
	}
}

func TestPump_RetireWhileInChannelDoesNotSpinZeroTimer(t *testing.T) {
	waitParked := func(clk *armingClock, c *conn, want time.Duration) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), pumpWatchdog)
		defer cancel()
		for {
			select {
			case d := <-clk.arms:
				require.Equal(t, want, d, "pump armed unexpected duration before parking")
			default:
				if len(c.wake) == 0 {
					clk.BlockUntil(1)
					// Re-check arms in case pump just re-armed from a prior wake.
					if len(c.wake) == 0 {
						// Drain any arm already buffered from the timer we just parked on.
						for len(clk.arms) > 0 {
							require.Equal(t, want, <-clk.arms)
						}
						return
					}
				}
			}
			select {
			case <-ctx.Done():
				t.Fatalf("timed out waiting for pump to park on %s timer", want)
			default:
				time.Sleep(time.Millisecond)
			}
		}
	}

	clk := &armingClock{Fake: clock.NewFake(time.Unix(0, 0)), arms: make(chan time.Duration, 16), stop: make(chan struct{})}
	ctx, c, p := openConn(t, clk, driver.DestinationSpec{Name: "a"})
	cs, err := c.newConsumer(ctx, driver.ConsumerConfig{Destinations: []string{"a"}, Prefetch: 1, Effective: testCapsPtr()}, time.Second)
	require.NoError(t, err)

	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "a", Body: []byte("m1")})
	// Wait until pump has parked on the ackDeadline (1s) timer with no pending wake.
	waitParked(clk, c, time.Second)

	// Advance past ackDeadline without reading cs.Messages().
	// Before the fix, retireLocked drops outstanding/unsettled to 0 while the
	// retired m1 stays in cs.messages, causing pump() to spin on 0ns timers.
	clk.Advance(time.Second)
	d := <-clk.arms
	require.NotZero(t, d, "pump armed a zero-duration timer after retire-while-in-channel")
	require.Equal(t, time.Second, d)

	// Caller reads from Messages() and should get the live redelivery (count 1)
	// without stalling or hitting ErrAlreadySettled.
	msg := receivePumped(t, clk, c, cs, "redelivered m1 after retire-while-in-channel")
	require.Equal(t, []byte("m1"), msg.Body)
	require.Equal(t, 1, msg.DeliveryCount)
	require.NoError(t, msg.Settle.Ack(ctx))

	// Fault-driven retire while unread in channel also must not spin on 0ns timers.
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "a", Body: []byte("m2")})
	waitParked(clk, c, time.Second)
	c.mu.Lock()
	c.dropInFlightLocked("delivery")
	c.mu.Unlock()
	d = <-clk.arms
	require.NotZero(t, d, "pump armed a zero-duration timer after fault retire-while-in-channel")
	require.Equal(t, time.Second, d)
	msg = receivePumped(t, clk, c, cs, "redelivered m2 after fault retire-while-in-channel")
	require.Equal(t, []byte("m2"), msg.Body)
	require.Equal(t, 1, msg.DeliveryCount)
	require.NoError(t, msg.Settle.Ack(ctx))

	close(clk.stop)
	closeTest(t, ctx, c, p, cs)
}

func TestPump_PrefetchZeroMultiDestDoesNotSpinAndWakesOnRead(t *testing.T) {
	clk := &armingClock{Fake: clock.NewFake(time.Unix(0, 0)), arms: make(chan time.Duration, 16), stop: make(chan struct{})}
	ctx, c, p := openConn(t, clk,
		driver.DestinationSpec{Name: "a"},
		driver.DestinationSpec{Name: "b"},
	)
	cs := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"a", "b"}, Prefetch: 0, Effective: testCapsPtr()})

	mustPublish(t, ctx, p,
		driver.OutboundMessage{Destination: "a", Body: []byte("a1")},
		driver.OutboundMessage{Destination: "b", Body: []byte("b1")},
	)

	// Wait briefly to let the pump run if it were going to spin on 0ns timers.
	// With fake clock, any 0ns timer fires immediately and pushes to clk.arms.
	select {
	case d := <-clk.arms:
		if d == 0 {
			t.Fatalf("pump armed a zero-duration timer for full Prefetch:0 multi-dest channel")
		}
		t.Fatalf("unexpected timer arm: %s", d)
	case <-time.After(20 * time.Millisecond):
	}

	// Reading a1 WITHOUT acking must promptly deliver b1 without ReleaseDue().
	ctxWait, cancel := context.WithTimeout(context.Background(), pumpWatchdog)
	defer cancel()
	var a1, b1 driver.InboundMessage
	select {
	case a1 = <-cs.Messages():
	case <-ctxWait.Done():
		t.Fatal("timed out waiting for a1")
	}
	select {
	case b1 = <-cs.Messages():
	case <-ctxWait.Done():
		t.Fatal("timed out waiting for b1 after reading a1 without ack")
	}
	bodies := []string{string(a1.Body), string(b1.Body)}
	require.ElementsMatch(t, []string{"a1", "b1"}, bodies)
	require.NoError(t, a1.Settle.Ack(ctx))
	require.NoError(t, b1.Settle.Ack(ctx))

	close(clk.stop)
	closeTest(t, ctx, c, p, cs)
}
