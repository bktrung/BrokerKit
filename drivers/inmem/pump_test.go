package inmem

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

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

const pumpWatchdog = 2 * time.Second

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
				cs := mustConsumer(t, ctx, raw, driver.ConsumerConfig{Destinations: []string{"a"}, Prefetch: 1, Effective: testCaps()})
				require.NoError(t, cs.Pause())
				return []driver.Consumer{cs}
			},
			release: func(t *testing.T, _ context.Context, _ *armingClock, _ *conn, consumers []driver.Consumer) driver.Consumer {
				require.NoError(t, consumers[0].Resume())
				return consumers[0]
			},
		},
		"departed-group": {
			attach: func(t *testing.T, ctx context.Context, raw driver.Conn) []driver.Consumer {
				g1 := mustConsumer(t, ctx, raw, driver.ConsumerConfig{Group: "g1", Destinations: []string{"a"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCaps()})
				g2 := mustConsumer(t, ctx, raw, driver.ConsumerConfig{Group: "g2", Destinations: []string{"a"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCaps()})
				require.NoError(t, g2.Stop(ctx))
				return []driver.Consumer{g1}
			},
			release: func(t *testing.T, ctx context.Context, clk *armingClock, c *conn, consumers []driver.Consumer) driver.Consumer {
				msg := receivePumped(t, clk, c, consumers[0], "g1 to receive a's message")
				require.Equal(t, []byte("a"), msg.Body)
				require.NoError(t, msg.Settle.Ack(ctx))
				require.Empty(t, consumers[0].Messages())
				awaitArm(t, clk, c, 9*time.Second)
				return mustConsumer(t, ctx, c, driver.ConsumerConfig{Group: "g2", Destinations: []string{"a"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCaps()})
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			clk := &armingClock{Fake: clock.NewFake(time.Unix(0, 0)), arms: make(chan time.Duration), stop: make(chan struct{})}
			ctx, c, p := openConn(t, clk,
				driver.DestinationSpec{Name: "a", Delay: time.Second},
				driver.DestinationSpec{Name: "b", Delay: 10 * time.Second})
			csB := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"b"}, Prefetch: 1, Effective: testCaps()})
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
