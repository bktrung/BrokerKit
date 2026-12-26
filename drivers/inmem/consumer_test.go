package inmem

import (
	"context"
	"testing"
	"testing/synctest"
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
			case <-time.After(time.Millisecond):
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
	synctest.Test(t, func(t *testing.T) {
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
	})
}

func mkTestConsumer(group string, buf int) *consumer {
	return &consumer{
		cfg:          driver.ConsumerConfig{Group: group, Prefetch: 4},
		messages:     make(chan driver.InboundMessage, buf),
		paused:       make(map[string]bool),
		unsettled:    make(map[string]int),
		unsettledKey: make(map[deliveryKey]int),
		startAfter:   map[string]uint64{"orders": 0},
		inflight:     make(map[*settler]struct{}),
	}
}

func TestDispatchSinglePassPreservesGroupAttachOrderWithLaterEligibleConsumer(t *testing.T) {
	now := time.Date(2026, 8, 5, 12, 0, 0, 0, time.UTC)
	groupAFirst := mkTestConsumer("group-a", 4)
	groupAFirst.paused["orders"] = true
	groupBHolder := mkTestConsumer("group-b", 4)
	groupASecond := mkTestConsumer("group-a", 4)

	dest := &destination{
		spec:     driver.DestinationSpec{Name: "orders"},
		order:    []*consumer{groupAFirst, groupBHolder, groupASecond},
		affinity: map[affinityKey]*consumer{{group: "group-b", key: "k1"}: groupBHolder},
		next:     make(map[string]int),
	}
	msg := &queuedMessage{message: driver.OutboundMessage{Destination: "orders", Key: []byte("k1")}, key: "k1", sequence: 1}

	if chosen := dest.selectConsumer(msg, now); chosen != groupASecond {
		t.Fatalf("selectConsumer() = %p, want %p", chosen, groupASecond)
	}
}

func TestRetireLockedUsesCachedMessageKey(t *testing.T) {
	cs := &consumer{
		cfg:          driver.ConsumerConfig{Group: "g"},
		unsettled:    map[string]int{"orders": 1},
		unsettledKey: map[deliveryKey]int{{destination: "orders", key: "cached"}: 1},
		inflight:     make(map[*settler]struct{}),
	}
	dest := &destination{
		spec:     driver.DestinationSpec{Name: "orders"},
		affinity: map[affinityKey]*consumer{{group: "g", key: "cached"}: cs},
	}
	s := &settler{
		conn:     &conn{destinations: map[string]*destination{"orders": dest}},
		consumer: cs,
		message:  &queuedMessage{message: driver.OutboundMessage{Destination: "orders", Key: []byte("other")}, key: "cached"},
	}
	cs.inflight[s] = struct{}{}
	s.retireLocked()
	if _, ok := cs.unsettledKey[deliveryKey{destination: "orders", key: "cached"}]; ok {
		t.Fatal("expected cached key entry to be removed from unsettledKey")
	}
	if _, ok := dest.affinity[affinityKey{group: "g", key: "cached"}]; ok {
		t.Fatal("expected cached key affinity to be removed")
	}
}

func TestShortenedDelayIsNotHeldBehindOlderMessages(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	ctx, impl, p := openConn(t, fake, driver.DestinationSpec{Name: "orders", Delay: time.Hour})
	cs := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 2})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("slow")})
	_, err := impl.Admin().EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: "orders", Delay: time.Second}}})
	require.NoError(t, err)
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("fast")})
	fake.Advance(time.Second)
	got := receiveNow(t, impl, cs)
	require.Equal(t, "fast", string(got.Body))
	require.NoError(t, got.Settle.Ack(ctx))
	require.NoError(t, cs.Release(ctx))
}

func TestReplayedMessageIsNotHeldBehindDelayedMessages(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	ctx, impl, p := openConn(t, fake, driver.DestinationSpec{Name: "orders", Delay: time.Second})
	g1 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"orders"}, Prefetch: 2, StartAt: driver.StartEarliest})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("old")})
	fake.Advance(time.Second)
	require.NoError(t, receiveNow(t, impl, g1).Settle.Ack(ctx))
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("new")})
	g2 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g2", Destinations: []string{"orders"}, Prefetch: 2, StartAt: driver.StartEarliest})
	got := receiveNow(t, impl, g2)
	require.Equal(t, "old", string(got.Body))
	require.NoError(t, got.Settle.Ack(ctx))
	require.NoError(t, g1.Release(ctx))
	require.NoError(t, g2.Release(ctx))
}

// TestReleaseAfterLaterAckRedeliversEarlierDelivery proves that settlement never moves a
// group's position: acking the later of two messages must not lose the earlier one.
func TestReleaseAfterLaterAckRedeliversEarlierDelivery(t *testing.T) {
	ctx, impl, p := openConn(t, nil, driver.DestinationSpec{Name: "orders"})
	cfg := driver.ConsumerConfig{
		Group: "orders.reader", Destinations: []string{"orders"}, Prefetch: 2,
		StartAt: driver.StartEarliest, Effective: &driver.Capabilities{LagQueryable: true},
	}
	mustPublish(t, ctx, p,
		driver.OutboundMessage{Destination: "orders", Body: []byte("first")},
		driver.OutboundMessage{Destination: "orders", Body: []byte("second")},
	)
	holder := mustConsumer(t, ctx, impl, cfg)
	first, second := receiveNow(t, impl, holder), receiveNow(t, impl, holder)
	require.Equal(t, "first", string(first.Body))
	require.Equal(t, "second", string(second.Body))
	require.NoError(t, second.Settle.Ack(ctx))
	require.NoError(t, holder.Release(ctx))

	rejoined := mustConsumer(t, ctx, impl, cfg)
	redelivered := receiveNow(t, impl, rejoined)
	require.Equal(t, "first", string(redelivered.Body))
	requireNoDelivery(t, impl, rejoined)
	require.NoError(t, redelivered.Settle.Ack(ctx))
	lag, err := rejoined.Lag(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(0), lag["orders"])
	closeTest(t, ctx, impl, p, rejoined)
}

// TestLatestGroupDoesNotHoldBackEarlierMessage proves that retirement ignores a group
// whose floor is above the message. That group can never be given the message, so waiting
// for it would keep the message queued for the life of the connection.
func TestLatestGroupDoesNotHoldBackEarlierMessage(t *testing.T) {
	ctx, impl, p := openConn(t, nil, driver.DestinationSpec{Name: "orders"})
	earlier := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "orders.earlier", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest})
	require.NoError(t, earlier.(driver.Pauser).Pause("orders"))
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("earlier")})
	later := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "orders.later", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartLatest})

	require.NoError(t, earlier.(driver.Pauser).Resume("orders"))
	m := receiveNow(t, impl, earlier)
	require.Equal(t, "earlier", string(m.Body))
	require.NoError(t, m.Settle.Ack(ctx))
	requireNoDelivery(t, impl, later)
	depth, err := impl.Admin().DescribeTopology(ctx, []string{"orders"})
	require.NoError(t, err)
	require.Equal(t, int64(0), depth.Depth["orders"])
	closeTest(t, ctx, impl, p, earlier, later)
}

func TestPurgeDropsReplayHistory(t *testing.T) {
	ctx, impl, p := openConn(t, nil, driver.DestinationSpec{Name: "orders"})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("purged")})
	purged, err := impl.Admin().(driver.Maintenance).Purge(ctx, "orders")
	require.NoError(t, err)
	require.Equal(t, int64(1), purged)
	late := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "orders.late", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest})
	requireNoDelivery(t, impl, late)
	closeTest(t, ctx, impl, p, late)
}

func TestPruneDropsReplayHistoryAndMembership(t *testing.T) {
	ctx, impl, p := openConn(t, nil, driver.DestinationSpec{Name: "orders"})
	maint := impl.Admin().(driver.Maintenance)

	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("settled")})
	reader := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "orders.reader", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest})
	require.NoError(t, receiveNow(t, impl, reader).Settle.Ack(ctx))
	require.NoError(t, reader.Stop(ctx))

	// Published with nothing attached, then purged: the queue is empty, which is what Prune requires,
	// and orders.reader is still a member.
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("pruned")})
	_, err := maint.Purge(ctx, "orders")
	require.NoError(t, err)
	res, err := maint.Prune(ctx, []string{"orders"})
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.True(t, res[0].Deleted, "Prune must delete an empty destination with no consumer attached: %s", res[0].Reason)

	_, err = impl.Admin().EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: "orders"}}})
	require.NoError(t, err)
	recreated := mustConsumer(t, ctx, impl, driver.ConsumerConfig{
		Group: "orders.recreated", Destinations: []string{"orders"}, Prefetch: 1,
		StartAt: driver.StartEarliest, Effective: &driver.Capabilities{LagQueryable: true},
	})
	requireNoDelivery(t, impl, recreated)

	// A membership that survived Prune would make orders.reader a group this message
	// waits for, and the depth below would stay at one.
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("after-prune")})
	msg := receiveNow(t, impl, recreated)
	require.Equal(t, "after-prune", string(msg.Body))
	require.NoError(t, msg.Settle.Ack(ctx))
	requireNoDelivery(t, impl, recreated)
	depth, err := impl.Admin().DescribeTopology(ctx, []string{"orders"})
	require.NoError(t, err)
	require.Equal(t, int64(0), depth.Depth["orders"])
	lag, err := recreated.Lag(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(0), lag["orders"])
	closeTest(t, ctx, impl, p, recreated)
}

// TestRequeueBeforeAnotherGroupReceivesKeepsOneQueuedCopy requeues a message that is still
// queued for another group. A second entry would never be retired, so the destination must
// end empty.
func TestRequeueBeforeAnotherGroupReceivesKeepsOneQueuedCopy(t *testing.T) {
	ctx, impl, p := openConn(t, nil, driver.DestinationSpec{Name: "orders"})
	holder := mustConsumer(t, ctx, impl, driver.ConsumerConfig{
		Group: "orders.holder", Destinations: []string{"orders"}, Prefetch: 2,
		StartAt: driver.StartEarliest, Effective: &driver.Capabilities{LagQueryable: true},
	})
	other := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "orders.other", Destinations: []string{"orders"}, Prefetch: 2, StartAt: driver.StartEarliest})
	// The paused group is still a member that lacks the message, so the message stays
	// queued while the holder has it.
	require.NoError(t, other.(driver.Pauser).Pause("orders"))
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("contended")})

	first := receiveNow(t, impl, holder)
	require.Equal(t, "contended", string(first.Body))
	require.NoError(t, first.Settle.Nack(ctx, driver.NackOptions{Requeue: true}))

	require.NoError(t, other.(driver.Pauser).Resume("orders"))
	redelivered := receiveNow(t, impl, holder)
	require.Equal(t, "contended", string(redelivered.Body))
	require.NoError(t, redelivered.Settle.Ack(ctx))
	received := receiveNow(t, impl, other)
	require.Equal(t, "contended", string(received.Body))
	require.NoError(t, received.Settle.Ack(ctx))

	lag, err := holder.Lag(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(0), lag["orders"])
	depth, err := impl.Admin().DescribeTopology(ctx, []string{"orders"})
	require.NoError(t, err)
	require.Equal(t, int64(0), depth.Depth["orders"])
	requireNoDelivery(t, impl, holder)
	requireNoDelivery(t, impl, other)
	closeTest(t, ctx, impl, p, holder, other)
}

func TestReplay_NewGroupDoesNotRedeliverToAnonymousConsumer(t *testing.T) {
	ctx, impl, p := openConn(t, clock.NewFake(time.Unix(0, 0)), driver.DestinationSpec{Name: "orders"})
	anonymous := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("m1")})
	first := receiveNow(t, impl, anonymous)
	require.Equal(t, "m1", string(first.Body))
	require.NoError(t, first.Settle.Ack(ctx))

	named := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest})
	requireNoDelivery(t, impl, anonymous)
	replayed := receiveNow(t, impl, named)
	require.Equal(t, "m1", string(replayed.Body))
	require.NoError(t, replayed.Settle.Ack(ctx))
	impl.mu.Lock()
	queued := len(impl.destinations["orders"].messages)
	impl.mu.Unlock()
	require.Zero(t, queued)
	closeTest(t, ctx, impl, p, anonymous, named)
}

func TestExistingGroupJoiningSecondDestination(t *testing.T) {
	t.Run("start-earliest-replays-history", func(t *testing.T) {
		ctx, impl, p := openConn(t, clock.NewFake(time.Unix(0, 0)),
			driver.DestinationSpec{Name: "first"}, driver.DestinationSpec{Name: "second"})
		first := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"first"}, Prefetch: 2, StartAt: driver.StartEarliest})
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "first", Body: []byte("f1")})
		require.NoError(t, receiveNow(t, impl, first).Settle.Ack(ctx))

		// Populate and consume "second" via another group so "second" only has history.
		other := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "other", Destinations: []string{"second"}, Prefetch: 2, StartAt: driver.StartEarliest})
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "second", Body: []byte("s1")})
		require.NoError(t, receiveNow(t, impl, other).Settle.Ack(ctx))
		require.NoError(t, other.Stop(ctx))

		// Existing group g1 joins "second" with StartEarliest: must replay s1.
		joined := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"second"}, Prefetch: 2, StartAt: driver.StartEarliest})
		msg := receiveNow(t, impl, joined)
		require.Equal(t, "s1", string(msg.Body))
		require.NoError(t, msg.Settle.Ack(ctx))
		requireNoDelivery(t, impl, joined)
		requireNoDelivery(t, impl, first)
		closeTest(t, ctx, impl, p, first, joined)
	})

	t.Run("start-latest-skips-queued-messages", func(t *testing.T) {
		ctx, impl, p := openConn(t, clock.NewFake(time.Unix(0, 0)),
			driver.DestinationSpec{Name: "first"}, driver.DestinationSpec{Name: "second"})
		first := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"first"}, Prefetch: 2, StartAt: driver.StartEarliest})
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "second", Body: []byte("old")})

		// Existing group g1 joins "second" with StartLatest: must skip "old".
		joined := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"second"}, Prefetch: 2, StartAt: driver.StartLatest})
		requireNoDelivery(t, impl, joined)

		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "second", Body: []byte("new")})
		msg := receiveNow(t, impl, joined)
		require.Equal(t, "new", string(msg.Body))
		require.NoError(t, msg.Settle.Ack(ctx))
		requireNoDelivery(t, impl, joined)
		closeTest(t, ctx, impl, p, first, joined)
	})

	t.Run("prune-clears-group-positions", func(t *testing.T) {
		ctx, impl, p := openConn(t, clock.NewFake(time.Unix(0, 0)), driver.DestinationSpec{Name: "ephemeral"})
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "ephemeral", Body: []byte("before")})
		cs := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"ephemeral"}, Prefetch: 1, StartAt: driver.StartLatest})
		requireNoDelivery(t, impl, cs)
		require.NoError(t, cs.Stop(ctx))

		maint := impl.Admin().(driver.Maintenance)
		_, err := maint.Purge(ctx, "ephemeral")
		require.NoError(t, err)
		res, err := maint.Prune(ctx, []string{"ephemeral"})
		require.NoError(t, err)
		require.Len(t, res, 1)
		require.True(t, res[0].Deleted)

		impl.mu.Lock()
		_, hasMember := impl.groups["g1"].members["ephemeral"]
		_, hasPos := impl.groups["g1"].positions["ephemeral"]
		impl.mu.Unlock()
		require.False(t, hasMember)
		require.False(t, hasPos)
		closeTest(t, ctx, impl, p)
	})
}

func TestReleasePreservesSequenceOrder(t *testing.T) {
	want := []string{"1", "2", "3", "4"}
	for iter := range 20 {
		ctx, impl, p := openConn(t, clock.NewFake(time.Unix(0, 0)), driver.DestinationSpec{Name: "orders"})
		cfg := driver.ConsumerConfig{Group: "g1", Destinations: []string{"orders"}, Prefetch: 4, StartAt: driver.StartEarliest, Effective: testCapsPtr()}
		for _, body := range want {
			mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Key: []byte("same-key"), Body: []byte(body)})
		}
		first := mustConsumer(t, ctx, impl, cfg)
		for _, body := range want {
			msg := receiveNow(t, impl, first)
			require.Equal(t, body, string(msg.Body), "iter %d initial delivery out of order", iter)
		}
		require.NoError(t, first.Release(ctx))

		second := mustConsumer(t, ctx, impl, cfg)
		var got []string
		for range want {
			msg := receiveNow(t, impl, second)
			got = append(got, string(msg.Body))
			require.NoError(t, msg.Settle.Ack(ctx))
		}
		require.Equal(t, want, got, "iter %d redelivery after Release scrambled sequence order", iter)
		closeTest(t, ctx, impl, p, second)
	}

	t.Run("expiry-and-drop-preserve-sequence-order", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(0, 0))
		ctx, impl, p := openConn(t, fake, driver.DestinationSpec{Name: "orders"})
		cfg := driver.ConsumerConfig{Group: "g1", Destinations: []string{"orders"}, Prefetch: 4, StartAt: driver.StartEarliest, Effective: testCapsPtr()}
		cs, err := impl.newConsumer(ctx, cfg, time.Second)
		require.NoError(t, err)
		for _, body := range want {
			mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Key: []byte("same-key"), Body: []byte(body)})
		}
		for range want {
			receiveNow(t, impl, cs)
		}
		// Trigger deadline expiry on all 4 in-flight deliveries.
		fake.Advance(time.Second)
		impl.mu.Lock()
		impl.expireDeadlinesLocked()
		impl.dispatchLocked()
		impl.mu.Unlock()
		var afterExpiry []string
		for range want {
			msg := receiveNow(t, impl, cs)
			afterExpiry = append(afterExpiry, string(msg.Body))
		}
		require.Equal(t, want, afterExpiry)

		// Trigger fault drop on all 4 in-flight deliveries.
		impl.mu.Lock()
		impl.dropInFlightLocked("connection")
		impl.mu.Unlock()
		var afterDrop []string
		for range want {
			msg := receiveNow(t, impl, cs)
			afterDrop = append(afterDrop, string(msg.Body))
			require.NoError(t, msg.Settle.Ack(ctx))
		}
		require.Equal(t, want, afterDrop)
		closeTest(t, ctx, impl, p, cs)
	})
}
