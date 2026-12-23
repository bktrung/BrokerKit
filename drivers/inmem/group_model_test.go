package inmem

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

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

// TestTwoGroupsEachReceiveKeyedMessageOnce proves that key affinity is per group: the
// first group's holder can neither take a second copy nor withhold the message from the
// second group.
func TestTwoGroupsEachReceiveKeyedMessageOnce(t *testing.T) {
	ctx, impl, p := openConn(t, nil, driver.DestinationSpec{Name: "orders"})
	g1 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "orders.first", Destinations: []string{"orders"}, Prefetch: 2, StartAt: driver.StartEarliest})
	g2 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "orders.second", Destinations: []string{"orders"}, Prefetch: 2, StartAt: driver.StartEarliest})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Key: []byte("order-1"), Body: []byte("keyed")})

	m1 := receiveNow(t, impl, g1)
	require.Equal(t, "keyed", string(m1.Body))
	requireNoDelivery(t, impl, g1)
	m2 := receiveNow(t, impl, g2)
	require.Equal(t, "keyed", string(m2.Body))
	requireNoDelivery(t, impl, g2)
	require.NoError(t, m1.Settle.Ack(ctx))
	require.NoError(t, m2.Settle.Ack(ctx))
	requireNoDelivery(t, impl, g1)
	requireNoDelivery(t, impl, g2)
	closeTest(t, ctx, impl, p, g1, g2)
}

// TestDetachedGroupReceivesMessageAckedWhileAway proves that a named group stays a member
// after it detaches, so the attached group's ack does not retire a message it is owed.
func TestDetachedGroupReceivesMessageAckedWhileAway(t *testing.T) {
	ctx, impl, p := openConn(t, nil, driver.DestinationSpec{Name: "orders"})
	cfg := driver.ConsumerConfig{Group: "orders.reporter", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest}
	reader := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "orders.reader", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest})
	reporter := mustConsumer(t, ctx, impl, cfg)
	require.NoError(t, reporter.Release(ctx))

	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("while-away")})
	m := receiveNow(t, impl, reader)
	require.Equal(t, "while-away", string(m.Body))
	require.NoError(t, m.Settle.Ack(ctx))
	requireNoDelivery(t, impl, reader)

	rejoined := mustConsumer(t, ctx, impl, cfg)
	back := receiveNow(t, impl, rejoined)
	require.Equal(t, "while-away", string(back.Body))
	requireNoDelivery(t, impl, rejoined)
	require.NoError(t, back.Settle.Ack(ctx))
	closeTest(t, ctx, impl, p, reader, rejoined)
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
