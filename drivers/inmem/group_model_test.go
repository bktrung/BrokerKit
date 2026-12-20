package inmem

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestReleaseAfterLaterAckRedeliversEarlierDelivery(t *testing.T) {
	ctx, impl, p := openConn(t, nil, driver.DestinationSpec{Name: "orders"})
	cfg := driver.ConsumerConfig{
		Group: "orders.reader", Destinations: []string{"orders"}, Prefetch: 2,
		StartAt: driver.StartEarliest, Effective: driver.Capabilities{LagQueryable: true},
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

func TestLatestGroupDoesNotHoldBackEarlierMessage(t *testing.T) {
	ctx, impl, p := openConn(t, nil, driver.DestinationSpec{Name: "orders"})
	earlier := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "orders.earlier", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest})
	require.NoError(t, earlier.Pause("orders"))
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("earlier")})
	later := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "orders.later", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartLatest})

	require.NoError(t, earlier.Resume("orders"))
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
		StartAt: driver.StartEarliest, Effective: driver.Capabilities{LagQueryable: true},
	})
	requireNoDelivery(t, impl, recreated)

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

func TestRequeueBeforeAnotherGroupReceivesKeepsOneQueuedCopy(t *testing.T) {
	ctx, impl, p := openConn(t, nil, driver.DestinationSpec{Name: "orders"})
	holder := mustConsumer(t, ctx, impl, driver.ConsumerConfig{
		Group: "orders.holder", Destinations: []string{"orders"}, Prefetch: 2,
		StartAt: driver.StartEarliest, Effective: driver.Capabilities{LagQueryable: true},
	})
	other := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "orders.other", Destinations: []string{"orders"}, Prefetch: 2, StartAt: driver.StartEarliest})
	require.NoError(t, other.Pause("orders"))
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("contended")})

	first := receiveNow(t, impl, holder)
	require.Equal(t, "contended", string(first.Body))
	require.NoError(t, first.Settle.Nack(ctx, driver.NackOptions{Requeue: true}))

	require.NoError(t, other.Resume("orders"))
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
