package inmem

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

type countingClock struct {
	clock.Clock
	timers atomic.Int64
}

func (c *countingClock) Timer(d time.Duration) clock.Timer {
	c.timers.Add(1)
	return c.Clock.Timer(d)
}

func TestDelayedDelivery_WaitsWithoutBurningCPU(t *testing.T) {
	clk := &countingClock{Clock: clock.NewReal()}
	ctx, c, p := openTest(t, clk, driver.DestinationSpec{Name: "delayed", Delay: 50 * time.Millisecond})
	cs := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"delayed"}, Effective: testCapsPtr()})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "delayed", Body: []byte("later")})
	msg := receiveTest(t, cs)
	require.Equal(t, []byte("later"), msg.Body)
	require.LessOrEqual(t, clk.timers.Load(), int64(4))
	require.NoError(t, msg.Settle.Ack(ctx))
	closeTest(t, ctx, c, p, cs)
}

func TestDispatch_BackedUpDestinationDoesNotStarveAnother(t *testing.T) {
	ctx, c, p := openTest(t, clock.NewFake(time.Unix(0, 0)),
		driver.DestinationSpec{Name: "a"}, driver.DestinationSpec{Name: "b"})
	csA := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"a"}, Prefetch: 1, Effective: testCapsPtr()})
	csB := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"b"}, Prefetch: 1, Effective: testCapsPtr()})

	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "a", Body: []byte("holds the slot")})
	first := receiveTest(t, csA)
	mustPublish(t, ctx, p,
		driver.OutboundMessage{Destination: "a", Body: []byte("blocked")},
		driver.OutboundMessage{Destination: "b", Body: []byte("independent")},
	)
	second := receiveTest(t, csB)
	require.Equal(t, []byte("independent"), second.Body)
	require.NoError(t, first.Settle.Ack(ctx))
	blocked := receiveTest(t, csA)
	require.Equal(t, []byte("blocked"), blocked.Body)
	require.NoError(t, blocked.Settle.Ack(ctx))
	require.NoError(t, second.Settle.Ack(ctx))
	closeTest(t, ctx, c, p, csA, csB)
}

func TestNackRequeueIncrementsDeliveryCount(t *testing.T) {
	ctx, c, p := openTest(t, clock.NewFake(time.Unix(0, 0)), driver.DestinationSpec{Name: "orders"})
	cs := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"orders"}, Effective: testCapsPtr()})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("retry")})
	first := receiveTest(t, cs)
	require.Equal(t, 0, first.DeliveryCount)
	require.NoError(t, first.Settle.Nack(ctx, driver.NackOptions{Requeue: true}))
	second := receiveTest(t, cs)
	require.Equal(t, 1, second.DeliveryCount)
	require.NoError(t, second.Settle.Ack(ctx))
	closeTest(t, ctx, c, p, cs)
}

func TestLagPauseAndResume(t *testing.T) {
	ctx, impl, p := openConn(t, clock.NewFake(time.Unix(0, 0)), driver.DestinationSpec{Name: "orders"})
	cs := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"orders"}, Effective: testCapsPtr()})
	require.NoError(t, cs.(driver.Pauser).Pause("orders"))
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("paused")})
	lag, err := cs.Lag(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), lag["orders"])
	requireNoDelivery(t, impl, cs)
	require.NoError(t, cs.(driver.Pauser).Resume("orders"))
	require.NoError(t, receiveTest(t, cs).Settle.Ack(ctx))
	closeTest(t, ctx, impl, p, cs)
}

func TestPauseResumeRejectsMixedDestinationsAtomically(t *testing.T) {
	ctx, impl, p := openConn(t, clock.NewFake(time.Unix(0, 0)),
		driver.DestinationSpec{Name: "orders"}, driver.DestinationSpec{Name: "refunds"})
	cs := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"orders", "refunds"}, Effective: testCapsPtr()})

	require.ErrorIs(t, cs.(driver.Pauser).Pause("orders", "missing"), driver.ErrDestinationMissing)
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders"})
	require.NoError(t, receiveTest(t, cs).Settle.Ack(ctx))

	require.NoError(t, cs.(driver.Pauser).Pause("orders"))
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders"})
	require.ErrorIs(t, cs.(driver.Pauser).Resume("orders", "missing"), driver.ErrDestinationMissing)
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "refunds"})
	msg := receiveTest(t, cs)
	require.Equal(t, "refunds", msg.Destination)
	require.NoError(t, msg.Settle.Ack(ctx))
	requireNoDelivery(t, impl, cs)

	require.NoError(t, cs.(driver.Pauser).Resume("orders"))
	require.NoError(t, receiveTest(t, cs).Settle.Ack(ctx))
	closeTest(t, ctx, impl, p, cs)
}

func TestStopRejectsOutstandingUntilSettled(t *testing.T) {
	ctx, c, p := openTest(t, clock.NewFake(time.Unix(0, 0)), driver.DestinationSpec{Name: "orders"})
	cs := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"orders"}, Effective: testCapsPtr()})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("outstanding")})
	msg := receiveTest(t, cs)
	err := cs.Stop(ctx)
	kind, classified := driver.Classify(err)
	require.True(t, classified)
	require.Equal(t, driver.KindFatal, kind)
	require.ErrorContains(t, err, "outstanding messages")
	require.ErrorIs(t, err, driver.ErrResourcesOutstanding)
	require.NoError(t, msg.Settle.Ack(ctx))
	closeTest(t, ctx, c, p, cs)
}

func TestPurgeResetsDispatchForLatestConsumer(t *testing.T) {
	clk := clock.NewFake(time.Unix(0, 0))
	ctx, impl, p := openConn(t, clk, driver.DestinationSpec{Name: "orders"})
	// Stop the pump so it cannot reset the stale cursor before the replacement publishes.
	impl.closeOnce.Do(func() { close(impl.done) })
	<-impl.pumpDone
	t.Cleanup(func() { _ = p.Close(ctx); _ = impl.Close(ctx) })
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("purged")})
	cs := mustConsumer(t, ctx, impl, driver.ConsumerConfig{
		Group: "latest", Destinations: []string{"orders"}, StartAt: driver.StartLatest, Prefetch: 1,
	})
	t.Cleanup(func() { _ = cs.Release(ctx) })
	purged, err := impl.Admin().(driver.Maintenance).Purge(ctx, "orders")
	require.NoError(t, err)
	require.Equal(t, int64(1), purged)
	clk.Advance(time.Second)
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("new"), Key: []byte("customer")})
	msg := receiveTest(t, cs)
	require.Equal(t, []byte("new"), msg.Body)
	require.Equal(t, clk.Now(), msg.EnqueuedAt)
	require.Equal(t, driver.EnqueueSourceBroker, msg.EnqueuedAtSource)
	require.Equal(t, []byte("customer"), msg.Key)
	require.NoError(t, msg.Settle.Ack(ctx))
}

func TestPruneGuards(t *testing.T) {
	ctx, c, p := openTest(t, clock.NewFake(time.Unix(0, 0)),
		driver.DestinationSpec{Name: "holds"}, driver.DestinationSpec{Name: "attached"}, driver.DestinationSpec{Name: "empty"})
	maint := c.Admin().(driver.Maintenance)
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "holds", Body: []byte("retained")})
	res, err := maint.Prune(ctx, []string{"holds"})
	require.NoError(t, err)
	require.Equal(t, "holds 1 message", res[0].Reason)

	cs := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"attached"}, Effective: testCapsPtr()})
	res, err = maint.Prune(ctx, []string{"attached"})
	require.NoError(t, err)
	require.Equal(t, "consumer attached", res[0].Reason)
	require.NoError(t, cs.Stop(ctx))

	res, err = maint.Prune(ctx, []string{"empty"})
	require.NoError(t, err)
	require.True(t, res[0].Deleted)
	_, err = c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{"empty"}, Effective: testCapsPtr()})
	require.ErrorIs(t, err, driver.ErrDestinationMissing)
	closeTest(t, ctx, c, p)
}

func TestOrphanScanWithAndWithoutScope(t *testing.T) {
	ctx, c, p := openTest(t, clock.NewFake(time.Unix(0, 0)),
		driver.DestinationSpec{Name: "owned.old"}, driver.DestinationSpec{Name: "outside"})
	for _, policy := range []driver.TopologyPolicy{0, driver.TopologyVerify} {
		diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{Policy: policy, Scope: []string{"owned."}})
		require.NoError(t, err)
		require.Len(t, diff.Orphaned, 1)
		require.Equal(t, "owned.old", diff.Orphaned[0].Name)
		require.Empty(t, diff.OrphanScanError)
	}
	diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{})
	require.NoError(t, err)
	require.Empty(t, diff.Orphaned)
	require.Equal(t, "TopologySpec.Scope is empty: not scanning for orphans", diff.OrphanScanError)
	closeTest(t, ctx, c, p)
}

func TestKeyAffinityAcrossTwoConsumers(t *testing.T) {
	ctx, c, p := openTest(t, clock.NewFake(time.Unix(0, 0)), driver.DestinationSpec{Name: "orders"})
	csA := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 2, Effective: testCapsPtr()})
	csB := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 2, Effective: testCapsPtr()})
	mustPublish(t, ctx, p,
		driver.OutboundMessage{Destination: "orders", Key: []byte("same"), Body: []byte("one")},
		driver.OutboundMessage{Destination: "orders", Key: []byte("same"), Body: []byte("two")},
	)
	var first driver.InboundMessage
	var owner driver.Consumer
	waitCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	select {
	case first = <-csA.Messages():
		owner = csA
	case first = <-csB.Messages():
		owner = csB
	case <-waitCtx.Done():
		t.Fatal("timed out waiting for key-affinity delivery")
	}
	second := receiveTest(t, owner)
	require.Equal(t, []byte("same"), first.Key)
	require.Equal(t, []byte("same"), second.Key)
	require.NoError(t, first.Settle.Ack(ctx))
	require.NoError(t, second.Settle.Ack(ctx))
	closeTest(t, ctx, c, p, csA, csB)
}

func TestExclusiveConsumerRejectsSecondAttachment(t *testing.T) {
	ctx, c, p := openTest(t, clock.NewFake(time.Unix(0, 0)), driver.DestinationSpec{Name: "orders"})
	for _, second := range []driver.Ordering{driver.OrderingKey, driver.OrderingNone} {
		cs := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"orders"}, Ordering: driver.OrderingKey, Effective: testCapsPtr()})
		_, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{"orders"}, Ordering: second, Effective: testCapsPtr()})
		require.Error(t, err)
		kind, classified := driver.Classify(err)
		require.True(t, classified)
		require.Equal(t, driver.KindFatal, kind)
		require.NoError(t, cs.Stop(ctx))
	}
	closeTest(t, ctx, c, p)
}

func TestPartitionOrderingKeepsOneMessageOutstandingPerGroup(t *testing.T) {
	ctx, c, p := openTest(t, clock.NewFake(time.Unix(0, 0)), driver.DestinationSpec{Name: "orders"})
	cfg := driver.ConsumerConfig{Group: "g", Destinations: []string{"orders"}, Ordering: driver.OrderingPartition, Prefetch: 4, Effective: testCapsPtr()}
	csA, csB := mustConsumer(t, ctx, c, cfg), mustConsumer(t, ctx, c, cfg)
	for _, key := range []string{"a", "b", "c"} {
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Key: []byte(key), Body: []byte(key)})
	}
	for _, want := range []string{"a", "b", "c"} {
		require.Equal(t, 1, len(csA.Messages())+len(csB.Messages()), "outstanding before %q is acknowledged", want)
		var message driver.InboundMessage
		select {
		case message = <-csA.Messages():
		case message = <-csB.Messages():
		}
		require.Equal(t, want, string(message.Body))
		require.NoError(t, message.Settle.Ack(ctx))
	}
	closeTest(t, ctx, c, p, csA, csB)
}

func TestStartFailsAfterTheDeliveryIsTakenBack(t *testing.T) {
	ctx, c, p := openTest(t, clock.NewFake(time.Unix(0, 0)), driver.DestinationSpec{Name: "orders"})
	cs := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 2, Effective: testCapsPtr()})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("one")})
	message := <-cs.Messages()
	require.NoError(t, message.Settle.(driver.Starter).Start())
	require.NoError(t, cs.Release(ctx))
	require.ErrorIs(t, message.Settle.(driver.Starter).Start(), driver.ErrDeliveryLost)
	closeTest(t, ctx, c, p)
}

// Nobody settles a lost delivery, so it must not hold its slot or keep Stop from finishing.
func TestLostDeliveryFreesItsSlot(t *testing.T) {
	clk := clock.NewFake(time.Unix(0, 0))
	ctx, c, p := openTest(t, clk, driver.DestinationSpec{Name: "orders"})
	raw := c.(*conn)
	cs, err := raw.newConsumer(ctx, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 1, Effective: testCapsPtr()}, time.Second)
	require.NoError(t, err)
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("one")})
	lost := <-cs.Messages()
	clk.Advance(2 * time.Second)
	again := <-cs.Messages()
	require.Equal(t, "one", string(again.Body))
	require.ErrorIs(t, lost.Settle.(driver.Starter).Start(), driver.ErrDeliveryLost)
	require.ErrorIs(t, lost.Settle.Ack(ctx), driver.ErrDeliveryLost)
	require.NoError(t, again.Settle.(driver.Starter).Start())
	require.NoError(t, again.Settle.Ack(ctx))
	closeTest(t, ctx, c, p, cs)
}

func TestExclusiveConsumerScopedToGroup(t *testing.T) {
	ctx, impl, p := openConn(t, clock.NewFake(time.Unix(0, 0)), driver.DestinationSpec{Name: "orders"})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Key: []byte("k1"), Body: []byte("fanout")})

	g1 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"orders"}, Ordering: driver.OrderingKey, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})
	g2 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g2", Destinations: []string{"orders"}, Ordering: driver.OrderingKey, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})
	g3 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g3", Destinations: []string{"orders"}, Ordering: driver.OrderingNone, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})

	// Same-group second consumer must still be rejected when either orders by key.
	_, err := impl.Consumer(ctx, driver.ConsumerConfig{Group: "g1", Destinations: []string{"orders"}, Ordering: driver.OrderingNone, Prefetch: 1, Effective: testCapsPtr()})
	require.Error(t, err)
	kind, classified := driver.Classify(err)
	require.True(t, classified)
	require.Equal(t, driver.KindFatal, kind)

	_, err = impl.Consumer(ctx, driver.ConsumerConfig{Group: "g3", Destinations: []string{"orders"}, Ordering: driver.OrderingKey, Prefetch: 1, Effective: testCapsPtr()})
	require.Error(t, err)
	kind, classified = driver.Classify(err)
	require.True(t, classified)
	require.Equal(t, driver.KindFatal, kind)

	// Each independent group receives the message.
	for _, cs := range []driver.Consumer{g1, g2, g3} {
		msg := receiveNow(t, impl, cs)
		require.Equal(t, "fanout", string(msg.Body))
		require.NoError(t, msg.Settle.Ack(ctx))
	}
	closeTest(t, ctx, impl, p, g1, g2, g3)
}
