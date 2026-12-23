package inmem

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestDispatch_FullChannelDoesNotSkipOrBlockOtherGroup(t *testing.T) {
	ctx, impl, p := openConn(t, clock.NewFake(time.Unix(0, 0)),
		driver.DestinationSpec{Name: "orders"}, driver.DestinationSpec{Name: "refunds"})
	c1 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"orders", "refunds"}, Prefetch: 0, StartAt: driver.StartEarliest})
	c2 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g2", Destinations: []string{"refunds"}, Prefetch: 2, StartAt: driver.StartEarliest})

	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("o1")})
	mustPublish(t, ctx, p,
		driver.OutboundMessage{Destination: "refunds", Body: []byte("r1")},
		driver.OutboundMessage{Destination: "refunds", Body: []byte("r2")},
	)
	g2r1, g2r2 := receiveNow(t, impl, c2), receiveNow(t, impl, c2)
	require.Equal(t, "r1", string(g2r1.Body))
	require.Equal(t, "r2", string(g2r2.Body))
	require.NoError(t, g2r1.Settle.Ack(ctx))
	require.NoError(t, g2r2.Settle.Ack(ctx))

	g1o1, g1r1 := receiveNow(t, impl, c1), receiveNow(t, impl, c1)
	require.Equal(t, "o1", string(g1o1.Body))
	require.Equal(t, "r1", string(g1r1.Body))
	require.NoError(t, g1o1.Settle.Ack(ctx))
	require.NoError(t, g1r1.Settle.Ack(ctx))
	g1r2 := receiveNow(t, impl, c1)
	require.Equal(t, "r2", string(g1r2.Body))
	require.NoError(t, g1r2.Settle.Ack(ctx))
	closeTest(t, ctx, impl, p, c1, c2)
}

func TestDispatch_FullChannelDeliversDelayedMessageWhenDue(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	ctx, impl, p := openConn(t, fake,
		driver.DestinationSpec{Name: "immediate"}, driver.DestinationSpec{Name: "delayed", Delay: 5 * time.Second})
	cs := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"immediate", "delayed"}, Prefetch: 0, StartAt: driver.StartEarliest})
	mustPublish(t, ctx, p,
		driver.OutboundMessage{Destination: "immediate", Body: []byte("fill")},
		driver.OutboundMessage{Destination: "delayed", Body: []byte("later")},
	)
	fake.Advance(5 * time.Second)
	impl.ReleaseDue()
	impl.ReleaseDue()
	fill, delayed := receiveNow(t, impl, cs), receiveNow(t, impl, cs)
	require.Equal(t, "fill", string(fill.Body))
	require.Equal(t, "later", string(delayed.Body))
	require.NoError(t, fill.Settle.Ack(ctx))
	require.NoError(t, delayed.Settle.Ack(ctx))
	closeTest(t, ctx, impl, p, cs)
}

func TestDispatch_FullChannelInSameGroupDeliversToPeer(t *testing.T) {
	ctx, impl, p := openConn(t, clock.NewFake(time.Unix(0, 0)),
		driver.DestinationSpec{Name: "orders"}, driver.DestinationSpec{Name: "refunds"})
	c1 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"orders", "refunds"}, Prefetch: 0, StartAt: driver.StartEarliest})
	c2 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"refunds"}, Prefetch: 1, StartAt: driver.StartEarliest})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("o1")})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "refunds", Body: []byte("r1")})
	r1 := receiveNow(t, impl, c2)
	require.Equal(t, "r1", string(r1.Body))
	require.NoError(t, r1.Settle.Ack(ctx))
	o1 := receiveNow(t, impl, c1)
	require.Equal(t, "o1", string(o1.Body))
	require.NoError(t, o1.Settle.Ack(ctx))
	closeTest(t, ctx, impl, p, c1, c2)
}

func TestDeliveryState_IsolatedAcrossGroupsAndConsumers(t *testing.T) {
	t.Run("nack-requeue", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(100, 0))
		ctx, impl, p := openConn(t, fake, driver.DestinationSpec{Name: "orders"})
		g1 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})
		g2 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g2", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})
		require.NoError(t, g2.(driver.Pauser).Pause("orders"))
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("m1")})
		first := receiveNow(t, impl, g1)
		require.Equal(t, 0, first.DeliveryCount)
		fake.Advance(10 * time.Second)
		require.NoError(t, first.Settle.Nack(ctx, driver.NackOptions{Requeue: true}))
		retry := receiveNow(t, impl, g1)
		require.Equal(t, 1, retry.DeliveryCount)
		require.NoError(t, retry.Settle.Ack(ctx))
		impl.mu.Lock()
		require.True(t, impl.destinations["orders"].messages[0].due.IsZero())
		require.Equal(t, 0, impl.destinations["orders"].messages[0].deliveryCount)
		impl.mu.Unlock()
		require.NoError(t, g2.(driver.Pauser).Resume("orders"))
		g2Msg := receiveNow(t, impl, g2)
		require.Equal(t, 0, g2Msg.DeliveryCount)
		require.NoError(t, g2Msg.Settle.Ack(ctx))
		closeTest(t, ctx, impl, p, g1, g2)
	})

	t.Run("ack-deadline-expiry", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(200, 0))
		ctx, impl, p := openConn(t, fake, driver.DestinationSpec{Name: "orders"})
		g1, err := impl.newConsumer(ctx, driver.ConsumerConfig{Group: "g1", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()}, time.Second)
		require.NoError(t, err)
		g2 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g2", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})
		require.NoError(t, g2.(driver.Pauser).Pause("orders"))
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("m1")})
		require.Equal(t, 0, receiveNow(t, impl, g1).DeliveryCount)
		fake.Advance(2 * time.Second)
		impl.mu.Lock()
		impl.expireDeadlinesLocked()
		impl.dispatchLocked()
		impl.mu.Unlock()
		retry := receiveNow(t, impl, g1)
		require.Equal(t, 1, retry.DeliveryCount)
		require.NoError(t, retry.Settle.Ack(ctx))
		impl.mu.Lock()
		require.True(t, impl.destinations["orders"].messages[0].due.IsZero())
		impl.mu.Unlock()
		require.NoError(t, g2.(driver.Pauser).Resume("orders"))
		g2Msg := receiveNow(t, impl, g2)
		require.Equal(t, 0, g2Msg.DeliveryCount)
		require.NoError(t, g2Msg.Settle.Ack(ctx))
		closeTest(t, ctx, impl, p, g1, g2)
	})

	t.Run("ungrouped-consumers", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(300, 0))
		ctx, impl, p := openConn(t, fake, driver.DestinationSpec{Name: "orders"})
		u1 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})
		u2 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})
		require.NoError(t, u2.(driver.Pauser).Pause("orders"))
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("m1")})
		first := receiveNow(t, impl, u1)
		require.Equal(t, 0, first.DeliveryCount)
		require.NoError(t, u1.(driver.Pauser).Pause("orders"))
		fake.Advance(5 * time.Second)
		require.NoError(t, first.Settle.Nack(ctx, driver.NackOptions{Requeue: true}))
		require.NoError(t, u2.(driver.Pauser).Resume("orders"))
		u2Msg := receiveNow(t, impl, u2)
		require.Equal(t, 0, u2Msg.DeliveryCount)
		require.NoError(t, u2Msg.Settle.Ack(ctx))
		closeTest(t, ctx, impl, p, u1, u2)
	})

	t.Run("nack-does-not-clobber-other-group-future-due", func(t *testing.T) {
		start := time.Unix(400, 0)
		fake := clock.NewFake(start)
		ctx, impl, p := openConn(t, fake, driver.DestinationSpec{Name: "orders"})
		g1 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})
		g2 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g2", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})
		futureDue := start.Add(time.Hour)
		impl.mu.Lock()
		msg := &queuedMessage{
			message:  driver.OutboundMessage{Destination: "orders", Body: []byte("scheduled")},
			sequence: impl.nextMessage.Add(1),
			due:      futureDue,
			attempts: map[deliveryTarget]messageAttempt{{group: "g1"}: {due: start}},
		}
		impl.destinations["orders"].messages = append(impl.destinations["orders"].messages, msg)
		impl.dispatchLocked()
		impl.mu.Unlock()
		g1Msg := receiveNow(t, impl, g1)
		require.Equal(t, 0, g1Msg.DeliveryCount)
		requireNoDelivery(t, impl, g2)
		fake.Advance(time.Second)
		require.NoError(t, g1Msg.Settle.Nack(ctx, driver.NackOptions{Requeue: true}))
		g1Retry := receiveNow(t, impl, g1)
		require.Equal(t, 1, g1Retry.DeliveryCount)
		require.NoError(t, g1Retry.Settle.Ack(ctx))
		requireNoDelivery(t, impl, g2)
		impl.mu.Lock()
		require.Equal(t, futureDue, msg.due)
		impl.mu.Unlock()
		fake.Advance(time.Hour - time.Second)
		g2Msg := receiveNow(t, impl, g2)
		require.Equal(t, 0, g2Msg.DeliveryCount)
		require.NoError(t, g2Msg.Settle.Ack(ctx))
		closeTest(t, ctx, impl, p, g1, g2)
	})
}

func TestMessageComplete_UngroupedStartLatestDoesNotPinEarlierMessages(t *testing.T) {
	ctx, impl, p := openConn(t, clock.NewFake(time.Unix(0, 0)), driver.DestinationSpec{Name: "orders"})
	g1 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest})
	require.NoError(t, g1.(driver.Pauser).Pause("orders"))
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("before")})
	latest := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartLatest})
	requireNoDelivery(t, impl, latest)
	require.NoError(t, g1.(driver.Pauser).Resume("orders"))
	before := receiveNow(t, impl, g1)
	require.Equal(t, "before", string(before.Body))
	require.NoError(t, before.Settle.Ack(ctx))
	requireNoDelivery(t, impl, latest)
	impl.mu.Lock()
	require.Zero(t, len(impl.destinations["orders"].messages))
	impl.mu.Unlock()

	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("after")})
	g1After, latestAfter := receiveNow(t, impl, g1), receiveNow(t, impl, latest)
	require.Equal(t, "after", string(g1After.Body))
	require.Equal(t, "after", string(latestAfter.Body))
	require.NoError(t, g1After.Settle.Ack(ctx))
	require.NoError(t, latestAfter.Settle.Ack(ctx))
	require.NoError(t, g1.Stop(ctx))
	require.NoError(t, latest.Stop(ctx))
	res, err := impl.Admin().(driver.Maintenance).Prune(ctx, []string{"orders"})
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.True(t, res[0].Deleted, "destination must be prunable: %s", res[0].Reason)
	closeTest(t, ctx, impl, p)
}

func TestConsumer_DeduplicatesDestinationsAndDetachesAllOccurrences(t *testing.T) {
	ctx, impl, p := openConn(t, clock.NewFake(time.Unix(0, 0)),
		driver.DestinationSpec{Name: "orders"}, driver.DestinationSpec{Name: "refunds"})
	cs := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"orders", "orders", "refunds", "orders"}, Prefetch: 1})
	impl.mu.Lock()
	require.Len(t, impl.destinations["orders"].order, 1)
	require.Len(t, impl.destinations["refunds"].order, 1)
	impl.destinations["orders"].order = append(impl.destinations["orders"].order, cs.(*consumer))
	impl.mu.Unlock()
	require.NoError(t, cs.Stop(ctx))
	impl.mu.Lock()
	require.Empty(t, impl.destinations["orders"].order)
	require.Empty(t, impl.destinations["orders"].consumers)
	require.Empty(t, impl.destinations["refunds"].order)
	require.Empty(t, impl.destinations["refunds"].consumers)
	impl.mu.Unlock()
	res, err := impl.Admin().(driver.Maintenance).Prune(ctx, []string{"orders", "refunds"})
	require.NoError(t, err)
	for _, r := range res {
		require.True(t, r.Deleted, "destination %s must be deleted: %s", r.Name, r.Reason)
	}
	closeTest(t, ctx, impl, p)
}

func TestSharedConn_ConcurrentCloseAndAdmission(t *testing.T) {
	ctx := context.Background()
	shared := NewShared()
	for range 200 {
		h, err := shared.Open(ctx, driver.Config{})
		require.NoError(t, err)
		_, err = h.Admin().EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: "orders"}}})
		require.NoError(t, err)
		var (
			wg       sync.WaitGroup
			closeErr error
			prod     driver.Producer
			prodErr  error
			cons     driver.Consumer
			consErr  error
		)
		wg.Add(4)
		go func() { defer wg.Done(); closeErr = h.Close(ctx) }()
		go func() { defer wg.Done(); prod, prodErr = h.Producer(ctx, driver.ProducerConfig{}) }()
		go func() {
			defer wg.Done()
			cons, consErr = h.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{"orders"}})
		}()
		go func() { defer wg.Done(); _ = h.Ping(ctx) }()
		wg.Wait()
		if closeErr == nil {
			require.Error(t, prodErr)
			require.Error(t, consErr)
			continue
		}
		require.ErrorIs(t, closeErr, driver.ErrResourcesOutstanding)
		if prod != nil {
			require.NoError(t, prod.Close(ctx))
		}
		if cons != nil {
			require.NoError(t, cons.Stop(ctx))
		}
		require.NoError(t, h.Close(ctx))
	}
}

func TestLagAndBacklog_PerGroupAndStartLatest(t *testing.T) {
	assertState := func(t *testing.T, ctx context.Context, cs driver.Consumer, wantLag int64, wantAt time.Time, wantSrc driver.EnqueueSource) {
		t.Helper()
		lag, err := cs.Lag(ctx)
		require.NoError(t, err)
		require.Equal(t, wantLag, lag["orders"])
		bl, err := cs.(driver.BacklogReader).Backlog(ctx)
		require.NoError(t, err)
		require.Equal(t, wantLag, bl["orders"].Lag)
		require.Equal(t, wantAt, bl["orders"].HeadEnqueuedAt)
		require.Equal(t, wantSrc, bl["orders"].HeadSource)
	}
	t0 := time.Date(2026, time.April, 1, 10, 0, 0, 0, time.UTC)
	fake := clock.NewFake(t0)
	ctx, impl, p := openConn(t, fake, driver.DestinationSpec{Name: "orders"})
	g1 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})
	g2 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g2", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: testCapsPtr()})
	require.NoError(t, g2.(driver.Pauser).Pause("orders"))
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("m1")})
	require.NoError(t, receiveNow(t, impl, g1).Settle.Ack(ctx))

	t1 := t0.Add(time.Minute)
	fake.Advance(time.Minute)
	require.NoError(t, g1.(driver.Pauser).Pause("orders"))
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("m2")})
	g3 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g3", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartLatest, Effective: testCapsPtr()})
	latest := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartLatest, Effective: testCapsPtr()})

	assertState(t, ctx, g1, 1, t1, driver.EnqueueSourceBroker)
	assertState(t, ctx, g2, 2, t0, driver.EnqueueSourceBroker)
	assertState(t, ctx, g3, 0, time.Time{}, driver.EnqueueSourceUnknown)
	assertState(t, ctx, latest, 0, time.Time{}, driver.EnqueueSourceUnknown)

	t2 := t1.Add(time.Minute)
	fake.Advance(time.Minute)
	require.NoError(t, g3.(driver.Pauser).Pause("orders"))
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("m3")})
	assertState(t, ctx, g3, 1, t2, driver.EnqueueSourceBroker)

	for _, cs := range []driver.Consumer{g1, g2, g3} {
		require.NoError(t, cs.(driver.Pauser).Resume("orders"))
	}
	for _, cs := range []driver.Consumer{g1, g2, g3, latest} {
		for {
			select {
			case msg := <-cs.Messages():
				require.NoError(t, msg.Settle.Ack(ctx))
			default:
				goto next
			}
		}
	next:
	}
	closeTest(t, ctx, impl, p, g1, g2, g3, latest)
}
