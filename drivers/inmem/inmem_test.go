package inmem

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/testhook"
)

var _ driver.BacklogReader = (*consumer)(nil)

func testCaps() driver.Capabilities { return (Driver{}).Capabilities() }

func testCapsPtr() *driver.Capabilities {
	caps := testCaps()
	return &caps
}

func openTest(t *testing.T, clk clock.Clock, specs ...driver.DestinationSpec) (context.Context, driver.Conn, driver.Producer) {
	t.Helper()
	return openWithDriver(t, Driver{clock: clk}, specs...)
}

func openWithDriver(t *testing.T, d driver.Driver, specs ...driver.DestinationSpec) (context.Context, driver.Conn, driver.Producer) {
	t.Helper()
	ctx := context.Background()
	raw, err := d.Open(ctx, driver.Config{})
	require.NoError(t, err)
	_, err = raw.Admin().EnsureTopology(ctx, driver.TopologySpec{Destinations: specs})
	require.NoError(t, err)
	producer, err := raw.Producer(ctx, driver.ProducerConfig{})
	require.NoError(t, err)
	return ctx, raw, producer
}

func openConn(t *testing.T, clk clock.Clock, specs ...driver.DestinationSpec) (context.Context, *conn, driver.Producer) {
	t.Helper()
	ctx, raw, producer := openTest(t, clk, specs...)
	return ctx, raw.(*conn), producer
}

func mustConsumer(t *testing.T, ctx context.Context, c driver.Conn, cfg driver.ConsumerConfig) driver.Consumer {
	t.Helper()
	cs, err := c.Consumer(ctx, cfg)
	require.NoError(t, err)
	return cs
}

func mustPublish(t *testing.T, ctx context.Context, p driver.Producer, msgs ...driver.OutboundMessage) {
	t.Helper()
	require.NoError(t, p.Publish(ctx, msgs...))
}

func receiveNow(t *testing.T, c *conn, cs driver.Consumer) driver.InboundMessage {
	t.Helper()
	c.ReleaseDue()
	select {
	case msg, ok := <-cs.Messages():
		require.True(t, ok, "Messages must stay open while the consumer is live")
		return msg
	default:
		t.Fatal("no delivery was made")
		return driver.InboundMessage{}
	}
}

func requireNoDelivery(t *testing.T, c *conn, cs driver.Consumer) {
	t.Helper()
	c.ReleaseDue()
	select {
	case msg, ok := <-cs.Messages():
		if ok {
			t.Fatalf("unexpected extra delivery of %q", msg.Body)
		}
	default:
	}
}

func receiveTest(t *testing.T, cs driver.Consumer) driver.InboundMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	select {
	case msg := <-cs.Messages():
		return msg
	case <-ctx.Done():
		t.Fatal("timed out waiting for in-memory delivery")
		return driver.InboundMessage{}
	}
}

func closeTest(t *testing.T, ctx context.Context, c driver.Conn, p driver.Producer, consumers ...driver.Consumer) {
	t.Helper()
	for _, cs := range consumers {
		require.NoError(t, cs.Stop(ctx))
	}
	require.NoError(t, p.Close(ctx))
	require.NoError(t, c.Close(ctx))
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := clock.NewReal().Timer(timeout)
	defer deadline.Stop()
	ticker := clock.NewReal().Ticker(time.Millisecond)
	defer ticker.Stop()
	for !cond() {
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatal(msg)
		}
	}
}

func testBrokerConfig(service, instanceID string, drainTimeout, handlerGrace, closeTimeout time.Duration) brokerkit.Config {
	return brokerkit.Config{
		Env:        "test",
		Service:    service,
		InstanceID: instanceID,
		Broker: brokerkit.BrokerConfig{
			Driver:          "inmem",
			ConnectTimeout:  30 * time.Second,
			DefaultPrefetch: 64,
		},
		Topology: brokerkit.TopologyConfig{
			Policy:     brokerkit.TopologyDeclare,
			Priorities: []brokerkit.Priority{brokerkit.PriorityMedium},
		},
		Codec: brokerkit.CodecConfig{
			Default:        "json",
			MaxHeaderBytes: brokerkit.CoreMaxHeaderBytes,
			MaxBodyBytes:   1 << 20,
		},
		Lifecycle: brokerkit.LifecycleConfig{
			DrainTimeout:          drainTimeout,
			HandlerGrace:          handlerGrace,
			CloseTimeout:          closeTimeout,
			RebalanceDrainTimeout: 25 * time.Second,
		},
		Subscriptions: map[string]brokerkit.SubscriptionConfig{},
	}
}

func TestRoundTrip_PublishThenConsume(t *testing.T) {
	ctx, c, p := openTest(t, nil, driver.DestinationSpec{Name: "orders"})
	cs := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 1})
	want := driver.OutboundMessage{Destination: "orders", Key: []byte("order-1"), Body: []byte(`{"id":1}`)}
	mustPublish(t, ctx, p, want)
	got := <-cs.Messages()
	require.Equal(t, want.Body, got.Body)
	require.Equal(t, want.Key, got.Key)
	require.NoError(t, got.Settle.Ack(ctx))
	err := got.Settle.Ack(ctx)
	require.ErrorIs(t, err, driver.ErrAlreadySettled)
	_, classified := driver.Classify(err)
	require.True(t, classified)
	closeTest(t, ctx, c, p, cs)
}

func openBench(b *testing.B, clk clock.Clock, spec driver.DestinationSpec, count int) (context.Context, *conn, driver.Producer, driver.Consumer) {
	b.Helper()
	ctx := context.Background()
	raw, err := (Driver{clock: clk}).Open(ctx, driver.Config{})
	if err != nil {
		b.Fatal(err)
	}
	impl := raw.(*conn)
	if _, err := impl.Admin().EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{spec}}); err != nil {
		b.Fatal(err)
	}
	p, err := impl.Producer(ctx, driver.ProducerConfig{})
	if err != nil {
		b.Fatal(err)
	}
	cs, err := impl.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{spec.Name}, Prefetch: 1})
	if err != nil {
		b.Fatal(err)
	}
	backlog := make([]driver.OutboundMessage, count)
	for i := range backlog {
		backlog[i] = driver.OutboundMessage{Destination: spec.Name, Key: []byte("key"), Body: []byte("body")}
	}
	if count > 0 {
		if err := p.Publish(ctx, backlog...); err != nil {
			b.Fatal(err)
		}
	}
	return ctx, impl, p, cs
}

func closeBench(b *testing.B, ctx context.Context, c driver.Conn, p driver.Producer, cs driver.Consumer) {
	b.Helper()
	for _, err := range []error{cs.Release(ctx), p.Close(ctx), c.Close(ctx)} {
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDispatchBacklog(b *testing.B) {
	ctx, impl, p, cs := openBench(b, nil, driver.DestinationSpec{Name: "orders"}, 0)
	if err := p.Publish(ctx, driver.OutboundMessage{Destination: "orders", Body: []byte("held")}); err != nil {
		b.Fatal(err)
	}
	<-cs.Messages()
	backlog := make([]driver.OutboundMessage, 1024)
	for i := range backlog {
		backlog[i] = driver.OutboundMessage{Destination: "orders", Key: []byte("key"), Body: []byte("body")}
	}
	if err := p.Publish(ctx, backlog...); err != nil {
		b.Fatal(err)
	}
	impl.mu.Lock()
	b.ResetTimer()
	for range b.N {
		impl.dispatchLocked()
	}
	b.StopTimer()
	impl.mu.Unlock()
	closeBench(b, ctx, impl, p, cs)
}

func BenchmarkDispatchDueBacklog(b *testing.B) {
	for _, tc := range []struct {
		name  string
		reset bool
	}{{"cursor", false}, {"no-cursor", true}} {
		b.Run(tc.name, func(b *testing.B) {
			ctx, impl, p, cs := openBench(b, clock.NewFake(time.Unix(0, 0)), driver.DestinationSpec{Name: "orders", Delay: time.Hour}, 4096)
			impl.mu.Lock()
			dest := impl.destinations["orders"]
			b.ResetTimer()
			for range b.N {
				if tc.reset {
					dest.dispatchCursor = 0
				}
				impl.dispatchLocked()
			}
			b.StopTimer()
			impl.mu.Unlock()
			closeBench(b, ctx, impl, p, cs)
		})
	}
}

func TestDispatchDoesNotRescanBlockedBacklog(t *testing.T) {
	ctx, impl, p := openConn(t, nil, driver.DestinationSpec{Name: "orders"})
	cs := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 1})
	t.Cleanup(func() { _ = cs.Release(ctx); _ = p.Close(ctx); _ = impl.Close(ctx) })

	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("held")})
	held := <-cs.Messages()
	backlog := make([]driver.OutboundMessage, 256)
	for i := range backlog {
		backlog[i] = driver.OutboundMessage{Destination: "orders", Key: []byte("key"), Body: []byte("body")}
	}
	mustPublish(t, ctx, p, backlog...)

	impl.mu.Lock()
	dest := impl.destinations["orders"]
	dest.dispatchCursor = 0
	for range 4 {
		impl.dispatchLocked()
	}
	cursor, remaining := dest.dispatchCursor, len(dest.messages)
	impl.mu.Unlock()
	require.Zero(t, cursor)
	require.Equal(t, len(backlog), remaining)
	requireNoDelivery(t, impl, cs)

	require.NoError(t, held.Settle.Ack(ctx))
	next := <-cs.Messages()
	require.Equal(t, []byte("body"), next.Body)
	require.NoError(t, next.Settle.Ack(ctx))
}

func TestDispatchCursorSkipsDueBacklog(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	ctx, impl, p := openConn(t, fake, driver.DestinationSpec{Name: "orders", Delay: time.Hour})
	cs := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 1})
	t.Cleanup(func() { _ = cs.Release(ctx); _ = p.Close(ctx); _ = impl.Close(ctx) })

	backlog := make([]driver.OutboundMessage, 256)
	for i := range backlog {
		backlog[i] = driver.OutboundMessage{Destination: "orders", Body: []byte("body")}
	}
	mustPublish(t, ctx, p, backlog...)

	impl.mu.Lock()
	dest := impl.destinations["orders"]
	require.True(t, dest.hasEligibleConsumer())
	require.Equal(t, len(backlog), dest.dispatchCursor)
	impl.dispatchLocked()
	require.Equal(t, len(backlog), dest.dispatchCursor)
	impl.mu.Unlock()
	requireNoDelivery(t, impl, cs)

	fake.Advance(time.Hour)
	impl.ReleaseDue()
	got := <-cs.Messages()
	require.Equal(t, []byte("body"), got.Body)
	require.NoError(t, got.Settle.Ack(ctx))
}

func TestInboundMessage_EnqueuedAtAndBacklog(t *testing.T) {
	t.Run("publish-time", func(t *testing.T) {
		publishAt := time.Date(2026, time.January, 2, 3, 4, 5, 6, time.UTC)
		fake := clock.NewFake(publishAt)
		ctx, c, p := openWithDriver(t, testhook.Driver(fake), driver.DestinationSpec{Name: "orders"})
		cs := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"orders"}, Effective: testCapsPtr()})
		require.NoError(t, cs.(driver.Pauser).Pause("orders"))
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("one")})
		receiveAt := publishAt.Add(time.Minute)
		fake.Advance(time.Minute)
		require.NoError(t, cs.(driver.Pauser).Resume("orders"))

		msg := receiveTest(t, cs)
		require.Equal(t, publishAt, msg.EnqueuedAt)
		require.Equal(t, driver.EnqueueSourceBroker, msg.EnqueuedAtSource)
		require.Equal(t, receiveAt, msg.ReceivedAt)
		require.NoError(t, msg.Settle.Ack(ctx))
		closeTest(t, ctx, c, p, cs)
	})

	t.Run("deferred-keeps-publish-time", func(t *testing.T) {
		publishAt := time.Date(2026, time.February, 3, 4, 5, 6, 7, time.UTC)
		fake := clock.NewFake(publishAt)
		ctx, c, p := openWithDriver(t, testhook.Driver(fake), driver.DestinationSpec{Name: "orders", Delay: time.Hour})
		cs := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"orders"}, Effective: testCapsPtr()})
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("later")})
		fake.BlockUntil(1)
		fake.Advance(time.Hour)

		msg := receiveTest(t, cs)
		require.Equal(t, publishAt, msg.EnqueuedAt)
		require.Equal(t, driver.EnqueueSourceBroker, msg.EnqueuedAtSource)
		require.Equal(t, publishAt.Add(time.Hour), msg.ReceivedAt)
		require.NoError(t, msg.Settle.Ack(ctx))
		closeTest(t, ctx, c, p, cs)
	})

	t.Run("backlog-reports-lag-and-oldest-enqueue", func(t *testing.T) {
		firstAt := time.Date(2026, time.March, 4, 5, 6, 7, 8, time.UTC)
		fake := clock.NewFake(firstAt)
		ctx, c, p := openWithDriver(t, testhook.Driver(fake),
			driver.DestinationSpec{Name: "orders"},
			driver.DestinationSpec{Name: "empty"},
		)
		cs := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"orders", "empty"}, Effective: testCapsPtr()})
		require.NoError(t, cs.(driver.Pauser).Pause())
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("first")})
		fake.Advance(time.Minute)
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("second")})

		lag, err := cs.Lag(ctx)
		require.NoError(t, err)
		backlog, err := cs.(driver.BacklogReader).Backlog(ctx)
		require.NoError(t, err)
		require.Equal(t, lag["orders"], backlog["orders"].Lag)
		require.Equal(t, int64(2), backlog["orders"].Lag)
		require.Equal(t, firstAt, backlog["orders"].HeadEnqueuedAt)
		require.Equal(t, driver.EnqueueSourceBroker, backlog["orders"].HeadSource)
		require.Equal(t, int64(0), backlog["empty"].Lag)
		require.True(t, backlog["empty"].HeadEnqueuedAt.IsZero())
		require.Equal(t, driver.EnqueueSourceUnknown, backlog["empty"].HeadSource)
		closeTest(t, ctx, c, p, cs)
	})
}

func TestLagAndBacklog_AfterStopAndPruneReturnClassifiedError(t *testing.T) {
	requireMissing := func(t *testing.T, err error, op string) {
		t.Helper()
		require.ErrorIs(t, err, driver.ErrDestinationMissing)
		var driverErr *driver.Error
		require.ErrorAs(t, err, &driverErr)
		require.Equal(t, driver.KindNotFound, driverErr.Kind())
		require.Equal(t, op, driverErr.Op)
	}
	for _, tc := range []struct {
		name string
		call func(context.Context, driver.Consumer) error
	}{
		{"lag", func(ctx context.Context, cs driver.Consumer) error { _, err := cs.Lag(ctx); return err }},
		{"backlog", func(ctx context.Context, cs driver.Consumer) error {
			_, err := cs.(driver.BacklogReader).Backlog(ctx)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, c, p := openTest(t, clock.NewFake(time.Unix(0, 0)), driver.DestinationSpec{Name: "orders"})
			cs := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"orders"}, Effective: testCapsPtr()})
			require.NoError(t, cs.Stop(ctx))
			results, err := c.Admin().(driver.Maintenance).Prune(ctx, []string{"orders"})
			require.NoError(t, err)
			require.Len(t, results, 1)
			require.True(t, results[0].Deleted, "Prune must delete the stopped consumer's destination: %s", results[0].Reason)
			var callErr error
			require.NotPanics(t, func() { callErr = tc.call(ctx, cs) })
			requireMissing(t, callErr, tc.name)
			closeTest(t, ctx, c, p)
		})
	}
}

func TestHistoryBoundsAndClearOnDetach(t *testing.T) {
	t.Run("evicts-oldest-once-capped", func(t *testing.T) {
		ctx, impl, p := openConn(t, nil, driver.DestinationSpec{Name: "orders"})
		t.Cleanup(func() { _ = impl.Close(ctx) })
		cs := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 1})
		require.NoError(t, cs.(driver.Pauser).Pause("orders"))
		const overflow = 5
		total := maxDestinationHistory + overflow
		for range total {
			mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("x")})
		}
		impl.mu.Lock()
		entries := append([]*queuedMessage(nil), impl.history["orders"]...)
		impl.mu.Unlock()
		require.Len(t, entries, maxDestinationHistory)
		require.Equal(t, uint64(overflow+1), entries[0].sequence)
		require.Equal(t, uint64(total), entries[len(entries)-1].sequence)
	})

	t.Run("retained-on-detach-cleared-on-purge-and-prune", func(t *testing.T) {
		ctx, impl, p := openConn(t, nil, driver.DestinationSpec{Name: "orders"})
		t.Cleanup(func() { _ = p.Close(ctx); _ = impl.Close(ctx) })
		cs := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 1})
		require.NoError(t, cs.(driver.Pauser).Pause("orders"))
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("x")})
		impl.mu.Lock()
		before := len(impl.history["orders"])
		impl.mu.Unlock()
		require.Equal(t, 1, before)
		require.NoError(t, cs.Stop(ctx))
		impl.mu.Lock()
		afterDetach := len(impl.history["orders"])
		impl.mu.Unlock()
		require.Equal(t, 1, afterDetach)

		// A late-joining StartEarliest group receives the retained message.
		late := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "late", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest})
		got := receiveNow(t, impl, late)
		require.Equal(t, []byte("x"), got.Body)
		require.NoError(t, got.Settle.Ack(ctx))
		require.NoError(t, late.Stop(ctx))

		// History stays bounded and retained until Purge/Prune clears it.
		maint := impl.Admin().(driver.Maintenance)
		_, err := maint.Purge(ctx, "orders")
		require.NoError(t, err)
		impl.mu.Lock()
		afterPurge := impl.history["orders"]
		impl.mu.Unlock()
		require.Nil(t, afterPurge)

		// Repopulate, consume with existing group "late" so queue depth is 0
		// while history still retains "y", detach, then verify Prune clears history.
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("y")})
		late2 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "late", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest})
		require.NoError(t, receiveNow(t, impl, late2).Settle.Ack(ctx))
		require.NoError(t, late2.Stop(ctx))
		impl.mu.Lock()
		require.Len(t, impl.history["orders"], 1)
		impl.mu.Unlock()
		res, err := maint.Prune(ctx, []string{"orders"})
		require.NoError(t, err)
		require.Len(t, res, 1)
		require.True(t, res[0].Deleted, "Prune failed: %s", res[0].Reason)
		impl.mu.Lock()
		afterPrune := impl.history["orders"]
		impl.mu.Unlock()
		require.Nil(t, afterPrune)
	})
}

func TestSharedConn_CloseClassificationAndPerHandleResources(t *testing.T) {
	ctx := context.Background()
	shared := NewShared()
	h1, err := shared.Open(ctx, driver.Config{})
	require.NoError(t, err)
	h2, err := shared.Open(ctx, driver.Config{})
	require.NoError(t, err)
	_, err = h1.Admin().EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: "orders"}}})
	require.NoError(t, err)

	// Cancelled Close on a shared handle (refs == 2) must return a classified transient error.
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	err = h1.Close(cancelledCtx)
	var dErr *driver.Error
	require.ErrorAs(t, err, &dErr)
	require.Equal(t, driver.KindTransient, dErr.Kind())
	require.ErrorIs(t, err, context.Canceled)

	// Handle 1 opens a producer and consumer. Close on handle 1 must fail with
	// ErrResourcesOutstanding even while refs == 2.
	p1, err := h1.Producer(ctx, driver.ProducerConfig{})
	require.NoError(t, err)
	cs1 := mustConsumer(t, ctx, h1, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 1, Effective: testCapsPtr()})
	err = h1.Close(ctx)
	require.ErrorIs(t, err, driver.ErrResourcesOutstanding)
	require.ErrorAs(t, err, &dErr)
	require.Equal(t, driver.KindFatal, dErr.Kind())

	// Handle 2 holds no resources of its own, so closing handle 2 must succeed
	// even though handle 1 still holds open resources.
	require.NoError(t, h2.Close(ctx))

	// Re-open handle 2 so refs == 2 again. Closing only p1 still leaves cs1 open.
	h2, err = shared.Open(ctx, driver.Config{})
	require.NoError(t, err)
	require.NoError(t, p1.Close(ctx))
	// Double-closing p1 must not underflow handle 1's counter.
	require.NoError(t, p1.Close(ctx))
	err = h1.Close(ctx)
	require.ErrorIs(t, err, driver.ErrResourcesOutstanding)

	// Cancelled Stop/Release must not decrement handle 1's consumer counter.
	require.Error(t, cs1.Stop(cancelledCtx))
	require.Error(t, cs1.Release(cancelledCtx))
	err = h1.Close(ctx)
	require.ErrorIs(t, err, driver.ErrResourcesOutstanding)

	// Verify BacklogReader stays accessible through sharedConsumer.
	_, err = cs1.(driver.BacklogReader).Backlog(ctx)
	require.NoError(t, err)

	// Once cs1 is stopped (and double-stopped safely), handle 1 closes cleanly while h2 stays open.
	require.NoError(t, cs1.Stop(ctx))
	require.NoError(t, cs1.Stop(ctx))
	require.NoError(t, h1.Close(ctx))
	require.NoError(t, h2.Ping(ctx))
	require.NoError(t, h2.Close(ctx))
}

func TestSharedConn_ClosedHandleRejectsNewResources(t *testing.T) {
	ctx := context.Background()
	shared := NewShared()
	first, err := shared.Open(ctx, driver.Config{})
	require.NoError(t, err)
	second, err := shared.Open(ctx, driver.Config{})
	require.NoError(t, err)
	_, err = first.Admin().EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: "orders"}}})
	require.NoError(t, err)
	adm := first.Admin()
	require.NoError(t, first.Close(ctx))

	var dErr *driver.Error
	_, err = first.Producer(ctx, driver.ProducerConfig{})
	require.ErrorIs(t, err, driver.ErrResourcesOutstanding)
	require.ErrorAs(t, err, &dErr)
	require.Equal(t, driver.KindFatal, dErr.K)

	_, err = first.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{"orders"}})
	require.ErrorIs(t, err, driver.ErrResourcesOutstanding)
	require.ErrorAs(t, err, &dErr)
	require.Equal(t, driver.KindFatal, dErr.K)

	for _, op := range []error{
		func() error {
			_, e := adm.EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: "other"}}})
			return e
		}(),
		func() error {
			_, e := first.Admin().EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: "other"}}})
			return e
		}(),
		first.Ping(ctx),
	} {
		require.ErrorAs(t, op, &dErr)
		require.Equal(t, driver.KindTransient, dErr.K)
	}

	p, err := second.Producer(ctx, driver.ProducerConfig{})
	require.NoError(t, err)
	require.NoError(t, p.Close(ctx))
	require.NoError(t, second.Ping(ctx))
	require.Implements(t, (*driver.Maintenance)(nil), second.Admin())
	require.NoError(t, second.Close(ctx))
}

func TestSharedDriverRefcountsConnectionsAndKeepsDefaultIsolated(t *testing.T) {
	ctx := context.Background()
	shared := NewShared()
	first, err := shared.Open(ctx, driver.Config{})
	require.NoError(t, err)
	second, err := shared.Open(ctx, driver.Config{})
	require.NoError(t, err)
	_, err = first.Admin().EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: "shared.destination"}}})
	require.NoError(t, err)
	require.NoError(t, first.Close(ctx))
	_, err = second.Admin().DescribeTopology(ctx, []string{"shared.destination"})
	require.NoError(t, err)
	require.NoError(t, second.Close(ctx))

	iso1, err := (Driver{}).Open(ctx, driver.Config{})
	require.NoError(t, err)
	iso2, err := (Driver{}).Open(ctx, driver.Config{})
	require.NoError(t, err)
	_, err = iso1.Admin().EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: "isolated.destination"}}})
	require.NoError(t, err)
	_, err = iso2.Admin().DescribeTopology(ctx, []string{"isolated.destination"})
	require.ErrorIs(t, err, driver.ErrDestinationMissing)
	require.NoError(t, iso1.Close(ctx))
	require.NoError(t, iso2.Close(ctx))
}

func TestMinimalStrictPortabilityPreservesZeroCapabilities(t *testing.T) {
	ctx := context.Background()
	drv := Driver{minimal: true}
	strict := drv.Capabilities().Strict()
	require.Equal(t, driver.Capabilities{}, strict, "minimal strict profile must be all zero")

	// Direct driver contract: nil falls back to conn.caps, while &Capabilities{} is preserved.
	_, raw, p := openWithDriver(t, drv, driver.DestinationSpec{Name: "orders"})

	nilEffective := mustConsumer(t, ctx, raw, driver.ConsumerConfig{Group: "nil-caps", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest})
	lag, err := nilEffective.Lag(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(0), lag["orders"])

	zeroEffective := mustConsumer(t, ctx, raw, driver.ConsumerConfig{Group: "zero-caps", Destinations: []string{"orders"}, Prefetch: 1, StartAt: driver.StartEarliest, Effective: &strict})
	_, err = zeroEffective.Lag(ctx)
	require.ErrorIs(t, err, driver.ErrUnsupported, "all-zero Effective must not fall back to conn.caps.LagQueryable")

	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("hello")})
	msgNil := receiveNow(t, raw.(*conn), nilEffective)
	require.Equal(t, 0, msgNil.DeliveryCount, "nil Effective must fall back to conn.caps.NativeDeliveryCount (0 on first delivery)")
	require.NoError(t, msgNil.Settle.Ack(ctx))

	msgZero := receiveNow(t, raw.(*conn), zeroEffective)
	require.Equal(t, -1, msgZero.DeliveryCount, "all-zero Effective must not fall back to conn.caps.NativeDeliveryCount")
	require.NoError(t, msgZero.Settle.Ack(ctx))
	closeTest(t, ctx, raw, p, nilEffective, zeroEffective)

	// Core end-to-end: WithStrictPortability passes a non-nil pointer to all-zero Capabilities.
	var gotCfg driver.ConsumerConfig
	wrapper := &capturingMinimalDriver{
		Driver:     drv,
		onConsumer: func(cfg driver.ConsumerConfig) { gotCfg = cfg },
	}
	cfg := brokerkit.Config{
		Env:           "test",
		Service:       "orders",
		Broker:        brokerkit.BrokerConfig{Driver: "inmem"},
		Topology:      brokerkit.TopologyConfig{Policy: brokerkit.TopologyDeclare, Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}},
		Codec:         brokerkit.CodecConfig{Default: "json", MaxHeaderBytes: 1024, MaxBodyBytes: 4096},
		Lifecycle:     brokerkit.LifecycleConfig{DrainTimeout: 5 * time.Second, HandlerGrace: time.Second, CloseTimeout: time.Second},
		Subscriptions: map[string]brokerkit.SubscriptionConfig{},
	}
	client, err := brokerkit.New(ctx, cfg, brokerkit.WithDriver(wrapper), brokerkit.WithStrictPortability())
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close(ctx)) }()

	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name:           "minimal-worker",
		Topics:         []string{"orders.created"},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Second,
		Handlers: map[string]brokerkit.Handler{
			"orders.created": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error { return nil }),
		},
	})
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- runner.Run(runCtx) }()
	require.Eventually(t, func() bool { return len(wrapper.captured()) > 0 }, 5*time.Second, 10*time.Millisecond)
	cancel()
	require.NoError(t, <-done)
	gotCfg = wrapper.captured()[0]
	require.NotNil(t, gotCfg.Effective)
	require.Equal(t, driver.Capabilities{}, *gotCfg.Effective)
}

type capturingMinimalDriver struct {
	Driver
	onConsumer func(driver.ConsumerConfig)
	mu         sync.Mutex
	configs    []driver.ConsumerConfig
}

func (d *capturingMinimalDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	c, err := d.Driver.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &capturingMinimalConn{Conn: c, drv: d}, nil
}

func (d *capturingMinimalDriver) captured() []driver.ConsumerConfig {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]driver.ConsumerConfig, len(d.configs))
	copy(out, d.configs)
	return out
}

type capturingMinimalConn struct {
	driver.Conn
	drv *capturingMinimalDriver
}

func (c *capturingMinimalConn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	c.drv.mu.Lock()
	c.drv.configs = append(c.drv.configs, cfg)
	c.drv.mu.Unlock()
	if c.drv.onConsumer != nil {
		c.drv.onConsumer(cfg)
	}
	return c.Conn.Consumer(ctx, cfg)
}
