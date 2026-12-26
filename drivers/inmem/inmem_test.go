package inmem

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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

// receiveNow takes one delivery without waiting. The call that makes a message eligible
// (publish, attach, settle, release) also dispatches it, so a delivery is either buffered
// already or was never made. That keeps the tests about counts, not timing.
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

// requireNoDelivery runs another dispatch pass and fails if it makes a delivery.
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
	for range 4 {
		impl.dispatchLocked()
	}
	remaining := len(dest.messages)
	impl.mu.Unlock()
	require.Equal(t, len(backlog), remaining)
	requireNoDelivery(t, impl, cs)

	require.NoError(t, held.Settle.Ack(ctx))
	next := <-cs.Messages()
	require.Equal(t, []byte("body"), next.Body)
	require.NoError(t, next.Settle.Ack(ctx))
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
		// Paused, so nothing is dispatched: the history bound must not depend on draining.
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

type countingClock struct {
	clock.Clock
	timers atomic.Int64
}

func (c *countingClock) Timer(d time.Duration) clock.Timer {
	c.timers.Add(1)
	return c.Clock.Timer(d)
}

func TestDelayedDelivery_WaitsWithoutBurningCPU(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := &countingClock{Clock: clock.NewReal()}
		ctx, c, p := openTest(t, clk, driver.DestinationSpec{Name: "delayed", Delay: 50 * time.Millisecond})
		cs := mustConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{"delayed"}, Effective: testCapsPtr()})
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "delayed", Body: []byte("later")})
		msg := receiveTest(t, cs)
		require.Equal(t, []byte("later"), msg.Body)
		require.LessOrEqual(t, clk.timers.Load(), int64(4))
		require.NoError(t, msg.Settle.Ack(ctx))
		// Closing must not wait for a message that is not due yet.
		require.NoError(t, cs.Stop(ctx))
		mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "delayed"})
		synctest.Wait()
		closeTest(t, ctx, c, p)
	})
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

func (c *conn) failNextAckForTest() {
	c.mu.Lock()
	c.failNextAck = true
	c.mu.Unlock()
}

func (c *conn) failNextNackForTest() {
	c.mu.Lock()
	c.failNextNack = true
	c.mu.Unlock()
}

func (c *conn) settlementFailureCountsForTest() (ack, nack uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ackFailures, c.nackFailures
}

type settlementDriver struct {
	conn *conn
}

func (*settlementDriver) Name() string                      { return "inmem" }
func (*settlementDriver) Capabilities() driver.Capabilities { return testCaps() }

func (d *settlementDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	raw, err := (Driver{}).Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	d.conn = raw.(*conn)
	return raw, nil
}

func newSettlementClient(t *testing.T, d driver.Driver, drainTimeout, handlerGrace time.Duration, opts ...brokerkit.Option) *brokerkit.Client {
	t.Helper()
	cfg := testBrokerConfig("settlement", "settlement-test", drainTimeout, handlerGrace, time.Second)
	cfg.Broker.DefaultPrefetch = 1
	allOpts := append([]brokerkit.Option{
		brokerkit.WithDriver(d),
		brokerkit.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	}, opts...)
	client, err := brokerkit.New(context.Background(), cfg, allOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
}

func newSettlementRunner(t *testing.T, handler func(context.Context, *brokerkit.Event) error) (*brokerkit.Client, *brokerkit.Runner, *conn) {
	t.Helper()
	d := &settlementDriver{}
	client := newSettlementClient(t, d, 500*time.Millisecond, 499*time.Millisecond)
	runner, err := client.Subscribe(context.Background(), settlementSubscription(handler))
	require.NoError(t, err)
	return client, runner, d.conn
}

func settlementSubscription(handler func(context.Context, *brokerkit.Event) error) brokerkit.Subscription {
	return brokerkit.Subscription{
		Name:           "orders",
		Topics:         []string{"orders.created"},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: 20 * time.Millisecond,
		Handlers: map[string]brokerkit.Handler{
			"orders.created.v1": brokerkit.HandlerFunc(handler),
		},
	}
}

func runSettlementRunner(runner *brokerkit.Runner) <-chan error {
	done := make(chan error, 1)
	go func() { done <- runner.Run(context.Background()) }()
	return done
}

func runSettlementRunnerWithCancel(runner *brokerkit.Runner) (<-chan error, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	return done, cancel
}

func publishSettlementEvent(t *testing.T, client *brokerkit.Client, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var last error
	waitUntil(t, time.Second, func() bool {
		_, last = client.Publisher().Publish(ctx, "orders.created.v1", map[string]string{"id": id})
		return last == nil
	}, "publish "+id)
}

func waitSettlementSignal(t *testing.T, sig <-chan struct{}, msg string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	select {
	case <-sig:
	case <-ctx.Done():
		t.Fatal(msg)
	}
}

func waitSettlementCount(t *testing.T, calls *atomic.Int32, want int32, msg string) {
	t.Helper()
	waitUntil(t, time.Second, func() bool { return calls.Load() >= want }, msg)
}

func waitSettlementFailure(t *testing.T, c *conn, wantAck, wantNack uint64) {
	t.Helper()
	waitUntil(t, time.Second, func() bool {
		ack, nack := c.settlementFailureCountsForTest()
		return ack >= wantAck && nack >= wantNack
	}, "settlement failure count did not reach expected threshold")
}

func TestRunnerRecoversFromInjectedAckFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handled := make(chan struct{})
		client, runner, c := newSettlementRunner(t, func(context.Context, *brokerkit.Event) error {
			select {
			case <-handled:
			default:
				close(handled)
			}
			return nil
		})
		c.failNextAckForTest()
		runDone, cancelRun := runSettlementRunnerWithCancel(runner)
		publishSettlementEvent(t, client, "ack-failure")
		waitSettlementSignal(t, handled, "handler did not run")
		waitSettlementFailure(t, c, 1, 0)
		waitInmemOutstandingZero(t, c)
		cancelRun()
		require.NoError(t, <-runDone)
		require.NoError(t, runner.Drain(context.Background()))
		ackF, nackF := c.settlementFailureCountsForTest()
		require.Equal(t, uint64(1), ackF)
		require.Zero(t, nackF)
		require.NoError(t, client.Close(context.Background()))
	})
}

func TestRunnerRecoversFromInjectedNackFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		client, runner, c := newSettlementRunner(t, func(context.Context, *brokerkit.Event) error {
			select {
			case <-started:
			default:
				close(started)
			}
			<-release
			return nil
		})
		c.failNextNackForTest()
		runDone := runSettlementRunner(runner)
		publishSettlementEvent(t, client, "nack-failure")
		waitSettlementSignal(t, started, "handler did not start")
		require.NoError(t, runner.Drain(context.Background()))
		require.NoError(t, <-runDone)
		close(release)
		ackF, nackF := c.settlementFailureCountsForTest()
		require.Zero(t, ackF)
		require.Equal(t, uint64(1), nackF)
		require.NoError(t, client.Close(context.Background()))
	})
}

// graceClock reports when a timer of one specific duration is armed. Counting timers would
// not do: the runner arms others, and a count cannot tell which one appeared.
type graceClock struct {
	*clock.Fake
	delay time.Duration
	armed chan struct{}
	once  sync.Once
}

func (c *graceClock) Timer(d time.Duration) clock.Timer {
	if d == c.delay {
		c.once.Do(func() { close(c.armed) })
	}
	return c.Fake.Timer(d)
}

// TestDrainCompletesWithoutFiringTheHandlerGraceTimer proves that Drain costs the work and
// not the grace delay. Finishing the runner is what ends Drain's timers, so a runner that
// waited for them first would wait for itself until the delay was spent. The clock never
// advances, so such a Drain fails on its context deadline. The handler is released only
// after the timer is armed, so the runner cannot finish before the timer exists.
func TestDrainCompletesWithoutFiringTheHandlerGraceTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			drainTimeout = 2 * time.Second
			handlerGrace = 200 * time.Millisecond
		)
		clk := &graceClock{Fake: clock.NewFake(time.Unix(0, 0)), delay: drainTimeout - handlerGrace, armed: make(chan struct{})}
		client := newSettlementClient(t, &settlementDriver{}, drainTimeout, handlerGrace, testhook.ClientOption(clk).(brokerkit.Option))
		started, release := make(chan struct{}), make(chan struct{})
		sub := settlementSubscription(func(context.Context, *brokerkit.Event) error {
			close(started)
			<-release
			return nil
		})
		sub.HandlerTimeout = time.Second
		runner, err := client.Subscribe(context.Background(), sub)
		require.NoError(t, err)

		runDone := runSettlementRunner(runner)
		publishSettlementEvent(t, client, "drain-grace")
		<-started

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		drainDone := make(chan error, 1)
		go func() { drainDone <- runner.Drain(ctx) }()

		<-clk.armed
		close(release)
		require.NoError(t, <-drainDone, "Drain did not finish while its grace timer was still unfired")
		<-runDone
	})
}

type reconnectDriver struct {
	conn   *conn
	shared driver.Conn
	opens  int
}

type reconnectConn struct{ driver.Conn }

func (*reconnectDriver) Name() string                      { return "inmem" }
func (*reconnectDriver) Capabilities() driver.Capabilities { return testCaps() }
func (*reconnectConn) Close(context.Context) error         { return nil }

func (d *reconnectDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	d.opens++
	if d.shared != nil {
		return d.shared, nil
	}
	raw, err := (Driver{}).Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	d.conn = raw.(*conn)
	d.shared = &reconnectConn{Conn: raw}
	return d.shared, nil
}

func TestRunnerRedeliversAbandonedMessageAfterReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		var calls atomic.Int32
		d := &reconnectDriver{}
		newRunner := func(h func(context.Context, *brokerkit.Event) error) (*brokerkit.Client, *brokerkit.Runner, *conn) {
			client := newSettlementClient(t, d, 500*time.Millisecond, 499*time.Millisecond)
			runner, err := client.Subscribe(context.Background(), settlementSubscription(h))
			require.NoError(t, err)
			return client, runner, d.conn
		}

		client, first, c := newRunner(func(context.Context, *brokerkit.Event) error {
			if calls.Add(1) == 1 {
				close(started)
				<-release
			}
			return nil
		})
		firstDone := runSettlementRunner(first)
		publishSettlementEvent(t, client, "reconnect")
		waitSettlementSignal(t, started, "first handler did not start")
		require.NoError(t, first.Drain(context.Background()))
		require.NoError(t, <-firstDone)
		close(release)
		require.NoError(t, client.Close(context.Background()))

		secondClient, second, secondConn := newRunner(func(context.Context, *brokerkit.Event) error {
			calls.Add(1)
			return nil
		})
		require.Same(t, c, secondConn)
		require.Equal(t, 2, d.opens)
		runSettlementRunner(second)
		waitSettlementCount(t, &calls, 2, "message was not redelivered after reconnect")
		waitInmemOutstandingZero(t, secondConn)
		require.NoError(t, secondClient.Close(context.Background()))
		require.NoError(t, c.Close(context.Background()))
	})
}

func waitInmemOutstandingZero(t *testing.T, c *conn) {
	t.Helper()
	waitUntil(t, time.Second, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		for cs := range c.consumers {
			if cs.outstanding > 0 {
				return false
			}
		}
		return true
	}, "in-memory outstanding messages did not reach zero")
}

// successorFamilyDriver exposes the raw conn, so the test can see the consumer attach.
type successorFamilyDriver struct {
	Driver
	conn *conn
}

func (d *successorFamilyDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	opened, err := d.Driver.Open(ctx, cfg)
	if err == nil {
		d.conn, _ = opened.(*conn)
	}
	return opened, err
}

// TestDeadLetterSuccessorReachesTheDeclaredConsumerFamily publishes a foreign event type
// onto orders.created. It must dead-letter into the orders.created family. Deriving the
// successor topic from the event type would target the undeclared payments.charged family,
// which this broker refuses instead of creating, so the delivery would never settle.
func TestDeadLetterSuccessorReachesTheDeclaredConsumerFamily(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		broker := &successorFamilyDriver{}
		cfg := testBrokerConfig("orders", "", 5*time.Second, time.Second, time.Second)
		cfg.Broker.ConnectTimeout = 5 * time.Second
		cfg.Broker.DefaultPrefetch = 8
		cfg.Lifecycle.RebalanceDrainTimeout = time.Second
		client, err := brokerkit.New(ctx, cfg, brokerkit.WithDriver(broker), brokerkit.WithPublishTopics("orders.created"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close(context.Background()) })

		deadLettered := make(chan brokerkit.DeadLettered, 4)
		runner, err := client.Subscribe(ctx, brokerkit.Subscription{
			Name:       "orders",
			Topics:     []string{"orders.created"},
			Priorities: []brokerkit.Priority{brokerkit.PriorityMedium},
			Retry:      brokerkit.RetryConfig{MaxAttempts: 1},
			OnDeadLetter: func(_ context.Context, dl brokerkit.DeadLettered) {
				deadLettered <- dl
			},
			Handlers: map[string]brokerkit.Handler{
				"payments.charged.v2": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
					return errors.New("terminal handler failure")
				}),
			},
			HandlerTimeout: time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		runDone := make(chan error, 1)
		go func() { runDone <- runner.Run(ctx) }()

		waitUntil(t, 10*time.Second, func() bool {
			broker.conn.mu.Lock()
			defer broker.conn.mu.Unlock()
			dest := broker.conn.destinations["brokerkit.test.orders.created.medium"]
			return dest != nil && len(dest.consumers) > 0
		}, "the runner never attached its consumer")

		if _, err := client.Publisher().Publish(ctx, "payments.charged.v2", map[string]string{"id": "1"}, brokerkit.WithTopic("orders.created")); err != nil {
			t.Fatalf("Publish() error = %v", err)
		}
		watchdog := clock.NewReal().Timer(10 * time.Second)
		defer watchdog.Stop()
		select {
		case dl := <-deadLettered:
			const want = "brokerkit.test.orders.created.dlq.orders"
			if dl.Destination != want {
				t.Fatalf("dead-letter destination = %q, want %q", dl.Destination, want)
			}
		case err := <-runDone:
			t.Fatalf("runner stopped before the dead-letter hand-off: %v", err)
		case <-watchdog.C:
			t.Fatal("no DeadLettered notification arrived")
		}
	})
}
