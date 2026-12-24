package rabbitmq

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/wire"
)

func TestInboundMessageReceivedAtIsReceiptTime(t *testing.T) {
	receiptAt := time.Date(2030, time.January, 2, 3, 4, 5, 6, time.UTC)
	timestamp := receiptAt.Add(-time.Hour)
	c := &consumer{clock: clock.NewFake(receiptAt)}
	msg := c.inboundMessage("orders", amqp.Delivery{
		Timestamp: timestamp,
		Headers: amqp.Table{
			"cloudEvents:specversion": "1.0", "cloudEvents:id": "event-1",
			"cloudEvents:source": "/test", "cloudEvents:type": "test.event",
		},
	}, nil, false, false)
	if !msg.ReceivedAt.Equal(receiptAt) {
		t.Fatalf("ReceivedAt = %s, want %s", msg.ReceivedAt, receiptAt)
	}
	var timeHeader string
	for _, h := range msg.Headers {
		if h.Key == "time" {
			timeHeader = string(h.Value)
			break
		}
	}
	if got, err := time.Parse(time.RFC3339Nano, timeHeader); err != nil || !got.Equal(timestamp) {
		t.Fatalf("time header = %q (err=%v), want %s", timeHeader, err, timestamp)
	}
	if msg = c.inboundMessage("orders", amqp.Delivery{}, nil, false, false); !msg.ReceivedAt.Equal(receiptAt) {
		t.Fatalf("zero-timestamp ReceivedAt = %s, want %s", msg.ReceivedAt, receiptAt)
	}
}

func TestAMQPHeadersDecodeAndFallbacks(t *testing.T) {
	for _, val := range []any{
		nil, true, int(1), int8(-2), int16(-3), int32(-4), int64(-5),
		uint(6), uint8(7), uint16(8), uint32(9), uint64(10),
		float32(1.5), float64(2.5),
		amqp.Decimal{Scale: 2, Value: 12345},
		"value", []byte("bytes"), time.Date(2026, 8, 5, 11, 0, 0, 0, time.UTC),
		amqp.Table{"nested": "value"},
		[]any{true, int32(2), "three"},
	} {
		h := amqpHeaders(amqp.Delivery{Headers: amqp.Table{"cloudEvents:typed": val}})
		if len(h) != 1 || h[0].Key != "typed" {
			t.Fatalf("amqpHeaders(%T) = %+v", val, h)
		}
	}
	got := amqpHeaders(amqp.Delivery{
		Headers: amqp.Table{
			"x-delivery-count": int64(2), "x-brokerkit-partition-key": "k1",
			"cloudEvents:z-extra": "last", "cloudEvents:" + wire.Time: "2026-08-05T11:22:33.123456789Z",
			"cloudEvents:a-extra": []byte("first"), "cloudEvents:" + wire.ID: "header-id",
		},
		MessageId: "prop-id", Type: "orders.created", ContentType: "application/json",
		CorrelationId: "corr-1", Timestamp: time.Date(2026, 8, 5, 11, 22, 33, 0, time.UTC),
	})
	want := []driver.Header{
		{Key: "a-extra", Value: []byte("first")},
		{Key: wire.CorrelationID, Value: []byte("corr-1")},
		{Key: wire.DataContentType, Value: []byte("application/json")},
		{Key: wire.ID, Value: []byte("header-id")},
		{Key: wire.Time, Value: []byte("2026-08-05T11:22:33.123456789Z")},
		{Key: wire.Type, Value: []byte("orders.created")},
		{Key: "z-extra", Value: []byte("last")},
	}
	if len(got) != len(want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i].Key != want[i].Key || string(got[i].Value) != string(want[i].Value) {
			t.Fatalf("headers[%d] = {%q, %q}, want {%q, %q}", i, got[i].Key, got[i].Value, want[i].Key, want[i].Value)
		}
	}
}

type teardownJoin struct {
	name  string
	group func(*consumer) *sync.WaitGroup
}

func teardownJoins() []teardownJoin {
	return []teardownJoin{
		{"readers", func(c *consumer) *sync.WaitGroup { return &c.readers }},
		{"forwarders", func(c *consumer) *sync.WaitGroup { return &c.forward }},
		{"watchers", func(c *consumer) *sync.WaitGroup { return &c.events }},
	}
}

func messagesClosed(c *consumer) bool {
	select {
	case _, ok := <-c.Messages():
		return !ok
	default:
		return false
	}
}

// Each case blocks one of the three teardown joins, so nothing else can hold Release back.
func TestReleaseBoundsEachTeardownJoinAndLeavesNoLeak(t *testing.T) {
	for _, join := range teardownJoins() {
		t.Run(join.name, func(t *testing.T) {
			c := newForwarderTestConsumer()
			group := join.group(c)
			release, exited := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			group.Go(func() { <-release; close(exited) })

			ctx, cancel := context.WithCancel(context.Background())
			result := make(chan error, 1)
			go func() { result <- c.Release(ctx) }()
			waitForwarderState(t, "Release to start", func() bool {
				c.mu.Lock()
				defer c.mu.Unlock()
				return c.state >= teardownStopped
			})
			cancel()
			err := teardownResult(t, result)
			if kind, ok := driver.Classify(err); !errors.Is(err, context.Canceled) || !ok || kind != driver.KindTransient {
				t.Fatalf("Release() = %v (kind=%v, ok=%t), want transient canceled", err, kind, ok)
			}
			select {
			case <-exited:
				t.Fatal("goroutine exited before release")
			default:
			}
			unblock()
			joined := make(chan struct{})
			go func() { group.Wait(); close(joined) }()
			select {
			case <-joined:
			case <-time.After(2 * time.Second):
				t.Fatal("goroutine did not exit after release")
			}
		})
	}
}

// A Release that timed out must leave the consumer registered and Messages open. If the retry
// reported a release that never happened, the connection's Close would meet an outstanding
// consumer.
func TestReleaseRetriesTheTeardownAfterAFailedAttempt(t *testing.T) {
	c := newForwarderTestConsumer()
	c.conn.active = map[*consumer]struct{}{c: {}}
	c.forward.Add(1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := c.Release(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Release() = %v, want context.DeadlineExceeded", err)
	}
	assertTeardownState(t, c, false)
	c.forward.Done()
	if err := c.Release(context.Background()); err != nil {
		t.Fatalf("retried Release() = %v", err)
	}
	assertTeardownState(t, c, true)
}

func TestReleaseBoundsLaneCloseAndRetriesIt(t *testing.T) {
	c := newForwarderTestConsumer()
	c.conn.active = map[*consumer]struct{}{c: {}}
	testLane := &lane{owner: c, destination: "pending-close"}
	c.lanes = []*lane{testLane}
	started, allowClose := make(chan struct{}), make(chan struct{})
	var startOnce, closeOnce sync.Once
	var starts atomic.Int32
	unblock := func() { closeOnce.Do(func() { close(allowClose) }) }
	t.Cleanup(unblock)
	c.channelCloseHook = func(got *lane) error {
		if got != testLane {
			t.Errorf("close hook lane = %p, want %p", got, testLane)
		}
		starts.Add(1)
		startOnce.Do(func() { close(started) })
		<-allowClose
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- c.Release(ctx) }()
	awaitTeardownSignal(t, started, result, "Release lane close")
	cancel()
	if err := teardownResult(t, result); !errors.Is(err, context.Canceled) {
		t.Fatalf("Release() = %v, want context.Canceled", err)
	}
	assertTeardownState(t, c, false)
	unblock()
	detached := make(chan struct{})
	go func() { c.conn.detachWatch.Wait(); close(detached) }()
	select {
	case <-detached:
	case <-time.After(2 * time.Second):
		t.Fatal("lane close did not leave detachWatch")
	}
	if err := c.Release(context.Background()); err != nil || starts.Load() != 1 {
		t.Fatalf("retry Release = %v starts=%d", err, starts.Load())
	}
	assertTeardownState(t, c, true)
}

func TestStopTakesOverFailedReleaseTeardown(t *testing.T) {
	c, release, calls, cancel, unblock, starts := blockedReleaseFixture(t)
	c.events.Add(1)
	var joinOnce sync.Once
	releaseJoin := func() { joinOnce.Do(c.events.Done) }
	t.Cleanup(releaseJoin)
	cancel()
	err := teardownResult(t, release)
	if kind, ok := driver.Classify(err); !errors.Is(err, context.Canceled) || !ok || kind != driver.KindTransient {
		t.Fatalf("failed Release = %v (kind=%v, ok=%t)", err, kind, ok)
	}
	assertTeardownState(t, c, false)
	c.mu.Lock()
	outstanding := len(c.settlers)
	c.mu.Unlock()
	if outstanding != 1 {
		t.Fatalf("outstanding = %d, want 1", outstanding)
	}
	ctx := newTeardownWaitContext()
	stop := startTeardownCall(t, c, calls, func() error { return c.Stop(ctx) })
	assertTeardownState(t, c, false)
	if starts.Load() != 1 {
		t.Fatalf("lane close starts = %d, want 1", starts.Load())
	}
	unblock()
	waitForwarderState(t, "retained close done", func() bool {
		l := c.lanes[0]
		select {
		case <-l.closeDone:
			return true
		default:
			return false
		}
	})
	// The lane close alone is not enough: Stop must also join the watcher that the failed Release
	// left behind.
	awaitTeardownWait(t, ctx, stop)
	assertTeardownState(t, c, false)
	releaseJoin()
	if err := teardownResult(t, stop); err != nil || starts.Load() != 1 {
		t.Fatalf("Stop takeover = %v starts=%d", err, starts.Load())
	}
	assertTeardownState(t, c, true)
	for _, call := range []func() error{func() error { return c.Stop(context.Background()) }, func() error { return c.Release(context.Background()) }} {
		if err := teardownResult(t, startTeardownCall(t, c, calls, call)); err != nil {
			t.Fatalf("repeated teardown = %v", err)
		}
	}
}

// newConsumer registers the listener before Consume, so a close can be buffered before watchClose
// runs. The registration order itself is not covered here; that needs a broker.
func TestWatchCloseReportsBufferedClose(t *testing.T) {
	c := &consumer{errors: newErrorBuffer(), stoppedC: make(chan struct{})}
	t.Cleanup(c.errors.close)
	closes := make(chan *amqp.Error, 1)
	closes <- &amqp.Error{Code: 504, Reason: "channel closed"}
	c.events.Add(1)
	c.watchClose(closes)
	select {
	case err := <-c.Errors():
		if kind, ok := driver.Classify(err); !ok || kind != driver.KindTransient {
			t.Fatalf("close error = %v (kind=%v, ok=%t)", err, kind, ok)
		}
	default:
		t.Fatal("buffered close was not reported")
	}
}

func TestLockBeforeContextAcquiresLockReleasedDuringFinalSleep(t *testing.T) {
	fake := clock.NewFake(time.Time{})
	var mu sync.Mutex
	mu.Lock()
	var once sync.Once
	unlock := func() { once.Do(mu.Unlock) }
	t.Cleanup(unlock)
	result := make(chan struct{ locked, reached bool }, 1)
	go func() {
		locked, reached := lockBeforeContext(t.Context(), fake, &mu, fake.Now().Add(500*time.Microsecond))
		if locked {
			mu.Unlock()
		}
		result <- struct{ locked, reached bool }{locked, reached}
	}()
	waitForwarderState(t, "lane lock backoff timer", func() bool { return fake.NumWaiters() == 1 })
	// The lock is released inside the 1ms sleep, and the sleep ends past the deadline.
	fake.Advance(250 * time.Microsecond)
	unlock()
	fake.Advance(750 * time.Microsecond)
	select {
	case got := <-result:
		if !got.locked || got.reached {
			t.Fatalf("lockBeforeContext = %+v, want {true false}", got)
		}
	case <-time.After(time.Second):
		t.Fatal("lockBeforeContext did not return")
	}
}

// Transient makes the core rebuild the generation; a permanent kind would fail the subscription. The
// broker's own diagnosis must still be readable in the error.
func TestReestablishFailureReportsGenerationSignal(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		code         int
		wantMissing  bool
	}{
		{"destination missing", "NOT_FOUND - no queue 'orders' in vhost '/'", 404, true},
		{"refused", "ACCESS_REFUSED - access to queue 'orders' refused", 403, false},
		{"channel failure", "CHANNEL_ERROR - second 'basic.consume'", 504, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := reestablishFailure("orders", &amqp.Error{Code: tc.code, Server: true, Reason: tc.reason})
			var amqpErr *amqp.Error
			if kind, ok := driver.Classify(err); !ok || kind != driver.KindTransient ||
				errors.Is(err, driver.ErrDestinationMissing) != tc.wantMissing ||
				!errors.As(err, &amqpErr) || amqpErr.Code != tc.code ||
				!strings.Contains(err.Error(), `re-establishing destination "orders"`) ||
				!strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("reestablishFailure = %v", err)
			}
		})
	}
}

func TestNewConsumerRespectsContextAndClosing(t *testing.T) {
	cfg := driver.ConsumerConfig{Destinations: []string{"orders"}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := newConsumer(ctx, &conn{}, cfg); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled newConsumer = %v", err)
	}
	if _, err := newConsumer(t.Context(), &conn{closing: true}, cfg); !errors.Is(err, amqp.ErrClosed) {
		t.Fatalf("closing newConsumer = %v", err)
	}
}

func TestReestablishSkipsConsumeWhenEndingUnderLock(t *testing.T) {
	c := &consumer{errors: newErrorBuffer(), stoppedC: make(chan struct{})}
	t.Cleanup(c.errors.close)
	l := &lane{owner: c, destination: "orders", generation: 1, replacedC: make(chan struct{}, 1)}
	l.channelMu.Lock()
	done := make(chan struct{})
	go func() { defer close(done); c.reestablish(l) }()
	select {
	case err := <-c.Errors():
		if kind, ok := driver.Classify(err); !ok || kind != driver.KindNotification {
			t.Fatalf("unexpected error kind: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("reestablish did not emit cancel notification")
	}
	c.mu.Lock()
	c.state = teardownDraining
	c.mu.Unlock()
	l.channelMu.Unlock()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reestablish did not return")
	}
	if d, gen := l.deliveriesState(); d != nil || gen != 2 {
		t.Fatalf("deliveriesState() = (%v, %d), want (nil, 2)", d, gen)
	}
}

func TestIsExclusiveUseRefusalAndConsumeExclusive(t *testing.T) {
	exclusiveErr := &amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - queue 'orders' in vhost '/' in exclusive use"}
	rbacErr := &amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - access to queue 'orders' in vhost '/' refused for user 'app'"}
	if !isExclusiveUseRefusal(exclusiveErr) {
		t.Fatal("expected exclusive-use 403 to match")
	}
	if isExclusiveUseRefusal(rbacErr) {
		t.Fatal("RBAC 403 must not match exclusive-use refusal")
	}
	if kind, ok := driver.Classify(classifyAMQP("consumer", driver.KindNotFound, rbacErr)); !ok || kind != driver.KindPermission {
		t.Fatalf("RBAC 403 classified as (%v, %t), want KindPermission", kind, ok)
	}

	c := &consumer{
		conn: &conn{singleActive: map[string]struct{}{"sac-q": {}}},
		cfg:  driver.ConsumerConfig{Ordering: driver.OrderingKey},
	}
	if c.consumeExclusive("sac-q") {
		t.Fatal("SAC destination should consume with exclusive=false")
	}
	if !c.consumeExclusive("legacy-q") {
		t.Fatal("non-SAC destination should fall back to exclusive=true")
	}
}

func TestReadDeliveriesDrainsSupersededChannel(t *testing.T) {
	d1 := make(chan amqp.Delivery)
	d2 := make(chan amqp.Delivery, 1)
	d3 := make(chan amqp.Delivery, 1)
	d2 <- amqp.Delivery{Body: []byte("stale")}
	close(d2)
	d3 <- amqp.Delivery{Body: []byte("fresh")}
	close(d3)

	c := &consumer{
		stoppedC:       make(chan struct{}),
		forwarderStopC: make(chan struct{}),
	}
	l := &lane{
		owner:       c,
		destination: "orders",
		deliveries:  d1,
		generation:  1,
		replacedC:   make(chan struct{}, 1),
		pending:     make(chan laneDelivery, 4),
	}
	c.readers.Go(func() { c.readDeliveries(l) })
	waitForwarderState(t, "reader drains d1", func() bool {
		l.deliveriesMu.Lock()
		defer l.deliveriesMu.Unlock()
		return l.draining == d1
	})

	// Rapid replacement: D1 -> D2 (buffered) -> D3 before D1 finishes.
	c.attachReplacement(l, d2)
	c.attachReplacement(l, d3)
	close(d1)

	got := <-l.pending
	if string(got.Body) != "fresh" || got.generation != 3 {
		t.Fatalf("pending = (%q, gen=%d), want (fresh, gen=3)", got.Body, got.generation)
	}
	if _, ok := <-d2; ok {
		t.Fatal("superseded delivery channel d2 was not drained to closure")
	}
	c.stopSignals()
	c.readers.Wait()
}

func TestConsumerCapabilitiesFallBackToTheConnection(t *testing.T) {
	c := &consumer{conn: &conn{caps: driver.Capabilities{LagQueryable: true, NativeDeliveryCount: true}}}
	if got := c.effective(); !got.LagQueryable || !got.NativeDeliveryCount {
		t.Fatalf("unset Effective resolved to %+v, want the connection's capabilities", got)
	}
	if lag, err := c.Lag(context.Background()); err != nil || len(lag) != 0 {
		t.Fatalf("Lag with unset Effective = (%v, %v), want an empty map from a queryable connection", lag, err)
	}
	c.cfg.Effective = &driver.Capabilities{}
	if got := c.effective(); got.LagQueryable || got.NativeDeliveryCount {
		t.Fatalf("explicit zero Effective resolved to %+v, want it taken verbatim", got)
	}
	if _, err := c.readLag(context.Background(), "lag"); !errors.Is(err, driver.ErrUnsupported) {
		t.Fatalf("readLag error = %v, want ErrUnsupported", err)
	}
}

func TestConsumerAdmissionRefusesPartitionOrdering(t *testing.T) {
	c := &conn{amqp: &amqp.Connection{}}
	err := c.consumerAdmissionLocked(driver.ConsumerConfig{Destinations: []string{"orders"}, Ordering: driver.OrderingPartition})
	if !errors.Is(err, driver.ErrUnsupported) {
		t.Fatalf("consumerAdmissionLocked() = %v, want ErrUnsupported", err)
	}
}
