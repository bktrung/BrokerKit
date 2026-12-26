package rabbitmq

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/wire"
)

// newTestErrorConsumer is enough of a consumer to report errors without a broker.
func newTestErrorConsumer(t *testing.T) *consumer {
	t.Helper()
	c := &consumer{errors: newErrorBuffer(), stoppedC: make(chan struct{})}
	t.Cleanup(c.errors.close)
	return c
}

func TestInboundMessageTimes(t *testing.T) {
	brokerAt := time.UnixMilli(1_724_123_456_789)
	producerAt := time.Date(2026, time.January, 2, 3, 4, 5, 678_000_000, time.UTC)
	deliveryAt := time.Unix(1_724_123_456, 0)
	receiptAt := time.Date(2030, time.January, 2, 3, 4, 5, 6, time.UTC)
	producerText := producerAt.Format(time.RFC3339Nano)
	c := &consumer{clock: clock.NewFake(receiptAt)}

	for _, tc := range []struct {
		name       string
		trust      bool
		headers    amqp.Table
		deliveryAt time.Time
		wantAt     time.Time
		wantSource driver.EnqueueSource
	}{
		{"trusted broker milliseconds win", true, amqp.Table{"timestamp_in_ms": brokerAt.UnixMilli(), "cloudEvents:time": producerText}, deliveryAt, brokerAt, driver.EnqueueSourceBroker},
		{"trusted broker int32 milliseconds", true, amqp.Table{"timestamp_in_ms": int32(1_234_567_000)}, time.Time{}, time.UnixMilli(1_234_567_000), driver.EnqueueSourceBroker},
		{"trusted without broker header uses producer", true, amqp.Table{"cloudEvents:time": producerText}, deliveryAt, producerAt, driver.EnqueueSourceProducer},
		{"invalid broker header falls through", true, amqp.Table{"timestamp_in_ms": "not-a-timestamp", "cloudEvents:time": producerText}, deliveryAt, producerAt, driver.EnqueueSourceProducer},
		{"untrusted broker header is ignored", false, amqp.Table{"timestamp_in_ms": brokerAt.UnixMilli()}, deliveryAt, deliveryAt, driver.EnqueueSourceProducer},
		{"cloud events time as bytes", false, amqp.Table{"cloudEvents:time": []byte(producerText)}, deliveryAt, producerAt, driver.EnqueueSourceProducer},
		{"delivery timestamp", false, nil, deliveryAt, deliveryAt, driver.EnqueueSourceProducer},
		{"nothing is unknown", false, nil, time.Time{}, time.Time{}, driver.EnqueueSourceUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			message := c.inboundMessage("orders", amqp.Delivery{Headers: tc.headers, Timestamp: tc.deliveryAt}, nil, false, tc.trust)
			if !message.EnqueuedAt.Equal(tc.wantAt) || message.EnqueuedAtSource != tc.wantSource {
				t.Errorf("enqueued = %s from %q, want %s from %q", message.EnqueuedAt, message.EnqueuedAtSource, tc.wantAt, tc.wantSource)
			}
			if !message.ReceivedAt.Equal(receiptAt) {
				t.Errorf("ReceivedAt = %s, want the receipt time %s", message.ReceivedAt, receiptAt)
			}
		})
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
	timestamp := time.Date(2026, 8, 5, 11, 22, 33, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		delivery amqp.Delivery
		want     []driver.Header
	}{
		{
			"attributes win over properties", amqp.Delivery{
				Headers: amqp.Table{
					"x-delivery-count": int64(2), "x-brokerkit-partition-key": "k1",
					"cloudEvents:z-extra": "last", "cloudEvents:" + wire.Time: "2026-08-05T11:22:33.123456789Z",
					"cloudEvents:a-extra": []byte("first"), "cloudEvents:" + wire.ID: "header-id",
				},
				MessageId: "prop-id", Type: "orders.created", ContentType: "application/json",
				CorrelationId: "corr-1", Timestamp: timestamp,
			}, []driver.Header{
				{Key: "a-extra", Value: []byte("first")},
				{Key: wire.CorrelationID, Value: []byte("corr-1")},
				{Key: wire.DataContentType, Value: []byte("application/json")},
				{Key: wire.ID, Value: []byte("header-id")},
				{Key: wire.Time, Value: []byte("2026-08-05T11:22:33.123456789Z")},
				{Key: wire.Type, Value: []byte("orders.created")},
				{Key: "z-extra", Value: []byte("last")},
			},
		},
		{
			"properties alone",
			amqp.Delivery{MessageId: "prop-id", Timestamp: timestamp},
			[]driver.Header{{Key: wire.ID, Value: []byte("prop-id")}, {Key: wire.Time, Value: []byte("2026-08-05T11:22:33Z")}},
		},
	} {
		got := amqpHeaders(tc.delivery)
		if !slices.EqualFunc(got, tc.want, func(a, b driver.Header) bool { return a.Key == b.Key && string(a.Value) == string(b.Value) }) {
			t.Errorf("%s: headers = %+v, want %+v", tc.name, got, tc.want)
		}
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

func TestReestablishSkipsConsumeWhenEndingUnderLock(t *testing.T) {
	c := newTestErrorConsumer(t)
	l := &lane{owner: c, destination: "orders", generation: 1, replacedC: make(chan struct{}, 1)}
	l.channelMu.Lock()
	done := make(chan struct{})
	go func() { defer close(done); c.reestablish(l) }()
	if kind, ok := driver.Classify(await(t, c.Errors(), "the cancel notification")); !ok || kind != driver.KindNotification {
		t.Fatalf("cancel reported as (%v, %t), want a notification", kind, ok)
	}
	c.mu.Lock()
	c.state = teardownDraining
	c.mu.Unlock()
	l.channelMu.Unlock()
	await(t, done, "reestablish")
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

	c := &consumer{stoppedC: make(chan struct{}), forwarderStopC: make(chan struct{})}
	l := &lane{owner: c, destination: "orders", deliveries: d1, generation: 1, replacedC: make(chan struct{}, 1), pending: make(chan laneDelivery, 4)}
	c.readers.Go(func() { c.readDeliveries(l) })
	waitUntil(t, "the reader to take the first channel", func() bool {
		l.deliveriesMu.Lock()
		defer l.deliveriesMu.Unlock()
		return l.draining == d1
	})
	// Both replacements arrive before the first channel ends.
	c.attachReplacement(l, d2)
	c.attachReplacement(l, d3)
	close(d1)

	if got := await(t, l.pending, "the fresh delivery"); string(got.Body) != "fresh" || got.generation != 3 {
		t.Fatalf("pending = (%q, gen=%d), want (fresh, gen=3)", got.Body, got.generation)
	}
	if _, open := <-d2; open {
		t.Fatal("the superseded channel was not drained")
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

// drainErrorBuffer closes the buffer and returns what it held.
func drainErrorBuffer(c *consumer) []error {
	c.errors.close()
	var got []error
	for err := range c.Errors() {
		got = append(got, err)
	}
	return got
}

func TestErrorBufferKeepsArrivalOrder(t *testing.T) {
	c := newTestErrorConsumer(t)
	sent := []error{
		classify("consumer", driver.KindNotification, errors.New("cancelled")),
		classify("consumer", driver.KindTransient, errors.New("channel closed")),
		classify("consumer", driver.KindTooLarge, errors.New("too large")),
		classify("consumer", driver.KindFatal, errors.New("frame error")),
	}
	for _, err := range sent {
		c.sendError(err)
	}
	if got := drainErrorBuffer(c); !slices.Equal(got, sent) {
		t.Fatalf("got %v, want %v", got, sent)
	}
}

func TestReportsNeverCrowdOutRecoveryOrEndingErrors(t *testing.T) {
	for _, kind := range []driver.Kind{driver.KindFatal, driver.KindNotFound, driver.KindPermission} {
		t.Run(kind.String(), func(t *testing.T) {
			c := newTestErrorConsumer(t)
			flood := func(kind driver.Kind) {
				for range 2 * errorBufferSize {
					c.sendError(classify("consumer", kind, errors.New("flood")))
				}
			}
			recovery := classify("consumer", driver.KindTransient, errors.New("channel closed"))
			ending := classify("consumer", kind, errors.New("ending"))
			flood(driver.KindNotification)
			flood(driver.KindTooLarge)
			c.sendError(recovery)
			flood(driver.KindTransient)
			c.sendError(ending)
			if got := drainErrorBuffer(c); !slices.Contains(got, recovery) || !slices.Contains(got, ending) {
				t.Fatalf("got %v, want the recovery and ending errors kept", got)
			}
		})
	}
}

func TestErrorBufferConcurrentSendAndClose(t *testing.T) {
	c := newTestErrorConsumer(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range c.Errors() {
		}
	}()
	var senders sync.WaitGroup
	for range 4 {
		senders.Go(func() {
			for range 50 {
				for _, kind := range []driver.Kind{driver.KindNotification, driver.KindNotFound, driver.KindTransient} {
					c.sendError(classify("consumer", kind, errors.New("report")))
				}
			}
		})
	}
	senders.Wait()
	c.errors.close()
	c.errors.close()
	await(t, done, "Errors to close")
}

func TestWatchCloseClassification(t *testing.T) {
	const none = driver.Kind(-1)
	for _, tc := range []struct {
		name   string
		err    *amqp.Error
		closed bool // the client closed the channel instead of sending a reason
		ending bool
		want   driver.Kind
		cause  error
	}{
		{"server 404", &amqp.Error{Code: 404, Server: true, Reason: "NOT_FOUND - no queue"}, false, false, driver.KindTransient, driver.ErrDestinationMissing},
		{"server 403", &amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - denied"}, false, false, driver.KindTransient, nil},
		{"server 501", &amqp.Error{Code: 501, Server: true, Reason: "FRAME_ERROR"}, false, false, driver.KindFatal, nil},
		{"server 504", &amqp.Error{Code: 504, Server: true, Reason: "CHANNEL_ERROR"}, false, false, driver.KindFatal, nil},
		{"client 504", &amqp.Error{Code: 504, Reason: "channel closed"}, false, false, driver.KindTransient, nil},
		{"clean close", nil, true, false, driver.KindTransient, amqp.ErrClosed},
		{"nil reason", nil, false, false, driver.KindTransient, amqp.ErrClosed},
		{"clean close while ending", nil, true, true, none, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestErrorConsumer(t)
			if tc.ending {
				c.state = teardownDraining
			}
			// newConsumer registers the listener before Consume, so the close may already be buffered.
			closes := make(chan *amqp.Error, 1)
			if tc.closed {
				close(closes)
			} else {
				closes <- tc.err
			}
			c.events.Add(1)
			c.watchClose(closes)
			got := drainErrorBuffer(c)
			if tc.want == none {
				if len(got) != 0 {
					t.Fatalf("reported %v, want nothing", got)
				}
				return
			}
			if len(got) != 1 {
				t.Fatalf("reported %v, want one error", got)
			}
			kind, ok := driver.Classify(got[0])
			if !ok || kind != tc.want || tc.cause != nil && !errors.Is(got[0], tc.cause) ||
				errors.Is(got[0], driver.ErrDestinationMissing) != errors.Is(tc.cause, driver.ErrDestinationMissing) {
				t.Fatalf("reported %v (kind=%v), want %v and %v", got[0], kind, tc.want, tc.cause)
			}
		})
	}
}
