//go:build integration

package rabbitmq

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

// oversizedBodyBytes is one byte over RabbitMQ's default max_message_size, which the fixture keeps.
// The driver declares no limit of its own.
const oversizedBodyBytes = (1 << 24) + 1

// openQueueProducer declares an empty quorum queue and returns a connection, a raw channel and a
// producer for it.
func openQueueProducer(t *testing.T, ctx context.Context, queue string) (driver.Conn, *amqp.Channel, *producer) {
	t.Helper()
	ch := openRawChannelWithCleanup(t, []string{queue})
	c := openIntegrationConn(t, ctx, nil)
	mustEnsureTopology(t, ctx, c, durableQueues(queue))
	return c, ch, openTestProducer(t, ctx, c)
}

func openTestProducer(t *testing.T, ctx context.Context, c driver.Conn) *producer {
	t.Helper()
	p, err := c.Producer(ctx, driver.ProducerConfig{})
	if err != nil {
		t.Fatalf("Producer: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_ = p.Close(cleanupCtx)
	})
	return p.(*producer)
}

func mustConsumeAMQP(t *testing.T, ch *amqp.Channel, queue, tag string) <-chan amqp.Delivery {
	t.Helper()
	d, err := ch.Consume(queue, tag, false, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume(%q): %v", queue, err)
	}
	return d
}

// requireBodies receives and acks one delivery per body, in order.
func requireBodies(t *testing.T, ctx context.Context, deliveries <-chan amqp.Delivery, bodies ...string) {
	t.Helper()
	for _, want := range bodies {
		d := mustReceiveAMQP(t, ctx, deliveries)
		if string(d.Body) != want {
			t.Fatalf("body = %q, want %q", d.Body, want)
		}
		if err := d.Ack(false); err != nil {
			t.Fatal(err)
		}
	}
}

// receiveBodies receives and acks deliveries until it has seen count different bodies, and counts
// each of them.
func receiveBodies(t *testing.T, ctx context.Context, deliveries <-chan amqp.Delivery, count int) map[string]int {
	t.Helper()
	received := make(map[string]int, count)
	for len(received) < count {
		d := mustReceiveAMQP(t, ctx, deliveries)
		received[string(d.Body)]++
		if err := d.Ack(false); err != nil {
			t.Fatal(err)
		}
	}
	return received
}

// requireFailed fails unless err is a PublishError with exactly the given failed indexes, and returns
// their errors.
func requireFailed(t *testing.T, err error, indexes ...int) map[int]error {
	t.Helper()
	var publishErr *driver.PublishError
	if !errors.As(err, &publishErr) || !slices.Equal(slices.Sorted(maps.Keys(publishErr.Failed)), indexes) {
		t.Fatalf("Publish = %v, want only the indexes %v to fail", err, indexes)
	}
	return publishErr.Failed
}

func requireKind(t *testing.T, what string, err error, want driver.Kind) {
	t.Helper()
	if kind, ok := driver.Classify(err); !ok || kind != want {
		t.Fatalf("%s = %v (kind=%v), want kind %v", what, err, kind, want)
	}
}

func TestProducerConfirmAndReturn(t *testing.T) {
	t.Parallel()
	ctx := within(t, 15*time.Second)
	const queue = "rabbitmq-driver-producer-queue"
	_, ch, p := openQueueProducer(t, ctx, queue)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-test")
	publishTime := time.Date(2026, time.August, 13, 12, 0, 0, 0, time.UTC)
	if err := p.Publish(ctx, driver.OutboundMessage{
		Destination: queue,
		Headers: []driver.Header{
			{Key: "id", Value: []byte("event-1")},
			{Key: "time", Value: []byte(publishTime.Format(time.RFC3339Nano))},
			{Key: "type", Value: []byte("orders.created")},
			{Key: "datacontenttype", Value: []byte("application/json")},
			{Key: "brokerkitcorrelationid", Value: []byte("corr-1")},
			{Key: "brokerkitpartitionkey", Value: []byte("order-1")},
			{Key: "custom", Value: []byte("value")},
		},
		Body: []byte("payload"),
	}); err != nil {
		t.Fatal(err)
	}
	d := mustReceiveAMQP(t, ctx, deliveries)
	if string(d.Body) != "payload" || d.DeliveryMode != amqp.Persistent ||
		d.MessageId != "event-1" || d.Type != "orders.created" || d.ContentType != "application/json" || d.CorrelationId != "corr-1" ||
		string(headerValue(d.Headers["cloudEvents:brokerkitpartitionkey"])) != "order-1" ||
		string(headerValue(d.Headers["cloudEvents:custom"])) != "value" {
		t.Fatalf("unexpected delivery: %+v", d)
	}
	if err := d.Ack(false); err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(ctx, driver.OutboundMessage{Destination: queue + "-missing"}); !errors.Is(err, driver.ErrDestinationMissing) {
		t.Fatalf("missing Publish = %v, want ErrDestinationMissing", err)
	}
}

func TestProducerBatchReturnFromBrokerFailsOnlyItsOwnIndex(t *testing.T) {
	t.Parallel()
	ctx := within(t, 30*time.Second)
	const queue = "rabbitmq-driver-producer-batch-partial"
	_, ch, p := openQueueProducer(t, ctx, queue)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-batch-partial")
	failed := requireFailed(t, p.Publish(ctx,
		outbound(queue, "partial-0", "first"), outbound(queue+"-missing", "partial-1", ""), outbound(queue, "partial-2", "third"),
	), 1)
	requireKind(t, "failed[1]", failed[1], driver.KindNotFound)
	if !errors.Is(failed[1], driver.ErrDestinationMissing) {
		t.Fatalf("failed[1] = %v, want ErrDestinationMissing", failed[1])
	}
	requireBodies(t, ctx, deliveries, "first", "third")
}

// A length limit of one with reject-publish makes the broker nack for real. The queue is classic
// because a quorum queue applies the limit to committed messages, so it could accept a whole batch
// in flight.
func TestProducerNegativeConfirmFailsItsOwnIndex(t *testing.T) {
	t.Parallel()
	ctx := within(t, 30*time.Second)
	const queue = "rabbitmq-driver-producer-batch-negative"
	ch := openRawChannelWithCleanup(t, []string{queue})
	if _, err := ch.QueueDeclare(queue, true, false, false, false, amqp.Table{
		"x-queue-type": "classic", "x-max-length": int64(1), "x-overflow": "reject-publish",
	}); err != nil {
		t.Fatal(err)
	}
	p := openTestProducer(t, ctx, openIntegrationConn(t, ctx, nil))
	failed := requireFailed(t, p.Publish(ctx,
		outbound(queue, "negative-0", "accepted"), outbound(queue, "negative-1", "refused"), outbound(queue, "negative-2", "refused"),
	), 1, 2)
	for i, err := range failed {
		requireKind(t, fmt.Sprintf("failed[%d]", i), err, driver.KindTransient)
		if !strings.Contains(err.Error(), "negative") {
			t.Fatalf("failed[%d] = %v, want a negative confirm", i, err)
		}
	}
}

func TestProducerSizeRefusal(t *testing.T) {
	t.Parallel()
	ctx := within(t, 60*time.Second)
	const queue = "rabbitmq-driver-producer-size-refusal"
	_, ch, p := openQueueProducer(t, ctx, queue)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-size-refusal")
	err := p.Publish(ctx,
		outbound(queue, "size-0", "confirmed-before-the-refusal"),
		outbound(queue, "size-1", string(make([]byte, oversizedBodyBytes))),
		outbound(queue, "size-2", "discarded-with-the-channel"),
	)
	var publishErr *driver.PublishError
	if !errors.As(err, &publishErr) {
		t.Fatalf("Publish = %v, want *driver.PublishError", err)
	}
	failed := publishErr.Failed
	requireKind(t, "failed[1]", failed[1], driver.KindTooLarge)
	if !strings.Contains(failed[1].Error(), "message size") {
		t.Fatalf("failed[1] = %v, want the broker's reason", failed[1])
	}
	requireKind(t, "failed[2]", failed[2], driver.KindTransient)
	// A quorum queue commits asynchronously, so the close can beat this message's confirmation.
	// Transient is then correct, but too large never is, because its size was fine.
	if first, ok := failed[0]; ok {
		if kind, classified := driver.Classify(first); !classified || kind == driver.KindTooLarge {
			t.Fatalf("failed[0] = %v, must never be too large", first)
		}
	}
	for i := range failed {
		if i > 2 {
			t.Fatalf("unexpected failed index %d", i)
		}
	}
	requireBodies(t, ctx, deliveries, "confirmed-before-the-refusal")
	if err := p.Publish(ctx, outbound(queue, "size-3", "after-the-refusal")); err != nil {
		t.Fatalf("Publish after refusal: %v", err)
	}
}

// A basic.return names its message only by id, so two messages without one must never be in flight
// on one channel. The attempts repeat because the failure is a race between two broker frames: a
// return for a later message arriving before an earlier message's confirmation.
func TestProducerBatchWithoutMessageIDsFailsOnlyItsOwnIndex(t *testing.T) {
	t.Parallel()
	ctx := within(t, 30*time.Second)
	const queue = "rabbitmq-driver-producer-batch-no-id"
	_, ch, p := openQueueProducer(t, ctx, queue)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-batch-no-id")
	for attempt := range 5 {
		msgs := make([]driver.OutboundMessage, 6)
		var delivered []string
		for i := range msgs {
			body := fmt.Sprintf("no-id-%d-%d", attempt, i)
			msgs[i] = driver.OutboundMessage{Destination: queue, Body: []byte(body)}
			if i%2 == 1 {
				msgs[i].Destination = queue + "-missing"
			} else {
				delivered = append(delivered, body)
			}
		}
		for i, err := range requireFailed(t, p.Publish(ctx, msgs...), 1, 3, 5) {
			requireKind(t, fmt.Sprintf("attempt %d: failed[%d]", attempt, i), err, driver.KindNotFound)
			if !errors.Is(err, driver.ErrDestinationMissing) {
				t.Fatalf("attempt %d: failed[%d] = %v, want ErrDestinationMissing", attempt, i, err)
			}
		}
		requireBodies(t, ctx, deliveries, delivered...)
	}
}

// A message that fails to encode is never published, so no confirmation for it will come. Waiting
// for one per message, and not one per successful publish, would block until the context ends.
func TestProducerBatchLocalEncodingFailureDoesNotStall(t *testing.T) {
	t.Parallel()
	ctx := within(t, 30*time.Second)
	const queue = "rabbitmq-driver-producer-batch-encode"
	_, ch, p := openQueueProducer(t, ctx, queue)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-batch-encode")
	unencodable := outbound(queue, "encode-1", "")
	unencodable.Headers = append(unencodable.Headers, driver.Header{Key: strings.Repeat("k", 256)})
	published := async(func() error {
		return p.Publish(ctx, outbound(queue, "encode-0", "encoded-first"), unencodable, outbound(queue, "encode-2", "encoded-third"))
	})
	requireBodies(t, ctx, deliveries, "encoded-first", "encoded-third")
	failed := requireFailed(t, await(t, published, "Publish with an unencodable message"), 1)
	requireKind(t, "failed[1]", failed[1], driver.KindTooLarge)
}

func TestProducerPublishesToDeclaredFanoutExchange(t *testing.T) {
	t.Parallel()
	ctx := within(t, 15*time.Second)
	const ex, qA, qB = "rabbitmq-driver-producer-exchange", "rabbitmq-driver-producer-fanout-a", "rabbitmq-driver-producer-fanout-b"
	ch := openRawChannelWithCleanup(t, []string{qA, qB}, ex)
	c := openIntegrationConn(t, ctx, nil)
	spec := durableQueues(qA, qB)
	spec.Exchanges = []driver.ExchangeSpec{{Name: ex, Kind: "fanout", Durable: true}}
	spec.Bindings = []driver.BindingSpec{{Source: ex, Destination: qA}, {Source: ex, Destination: qB}}
	mustEnsureTopology(t, ctx, c, spec)
	p := openTestProducer(t, ctx, c)
	dA := mustConsumeAMQP(t, ch, qA, "producer-fanout-a")
	dB := mustConsumeAMQP(t, ch, qB, "producer-fanout-b")
	if err := p.Publish(ctx, driver.OutboundMessage{Destination: ex, EntryPoint: true, Body: []byte("fanout")}); err != nil {
		t.Fatal(err)
	}
	requireBodies(t, ctx, dA, "fanout")
	requireBodies(t, ctx, dB, "fanout")
}

// The broker only answers 312 NO_ROUTE, and under TopologyNone the operator must create the parking
// queue, so the error has to say which queue and with which arguments. Creating it while the
// service runs is enough; no restart is needed.
func TestProducerParkingFailureNamesMissingQueue(t *testing.T) {
	t.Parallel()
	ctx := within(t, 15*time.Second)
	const dest = "rabbitmq-driver-park-missing"
	park := parkQueueName(dest)
	ch := openRawChannelWithCleanup(t, []string{dest, park})
	c := openIntegrationConn(t, ctx, nil)
	if _, err := ch.QueueDeclare(dest, true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	mustEnsureTopology(t, ctx, c, driver.TopologySpec{
		Policy:       driver.TopologyNone,
		Destinations: []driver.DestinationSpec{{Name: dest, Durable: true, Delay: time.Hour}},
	})
	p := openTestProducer(t, ctx, c)
	parked := driver.OutboundMessage{Destination: dest, Headers: []driver.Header{{Key: "id", Value: []byte("park-missing-1")}}, Body: []byte("parked")}
	var pubErr *driver.PublishError
	err := p.Publish(ctx, parked)
	if kind, ok := driver.Classify(err); !errors.Is(err, driver.ErrDestinationMissing) || !ok || kind != driver.KindNotFound || !errors.As(err, &pubErr) || len(pubErr.Failed) != 1 {
		t.Fatalf("Publish to missing park = %v", err)
	}
	for _, want := range []string{park, "TopologyNone", "TopologyVerify", "x-dead-letter-routing-key", "x-dead-letter-strategy", "at-least-once"} {
		if !strings.Contains(pubErr.Failed[0].Error(), want) {
			t.Fatalf("parking failure %q missing %q", pubErr.Failed[0], want)
		}
	}
	if _, err := ch.QueueDeclare(park, true, false, false, false, parkArguments(dest, queueKindQuorum)); err != nil {
		t.Fatal(err)
	}
	parked.Headers = []driver.Header{{Key: "id", Value: []byte("park-missing-2")}}
	if err := p.Publish(ctx, parked); err != nil {
		t.Fatalf("Publish after park created: %v", err)
	}
	// A missing queue that is not a parking queue must keep the broker's own failure.
	if err := p.Publish(ctx, driver.OutboundMessage{Destination: dest + "-missing", Body: []byte("missing")}); !errors.As(err, &pubErr) || strings.Contains(pubErr.Failed[0].Error(), "parking destination") {
		t.Fatalf("missing non-parking destination = %v", err)
	}
}

func outbound(dest, id, body string) driver.OutboundMessage {
	return driver.OutboundMessage{Destination: dest, Headers: []driver.Header{{Key: "id", Value: []byte(id)}}, Body: []byte(body)}
}

func openChannels(p *producer) []*publishChannel {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []*publishChannel
	for _, ch := range p.channels {
		if ch != nil {
			out = append(out, ch)
		}
	}
	return out
}

func TestProducerCallsShareChannels(t *testing.T) {
	t.Parallel()
	ctx := within(t, 60*time.Second)
	const queue, publishers = "rabbitmq-driver-producer-shared-calls", 8 * publishChannelCount
	_, ch, p := openQueueProducer(t, ctx, queue)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-shared-calls")
	errs := make([]error, publishers)
	var wg sync.WaitGroup
	for i := range publishers {
		wg.Go(func() {
			errs[i] = p.Publish(ctx, outbound(queue, fmt.Sprintf("shared-%d", i), fmt.Sprintf("shared-body-%d", i)))
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatalf("concurrent publishes: %v", err)
	}
	if open := len(openChannels(p)); open > publishChannelCount {
		t.Fatalf("producer holds %d channels, want <= %d", open, publishChannelCount)
	}
	for body, count := range receiveBodies(t, ctx, deliveries, publishers) {
		if count != 1 {
			t.Fatalf("body %q count = %d, want 1", body, count)
		}
	}
}

// A caller that gives up costs only its own call. Each message has its own confirmation, so a later
// call on the same channel cannot read one that belongs to the cancelled call.
func TestProducerCancelledPublishKeepsItsChannel(t *testing.T) {
	t.Parallel()
	ctx := within(t, 60*time.Second)
	const queue, batch = "rabbitmq-driver-producer-cancel-keeps", 5000
	_, ch, p := openQueueProducer(t, ctx, queue)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-cancel-keeps")
	msgs := make([]driver.OutboundMessage, batch)
	for i := range msgs {
		msgs[i] = outbound(queue, fmt.Sprintf("cancel-%d", i), "cancelled")
	}
	before := openChannels(p)
	pCtx, cancelPublish := context.WithCancel(ctx)
	defer cancelPublish()
	published := async(func() error { return p.Publish(pCtx, msgs...) })
	requireBodies(t, ctx, deliveries, "cancelled")
	cancelPublish()
	err := await(t, published, "the cancelled Publish")
	var pubErr *driver.PublishError
	if !errors.As(err, &pubErr) || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Publish = %v", err)
	}
	for i, f := range pubErr.Failed {
		requireKind(t, fmt.Sprintf("failed[%d]", i), f, driver.KindTransient)
	}
	for _, pc := range append(before, openChannels(p)...) {
		if pc.channel.IsClosed() {
			t.Fatal("channel closed on cancelled publish")
		}
	}
	if err := p.Publish(ctx, outbound(queue, "after-cancel", "after-cancel")); err != nil {
		t.Fatalf("Publish after cancel: %v", err)
	}
}

func TestProducerClosedChannelIsReplaced(t *testing.T) {
	t.Parallel()
	ctx := within(t, 30*time.Second)
	const queue, calls = "rabbitmq-driver-producer-closed-replaced", 2 * publishChannelCount
	_, ch, p := openQueueProducer(t, ctx, queue)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-closed-replaced")
	closed := openChannels(p)[0]
	if err := closed.channel.Close(); err != nil {
		t.Fatal(err)
	}
	// Calls go round robin, so this many reach the slot whose channel closed.
	for i := range calls {
		if err := p.Publish(ctx, outbound(queue, fmt.Sprintf("replaced-%d", i), "replaced")); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	if slices.Contains(openChannels(p), closed) {
		t.Fatal("closed channel remained in slots")
	}
	await(t, closed.watcher.done, "the closed channel's watcher to exit")
	requireBodies(t, ctx, deliveries, slices.Repeat([]string{"replaced"}, calls)...)
}

// Half the calls go to a missing queue, and each call must be told its own outcome. In the
// shared-id case every message has the same id, as a retry copy has the id of its original, so two
// of them on one channel would let a return fail the wrong call. The rounds repeat because the
// scheduler and the broker decide which calls share a channel and how returns and acks interleave.
func TestProducerReturnsAndSharedIDKeepEachCallsOutcome(t *testing.T) {
	t.Parallel()
	ctx := within(t, 60*time.Second)
	const publishers = 4 * publishChannelCount
	for _, tc := range []struct {
		name, queue string
		id          func(int, int) string
	}{
		{"unique returns", "rabbitmq-driver-producer-shared-returns", func(r, i int) string { return fmt.Sprintf("returns-%d-%d", r, i) }},
		{"shared id", "rabbitmq-driver-producer-shared-id", func(_, _ int) string { return "shared-id" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			missing := tc.queue + "-missing"
			_, _, p := openQueueProducer(t, ctx, tc.queue)
			for round := range 5 {
				errs := make([]error, publishers)
				var wg sync.WaitGroup
				for i := range publishers {
					dest := tc.queue
					if i%2 == 1 {
						dest = missing
					}
					wg.Go(func() { errs[i] = p.Publish(ctx, outbound(dest, tc.id(round, i), "outcome")) })
				}
				wg.Wait()
				for i, err := range errs {
					if i%2 == 0 && err != nil {
						t.Fatalf("call %d to queue: %v", i, err)
					}
					if i%2 == 1 && !errors.Is(err, driver.ErrDestinationMissing) {
						t.Fatalf("call %d to missing: %v", i, err)
					}
				}
			}
		})
	}
}

// The broker closes a shared channel for one call's bad message. That call fails with the broker's
// reason, and the calls beside it are published again on another channel. Bystanders send batches
// so that some are in flight when a channel closes.
func TestProducerSharedChannelFaultIsolation(t *testing.T) {
	t.Parallel()
	const bystanders, batch, culprits = 8 * publishChannelCount, 25, 2 * publishChannelCount
	oversized := outbound("rabbitmq-driver-producer-shared-size", "refused", "")
	oversized.Body = make([]byte, oversizedBodyBytes)
	absentExchange := outbound("rabbitmq-driver-producer-shared-absent-exchange", "refused", "absent")
	absentExchange.EntryPoint = true
	for _, tc := range []struct {
		name, queue string
		refused     driver.OutboundMessage
		want        driver.Kind
		wantIs      error
	}{
		{"size refusal", oversized.Destination, oversized, driver.KindTooLarge, nil},
		{"missing exchange", "rabbitmq-driver-producer-shared-missing-exchange", absentExchange, driver.KindNotFound, driver.ErrDestinationMissing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := within(t, 60*time.Second)
			_, ch, p := openQueueProducer(t, ctx, tc.queue)
			deliveries := mustConsumeAMQP(t, ch, tc.queue, "producer-bystanders")
			bystanderErrs, culpritErrs := make([]error, bystanders), make([]error, culprits)
			var wg sync.WaitGroup
			for call := range bystanders {
				msgs := make([]driver.OutboundMessage, batch)
				for i := range msgs {
					name := fmt.Sprintf("bystander-%d-%d", call, i)
					msgs[i] = outbound(tc.queue, name, name)
				}
				wg.Go(func() { bystanderErrs[call] = p.Publish(ctx, msgs...) })
			}
			for i := range culprits {
				refused := tc.refused
				refused.Headers = []driver.Header{{Key: "id", Value: fmt.Appendf(nil, "refused-%d", i)}}
				wg.Go(func() { culpritErrs[i] = p.Publish(ctx, refused) })
			}
			wg.Wait()
			if err := errors.Join(bystanderErrs...); err != nil {
				t.Fatalf("bystanders: %v", err)
			}
			for i, err := range culpritErrs {
				requireKind(t, fmt.Sprintf("refused call %d", i), err, tc.want)
				if tc.wantIs != nil && !errors.Is(err, tc.wantIs) {
					t.Fatalf("refused call %d = %v, want errors.Is(%v)", i, err, tc.wantIs)
				}
			}
			// A republished message may also have reached the queue before the close, so duplicates are
			// fine and only missing messages fail.
			receiveBodies(t, ctx, deliveries, bystanders*batch)
			if err := p.Publish(ctx, outbound(tc.queue, "after-refusals", "after-refusals")); err != nil {
				t.Fatalf("Publish after refusals: %v", err)
			}
		})
	}
}

func TestProducerCloseWithPublishesInFlight(t *testing.T) {
	t.Parallel()
	ctx := within(t, 60*time.Second)
	const queue, batch = "rabbitmq-driver-producer-close-in-flight", 5000
	c, ch, p := openQueueProducer(t, ctx, queue)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-close-in-flight")
	var calls sync.WaitGroup
	for call := range publishChannelCount {
		msgs := make([]driver.OutboundMessage, batch)
		for i := range msgs {
			msgs[i] = outbound(queue, fmt.Sprintf("close-%d-%d", call, i), "in-flight")
		}
		calls.Go(func() { _ = p.Publish(ctx, msgs...) })
	}
	requireBodies(t, ctx, deliveries, "in-flight")
	channels := openChannels(p)
	closeCtx, cancelClose := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancelClose()
	_ = p.Close(closeCtx)
	awaitGroup(t, &calls, "the publishes to return after Close")
	if err := c.Close(ctx); err != nil {
		t.Fatalf("Conn.Close: %v", err)
	}
	for i, pc := range channels {
		await(t, pc.watcher.done, fmt.Sprintf("watcher %d to exit", i))
	}
}

// The two values a lossy mapping quietly rewrites are the ordering identity, which a fanout exchange
// gives no routing key to carry, and a sub-second UTC time, which the AMQP timestamp property
// truncates to whole seconds and re-renders in the consuming process's zone.
func TestEnvelopeRoundTripPreservesKeyAndAttributes(t *testing.T) {
	t.Parallel()
	ctx := within(t, 30*time.Second)
	const queue = "rabbitmq-driver-envelope"
	c, _, p := openQueueProducer(t, ctx, queue)
	wantKey := []byte("order-42")
	wantHeaders := []driver.Header{
		{Key: "id", Value: []byte("evt-1")},
		{Key: "time", Value: []byte("2026-08-13T22:30:00.123456789Z")},
		{Key: "type", Value: []byte("orders.created.v1")},
		{Key: "x-trace", Value: []byte("trace-1")},
	}
	if err := p.Publish(ctx, driver.OutboundMessage{Destination: queue, Key: wantKey, Headers: wantHeaders, Body: []byte("body")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	cs := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	message := mustReceiveMsg(t, ctx, cs)
	if !bytes.Equal(message.Key, wantKey) {
		t.Fatalf("Key = %q, want %q", message.Key, wantKey)
	}
	if len(message.Headers) != len(wantHeaders) {
		t.Fatalf("Headers = %#v, want %d", message.Headers, len(wantHeaders))
	}
	for _, want := range wantHeaders {
		if !slices.ContainsFunc(message.Headers, func(got driver.Header) bool {
			return got.Key == want.Key && bytes.Equal(got.Value, want.Value)
		}) {
			t.Fatalf("header %q=%q missing from %+v", want.Key, want.Value, message.Headers)
		}
	}
	if message.DeliveryCount != 0 {
		t.Fatalf("DeliveryCount = %d, want 0 on a first delivery", message.DeliveryCount)
	}
	if err := message.Settle.Ack(ctx); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if err := cs.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}
