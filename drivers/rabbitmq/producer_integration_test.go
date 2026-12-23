//go:build integration

package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

// oversizedBodyBytes is one byte over RabbitMQ's default max_message_size, which the fixture keeps.
// The driver declares no limit of its own.
const oversizedBodyBytes = (1 << 24) + 1

func openProducerFixture(t *testing.T, ctx context.Context, queue string) (driver.Conn, *amqp.Channel) {
	t.Helper()
	ch := openRawChannelWithCleanup(t, []string{queue})
	return openIntegrationConn(t, ctx, nil), ch
}

func openTestProducer(t *testing.T, ctx context.Context, c driver.Conn) driver.Producer {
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
	return p
}

func mustConsumeAMQP(t *testing.T, ch *amqp.Channel, queue, tag string) <-chan amqp.Delivery {
	t.Helper()
	d, err := ch.Consume(queue, tag, false, false, false, false, nil)
	if err != nil {
		t.Fatalf("Consume(%q): %v", queue, err)
	}
	return d
}

func awaitUnconfirmedDeliveries(t *testing.T, ctx context.Context, deliveries <-chan amqp.Delivery, count int) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for received := range count {
		select {
		case d := <-deliveries:
			if err := d.Ack(false); err != nil {
				t.Fatalf("Ack: %v", err)
			}
		case <-deadline.C:
			t.Fatalf("%d of %d messages reached broker without confirmation", received, count)
		case <-ctx.Done():
			t.Fatalf("receiving published messages: %v", ctx.Err())
		}
	}
}

func TestProducerConfirmAndReturn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	const queue = "rabbitmq-driver-producer-queue"
	c, ch := openProducerFixture(t, ctx, queue)
	mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: queue, Durable: true}}})
	p := openTestProducer(t, ctx, c)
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

func TestProducerConfirmedSequence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	const queue = "rabbitmq-driver-producer-confirmed-sequence"
	c, _ := openProducerFixture(t, ctx, queue)
	mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: queue, Durable: true}}})
	p := openTestProducer(t, ctx, c)
	if err := p.Publish(ctx,
		driver.OutboundMessage{Destination: queue, Body: []byte("first")},
		driver.OutboundMessage{Destination: queue, Body: []byte("second")},
	); err != nil {
		t.Fatal(err)
	}
}

func TestProducerBatchReturnFromBrokerFailsOnlyItsOwnIndex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const queue, missing = "rabbitmq-driver-producer-batch-partial", "rabbitmq-driver-producer-batch-partial-missing"
	c, ch := openProducerFixture(t, ctx, queue)
	mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: queue, Durable: true}}})
	p := openTestProducer(t, ctx, c)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-batch-partial")
	msg := func(i int, dest, val string) driver.OutboundMessage {
		return driver.OutboundMessage{Destination: dest, Headers: []driver.Header{{Key: "id", Value: fmt.Appendf(nil, "partial-%d", i)}}, Body: []byte(val)}
	}
	var pubErr *driver.PublishError
	err := p.Publish(ctx, msg(0, queue, "first"), msg(1, missing, ""), msg(2, queue, "third"))
	if !errors.As(err, &pubErr) || len(pubErr.Failed) != 1 || !errors.Is(pubErr.Failed[1], driver.ErrDestinationMissing) {
		t.Fatalf("batch Publish = %v", err)
	}
	if kind, ok := driver.Classify(pubErr.Failed[1]); !ok || kind != driver.KindNotFound {
		t.Fatalf("failed[1] = %v, want not found", pubErr.Failed[1])
	}
	for _, want := range []string{"first", "third"} {
		d := mustReceiveAMQP(t, ctx, deliveries)
		if string(d.Body) != want {
			t.Fatalf("body = %q, want %q", d.Body, want)
		}
		if err := d.Ack(false); err != nil {
			t.Fatal(err)
		}
	}
}

// A length limit of one with reject-publish makes the broker nack for real. The queue is classic
// because a quorum queue applies the limit to committed messages, so it could accept a whole batch
// in flight.
func TestProducerNegativeConfirmFailsItsOwnIndex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const queue = "rabbitmq-driver-producer-batch-negative"
	c, ch := openProducerFixture(t, ctx, queue)
	if _, err := ch.QueueDeclare(queue, true, false, false, false, amqp.Table{
		"x-queue-type": "classic", "x-max-length": int64(1), "x-overflow": "reject-publish",
	}); err != nil {
		t.Fatal(err)
	}
	p := openTestProducer(t, ctx, c)
	msgs := make([]driver.OutboundMessage, 3)
	for i := range msgs {
		msgs[i] = driver.OutboundMessage{Destination: queue, Headers: []driver.Header{{Key: "id", Value: fmt.Appendf(nil, "negative-%d", i)}}, Body: fmt.Appendf(nil, "negative-body-%d", i)}
	}
	var pubErr *driver.PublishError
	if err := p.Publish(ctx, msgs...); !errors.As(err, &pubErr) || len(pubErr.Failed) != 2 {
		t.Fatalf("batch Publish = %v, want 2 failed indexes", err)
	}
	for _, i := range []int{1, 2} {
		f := pubErr.Failed[i]
		if kind, ok := driver.Classify(f); !ok || kind != driver.KindTransient || !strings.Contains(f.Error(), "negative") {
			t.Fatalf("failed[%d] = %v, want transient negative confirm", i, f)
		}
	}
}

func TestProducerSizeRefusal(t *testing.T) {
	t.Run("fails only oversized index and recovers", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		const queue = "rabbitmq-driver-producer-size-refusal"
		c, ch := openProducerFixture(t, ctx, queue)
		mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: queue, Durable: true}}})
		p := openTestProducer(t, ctx, c)
		deliveries := mustConsumeAMQP(t, ch, queue, "producer-size-refusal")
		var pubErr *driver.PublishError
		err := p.Publish(ctx,
			driver.OutboundMessage{Destination: queue, Headers: []driver.Header{{Key: "id", Value: []byte("size-0")}}, Body: []byte("confirmed-before-the-refusal")},
			driver.OutboundMessage{Destination: queue, Headers: []driver.Header{{Key: "id", Value: []byte("size-1")}}, Body: make([]byte, oversizedBodyBytes)},
			driver.OutboundMessage{Destination: queue, Headers: []driver.Header{{Key: "id", Value: []byte("size-2")}}, Body: []byte("discarded-with-the-channel")},
		)
		if !errors.As(err, &pubErr) {
			t.Fatalf("Publish = %v, want *driver.PublishError", err)
		}
		if kind, ok := driver.Classify(pubErr.Failed[1]); !ok || kind != driver.KindTooLarge {
			t.Fatalf("failed[1] = %v, want too large", pubErr.Failed[1])
		}
		if kind, ok := driver.Classify(pubErr.Failed[2]); !ok || kind != driver.KindTransient {
			t.Fatalf("failed[2] = %v, want transient", pubErr.Failed[2])
		}
		// A quorum queue commits asynchronously, so the close can beat this message's confirmation.
		// Transient is then correct, but too large never is, because its size was fine.
		if f, failed := pubErr.Failed[0]; failed {
			if kind, ok := driver.Classify(f); !ok || kind == driver.KindTooLarge {
				t.Fatalf("failed[0] = %v, must never be too large", f)
			}
		}
		for i := range pubErr.Failed {
			if i > 2 {
				t.Fatalf("unexpected failed index %d", i)
			}
		}
		d := mustReceiveAMQP(t, ctx, deliveries)
		if string(d.Body) != "confirmed-before-the-refusal" {
			t.Fatalf("body = %q", d.Body)
		}
		if err := d.Ack(false); err != nil {
			t.Fatal(err)
		}
		if err := p.Publish(ctx, driver.OutboundMessage{Destination: queue, Body: []byte("after-the-refusal")}); err != nil {
			t.Fatalf("Publish after refusal: %v", err)
		}
	})
	t.Run("single oversized message is only failure", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		const queue = "rabbitmq-driver-producer-size-only"
		c, _ := openProducerFixture(t, ctx, queue)
		mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: queue, Durable: true}}})
		p := openTestProducer(t, ctx, c)
		var pubErr *driver.PublishError
		err := p.Publish(ctx, driver.OutboundMessage{Destination: queue, Headers: []driver.Header{{Key: "id", Value: []byte("size-only")}}, Body: make([]byte, oversizedBodyBytes)})
		if !errors.As(err, &pubErr) || len(pubErr.Failed) != 1 {
			t.Fatalf("Publish = %v", err)
		}
		if kind, ok := driver.Classify(pubErr.Failed[0]); !ok || kind != driver.KindTooLarge || !strings.Contains(pubErr.Failed[0].Error(), "message size") {
			t.Fatalf("failed[0] = %v", pubErr.Failed[0])
		}
	})
}

// A basic.return names its message only by id, so two messages without one must never be in flight
// on one channel. The attempts repeat because the failure is a race between two broker frames: a
// return for a later message arriving before an earlier message's confirmation.
func TestProducerBatchWithoutMessageIDsFailsOnlyItsOwnIndex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const queue, missing = "rabbitmq-driver-producer-batch-no-id", "rabbitmq-driver-producer-batch-no-id-missing"
	c, ch := openProducerFixture(t, ctx, queue)
	mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: queue, Durable: true}}})
	p := openTestProducer(t, ctx, c)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-batch-no-id")
	for attempt := range 5 {
		msgs := make([]driver.OutboundMessage, 6)
		for i := range msgs {
			dest := queue
			if i%2 == 1 {
				dest = missing
			}
			msgs[i] = driver.OutboundMessage{Destination: dest, Body: fmt.Appendf(nil, "no-id-%d-%d", attempt, i)}
		}
		var pubErr *driver.PublishError
		if err := p.Publish(ctx, msgs...); !errors.As(err, &pubErr) || len(pubErr.Failed) != 3 {
			t.Fatalf("attempt %d: Publish = %v", attempt, err)
		}
		for i := 1; i < len(msgs); i += 2 {
			if kind, ok := driver.Classify(pubErr.Failed[i]); !errors.Is(pubErr.Failed[i], driver.ErrDestinationMissing) || !ok || kind != driver.KindNotFound {
				t.Fatalf("attempt %d: failed[%d] = %v", attempt, i, pubErr.Failed[i])
			}
		}
		for i := 0; i < len(msgs); i += 2 {
			d := mustReceiveAMQP(t, ctx, deliveries)
			if want := fmt.Sprintf("no-id-%d-%d", attempt, i); string(d.Body) != want {
				t.Fatalf("attempt %d: body = %q, want %q", attempt, d.Body, want)
			}
			if err := d.Ack(false); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// A message that fails to encode is never published, so no confirmation for it will come. Waiting
// for one per message, and not one per successful publish, would block until the context ends.
func TestProducerBatchLocalEncodingFailureDoesNotStall(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const queue = "rabbitmq-driver-producer-batch-encode"
	c, ch := openProducerFixture(t, ctx, queue)
	mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: queue, Durable: true}}})
	p := openTestProducer(t, ctx, c)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-batch-encode")
	msgs := []driver.OutboundMessage{
		{Destination: queue, Headers: []driver.Header{{Key: "id", Value: []byte("encode-0")}}, Body: []byte("encoded-first")},
		{Destination: queue, Headers: []driver.Header{{Key: "id", Value: []byte("encode-1")}, {Key: "time", Value: []byte("not-a-timestamp")}}},
		{Destination: queue, Headers: []driver.Header{{Key: "id", Value: []byte("encode-2")}}, Body: []byte("encoded-third")},
	}
	done := make(chan error, 1)
	go func() { done <- p.Publish(ctx, msgs...) }()
	for _, want := range []string{"encoded-first", "encoded-third"} {
		d := mustReceiveAMQP(t, ctx, deliveries)
		if string(d.Body) != want {
			t.Fatalf("body = %q, want %q", d.Body, want)
		}
		if err := d.Ack(false); err != nil {
			t.Fatal(err)
		}
	}
	var pubErr *driver.PublishError
	select {
	case err := <-done:
		if !errors.As(err, &pubErr) || len(pubErr.Failed) != 1 {
			t.Fatalf("Publish = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Publish stalled waiting for unencoded message confirmation")
	}
	if kind, ok := driver.Classify(pubErr.Failed[1]); !ok || kind != driver.KindFatal {
		t.Fatalf("failed[1] = %v, want fatal", pubErr.Failed[1])
	}
}

func TestProducerPublishesToDeclaredFanoutExchange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	const ex, qA, qB = "rabbitmq-driver-producer-exchange", "rabbitmq-driver-producer-fanout-a", "rabbitmq-driver-producer-fanout-b"
	ch := openRawChannelWithCleanup(t, []string{qA, qB}, ex)
	c := openIntegrationConn(t, ctx, nil)
	mustEnsureTopology(t, ctx, c, driver.TopologySpec{
		Exchanges:    []driver.ExchangeSpec{{Name: ex, Kind: "fanout", Durable: true}},
		Destinations: []driver.DestinationSpec{{Name: qA, Durable: true}, {Name: qB, Durable: true}},
		Bindings:     []driver.BindingSpec{{Source: ex, Destination: qA}, {Source: ex, Destination: qB}},
	})
	p := openTestProducer(t, ctx, c)
	dA := mustConsumeAMQP(t, ch, qA, "producer-fanout-a")
	dB := mustConsumeAMQP(t, ch, qB, "producer-fanout-b")
	if err := p.Publish(ctx, driver.OutboundMessage{Destination: ex, EntryPoint: true, Body: []byte("fanout")}); err != nil {
		t.Fatal(err)
	}
	for name, d := range map[string]<-chan amqp.Delivery{"a": dA, "b": dB} {
		msg := mustReceiveAMQP(t, ctx, d)
		if string(msg.Body) != "fanout" {
			t.Fatalf("queue %s body = %q", name, msg.Body)
		}
		if err := msg.Ack(false); err != nil {
			t.Fatal(err)
		}
	}
}

// The broker only answers 312 NO_ROUTE, and under TopologyNone the operator must create the parking
// queue, so the error has to say which queue and with which arguments. Creating it while the
// service runs is enough; no restart is needed.
func TestProducerParkingFailureNamesMissingQueue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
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

// The loop reads parkArguments itself, so an argument added there must show up in the message.
// Durability is a declare flag and not in that table, so its wording is checked separately: a
// non-durable parking queue loses every parked message on a broker restart.
func TestParkingFailureRendersEveryDeclareArgument(t *testing.T) {
	const dest = "orders.deferred"
	cause := classify("publish", driver.KindNotFound, errors.Join(driver.ErrDestinationMissing, errors.New("rabbitmq: publish returned by broker: 312 NO_ROUTE")))
	parking := parkQueueName(dest)
	for _, kind := range []queueKind{queueKindQuorum, queueKindClassic} {
		t.Run(string(kind), func(t *testing.T) {
			err := parkingFailure(parking, kind, cause)
			msg := err.Error()
			for key, val := range parkArguments(dest, kind) {
				rendered := fmt.Sprint(val)
				if s, ok := val.(string); ok {
					rendered = strconv.Quote(s)
				}
				if !strings.Contains(msg, key+"="+rendered) {
					t.Fatalf("parking failure %q missing %s=%s", msg, key, rendered)
				}
			}
			for _, want := range []string{parking, "declares the queue durable", "TopologyDeclare", "TopologyVerify", "TopologyNone"} {
				if !strings.Contains(msg, want) {
					t.Fatalf("parking failure %q missing %q", msg, want)
				}
			}
			if !errors.Is(err, driver.ErrDestinationMissing) {
				t.Fatalf("parking failure dropped ErrDestinationMissing")
			}
		})
	}
}
