//go:build integration

package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

func openSharedProducer(t *testing.T, ctx context.Context, queue string) (driver.Conn, *amqp.Channel, *producer) {
	t.Helper()
	c, ch := openProducerFixture(t, ctx, queue)
	mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: queue, Durable: true}}})
	p, err := c.Producer(ctx, driver.ProducerConfig{})
	if err != nil {
		t.Fatalf("Producer: %v", err)
	}
	t.Cleanup(func() { _ = p.Close(context.WithoutCancel(ctx)) })
	return c, ch, p.(*producer)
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
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	const queue, publishers = "rabbitmq-driver-producer-shared-calls", 8 * publishChannelCount
	_, ch, p := openSharedProducer(t, ctx, queue)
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
	if len(openChannels(p)) > publishChannelCount {
		t.Fatalf("producer holds %d channels, want <= %d", len(openChannels(p)), publishChannelCount)
	}
	received := make(map[string]int, publishers)
	for range publishers {
		d := mustReceiveAMQP(t, ctx, deliveries)
		received[string(d.Body)]++
		if err := d.Ack(false); err != nil {
			t.Fatal(err)
		}
	}
	for i := range publishers {
		if want := fmt.Sprintf("shared-body-%d", i); received[want] != 1 {
			t.Fatalf("body %q count = %d, want 1", want, received[want])
		}
	}
}

// A caller that gives up costs only its own call. Each message has its own confirmation, so a later
// call on the same channel cannot read one that belongs to the cancelled call.
func TestProducerCancelledPublishKeepsItsChannel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	const queue, batch = "rabbitmq-driver-producer-cancel-keeps", 5000
	_, ch, p := openSharedProducer(t, ctx, queue)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-cancel-keeps")
	msgs := make([]driver.OutboundMessage, batch)
	for i := range msgs {
		msgs[i] = outbound(queue, fmt.Sprintf("cancel-%d", i), fmt.Sprintf("cancel-body-%d", i))
	}
	before := openChannels(p)
	pCtx, cancelPublish := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- p.Publish(pCtx, msgs...) }()
	awaitUnconfirmedDeliveries(t, ctx, deliveries, 1)
	cancelPublish()
	var pubErr *driver.PublishError
	select {
	case err := <-done:
		if !errors.As(err, &pubErr) || !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled Publish = %v", err)
		}
	case <-ctx.Done():
		t.Fatalf("cancelled Publish result: %v", ctx.Err())
	}
	for i, f := range pubErr.Failed {
		if kind, ok := driver.Classify(f); !ok || kind != driver.KindTransient {
			t.Fatalf("failed[%d] = %v, want transient", i, f)
		}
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
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const queue, calls = "rabbitmq-driver-producer-closed-replaced", 2 * publishChannelCount
	_, ch, p := openSharedProducer(t, ctx, queue)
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
	for _, pc := range openChannels(p) {
		if pc == closed {
			t.Fatal("closed channel remained in slots")
		}
	}
	select {
	case <-closed.watcher.done:
	case <-ctx.Done():
		t.Fatalf("closed watcher did not exit: %v", ctx.Err())
	}
	awaitUnconfirmedDeliveries(t, ctx, deliveries, calls)
}

// Half the calls go to a missing queue, and each call must be told its own outcome. In the
// shared-id case every message has the same id, as a retry copy has the id of its original, so two
// of them on one channel would let a return fail the wrong call. The rounds repeat because the
// scheduler and the broker decide which calls share a channel and how returns and acks interleave.
func TestProducerReturnsAndSharedIDKeepEachCallsOutcome(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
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
			_, _, p := openSharedProducer(t, ctx, tc.queue)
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
	t.Run("size refusal", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		const queue = "rabbitmq-driver-producer-shared-size"
		assertBystandersPublished(t, ctx, queue, func(i int) driver.OutboundMessage {
			m := outbound(queue, fmt.Sprintf("size-%d", i), "refused")
			m.Body = make([]byte, oversizedBodyBytes)
			return m
		}, driver.KindTooLarge)
	})
	t.Run("missing exchange", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		const queue, ex = "rabbitmq-driver-producer-shared-missing-exchange", "rabbitmq-driver-producer-shared-missing-exchange-absent"
		assertBystandersPublished(t, ctx, queue, func(i int) driver.OutboundMessage {
			return driver.OutboundMessage{Destination: ex, EntryPoint: true, Headers: []driver.Header{{Key: "id", Value: fmt.Appendf(nil, "absent-%d", i)}}, Body: []byte("absent")}
		}, driver.KindNotFound, driver.ErrDestinationMissing)
	})
}

func assertBystandersPublished(t *testing.T, ctx context.Context, queue string, refused func(int) driver.OutboundMessage, want driver.Kind, wantIs ...error) {
	t.Helper()
	const bystanders, batch, culprits = 8 * publishChannelCount, 200, 2 * publishChannelCount
	_, ch, p := openSharedProducer(t, ctx, queue)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-bystanders")
	bystanderErrs, culpritErrs := make([]error, bystanders), make([]error, culprits)
	var wg sync.WaitGroup
	for call := range bystanders {
		msgs := make([]driver.OutboundMessage, batch)
		for i := range msgs {
			msgs[i] = outbound(queue, fmt.Sprintf("bystander-%d-%d", call, i), fmt.Sprintf("bystander-%d-%d", call, i))
		}
		wg.Go(func() { bystanderErrs[call] = p.Publish(ctx, msgs...) })
	}
	for i := range culprits {
		wg.Go(func() { culpritErrs[i] = p.Publish(ctx, refused(i)) })
	}
	wg.Wait()
	for i, err := range bystanderErrs {
		if err != nil {
			t.Fatalf("bystander %d = %v", i, err)
		}
	}
	for i, err := range culpritErrs {
		if kind, ok := driver.Classify(err); !ok || kind != want {
			t.Fatalf("refused %d = %v (kind=%v), want %v", i, err, kind, want)
		}
		for _, target := range wantIs {
			if !errors.Is(err, target) {
				t.Fatalf("refused %d = %v, want errors.Is(%v)", i, err, target)
			}
		}
	}
	// A republished message may also have reached the queue before the close, so duplicates are fine
	// and only missing messages fail.
	received := make(map[string]bool, bystanders*batch)
	for len(received) < bystanders*batch {
		d := mustReceiveAMQP(t, ctx, deliveries)
		received[string(d.Body)] = true
		if err := d.Ack(false); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Publish(ctx, outbound(queue, "after-refusals", "after-refusals")); err != nil {
		t.Fatalf("Publish after refusals: %v", err)
	}
}

func TestProducerCloseWithPublishesInFlight(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	const queue, batch = "rabbitmq-driver-producer-close-in-flight", 5000
	c, ch, p := openSharedProducer(t, ctx, queue)
	deliveries := mustConsumeAMQP(t, ch, queue, "producer-close-in-flight")
	var calls sync.WaitGroup
	for call := range publishChannelCount {
		msgs := make([]driver.OutboundMessage, batch)
		for i := range msgs {
			msgs[i] = outbound(queue, fmt.Sprintf("close-%d-%d", call, i), "in-flight")
		}
		calls.Go(func() { _ = p.Publish(ctx, msgs...) })
	}
	awaitUnconfirmedDeliveries(t, ctx, deliveries, 1)
	var watchers []*publishWatcher
	for _, pc := range openChannels(p) {
		watchers = append(watchers, pc.watcher)
	}
	closeCtx, cancelClose := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancelClose()
	_ = p.Close(closeCtx)
	returned := make(chan struct{})
	go func() { calls.Wait(); close(returned) }()
	select {
	case <-returned:
	case <-ctx.Done():
		t.Fatalf("publishes did not return after Close: %v", ctx.Err())
	}
	if err := c.Close(ctx); err != nil {
		t.Fatalf("Conn.Close: %v", err)
	}
	for i, w := range watchers {
		select {
		case <-w.done:
		case <-ctx.Done():
			t.Fatalf("watcher %d still running: %v", i, ctx.Err())
		}
	}
}
