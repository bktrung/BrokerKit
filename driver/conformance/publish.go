package conformance

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/bktrung/brokerkit/driver"
)

func runPublish(group *groupContext) {
	group.Check("confirmed publish is visible in the destination", func(t *testing.T) {
		dest := group.dest("publish.visible")
		mustPublish(t, group, openProducer(t, group, dest), dest, []byte("visible")...)
		assertReadyCount(t, group, dest, 1)
		group.record(BehaviorEvent{ID: "confirmed-visible", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("zero-value publish config accepts a normal message", func(t *testing.T) {
		dest := group.dest("publish.zero")
		producer := newProducer(t, group, dest, driver.ProducerConfig{})
		mustPublish(t, group, producer, dest, []byte("default")...)
		assertReadyCount(t, group, dest, 1)
		group.record(BehaviorEvent{ID: "zero-value", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("canceled Producer creation returns transient without a producer", func(t *testing.T) {
		ctx, cancel := context.WithCancel(group.ctx)
		cancel()
		producer, err := group.conn.Producer(ctx, driver.ProducerConfig{Effective: &group.effective})
		assertCancelled(t, "Producer", err)
		if producer != nil {
			_ = producer.Close(group.ctx)
			t.Fatal("Producer() returned a producer after cancellation")
		}
		next, err := group.conn.Producer(group.ctx, driver.ProducerConfig{Effective: &group.effective})
		if err != nil {
			t.Fatalf("Producer() after cancelled construction = %v", err)
		}
		if err := next.Close(group.ctx); err != nil {
			t.Fatalf("Producer.Close() after cancelled construction = %v", err)
		}
		group.record(BehaviorEvent{ID: "cancel-producer", Outcome: "cancelled", FinalDestination: "producer"})
	})

	group.Check("cancelled producer Close returns transient and leaves the producer usable", func(t *testing.T) {
		dest := group.dest("publish.cancel-close")
		producer := openProducer(t, group, dest)
		ctx, cancel := context.WithCancel(group.ctx)
		cancel()
		assertCancelled(t, "Producer.Close", producer.Close(ctx))
		mustPublish(t, group, producer, dest)
		assertReadyCount(t, group, dest, 1)
		group.record(BehaviorEvent{ID: "cancel-producer-close", Outcome: "cancelled", FinalDestination: dest})
	})

	group.Check("partial publish reports only the missing message", func(t *testing.T) {
		dest := group.dest("publish.partial")
		producer := openProducer(t, group, dest)
		err := producer.Publish(group.ctx,
			driver.OutboundMessage{Destination: dest, Body: []byte("accepted")},
			driver.OutboundMessage{Destination: group.dest("publish.missing"), Body: []byte("rejected")},
		)
		assertMissingPublishIndexes(t, err, 1)
		assertReadyCount(t, group, dest, 1)
		group.record(BehaviorEvent{ID: "partial-failure", Outcome: "partial", FinalDestination: dest})
	})

	group.Check("publishing only to a missing destination is classified", func(t *testing.T) {
		missing := group.dest("publish.no-such-destination")
		producer := openProducer(t, group, group.dest("publish.missing-only"))
		assertErrIsAndKind(t, "Publish", producer.Publish(group.ctx, driver.OutboundMessage{Destination: missing}), driver.ErrDestinationMissing, driver.KindNotFound)
		group.record(BehaviorEvent{ID: "missing-destination", Outcome: "not_found", FinalDestination: missing})
	})

	group.Check("total publish failure reports every message", func(t *testing.T) {
		producer := openProducer(t, group, group.dest("publish.total"))
		err := producer.Publish(group.ctx,
			driver.OutboundMessage{Destination: group.dest("publish.total.missing-a")},
			driver.OutboundMessage{Destination: group.dest("publish.total.missing-b")},
		)
		assertMissingPublishIndexes(t, err, 0, 1)
		group.record(BehaviorEvent{ID: "total-failure", Outcome: "failed", FinalDestination: "publish.total"})
	})

	group.Check("empty publish is a no-op", func(t *testing.T) {
		dest := group.dest("publish.empty")
		if err := openProducer(t, group, dest).Publish(group.ctx); err != nil {
			t.Fatalf("empty Publish() error = %v", err)
		}
		assertReadyCount(t, group, dest, 0)
		group.record(BehaviorEvent{ID: "empty-publish", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("cancelled context prevents publishing", func(t *testing.T) {
		dest := group.dest("publish.cancelled")
		producer := openProducer(t, group, dest)
		ctx, cancel := context.WithCancel(group.ctx)
		cancel()
		assertCancelled(t, "Publish", producer.Publish(ctx, driver.OutboundMessage{Destination: dest}))
		assertReadyCount(t, group, dest, 0)
		group.record(BehaviorEvent{ID: "cancelled", Outcome: "cancelled", FinalDestination: dest})
	})

	group.Check("body bytes survive publish", func(t *testing.T) {
		dest := group.dest("publish.body")
		body := []byte{0, 1, 2, 255}
		mustPublish(t, group, openProducer(t, group, dest), dest, body...)
		message := receiveMessage(t, group, openConsumer(t, group, dest, 2))
		if string(message.Body) != string(body) {
			t.Fatalf("Body = %v, want %v", message.Body, body)
		}
		ackMessage(t, group, message)
		group.record(BehaviorEvent{ID: "body-fidelity", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("headers survive publish", func(t *testing.T) {
		dest := group.dest("publish.headers")
		headers := []driver.Header{{Key: "x-trace", Value: []byte("trace-1")}, {Key: "x-empty", Value: nil}}
		mustPublishMsgs(t, group, openProducer(t, group, dest), driver.OutboundMessage{Destination: dest, Headers: headers})
		message := receiveMessage(t, group, openConsumer(t, group, dest, 2))
		if len(message.Headers) != len(headers) {
			t.Fatalf("Headers = %#v, want %d headers", message.Headers, len(headers))
		}
		if trace := headerByKey(t, message.Headers, "x-trace"); string(trace.Value) != "trace-1" {
			t.Fatalf("x-trace value = %q, want %q", trace.Value, "trace-1")
		}
		if empty := headerByKey(t, message.Headers, "x-empty"); len(empty.Value) != 0 {
			t.Fatalf("x-empty value length = %d, want 0", len(empty.Value))
		}
		ackMessage(t, group, message)
		group.record(BehaviorEvent{ID: "header-fidelity", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("routing key survives publish", func(t *testing.T) {
		dest := group.dest("publish.key")
		key := []byte("order-42")
		mustPublishMsgs(t, group, openProducer(t, group, dest), driver.OutboundMessage{Destination: dest, Key: key})
		message := receiveMessage(t, group, openConsumer(t, group, dest, 2))
		if string(message.Key) != string(key) {
			t.Fatalf("Key = %q, want %q", message.Key, key)
		}
		ackMessage(t, group, message)
		group.record(BehaviorEvent{ID: "key-fidelity", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("message and header inputs are not mutated by publish", func(t *testing.T) {
		dest := group.dest("publish.clone")
		message := driver.OutboundMessage{
			Destination: dest,
			Key:         []byte("original-key"),
			Headers:     []driver.Header{{Key: "x", Value: []byte("original-value")}},
			Body:        []byte("original-body"),
		}
		want := fmt.Sprintf("%s|%s|%s", message.Key, headerByKey(t, message.Headers, "x").Value, message.Body)
		mustPublishMsgs(t, group, openProducer(t, group, dest), message)
		message.Key[0], headerByKey(t, message.Headers, "x").Value[0], message.Body[0] = 'X', 'X', 'X'
		got := receiveMessage(t, group, openConsumer(t, group, dest, 2))
		if actual := fmt.Sprintf("%s|%s|%s", got.Key, headerByKey(t, got.Headers, "x").Value, got.Body); actual != want {
			t.Fatalf("published message = %q, want %q", actual, want)
		}
		ackMessage(t, group, got)
		group.record(BehaviorEvent{ID: "input-copy", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("over-limit publish is rejected", func(t *testing.T) {
		dest := group.dest("publish.limits")
		caps, producer := group.effective, openProducer(t, group, dest)
		if caps.MaxMessageBytes > 0 {
			err := producer.Publish(group.ctx, driver.OutboundMessage{Destination: dest, Body: make([]byte, caps.MaxMessageBytes+1)})
			assertTooLargePublish(t, err, 0)
			group.record(BehaviorEvent{ID: "message-too-large", Outcome: "too_large", FinalDestination: dest})
		}
		if caps.MaxHeaderBytes > 0 {
			err := producer.Publish(group.ctx, driver.OutboundMessage{
				Destination: dest,
				Headers:     []driver.Header{{Key: "x-over-limit", Value: make([]byte, caps.MaxHeaderBytes+1)}},
			})
			assertTooLargePublish(t, err, 0)
			group.record(BehaviorEvent{ID: "headers-too-large", Outcome: "too_large", FinalDestination: dest})
		}
		assertReadyCount(t, group, dest, 0)
	})

	group.Check("concurrent publishes are all confirmed", func(t *testing.T) {
		dest := group.dest("publish.concurrent")
		const count = 8
		producer := openProducer(t, group, dest)
		var wg sync.WaitGroup
		start, ready, errs := make(chan struct{}), make(chan struct{}, count), make(chan error, count)
		for i := range count {
			wg.Go(func() {
				ready <- struct{}{}
				<-start
				errs <- producer.Publish(group.ctx, driver.OutboundMessage{Destination: dest, Body: fmt.Appendf(nil, "message-%d", i)})
			})
		}
		for range count {
			<-ready
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("concurrent Publish() error = %v", err)
			}
		}
		assertReadyCount(t, group, dest, count)
		group.record(BehaviorEvent{ID: "concurrent-publish", Outcome: "ok", FinalDestination: dest})
	})
}

func assertReadyCount(t *testing.T, group *groupContext, dest string, want int64) {
	t.Helper()
	if got := inspectDestination(t, group, dest).Ready; got != want {
		t.Fatalf("Ready(%q) = %d, want %d", dest, got, want)
	}
}

func assertMissingPublishIndexes(t *testing.T, err error, indexes ...int) {
	t.Helper()
	publishErr, ok := errors.AsType[*driver.PublishError](err)
	if !ok {
		t.Fatalf("Publish() error = %v, want *driver.PublishError", err)
	}
	if len(publishErr.Failed) != len(indexes) {
		t.Fatalf("failed messages = %d, want %d", len(publishErr.Failed), len(indexes))
	}
	for _, index := range indexes {
		cause, ok := publishErr.Failed[index]
		if !ok || cause == nil {
			t.Fatalf("failed indexes = %v, want index %d with cause", publishErr.Failed, index)
		}
		assertErrIsAndKind(t, fmt.Sprintf("Failed[%d]", index), cause, driver.ErrDestinationMissing, driver.KindNotFound)
	}
}

func assertTooLargePublish(t *testing.T, err error, index int) {
	t.Helper()
	publishErr, ok := errors.AsType[*driver.PublishError](err)
	if !ok {
		t.Fatalf("Publish() error = %v, want *driver.PublishError", err)
	}
	failure, ok := publishErr.Failed[index]
	if !ok {
		t.Fatalf("failed indexes = %v, want index %d", publishErr.Failed, index)
	}
	assertClassification(t, fmt.Sprintf("Failed[%d]", index), failure, driver.KindTooLarge)
}
