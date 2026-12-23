package conformance

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

const drainPromptTimeout = time.Second

func runDrain(group *groupContext) {
	group.Check("drain returns without waiting for outstanding work", func(t *testing.T) {
		dest := group.dest("drain.prompt")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublish(t, group, producer, dest)
		message := receiveMessage(t, group, consumer)
		done := make(chan error, 1)
		go func() { done <- consumer.Drain(group.ctx) }()
		deadline, cancel := context.WithTimeout(group.ctx, drainPromptTimeout)
		defer cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Drain() error = %v", err)
			}
		case <-deadline.Done():
			ackMessage(t, group, message)
			t.Fatal("Drain() waited for outstanding work")
		}
		ackMessage(t, group, message)
		group.record(BehaviorEvent{ID: "drain-prompt", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("drained consumer receives no new messages", func(t *testing.T) {
		dest := group.dest("drain.no-new")
		producer, drained := openPair(t, group, dest, 1)
		if err := drained.Drain(group.ctx); err != nil {
			t.Fatalf("Drain() error = %v", err)
		}
		survivor := openConsumer(t, group, dest, 1)
		publishCount(t, group, producer, dest, 4)
		ackAll(t, group, survivor, 4)
		assertNoDelivery(t, group, drained, "drained consumer to stay empty while survivor receives")
		group.record(BehaviorEvent{ID: "drain-no-new", Outcome: "withheld", FinalDestination: dest})
	})

	group.Check("outstanding delivery remains settleable after drain", func(t *testing.T) {
		dest := group.dest("drain.settleable")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublish(t, group, producer, dest)
		message := receiveMessage(t, group, consumer)
		if err := consumer.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		ackMessage(t, group, message)
		group.record(BehaviorEvent{ID: "drain-settleable", Outcome: "acked", FinalDestination: dest})
	})

	group.Check("drain leaves Messages open", func(t *testing.T) {
		dest := group.dest("drain.messages-open")
		producer, consumer := openPair(t, group, dest, 1)
		if err := consumer.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		survivor := openConsumer(t, group, dest, 1)
		mustPublish(t, group, producer, dest, []byte("control")...)
		ackMessage(t, group, receiveMessage(t, group, survivor))
		assertNoDelivery(t, group, consumer, "drained Messages channel to remain open")
		group.record(BehaviorEvent{ID: "drain-messages-open", Outcome: "open", FinalDestination: dest})
	})

	group.Check("settlement clears broker unsettled count after drain", func(t *testing.T) {
		dest := group.dest("drain.unsettled")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublish(t, group, producer, dest)
		message := receiveMessage(t, group, consumer)
		if err := consumer.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		waitForView(t, group, "drain to retain the in-flight broker delivery", dest, func(v BrokerView) bool { return v.Unsettled == 1 })
		ackMessage(t, group, message)
		waitForView(t, group, "drained settlement to clear broker unsettled count", dest, func(v BrokerView) bool { return v.Unsettled == 0 })
		group.record(BehaviorEvent{ID: "drain-unsettled", Outcome: "cleared", FinalDestination: dest})
	})

	group.Check("drain cycle accounts for every published message", func(t *testing.T) {
		dest := group.dest("drain.accounting")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublishMsgs(t, group, producer,
			driver.OutboundMessage{Destination: dest, Body: []byte("in-flight")},
			driver.OutboundMessage{Destination: dest, Body: []byte("ready")},
		)
		message := receiveMessage(t, group, consumer)
		if err := consumer.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		ackMessage(t, group, message)
		waitForView(t, group, "drain cycle to account for settled and ready messages", dest, func(v BrokerView) bool {
			return v.Ready == 1 && v.Unsettled == 0
		})
		group.record(BehaviorEvent{ID: "drain-accounting", Outcome: "lossless", FinalDestination: dest})
	})

	group.Check("stop refuses outstanding work as a fatal error", func(t *testing.T) {
		dest := group.dest("drain.refusal")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublish(t, group, producer, dest)
		message := receiveMessage(t, group, consumer)
		err := consumer.Stop(group.ctx)
		if errors.Is(err, driver.ErrDrainTimeout) {
			t.Fatalf("Stop() error = %v, want fatal refusal distinct from ErrDrainTimeout", err)
		}
		assertErrIsAndKind(t, "Stop", err, driver.ErrResourcesOutstanding, driver.KindFatal)
		if !strings.Contains(err.Error(), "stop") {
			t.Fatalf("Stop() error = %v, want operation name", err)
		}
		ackMessage(t, group, message)
		group.record(BehaviorEvent{ID: "drain-stop-refusal", Outcome: "fatal", FinalDestination: dest})
	})

	group.Check("expired stop deadline returns drain timeout", func(t *testing.T) {
		dest := group.dest("drain.timeout")
		_, consumer := openPair(t, group, dest, 1)
		// An already expired deadline checks the identity of ErrDrainTimeout. It does
		// not show a Stop that expires during its final flush.
		ctx, cancel := context.WithTimeout(group.ctx, 0)
		defer cancel()
		<-ctx.Done()
		err := consumer.Stop(ctx)
		if !errors.Is(err, driver.ErrDrainTimeout) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Stop() error = %v, want ErrDrainTimeout and context deadline", err)
		}
		assertClassification(t, "Stop", err, driver.KindTransient)
		group.record(BehaviorEvent{ID: "drain-timeout", Outcome: "timeout", FinalDestination: dest})
	})

	group.Check("stop refusal and timeout remain distinguishable", func(t *testing.T) {
		dest := group.dest("drain.distinguishable")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublish(t, group, producer, dest)
		message := receiveMessage(t, group, consumer)
		refusal := consumer.Stop(group.ctx)
		ctx, cancel := context.WithTimeout(group.ctx, 0)
		defer cancel()
		<-ctx.Done()
		timeout := consumer.Stop(ctx)
		if errors.Is(refusal, driver.ErrDrainTimeout) || !errors.Is(timeout, driver.ErrDrainTimeout) {
			t.Fatalf("Stop() errors refusal=%v timeout=%v, want distinct timeout sentinel", refusal, timeout)
		}
		ackMessage(t, group, message)
		group.record(BehaviorEvent{ID: "drain-errors-distinct", Outcome: "distinct", FinalDestination: dest})
	})

	group.Check("drain is idempotent", func(t *testing.T) {
		dest := group.dest("drain.idempotent")
		_, consumer := openPair(t, group, dest, 1)
		for range 2 {
			if err := consumer.Drain(group.ctx); err != nil {
				t.Fatalf("Drain() error = %v", err)
			}
		}
		group.record(BehaviorEvent{ID: "drain-idempotent", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("stop is idempotent", func(t *testing.T) {
		dest := group.dest("drain.stop-idempotent")
		_, consumer := openPair(t, group, dest, 1)
		for range 2 {
			if err := consumer.Stop(group.ctx); err != nil {
				t.Fatalf("Stop() error = %v", err)
			}
		}
		group.record(BehaviorEvent{ID: "drain-stop-idempotent", Outcome: "ok", FinalDestination: dest})
	})

	group.Check("stop completes a settled drain cycle", func(t *testing.T) {
		dest := group.dest("drain.stop")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublish(t, group, producer, dest)
		message := receiveMessage(t, group, consumer)
		if err := consumer.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		ackMessage(t, group, message)
		if err := consumer.Stop(group.ctx); err != nil {
			t.Fatalf("Stop() error = %v", err)
		}
		group.record(BehaviorEvent{ID: "drain-stop", Outcome: "stopped", FinalDestination: dest})
	})

	group.Check("successful stop closes Messages", func(t *testing.T) {
		dest := group.dest("drain.messages-closed")
		_, consumer := openPair(t, group, dest, 1)
		if err := consumer.Stop(group.ctx); err != nil {
			t.Fatal(err)
		}
		assertClosedChannel(t, group, "Messages to close after Stop", consumer.Messages())
		group.record(BehaviorEvent{ID: "drain-messages-closed", Outcome: "closed", FinalDestination: dest})
	})

	group.Check("release redelivers outstanding work", func(t *testing.T) {
		dest := group.dest("drain.release")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublish(t, group, producer, dest, []byte("release")...)
		message := receiveMessage(t, group, consumer)
		if err := consumer.Release(group.ctx); err != nil {
			t.Fatalf("Release() error = %v", err)
		}
		ackMessage(t, group, receiveBody(t, group, openConsumer(t, group, dest, 1), string(message.Body)))
		group.record(BehaviorEvent{ID: "drain-release-redelivery", Outcome: "redelivered", FinalDestination: dest})

		// Release hands back every delivery it did not settle, so an ack of a later
		// message must not carry an earlier unsettled one away. The acknowledged body may
		// arrive again: a driver that commits contiguously cannot commit past the earlier
		// one, and at-least-once delivery permits the repeat.
		ordered := group.dest("drain.release-after-ack")
		orderedProducer := newPlacedProducer(t, group, ordered, driver.ProducerConfig{Effective: &group.effective})
		orderedGroup := "drain-release-after-ack-" + group.runID + "-" + group.profile.String()
		holder := newConsumerFor(t, group, driver.ConsumerConfig{
			Group: orderedGroup, Destinations: []string{ordered}, Prefetch: 2,
			StartAt: driver.StartEarliest, Effective: &group.effective,
		})
		mustPublishMsgs(t, group, orderedProducer,
			driver.OutboundMessage{Destination: ordered, Key: []byte(placementKey(0)), Body: []byte("release-unsettled")},
			driver.OutboundMessage{Destination: ordered, Key: []byte(placementKey(1)), Body: []byte("release-acknowledged")},
		)
		outstanding, later := receiveMessage(t, group, holder), receiveMessage(t, group, holder)
		ackMessage(t, group, later)
		if err := holder.Release(group.ctx); err != nil {
			t.Fatalf("Release() after a later ack error = %v", err)
		}
		rejoiner := newConsumerFor(t, group, driver.ConsumerConfig{
			Group: orderedGroup, Destinations: []string{ordered}, Prefetch: 1,
			StartAt: driver.StartEarliest, Effective: &group.effective,
		})
		returned := false
		for range 2 {
			candidate := receiveMessage(t, group, rejoiner)
			ackMessage(t, group, candidate)
			if string(candidate.Body) == string(outstanding.Body) {
				returned = true
				break
			}
		}
		if !returned {
			t.Fatalf("release did not return the unsettled body %q to the group", outstanding.Body)
		}
		group.record(BehaviorEvent{ID: "drain-release-after-ack", Outcome: "redelivered", FinalDestination: ordered})
	})

	group.Check("release with no outstanding work closes Messages", func(t *testing.T) {
		dest := group.dest("drain.release-closed")
		_, consumer := openPair(t, group, dest, 1)
		if err := consumer.Release(group.ctx); err != nil {
			t.Fatalf("Release() error = %v", err)
		}
		assertClosedChannel(t, group, "Messages to close after Release", consumer.Messages())
		group.record(BehaviorEvent{ID: "drain-release-closed", Outcome: "closed", FinalDestination: dest})
	})

	group.Check("release is idempotent", func(t *testing.T) {
		dest := group.dest("drain.release-idempotent")
		_, consumer := openPair(t, group, dest, 1)
		for range 2 {
			if err := consumer.Release(group.ctx); err != nil {
				t.Fatalf("Release() error = %v", err)
			}
		}
		if err := consumer.Stop(group.ctx); err != nil {
			t.Fatalf("Stop() after Release error = %v", err)
		}
		stopped := openConsumer(t, group, dest, 1)
		if err := stopped.Stop(group.ctx); err != nil {
			t.Fatalf("Stop() error = %v", err)
		}
		if err := stopped.Release(group.ctx); err != nil {
			t.Fatalf("Release() after Stop error = %v", err)
		}
		group.record(BehaviorEvent{ID: "drain-release-idempotent", Outcome: "ok", FinalDestination: dest})
	})
}
