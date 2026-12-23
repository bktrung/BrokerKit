package conformance

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/bktrung/brokerkit/driver"
)

func runSettle(group *groupContext) {
	group.Check("ack removes delivered message from broker view", func(t *testing.T) {
		dest := group.dest("settle.ack")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublish(t, group, producer, dest)
		ackMessage(t, group, receiveMessage(t, group, consumer))
		waitForDrained(t, group, dest)
		group.record(BehaviorEvent{ID: "ack-visible", Outcome: "ack", FinalDestination: dest})
	})

	group.Check("requeue nack returns the message for redelivery", func(t *testing.T) {
		dest := group.dest("settle.requeue")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublish(t, group, producer, dest)
		first := receiveMessage(t, group, consumer)
		// Pause before Nack so synchronous redelivery doesn't race the inspector.
		pauser, hasPause := consumer.(driver.Pauser)
		if hasPause {
			if err := pauser.Pause(dest); err != nil {
				t.Fatalf("Pause() error = %v", err)
			}
		}
		mustNack(t, group, first, driver.NackOptions{Requeue: true})
		waitForView(t, group, "requeue nack to return the message", dest, func(v BrokerView) bool { return v.Ready+v.Unsettled == 1 })
		if hasPause {
			if err := pauser.Resume(dest); err != nil {
				t.Fatalf("Resume() error = %v", err)
			}
		}
		second := receiveMessage(t, group, consumer)
		if group.effective.NativeDeliveryCount && second.DeliveryCount < 1 {
			t.Fatalf("redelivery count=%d, want at least 1", second.DeliveryCount)
		}
		ackMessage(t, group, second)
		waitForDrained(t, group, dest)
		group.record(BehaviorEvent{ID: "nack-requeue", Outcome: "redelivered", AttemptCount: 2, FinalDestination: dest})
	})

	group.Check("zero-value nack does not requeue", func(t *testing.T) {
		dest := group.dest("settle.discard")
		producer, consumer := openPair(t, group, dest, 2)
		mustPublish(t, group, producer, dest)
		mustNack(t, group, receiveMessage(t, group, consumer), driver.NackOptions{})
		// The control message proves that dispatch is live for this destination while
		// the discarded one stays absent.
		mustPublish(t, group, producer, dest)
		control := receiveMessage(t, group, consumer)
		waitForStable(t, group, "discarded message to stay absent", func() (bool, string) {
			view := inspectDestination(t, group, dest)
			return view.Ready == 0 && view.Unsettled == 1, fmt.Sprintf("view=%+v", view)
		})
		ackMessage(t, group, control)
		group.record(BehaviorEvent{ID: "nack-discard", Outcome: "discarded", FinalDestination: dest})
	})

	group.Check("discard nack does not deliver after settlement", func(t *testing.T) {
		checkNoRedeliveryAfter(t, group, group.dest("settle.no-redelivery"), "no-redelivery", "discarded", func(m driver.InboundMessage) {
			mustNack(t, group, m, driver.NackOptions{Requeue: false})
		})
	})

	group.Check("acked message is never redelivered", func(t *testing.T) {
		checkNoRedeliveryAfter(t, group, group.dest("settle.ack-no-redelivery"), "ack-no-redelivery", "ack", func(m driver.InboundMessage) {
			ackMessage(t, group, m)
		})
	})

	group.Check("settling an already-acked message stays safe after a clean stop", func(t *testing.T) {
		dest := group.dest("settle.after-stop")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublish(t, group, producer, dest)
		message := receiveMessage(t, group, consumer)
		ackMessage(t, group, message)
		// A clean Stop requires zero outstanding messages, so this reaches the message
		// only through its already-settled path, not a stop while unsettled.
		if err := consumer.Stop(group.ctx); err != nil {
			t.Fatal(err)
		}
		assertErrIsAndKind(t, "settle after stop", message.Settle.Ack(group.ctx), driver.ErrAlreadySettled, driver.KindFatal)
		group.record(BehaviorEvent{ID: "settle-after-stop", Outcome: "already-settled", FinalDestination: dest})
	})

	group.Check("ack then ack is already settled", func(t *testing.T) {
		assertDoubleSettlement(t, group, group.dest("settle.double-ack"),
			func(m driver.InboundMessage) error { return m.Settle.Ack(group.ctx) },
			func(m driver.InboundMessage) error { return m.Settle.Ack(group.ctx) },
			BrokerView{Ready: 0, Unsettled: 0})
		group.record(BehaviorEvent{ID: "double-ack", Outcome: "already-settled", FinalDestination: "settle.double-ack"})
	})

	group.Check("ack then nack is already settled", func(t *testing.T) {
		assertDoubleSettlement(t, group, group.dest("settle.ack-nack"),
			func(m driver.InboundMessage) error { return m.Settle.Ack(group.ctx) },
			func(m driver.InboundMessage) error {
				return m.Settle.Nack(group.ctx, driver.NackOptions{Requeue: true})
			},
			BrokerView{Ready: 0, Unsettled: 0})
		group.record(BehaviorEvent{ID: "ack-nack", Outcome: "already-settled", FinalDestination: "settle.ack-nack"})
	})

	group.Check("nack then ack is already settled", func(t *testing.T) {
		assertDoubleSettlement(t, group, group.dest("settle.nack-ack"),
			func(m driver.InboundMessage) error { return m.Settle.Nack(group.ctx, driver.NackOptions{}) },
			func(m driver.InboundMessage) error { return m.Settle.Ack(group.ctx) },
			BrokerView{Ready: 0, Unsettled: 0})
		group.record(BehaviorEvent{ID: "nack-ack", Outcome: "already-settled", FinalDestination: "settle.nack-ack"})
	})

	group.Check("nack then nack is already settled", func(t *testing.T) {
		// Synchronous redelivery occupies the sole consumer's free prefetch slot.
		assertDoubleSettlement(t, group, group.dest("settle.double-nack"),
			func(m driver.InboundMessage) error {
				return m.Settle.Nack(group.ctx, driver.NackOptions{Requeue: true})
			},
			func(m driver.InboundMessage) error {
				return m.Settle.Nack(group.ctx, driver.NackOptions{Requeue: true})
			},
			BrokerView{Ready: 0, Unsettled: 1})
		group.record(BehaviorEvent{ID: "double-nack", Outcome: "already-settled", FinalDestination: "settle.double-nack"})
	})

	group.Check("out-of-order settlement accounts for every message", func(t *testing.T) {
		dest := group.dest("settle.out-of-order")
		producer := newPlacedProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		consumer := openConsumer(t, group, dest, 3)
		publishPlacedCount(t, group, producer, dest, 3)
		messages := []driver.InboundMessage{receiveMessage(t, group, consumer), receiveMessage(t, group, consumer), receiveMessage(t, group, consumer)}
		for _, index := range []int{1, 0, 2} {
			ackMessage(t, group, messages[index])
		}
		waitForDrained(t, group, dest)
		group.record(BehaviorEvent{ID: "out-of-order", Outcome: "ack", FinalDestination: dest})
	})

	group.Check("out-of-order requeue and ack lose nothing", func(t *testing.T) {
		dest := group.dest("settle.mixed-order")
		producer := newPlacedProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		consumer := openConsumer(t, group, dest, 3)
		publishPlacedCount(t, group, producer, dest, 3)
		messages := []driver.InboundMessage{receiveMessage(t, group, consumer), receiveMessage(t, group, consumer), receiveMessage(t, group, consumer)}
		pauser, hasPause := consumer.(driver.Pauser)
		if hasPause {
			if err := pauser.Pause(dest); err != nil {
				t.Fatalf("Pause() error = %v", err)
			}
		}
		mustNack(t, group, messages[1], driver.NackOptions{Requeue: true})
		ackMessage(t, group, messages[0])
		mustNack(t, group, messages[2], driver.NackOptions{})
		waitForView(t, group, "mixed settlements to expose one requeue", dest, func(v BrokerView) bool { return v.Ready+v.Unsettled == 1 })
		if hasPause {
			if err := pauser.Resume(dest); err != nil {
				t.Fatalf("Resume() error = %v", err)
			}
		}
		ackMessage(t, group, receiveMessage(t, group, consumer))
		waitForDrained(t, group, dest)
		group.record(BehaviorEvent{ID: "mixed-order", Outcome: "redelivered", AttemptCount: 2, FinalDestination: dest})
	})

	group.Check("settlement after failed stop is safe", func(t *testing.T) {
		dest := group.dest("settle.stop")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublish(t, group, producer, dest)
		message := receiveMessage(t, group, consumer)
		if err := consumer.Stop(group.ctx); err == nil {
			t.Fatal("Stop() succeeded with an outstanding message")
		}
		ackMessage(t, group, message)
		if err := consumer.Stop(group.ctx); err != nil {
			t.Fatal(err)
		}
		group.record(BehaviorEvent{ID: "stop-after-settlement", Outcome: "ack", FinalDestination: dest})
	})

	group.Check("distinct messages settle concurrently", func(t *testing.T) {
		dest := group.dest("settle.concurrent")
		producer := newPlacedProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
		consumer := openConsumer(t, group, dest, 4)
		publishPlacedCount(t, group, producer, dest, 4)
		messages := make([]driver.InboundMessage, 4)
		for i := range messages {
			messages[i] = receiveMessage(t, group, consumer)
		}
		errorsCh := make(chan error, len(messages))
		var wg sync.WaitGroup
		for _, message := range messages {
			wg.Go(func() { errorsCh <- message.Settle.Ack(group.ctx) })
		}
		wg.Wait()
		close(errorsCh)
		for err := range errorsCh {
			if err != nil {
				t.Fatal(err)
			}
		}
		waitForDrained(t, group, dest)
		group.record(BehaviorEvent{ID: "concurrent", Outcome: "ack", FinalDestination: dest})
	})

	group.Check("cancelled ack leaves the message unsettled", func(t *testing.T) {
		dest := group.dest("settle.cancel-ack")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublish(t, group, producer, dest)
		message := receiveMessage(t, group, consumer)
		ctx, cancel := context.WithCancel(group.ctx)
		cancel()
		assertCancelled(t, "Ack", message.Settle.Ack(ctx))
		waitForStable(t, group, "cancelled ack to leave the message unsettled", func() (bool, string) {
			view := inspectDestination(t, group, dest)
			return view.Unsettled == 1, fmt.Sprintf("view=%+v", view)
		})
		// A live ack must still succeed, which proves the cancelled one settled nothing.
		ackMessage(t, group, message)
		group.record(BehaviorEvent{ID: "cancel-ack", Outcome: "cancelled", FinalDestination: dest})
	})

	group.Check("cancelled nack leaves the message unsettled", func(t *testing.T) {
		dest := group.dest("settle.cancel-nack")
		producer, consumer := openPair(t, group, dest, 1)
		mustPublish(t, group, producer, dest)
		message := receiveMessage(t, group, consumer)
		ctx, cancel := context.WithCancel(group.ctx)
		cancel()
		assertCancelled(t, "Nack", message.Settle.Nack(ctx, driver.NackOptions{Requeue: true}))
		waitForStable(t, group, "cancelled nack to leave the message unsettled", func() (bool, string) {
			view := inspectDestination(t, group, dest)
			return view.Unsettled == 1, fmt.Sprintf("view=%+v", view)
		})
		// A live nack must still succeed and redeliver, which proves the cancelled one
		// settled nothing.
		mustNack(t, group, message, driver.NackOptions{Requeue: true})
		ackMessage(t, group, receiveMessage(t, group, consumer))
		group.record(BehaviorEvent{ID: "cancel-nack", Outcome: "cancelled", AttemptCount: 2, FinalDestination: dest})
	})
}

func checkNoRedeliveryAfter(t *testing.T, group *groupContext, dest, eventID, outcome string, settle func(driver.InboundMessage)) {
	t.Helper()
	producer, consumer := openPair(t, group, dest, 2)
	mustPublish(t, group, producer, dest)
	settle(receiveMessage(t, group, consumer))
	// Positive control proves delivery stays live during the stability window.
	mustPublish(t, group, producer, dest)
	control := receiveMessage(t, group, consumer)
	ackMessage(t, group, control)
	assertNoDelivery(t, group, consumer, "settled message to stay out of Messages")
	group.record(BehaviorEvent{ID: eventID, Outcome: outcome, FinalDestination: dest})
}

// assertDoubleSettlement checks that a second settlement returns fatal
// ErrAlreadySettled without altering the broker view produced by the first. The
// caller states wantAfterFirst, because a baseline read back from the broker could
// already include an effect of the second.
func assertDoubleSettlement(t *testing.T, group *groupContext, dest string, first, second func(driver.InboundMessage) error, wantAfterFirst BrokerView) {
	t.Helper()
	producer, consumer := openPair(t, group, dest, 1)
	mustPublish(t, group, producer, dest)
	message := receiveMessage(t, group, consumer)
	if err := first(message); err != nil {
		t.Fatal(err)
	}
	waitForView(t, group, "first settlement to reach its expected view", dest, func(got BrokerView) bool { return got == wantAfterFirst })
	assertErrIsAndKind(t, "second settlement", second(message), driver.ErrAlreadySettled, driver.KindFatal)
	waitForStable(t, group, "already-settled delivery to leave the broker view unchanged", func() (bool, string) {
		got := inspectDestination(t, group, dest)
		return got == wantAfterFirst, fmt.Sprintf("view=%+v, want=%+v", got, wantAfterFirst)
	})
	// A requeuing first settlement leaves a redelivered copy; settle it so the
	// consumer can stop.
	if wantAfterFirst.Unsettled > 0 {
		ackMessage(t, group, receiveMessage(t, group, consumer))
	}
}
