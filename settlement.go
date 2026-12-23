package brokerkit

import (
	"context"
	"errors"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

// settlementOperation is the settlement call last made for a delivery. Zero means
// none was made, which is how a failed successor hand-off leaves its delivery, and
// the deferred retry then leaves it alone.
type settlementOperation uint8

const (
	settlementOperationAck settlementOperation = iota + 1
	settlementOperationNack
)

type deliveryState struct {
	attempted      bool
	settled        bool
	operation      settlementOperation
	handled        bool // true only for handled acks (resets consumer repair budget)
	nackOptions    driver.NackOptions
	poisonDrop     *poisonDropReport
	discard        Discarded
	discardPending bool
	processCtx     context.Context // set when observed; parents the successor publish's span
	headerMaxBytes int
	headers        map[string]string
}

// The retry budget is small and fixed so a drain stays bounded even when every
// settlement call keeps failing.
const (
	settlementRetryAttempts = 3
	settlementRetryBackoff  = 20 * time.Millisecond
)

// retryDeliverySettlement retries an unsettled delivery's last operation in
// kind within settlementRetryAttempts; a failed ack also attempts a requeue nack.
// The driver keeps a delivery whose settlement call failed, so giving up after one
// attempt would let a drain read zero in flight for work the driver still holds.
func retryDeliverySettlement(r *Runner, ctx context.Context, message driver.InboundMessage, state *deliveryState) {
	// The requeue fallback records a nack in state.operation, so the round's
	// operation and handled bit are fixed here to keep retrying a failed ack
	// with its original semantics.
	operation := state.operation
	handled := state.handled
	for round := 0; !state.settled && round < settlementRetryAttempts; round++ {
		sctx := runnerSettlementContext(r, ctx)
		switch operation {
		case settlementOperationAck:
			ackDeliveryAs(r, sctx, message, handled, state)
			if state.settled {
				return
			}
			_ = nackDelivery(r, sctx, message, driver.NackOptions{Requeue: true}, state)
		case settlementOperationNack:
			_ = nackDelivery(r, sctx, message, state.nackOptions, state)
		default:
			return
		}
		if state.settled {
			return
		}
		if err := r.client.options.clock.Sleep(sctx, settlementRetryBackoff); err != nil {
			return
		}
	}
}

func discardAndSettle(r *Runner, ctx context.Context, message driver.InboundMessage, payload Discarded, state *deliveryState) bool {
	if r.subscription.OnDiscarded != nil {
		payload.Body = append([]byte(nil), message.Body...)
		state.discard = payload
		state.discardPending = true
	}
	return ackDelivery(r, ctx, message, state)
}

// ackDelivery acknowledges the delivery, recording the outcome on state. state
// is required: it is the delivery's own settlement bookkeeping, and the
// deferred cleanup reads the operation it records here.
func ackDelivery(r *Runner, ctx context.Context, message driver.InboundMessage, state *deliveryState) bool {
	return ackDeliveryAs(r, ctx, message, true, state)
}

func startSettle(r *Runner, ctx context.Context, message driver.InboundMessage, op SettleOperation) observerFinishGuard {
	if !r.observed() {
		return observerFinishGuard{}
	}
	lane := r.currentPlan().byDestination[message.Destination]
	_, guard := r.startStage(ctx, StartEvent{
		Kind: ObserverSettle, Topic: lane.topic, Subscription: r.subscription.Name,
		ConsumerGroup: r.subscription.Name, Priority: lane.priority,
		Destination: message.Destination, Operation: op,
	})
	return guard
}

// ackDeliveryAs acknowledges the delivery; handled=true counts toward resetting
// the consumer repair budget.
func ackDeliveryAs(r *Runner, ctx context.Context, message driver.InboundMessage, handled bool, state *deliveryState) bool {
	if message.Settle == nil {
		return false
	}
	state.operation = settlementOperationAck
	state.handled = handled
	guard := startSettle(r, ctx, message, SettleAck)
	defer guard.abandon()
	err := message.Settle.Ack(ctx)
	state.attempted = true
	state.settled = err == nil
	guard.finishErr(err)
	if state.settled && handled && !r.handled.Load() {
		r.handled.Store(true)
	}
	if state.settled {
		reportPendingAfterAck(r, ctx, message, state)
	}
	return state.settled
}

func nackDelivery(r *Runner, ctx context.Context, message driver.InboundMessage, options driver.NackOptions, state *deliveryState) error {
	if message.Settle == nil {
		return errors.New("brokerkit: delivered message has no settler")
	}
	state.operation = settlementOperationNack
	state.nackOptions = options
	guard := startSettle(r, ctx, message, SettleNack)
	defer guard.abandon()
	err := message.Settle.Nack(ctx, options)
	state.attempted = true
	state.settled = err == nil
	guard.finishErr(err)
	if state.settled {
		state.poisonDrop = nil
		state.discard = Discarded{}
		state.discardPending = false
	}
	return err
}

func reportPendingAfterAck(r *Runner, ctx context.Context, message driver.InboundMessage, state *deliveryState) {
	if state == nil {
		return
	}
	poison := state.poisonDrop
	discard, discardPending := state.discard, state.discardPending
	// Consume intent before scheduling callbacks; subsequent settlement cleanup
	// must not report the same delivery a second time.
	state.poisonDrop = nil
	state.discard = Discarded{}
	state.discardPending = false
	if poison != nil {
		reportPoisonDrop(r, ctx, message, *poison)
	}
	if discardPending {
		runnerNotifyDiscarded(r, ctx, discard)
	}
}
