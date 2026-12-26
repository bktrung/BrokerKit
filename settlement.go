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
	final          bool // the driver refused the settlement for good; repeating it cannot help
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

// finished reports whether there is no settlement call left to make.
func (s *deliveryState) finished() bool { return s.settled || s.final }

// recordOutcome keeps the result of a settlement call.
func (s *deliveryState) recordOutcome(err error) {
	s.attempted = true
	s.settled = err == nil
	s.final = errors.Is(err, driver.ErrDeliveryLost) || errors.Is(err, driver.ErrAlreadySettled)
}

// forgetDrop clears a drop that is reported, or that is not this consumer's to report.
func (s *deliveryState) forgetDrop() {
	s.poisonDrop = nil
	s.discard = Discarded{}
	s.discardPending = false
}

// The retry budget is small and fixed so a drain stays bounded even when every
// settlement call keeps failing.
const (
	settlementRetryAttempts = 3
	settlementRetryBackoff  = 20 * time.Millisecond
)

// retryDeliverySettlement repeats a delivery's last settlement call within
// settlementRetryAttempts. A failed ack is only ever repeated as an ack: the message
// was handled, and asking for it again would handle it twice.
//
// The driver keeps a delivery whose settlement call failed, so giving up after one
// attempt would let a drain read zero in flight for work the driver still holds.
func retryDeliverySettlement(r *Runner, ctx context.Context, message driver.InboundMessage, state *deliveryState) {
	for round := 0; !state.finished() && round < settlementRetryAttempts; round++ {
		sctx := runnerSettlementContext(r, ctx)
		switch state.operation {
		case settlementOperationAck:
			ackDeliveryAs(r, sctx, message, state.handled, state)
		case settlementOperationNack:
			_ = nackDelivery(r, sctx, message, state.nackOptions, state)
		default:
			return
		}
		if state.finished() {
			return
		}
		if err := r.client.options.clock.Sleep(sctx, settlementRetryBackoff); err != nil {
			break
		}
	}
	// The driver may still store this ack by itself, and then nothing else would ever
	// mention the message. A drop is reported now rather than perhaps never.
	if !state.finished() && state.operation == settlementOperationAck {
		reportPendingDrop(r, runnerSettlementContext(r, ctx), message, state, false)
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
	state.recordOutcome(err)
	guard.finishErr(err)
	if state.settled && handled && !r.handled.Load() {
		r.handled.Store(true)
	}
	switch {
	case errors.Is(err, driver.ErrDeliveryLost):
		state.forgetDrop() // the next owner of the message reports it
	case state.finished():
		// A delivery that is already settled was acknowledged by an earlier attempt.
		reportPendingDrop(r, ctx, message, state, true)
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
	state.recordOutcome(err)
	guard.finishErr(err)
	if state.finished() {
		state.forgetDrop()
	}
	return err
}

// reportPendingDrop reports a dropped message once, after the ack attempts. confirmed
// is false when no attempt succeeded.
func reportPendingDrop(r *Runner, ctx context.Context, message driver.InboundMessage, state *deliveryState, confirmed bool) {
	poison := state.poisonDrop
	discard, discardPending := state.discard, state.discardPending
	// Consume intent before scheduling callbacks; subsequent settlement cleanup
	// must not report the same delivery a second time.
	state.forgetDrop()
	if poison != nil {
		reportPoisonDrop(r, ctx, message, *poison, confirmed)
	}
	if discardPending {
		runnerNotifyDiscarded(r, ctx, discard)
	}
}
