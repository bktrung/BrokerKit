package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/retry"
)

const (
	defaultHandlerTimeout         = 30 * time.Second
	defaultRetryWeightDivisor     = 2
	defaultPrefetchFactor         = 2
	retryBudgetMultiplier         = 2
	minimumLaneCapacity           = 3
	stuckPhaseMultiplier          = 2
	stuckAbortMultiplier          = 4
	deathErrorCap                 = 4 << 10
	topologyDeliveryLimitHeadroom = 5
	maxLoggedDeathDetailKeys      = 8
	maxConsumerRepairs            = 2
)

func processDelivery(r *Runner, ctx context.Context, item delivery) {
	if starter, ok := item.message.Settle.(driver.Starter); ok && starter.Start() != nil {
		// The message is someone else's now, and there is nothing to settle.
		if r.observed() {
			observeDelivery(r, ObserverDeliveryLost, item.message)
		}
		r.inflight.Done()
		return
	}
	abandoned := false
	state := &deliveryState{}
	var envelope Envelope
	defer func() {
		if recovered := recover(); recovered != nil {
			err := fmt.Errorf("handler panic: %v\n%s", recovered, debug.Stack())
			deadLetterAndSettle(r, ctx, item.message, envelope, ReasonPanic, err, state)
		}
		if !state.settled && !state.attempted && abandoned {
			_ = nackDelivery(r, runnerSettlementContext(r, ctx), item.message, driver.NackOptions{Requeue: true}, state)
		}
		retryDeliverySettlement(r, ctx, item.message, state)
		// Remove from inflight only after settlement finishes so Drain never
		// observes zero while the broker still owns the delivery.
		r.inflight.Done()
	}()
	dispatchMessage(r, ctx, item.message, &envelope, &abandoned, state)
}

func effectiveMaxAttempts(eventMaxAttempts, policyMaxAttempts int) int {
	if eventMaxAttempts > 0 && eventMaxAttempts < policyMaxAttempts {
		return eventMaxAttempts
	}
	return policyMaxAttempts
}

// dispatchMessage returns true only after the delivery's settlement path has
// completed; classification and settlement stay outside middleware. state
// carries the delivery's settlement bookkeeping and is required: it is where
// the header limit and the pending drop report are recorded, so a call site
// must hold the delivery's own state rather than a temporary nothing else sees.
func dispatchMessage(r *Runner, ctx context.Context, message driver.InboundMessage, envelopeOut *Envelope, abandoned *bool, state *deliveryState) bool {
	state.headerMaxBytes = r.currentPlan().headerMaxBytes
	headers := inboundHeaders(message.Headers)
	state.headers = headers
	envelope, err := DecodeHeaders(headers)
	if err != nil {
		return deadLetterAndSettle(r, ctx, message, Envelope{}, ReasonDecode, err, state)
	}
	if envelope.Attempt < 1 {
		envelope.Attempt = 1
	}
	maxAttempts := effectiveMaxAttempts(envelope.MaxAttempts, r.subscription.Retry.MaxAttempts)
	*envelopeOut = envelope
	if retry.CounterRunaway(envelope.Attempt, maxAttempts) {
		return deadLetterAndSettle(r, ctx, message, envelope, ReasonPoison, errors.New("retry counter exceeded sanity margin"), state)
	}
	if max := r.client.config.Codec.MaxBodyBytes; max > 0 && len(message.Body) > max {
		return deadLetterAndSettle(r, ctx, message, envelope, ReasonDecode, fmt.Errorf("body exceeds codec.maxBodyBytes (%d)", max), state)
	}
	if envelope.Expiry != nil && !envelope.Expiry.After(r.client.options.clock.Now()) {
		return deadLetterAndSettle(r, ctx, message, envelope, ReasonExpired, errors.New("event expired before handling"), state)
	}
	handler := matchHandler(r.subscription.Handlers, envelope.Type)
	if handler == nil {
		if r.subscription.UnmatchedPolicy == DeadLetter {
			return deadLetterAndSettle(r, ctx, message, envelope, ReasonUnmatched, errors.New("no handler matched event type"), state)
		}
		return discardAndSettle(r, runnerSettlementContext(r, ctx), message, Discarded{Envelope: envelope, Reason: DiscardUnmatched}, state)
	}
	// The codec comes after the handler match, so a subscription needs codecs only
	// for the events it handles.
	eventCodec, err := r.client.codecForContentType(envelope.DataContentType)
	if err != nil {
		return deadLetterAndSettle(r, ctx, message, envelope, ReasonDecode, err, state)
	}
	eventEnvelope := envelope
	eventEnvelope.MaxAttempts = maxAttempts
	event := &Event{envelope: eventEnvelope, raw: slices.Clone(message.Body), codec: eventCodec, headers: headers}
	result := invokeHandlerMessage(r, ctx, handler, event, message)

	if result.processCtx != nil {
		state.processCtx = result.processCtx
	}
	if result.stuck {
		*abandoned = true
		return false
	}
	if result.panic != nil {
		return deadLetterAndSettle(r, ctx, message, envelope, ReasonPanic, result.panic, state)
	}
	if result.err == nil {
		return ackDelivery(r, runnerSettlementContext(r, ctx), message, state)
	}
	outcome := classifyRetryError(result.err)
	switch outcome {
	case retryOutcomeDrop:
		return discardAndSettle(r, runnerSettlementContext(r, ctx), message, Discarded{Envelope: envelope, Reason: DiscardDropped, Err: result.err}, state)
	case retryOutcomeTerminal:
		return deadLetterAndSettle(r, ctx, message, envelope, ReasonTerminal, result.err, state)
	}
	if envelope.Attempt >= maxAttempts {
		return deadLetterAndSettle(r, ctx, message, envelope, ReasonMaxAttempts, result.err, state)
	}
	return retryAndSettle(r, ctx, message, envelope, result.err, state)
}

type retryOutcome uint8

const (
	retryOutcomeRetry retryOutcome = iota
	retryOutcomeDrop
	retryOutcomeTerminal
)

func classifyRetryError(err error) retryOutcome {
	switch {
	case IsTerminal(err):
		return retryOutcomeTerminal
	case IsDropped(err):
		return retryOutcomeDrop
	}
	return retryOutcomeRetry
}

func processOutcome(result handlerResult, event *Event) (ObserverOutcome, ErrorClass, bool) {
	if result.panic != nil {
		return ObserverOutcomeError, ErrorClassPanic, true
	}
	if result.err == nil {
		return ObserverOutcomeOK, "", true
	}
	if IsTerminal(result.err) {
		return ObserverOutcomeError, ErrorClassTerminal, true
	}
	if IsDropped(result.err) {
		return ObserverOutcomeError, ErrorClassDropped, true
	}
	if event != nil && event.MaxAttempts() > 0 && event.Attempt() >= event.MaxAttempts() {
		return ObserverOutcomeError, ErrorClassMaxAttempts, true
	}
	return ObserverOutcomeError, ErrorClassRetryable, false
}

// deathReasonClass maps a death reason to the bounded error class carried on
// poison rejected events. Anything outside the known reasons is _OTHER.
func deathReasonClass(reason DeathReason) ErrorClass {
	switch reason {
	case ReasonDecode:
		return ErrorClassDecode
	case ReasonPanic:
		return ErrorClassPanic
	case ReasonExpired:
		return ErrorClassExpired
	case ReasonUnmatched:
		return ErrorClassUnmatched
	case ReasonMaxAttempts:
		return ErrorClassMaxAttempts
	case ReasonTerminal:
		return ErrorClassTerminal
	case ReasonPoison:
		return ErrorClassPoison
	default:
		return ErrorClassOther
	}
}

func (r *Runner) observed() bool {
	return r != nil && r.client != nil && r.client.observer != nil
}

// startStage starts an observed stage whose Finish carries the Start's
// identity. Callers check observed before building the event; the zero guard
// is a no-op.
func (r *Runner) startStage(ctx context.Context, start StartEvent) (context.Context, observerFinishGuard) {
	start.At = r.client.options.clock.Now()
	next, token := r.client.observeStart(ctx, start)
	guard := r.client.newObserverGuard(start.Kind, token)
	guard.base = FinishEvent{
		Topic: start.Topic, Subscription: start.Subscription, ConsumerGroup: start.ConsumerGroup,
		EventType: start.EventType, Priority: start.Priority, PriorityKnown: true,
		Attempt: start.Attempt, Destination: start.Destination,
		MessageID: start.MessageID, CorrelationID: start.CorrelationID,
	}
	return next, guard
}

// eventFromDelivery builds the read-only Event view of an inbound delivery,
// for handing to code outside the normal handler dispatch path (such as the
// error handler) that still needs to identify which message an async
// failure is about.
func eventFromDelivery(r *Runner, message driver.InboundMessage, envelope Envelope, headers map[string]string) *Event {
	if headers == nil {
		headers = inboundHeaders(message.Headers)
	}
	eventCodec, _ := r.client.codecForContentType(envelope.DataContentType)
	eventEnvelope := envelope
	eventEnvelope.MaxAttempts = effectiveMaxAttempts(envelope.MaxAttempts, r.subscription.Retry.MaxAttempts)
	return &Event{envelope: eventEnvelope, raw: slices.Clone(message.Body), codec: eventCodec, headers: headers}
}

// resolveDeliveryTopic returns the topic family the delivery came from. A
// declared destination decides it, not the envelope: a producer controls the
// headers and must not steer a message to another family's retry or dead-letter
// destination, and a publish with WithTopic keeps an event type of a different
// family. Only an undeclared destination falls back to envelope.Type.
func resolveDeliveryTopic(r *Runner, envelope Envelope, message driver.InboundMessage) string {
	if lane, ok := r.currentPlan().byDestination[message.Destination]; ok {
		return lane.topic
	}
	return topicFor(envelope.Type)
}

// resolveDeliveryPriority returns the priority of the lane the delivery came
// from, for the same reason. Only an undeclared destination falls back to
// envelope.Priority.
func resolveDeliveryPriority(r *Runner, envelope Envelope, message driver.InboundMessage) Priority {
	if lane, ok := r.currentPlan().byDestination[message.Destination]; ok {
		return lane.priority
	}
	return envelope.Priority
}

// inboundHeaders converts the values through one shared string, so a delivery
// costs one copy instead of one per header.
func inboundHeaders(headers []driver.Header) map[string]string {
	total := 0
	for _, header := range headers {
		total += len(header.Value)
	}
	var values strings.Builder
	values.Grow(total)
	for _, header := range headers {
		values.Write(header.Value)
	}
	rest := values.String()
	result := make(map[string]string, len(headers))
	for _, header := range headers {
		n := len(header.Value)
		result[header.Key], rest = rest[:n], rest[n:]
	}
	return result
}
