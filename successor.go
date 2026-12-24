package brokerkit

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/retry"
	"github.com/bktrung/brokerkit/internal/wire"
)

type poisonDropReport struct {
	envelope    Envelope
	headers     map[string]string
	topic       string
	reason      DeathReason
	headline    string
	description string
	logMessage  string
	cause       error
}

// successorPoint builds shared identity fields for consume-side point events.
func successorPoint(r *Runner, kind ObserverKind, message driver.InboundMessage, envelope Envelope, topic string) PointEvent {
	enqueuedAt, enqueuedAtSource := observerEnqueueFields(message)

	return PointEvent{
		Kind:             kind,
		At:               r.client.options.clock.Now(),
		Topic:            topic,
		Subscription:     r.subscription.Name,
		EventType:        envelope.Type,
		Priority:         envelope.Priority,
		Attempt:          successorAttempt(envelope),
		Destination:      message.Destination,
		MessageID:        envelope.ID,
		CorrelationID:    successorCorrelationID(envelope),
		DeliveryCount:    message.DeliveryCount,
		EnqueuedAt:       enqueuedAt,
		EnqueuedAtSource: enqueuedAtSource,
	}
}

func deadLetterAndSettle(r *Runner, ctx context.Context, message driver.InboundMessage, envelope Envelope, reason DeathReason, lastErr error, state *deliveryState) bool {
	// One resolution for every successor decision this delivery makes: the
	// decided and failed events, the dead-letter destination and the copy the
	// dead-letter publish names.
	topic := resolveDeliveryTopic(r, envelope, message)
	observeDeadLetter(r, ObserverDeadLetterDecided, message, envelope, reason, topic, nil)
	if err := deadLetter(r, ctx, message, envelope, reason, lastErr, topic, state); err != nil {
		observeDeadLetter(r, ObserverDeadLetterFailed, message, envelope, reason, topic, err)
		switch {
		case reason == ReasonPoison && isMissingDeadLetterRoute(err):
			state.poisonDrop = &poisonDropReport{
				envelope:    envelope,
				headers:     state.headers,
				topic:       topic,
				reason:      reason,
				headline:    "poison message dropped",
				description: "no dead-letter route available",
				logMessage:  "no dead-letter route",
				cause:       err,
			}
		case successorNeverPublishable(err):
			dropped := successorDropDescription(reason, err)
			state.poisonDrop = &poisonDropReport{
				envelope:    envelope,
				headers:     state.headers,
				topic:       topic,
				reason:      reason,
				headline:    "message dropped",
				description: dropped,
				logMessage:  dropped,
				cause:       err,
			}
		default:
			failSuccessorHandoff(r, runnerSettlementContext(r, ctx), "dead_letter", eventFromDelivery(r, message, envelope, state.headers), err)
			return false
		}
		return ackDeliveryAs(r, runnerSettlementContext(r, ctx), message, true, state)
	}
	return ackDeliveryAs(r, runnerSettlementContext(r, ctx), message, false, state)
}

func isMissingDeadLetterRoute(err error) bool {
	if errors.Is(err, driver.ErrDestinationMissing) {
		return true
	}
	kind, classified := driver.Classify(err)
	return classified && kind == driver.KindNotFound
}

// errSuccessorCopyUnencodable marks a successor copy that failed local encoding.
var errSuccessorCopyUnencodable = errors.New("brokerkit: successor copy cannot be encoded")

// successorNeverPublishable reports whether a copy will always be rejected
// (local encode error or broker KindTooLarge) and should settle instead of stalling.
func successorNeverPublishable(err error) bool {
	if errors.Is(err, errSuccessorCopyUnencodable) {
		return true
	}
	kind, classified := driver.Classify(err)
	return classified && kind == driver.KindTooLarge
}

// successorDropDescription names, for the drop report, why a successor that can
// never be published was dropped. It fills the slot the missing-route drop
// fills with the route it could not find.
func successorDropDescription(reason DeathReason, err error) string {
	shape := "dead-letter copy exceeds the broker limit"
	if errors.Is(err, errSuccessorCopyUnencodable) {
		shape = "dead-letter copy cannot be encoded"
	}
	return fmt.Sprintf("%s (death reason %s)", shape, reason)
}

func reportPoisonDrop(r *Runner, ctx context.Context, message driver.InboundMessage, report poisonDropReport, confirmed bool) {
	if !confirmed {
		report.description += "; the acknowledgement is not confirmed"
		report.logMessage += "; the acknowledgement is not confirmed"
	}
	if r.observed() {
		event := successorPoint(r, ObserverPoisonRejected, message, report.envelope, report.topic)
		event.ErrorClass = deathReasonClass(report.reason)
		event.Reason = report.reason
		r.client.observeRecord(event)
	}
	dropErr := fmt.Errorf("brokerkit: %s: event_id=%q destination=%q attempt=%d: %s: %w", report.headline, report.envelope.ID, message.Destination, report.envelope.Attempt, report.description, report.cause)
	if r.client.options.errorHandler == nil {
		lastResortRunnerLogger(r).LogAttrs(ctx, slog.LevelError, "brokerkit "+report.headline+"; "+report.logMessage,
			slog.String("event_id", report.envelope.ID),
			slog.String("destination", message.Destination),
			slog.Int("attempt", report.envelope.Attempt),
			slog.String("reason", report.reason.String()),
			slog.Any("error", report.cause))
		return
	}
	runnerNotifyError(r, ctx, eventFromDelivery(r, message, report.envelope, report.headers), dropErr)
}

// successorPublishSpec captures one retry or dead-letter copy so observation,
// trace injection, header encoding, and bounded publish share one path.
type successorPublishSpec struct {
	route       PublishRoute
	topic       string
	destination string
	messageID   string
	corrID      string
	eventType   string
	priority    Priority
	attempt     int
	encode      func(injectCtx context.Context) (*headerList, error)
}

func publishObservedSuccessor(r *Runner, ctx context.Context, message driver.InboundMessage, state *deliveryState, spec successorPublishSpec) error {
	var injectCtx context.Context
	var guard observerFinishGuard
	if r.observed() {
		observeCtx := cmp.Or(state.processCtx, ctx)
		injectCtx, guard = r.startStage(observeCtx, StartEvent{
			Kind: ObserverPublish, Topic: spec.topic, EventType: spec.eventType,
			Priority: spec.priority, Attempt: spec.attempt, Destination: spec.destination,
			MessageID: spec.messageID, CorrelationID: spec.corrID, Route: spec.route, BatchSize: 1,
		})
		defer guard.abandon()
	}
	headers, err := spec.encode(injectCtx) //nolint:contextcheck // the handler's process context parents the successor publish.
	if err != nil {
		err = fmt.Errorf("%w: %w", errSuccessorCopyUnencodable, err)
	} else {
		err = publishSuccessor(r, runnerSettlementContext(r, ctx), driver.OutboundMessage{
			Destination: spec.destination,
			Key:         append([]byte(nil), message.Key...),
			Headers:     headers.driverHeaders(),
			Body:        append([]byte(nil), message.Body...),
		})
	}
	guard.finishErr(err)
	return err
}

// injectTrace replaces the copy's trace context with the successor publish's.
func (r *Runner) injectTrace(ctx context.Context, envelope *Envelope) {
	if ctx == nil {
		return
	}
	if traceParent, traceState := r.client.injectTrace(ctx); traceParent != "" {
		envelope.TraceParent, envelope.TraceState = traceParent, traceState
	}
}

// deadLetter republishes message to its dead-letter destination without
// applying codec.maxBodyBytes (the broker already accepted this payload).
func deadLetter(r *Runner, ctx context.Context, message driver.InboundMessage, envelope Envelope, reason DeathReason, lastErr error, topic string, state *deliveryState) error {
	destination := deadLetterDestination(r, topic)
	inboundAttempt := successorAttempt(envelope)
	now := r.client.options.clock.Now().UTC()

	var death Envelope
	var notifyAttempt int
	spec := successorPublishSpec{
		route:       PublishRouteDeadLetter,
		topic:       topic,
		destination: destination,
		messageID:   envelope.ID,
		corrID:      successorCorrelationID(envelope),
		eventType:   envelope.Type,
		priority:    envelope.Priority,
		attempt:     inboundAttempt,
	}
	if reason == ReasonDecode && envelope.ID == "" {
		// Preserve raw headers when the envelope itself failed to decode. They
		// are carried as received, so no trace context is injected.
		spec.encode = func(context.Context) (*headerList, error) {
			var headers map[string]string
			if state.headers != nil {
				headers = maps.Clone(state.headers)
			} else {
				headers = inboundHeaders(message.Headers)
			}
			for key := range headers {
				if strings.HasPrefix(key, wire.DetailPrefix) {
					delete(headers, key)
				}
			}
			setDeathHeaders(headers, reason, lastErr, now, message.Destination)
			return capMalformedDeathHeaders(headerListOf(headers), state.headerMaxBytes)
		}
	} else {
		death = envelope
		if death.Attempt < 1 {
			death.Attempt = 1
		}
		if death.OriginalDest == "" {
			death.OriginalDest = message.Destination
		}
		death.DeathReason = reason
		death.DeathError = truncateError(lastErr)
		if reason == ReasonTerminal || reason == ReasonMaxAttempts {
			details, discarded := collectDeathDetails(lastErr)
			death.DeathDetails = details
			if len(discarded) > 0 {
				slices.Sort(discarded)
				logged := discarded
				if len(logged) > maxLoggedDeathDetailKeys {
					logged = logged[:maxLoggedDeathDetailKeys]
				}
				lastResortRunnerLogger(r).LogAttrs(ctx, slog.LevelWarn, "brokerkit death details discarded",
					slog.String("subscription", r.subscription.Name),
					slog.String("event_id", envelope.ID),
					slog.Any("keys", logged),
					slog.Int("count", len(discarded)))
			}
		} else {
			death.DeathDetails = nil
		}
		death.DeathTime = &now
		notifyAttempt = death.Attempt
		spec.encode = func(injectCtx context.Context) (*headerList, error) {
			r.injectTrace(injectCtx, &death)
			return death.encode(state.headerMaxBytes)
		}
	}

	if err := publishObservedSuccessor(r, ctx, message, state, spec); err != nil {
		return err
	}
	observeDeadLetter(r, ObserverDeadLetterPublished, message, envelope, reason, topic, nil)
	runnerNotifyDeadLetter(r, runnerSettlementContext(r, ctx), DeadLettered{
		Envelope:    death,
		Body:        append([]byte(nil), message.Body...),
		Reason:      reason,
		Attempt:     notifyAttempt,
		LastErr:     lastErr,
		Destination: destination,
	})
	return nil
}

func capMalformedDeathHeaders(h *headerList, maxHeaderBytes int) (*headerList, error) {
	limit := effectiveHeaderLimit(maxHeaderBytes, 0)
	if !h.shedTo(limit, []func(){
		func() { h.shrinkDeathError(limit, deathErrorFloor) },
		func() { h.drop(func(key string) bool { return !knownHeaders[key] }) },
		func() { h.shrinkDeathError(limit, 0) },
	}) {
		return nil, fmt.Errorf("brokerkit: malformed envelope dead-letter headers exceed cap: %w", ErrEnvelopeTooLarge)
	}
	return h, nil
}

// observeDeadLetter records one step of a dead-letter hand-off.
func observeDeadLetter(r *Runner, kind ObserverKind, message driver.InboundMessage, envelope Envelope, reason DeathReason, topic string, err error) {
	if !r.observed() {
		return
	}
	event := successorPoint(r, kind, message, envelope, topic)
	event.Reason = reason
	event.DeadLetterDestination = deadLetterDestination(r, topic)
	event.ErrorClass = errorClassOf(err)
	r.client.observeRecord(event)
}

// maxSuccessorPublishAttempts bounds retry/DLQ republish attempts so the
// handoff fits within the broker's consumer-liveness window.
const (
	maxSuccessorPublishAttempts = 3
	successorPublishBackoff     = 100 * time.Millisecond
)

func publishSuccessor(r *Runner, ctx context.Context, messages ...driver.OutboundMessage) error {
	var lastErr error
	for attempt := 1; attempt <= maxSuccessorPublishAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			if lastErr == nil {
				lastErr = err
			}
			break
		}
		err := publishMessages(r.client, ctx, messages...)
		if err == nil {
			return nil
		}
		lastErr = err
		if attempt == maxSuccessorPublishAttempts {
			break
		}
		if sleepErr := r.client.options.clock.Sleep(ctx, successorPublishBackoff); sleepErr != nil {
			break
		}
	}
	return lastErr
}

// successorHandoffError reports a successor copy that exhausted its republish
// budget while preserving the underlying cause for errors.Is/As and Classify.
type successorHandoffError struct {
	op    string
	cause error
}

func (e *successorHandoffError) Error() string {
	return fmt.Sprintf("brokerkit: %s successor handoff failed: %v", e.op, e.cause)
}

func (e *successorHandoffError) Unwrap() error {
	return e.cause
}

// failSuccessorHandoff leaves the delivery unsettled and releases the consumer
// so the broker redelivers it instead of risking message loss. The original may be
// settled only once its successor is confirmed durable, so this takes the path a
// crash would take.
func failSuccessorHandoff(r *Runner, ctx context.Context, op string, event *Event, cause error) {
	failed := &successorHandoffError{op: op, cause: cause}
	reportGenerationError(r, failed)
	runnerNotifyError(r, ctx, event, failed)
	if err := releaseRunnerConsumer(r, ctx); err != nil {
		if r.client.options.errorHandler == nil {
			lastResortRunnerLogger(r).LogAttrs(ctx, slog.LevelError, "brokerkit failed to release consumer after a successor publish exhausted its republish budget",
				slog.String("op", op),
				slog.Any("cause", failed),
				slog.Any("release_error", err))
		}
		// A released consumer closes its stream, which ends the generation.
		// This one is still open and still holds the delivery, so the
		// generation is ended here instead: the runner stops with the hand-off
		// failure it would have stopped with, and the client keeps the consumer
		// to release again.
		r.cancelGeneration()
		return
	}
	if r.client.options.errorHandler == nil {
		lastResortRunnerLogger(r).LogAttrs(ctx, slog.LevelError, "brokerkit successor publish exhausted its republish budget; consumer released",
			slog.String("op", op),
			slog.Any("cause", failed))
	}
}

// successorCorrelationID returns the correlation ID for successor events,
// falling back to the message ID like the process start does.
func successorCorrelationID(envelope Envelope) string {
	if envelope.CorrelationID != "" {
		return envelope.CorrelationID
	}
	return envelope.ID
}

// successorAttempt normalizes the inbound attempt for successor events.
func successorAttempt(envelope Envelope) int {
	if envelope.Attempt < 1 {
		return 1
	}
	return envelope.Attempt
}

// retryAndSettle republishes message to its retry destination without applying
// codec.maxBodyBytes. Unencodable or oversized copies fall back to dead-letter.
func retryAndSettle(r *Runner, ctx context.Context, message driver.InboundMessage, envelope Envelope, lastErr error, state *deliveryState) bool {
	copyEnvelope := envelope
	if copyEnvelope.OriginalDest == "" {
		copyEnvelope.OriginalDest = message.Destination
	}
	copyEnvelope.DeathError = ""
	copyEnvelope.DeathReason = ReasonUnspecified
	copyEnvelope.DeathTime = nil
	copyEnvelope.DeathDetails = nil
	copyEnvelope.Attempt++
	copyEnvelope.MaxAttempts = effectiveMaxAttempts(copyEnvelope.MaxAttempts, r.subscription.Retry.MaxAttempts)
	retryConfig := r.subscription.Retry.ladder()
	if retryConfig.TierCount() == 0 {
		return deadLetterAndSettle(r, ctx, message, envelope, ReasonMaxAttempts, lastErr, state)
	}
	tier := retry.ResolveTier(retryConfig, envelope.Attempt)
	delay := retryConfig.DelayFor(tier)
	due := r.client.options.clock.Now().UTC().Add(delay)
	copyEnvelope.DueTime = &due
	topic := resolveDeliveryTopic(r, envelope, message)
	priority := resolveDeliveryPriority(r, copyEnvelope, message)
	copyEnvelope.Priority = priority
	err := publishObservedSuccessor(r, ctx, message, state, successorPublishSpec{
		route:       PublishRouteRetry,
		topic:       topic,
		destination: retryDestination(r, topic, priority, tier),
		messageID:   copyEnvelope.ID,
		corrID:      successorCorrelationID(copyEnvelope),
		eventType:   copyEnvelope.Type,
		priority:    priority,
		attempt:     successorAttempt(envelope),
		encode: func(injectCtx context.Context) (*headerList, error) {
			r.injectTrace(injectCtx, &copyEnvelope)
			return copyEnvelope.encode(state.headerMaxBytes)
		},
	})
	if err != nil {
		if errors.Is(err, errSuccessorCopyUnencodable) {
			return deadLetterAndSettle(r, ctx, message, envelope, ReasonTerminal,
				errors.Join(lastErr, fmt.Errorf("brokerkit: retry copy cannot be encoded: %w", errors.Unwrap(err))), state)
		}
		if successorNeverPublishable(err) {
			return deadLetterAndSettle(r, ctx, message, envelope, ReasonTerminal,
				errors.Join(lastErr, fmt.Errorf("brokerkit: retry copy cannot be published: %w", err)), state)
		}
		failSuccessorHandoff(r, runnerSettlementContext(r, ctx), "retry", eventFromDelivery(r, message, envelope, state.headers), err)
		return false
	}
	if r.observed() {
		event := successorPoint(r, ObserverRetryScheduled, message, envelope, topic)
		event.Priority = priority
		event.ErrorClass = ErrorClassRetryable
		event.NextAttempt = copyEnvelope.Attempt
		event.MaxAttempts = copyEnvelope.MaxAttempts
		event.Backoff = delay
		r.client.observeRecord(event)
	}
	return ackDeliveryAs(r, runnerSettlementContext(r, ctx), message, false, state)
}

func setDeathHeaders(headers map[string]string, reason DeathReason, err error, at time.Time, original string) {
	headers[wire.DeathReason] = reason.String()
	headers[wire.DeathError] = truncateError(err)
	headers[wire.DeathTime] = at.Format(time.RFC3339Nano)
	headers[wire.OriginalDest] = original
}

// truncateError returns error text capped at deathErrorCap bytes. If the cap falls inside
// a UTF-8 rune, it backs up to the preceding rune boundary. The result may therefore be
// shorter than the cap.
func truncateError(err error) string {
	if err == nil {
		return ""
	}
	value := err.Error()
	if len(value) > deathErrorCap {
		end := deathErrorCap
		for end > 0 && !utf8.RuneStart(value[end]) {
			end--
		}
		return value[:end]
	}
	return value
}
