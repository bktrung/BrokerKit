package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

type handlerResult struct {
	err error
	// processCtx carries the context Start of ObserverProcess returned, set
	// only when an observer is set.
	processCtx context.Context
	panic      error
	stuck      bool
}

func invokeHandlerMessage(r *Runner, parent context.Context, handler Handler, event *Event, message driver.InboundMessage) handlerResult {
	timeout := r.subscription.HandlerTimeout
	if timeout <= 0 {
		timeout = defaultHandlerTimeout
	}
	r.mu.Lock()
	base := r.handlerCtx //nolint:contextcheck // handlerCtx is derived from the Run context and survives the drain grace window.
	shutdownCtx := r.handlerShutdownCtx
	draining := r.draining
	r.mu.Unlock()
	if base == nil {
		base = parent
	}
	if !draining && parent.Err() != nil {
		return handlerResult{stuck: true}
	}
	// Admit before starting ObserverProcess so a latched leftover threshold
	// never emits a phantom Start+Abandoned pair. A refused delivery is requeued
	// like a stuck one, never acknowledged or dropped.
	invocation := r.admitUserInvocation()
	if invocation == nil {
		return handlerResult{stuck: true}
	}
	var guard observerFinishGuard
	var processCtx context.Context //nolint:contextcheck // derived from the handler context, which outlives the generation during a drain.
	if r.observed() {
		envelope := event.envelope
		enqueuedAt, enqueuedAtSource := observerEnqueueFields(message)
		processCtx, guard = r.startStage(base, StartEvent{
			Kind:          ObserverProcess,
			Topic:         resolveDeliveryTopic(r, envelope, message),
			Subscription:  r.subscription.Name,
			ConsumerGroup: r.subscription.Name,
			EventType:     envelope.Type,
			Priority:      envelope.Priority,
			Attempt:       envelope.Attempt,
			Destination:   message.Destination,

			MessageID:        envelope.ID,
			CorrelationID:    successorCorrelationID(envelope),
			DeliveryCount:    message.DeliveryCount,
			EnqueuedAt:       enqueuedAt,
			EnqueuedAtSource: enqueuedAtSource,

			TraceParent: envelope.TraceParent,
			TraceState:  envelope.TraceState,
		})
		defer guard.abandon()
		base = processCtx
	}
	handlerCtx, cancel := context.WithTimeout(base, timeout)
	defer cancel()
	call := &handlerCall{r: r, ctx: handlerCtx, invocation: invocation, event: event, message: message, timeout: timeout, done: make(chan handlerResult, 1)}
	r.launchUserInvocation(invocation, func(inv *userInvocation) {
		result := handlerResult{}
		func() {
			defer func() {
				if recovered := recover(); recovered != nil {
					result.panic = fmt.Errorf("handler panic: %v\n%s", recovered, debug.Stack())
				}
			}()
			result.err = handler.Handle(handlerCtx, event)
		}()
		if panicErr, ok := errors.AsType[*handlerPanicError](result.err); ok {
			result.panic = panicErr
			result.err = nil
		}
		r.completeUserInvocation(inv)
		call.done <- result
	})
	call.abortAt = r.client.options.clock.Now().Add(timeout * stuckAbortMultiplier)
	if !draining {
		call.parentDone = parent.Done()
	}
	if shutdownCtx != nil {
		call.shutdown = shutdownCtx.Done()
	}
	result := call.wait(cancel)
	if !result.stuck {
		// A stuck result keeps the deferred abandon on the guard.
		result.processCtx = processCtx
		finish := guard.base
		finish.Outcome, finish.ErrorClass, finish.Terminal = processOutcome(result, event)
		guard.finishWith(finish)
	}
	return result
}

// handlerCall is one handler invocation a dispatch worker is waiting on.
type handlerCall struct {
	r          *Runner
	ctx        context.Context
	invocation *userInvocation
	event      *Event
	message    driver.InboundMessage
	timeout    time.Duration
	abortAt    time.Time
	done       chan handlerResult
	parentDone <-chan struct{} // cleared once a drain owns the wait
	shutdown   <-chan struct{}
}

// wait returns the handler's result, or a stuck result when the worker gives up
// on it. The first 2x HandlerTimeout phase warns; only after it completes does
// the second begin, making the terminal threshold cumulative 4x.
func (c *handlerCall) wait(cancel context.CancelFunc) handlerResult {
	for warned := false; ; warned = true {
		timer := c.r.client.options.clock.Timer(c.timeout * stuckPhaseMultiplier)
		defer timer.Stop() // at most two phases
		result, end := awaitHandlerPhase(c.r, c.done, &c.parentDone, c.shutdown, timer.C)
		switch {
		case end == handlerPhaseDone:
			return result
		case end == handlerPhaseShutdown:
			return handlerResult{stuck: true}
		case end == handlerPhaseAbandoned:
			cancel()
			return c.abandon()
		case warned:
			c.markLeftover(c.ctx)
			return handlerResult{stuck: true}
		}
		c.log(c.ctx, slog.LevelWarn, "brokerkit stuck worker", stuckPhaseMultiplier*c.timeout)
	}
}

// abandon gives a handler whose generation was cancelled a bounded cooperative
// grace, so cooperative handlers finish before the next generation opens. One
// that is still running is watched for the rest of its 4x HandlerTimeout budget
// and never counted as leftover for the cancellation itself.
func (c *handlerCall) abandon() handlerResult {
	r, clk := c.r, c.r.client.options.clock
	grace := min(c.timeout, max(c.abortAt.Sub(clk.Now()), 0))
	if rebalance := r.client.config.Lifecycle.RebalanceDrainTimeout; rebalance > 0 {
		grace = min(grace, rebalance)
	}
	r.mu.Lock()
	settleCtx := r.settleCtx
	r.mu.Unlock()
	if settleCtx != nil {
		if deadline, ok := settleCtx.Deadline(); ok {
			grace = min(grace, max(deadline.Sub(clk.Now()), 0))
		}
	}
	timer := clk.Timer(grace)
	defer timer.Stop()
	select {
	case result := <-c.done:
		if result.panic == nil && errors.Is(result.err, context.Canceled) {
			return handlerResult{stuck: true}
		}
		return result
	case <-c.shutdown:
		return handlerResult{stuck: true}
	case <-timer.C:
	}
	logCtx := context.WithoutCancel(c.ctx)
	left := max(c.abortAt.Sub(clk.Now()), 0)
	if left == 0 {
		c.markLeftover(logCtx)
		return handlerResult{stuck: true}
	}
	remaining := clk.Timer(left)
	r.asyncGroup.Go(func() {
		defer remaining.Stop()
		select {
		case <-c.done:
			return
		case <-remaining.C:
		}
		select {
		case <-c.done: // The handler returned as the budget ran out.
		default:
			c.markLeftover(logCtx)
		}
	})
	return handlerResult{stuck: true}
}

func (c *handlerCall) markLeftover(ctx context.Context) {
	c.r.markUserLeftover(c.invocation)
	c.log(ctx, slog.LevelError, "brokerkit worker exceeded stuck threshold", stuckAbortMultiplier*c.timeout)
}

func (c *handlerCall) log(ctx context.Context, level slog.Level, message string, threshold time.Duration) {
	lastResortRunnerLogger(c.r).LogAttrs(ctx, level, message,
		slog.String("subscription", c.r.subscription.Name),
		slog.Duration("threshold", threshold),
		slog.String("event_id", c.event.ID()),
		slog.String("topic", resolveDeliveryTopic(c.r, c.event.envelope, c.message)))
}

type handlerPhaseEnd uint8

const (
	handlerPhaseTimer handlerPhaseEnd = iota
	handlerPhaseDone
	handlerPhaseAbandoned
	handlerPhaseShutdown
)

// awaitHandlerPhase waits inside one stuck phase. parentDone is cleared once
// acted upon to prevent spinning on a closed channel.
func awaitHandlerPhase(r *Runner, done <-chan handlerResult, parentDone *<-chan struct{}, shutdownDone <-chan struct{}, phase <-chan time.Time) (handlerResult, handlerPhaseEnd) {
	for {
		select {
		case result := <-done:
			return result, handlerPhaseDone
		case <-*parentDone:
			r.mu.Lock()
			draining := r.draining
			r.mu.Unlock()
			if draining {
				*parentDone = nil
				continue
			}
			return handlerResult{stuck: true}, handlerPhaseAbandoned
		case <-shutdownDone:
			return handlerResult{stuck: true}, handlerPhaseShutdown
		case <-phase:
			return handlerResult{}, handlerPhaseTimer
		}
	}
}

func matchHandler(handlers map[string]Handler, eventType string) Handler {
	if handler := handlers[eventType]; handler != nil {
		return handler
	}
	var match Handler
	longest := -1
	for pattern, handler := range handlers {
		if handler == nil || !strings.HasSuffix(pattern, "*") {
			continue
		}
		prefix := strings.TrimSuffix(pattern, "*")
		if strings.HasPrefix(eventType, prefix) && len(prefix) > longest {
			match, longest = handler, len(prefix)
		}
	}
	return match
}
