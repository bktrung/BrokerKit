package brokerkit

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

const (
	// holdAfter is how long the first publish of a copy may run before the subscription holds. A
	// broker client can retry on its own without ever failing.
	holdAfter = 5 * time.Second

	holdFirstWait = time.Second
	holdMaxWait   = 30 * time.Second
)

var (
	errCopyStillPublishing = errors.New("publish still running after 5s")

	// errCopyRequeued reports that a copy was given up because its delivery had to be: the original
	// has gone back to the broker.
	errCopyRequeued = errors.New("brokerkit: original requeued before its copy was published")
)

// successorHolds counts the copies a subscription is waiting to publish. While there is one, no new
// message starts: work that finishes behind a message that cannot be settled would all be repeated
// after a restart.
type successorHolds struct {
	mu    sync.Mutex
	count int
	cause error // why the last attempt failed, nil when count is 0
}

// waiting returns why the subscription holds, or nil.
func (h *successorHolds) waiting() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cause
}

// successorHold is one copy's part in its runner's holds.
type successorHold struct {
	runner   *Runner
	spec     *successorPublishSpec
	held     bool
	reported bool
	resolved bool // the copy was published or dropped, so nothing keeps the subscription waiting
}

// begin holds the subscription, or records the latest cause if this copy already does.
func (h *successorHold) begin(ctx context.Context, cause error) {
	holds := &h.runner.holds
	holds.mu.Lock()
	first := false
	if !h.held {
		h.held = true
		holds.count++
		first = holds.count == 1
	}
	holds.cause = cause
	holds.mu.Unlock()
	h.reportFailed(cause)
	if !first {
		return
	}
	failed := &successorHandoffError{op: h.spec.op, cause: cause}
	if h.runner.client.options.errorHandler == nil {
		lastResortRunnerLogger(h.runner).LogAttrs(ctx, slog.LevelError, "brokerkit cannot publish a retry or dead-letter copy; the subscription waits and tries again",
			slog.String("subscription", h.runner.subscription.Name),
			slog.String("op", h.spec.op),
			slog.Any("cause", failed))
		return
	}
	runnerNotifyError(h.runner, ctx, h.spec.event(), failed)
}

func (h *successorHold) reportFailed(cause error) {
	if !h.reported && h.spec.onFailed != nil {
		h.spec.onFailed(cause)
	}
	h.reported = true
}

func (h *successorHold) end() {
	if !h.held {
		return
	}
	holds := &h.runner.holds
	holds.mu.Lock()
	holds.count--
	last := holds.count == 0
	if last {
		holds.cause = nil
	}
	holds.mu.Unlock()
	if last && h.resolved {
		lastResortRunnerLogger(h.runner).Info("brokerkit subscription continues; no retry or dead-letter copy is waiting",
			"subscription", h.runner.subscription.Name)
	}
}

// round runs one publish round, and holds the subscription if it takes too long. Until then the end of
// ctx does not cancel the publish: a drain would otherwise give up a copy that a healthy broker is
// about to confirm, and repeat the message.
func (h *successorHold) round(ctx context.Context, publish func(context.Context) error) error {
	if h.held {
		return publish(ctx)
	}
	publishCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	stop, stopped := make(chan struct{}), make(chan struct{})
	timer := h.runner.client.options.clock.Timer(holdAfter)
	go func() {
		defer close(stopped)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-stop:
			return
		}
		if ctx.Err() == nil {
			h.begin(ctx, errCopyStillPublishing)
		}
		select {
		case <-ctx.Done():
			cancel()
		case <-stop:
		}
	}()
	defer func() {
		close(stop)
		<-stopped
	}()
	return publish(publishCtx)
}

// publishSuccessorCopy publishes a retry or dead-letter copy, and keeps trying until it succeeds.
// The subscription holds meanwhile. It gives up in two cases: the copy can never be published, and
// the error says why; or ctx, the delivery's own context, ends because the subscription drains,
// reconnects or repairs its consumer. The original is then requeued and the result is
// errCopyRequeued. A publish that was cancelled may still have been written.
func publishSuccessorCopy(r *Runner, ctx context.Context, message driver.InboundMessage, state *deliveryState, spec successorPublishSpec) error {
	hold := &successorHold{runner: r, spec: &spec}
	defer hold.end()
	requeue := func() error {
		_ = nackDelivery(r, runnerSettlementContext(r, ctx), message, driver.NackOptions{Requeue: true}, state)
		return errCopyRequeued
	}
	if ctx.Err() != nil {
		// The subscription is already ending. Try once, and leave time to requeue.
		window, cancel := contextWithClockTimeout(runnerSettlementContext(r, ctx), r.client.options.clock, holdAfter)
		defer cancel()
		err := publishObservedSuccessor(r, window, message, state, spec)
		if err == nil {
			return nil
		}
		hold.reportFailed(err)
		if spec.neverPublishable(err) {
			return err
		}
		return requeue()
	}
	for wait := holdFirstWait; ; wait = min(2*wait, holdMaxWait) {
		// Do not publish on a settlement window: it outlives a drain, and one left by a repair can
		// expire in the middle of a publish.
		err := hold.round(ctx, func(ctx context.Context) error { return publishObservedSuccessor(r, ctx, message, state, spec) })
		switch {
		case err == nil:
			hold.resolved = true
			return nil
		case spec.neverPublishable(err):
			hold.reportFailed(err)
			hold.resolved = true
			return err
		case ctx.Err() != nil:
			hold.reportFailed(err)
			return requeue()
		}
		hold.begin(ctx, err)
		if r.client.options.clock.Sleep(ctx, wait) != nil {
			return requeue()
		}
	}
}

// contextWithClockTimeout cancels the context after timeout on clk.
func contextWithClockTimeout(parent context.Context, clk clock.Clock, timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	timer := clk.Timer(timeout)
	go func() {
		defer timer.Stop()
		select {
		case <-timer.C:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}
