package brokerkit

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

// runnerEvent is one report from a runner's other goroutines to the goroutine
// calling Run, which is the only reader and the only writer of the owner's state.
type runnerEvent struct {
	kind runnerEventKind
	err  error
}

type runnerEventKind uint8

const (
	// runnerEventConsumerError is a consumer failure a replacement may fix.
	runnerEventConsumerError runnerEventKind = iota
	// runnerEventConsumerReport is a non-fatal report. It is returned at shutdown
	// only if no replacement consumer was admitted after it.
	runnerEventConsumerReport
	// runnerEventAbandon says a reconnect attempt is taking this runner's consumer.
	runnerEventAbandon
	runnerEventDrain
	// runnerEventError is a fatal failure that survives generation replacement.
	runnerEventError
	// runnerEventGenError is a failure that a replacement generation clears.
	runnerEventGenError
)

func sourcePanicError(recovered any) error {
	return fmt.Errorf("brokerkit: runner source panic: %v\n%s", recovered, debug.Stack())
}

// report hands event to the owner and blocks until it is read. A runner whose Run
// was never called has no owner, and the event is dropped.
func (r *Runner) report(event runnerEvent) {
	if r.events != nil {
		r.events <- event
	}
}

// runnerOwner holds state exclusively mutated by the Run goroutine.
type runnerOwner struct {
	runner         *Runner
	events         chan runnerEvent
	leftoverLimit  <-chan struct{}
	leftoverErr    error
	consumerReport error // survives failed opens; cleared when a replacement is admitted
	failureCause   error // this runner's own failure, the only cause it asks a rebuild for
	abandoned      bool  // a reconnect attempt took the consumer; not a failure of this runner
	genErr         error
	runErr         error
	repairs        int // same-connection repairs since a delivery was last handled
	base           context.Context
	cancel         context.CancelFunc
	draining       bool
}

func (o *runnerOwner) beginGeneration(base context.Context, cancel context.CancelFunc) {
	o.base, o.cancel = base, cancel
	o.failureCause, o.genErr, o.abandoned = nil, nil, false
	r := o.runner
	r.handled.Store(false)
	r.mu.Lock()
	r.cancel = cancel
	r.mu.Unlock()
}

// await runs one blocking step on a helper goroutine and keeps handling events
// until it returns, so the owner never waits on the broker itself. A reconnect
// attempt abandons every runner before it rebuilds, and an owner blocked in an open
// or a rebuild wait could not receive the abandon that ends it.
func (o *runnerOwner) await(step func()) {
	done := make(chan struct{})
	o.runner.asyncGroup.Go(func() {
		defer close(done)
		step()
	})
	for waiting := true; waiting; {
		select {
		case event := <-o.events:
			o.handle(event)
		case <-done:
			waiting = false
		case <-o.leftoverLimit:
			o.failLeftoverBudget()
		}
	}
	// The leftover signal is sticky: a step that ends at the same moment must
	// not mask threshold exhaustion.
	select {
	case <-o.leftoverLimit:
		o.failLeftoverBudget()
	default:
	}
}

type leftoverBudgetError struct {
	subscription string
	limit        int
}

func (e *leftoverBudgetError) Error() string {
	return fmt.Sprintf("brokerkit: subscription %s leftover goroutine budget exhausted (limit=%d)", e.subscription, e.limit)
}

func (*leftoverBudgetError) Kind() driver.Kind { return driver.KindFatal }

func (o *runnerOwner) failLeftoverBudget() {
	o.leftoverLimit = nil
	r := o.runner
	err := &leftoverBudgetError{subscription: r.subscription.Name, limit: r.subscription.Concurrency}
	o.leftoverErr = err
	o.runErr = errors.Join(err, o.runErr)
	r.mu.Lock()
	if r.lifecycle != nil {
		if transitionErr := r.lifecycle.Transition(lifecycle.Failed); transitionErr != nil {
			o.runErr = errors.Join(o.runErr, transitionErr)
		}
	}
	r.mu.Unlock()
	r.client.recordFailedSubscription(r.subscription.Name, o.runErr, r)
	if o.cancel != nil {
		o.cancel()
	}
}

// handle applies one report to the owner's state.
func (o *runnerOwner) handle(event runnerEvent) {
	switch event.kind {
	case runnerEventConsumerError:
		if o.failureCause == nil {
			o.failureCause = event.err
		}
	case runnerEventConsumerReport:
		if o.consumerReport == nil {
			o.consumerReport = event.err
		}
	case runnerEventError:
		if o.runErr == nil {
			o.runErr = event.err
		}
	case runnerEventGenError:
		if o.genErr == nil {
			o.genErr = event.err
		}
	case runnerEventAbandon:
		o.abandoned = true
	case runnerEventDrain:
		o.requestDrain()
	}
}

func (o *runnerOwner) awaitRebuild(ctx context.Context, cause error, epoch uint64) (draining bool, err error) {
	o.await(func() { err = o.runner.client.awaitRebuild(ctx, cause, epoch, o.runner.drainStarted) })
	return errors.Is(err, errRunnerDraining), err
}

// requestDrain installs the settlement window before cancelling the generation
// so cancellation-triggered settlements already observe the drain deadline. The
// teardown itself runs once, on Run's way out.
func (o *runnerOwner) requestDrain() {
	if o.draining {
		return
	}
	o.draining = true
	o.runner.beginSettlementWindow(o.base)
	if o.cancel != nil {
		o.cancel()
	}
}

// Run starts the consumer and returns when it stops, ctx is canceled, a
// driver error requests shutdown, or the shared leftover user-goroutine
// threshold fails the subscription with driver.KindFatal. Canceling ctx stops
// the runner immediately: in-flight handlers see cancellation and
// HandlerGrace does not apply. Use Drain for a graceful stop. A non-nil error
// after startup is recorded against
// the subscription for Client.Health, except after caller cancellation, drain,
// or client shutdown. A Runner can be started only once.
func (r *Runner) Run(ctx context.Context) (runErr error) {
	if r == nil {
		return errors.New("brokerkit: runner is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r.client.mu.Lock()
	if err := r.client.admit(workRun, 0); err != nil {
		r.client.mu.Unlock()
		return err
	}
	r.mu.Lock()
	if r.started {
		r.mu.Unlock()
		r.client.mu.Unlock()
		return errors.New("brokerkit: runner is already running")
	}
	r.started = true
	r.done = make(chan struct{})
	r.drainStarted = make(chan struct{})
	r.lifecycle = lifecycle.New()
	handlerCtx, handlerCancel := context.WithCancel(ctx)
	r.handlerCtx, r.handlerCancel = handlerCtx, handlerCancel
	handlerShutdownCtx, handlerShutdownCancel := context.WithCancel(context.Background())
	r.handlerShutdownCtx, r.handlerShutdownCancel = handlerShutdownCtx, handlerShutdownCancel
	r.errorSlots = newErrorHandlerSlots(r.subscription.Concurrency)
	r.events = make(chan runnerEvent)
	if r.leftoverLimit == nil {
		r.leftoverLimit = make(chan struct{})
	}
	r.mu.Unlock()
	r.client.mu.Unlock()

	defer finishRunner(r)
	// Registered after the pre-start refusals, so a refused Run never records
	// anything, and before the first return that follows a start. Deferred
	// after finishRunner so it runs first and reads the result Run is about to
	// hand back, including an error joined in by drainAfterRun.
	defer func() { r.recordRunExit(ctx, runErr) }()
	owner := &runnerOwner{runner: r, events: r.events, base: ctx, leftoverLimit: r.leftoverLimit}
	// Publish sticky failures before done closes. A consumer report is a
	// fallback only: source failures still reach Run and Health without becoming
	// sticky Drain errors merely because they were the last generation's cause.
	defer func() {
		if owner.runErr == nil && runErr == nil {
			owner.runErr = owner.consumerReport
			runErr = owner.consumerReport
		}
		if owner.runErr == nil && owner.genErr != nil && runErr != nil {
			owner.runErr = runErr
		}
		if owner.runErr != nil {
			r.mu.Lock()
			r.runErr = owner.runErr
			r.mu.Unlock()
		}
	}()
	defer func() {
		if owner.cancel != nil {
			owner.cancel()
		}
	}()
	var runCtx context.Context
	var cancel context.CancelFunc
	generation := 0
	var repairCause error
	for {
		r.mu.Lock()
		failed := r.lifecycle != nil && r.lifecycle.State() == lifecycle.Failed
		r.mu.Unlock()
		if failed || owner.draining {
			break
		}
		runCtx, cancel = context.WithCancel(ctx)
		owner.beginGeneration(runCtx, cancel)

		prefetch := runnerConsumerPrefetch(r, r.subscription.Prefetch, r.currentPlan().lanes)
		var consumer driver.Consumer
		var openedEpoch uint64
		var err error
		owner.await(func() { consumer, openedEpoch, err = openRunnerConsumerWith(r, ctx, runCtx, prefetch) })
		if owner.leftoverErr != nil {
			// The threshold can latch while the consumer is opening, because user
			// goroutines reach it on their own. A failed runner starts no
			// generation.
			if consumer != nil {
				owner.runErr = errors.Join(owner.runErr, releaseConsumerWithBudget(r, context.WithoutCancel(runCtx), consumer, openedEpoch, "consumer release"))
			}
			break
		}
		if owner.draining {
			// This consumer was never admitted, so no teardown of r.consumer
			// would reach it. Release it here, and record a failure on the owner
			// too so a Drain caller sees it.
			if consumer != nil {
				if closeErr := releaseConsumerWithBudget(r, context.WithoutCancel(runCtx), consumer, openedEpoch, "consumer release"); closeErr != nil {
					owner.runErr = errors.Join(owner.runErr, closeErr)
					return closeErr
				}
			}
			return nil
		}
		if err != nil {
			repairCause = nil
			if errors.Is(err, errRunnerDraining) {
				return nil
			}
			if owner.abandoned {
				// An attempt in flight released this consumer, and the open it
				// cancelled is not a failure of the runner's: it waits for the
				// attempt and opens again on what it leaves behind.
				draining, reconnectErr := owner.awaitRebuild(ctx, nil, 0)
				if draining {
					if generation == 0 {
						return nil
					}
					break
				}
				if reconnectErr != nil {
					runErr = reconnectErr
					break
				}
				continue
			}
			kind, classified := driver.Classify(err)
			if generation == 0 {
				return err
			}
			if classified && kind != driver.KindTransient {
				runErr = err
				break
			}
			// The failure that could not open the consumer is the cause the
			// rebuild is asked for, and it is what this runner reports if the
			// rebuild hands one back.
			r.transitionToReconnecting()
			draining, reconnectErr := owner.awaitRebuild(ctx, err, 0)
			if draining {
				break
			}
			if reconnectErr != nil {
				runErr = reconnectErr
				break
			}
			continue
		}
		// Admit only a consumer opened on the connection that is still live.
		// requestReconnect marks the client before abandoning runners, so this
		// critical section either rejects and releases this consumer or records
		// it before abandonForReconnect can release it. The epoch the runner
		// captured with the connection is what the admission compares, and the
		// current one is read under the same lock, so a rejection is reported
		// against the incarnation the rejection was taken against.
		r.client.mu.Lock()
		r.mu.Lock()
		admissionErr := r.client.admit(workConsumerAdmission, openedEpoch)
		currentEpoch := r.client.current.epoch
		if admissionErr == nil {
			r.consumer = consumer
			r.consumerEpoch = openedEpoch
			// A consumer the runner has not held before gets its own teardown.
			// The attempt that belongs to the consumer this generation
			// replaces has already run, or is running, and a caller for this
			// one must not join it: the driver would never be asked about the
			// consumer it now carries.
			r.teardown = nil
		}
		r.mu.Unlock()
		r.client.mu.Unlock()
		if admissionErr != nil {
			if currentEpoch != openedEpoch {
				// A stale open is repaired at once by the next iteration, so it
				// earns a debug line and not a Health entry: a surface that
				// reports self-healing states teaches people to ignore it.
				lastResortRunnerLogger(r).Debug("brokerkit consumer discarded after the connection was replaced",
					"subscription", r.subscription.Name, "opened_epoch", openedEpoch, "current_epoch", currentEpoch)
			}
			if closeErr := releaseConsumerWithBudget(r, context.WithoutCancel(runCtx), consumer, openedEpoch, "consumer release"); closeErr != nil {
				lastResortRunnerLogger(r).Warn("brokerkit consumer release failed during reconnect", "subscription", r.subscription.Name, "error", closeErr)
			}
			cancel()
			continue
		}

		generation++
		owner.consumerReport = nil
		if repairCause != nil {
			lastResortRunnerLogger(r).Info("brokerkit consumer repaired", "subscription", r.subscription.Name, "cause", repairCause)
			repairCause = nil
		}
		state := r.lifecycle.State()
		switch state {
		case lifecycle.Starting, lifecycle.Reconnecting:
			owner.repairs = 0
			if err := r.lifecycle.Transition(lifecycle.Ready); err != nil {
				runErr = err
			} else if state == lifecycle.Starting {
				// A runner that started afresh under this name has replaced the
				// one whose failure is recorded. A runner returning to ready
				// from reconnecting has replaced nothing.
				r.client.clearFailedSubscription(r.subscription.Name)
			}
		case lifecycle.Ready:
		default:
			runErr = fmt.Errorf("brokerkit: runner cannot start from lifecycle state %s", r.lifecycle.State())
		}
		if runErr != nil {
			break
		}

		deliveries := make(chan delivery, r.subscription.Concurrency)
		// The sources hand each other the channels they read, so one that fails
		// or panics cancels the generation: the others would otherwise wait for
		// a close that is never coming.
		var sources sync.WaitGroup
		failures := make(chan error, 3)
		startSource := func(run func() error) {
			sources.Go(func() {
				var err error
				defer func() {
					if recovered := recover(); recovered != nil {
						err = sourcePanicError(recovered)
					}
					if err != nil {
						// Recorded first: the errors this cancellation causes in
						// the other sources must not be reported as the reason.
						failures <- err
						cancel()
					}
				}()
				err = run()
			})
		}
		startSource(func() error { return fetchRunner(r, runCtx, deliveries) })
		startSource(func() error { return runDispatchPipeline(r, runCtx, deliveries, prefetch) })
		startSource(func() error { return consumeRunnerErrors(r, runCtx) })

		// The backlog poll is per generation but not a source: its end must
		// not end the generation, and the generation must not end while it
		// still runs. It runs on its own child context of the generation's
		// run context, so the teardown stops the poll without touching the
		// generation's own cancel: whether an observer is set must not
		// change the runner's state. The teardown cancels that context and
		// waits, without counting the poll in outstanding. The nil path
		// starts no goroutine.
		var pollDone chan struct{}
		pollCtx, pollCancel := context.WithCancel(runCtx)
		if client := r.client; client != nil && client.observer != nil && client.backlogPollInterval > 0 {
			pollDone = make(chan struct{})
			pollConsumer := consumer
			go func() {
				defer close(pollDone)
				defer func() {
					if recovered := recover(); recovered != nil {
						lastResortRunnerLogger(r).Warn("brokerkit backlog poll panicked",
							"subscription", r.subscription.Name,
							"panic", fmt.Sprint(recovered))
					}
				}()
				pollBacklog(r, pollCtx, pollConsumer)
			}()
		}

		owner.await(sources.Wait)
		pollCancel()
		if pollDone != nil {
			<-pollDone
		}
		generationErr := cmp.Or(owner.runErr, owner.genErr)
		select {
		case generationErr = <-failures:
		default:
		}
		// The lifecycle is the one piece of the generation result that lives
		// outside the owner: a fatal consumer error transitions it from the
		// goroutine that saw the error, so it keeps its own lock and this reads
		// it directly. Everything else the generation decided is on the owner
		// and is read as a field, with no reader window to arrange.
		if r.lifecycle != nil && r.lifecycle.State() == lifecycle.Failed {
			runErr = generationErr
			break
		}
		// The runner's own failure is what a rebuild is asked for. A generation
		// that failed for any other reason - a pipeline or fetcher error, or
		// the cancellation an attempt abandoning this runner produces - is not
		// a cause, and the runner stops for that error instead of asking for a
		// rebuild on its behalf.
		cause := owner.failureCause
		clientReconnecting := r.client.isReconnecting()
		// Three things keep a stopped generation alive. A generation whose
		// connection has already been replaced reopens on the replacement,
		// whether or not an attempt is still running for it. One abandoned by an
		// attempt in flight waits that attempt out and reports its outcome,
		// which is how a fatal rebuild stops every runner it abandoned. And one
		// that failed for its own reason asks for a rebuild.
		// A successor handoff failure means the retry/DLQ copy could not be
		// persisted within budget and the consumer was released; stop this
		// subscription immediately rather than reconnecting into a new
		// generation that discards the handoff error.
		var handoffErr *successorHandoffError
		if ctx.Err() != nil || owner.draining ||
			errors.As(generationErr, &handoffErr) ||
			(!clientReconnecting && cause == nil && !owner.abandoned && !r.client.claimReplaced(openedEpoch)) {
			runErr = generationErr
			break
		}
		if cause != nil && !clientReconnecting {
			if r.handled.Load() {
				owner.repairs = 0
			}
			owner.repairs++
			if owner.repairs <= maxConsumerRepairs {
				var releaseErr error
				owner.await(func() { releaseErr = releaseRunnerConsumer(r, context.WithoutCancel(runCtx)) })
				if releaseErr == nil {
					repairCause = cause
					continue
				}
				cause = errors.Join(cause, releaseErr)
			}
		}
		r.transitionToReconnecting()
		draining, reconnectErr := owner.awaitRebuild(ctx, cause, openedEpoch)
		if draining {
			break
		}
		if reconnectErr != nil {
			runErr = reconnectErr
			break
		}
	}

	owner.base = runCtx
	owner.requestDrain()
	var drainErr error
	owner.await(func() { drainErr = r.drainAfterRun(runCtx) })
	runErr = joinNonNil(runErr, drainErr)
	owner.runErr = joinNonNil(owner.runErr, drainErr)
	// A leftover-budget failure is this runner's own, not a source error the
	// generation happened to report first, so it is joined here where every
	// exit path passes: the latent return is what recordRunExit reads, and a
	// Drain caller reading the runner's error sees it in the same value. The
	// owner already put it into the error a generation reports, and that is the
	// same value here, so the join happens only when the exit path left it out.
	if owner.leftoverErr != nil && !errors.Is(runErr, owner.leftoverErr) {
		runErr = errors.Join(owner.leftoverErr, runErr)
	}
	return runErr
}

// recordRunExit records a stopped runner in Health, skipping caller cancels,
// drains, and shutdowns. The cancel is read from ctx because it can surface in err
// as nil or as a context error, depending on which branch saw it first.
func (r *Runner) recordRunExit(ctx context.Context, err error) {
	if err == nil || ctx.Err() != nil {
		return
	}
	r.mu.Lock()
	draining := r.draining
	r.mu.Unlock()
	if draining {
		return
	}
	c := r.client
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lifecycleLocked() != lifecycle.Ready {
		return
	}
	c.recordRunnerExitLocked(r, err)
}

var errRunnerDraining = errors.New("brokerkit: runner is draining")

// Drain stops fetching and waits for all worker deliveries to settle. A
// runner that has not started is already drained. Non-fatal consumer reports
// from a successfully replaced generation do not make draining fail; fatal
// consumer and runner-source failures remain reportable across generations.
func (r *Runner) Drain(ctx context.Context) error { //nolint:contextcheck // the grace timers follow the runner's lifetime, not the caller's.
	if r == nil {
		return errors.New("brokerkit: runner is nil")
	}
	r.mu.Lock()
	if !r.started || r.finished {
		r.mu.Unlock()
		return nil
	}
	handlerCancel := r.handlerCancel
	shutdownCtx, handlerShutdownCancel := r.handlerShutdownCtx, r.handlerShutdownCancel
	done := r.done
	cancel := r.cancel
	if r.lifecycle != nil {
		switch r.lifecycle.State() {
		case lifecycle.Ready, lifecycle.Reconnecting:
			if err := r.lifecycle.Transition(lifecycle.Draining); err != nil {
				r.mu.Unlock()
				return err
			}
		case lifecycle.Starting:
		case lifecycle.Failed:
			r.mu.Unlock()
			select {
			case <-done:
				return runnerError(r)
			case <-ctx.Done():
				return ctx.Err()
			}
		case lifecycle.Draining:
		case lifecycle.Closed:
			r.mu.Unlock()
			return nil
		default:
			r.mu.Unlock()
			return fmt.Errorf("brokerkit: runner cannot drain from lifecycle state %s", r.lifecycle.State())
		}
	}
	first := !r.draining
	if first {
		r.draining = true
		if r.drainStarted != nil {
			close(r.drainStarted)
		}
	}
	events := r.events
	r.mu.Unlock()
	drainObserved := r.observed()
	drainInflight := 0
	var drainTimeoutObserved time.Duration
	var drainGuard observerFinishGuard
	if drainObserved {
		drainTimeoutObserved = r.client.config.Lifecycle.DrainTimeout
		drainInflight = r.inflight.Len()
		start := StartEvent{
			Kind:  ObserverDrain,
			At:    r.client.options.clock.Now(),
			Drain: DrainCounts{InFlight: drainInflight, Timeout: drainTimeoutObserved},
		}
		_, token := r.client.observeStart(ctx, start)
		drainGuard = r.client.newObserverGuard(ObserverDrain, token)
		defer drainGuard.abandon()
	}
	// Signal owner and cancel idempotently (tests may run without an owner).
	if events != nil {
		select {
		case events <- runnerEvent{kind: runnerEventDrain}:
		case <-done:
		}
	}
	if cancel != nil {
		cancel()
	}
	if drainTimeout := r.client.config.Lifecycle.DrainTimeout; first && handlerCancel != nil && drainTimeout > 0 {
		grace := r.client.config.Lifecycle.HandlerGrace
		if grace < 0 || grace >= drainTimeout {
			grace = 0
		}
		// Finishing the runner cancels shutdownCtx, which also ends these waits.
		// The runner never waits for asyncGroup, so this timer cannot hold up the
		// drain it is bounding.
		r.asyncGroup.Go(func() {
			elapsed := func(d time.Duration) bool {
				timer := r.client.options.clock.Timer(d)
				defer timer.Stop()
				select {
				case <-timer.C:
					return true
				case <-shutdownCtx.Done():
					return false
				}
			}
			if !elapsed(drainTimeout - grace) {
				return
			}
			handlerCancel()
			if elapsed(grace) {
				handlerShutdownCancel()
			}
		})
	}
	select {
	case <-done:
		runnerErr := runnerError(r)
		if drainObserved {
			finishDrainObservation(&drainGuard, drainInflight, drainTimeoutObserved, r.inflight.Len(), runnerErr)
		}
		return runnerErr
	case <-ctx.Done():
		ctxErr := ctx.Err()
		if drainObserved {
			finishDrainObservation(&drainGuard, drainInflight, drainTimeoutObserved, r.inflight.Len(), ctxErr)
		}
		return ctxErr
	}
}

// finishDrainObservation finishes one started drain with the counts the finish
// carries. Drained is the start count minus what is still held, floored at
// zero so a delivery accepted between the two reads cannot turn the count
// negative. A nil error finishes ok, else error with its class.
func finishDrainObservation(guard *observerFinishGuard, inflight int, timeout time.Duration, remaining int, err error) {
	drained := max(inflight-remaining, 0)
	counts := DrainCounts{InFlight: inflight, Drained: drained, Remaining: remaining, Timeout: timeout}
	if err == nil {
		guard.finishWith(FinishEvent{Outcome: ObserverOutcomeOK, Drain: counts})
	} else {
		guard.finishWith(FinishEvent{Outcome: ObserverOutcomeError, ErrorClass: errorClassOf(err), Drain: counts})
	}
}

func finishRunner(r *Runner) {
	r.mu.Lock()
	if r.finished {
		r.mu.Unlock()
		return
	}
	r.finished = true
	if r.settleCancel != nil {
		r.settleCancel()
	}
	if r.handlerCancel != nil {
		r.handlerCancel()
	}
	if r.handlerShutdownCancel != nil {
		r.handlerShutdownCancel()
	}
	// asyncGroup is intentionally not waited here. Handler and callback code may
	// ignore cancellation; waiting for a non-cooperative handler would make the
	// runner outlive its shutdown bound. Terminal callbacks receive a bounded
	// context and are allowed to finish independently after settlement and after
	// ownership of the runner has ended.
	if r.done != nil {
		close(r.done)
	}
	r.mu.Unlock()
	if r.client != nil {
		r.client.mu.Lock()
		delete(r.client.runners, r)
		r.client.mu.Unlock()
	}
}

func (r *Runner) drainedOrExited() bool {
	r.mu.Lock()
	started, finished, done := r.started, r.finished, r.done
	r.mu.Unlock()
	if !started || finished {
		return true
	}
	if done == nil {
		return false
	}
	select {
	case <-done:
		return true
	default:
		return false
	}
}

func runnerError(r *Runner) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.runErr
}

// reportRunnerError hands the owner a sticky fatal consumer failure that
// survives generation replacement and reaches Drain.
func reportRunnerError(r *Runner, err error) {
	if err == nil {
		return
	}
	r.report(runnerEvent{kind: runnerEventError, err: err})
}

// reportGenerationError hands the owner a generation-local teardown or handoff
// failure. It is cleared when a replacement generation starts, and reaches Run
// and Drain if the generation exits instead of healing.
func reportGenerationError(r *Runner, err error) {
	if err == nil {
		return
	}
	r.report(runnerEvent{kind: runnerEventGenError, err: err})
}

// runWithClockTimeout runs fn and waits for it within timeout on clk; zero
// leaves parent as the only bound. fn's context ends when the wait does.
func runWithClockTimeout(parent context.Context, clk clock.Clock, timeout time.Duration, phase string, fn func(context.Context) error) error {
	if timeout < 0 {
		return fmt.Errorf("brokerkit: shutdown %s phase timeout must not be negative", phase)
	}
	if timeout == 0 {
		return fn(parent)
	}
	phaseCtx, cancel := context.WithCancel(parent)
	defer cancel()
	err, _ := joinPhase(parent, clk, timeout, phase, startPhase(phaseCtx, fn))
	return err
}

// startPhase launches fn on ctx and returns a channel with its single result.
func startPhase(ctx context.Context, fn func(context.Context) error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- fn(ctx) }()
	return done
}

// joinPhase waits for a phase started by startPhase to report its result on
// done, bounded by timeout on clk and by parent. resolved is false when the
// wait ended by timeout or by parent's cancellation rather than the phase
// itself finishing; done is still live in that case, and the caller must
// keep it and rejoin later rather than starting the phase again.
func joinPhase(parent context.Context, clk clock.Clock, timeout time.Duration, phase string, done <-chan error) (err error, resolved bool) {
	var expired <-chan time.Time
	if timeout > 0 {
		timer := clk.Timer(timeout)
		defer timer.Stop()
		expired = timer.C
	}
	select {
	case err = <-done:
		return err, true
	case <-expired:
		err = fmt.Errorf("brokerkit: shutdown %s phase timed out: %w", phase, context.DeadlineExceeded)
	case <-parent.Done():
		err = parent.Err()
	}
	// A result that arrived together with the bound wins.
	select {
	case err = <-done:
		return err, true
	default:
		return err, false
	}
}

func contextWithOptionalTimeout(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout == 0 {
		return context.WithCancel(parent)
	}
	return context.WithTimeout(parent, timeout)
}

// runnerSettlementContext returns the active settlement window if live,
// otherwise fallback if live, otherwise installs a detached DrainTimeout window
// (except during drain, where an expired window is retained).
//
// The new window exists because settling on a finished context would fail as a
// cancellation the runner itself caused. A drain keeps its expired window instead:
// a settlement past the drain deadline must be refused, not given a fresh budget on
// every attempt.
func runnerSettlementContext(r *Runner, fallback context.Context) context.Context {
	r.mu.Lock()
	window := r.settleCtx
	draining := r.draining
	r.mu.Unlock()
	switch {
	case window != nil && window.Err() == nil:
		return window
	case fallback != nil && fallback.Err() == nil:
		return fallback
	}
	if draining && window != nil {
		return window
	}
	r.beginSettlementWindow(fallback)
	r.mu.Lock()
	window = r.settleCtx
	r.mu.Unlock()
	return window
}

// beginSettlementWindow installs a detached settlement window bounded by DrainTimeout.
// A window it replaces is not cancelled, because a settlement may still be running
// on it; that window's own timer releases it.
func (r *Runner) beginSettlementWindow(base context.Context) { //nolint:contextcheck // detached base prevents parent cancel from aborting settlements.
	if base == nil {
		base = context.Background()
	}
	drainTimeout := r.client.config.Lifecycle.DrainTimeout
	r.mu.Lock()
	r.settleCtx, r.settleCancel = contextWithOptionalTimeout(context.WithoutCancel(base), drainTimeout)
	r.mu.Unlock()
}

func lastResortRunnerLogger(r *Runner) *slog.Logger {
	if r != nil && r.client != nil {
		return lastResortClientLogger(r.client)
	}
	return slog.Default()
}

// cancelGeneration ends the current generation's sources.
func (r *Runner) cancelGeneration() {
	r.mu.Lock()
	cancel := r.cancel
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}
