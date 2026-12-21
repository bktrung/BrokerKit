package brokerkit

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/dispatch"
	"github.com/bktrung/brokerkit/internal/lifecycle"
	"github.com/bktrung/brokerkit/internal/retry"
	"github.com/bktrung/brokerkit/internal/sched"
	"github.com/bktrung/brokerkit/internal/wire"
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
)

// --- Types and settlement contracts ---

type delivery struct {
	id         uint64
	message    driver.InboundMessage
	enqueuedAt time.Time // stamped when leaving fetch channel for deadline promotion
}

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
	processCtx     context.Context
	headerMaxBytes int
	headers        map[string]string
}

func stateHeaders(state *deliveryState) map[string]string {
	if state == nil {
		return nil
	}
	return state.headers
}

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

// --- Public runner API and generation lifecycle ---

type runnerEvent struct {
	kind      runnerEventKind
	err       error
	transient bool
	consumer  driver.Consumer
	epoch     uint64
}

type runnerEventKind uint8

const (
	runnerEventSourceDone runnerEventKind = iota
	runnerEventHandledDelivery
	runnerEventConsumerError
	runnerEventConsumerReport
	runnerEventConsumerOpened
	runnerEventRebuilt
	runnerEventAbandon
	runnerEventDrain
	runnerEventReleased
	runnerEventDrainDone
	runnerEventError
	runnerEventGenError
)

func sourcePanicError(recovered any) error {
	return fmt.Errorf("brokerkit: runner source panic: %v\n%s", recovered, debug.Stack())
}

func (r *Runner) report(event runnerEvent) {
	if r.events != nil {
		r.events <- event
	}
}

// runnerOwner holds state exclusively mutated by the Run goroutine.
type runnerOwner struct {
	runner             *Runner
	events             chan runnerEvent
	leftoverLimit      <-chan struct{}
	leftoverErr        error
	outstanding        int
	sourceErr          error
	consumerReport     error
	successfulDelivery bool
	consumerError      bool
	failureCause       error
	abandoned          bool
	genErr             error
	runErr             error
	repairCycleActive  bool
	failedRepairCycles int
	base               context.Context
	cancel             context.CancelFunc
	openPending        bool
	opened             bool
	openConsumer       driver.Consumer
	openEpoch          uint64
	openErr            error
	rebuilt            bool
	rebuiltErr         error
	released           bool
	releaseErr         error
	draining           bool
	drained            bool
	drainDone          bool
	drainErr           error
}

func (o *runnerOwner) beginGeneration() {
	o.outstanding = 0
	o.sourceErr = nil
	o.successfulDelivery = false
	o.consumerError = false
	o.failureCause = nil
	o.abandoned = false
	o.genErr = nil
}

func (o *runnerOwner) pumpUntil(ready func() bool) {
	for {
		// Consume a sticky leftover signal before accepting ready() so a
		// racing final source report cannot mask threshold exhaustion.
		select {
		case <-o.leftoverLimit:
			o.failLeftoverBudget()
		default:
		}
		if ready() {
			return
		}
		select {
		case event := <-o.events:
			o.handle(event)
		case <-o.leftoverLimit:
			o.failLeftoverBudget()
		}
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
	case runnerEventSourceDone:
		o.outstanding--
		if event.err != nil && o.sourceErr == nil {
			o.sourceErr = event.err
		}
	case runnerEventHandledDelivery:
		o.successfulDelivery = true
	case runnerEventConsumerError:
		if event.transient {
			o.consumerError = true
		}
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
	case runnerEventConsumerOpened:
		o.openPending = false
		o.opened = true
		o.openConsumer, o.openEpoch, o.openErr = event.consumer, event.epoch, event.err
	case runnerEventRebuilt:
		o.rebuilt = true
		o.rebuiltErr = event.err
	case runnerEventReleased:
		o.released = true
		o.releaseErr = event.err
	case runnerEventDrain:
		o.requestDrain()
	case runnerEventDrainDone:
		o.drainDone = true
		o.drainErr = event.err
	}
}

func (o *runnerOwner) startOpen(waitCtx context.Context, prefetch int) {
	o.openPending = true
	o.opened = false
	o.openConsumer, o.openEpoch, o.openErr = nil, 0, nil
	runCtx := o.base
	o.runner.asyncGroup.Go(func() {
		consumer, epoch, err := openRunnerConsumerWith(o.runner, waitCtx, runCtx, prefetch)
		o.events <- runnerEvent{kind: runnerEventConsumerOpened, consumer: consumer, epoch: epoch, err: err}
	})
}

func (o *runnerOwner) awaitRebuild(ctx context.Context, cause error, epoch uint64) (draining bool, err error) {
	o.rebuilt = false
	o.rebuiltErr = nil
	o.runner.asyncGroup.Go(func() {
		err := o.runner.client.awaitRebuild(ctx, cause, epoch, o.runner.drainStarted)
		o.events <- runnerEvent{kind: runnerEventRebuilt, err: err}
	})
	o.pumpUntil(func() bool { return o.rebuilt })
	return errors.Is(o.rebuiltErr, errRunnerDraining), o.rebuiltErr
}

func (o *runnerOwner) releaseConsumer(ctx context.Context) error {
	o.released = false
	o.releaseErr = nil
	o.runner.asyncGroup.Go(func() {
		o.events <- runnerEvent{kind: runnerEventReleased, err: releaseRunnerConsumer(o.runner, ctx)}
	})
	o.pumpUntil(func() bool { return o.released })
	return o.releaseErr
}

// requestDrain installs the settlement window before cancelling the generation
// so cancellation-triggered settlements already observe the drain deadline.
func (o *runnerOwner) requestDrain() {
	if !o.draining {
		o.draining = true
		o.runner.beginSettlementWindow(o.base)
		if o.cancel != nil {
			o.cancel()
		}
	}
	if o.generationEnded() {
		o.startDrain(o.base)
	}
}

func (o *runnerOwner) generationEnded() bool {
	return o.outstanding == 0 && !o.openPending
}

func (o *runnerOwner) startDrain(base context.Context) {
	if o.drained {
		return
	}
	o.drained = true
	// Capture base before async start in case a rebuild report overwrites o.base.
	o.runner.asyncGroup.Go(func() {
		o.events <- runnerEvent{kind: runnerEventDrainDone, err: o.runner.drainAfterRun(base)}
	})
}

func (o *runnerOwner) drain(base context.Context) error {
	o.base = base
	o.requestDrain()
	o.startDrain(base)
	o.pumpUntil(func() bool { return o.drainDone })
	return o.drainErr
}

func (o *runnerOwner) waitSources() error {
	o.pumpUntil(func() bool { return o.outstanding == 0 })
	return o.sourceErr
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
	r.inflight = dispatch.NewRegistry()
	r.lifecycle = lifecycle.New()
	handlerCtx, handlerCancel := context.WithCancel(ctx)
	r.handlerCtx, r.handlerCancel = handlerCtx, handlerCancel
	handlerShutdownCtx, handlerShutdownCancel := context.WithCancel(context.Background())
	r.handlerShutdownCtx, r.handlerShutdownCancel = handlerShutdownCtx, handlerShutdownCancel
	r.asyncGroup = new(sync.WaitGroup)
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
		// Drain can start teardown while a failed open waits for Rebuilt.
		// If Rebuilt arrives before DrainDone, that wait returns and Run exits
		// while teardown still owns an unbuffered send. Join it before publishing
		// the errors and closing done, or Drain misses its failure and the sender
		// has no reader left.
		if owner.drained {
			owner.pumpUntil(func() bool { return owner.drainDone })
			if owner.drainErr != nil {
				if runErr == nil {
					runErr = owner.drainErr
				} else {
					runErr = errors.Join(runErr, owner.drainErr)
				}
				owner.runErr = errors.Join(owner.runErr, owner.drainErr)
			}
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
		owner.base = runCtx
		owner.cancel = cancel
		group := beginRunnerGeneration(r, cancel)
		owner.beginGeneration()

		prefetch := runnerConsumerPrefetch(r, r.subscription.Prefetch, runnerLanePlan(r))
		owner.startOpen(ctx, prefetch)
		owner.pumpUntil(func() bool { return owner.opened })
		consumer, openedEpoch, err := owner.openConsumer, owner.openEpoch, owner.openErr
		if owner.leftoverErr != nil {
			if consumer != nil {
				owner.runErr = errors.Join(owner.runErr, releaseConsumerWithBudget(r, context.WithoutCancel(runCtx), consumer, openedEpoch, "consumer release"))
			}
			break
		}
		if owner.draining {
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
				// No consumer was admitted; the exit defer joins any drain already started.
				return nil
			}
			if owner.abandoned {
				// An attempt in flight released this consumer, and the open it
				// cancelled is not a failure of the runner's: it waits for the
				// attempt and opens again on what it leaves behind.
				draining, reconnectErr := owner.awaitRebuild(ctx, nil, 0)
				if draining {
					// Drain may have started while this wait pumped events; the exit defer joins it.
					return nil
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
				// Drain may have started while this wait pumped events; the exit defer joins it.
				return nil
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
			owner.repairCycleActive = false
			owner.failedRepairCycles = 0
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
		runPipeline := func(run func() error) error {
			if err := run(); err != nil {
				cancel()
				return err
			}
			return nil
		}
		// Each source reports its own end from a deferred function, which runs
		// on the way out of a panic too. The report is what the owner waits
		// for, so a source that dies abnormally still ends the generation
		// instead of stranding the owner on an event that never arrives.
		startSource := func(run func() error) {
			owner.outstanding++
			group.Go(func() {
				var err error
				defer func() {
					if recovered := recover(); recovered != nil {
						// The generation is shared: the sources hand each other
						// the channels they read, so the one that panicked is
						// the one that would have closed what the others are
						// waiting on. Cancel the generation the way an error
						// return does, or the surviving sources wait for a
						// close that is never coming and the report below ends
						// only this goroutine.
						cancel()
						err = errors.Join(err, sourcePanicError(recovered))
					}
					r.report(runnerEvent{kind: runnerEventSourceDone, err: err})
				}()
				err = runPipeline(run)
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

		generationErr := owner.waitSources()
		pollCancel()
		if pollDone != nil {
			<-pollDone
		}
		if generationErr == nil {
			if owner.runErr != nil {
				generationErr = owner.runErr
			} else {
				generationErr = owner.genErr
			}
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
		if owner.consumerError && !clientReconnecting {
			if owner.successfulDelivery {
				owner.failedRepairCycles = 0
				owner.repairCycleActive = false
			}
			if owner.repairCycleActive {
				owner.failedRepairCycles++
			}
			owner.repairCycleActive = true
			if owner.failedRepairCycles < 2 {
				if releaseErr := owner.releaseConsumer(context.WithoutCancel(runCtx)); releaseErr == nil {
					repairCause = cause
					continue
				} else {
					cause = errors.Join(cause, releaseErr)
				}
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

	_ = owner.drain(runCtx)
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
// drains, and shutdowns.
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

// beginRunnerGeneration starts a generation: it records the cancel that stops
// its sources and the group that owns them. It resets nothing else. The
// settlement window is deliberately not part of it: the window belongs to the
// drain, and starting a generation is not the drain.
func beginRunnerGeneration(r *Runner, cancel context.CancelFunc) *sync.WaitGroup {
	r.mu.Lock()
	r.cancel = cancel
	group := new(sync.WaitGroup)
	r.group = group
	r.mu.Unlock()
	return group
}

// --- Dispatch and scheduling ---

// runDispatchPipeline chooses work from the scheduler and hands it to the pool.
// prefetch is the consumer's total in-flight budget for this generation, the
// value the driver was given, and it bounds the ordered pipeline buffer.
func runDispatchPipeline(r *Runner, ctx context.Context, deliveries <-chan delivery, prefetch int) error {
	scheduler, err := newRunnerScheduler(r)
	if err != nil {
		return err
	}
	pipelineCtx := context.WithoutCancel(ctx)
	orderedMode := r.subscription.Mode == OrderedByKey
	pool, err := dispatch.NewPool(pipelineCtx, r.subscription.Concurrency, r.subscription.Concurrency)
	if err != nil {
		return err
	}
	defer pool.Close()

	var ordered *orderedDispatchState
	if orderedMode {
		ordered = newOrderedDispatchState(max(prefetch, r.subscription.Concurrency))
	}

	var limiter *promotionLimiter
	if r.client != nil && r.client.observer != nil {
		limiter = newPromotionLimiter(r)
	}

	var pending *delivery
	pendingLane := ""
	open := true
	for {
		if ordered != nil {
			if err := ordered.drainDoneKeys(r, scheduler); err != nil {
				return err
			}
			if err := ordered.promoteBlocked(r, scheduler); err != nil {
				return err
			}
		}
		// Choose only what the pool can start now. The scheduler is asked for
		// an item after the pool reports room, so its answer stays current
		// instead of being queued behind earlier picks.
		for pool.Free() {
			item, prom, ok := scheduler.Next()
			if !ok {
				break
			}
			if limiter != nil && prom.LaneID != "" {
				now := r.client.options.clock.Now()
				if event, record := limiter.promotionEvent(prom, item.EnqueuedAt, now); record {
					r.client.observeRecord(event)
				}
			}
			work := item.Value.(*delivery)
			var run func(context.Context)
			if ordered != nil {
				key := string(work.message.Key)
				delete(ordered.inScheduler, key)
				ordered.inFlight[key] = struct{}{}
				done := ordered.done
				run = func(context.Context) {
					defer done.push(key)
					processDelivery(r, ctx, *work)
				}
				// Offer newly vacated lane slots to already-waiting same-key
				// heads before reading more deliveries from incoming.
				if err := ordered.promoteBlocked(r, scheduler); err != nil {
					return err
				}
			} else {
				run = func(context.Context) { processDelivery(r, ctx, *work) }
			}
			if err := pool.Submit(pipelineCtx, dispatch.Work{Run: run}); err != nil {
				return err
			}
		}
		// A delivery whose lane is full stays here, and is retried after the
		// dispatches above have made room. It is the only reachable
		// ErrLaneFull: the fallback lane can take deliveries several
		// destinations overflow into.
		if pending != nil {
			laneID, queued, err := enqueueOrDefer(r, scheduler, ordered, pending, pendingLane)
			if err != nil {
				return err
			}
			if queued {
				pending = nil
				pendingLane = ""
				// The dispatch pass above ran before this lane took the item,
				// so a free worker has not been offered it yet. Parking here
				// would wait for a completion that cannot arrive: the item is
				// in a lane, not with a worker, and the only other wake-up is
				// another delivery. One delivery read while the pool is free
				// and no further traffic is a reachable quiescent state (the
				// runner is idle with work in hand), so offer it now.
				continue
			}
			pendingLane = laneID
		}
		if !open && pending == nil && scheduler.Pending() == 0 && ordered.pendingCount() == 0 {
			return nil
		}
		// Read more deliveries only while the channel is open and nothing is
		// held back: a held delivery must reach its lane before later ones,
		// and reading past it could wedge a full lane behind its own refill.
		var incoming <-chan delivery
		if open && pending == nil && (ordered == nil || ordered.inPipeline(scheduler.Pending()) < ordered.maxPipeline) {
			incoming = deliveries
		}
		var doneNotify <-chan struct{}
		if ordered != nil {
			doneNotify = ordered.done.notify
		}
		select {
		case <-doneNotify:
			if err := ordered.drainDoneKeys(r, scheduler); err != nil {
				return err
			}
		case <-pool.FreeSignal():
		case item, ok := <-incoming:
			if !ok {
				open = false
				continue
			}
			// The lane's deadline-promotion budget starts here, when the
			// delivery leaves the fetch channel, and not on the attempt that
			// finally finds room in a full lane: the wait for that room is
			// time the delivery spent queued, and it is what the promotion
			// decision and the reported lane wait measure.
			item.enqueuedAt = r.client.options.clock.Now()
			pending = &item
			pendingLane = ""
		}
	}
}

func enqueuePendingDelivery(r *Runner, scheduler *sched.Scheduler, pending *delivery, pendingLane string) (string, bool, error) {
	laneID := pendingLane
	if laneID == "" {
		laneID = deliveryLane(r, pending.message)
	}
	item := sched.Item{Value: pending, EnqueuedAt: pending.enqueuedAt}
	err := scheduler.Enqueue(laneID, item)
	if err == nil {
		return "", true, nil
	}
	if errors.Is(err, sched.ErrLaneFull) {
		return laneID, false, nil
	}

	fallbackLane := fallbackDeliveryLane(r)
	lastResortRunnerLogger(r).Warn("brokerkit unknown delivery lane; routing to fallback lane",
		"subscription", r.subscription.Name,
		"lane", laneID,
	)
	err = scheduler.Enqueue(fallbackLane, item)
	if err == nil {
		return "", true, nil
	}
	if errors.Is(err, sched.ErrLaneFull) {
		return fallbackLane, false, nil
	}
	return fallbackLane, false, err
}

// runnerLane holds the scheduler ID, destination, and capacity for one lane.
type runnerLane struct {
	id          string
	group       string
	destination string
	weight      int
	budget      time.Duration
	capacity    int
	topic       string
	priority    Priority
}

type destinationMetadata struct {
	topic    string
	priority Priority
	tier     int
}

// runnerLanePlan returns the plan captured when opening the consumer, or
// derives one from live client capabilities if no consumer has opened yet.
func runnerLanePlan(r *Runner) []runnerLane {
	r.mu.Lock()
	opened := r.lanePlan
	r.mu.Unlock()
	if opened != nil {
		return opened
	}
	r.client.mu.Lock()
	effective := r.client.effective
	source := r.client.source
	r.client.mu.Unlock()
	return runnerLanePlanFor(r, effective, source)
}

// runnerLanePlanFor builds the lane plan from capabilities the caller already
// read, so a consumer open sizes its caps from the same read that named its
// destinations.
func runnerLanePlanFor(r *Runner, effective driver.Capabilities, source string) []runnerLane {
	budgets := r.subscription.Fairness.Budgets
	sizing := subscriptionLaneSizing(SubscriptionConfig{
		Topics: r.subscription.Topics, Priorities: r.subscription.Priorities,
		Concurrency: r.subscription.Concurrency, Fairness: r.subscription.Fairness,
		Retry: r.subscription.Retry,
	})
	meta := make(map[string]runnerLane, len(r.subscription.Topics)*len(r.subscription.Priorities)*(1+r.subscription.Retry.tierCount()))
	forEachDestination(effective, source, r.subscription, func(logical string, priority Priority, tier int, destination string) {
		laneID := schedulerLaneID(logical, priority, tier)
		group := laneID
		laneWeight, laneBudget := sizing.mainWeight(priority), budgets[priority]
		if tier > 0 {
			group = schedulerRetryGroupID(logical, priority)
			laneWeight = sizing.retryWeight(priority)
			if laneBudget > math.MaxInt64/retryBudgetMultiplier {
				laneBudget = math.MaxInt64
			} else {
				laneBudget *= retryBudgetMultiplier
			}
		}
		meta[laneID] = runnerLane{
			id: laneID, group: group, destination: destination,
			weight: laneWeight, budget: laneBudget,
			topic: logical, priority: priority,
		}
	})
	ids := make([]string, 0, len(meta))
	for id := range meta {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	plan := make([]runnerLane, 0, len(ids))
	for _, id := range ids {
		lane := meta[id]
		lane.capacity = sizing.capacity(lane.weight)
		plan = append(plan, lane)
	}
	return plan
}

// runnerConsumerPrefetch resolves automatic sizing to the lane-capacity sum.
// A positive configured budget is an admission ceiling; the lane windows may
// impose a smaller effective ceiling, which is reported rather than hidden.
func runnerConsumerPrefetch(r *Runner, configured int, lanes []runnerLane) int {
	total := 0
	for _, lane := range lanes {
		total += lane.capacity
	}
	if total < 1 {
		return configured
	}
	if configured == 0 {
		return total
	}
	if configured > total {
		lastResortRunnerLogger(r).Warn("brokerkit configured prefetch exceeds the destination windows",
			"subscription", r.subscription.Name,
			"configured", configured,
			"effective", total,
		)
	}
	return min(configured, total)
}

// newRunnerScheduler converts fairness weights into lane capacity and applies
// the retry divisor and prefetch factor without changing the scheduling graph.
func newRunnerScheduler(r *Runner) (*sched.Scheduler, error) {
	lanes := runnerLanePlan(r)
	specs := make([]sched.LaneSpec, 0, len(lanes))
	for _, lane := range lanes {
		specs = append(specs, sched.LaneSpec{
			ID: lane.id, Group: lane.group, Weight: lane.weight,
			Budget: lane.budget, Capacity: lane.capacity,
		})
	}
	return sched.New(specs, r.client.options.clock, !r.subscription.Fairness.DisableDeadlinePromotion)
}

func schedulerLaneID(topic string, priority Priority, tier int) string {
	if tier > 0 {
		return fmt.Sprintf("%s.%s.%s.%d", topic, priority, retryDestinationSegment, tier)
	}
	return fmt.Sprintf("%s.%s.main", topic, priority)
}

func schedulerRetryGroupID(topic string, priority Priority) string {
	return fmt.Sprintf("%s.%s.%s", topic, priority, retryDestinationSegment)
}

func (r *Runner) lookupDestinationMetadata(destination string) (destinationMetadata, bool) {
	if snapshot := r.destinationMetadataSnapshot.Load(); snapshot != nil {
		metadata, ok := (*snapshot)[destination]
		return metadata, ok
	}
	r.mu.Lock()
	metadata, ok := r.destinationMetadata[destination]
	r.mu.Unlock()
	return metadata, ok
}

func (r *Runner) currentHeaderLimit() int {
	if limit := r.headerMaxBytes.Load(); limit > 0 {
		return int(limit)
	}
	r.client.mu.Lock()
	limit := effectiveHeaderLimit(r.client.config.Codec.MaxHeaderBytes, r.client.effective.MaxHeaderBytes)
	r.client.mu.Unlock()
	return limit
}

func deliveryLane(r *Runner, message driver.InboundMessage) string {
	metadata, known := r.lookupDestinationMetadata(message.Destination)
	if known {
		return schedulerLaneID(metadata.topic, metadata.priority, metadata.tier)
	}
	envelope, err := DecodeHeaders(inboundHeaders(message.Headers))
	if err == nil {
		topic := topicFor(envelope.Type)
		r.client.mu.Lock()
		effective := r.client.effective
		source := r.client.source
		r.client.mu.Unlock()
		for _, configured := range r.subscription.Topics {
			logical := topicFor(configured)
			if consumeDestination(effective, source, logical, envelope.Priority, r.subscription.Name) == message.Destination {
				topic = logical
				break
			}
		}
		return schedulerLaneID(topic, envelope.Priority, 0)
	}
	return fallbackDeliveryLane(r)
}

func fallbackDeliveryLane(r *Runner) string {
	if len(r.subscription.Topics) > 0 && len(r.subscription.Priorities) > 0 {
		return schedulerLaneID(topicFor(r.subscription.Topics[0]), r.subscription.Priorities[0], 0)
	}
	return ""
}

// consumingDestinationMetadata resolves the declared destination metadata
// owning destination, ignoring envelope headers so producers cannot spoof it.
func consumingDestinationMetadata(r *Runner, destination string) (destinationMetadata, bool) {
	if metadata, known := r.lookupDestinationMetadata(destination); known {
		return metadata, true
	}
	r.client.mu.Lock()
	effective := r.client.effective
	source := r.client.source
	r.client.mu.Unlock()
	var found destinationMetadata
	ok := false
	forEachDestination(effective, source, r.subscription, func(topic string, priority Priority, tier int, name string) {
		if !ok && name == destination {
			found = destinationMetadata{topic: topic, priority: priority, tier: tier}
			ok = true
		}
	})
	return found, ok
}

// consumingTopicFamily resolves the logical topic whose declared destination
// owns destination, ignoring envelope headers so producers cannot spoof it.
func consumingTopicFamily(r *Runner, destination string) (string, bool) {
	metadata, known := consumingDestinationMetadata(r, destination)
	if !known {
		return "", false
	}
	return metadata.topic, true
}

// Drain stops fetching and waits for all worker deliveries to settle. A
// runner that has not started is already drained. Non-fatal consumer reports
// from a successfully replaced generation do not make draining fail; fatal
// consumer and runner-source failures remain reportable across generations.
func (r *Runner) Drain(ctx context.Context) error {
	if r == nil {
		return errors.New("brokerkit: runner is nil")
	}
	r.mu.Lock()
	if !r.started || r.finished {
		r.mu.Unlock()
		return nil
	}
	handlerCancel := r.handlerCancel
	handlerShutdownCancel := r.handlerShutdownCancel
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
	if !r.draining {
		r.draining = true
		if r.drainStarted != nil {
			close(r.drainStarted)
		}
	}
	events := r.events
	r.mu.Unlock()
	drainObserved := r.client != nil && r.client.observer != nil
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
	if handlerCancel != nil {
		drainTimeout := r.client.config.Lifecycle.DrainTimeout
		if drainTimeout > 0 {
			grace := r.client.config.Lifecycle.HandlerGrace
			if grace < 0 || grace >= drainTimeout {
				grace = 0
			}
			delay := drainTimeout - grace
			// The grace timer must not join the group whose completion it waits for.
			// It watches done, and done is closed only after that group's Wait returns,
			// so putting it there makes Wait block for the whole grace delay even when
			// every delivery has already finished. asyncGroup is never waited by the
			// runner, which is exactly what this goroutine needs.
			r.mu.Lock()
			group := r.asyncGroup
			r.mu.Unlock()
			if delay <= 0 || group == nil {
				handlerCancel()
				if handlerShutdownCancel != nil {
					handlerShutdownCancel()
				}
			} else {
				group.Go(func() {
					timer := r.client.options.clock.Timer(delay)
					defer timer.Stop()
					select {
					case <-timer.C:
						handlerCancel()
						if handlerShutdownCancel != nil {
							graceTimer := r.client.options.clock.Timer(grace)
							defer graceTimer.Stop()
							select {
							case <-graceTimer.C:
								handlerShutdownCancel()
							case <-done:
							}
						}
					case <-done:
					}
				})
			}
		}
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

//nolint:contextcheck // helper derives the phase context from the caller.
func runWithClockTimeout(parent context.Context, clk clock.Clock, timeout time.Duration, phase string, fn func(context.Context) error) error {
	if fn == nil {
		return nil
	}
	if parent == nil {
		parent = context.Background()
	}
	if timeout < 0 {
		return fmt.Errorf("brokerkit: shutdown %s phase timeout must not be negative", phase)
	}
	if timeout == 0 {
		return fn(parent)
	}
	if clk == nil {
		clk = clock.NewReal()
	}
	phaseCtx, cancel := context.WithCancel(parent)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- fn(phaseCtx) }()
	timer := clk.Timer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		select {
		case err := <-done:
			return err
		default:
			return fmt.Errorf("brokerkit: shutdown %s phase timed out: %w", phase, context.DeadlineExceeded)
		}
	case <-parent.Done():
		select {
		case err := <-done:
			return err
		default:
			return parent.Err()
		}
	}
}

// startPhase launches fn on ctx and returns a channel with its single result.
//
//nolint:contextcheck // helper derives the phase context from the caller.
func startPhase(ctx context.Context, fn func(context.Context) error) <-chan error {
	if ctx == nil {
		ctx = context.Background()
	}
	done := make(chan error, 1)
	go func() { done <- fn(ctx) }()
	return done
}

// joinPhase waits for a phase started by startPhase to report its result on
// done, bounded by timeout on clk and by parent. resolved is false when the
// wait ended by timeout or by parent's cancellation rather than the phase
// itself finishing; done is still live in that case, and the caller must
// keep it and rejoin later rather than starting the phase again.
//
//nolint:contextcheck // helper derives the phase context from the caller.
func joinPhase(parent context.Context, clk clock.Clock, timeout time.Duration, phase string, done <-chan error) (err error, resolved bool) {
	if parent == nil {
		parent = context.Background()
	}
	if timeout < 0 {
		return fmt.Errorf("brokerkit: shutdown %s phase timeout must not be negative", phase), false
	}
	if timeout == 0 {
		select {
		case err = <-done:
			return err, true
		case <-parent.Done():
			return parent.Err(), false
		}
	}
	if clk == nil {
		clk = clock.NewReal()
	}
	timer := clk.Timer(timeout)
	defer timer.Stop()
	select {
	case err = <-done:
		return err, true
	case <-timer.C:
		return fmt.Errorf("brokerkit: shutdown %s phase timed out: %w", phase, context.DeadlineExceeded), false
	case <-parent.Done():
		return parent.Err(), false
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
// Prior windows are retired without cancelling in-flight settlements.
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

// openRunnerConsumerWith waits out any active rebuild, captures conn+epoch+caps
// together, replays topology (including TopologyNone), and opens the consumer.
func openRunnerConsumerWith(r *Runner, waitCtx, genCtx context.Context, prefetch int) (driver.Consumer, uint64, error) {
	var conn driver.Conn
	var epoch uint64
	var effective driver.Capabilities
	var source string
	for {
		r.client.mu.Lock()
		if r.client.conn == connReconnecting {
			r.client.mu.Unlock()
			// The runner asks for nothing here: an attempt is already
			// rebuilding the connection, and this runner waits for it before
			// it opens a consumer on an incarnation the swap is about to
			// retire.
			if err := r.client.awaitRebuild(waitCtx, nil, 0, r.drainStarted); err != nil {
				return nil, 0, err
			}
			continue
		}
		if r.client.connStateLocked() == connFailed {
			// The connection was given up and nothing is rebuilding it. The
			// runner needs one to open a consumer, and the decision that gave
			// it up is what it reports instead of opening on a connection the
			// client has already declared broken.
			failed := r.client.reconnectErr
			r.client.mu.Unlock()
			return nil, 0, failed
		}
		current := r.client.current
		conn = current.conn
		epoch = current.epoch
		effective = r.client.effective
		source = r.client.source
		r.client.mu.Unlock()
		break
	}
	if r.subscription.Mode == OrderedByKey && !effective.OrderedByKey {
		return nil, 0, &driver.Error{
			Driver: r.client.driverName,
			Op:     "consume",
			K:      driver.KindFatal,
			Err:    fmt.Errorf("brokerkit: subscription %s requests ordered_by_key, but feature is unavailable", r.subscription.Name),
		}
	}
	policy := r.client.topologyPolicy()
	if conn == nil {
		return nil, 0, errors.New("brokerkit: client is not connected")
	}
	destinations := subscriptionDestinations(effective, source, r.subscription)
	destinationMetadata := buildDestinationMetadataMap(effective, source, r.subscription)
	// The plan is built from the effective and source read with conn, so a swap
	// during EnsureTopology cannot rename the destinations this open declares
	// and caps. It is stored beside the destination metadata so the scheduler
	// and the promotion table read back the plan this consumer was built from
	// instead of deriving a second plan from capabilities that have moved.
	//
	// Each destination's cap is its lane's capacity, so a lane can never hold
	// more than the driver lets that destination have outstanding. Reading the
	// shared delivery channel into lanes then cannot jam behind one full lane
	// while another lane's work waits in the channel.
	lanes := runnerLanePlanFor(r, effective, source)
	perDestination := make(map[string]int, len(lanes))
	for _, lane := range lanes {
		perDestination[lane.destination] = lane.capacity
	}
	headerMaxBytes := effectiveHeaderLimit(r.client.config.Codec.MaxHeaderBytes, effective.MaxHeaderBytes)
	r.headerMaxBytes.Store(int64(headerMaxBytes))
	r.destinationMetadataSnapshot.Store(&destinationMetadata)
	r.mu.Lock()
	r.destinationMetadata = destinationMetadata
	r.lanePlan = lanes
	r.mu.Unlock()
	// Every policy goes through the admin, TopologyNone included: under None the
	// driver does no broker work but still records what the spec said, and a
	// consumer's retry delay must not depend on whether the core decided to make
	// the call.
	admin := conn.Admin()
	if admin == nil {
		return nil, 0, errors.New("brokerkit: consumer topology requires driver admin")
	}
	topology := subscriptionTopologySpecs(effective, source, r.subscription)
	topology.Policy = policy
	diff, err := admin.EnsureTopology(genCtx, topology)
	if err != nil {
		return nil, 0, fmt.Errorf("brokerkit: ensure subscription topology: %w", err)
	}
	logTopologyDrift(lastResortRunnerLogger(r), diff)
	consumer, err := conn.Consumer(genCtx, driver.ConsumerConfig{
		Group:          r.subscription.Name,
		Destinations:   destinations,
		Prefetch:       prefetch,
		PerDestination: perDestination,
		Delays:         destinationDelays(topology),
		Exclusive:      r.subscription.Mode == OrderedByKey,
		Effective:      &effective,
		StartAt:        driver.StartEarliest,
	})
	if err != nil {
		return nil, 0, fmt.Errorf("brokerkit: create subscription %s: %w", r.subscription.Name, err)
	}
	if consumer == nil {
		return nil, 0, errors.New("brokerkit: driver returned a nil consumer")
	}
	return consumer, epoch, nil
}

func isFatalConsumerKind(kind driver.Kind) bool {
	return kind == driver.KindFatal || kind == driver.KindNotFound || kind == driver.KindPermission
}

func consumeRunnerErrors(r *Runner, ctx context.Context) error {
	r.mu.Lock()
	consumer := r.consumer
	r.mu.Unlock()
	if consumer == nil || consumer.Errors() == nil {
		<-ctx.Done()
		return nil
	}
	for {
		select {
		case <-ctx.Done():
			select {
			case err, ok := <-consumer.Errors():
				if ok && err != nil {
					kind, classified := driver.Classify(err)
					if classified && isFatalConsumerKind(kind) {
						recordFatalConsumerError(r, err)
						runnerNotifyError(r, context.WithoutCancel(ctx), nil, err)
					}
				}
			default:
			}
			return nil
		case err, ok := <-consumer.Errors():
			if !ok {
				return nil
			}
			if err == nil {
				continue
			}
			// Classify before logging: a notification is routine lifecycle
			// traffic, not a failure, and must not reach the error stream. A
			// Kafka group join reports every partition assignment this way,
			// and a driver's consumer-cancel notification fires once per
			// timeout interval for a slow handler.
			kind, classified := driver.Classify(err)
			if classified && kind == driver.KindNotification {
				if r.client.options.errorHandler == nil {
					lastResortRunnerLogger(r).Info("brokerkit consumer notification", "subscription", r.subscription.Name, "error", err)
				}
				runnerNotifyError(r, context.WithoutCancel(ctx), nil, err)
				continue
			}
			if r.client.options.errorHandler == nil {
				lastResortRunnerLogger(r).Error("brokerkit consumer error", "subscription", r.subscription.Name, "error", err)
			}
			var cancel context.CancelFunc
			switch {
			case !classified || kind == driver.KindTransient:
				r.report(runnerEvent{
					kind:      runnerEventConsumerError,
					err:       err,
					transient: kind == driver.KindTransient,
				})
				r.mu.Lock()
				cancel = r.cancel
				r.mu.Unlock()
			case isFatalConsumerKind(kind):
				recordFatalConsumerError(r, err)
				r.mu.Lock()
				cancel = r.cancel
				r.mu.Unlock()
			default:
				r.report(runnerEvent{kind: runnerEventConsumerReport, err: err})
			}
			// r.cancel below is about to cancel ctx, so the notification gets its
			// own detached context: the handler's terminalNotificationTimeout
			// budget must not collapse to zero just because the same error that
			// is being reported is also what triggers shutdown.
			runnerNotifyError(r, context.WithoutCancel(ctx), nil, err)
			if classified && kind != driver.KindTransient && !isFatalConsumerKind(kind) {
				// A too-large error is reported without ending the generation,
				// so keep reading: a later fatal error must still fail the
				// subscription.
				continue
			}
			if cancel != nil {
				cancel()
			}
			return nil
		}
	}
}

func recordFatalConsumerError(r *Runner, err error) {
	reportRunnerError(r, err)
	if r.lifecycle != nil {
		if transitionErr := r.lifecycle.Transition(lifecycle.Failed); transitionErr != nil {
			reportRunnerError(r, errors.Join(err, transitionErr))
		}
	}
	r.client.recordFailedSubscription(r.subscription.Name, err, r)
}

// --- Intake and cancellation ---

// fetchRunner reads the consumer and closes dispatch on exit so the pipeline
// always terminates.
func fetchRunner(r *Runner, ctx context.Context, dispatch chan<- delivery) error {
	defer close(dispatch)
	r.mu.Lock()
	consumer := r.consumer
	r.mu.Unlock()
	messages := consumer.Messages()
	for {
		select {
		case <-ctx.Done():
			return fetchRunnerAfterCancel(r, ctx, messages, dispatch)
		case message, ok := <-messages:
			if !ok {
				// The generation barrier owns cancellation; fetchRunner reads the
				// generation's r.cancel instead of closing it from the consumer path.
				if r.cancel != nil {
					r.cancel()
				}
				return nil
			}
			if !enqueueDelivery(r, ctx, dispatch, message) {
				return fetchRunnerAfterCancel(r, ctx, messages, dispatch)
			}
		}
	}
}

func fetchRunnerAfterCancel(r *Runner, parent context.Context, messages <-chan driver.InboundMessage, dispatch chan<- delivery) error {
	drainTimeout := r.client.config.Lifecycle.DrainTimeout
	if drainTimeout < 0 {
		return fmt.Errorf("brokerkit: lifecycle.drainTimeout must not be negative")
	}
	drainBase := context.WithoutCancel(parent)
	drainCtx, cancel := contextWithOptionalTimeout(drainBase, drainTimeout)
	defer cancel()
	// This source installs no settlement context. The drain's settlement window
	// is the owner's, computed when the drain starts, and installing one here
	// would put a second deadline under settlements the owner is already
	// bounding.
	r.mu.Lock()
	consumer := r.consumer
	r.mu.Unlock()
	if err := consumer.Drain(drainCtx); err != nil {
		reportGenerationError(r, err)
	}
	for {
		select {
		case message, ok := <-messages:
			if !ok {
				return nil
			}
			if !enqueueDelivery(r, drainCtx, dispatch, message) {
				return nil
			}
		default:
			return nil
		}
	}
}

func runnerDestinationObservation(r *Runner, destination string) (string, Priority) {
	if r == nil {
		return "", 0
	}
	metadata, ok := r.lookupDestinationMetadata(destination)
	if !ok {
		return "", 0
	}
	return metadata.topic, metadata.priority
}

func enqueueDelivery(r *Runner, ctx context.Context, dispatch chan<- delivery, message driver.InboundMessage) bool {
	id := r.inflight.Add()
	item := delivery{id: id, message: message}
	if r.client != nil && r.client.observer != nil {
		var messageID, correlationID string
		for _, header := range message.Headers {
			switch header.Key {
			case wire.ID:
				messageID = string(header.Value)
			case wire.CorrelationID:
				correlationID = string(header.Value)
			}
		}
		enqueuedAt, enqueuedAtSource := observerEnqueueFields(message)
		topic, priority := runnerDestinationObservation(r, message.Destination)
		r.client.observeRecord(PointEvent{
			Kind:             ObserverDeliveryReceived,
			At:               r.client.options.clock.Now(),
			Topic:            topic,
			Subscription:     r.subscription.Name,
			ConsumerGroup:    r.subscription.Name,
			Priority:         priority,
			Destination:      message.Destination,
			MessageID:        messageID,
			CorrelationID:    correlationID,
			DeliveryCount:    message.DeliveryCount,
			EnqueuedAt:       enqueuedAt,
			EnqueuedAtSource: enqueuedAtSource,
		})

	}
	select {
	case dispatch <- item:
		return true
	case <-ctx.Done():
		// A cancellation path may still have a delivery in the channel. Put it
		// back through the broker rather than losing it locally, with the same
		// bounded cleanup the delivery path uses: the registry entry leaves
		// only once the settlement path finished, so a drain never reads zero
		// while the broker still owns the message.
		state := &deliveryState{}
		_ = nackDelivery(r, runnerSettlementContext(r, ctx), message, driver.NackOptions{Requeue: true}, state)
		retryDeliverySettlement(r, ctx, message, state)
		r.inflight.Remove(id)
		return false
	}
}

func observerEnqueueFields(message driver.InboundMessage) (time.Time, EnqueuedAtSource) {
	if message.EnqueuedAt.IsZero() {
		return time.Time{}, EnqueuedAtUnknown
	}
	return message.EnqueuedAt, observerEnqueueSource(message.EnqueuedAtSource)
}

func observerEnqueueSource(source driver.EnqueueSource) EnqueuedAtSource {
	switch source {
	case driver.EnqueueSourceProducer:
		return EnqueuedAtProducer
	case driver.EnqueueSourceBroker:
		return EnqueuedAtBroker
	default:
		return EnqueuedAtUnknown
	}
}

// --- Handler invocation and delivery processing ---

func processDelivery(r *Runner, ctx context.Context, item delivery) {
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
		r.inflight.Remove(item.id)
	}()
	dispatchMessage(r, ctx, item.message, &envelope, &abandoned, state)
}

const (
	settlementRetryAttempts = 3
	settlementRetryBackoff  = 20 * time.Millisecond
)

// retryDeliverySettlement retries an unsettled delivery's last operation in
// kind within settlementRetryAttempts; a failed ack also attempts a requeue nack.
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
	headerMaxBytes := r.currentHeaderLimit()
	state.headerMaxBytes = headerMaxBytes
	headers := inboundHeaders(message.Headers)
	state.headers = headers
	envelope, err := DecodeHeaders(headers)
	if err != nil {
		return deadLetterAndSettle(r, ctx, message, Envelope{}, ReasonDecode, err, state)
	}
	if envelope.Attempt < 1 {
		envelope.Attempt = 1
	}
	eventCodec, err := r.client.codecForContentType(envelope.DataContentType)
	if err != nil {
		return deadLetterAndSettle(r, ctx, message, envelope, ReasonDecode, err, state)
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
	eventEnvelope := envelope
	eventEnvelope.MaxAttempts = maxAttempts
	event := &Event{envelope: eventEnvelope, raw: append([]byte(nil), message.Body...), codec: eventCodec, headers: headers}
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

// finishProcessResult emits the process finish for a handler result that is
// not stuck. A stuck result returns without finishing, so the deferred
// abandon on the guard emits it instead.
func finishProcessResult(guard *observerFinishGuard, base FinishEvent, result handlerResult, event *Event) {
	outcome, class, terminal := processOutcome(result, event)
	finish := base
	finish.Outcome = outcome
	finish.ErrorClass = class
	finish.Terminal = terminal
	guard.finishWith(finish)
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
	drainStarted := r.drainStarted
	// Normal runs attach handlers to asyncGroup; direct tests and pre-Run
	// dispatch use the generation group, then a local fallback if neither exists.
	group := r.asyncGroup
	if group == nil {
		group = r.group
	}
	if group == nil {
		group = new(sync.WaitGroup)
	}
	if base == nil {
		base = parent
	}
	if !draining && parent.Err() != nil {
		r.mu.Unlock()
		return handlerResult{stuck: true}
	}
	r.mu.Unlock()
	// Admit before starting ObserverProcess so a latched leftover threshold
	// never emits a phantom Start+Abandoned pair.
	invocation := r.admitUserInvocation(group)
	if invocation == nil {
		return handlerResult{stuck: true}
	}
	observerCtx := base
	eventID := ""
	if event != nil {
		eventID = event.envelope.ID
	}
	topic := ""
	topicResolved := false
	resolveTopic := func() string {
		if topicResolved {
			return topic
		}
		topicResolved = true
		if event == nil {
			return topic
		}
		// The topic is the family the delivery came from, not the event
		// type: a publish with a topic override lands on another family's
		// destination while keeping its event type. Fall back to the
		// historical derivation outside every declared family.
		topic = topicFor(event.envelope.Type)
		if family, ok := consumingTopicFamily(r, message.Destination); ok {
			topic = family
		}
		return topic
	}
	var processGuard observerFinishGuard
	var processBase FinishEvent
	observed := false
	if r.client != nil && r.client.observer != nil && event != nil && base != nil {
		eventType := event.envelope.Type
		enqueuedAt, enqueuedAtSource := observerEnqueueFields(message)
		priority := event.envelope.Priority
		attempt := event.envelope.Attempt
		messageID := event.envelope.ID
		correlationID := event.envelope.CorrelationID
		if correlationID == "" {
			correlationID = messageID
		}
		resolvedTopic := resolveTopic()
		start := StartEvent{
			Kind:          ObserverProcess,
			At:            r.client.options.clock.Now(),
			Topic:         resolvedTopic,
			Subscription:  r.subscription.Name,
			ConsumerGroup: r.subscription.Name,
			EventType:     eventType,
			Priority:      priority,
			Attempt:       attempt,
			Destination:   message.Destination,

			MessageID:        messageID,
			CorrelationID:    correlationID,
			DeliveryCount:    message.DeliveryCount,
			EnqueuedAt:       enqueuedAt,
			EnqueuedAtSource: enqueuedAtSource,

			TraceParent: event.envelope.TraceParent,
			TraceState:  event.envelope.TraceState,
		}
		nextCtx, token := r.client.observeStart(base, start)
		observerCtx = nextCtx
		processBase = FinishEvent{
			Topic:         resolvedTopic,
			Subscription:  r.subscription.Name,
			ConsumerGroup: r.subscription.Name,
			EventType:     eventType,
			Priority:      priority,
			PriorityKnown: true,
			Attempt:       attempt,
			Destination:   message.Destination,

			MessageID:     messageID,
			CorrelationID: correlationID,
		}
		processGuard = r.client.newObserverGuard(ObserverProcess, token)
		observed = true
		defer processGuard.abandon()
	}
	handlerCtx, cancel := context.WithTimeout(observerCtx, timeout)
	defer cancel()
	done := make(chan handlerResult, 1)
	r.launchUserInvocation(group, invocation, func(inv *userInvocation) {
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
		done <- result
	})
	clk := r.client.options.clock
	abortAt := clk.Now().Add(timeout * stuckAbortMultiplier)
	stuck := clk.Timer(timeout * stuckPhaseMultiplier)
	defer stuck.Stop()
	parentDone := parent.Done()
	if draining {
		parentDone = nil
		drainStarted = nil
	}
	var shutdownDone <-chan struct{}
	if shutdownCtx != nil {
		shutdownDone = shutdownCtx.Done()
	}
	// finish records the process finish for a result that is not stuck; a
	// stuck result keeps the deferred abandon on the guard.
	finish := func(result handlerResult) handlerResult {
		if observed && !result.stuck {
			finishProcessResult(&processGuard, processBase, result, event)
			result.processCtx = observerCtx
		}
		return result
	}
	handlePhaseEnd := func(result handlerResult, reason handlerPhaseEnd) (handlerResult, bool) {
		switch reason {
		case handlerPhaseDone:
			return finish(result), true
		case handlerPhaseShutdown:
			return handlerResult{stuck: true}, true
		case handlerPhaseAbandoned:
			// Cancel immediately and grant a bounded cooperative grace before
			// returning so cooperative handlers finish before generation 2 opens.
			// Never mark leftover synchronously on parent cancellation: attach a
			// watcher for the remaining 4x HandlerTimeout budget instead.
			cancel()
			remaining := max(abortAt.Sub(clk.Now()), 0)
			grace := min(timeout, remaining)
			if rebalance := r.client.config.Lifecycle.RebalanceDrainTimeout; rebalance > 0 && rebalance < grace {
				grace = rebalance
			}
			r.mu.Lock()
			settleCtx := r.settleCtx
			r.mu.Unlock()
			if settleCtx != nil {
				if deadline, ok := settleCtx.Deadline(); ok {
					if left := max(deadline.Sub(clk.Now()), 0); left < grace {
						grace = left
					}
				}
			}
			if grace > 0 {
				graceTimer := clk.Timer(grace)
				select {
				case res := <-done:
					graceTimer.Stop()
					if res.err != nil && res.panic == nil && errors.Is(res.err, context.Canceled) {
						return handlerResult{stuck: true}, true
					}
					return finish(res), true
				case <-shutdownDone:
					graceTimer.Stop()
					return handlerResult{stuck: true}, true
				case <-graceTimer.C:
				}
			}
			remainingAfterGrace := max(abortAt.Sub(clk.Now()), 0)
			logCtx := context.WithoutCancel(handlerCtx)
			if remainingAfterGrace == 0 {
				r.markUserLeftover(invocation)
				lastResortRunnerLogger(r).LogAttrs(logCtx, slog.LevelError, "brokerkit worker exceeded stuck threshold",
					slog.String("subscription", r.subscription.Name),
					slog.Duration("threshold", stuckAbortMultiplier*timeout),
					slog.String("event_id", eventID),
					slog.String("topic", resolveTopic()))
				return handlerResult{stuck: true}, true
			}
			remainingTimer := clk.Timer(remainingAfterGrace)
			group.Go(func() {
				defer remainingTimer.Stop()
				select {
				case <-done:
					return
				case <-remainingTimer.C:
					select {
					case <-done:
						return
					default:
					}
					r.markUserLeftover(invocation)
					lastResortRunnerLogger(r).LogAttrs(logCtx, slog.LevelError, "brokerkit worker exceeded stuck threshold",
						slog.String("subscription", r.subscription.Name),
						slog.Duration("threshold", stuckAbortMultiplier*timeout),
						slog.String("event_id", eventID),
						slog.String("topic", resolveTopic()))
				}
			})
			return handlerResult{stuck: true}, true
		default:
			return handlerResult{}, false
		}
	}
	// The first explicit 2x phase warns; only after it completes does the
	// second explicit 2x phase begin, making the terminal threshold cumulative 4x.
	if result, ended := handlePhaseEnd(awaitHandlerPhase(r, done, &parentDone, &drainStarted, shutdownDone, stuck.C)); ended {
		return result
	}
	lastResortRunnerLogger(r).LogAttrs(handlerCtx, slog.LevelWarn, "brokerkit stuck worker",
		slog.String("subscription", r.subscription.Name),
		slog.Duration("threshold", stuckPhaseMultiplier*timeout),
		slog.String("event_id", eventID),
		slog.String("topic", resolveTopic()))
	stackTimer := clk.Timer(timeout * stuckPhaseMultiplier)
	defer stackTimer.Stop()
	if result, ended := handlePhaseEnd(awaitHandlerPhase(r, done, &parentDone, &drainStarted, shutdownDone, stackTimer.C)); ended {
		return result
	}
	r.markUserLeftover(invocation)
	lastResortRunnerLogger(r).LogAttrs(handlerCtx, slog.LevelError, "brokerkit worker exceeded stuck threshold",
		slog.String("subscription", r.subscription.Name),
		slog.Duration("threshold", stuckAbortMultiplier*timeout),
		slog.String("event_id", eventID),
		slog.String("topic", resolveTopic()))
	return handlerResult{stuck: true}
}

type handlerPhaseEnd uint8

const (
	handlerPhaseTimer handlerPhaseEnd = iota
	handlerPhaseDone
	handlerPhaseAbandoned
	handlerPhaseShutdown
)

// awaitHandlerPhase waits inside one stuck phase. parentDone and drainStarted
// are cleared once acted upon to prevent spinning on closed channels.
func awaitHandlerPhase(r *Runner, done <-chan handlerResult, parentDone *<-chan struct{}, drainStarted *chan struct{}, shutdownDone <-chan struct{}, phase <-chan time.Time) (handlerResult, handlerPhaseEnd) {
	for {
		select {
		case result := <-done:
			return result, handlerPhaseDone
		case <-*drainStarted:
			*parentDone = nil
			*drainStarted = nil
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

// --- Settlement primitives ---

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

// startSettleObservation starts an ObserverSettle pair when an observer is set.
func startSettleObservation(r *Runner, ctx context.Context, message driver.InboundMessage, op SettleOperation) (observerFinishGuard, FinishEvent, bool) {
	if r == nil || r.client == nil || r.client.observer == nil {
		return observerFinishGuard{}, FinishEvent{}, false
	}
	topic, priority := runnerDestinationObservation(r, message.Destination)
	start := StartEvent{
		Kind:          ObserverSettle,
		At:            r.client.options.clock.Now(),
		Topic:         topic,
		Subscription:  r.subscription.Name,
		ConsumerGroup: r.subscription.Name,
		Priority:      priority,
		Destination:   message.Destination,
		Operation:     op,
	}
	_, token := r.client.observeStart(ctx, start)
	guard := r.client.newObserverGuard(ObserverSettle, token)
	base := FinishEvent{
		Topic:         topic,
		Subscription:  r.subscription.Name,
		ConsumerGroup: r.subscription.Name,
		Priority:      priority,
		PriorityKnown: true,
		Destination:   message.Destination,
	}
	return guard, base, true
}

// finishObservationFromError completes the guard with the operation's outcome.
func finishObservationFromError(guard *observerFinishGuard, base FinishEvent, err error) {
	finish := base
	if err == nil {
		finish.Outcome = ObserverOutcomeOK
	} else {
		finish.Outcome = ObserverOutcomeError
		finish.ErrorClass = errorClassOf(err)
	}
	guard.finishWith(finish)
}

// ackDeliveryAs acknowledges the delivery; handled=true counts toward resetting
// the consumer repair budget.
func ackDeliveryAs(r *Runner, ctx context.Context, message driver.InboundMessage, handled bool, state *deliveryState) bool {
	if message.Settle == nil {
		return false
	}
	state.operation = settlementOperationAck
	state.handled = handled
	settleGuard, settleBase, observed := startSettleObservation(r, ctx, message, SettleAck)
	if observed {
		defer settleGuard.abandon()
	}
	err := message.Settle.Ack(ctx)
	state.attempted = true
	state.settled = err == nil
	if observed {
		finishObservationFromError(&settleGuard, settleBase, err)
	}
	if r != nil && state.settled && handled {
		r.report(runnerEvent{kind: runnerEventHandledDelivery})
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
	settleGuard, settleBase, observed := startSettleObservation(r, ctx, message, SettleNack)
	if observed {
		defer settleGuard.abandon()
	}
	err := message.Settle.Nack(ctx, options)
	state.attempted = true
	state.settled = err == nil
	if observed {
		finishObservationFromError(&settleGuard, settleBase, err)
	}
	if state.settled {
		state.poisonDrop = nil
		state.discard = Discarded{}
		state.discardPending = false
	}
	return err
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
	if r.client != nil && r.client.observer != nil {
		destination := deadLetterDestination(r, topic)
		event := successorPoint(r, ObserverDeadLetterDecided, message, envelope, topic)
		event.Reason = reason
		event.DeadLetterDestination = destination
		r.client.observeRecord(event)
	}
	if err := deadLetter(r, ctx, message, envelope, reason, lastErr, topic, state); err != nil {
		if r.client != nil && r.client.observer != nil {
			destination := deadLetterDestination(r, topic)
			event := successorPoint(r, ObserverDeadLetterFailed, message, envelope, topic)
			event.ErrorClass = errorClassOf(err)
			event.Reason = reason
			event.DeadLetterDestination = destination
			r.client.observeRecord(event)
		}
		switch {
		case reason == ReasonPoison && isMissingDeadLetterRoute(err):
			state.poisonDrop = &poisonDropReport{
				envelope:    envelope,
				headers:     stateHeaders(state),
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
				headers:     stateHeaders(state),
				topic:       topic,
				reason:      reason,
				headline:    "message dropped",
				description: dropped,
				logMessage:  dropped,
				cause:       err,
			}
		default:
			failSuccessorHandoff(r, runnerSettlementContext(r, ctx), "dead_letter", eventFromDelivery(r, message, envelope, stateHeaders(state)), err)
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

func reportPoisonDrop(r *Runner, ctx context.Context, message driver.InboundMessage, report poisonDropReport) {
	if r.client != nil && r.client.observer != nil {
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
	injectTrace bool
	encode      func(injectCtx context.Context) (map[string]string, error)
}

func publishObservedSuccessor(r *Runner, ctx context.Context, message driver.InboundMessage, state *deliveryState, spec successorPublishSpec) (bool, error) {
	injectCtx, guard, base, observed := startSuccessorPublish( //nolint:contextcheck // startSuccessorPublish inherits state.processCtx for trace injection.
		r, ctx, spec.route, spec.topic, spec.destination, spec.messageID, spec.corrID, spec.eventType, spec.priority, spec.attempt, state,
	)
	if observed {
		defer guard.abandon()
	}
	if !spec.injectTrace || !observed {
		injectCtx = nil
	}
	headers, err := spec.encode(injectCtx)
	if err != nil {
		if observed {
			finishObservationFromError(&guard, base, err)
		}
		return observed, fmt.Errorf("%w: %w", errSuccessorCopyUnencodable, err)
	}
	out := driver.OutboundMessage{
		Destination: spec.destination,
		Key:         append([]byte(nil), message.Key...),
		Headers:     headerSlice(headers),
		Body:        append([]byte(nil), message.Body...),
	}
	if err := publishSuccessor(r, runnerSettlementContext(r, ctx), out); err != nil {
		if observed {
			finishObservationFromError(&guard, base, err)
		}
		return observed, err
	}
	if observed {
		finishObservationFromError(&guard, base, nil)
	}
	return observed, nil
}

// deadLetter republishes message to its dead-letter destination without
// applying codec.maxBodyBytes (the broker already accepted this payload).
func deadLetter(r *Runner, ctx context.Context, message driver.InboundMessage, envelope Envelope, reason DeathReason, lastErr error, topic string, state *deliveryState) error {
	headerMaxBytes := 0
	if state != nil {
		headerMaxBytes = state.headerMaxBytes
	}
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
		// Preserve raw headers when the envelope itself failed to decode.
		spec.encode = func(context.Context) (map[string]string, error) {
			var headers map[string]string
			if state != nil && state.headers != nil {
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
			if err := capMalformedDeathHeaders(headers, headerMaxBytes); err != nil {
				return nil, err
			}
			return headers, nil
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
		spec.injectTrace = true
		spec.encode = func(injectCtx context.Context) (map[string]string, error) {
			if injectCtx != nil && r.client != nil && r.client.traceInjector != nil {
				if traceParent, traceState := r.client.injectTrace(injectCtx); traceParent != "" {
					death.TraceParent = traceParent
					death.TraceState = traceState
				}
			}
			return death.EncodeHeaders(headerMaxBytes)
		}
	}

	observed, err := publishObservedSuccessor(r, ctx, message, state, spec)
	if err != nil {
		return err
	}
	if observed {
		observeDeadLetterPublished(r, message, envelope, reason, destination, topic)
	}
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

func capMalformedDeathHeaders(headers map[string]string, maxHeaderBytes int) error {
	limit := CoreMaxHeaderBytes
	if maxHeaderBytes > 0 && maxHeaderBytes < limit {
		limit = maxHeaderBytes
	}
	size := headerBytes(headers)
	if size <= limit {
		return nil
	}
	shrinkDeathErrorTo(headers, &size, limit, deathErrorFloor)
	if size <= limit {
		return nil
	}
	for key := range headers {
		if !knownHeaders[key] {
			deleteHeader(headers, &size, key)
		}
	}
	shrinkDeathErrorTo(headers, &size, limit, 0)
	if size > limit {
		return fmt.Errorf("brokerkit: malformed envelope dead-letter headers exceed cap: %w", ErrEnvelopeTooLarge)
	}
	return nil
}

// observeDeadLetterPublished emits dead letter published on a confirmed
// successor publish. topic is the delivery's resolved successor topic. Callers
// check for nil before building the event.
func observeDeadLetterPublished(r *Runner, message driver.InboundMessage, envelope Envelope, reason DeathReason, destination, topic string) {
	if r == nil || r.client == nil || r.client.observer == nil {
		return
	}
	event := successorPoint(r, ObserverDeadLetterPublished, message, envelope, topic)
	event.Reason = reason
	event.DeadLetterDestination = destination
	r.client.observeRecord(event)
}

// --- Successor publishing ---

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
	return &Event{envelope: eventEnvelope, raw: append([]byte(nil), message.Body...), codec: eventCodec, headers: headers}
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
// so the broker redelivers it instead of risking message loss.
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
		r.mu.Lock()
		cancel := r.cancel
		r.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		return
	}
	if r.client.options.errorHandler == nil {
		lastResortRunnerLogger(r).LogAttrs(ctx, slog.LevelError, "brokerkit successor publish exhausted its republish budget; consumer released",
			slog.String("op", op),
			slog.Any("cause", failed))
	}
}

// resolveDeliveryTopic returns the declared topic family for message's
// destination, falling back to envelope.Type outside declared families.
func resolveDeliveryTopic(r *Runner, envelope Envelope, message driver.InboundMessage) string {
	if family, ok := consumingTopicFamily(r, message.Destination); ok {
		return family
	}
	return topicFor(envelope.Type)
}

// resolveDeliveryPriority returns the declared priority for message's
// destination, falling back to envelope.Priority outside declared destinations.
func resolveDeliveryPriority(r *Runner, envelope Envelope, message driver.InboundMessage) Priority {
	if metadata, ok := consumingDestinationMetadata(r, message.Destination); ok {
		return metadata.priority
	}
	return envelope.Priority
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

// startSuccessorPublish starts one publish pair for a successor handoff. It
// returns the injector context, the guard for its finish, the finish identity
// and whether observation is on. A nil observer starts nothing.
func startSuccessorPublish(r *Runner, ctx context.Context, route PublishRoute, topic, destination, messageID, correlationID, eventType string, priority Priority, attempt int, state *deliveryState) (context.Context, observerFinishGuard, FinishEvent, bool) {
	if r == nil || r.client == nil || r.client.observer == nil {
		return ctx, observerFinishGuard{}, FinishEvent{}, false
	}
	start := StartEvent{
		Kind:          ObserverPublish,
		At:            r.client.options.clock.Now(),
		Topic:         topic,
		EventType:     eventType,
		Priority:      priority,
		Attempt:       attempt,
		Destination:   destination,
		MessageID:     messageID,
		CorrelationID: correlationID,
		Route:         route,
		BatchSize:     1,
	}
	observeCtx := ctx
	if state != nil && state.processCtx != nil {
		observeCtx = state.processCtx
	}
	nextCtx, token := r.client.observeStart(observeCtx, start)
	guard := r.client.newObserverGuard(ObserverPublish, token)
	base := FinishEvent{
		Topic:         topic,
		EventType:     eventType,
		Priority:      priority,
		PriorityKnown: true,
		Attempt:       attempt,
		Destination:   destination,
		MessageID:     messageID,
		CorrelationID: correlationID,
	}
	return nextCtx, guard, base, true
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
	observed, err := publishObservedSuccessor(r, ctx, message, state, successorPublishSpec{
		route:       PublishRouteRetry,
		topic:       topic,
		destination: retryDestination(r, topic, priority, tier),
		messageID:   copyEnvelope.ID,
		corrID:      successorCorrelationID(copyEnvelope),
		eventType:   copyEnvelope.Type,
		priority:    priority,
		attempt:     successorAttempt(envelope),
		injectTrace: true,
		encode: func(injectCtx context.Context) (map[string]string, error) {
			if injectCtx != nil && r.client != nil && r.client.traceInjector != nil {
				if traceParent, traceState := r.client.injectTrace(injectCtx); traceParent != "" {
					copyEnvelope.TraceParent = traceParent
					copyEnvelope.TraceState = traceState
				}
			}
			return copyEnvelope.EncodeHeaders(state.headerMaxBytes)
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
		failSuccessorHandoff(r, runnerSettlementContext(r, ctx), "retry", eventFromDelivery(r, message, envelope, stateHeaders(state)), err)
		return false
	}
	if observed {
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

// consumerTeardown ensures each consumer runs at most one teardown sequence;
// later callers join done and read err (written before close).
type consumerTeardown struct {
	consumer driver.Consumer
	epoch    uint64
	done     chan struct{}
	err      error
}

func consumerTeardownBudget(r *Runner) (clock.Clock, time.Duration) {
	if r.client == nil {
		return nil, 0
	}
	return r.client.options.clock, r.client.config.Lifecycle.CloseTimeout
}

// teardownRunnerConsumer runs body once per consumer without holding r.mu
// (client.mu must never be acquired under r.mu). Late callers join attempt.done.
func teardownRunnerConsumer(r *Runner, ctx context.Context,
	body func(consumer driver.Consumer, epoch uint64) error,
) error {
	r.mu.Lock()
	consumer, epoch := r.consumer, r.consumerEpoch
	if consumer == nil {
		r.mu.Unlock()
		return nil
	}
	if attempt := r.teardown; attempt != nil {
		r.mu.Unlock()
		clk, closeTimeout := consumerTeardownBudget(r)
		if err := runWithClockTimeout(ctx, clk, closeTimeout, "consumer teardown", func(waitCtx context.Context) error {
			select {
			case <-attempt.done:
				return nil
			case <-waitCtx.Done():
				return waitCtx.Err()
			}
		}); err != nil {
			return err
		}
		return attempt.err
	}
	attempt := &consumerTeardown{consumer: consumer, epoch: epoch, done: make(chan struct{})}
	r.teardown = attempt
	r.mu.Unlock()
	err := body(consumer, epoch)
	r.mu.Lock()
	attempt.err = err
	close(attempt.done)
	r.mu.Unlock()
	return err
}

func releaseConsumerWithBudget(r *Runner, ctx context.Context, consumer driver.Consumer, epoch uint64, phase string) error {
	phaseClock, closeTimeout := consumerTeardownBudget(r)
	err := runWithClockTimeout(ctx, phaseClock, closeTimeout, phase, consumer.Release)
	if err != nil && !errors.Is(err, driver.ErrUnsupported) && r.client != nil {
		r.client.keepUnreleasedConsumer(consumer, epoch)
	}
	return err
}

// stopRunnerConsumer calls Stop, falling back to Release on any Stop error so
// outstanding deliveries return to the broker.
func stopRunnerConsumer(r *Runner, ctx context.Context) error {
	return teardownRunnerConsumer(r, ctx, func(consumer driver.Consumer, epoch uint64) error {
		phaseClock, closeTimeout := consumerTeardownBudget(r)
		stopErr := runWithClockTimeout(ctx, phaseClock, closeTimeout, "close", consumer.Stop)
		if stopErr == nil {
			return nil
		}
		releaseCtx := ctx
		if errors.Is(stopErr, driver.ErrDrainTimeout) ||
			errors.Is(stopErr, context.DeadlineExceeded) ||
			errors.Is(stopErr, context.Canceled) {
			releaseCtx = context.WithoutCancel(ctx)
		}
		return errors.Join(stopErr, releaseConsumerWithBudget(r, releaseCtx, consumer, epoch, "close"))
	})
}

// releaseRunnerConsumer releases the consumer directly (no Stop fallback
// because unsettled deliveries may still be held).
func releaseRunnerConsumer(r *Runner, ctx context.Context) error {
	return teardownRunnerConsumer(r, ctx, func(consumer driver.Consumer, epoch uint64) error {
		return releaseConsumerWithBudget(r, ctx, consumer, epoch, "close")
	})
}

// --- Shared utilities ---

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

func inboundHeaders(headers []driver.Header) map[string]string {
	result := make(map[string]string, len(headers))
	for _, header := range headers {
		result[header.Key] = string(header.Value)
	}
	return result
}

func headerSlice(headers map[string]string) []driver.Header {
	if len(headers) == 0 {
		return []driver.Header{}
	}
	total := 0
	for _, value := range headers {
		total += len(value)
	}
	buf := make([]byte, total)
	result := make([]driver.Header, 0, len(headers))
	for key, value := range headers {
		n := copy(buf, value)
		result = append(result, driver.Header{Key: key, Value: buf[:n:n]})
		buf = buf[n:]
	}
	slices.SortFunc(result, func(a, b driver.Header) int {
		return strings.Compare(a.Key, b.Key)
	})
	return result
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

func buildDestinationMetadataMap(effective driver.Capabilities, source string, sub Subscription) map[string]destinationMetadata {
	result := make(map[string]destinationMetadata, len(sub.Topics)*len(sub.Priorities)*(1+sub.Retry.tierCount()))
	forEachDestination(effective, source, sub, func(logical string, priority Priority, tier int, destination string) {
		result[destination] = destinationMetadata{topic: logical, priority: priority, tier: tier}
	})
	return result
}

// forEachDestination walks every main (tier 0) and retry destination for sub.
func forEachDestination(effective driver.Capabilities, source string, sub Subscription, fn func(topic string, priority Priority, tier int, destination string)) {
	for _, topic := range sub.Topics {
		logical := topicFor(topic)
		for _, priority := range sub.Priorities {
			fn(logical, priority, 0, consumeDestination(effective, source, logical, priority, sub.Name))
			for tier := 1; tier <= sub.Retry.tierCount(); tier++ {
				fn(logical, priority, tier, retryDestinationFor(source, logical, priority, tier, sub.Name))
			}
		}
	}
}

// destinationDelays collects the delay each destination in spec declares, keyed
// by the physical destination name its messages carry. A destination with no
// declared delay is left out, which is how the port says it has none.
func destinationDelays(spec driver.TopologySpec) map[string]time.Duration {
	delays := make(map[string]time.Duration, len(spec.Destinations))
	for _, destination := range spec.Destinations {
		if destination.Delay > 0 {
			delays[destination.Name] = destination.Delay
		}
	}
	if len(delays) == 0 {
		return nil
	}
	return delays
}

func subscriptionDestinations(effective driver.Capabilities, source string, sub Subscription) []string {
	set := make(map[string]struct{})
	forEachDestination(effective, source, sub, func(_ string, _ Priority, _ int, destination string) {
		set[destination] = struct{}{}
	})
	result := make([]string, 0, len(set))
	for name := range set {
		result = append(result, name)
	}
	slices.Sort(result)
	return result
}

func destinationScope(source string, sub Subscription) []string {
	env := sourceEnvironment(source)
	set := make(map[string]struct{})
	for _, topic := range sub.Topics {
		logical := topicFor(topic)
		set[fmt.Sprintf("brokerkit.%s.%s.%s.", env, logical, sub.Name)] = struct{}{}
		set[fmt.Sprintf("brokerkit.%s.%s.dlq.%s.", env, logical, sub.Name)] = struct{}{}
	}
	result := make([]string, 0, len(set))
	for scope := range set {
		result = append(result, scope)
	}
	slices.Sort(result)
	return result
}

// --- Topology and destination naming ---

func subscriptionTopologySpecs(effective driver.Capabilities, source string, sub Subscription) driver.TopologySpec {
	result := driver.TopologySpec{Effective: effective, Scope: destinationScope(source, sub)}
	seen := make(map[string]struct{})
	exchanges := make(map[string]struct{})
	add := func(spec driver.DestinationSpec) {
		if _, ok := seen[spec.Name]; ok {
			return
		}
		seen[spec.Name] = struct{}{}
		result.Destinations = append(result.Destinations, spec)
	}
	addExchange := func(spec driver.ExchangeSpec) {
		if _, ok := exchanges[spec.Name]; ok {
			return
		}
		exchanges[spec.Name] = struct{}{}
		result.Exchanges = append(result.Exchanges, spec)
	}
	for _, topic := range sub.Topics {
		logical := topicFor(topic)
		for _, priority := range sub.Priorities {
			entryPoint := publishEntryPoint(source, logical, priority)
			main := consumeDestination(effective, source, logical, priority, sub.Name)
			// The backstop catches messages the BROKER dead-lettered on its own
			// delivery counter, which the core never classified. Only a broker
			// that routes to a dead-letter target on a delivery limit can put a
			// message there, so on any other broker the route, the counter and
			// the queue would all be inert - and the queue would sit empty
			// forever, which reads as a bug to whoever finds it.
			backstop := deadLetterDestinationFor(source, logical, sub.Name) + ".backstop"
			var route *driver.Route
			limit := 0
			if effective.NativeDLQ {
				route = &driver.Route{Key: backstop}
				// Headroom over the core's own ladder: the core dead-letters
				// first, so this firing at all means the two disagree.
				limit = sub.Retry.MaxAttempts + topologyDeliveryLimitHeadroom
			}
			singleActive := sub.Mode == OrderedByKey
			add(driver.DestinationSpec{Name: main, Kind: driver.DestMain, Durable: true, DeadLetter: route, DeliveryLimit: limit, SingleActiveConsumer: singleActive})
			if isFanoutEntryPoint(effective) {
				addExchange(driver.ExchangeSpec{Name: entryPoint, Kind: "fanout", Durable: true})
				result.Bindings = append(result.Bindings, driver.BindingSpec{Source: entryPoint, Destination: main})
			}
			for tier := 1; tier <= sub.Retry.tierCount(); tier++ {
				add(driver.DestinationSpec{Name: retryDestinationFor(source, logical, priority, tier, sub.Name), Kind: driver.DestRetry, Durable: true, Delay: sub.Retry.DelayFor(tier), DeadLetter: route, DeliveryLimit: limit, SingleActiveConsumer: singleActive})
			}
		}
		add(driver.DestinationSpec{Name: deadLetterDestinationFor(source, logical, sub.Name), Kind: driver.DestDLQ, Durable: true})
		if effective.NativeDLQ {
			add(driver.DestinationSpec{Name: deadLetterDestinationFor(source, logical, sub.Name) + ".backstop", Kind: driver.DestBackstopDLQ, Durable: true})
		}
	}
	// Decode failures may not yield an event type, so keep a stable DLQ for
	// malformed messages whose topic cannot be recovered from the envelope.
	add(driver.DestinationSpec{Name: deadLetterDestinationFor(source, "unknown", sub.Name), Kind: driver.DestDLQ, Durable: true})
	slices.SortFunc(result.Destinations, func(a, b driver.DestinationSpec) int { return cmp.Compare(a.Name, b.Name) })
	slices.SortFunc(result.Exchanges, func(a, b driver.ExchangeSpec) int { return cmp.Compare(a.Name, b.Name) })
	slices.SortFunc(result.Bindings, func(a, b driver.BindingSpec) int {
		return cmp.Or(cmp.Compare(a.Source, b.Source), cmp.Compare(a.Destination, b.Destination))
	})
	return result
}

// deadLetterDestination returns the dead-letter destination for a delivery's
// resolved topic. A delivery whose topic is empty, typically one whose event
// type names no family because its envelope could not be decoded, still needs
// a stable destination, so the empty topic becomes "unknown".
func deadLetterDestination(r *Runner, topic string) string {
	if topic == "" {
		topic = "unknown"
	}
	return deadLetterDestinationFor(r.client.source, topic, r.subscription.Name)
}

// retryDestination returns the retry destination for a delivery's resolved
// topic at one tier.
func retryDestination(r *Runner, topic string, priority Priority, tier int) string {
	return retryDestinationFor(r.client.source, topic, priority, tier, r.subscription.Name)
}

func deadLetterDestinationFor(source, topic, subscription string) string {
	return fmt.Sprintf("brokerkit.%s.%s.dlq.%s", sourceEnvironment(source), topic, subscription)
}

func retryDestinationFor(source, topic string, priority Priority, tier int, subscription string) string {
	return fmt.Sprintf("brokerkit.%s.%s.%s.%s.%s.%d", sourceEnvironment(source), topic, subscription, priority, retryDestinationSegment, tier)
}

func consumeDestination(effective driver.Capabilities, source, topic string, priority Priority, subscription string) string {
	if isFanoutEntryPoint(effective) {
		return fmt.Sprintf("brokerkit.%s.%s.%s.%s", sourceEnvironment(source), topic, subscription, priority)
	}
	return publishEntryPoint(source, topic, priority)
}
