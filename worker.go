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
	maxConsumerRepairs            = 2
)

// --- Types and settlement contracts ---

type delivery struct {
	message    driver.InboundMessage
	enqueuedAt time.Time // stamped when leaving fetch channel for deadline promotion
	lane       string    // scheduler lane, resolved when leaving the fetch channel
	key        string    // ordering key; settling hands message.Key back to the driver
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
	kind runnerEventKind
	err  error
}

type runnerEventKind uint8

const (
	runnerEventConsumerError runnerEventKind = iota
	runnerEventConsumerReport
	runnerEventAbandon
	runnerEventDrain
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
	runner         *Runner
	events         chan runnerEvent
	leftoverLimit  <-chan struct{}
	leftoverErr    error
	consumerReport error
	failureCause   error
	abandoned      bool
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
// until it returns, so the owner never waits on the broker itself.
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

// --- Dispatch and scheduling ---

// runDispatchPipeline chooses work from the scheduler and hands it to the
// workers. prefetch is the consumer's total in-flight budget for this
// generation, the value the driver was given, and it bounds the ordered
// pipeline.
func runDispatchPipeline(r *Runner, ctx context.Context, deliveries <-chan delivery, prefetch int) error {
	scheduler, err := newRunnerScheduler(r)
	if err != nil {
		return err
	}
	// Both channels hold one slot per worker and running never exceeds the
	// worker count, so neither the loop nor a worker blocks on them, even when
	// the loop returns early.
	concurrency := r.subscription.Concurrency
	work, finished := make(chan *delivery, concurrency), make(chan *delivery, concurrency)
	var workers sync.WaitGroup
	defer workers.Wait()
	defer close(work)
	for range concurrency {
		workers.Go(func() {
			for item := range work {
				processDelivery(r, ctx, *item)
				finished <- item
			}
		})
	}

	var ordered *orderedDispatch
	place := func(item *delivery) (bool, error) { return enqueueLane(r, scheduler, item) }
	if r.subscription.Mode == OrderedByKey {
		ordered = &orderedDispatch{queues: make(map[string][]*delivery)}
		place = func(item *delivery) (bool, error) { return ordered.admit(r, scheduler, item) }
	}
	maxPipeline := max(prefetch, concurrency)

	var limiter *promotionLimiter
	if r.observed() {
		limiter = newPromotionLimiter(r)
	}

	var pending *delivery
	running, open := 0, true
	for {
		// Choose only what the workers can start now. The scheduler is asked for
		// an item once a worker is free, so its answer stays current instead of
		// being queued behind earlier picks.
		for running < concurrency {
			item, prom, ok := scheduler.Next()
			if !ok {
				break
			}
			if limiter != nil && prom.LaneID != "" {
				if event, record := limiter.promotionEvent(prom, item.EnqueuedAt, r.client.options.clock.Now()); record {
					r.client.observeRecord(event)
				}
			}
			running++
			work <- item.Value.(*delivery)
			if ordered != nil {
				// Offer the vacated lane slot to a waiting key before reading
				// more deliveries.
				if err := ordered.promote(r, scheduler); err != nil {
					return err
				}
			}
		}
		// A delivery whose lane is full stays here, and is retried after the
		// dispatches above have made room. It is the only reachable
		// ErrLaneFull: the fallback lane can take deliveries several
		// destinations overflow into.
		if pending != nil {
			queued, err := place(pending)
			if err != nil {
				return err
			}
			if queued {
				// The dispatch pass above ran before this lane took the item, so
				// a free worker has not been offered it yet. Parking here would
				// wait for a completion that cannot arrive.
				pending = nil
				continue
			}
		}
		waiting := 0
		if ordered != nil {
			waiting = ordered.waiting
		}
		if !open && pending == nil && waiting == 0 && scheduler.Pending() == 0 {
			return nil
		}
		// Read more deliveries only while the channel is open and nothing is
		// held back: a held delivery must reach its lane before later ones,
		// and reading past it could wedge a full lane behind its own refill.
		var incoming <-chan delivery
		if open && pending == nil && (ordered == nil || running+scheduler.Pending()+waiting < maxPipeline) {
			incoming = deliveries
		}
		select {
		case item := <-finished:
			running--
			if ordered != nil {
				if err := ordered.finish(r, scheduler, item.key); err != nil {
					return err
				}
			}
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
			item.lane = deliveryLane(r, item.message)
			pending = &item
		}
	}
}

// enqueueLane puts item on its lane, or on the fallback lane when the scheduler
// does not know that lane. It reports false when the lane is full.
func enqueueLane(r *Runner, scheduler *sched.Scheduler, item *delivery) (bool, error) {
	entry := sched.Item{Value: item, EnqueuedAt: item.enqueuedAt}
	err := scheduler.Enqueue(item.lane, entry)
	if err != nil && !errors.Is(err, sched.ErrLaneFull) {
		lastResortRunnerLogger(r).Warn("brokerkit unknown delivery lane; routing to fallback lane",
			"subscription", r.subscription.Name,
			"lane", item.lane,
		)
		item.lane = fallbackDeliveryLane(r)
		err = scheduler.Enqueue(item.lane, entry)
	}
	if errors.Is(err, sched.ErrLaneFull) {
		return false, nil
	}
	return err == nil, err
}

// runnerLane is one consume destination and the scheduler lane that serves it.
type runnerLane struct {
	id          string
	group       string
	destination string
	weight      int
	budget      time.Duration
	capacity    int
	topic       string
	priority    Priority
	tier        int // 0 for the main destination
}

// consumePlan is everything a consumer open derives from the connection it
// opens on. It is immutable once published, so the scheduler, observers and
// settlement read back what this consumer was built from even after the
// client's capabilities move.
type consumePlan struct {
	lanes          []runnerLane // sorted by id
	byDestination  map[string]runnerLane
	headerMaxBytes int
}

// currentPlan returns the plan of the last consumer opened, or one derived from
// the live connection when none has.
func (r *Runner) currentPlan() *consumePlan {
	if plan := r.plan.Load(); plan != nil {
		return plan
	}
	r.client.mu.Lock()
	effective, source := r.client.effective, r.client.source
	r.client.mu.Unlock()
	return newConsumePlan(r, effective, source)
}

func newConsumePlan(r *Runner, effective driver.Capabilities, source string) *consumePlan {
	sub := r.subscription
	sizing := subscriptionLaneSizing(SubscriptionConfig{
		Topics: sub.Topics, Priorities: sub.Priorities,
		Concurrency: sub.Concurrency, Fairness: sub.Fairness, Retry: sub.Retry,
	})
	plan := &consumePlan{
		byDestination:  make(map[string]runnerLane),
		headerMaxBytes: effectiveHeaderLimit(r.client.config.Codec.MaxHeaderBytes, effective.MaxHeaderBytes),
	}
	forEachDestination(effective, source, sub, func(topic string, priority Priority, tier int, destination string) {
		id := schedulerLaneID(topic, priority, tier)
		lane := runnerLane{
			id: id, group: id, destination: destination,
			weight: sizing.mainWeight(priority), budget: sub.Fairness.Budgets[priority],
			topic: topic, priority: priority, tier: tier,
		}
		if tier > 0 {
			lane.group = schedulerRetryGroupID(topic, priority)
			lane.weight = sizing.retryWeight(priority)
			if lane.budget > math.MaxInt64/retryBudgetMultiplier {
				lane.budget = math.MaxInt64
			} else {
				lane.budget *= retryBudgetMultiplier
			}
		}
		lane.capacity = sizing.capacity(lane.weight)
		plan.lanes = append(plan.lanes, lane)
		plan.byDestination[destination] = lane
	})
	slices.SortFunc(plan.lanes, func(a, b runnerLane) int { return cmp.Compare(a.id, b.id) })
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
	lanes := r.currentPlan().lanes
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

func deliveryLane(r *Runner, message driver.InboundMessage) string {
	if lane, known := r.currentPlan().byDestination[message.Destination]; known {
		return lane.id
	}
	if envelope, err := DecodeHeaders(inboundHeaders(message.Headers)); err == nil {
		return schedulerLaneID(topicFor(envelope.Type), envelope.Priority, 0)
	}
	return fallbackDeliveryLane(r)
}

func fallbackDeliveryLane(r *Runner) string {
	if len(r.subscription.Topics) > 0 && len(r.subscription.Priorities) > 0 {
		return schedulerLaneID(topicFor(r.subscription.Topics[0]), r.subscription.Priorities[0], 0)
	}
	return ""
}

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
	policy := r.client.config.Topology.Policy
	if conn == nil {
		return nil, 0, errors.New("brokerkit: client is not connected")
	}
	// The plan is built from the effective and source read with conn, so a swap
	// during EnsureTopology cannot rename the destinations this open declares
	// and caps.
	//
	// Each destination's cap is its lane's capacity, so a lane can never hold
	// more than the driver lets that destination have outstanding. Reading the
	// shared delivery channel into lanes then cannot jam behind one full lane
	// while another lane's work waits in the channel.
	plan := newConsumePlan(r, effective, source)
	perDestination := make(map[string]int, len(plan.lanes))
	for _, lane := range plan.lanes {
		perDestination[lane.destination] = lane.capacity
	}
	r.plan.Store(plan)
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
		Destinations:   slices.Sorted(maps.Keys(perDestination)),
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
			// A fatal report that raced the cancellation still fails the
			// subscription; anything else ended with the generation.
			select {
			case err := <-consumer.Errors():
				if kind, classified := driver.Classify(err); classified && isFatalConsumerKind(kind) {
					recordFatalConsumerError(r, err)
					runnerNotifyError(r, context.WithoutCancel(ctx), nil, err)
				}
			default:
			}
			return nil
		case err, ok := <-consumer.Errors():
			if !ok {
				return nil
			}
			if err != nil && handleConsumerError(r, ctx, err) {
				r.cancelGeneration()
				return nil
			}
		}
	}
}

// handleConsumerError records one consumer report and tells whether it ends the
// generation.
func handleConsumerError(r *Runner, ctx context.Context, err error) (ends bool) {
	// Classify before logging: a notification is routine lifecycle traffic, not
	// a failure, and must not reach the error stream. A Kafka group join reports
	// every partition assignment this way, and a driver's consumer-cancel
	// notification fires once per timeout interval for a slow handler.
	kind, classified := driver.Classify(err)
	level, message := slog.LevelError, "brokerkit consumer error"
	switch {
	case kind == driver.KindNotification:
		level, message = slog.LevelInfo, "brokerkit consumer notification"
	case !classified || kind == driver.KindTransient:
		r.report(runnerEvent{kind: runnerEventConsumerError, err: err})
		ends = true
	case isFatalConsumerKind(kind):
		recordFatalConsumerError(r, err)
		ends = true
	default:
		// A too-large error is reported without ending the generation, so a
		// later fatal error must still be read.
		r.report(runnerEvent{kind: runnerEventConsumerReport, err: err})
	}
	if r.client.options.errorHandler == nil {
		lastResortRunnerLogger(r).Log(ctx, level, message, "subscription", r.subscription.Name, "error", err)
	}
	// The error being reported may also end the generation, so the handler's
	// own time budget must not hang on the generation's context.
	runnerNotifyError(r, context.WithoutCancel(ctx), nil, err)
	return ends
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
				r.cancelGeneration()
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

func enqueueDelivery(r *Runner, ctx context.Context, dispatch chan<- delivery, message driver.InboundMessage) bool {
	r.inflight.Add()
	item := delivery{message: message}
	if r.observed() {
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
		lane := r.currentPlan().byDestination[message.Destination]
		r.client.observeRecord(PointEvent{
			Kind:             ObserverDeliveryReceived,
			At:               r.client.options.clock.Now(),
			Topic:            lane.topic,
			Subscription:     r.subscription.Name,
			ConsumerGroup:    r.subscription.Name,
			Priority:         lane.priority,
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
		r.inflight.Done()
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
		r.inflight.Done()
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
	r.mu.Unlock()
	if base == nil {
		base = parent
	}
	if !draining && parent.Err() != nil {
		return handlerResult{stuck: true}
	}
	// Admit before starting ObserverProcess so a latched leftover threshold
	// never emits a phantom Start+Abandoned pair.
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

// handlerCall is one handler invocation the pool worker is waiting on.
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

func reportPoisonDrop(r *Runner, ctx context.Context, message driver.InboundMessage, report poisonDropReport) {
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
		// Preserve raw headers when the envelope itself failed to decode.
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
		r.cancelGeneration()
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
	if lane, ok := r.currentPlan().byDestination[message.Destination]; ok {
		return lane.topic
	}
	return topicFor(envelope.Type)
}

// resolveDeliveryPriority returns the declared priority for message's
// destination, falling back to envelope.Priority outside declared destinations.
func resolveDeliveryPriority(r *Runner, envelope Envelope, message driver.InboundMessage) Priority {
	if lane, ok := r.currentPlan().byDestination[message.Destination]; ok {
		return lane.priority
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
