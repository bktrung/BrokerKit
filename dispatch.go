package brokerkit

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/sched"
	"github.com/bktrung/brokerkit/internal/wire"
)

type delivery struct {
	message    driver.InboundMessage
	enqueuedAt time.Time // stamped when leaving fetch channel for deadline promotion
	lane       string    // scheduler lane, resolved when leaving the fetch channel
	key        string    // ordering key; settling hands message.Key back to the driver
}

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
	// Unordered deliveries wait only in bounded lanes. Ordered ones also wait behind
	// their key, outside any lane, so their total needs a bound of its own.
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
		// being queued behind earlier picks. While a copy waits to be published
		// nothing new starts. The worker that holds it ends the hold before it
		// reports to finished, which wakes this loop.
		for running < concurrency && r.holds.waiting() == nil {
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

// fetchRunner reads the consumer and closes dispatch on exit, a panic included, so
// the pipeline always terminates: it reads the channel until it is closed.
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
		observeDelivery(r, ObserverDeliveryReceived, message)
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

func observeDelivery(r *Runner, kind ObserverKind, message driver.InboundMessage) {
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
		Kind:             kind,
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
