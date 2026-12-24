package brokerkit

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/dispatch"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

// Subscription declares one consumer group, its topics and delivery policy,
// handlers, and lifecycle callbacks. Client.Subscribe validates it and returns
// a Runner that has not started consuming.
type Subscription struct {
	Name        string
	Topics      []string
	Mode        Mode
	Concurrency int
	// Prefetch caps total SDK-admitted unsettled deliveries. Zero leaves
	// configuration overrides in effect, then uses a positive broker fallback
	// or automatic sizing from the resolved lane capacities.
	// Broker/client transport buffering is separate from this admission cap.
	Prefetch   int
	Priorities []Priority
	Fairness   FairnessConfig
	Retry      RetryConfig
	// HandlerTimeout bounds the handler context; zero uses the resolved default.
	// A handler still running at four times this timeout counts as leftover
	// until it returns. Terminal callbacks share this runner-lifetime count.
	// Reaching the resolved Concurrency latches failure: no new handler or
	// terminal callback is admitted, Run returns a fatal classified error, and
	// Health reports the subscription as failed. Already-admitted work can
	// exceed this threshold. Returning leftovers do not clear the failure.
	// A runner that is already draining or has stopped counts nothing, so a
	// subscription that only abandons handlers on the way out still stops
	// cleanly. Drain and Close never wait for leftover user code.
	HandlerTimeout  time.Duration
	UnmatchedPolicy UnmatchedPolicy
	// OnDeadLetter runs asynchronously after the dead-letter publish is
	// confirmed, even if acknowledging the original delivery later fails.
	// Its context has a one-second deadline and inherits parent cancellation.
	// A callback still running when that deadline passes counts toward the
	// shared HandlerTimeout leftover threshold until it returns, except on a
	// runner that is already draining or has stopped. A parent cancellation
	// alone does not count it: it counts only if it is still running when its
	// own one-second deadline passes. After failure is latched no new callback
	// is admitted; Drain and Close never wait for it.
	OnDeadLetter func(context.Context, DeadLettered)
	// OnDiscarded runs asynchronously after the attempts to acknowledge a
	// discarded delivery. When none of them succeeded, the acknowledgement is
	// not confirmed, and the same message can be delivered and reported again.
	// Its context has a one-second deadline and inherits
	// parent cancellation. A callback still running when that deadline passes
	// counts toward the shared HandlerTimeout leftover threshold until it
	// returns, except on a runner that is already draining or has stopped. A
	// parent cancellation alone does not count it: it counts only if it is
	// still running when its own one-second deadline passes. Already-admitted
	// callbacks can exceed that threshold; after failure is latched no new
	// callback is admitted. Drain and Close never wait for it.
	OnDiscarded func(context.Context, Discarded)
	Handlers    map[string]Handler
}

// DeadLettered carries the message data passed to OnDeadLetter after its
// dead-letter copy is confirmed.
type DeadLettered struct {
	Envelope Envelope
	// Body is an independent copy of the message payload, safe to read after
	// this callback returns and after settlement completes.
	Body        []byte
	Reason      DeathReason
	Attempt     int
	LastErr     error
	Destination string
}

// Discarded carries the message data passed to OnDiscarded when a message is
// acknowledged without applying its effect or retaining a copy. The callback
// is scheduled once per delivery, after the attempts to acknowledge it, even if
// none of them was confirmed: the message can then be delivered and reported
// again. A delivery that moved to another consumer is not reported here, because
// its new owner reports it.
type Discarded struct {
	Envelope Envelope
	// Body is an independent copy of the message payload, safe to read after
	// this callback returns and after settlement completes.
	Body   []byte
	Reason DiscardReason
	Err    error
}

// DiscardReason identifies why an event without a retained copy was
// acknowledged. Its zero value means no reason was recorded.
type DiscardReason string

const (
	// DiscardUnmatched means no handler matched the event type.
	DiscardUnmatched DiscardReason = "unmatched"
	// DiscardDropped means a handler explicitly dropped the event.
	DiscardDropped DiscardReason = "dropped"
)

const retryDestinationSegment = "retry"

// maxOrderedBufferEntries bounds concurrency x prefetch in ordered mode.
const maxOrderedBufferEntries = 1 << 21

// Runner executes the validated Subscription returned by Client.Subscribe.
// Call Run once to start delivery and Drain to stop it gracefully. Its zero
// value is not usable.
type Runner struct {
	client       *Client
	subscription Subscription
	mu           sync.Mutex
	consumer     driver.Consumer
	// consumerEpoch is the connection incarnation the stored consumer was
	// opened on; a failed Release keeps the consumer against that epoch.
	consumerEpoch uint64
	// teardown is the single teardown claimed for the stored consumer; cleared
	// when a new consumer is admitted. Guarded by mu.
	teardown *consumerTeardown
	// asyncGroup owns handler and terminal-callback goroutines. finishRunner
	// cancels their contexts without waiting so shutdown stays bounded.
	asyncGroup sync.WaitGroup
	// Leftover accounting belongs to the runner, not a consumer generation: a
	// rebuilt consumer does not end its predecessor's user goroutines.
	leftoverCount         int
	leftoverFailed        bool
	leftoverLimit         chan struct{}
	errorSlots            chan struct{}
	handlerCtx            context.Context
	handlerCancel         context.CancelFunc
	handlerShutdownCtx    context.Context
	handlerShutdownCancel context.CancelFunc
	settleCtx             context.Context
	settleCancel          context.CancelFunc
	cancel                context.CancelFunc
	done                  chan struct{}
	events                chan runnerEvent
	started               bool
	draining              bool
	drainStarted          chan struct{}
	finished              bool
	runErr                error
	// recordedFailure is guarded by client.mu; a runner records at most once.
	recordedFailure bool
	inflight        dispatch.Registry
	holds           successorHolds
	// handled records that this generation settled at least one handled delivery.
	handled   atomic.Bool
	plan      atomic.Pointer[consumePlan]
	lifecycle *lifecycle.Machine
}

const terminalNotificationTimeout = time.Second

// userInvocation is guarded by Runner.mu, including after its user code returns.
type userInvocation struct {
	returned bool
	leftover bool
}

// admitUserInvocation checks the leftover latch and registers work on
// asyncGroup under r.mu, so admission and the latch have one order. Returns nil
// once the threshold has latched; work admitted before that still runs.
func (r *Runner) admitUserInvocation() *userInvocation {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.leftoverFailed {
		return nil
	}
	r.asyncGroup.Add(1)
	return new(userInvocation)
}

func (r *Runner) launchUserInvocation(inv *userInvocation, run func(*userInvocation)) {
	go func() {
		defer r.asyncGroup.Done()
		defer r.completeUserInvocation(inv)
		run(inv)
	}()
}

// markUserLeftover records user code that outlived its timeout budget, at most
// once per invocation, and latches failure when the count reaches Concurrency.
func (r *Runner) markUserLeftover(inv *userInvocation) {
	r.mu.Lock()
	defer r.mu.Unlock()
	// A timeout watcher can fire just as the user code returns. If the completion
	// takes r.mu first, returned stops a stale count here. If this call takes it
	// first, the completion gives the count back.
	if inv.returned || inv.leftover {
		return
	}
	// Do not fail a runner that is already stopping/draining: Drain and Close
	// abandon in-flight work on their own budget and must exit cleanly. Drain sets
	// draining under r.mu before it cancels anything, so a leftover the drain
	// itself causes is never counted.
	if r.runnerStoppingLocked() {
		return
	}
	inv.leftover = true
	r.leftoverCount++
	limit := max(r.subscription.Concurrency, 1)
	if r.leftoverCount >= limit && !r.leftoverFailed {
		r.leftoverFailed = true
		if r.leftoverLimit == nil {
			r.leftoverLimit = make(chan struct{})
		}
		close(r.leftoverLimit)
	}
}

// runnerStoppingLocked reports that the runner is ending and will not consume
// further messages. Each check covers a stop the others miss: Drain sets draining
// first, a run that ends on its own only moves the lifecycle, and the handler
// contexts are the only sign that Run's context was canceled. A generation that
// ends while the runner still expects to consume is excluded, because its
// leftovers are what the threshold exists to count. Caller holds r.mu.
func (r *Runner) runnerStoppingLocked() bool {
	if r.draining {
		return true
	}
	if r.lifecycle != nil {
		switch r.lifecycle.State() {
		case lifecycle.Draining, lifecycle.Failed, lifecycle.Closed, lifecycle.Aborted:
			return true
		}
	}
	if r.handlerCtx != nil && r.handlerCtx.Err() != nil {
		return true
	}
	return r.handlerShutdownCtx != nil && r.handlerShutdownCtx.Err() != nil
}

// completeUserInvocation is idempotent and releases a leftover slot once.
// Returning after the threshold latches never reopens admission.
func (r *Runner) completeUserInvocation(inv *userInvocation) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if inv.returned {
		return
	}
	inv.returned = true
	if inv.leftover {
		r.leftoverCount--
	}
}

// terminalCallbackContext advertises the injected-clock deadline without
// installing a real-time context timer. The existing callback watcher expires it.
type terminalCallbackContext struct {
	context.Context
	deadline time.Time
}

func (ctx terminalCallbackContext) Deadline() (time.Time, bool) {
	return ctx.deadline, true
}

func (ctx terminalCallbackContext) Err() error {
	if errors.Is(context.Cause(ctx.Context), context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return ctx.Context.Err()
}

// newErrorHandlerSlots is a semaphore rather than a WaitGroup with a counter:
// a non-blocking send is the whole try-acquire, and nobody ever waits on it.
func newErrorHandlerSlots(concurrency int) chan struct{} {
	return make(chan struct{}, max(concurrency, 1))
}

func runnerNotifyDeadLetter(r *Runner, parent context.Context, payload DeadLettered) {
	if r == nil || r.subscription.OnDeadLetter == nil {
		return
	}
	runnerNotify(r, parent, func(ctx context.Context) { r.subscription.OnDeadLetter(ctx, payload) }, "dead-letter")
}

func runnerNotifyDiscarded(r *Runner, parent context.Context, payload Discarded) {
	if r == nil || r.subscription.OnDiscarded == nil {
		return
	}
	runnerNotify(r, parent, func(ctx context.Context) { r.subscription.OnDiscarded(ctx, payload) }, "discarded")
}

// runnerNotifyError delivers an async error to WithErrorHandler without blocking:
// it is called on the settlement path, where a slow handler would stall a
// delivery. With every slot taken the notification is logged and dropped. The
// handler's deadline is advisory, since a goroutine that ignores its context
// cannot be stopped. event is nil for an error that belongs to no message.
func runnerNotifyError(r *Runner, parent context.Context, event *Event, cause error) {
	if r == nil || r.client == nil || r.client.options.errorHandler == nil || cause == nil || parent == nil {
		return
	}
	handler := r.client.options.errorHandler
	r.mu.Lock()
	slots := r.errorSlots
	if slots == nil {
		slots = newErrorHandlerSlots(r.subscription.Concurrency)
		r.errorSlots = slots
	}
	r.mu.Unlock()
	logger := lastResortRunnerLogger(r)
	select {
	case slots <- struct{}{}:
	default:
		logger.LogAttrs(parent, slog.LevelError, "brokerkit error handler notification dropped",
			slog.String("subscription", r.subscription.Name),
			slog.Any("cause", cause))
		return
	}
	go func() {
		// Deferred first so it runs last: the slot frees after the recover
		// below, whether the handler returned or panicked.
		defer func() { <-slots }()
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.LogAttrs(parent, slog.LevelWarn, "brokerkit error handler panicked",
					slog.Any("panic", recovered))
			}
		}()
		ctx, cancel := context.WithTimeout(parent, terminalNotificationTimeout)
		defer cancel()
		handler(ctx, event, cause)
	}()
}

func runnerNotify(r *Runner, parent context.Context, callback func(context.Context), kind string) {
	if parent == nil {
		return
	}
	inv := r.admitUserInvocation()
	if inv == nil {
		return
	}
	logger := lastResortRunnerLogger(r)
	var clk clock.Clock = clock.Real{}
	if r.client != nil && r.client.options.clock != nil {
		clk = r.client.options.clock
	}
	deadline := clk.Now().Add(terminalNotificationTimeout)
	if parentDeadline, ok := parent.Deadline(); ok && parentDeadline.Before(deadline) {
		deadline = parentDeadline
	}
	base, cancel := context.WithCancelCause(parent)
	ctx := terminalCallbackContext{Context: base, deadline: deadline}
	timer := clk.Timer(max(deadline.Sub(clk.Now()), 0))
	done := make(chan struct{})
	r.launchUserInvocation(inv, func(inv *userInvocation) {
		defer close(done)
		// Publish completion accounting before done: otherwise the watcher
		// could observe expiry after callback return but before the wrapper's
		// defer and incorrectly count a callback that has already finished.
		defer r.completeUserInvocation(inv)
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.LogAttrs(parent, slog.LevelWarn, "brokerkit terminal notification panicked",
					slog.String("kind", kind),
					slog.Any("panic", recovered))
			}
		}()
		// terminalCallbackContext carries the runner clock's deadline, and the
		// watcher below is its only expiry, so a fake clock drives it.
		callback(ctx) //nolint:contextcheck // the callback context is deliberate, not derived here.
	})
	r.asyncGroup.Go(func() {
		defer timer.Stop()
		defer cancel(context.Canceled)
		select {
		case <-done:
			return
		case <-timer.C:
			cancel(context.DeadlineExceeded)
		case <-ctx.Done():
			// The parent ended, so the callback's context is cancelled, but the
			// count waits for the callback's own deadline. It is the asymmetry
			// handlers already have: a handler is counted only once it outlives
			// its own phase timer, never for a parent cancellation. Keep
			// waiting for the callback to return or for that deadline to pass.
			select {
			case <-done:
				return
			case <-timer.C:
				cancel(context.DeadlineExceeded)
			}
		}
		r.markUserLeftover(inv)
		logger.LogAttrs(parent, slog.LevelWarn, "brokerkit terminal notification timed out",
			slog.String("kind", kind),
			slog.Duration("timeout", terminalNotificationTimeout))
	})
}

// Subscribe validates and registers sub, then returns a Runner that has not
// started consuming. Loaded configuration and environment values are applied
// before non-zero fields in sub override them.
func (c *Client) Subscribe(ctx context.Context, sub Subscription) (*Runner, error) {
	if c == nil {
		return nil, errors.New("brokerkit: client is not connected")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if err := c.admit(workSubscribe, 0); err != nil {
		c.mu.Unlock()
		return nil, err
	}
	c.mu.Unlock()

	resolved, err := resolveSubscription(c, sub)
	if err != nil {
		return nil, err
	}
	if err := validateSubscription(c.config, c.driverName, sub.Name, resolved); err != nil {
		return nil, err
	}
	c.mu.Lock()
	effectiveCapabilities := c.effective
	c.mu.Unlock()
	if err := requireMode(sub.Name, resolved.Mode, effectiveCapabilities); err != nil {
		return nil, err
	}
	effective := sub
	effective.Topics = append([]string(nil), resolved.Topics...)
	effective.Mode = resolved.Mode
	effective.Concurrency = resolved.Concurrency
	effective.Prefetch = resolved.Prefetch
	effective.Priorities = append([]Priority(nil), resolved.Priorities...)
	effective.Fairness = cloneFairness(resolved.Fairness)
	effective.Retry = cloneRetry(resolved.Retry)
	effective.HandlerTimeout = resolved.HandlerTimeout
	effective.UnmatchedPolicy = resolved.UnmatchedPolicy
	effective.Handlers = wrapHandlers(c.options.middleware, sub.Handlers)
	runner := &Runner{client: c, subscription: effective}
	c.mu.Lock()
	if err := c.admit(workSubscribe, 0); err != nil {
		c.mu.Unlock()
		return nil, err
	}
	c.runners[runner] = struct{}{}
	c.mu.Unlock()
	return runner, nil
}

func wrapHandlers(middleware []Middleware, handlers map[string]Handler) map[string]Handler {
	if handlers == nil {
		return nil
	}
	wrapped := make(map[string]Handler, len(handlers))
	for pattern, handler := range handlers {
		wrapped[pattern] = buildHandlerChain(middleware, handler)
	}
	return wrapped
}

func resolveSubscription(c *Client, sub Subscription) (SubscriptionConfig, error) {
	resolved := defaultSubscription()
	if loaded, ok := c.config.Subscriptions[sub.Name]; ok {
		overlaySubscription(&resolved, loaded)
	}
	if err := applySubscriptionEnvironment(sub.Name, &resolved); err != nil {
		return SubscriptionConfig{}, err
	}
	overlaySubscription(&resolved, SubscriptionConfig{
		Topics: sub.Topics, Mode: sub.Mode, Concurrency: sub.Concurrency,
		Prefetch: sub.Prefetch, Priorities: sub.Priorities, Fairness: sub.Fairness,
		Retry: sub.Retry, HandlerTimeout: sub.HandlerTimeout, UnmatchedPolicy: sub.UnmatchedPolicy,
	})
	resolved.Prefetch = cmp.Or(resolved.Prefetch, c.config.Broker.DefaultPrefetch)
	return resolved, nil
}

func overlaySubscription(dst *SubscriptionConfig, src SubscriptionConfig) {
	p := src.presence
	if p["topics"] || len(src.Topics) > 0 {
		dst.Topics = append([]string(nil), src.Topics...)
	}
	if p["mode"] || src.Mode != Unordered {
		dst.Mode = src.Mode
	}
	if p["concurrency"] || src.Concurrency != 0 {
		dst.Concurrency = src.Concurrency
	}
	if p["prefetch"] || src.Prefetch != 0 {
		dst.Prefetch = src.Prefetch
	}
	if p["priorities"] || len(src.Priorities) > 0 {
		dst.Priorities = append([]Priority(nil), src.Priorities...)
	}
	// A YAML-named fairness or retry block is decoded over defaults, so presence
	// replaces wholesale to preserve explicit zeros; Go structs merge partial fields.
	if p["fairness"] {
		dst.Fairness = cloneFairness(src.Fairness)
	} else if !fairnessZero(src.Fairness) {
		dst.Fairness = mergeFairness(dst.Fairness, src.Fairness)
	}
	if p["retry"] {
		dst.Retry = cloneRetry(src.Retry)
	} else if !retryZero(src.Retry) {
		dst.Retry = mergeRetry(dst.Retry, src.Retry)
	}
	if p["handlerTimeout"] || src.HandlerTimeout != 0 {
		dst.HandlerTimeout = src.HandlerTimeout
	}
	if p["unmatchedPolicy"] || src.UnmatchedPolicy != Ignore {
		dst.UnmatchedPolicy = src.UnmatchedPolicy
	}
}

// validateSubscription checks one subscription's settings. Config loading and
// Subscribe both call it, so a subscription that loads is one that subscribes.
func validateSubscription(cfg Config, driverName, name string, sub SubscriptionConfig) error {
	if name == "" {
		return errors.New("brokerkit: subscription name must not be empty")
	}
	if !isNameSegment(name) {
		return fmt.Errorf("brokerkit: subscription name %q must contain only letters, digits, '-' and '_'", name)
	}
	if len(sub.Topics) == 0 {
		return fmt.Errorf("brokerkit: subscriptions.%s.topics must not be empty", name)
	}
	topics := make(map[string]string, len(sub.Topics))
	for _, topic := range sub.Topics {
		if strings.TrimSpace(topic) == "" {
			return fmt.Errorf("brokerkit: subscriptions.%s.topics must not contain an empty topic", name)
		}
		// Two entries naming one topic would share its lanes while the
		// prefetch floor below counted them twice.
		if first, ok := topics[topicFor(topic)]; ok {
			return fmt.Errorf("brokerkit: subscriptions.%s.topics %q and %q name the same topic", name, first, topic)
		}
		topics[topicFor(topic)] = topic
	}
	if sub.Concurrency < 1 || sub.Concurrency > 1024 {
		return fmt.Errorf("brokerkit: subscriptions.%s.concurrency must be between 1 and 1024", name)
	}
	if err := validateSubscriptionModeAndPolicy(name, sub.Mode, sub.UnmatchedPolicy); err != nil {
		return err
	}
	if err := validatePriorityList("subscriptions."+name+".priorities", sub.Priorities); err != nil {
		return err
	}
	if err := validateRetryConfig("subscriptions."+name+".retry", sub.Retry); err != nil {
		return err
	}
	if err := validatePrefetch(name, sub.Prefetch); err != nil {
		return err
	}
	if sub.HandlerTimeout <= 0 {
		return fmt.Errorf("brokerkit: subscriptions.%s.handlerTimeout must be positive", name)
	}
	if cfg.Lifecycle.DrainTimeout <= sub.HandlerTimeout {
		return fmt.Errorf("brokerkit: lifecycle.drainTimeout must exceed subscriptions.%s.handlerTimeout", name)
	}
	for priority, weight := range sub.Fairness.Weights {
		if !priority.Valid() || weight < 1 || weight > maxFairnessWeight {
			return fmt.Errorf("brokerkit: subscriptions.%s.fairness.weights.%s must be between 1 and %d", name, priority, maxFairnessWeight)
		}
	}
	for priority, budget := range sub.Fairness.Budgets {
		if !priority.Valid() || budget < 0 {
			return fmt.Errorf("brokerkit: subscriptions.%s.fairness.budgets.%s must not be negative", name, priority)
		}
	}
	// Zero leaves the default in place; a negative value is a typo the lane
	// plan would otherwise replace with the default without a word.
	if sub.Fairness.RetryWeightDivisor < 0 {
		return fmt.Errorf("brokerkit: subscriptions.%s.fairness.retryWeightDivisor must not be negative", name)
	}
	if sub.Fairness.PrefetchFactor < 0 {
		return fmt.Errorf("brokerkit: subscriptions.%s.fairness.prefetchFactor must not be negative", name)
	}
	prefetch := sub.Prefetch
	if prefetch == 0 {
		prefetch = automaticSubscriptionPrefetch(sub)
		if err := validatePrefetch(name, prefetch); err != nil {
			return err
		}
	}
	if sub.Mode == OrderedByKey && sub.Concurrency > maxOrderedBufferEntries/prefetch {
		return fmt.Errorf("brokerkit: subscriptions.%s: ordered mode needs concurrency x prefetch at most %d, got %d x %d", name, maxOrderedBufferEntries, sub.Concurrency, prefetch)
	}
	if driverName == "rabbitmq" {
		consumerTimeout, err := durationOption(cfg.Broker.DriverOptions, "rabbitmq.consumerTimeout", 90*time.Second)
		if err != nil {
			return err
		}
		if sub.HandlerTimeout > consumerTimeout/3 {
			return fmt.Errorf("brokerkit: broker.rabbitmq.consumerTimeout must be at least subscriptions.%s.handlerTimeout x 3", name)
		}
	}
	return nil
}

func validateSubscriptionModeAndPolicy(name string, mode Mode, policy UnmatchedPolicy) error {
	if mode < Unordered || mode > OrderedByPartition {
		return fmt.Errorf("brokerkit: subscriptions.%s.mode is unsupported", name)
	}
	if policy != Ignore && policy != DeadLetter {
		return fmt.Errorf("brokerkit: subscriptions.%s.unmatchedPolicy is unsupported", name)
	}
	return nil
}

// requireMode refuses an ordered mode the connected driver cannot provide.
func requireMode(name string, mode Mode, capabilities driver.Capabilities) error {
	feature, required := modeCapability(mode)
	available := (mode == OrderedByKey && capabilities.OrderedByKey) || (mode == OrderedByPartition && capabilities.OrderedByPartition)
	if required && !available {
		return fmt.Errorf("brokerkit: subscription %s requests %s, but feature is unavailable", name, feature)
	}
	return nil
}

func cloneFairness(value FairnessConfig) FairnessConfig {
	value.Weights = maps.Clone(value.Weights)
	value.Budgets = maps.Clone(value.Budgets)
	return value
}

func cloneRetry(value RetryConfig) RetryConfig {
	value.Tiers = append([]time.Duration(nil), value.Tiers...)
	return value
}

func mergeFairness(base, override FairnessConfig) FairnessConfig {
	if override.Weights != nil {
		merged := maps.Clone(base.Weights)
		if merged == nil {
			merged = make(map[Priority]int, len(override.Weights))
		}
		maps.Copy(merged, override.Weights)
		base.Weights = merged
	}
	if override.Budgets != nil {
		merged := maps.Clone(base.Budgets)
		if merged == nil {
			merged = make(map[Priority]time.Duration, len(override.Budgets))
		}
		maps.Copy(merged, override.Budgets)
		base.Budgets = merged
	}
	if override.RetryWeightDivisor != 0 {
		base.RetryWeightDivisor = override.RetryWeightDivisor
	}
	if override.PrefetchFactor != 0 {
		base.PrefetchFactor = override.PrefetchFactor
	}
	if override.DisableDeadlinePromotion {
		base.DisableDeadlinePromotion = true
	}
	return base
}

func mergeRetry(base, override RetryConfig) RetryConfig {
	if override.MaxAttempts != 0 {
		base.MaxAttempts = override.MaxAttempts
	}
	if override.InitialInterval != 0 {
		base.InitialInterval = override.InitialInterval
	}
	if override.Multiplier != 0 {
		base.Multiplier = override.Multiplier
	}
	if override.MaxInterval != 0 {
		base.MaxInterval = override.MaxInterval
	}
	if override.Tiers != nil {
		base.Tiers = append([]time.Duration(nil), override.Tiers...)
	}
	return base
}

func fairnessZero(value FairnessConfig) bool {
	return value.Weights == nil && value.Budgets == nil && value.RetryWeightDivisor == 0 && value.PrefetchFactor == 0 && !value.DisableDeadlinePromotion
}

func retryZero(value RetryConfig) bool {
	return value.MaxAttempts == 0 && value.InitialInterval == 0 && value.Multiplier == 0 && value.MaxInterval == 0 && value.Tiers == nil
}
