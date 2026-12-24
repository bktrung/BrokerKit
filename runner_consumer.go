package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

// openRunnerConsumerWith waits out any active rebuild, captures conn+epoch+caps
// together, replays topology (including TopologyNone), and opens the consumer.
//
// The two contexts end different steps. A reconnect attempt that abandons this
// runner cancels genCtx, which stops the topology call or open in flight. The wait
// for a rebuild uses waitCtx, because it must outlive that cancel: it is waiting
// for that same attempt.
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
	if err := requireMode(r.subscription.Name, r.subscription.Mode, effective); err != nil {
		return nil, 0, &driver.Error{Driver: r.client.driverName, Op: "consume", K: driver.KindFatal, Err: err}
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
		Ordering:       driverOrdering(r.subscription.Mode, effective),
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

// driverOrdering asks a partitioned broker for order by partition whatever the mode is. The Kafka
// driver can hand out many records of a partition at once, but delivery stays as it was until the core
// handles a failed ack without asking for the message again.
func driverOrdering(mode Mode, capabilities driver.Capabilities) driver.Ordering {
	if capabilities.ConsumerScaling == driver.ScalingPartitionBound && capabilities.OrderedByPartition {
		return driver.OrderingPartition
	}
	switch mode {
	case OrderedByKey:
		return driver.OrderingKey
	case OrderedByPartition:
		return driver.OrderingPartition
	default:
		return driver.OrderingNone
	}
}

func isFatalConsumerError(err error) bool {
	kind, _ := driver.Classify(err)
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
			failOnQueuedFatal(r, ctx, consumer)
			return nil
		case err, ok := <-consumer.Errors():
			if !ok {
				return nil
			}
			if err != nil && handleConsumerError(r, ctx, err) {
				if !isFatalConsumerError(err) {
					failOnQueuedFatal(r, ctx, consumer)
				}
				r.cancelGeneration()
				return nil
			}
		}
	}
}

// failOnQueuedFatal reads the reports still queued when a generation ends. A
// fatal one still fails the subscription, so a repair never hides it; anything
// else ended with the generation.
func failOnQueuedFatal(r *Runner, ctx context.Context, consumer driver.Consumer) {
	for {
		select {
		case err, ok := <-consumer.Errors():
			if !ok {
				return
			}
			if isFatalConsumerError(err) {
				recordFatalConsumerError(r, err)
				runnerNotifyError(r, context.WithoutCancel(ctx), nil, err)
				return
			}
		default:
			return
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
	case isFatalConsumerError(err):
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

func recordFatalConsumerError(r *Runner, err error) {
	reportRunnerError(r, err)
	if r.lifecycle != nil {
		if transitionErr := r.lifecycle.Transition(lifecycle.Failed); transitionErr != nil {
			reportRunnerError(r, errors.Join(err, transitionErr))
		}
	}
	r.client.recordFailedSubscription(r.subscription.Name, err, r)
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
//
// The drain stops the consumer; an abandon, a repair and a failed hand-off release
// it at once. The first to arrive decides which sequence runs, and the others take
// its result, so the driver never gets both. The attempt stays installed after it
// completes, so a caller that arrives later still reads the result. Admitting the
// next consumer clears it.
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

// releaseConsumerWithBudget bounds Release by CloseTimeout even when the driver
// ignores ctx, so a hung Release cannot hold a reconnect open. On failure the
// client keeps the consumer: the driver still has it registered, and its connection
// refuses to close until a later release succeeds. ErrUnsupported is not kept,
// because another release cannot succeed either.
func releaseConsumerWithBudget(r *Runner, ctx context.Context, consumer driver.Consumer, epoch uint64, phase string) error {
	phaseClock, closeTimeout := consumerTeardownBudget(r)
	err := runWithClockTimeout(ctx, phaseClock, closeTimeout, phase, consumer.Release)
	if err != nil && !errors.Is(err, driver.ErrUnsupported) && r.client != nil {
		r.client.keepUnreleasedConsumer(consumer, epoch)
	}
	return err
}

// stopRunnerConsumer calls Stop, falling back to Release on any Stop error so
// outstanding deliveries return to the broker. A driver whose Stop did not finish
// keeps the consumer registered until Release. When Stop ran out of time, Release
// runs detached, or the same expired context would end it too.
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
