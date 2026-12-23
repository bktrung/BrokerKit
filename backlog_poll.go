package brokerkit

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

// pollBacklog samples one runner generation's consumer backlog on the client
// clock's ticker and records one backlog_sampled per consume destination
// present in the result. It returns when ctx ends.
//
// The destination table is the consume destinations this generation's
// consumer was opened on, read once from the runner's destination metadata,
// so capabilities that moved since the open cannot rename them and destination
// strings are never parsed. A retry-tier destination in the result is skipped,
// a driver error skips the tick (logging failing and recovery transitions via
// the client logger when configured, except for ErrUnsupported and context
// cancellation), and an optional head timestamp is converted to client-clock
// age without reporting a negative duration.
//
// The start site in Run checks the observer and the interval once, so this
// function takes them as given: r, ctx, the consumer, the client clock and
// a positive interval are all set by the caller.
func pollBacklog(r *Runner, ctx context.Context, consumer driver.Consumer) {
	client := r.client
	interval := client.backlogPollInterval
	clk := client.options.clock
	lanes := r.currentPlan().byDestination
	backlogReader, hasBacklog := consumer.(driver.BacklogReader)
	ticker := clk.Ticker(interval)
	defer ticker.Stop()
	failing := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		// Bound a broker call to this tick so a stuck call cannot outlive the
		// generation. The parent is the poll's own context, so teardown
		// cancellation stops both the tick wait and the call.
		lagCtx, cancel := context.WithTimeout(ctx, interval)
		var (
			backlog map[string]driver.BacklogSample
			err     error
		)
		if hasBacklog {
			backlog, err = backlogReader.Backlog(lagCtx)
		} else {
			// The legacy read reports counts only, so it is normalised into
			// the same sample shape here and both paths share one loop below:
			// a second loop is a second place for the target lookup and the
			// observation to drift.
			var lag map[string]int64
			lag, err = consumer.Lag(lagCtx)
			if len(lag) > 0 {
				backlog = make(map[string]driver.BacklogSample, len(lag))
				for destination, count := range lag {
					backlog[destination] = driver.BacklogSample{Lag: count}
				}
			}
		}
		cancel()
		if err != nil {
			if !errors.Is(err, driver.ErrUnsupported) && ctx.Err() == nil && !failing {
				failing = true
				if logger := configuredClientLogger(client); logger != nil {
					logger.Warn("brokerkit backlog poll failed",
						"subscription", r.subscription.Name,
						"error", err)
				}
			}
			continue
		}
		if failing {
			failing = false
			if logger := configuredClientLogger(client); logger != nil {
				logger.Info("brokerkit backlog poll recovered",
					"subscription", r.subscription.Name)
			}
		}
		if len(backlog) == 0 {
			continue
		}
		now := clk.Now()
		for _, destination := range slices.Sorted(maps.Keys(backlog)) {
			if lane, ok := lanes[destination]; ok && lane.tier == 0 {
				client.observeRecord(backlogPoint(now, r.subscription.Name, lane, backlog[destination]))
			}
		}
	}
}

func backlogPoint(now time.Time, subscription string, lane runnerLane, sample driver.BacklogSample) PointEvent {
	event := PointEvent{
		Kind:         ObserverBacklogSampled,
		At:           now,
		Topic:        lane.topic,
		Subscription: subscription,
		Priority:     lane.priority,
		Backlog:      sample.Lag,
	}
	if sample.HeadEnqueuedAt.IsZero() {
		return event
	}
	event.HeadAgeKnown = true
	event.HeadAge = max(now.Sub(sample.HeadEnqueuedAt), 0)
	event.EnqueuedAtSource = observerEnqueueSource(sample.HeadSource)
	return event
}
