package brokerkit

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	//nolint:depguard // promotion dispatch tests exercise the runner through the in-memory driver.
	"github.com/bktrung/brokerkit/drivers/inmem"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/sched"
)

func promotionTestSubscription() Subscription {
	return Subscription{
		Name:        "orders",
		Topics:      []string{"orders.created"},
		Priorities:  []Priority{PriorityHigh, PriorityLow},
		Concurrency: 1,
		Fairness: FairnessConfig{
			Weights:        map[Priority]int{PriorityHigh: 8, PriorityLow: 1},
			Budgets:        map[Priority]time.Duration{PriorityHigh: time.Hour, PriorityLow: time.Second},
			PrefetchFactor: 4,
		},
		Retry: RetryConfig{MaxAttempts: 2},
	}
}

func TestPromotionLimiterBehavior(t *testing.T) {
	start := time.Unix(0, 0)
	newLimiter := func(t *testing.T) *promotionLimiter {
		limiter := newPromotionLimiter(&Runner{
			client:       &Client{options: clientOptions{clock: clock.NewFake(start)}, observer: &stubObserver{}},
			subscription: promotionTestSubscription(),
		})
		require.NotNil(t, limiter)
		return limiter
	}
	low, high := schedulerLaneID("orders.created", PriorityLow, 0), schedulerLaneID("orders.created", PriorityHigh, 0)

	t.Run("reports once per window and carries the count of the rest", func(t *testing.T) {
		limiter := newLimiter(t)
		for _, tc := range []struct {
			at         time.Duration
			reported   bool
			suppressed int
		}{
			{1 * time.Second, true, 0},
			{2 * time.Second, false, 0},
			{3 * time.Second, false, 0},
			{16 * time.Second, true, 2},
			{17 * time.Second, false, 0},
			{31 * time.Second, true, 1},
			{46 * time.Second, true, 0},
		} {
			now := start.Add(tc.at)
			event, ok := limiter.promotionEvent(sched.Promotion{LaneID: low, Depth: 3}, start, now)
			require.Equal(t, tc.reported, ok, "at %v", tc.at)
			if !ok {
				continue
			}
			require.Equal(t, PointEvent{
				Kind: ObserverDeadlinePromoted, At: now, Topic: "orders.created", Priority: PriorityLow, Subscription: "orders",
				LaneWait: tc.at, LaneDepth: 3, Suppressed: tc.suppressed,
			}, event, "at %v", tc.at)
		}
	})
	t.Run("limits lanes independently", func(t *testing.T) {
		limiter := newLimiter(t)
		for _, first := range []bool{true, false} {
			for _, lane := range []string{high, low} {
				_, ok := limiter.promotionEvent(sched.Promotion{LaneID: lane, Depth: 1}, start, start.Add(2*time.Second))
				require.Equal(t, first, ok, lane)
			}
		}
	})
	t.Run("ignores zero and unknown lanes", func(t *testing.T) {
		limiter := newLimiter(t)
		for _, promotion := range []sched.Promotion{{}, {LaneID: "no.such.lane", Depth: 1}} {
			_, ok := limiter.promotionEvent(promotion, start, start)
			require.False(t, ok, promotion.LaneID)
		}
	})
	t.Run("retry lane reports topic and priority", func(t *testing.T) {
		event, ok := newLimiter(t).promotionEvent(sched.Promotion{LaneID: schedulerLaneID("orders.created", PriorityHigh, 1), Depth: 1}, start, start.Add(time.Second))
		require.True(t, ok)
		require.Equal(t, "orders.created", event.Topic)
		require.Equal(t, PriorityHigh, event.Priority)
	})
}

func promotionPoints(rec *stubObserver) []PointEvent {
	return rec.pointsOf(ObserverDeadlinePromoted)
}

// A message of low priority is overdue when the first handler returns, so it comes next. Without a
// promotion it would wait for the rest of the high lane's round. The loop limits its events only for
// an observer, so it also runs without one.
func TestPromotionDispatchLoop(t *testing.T) {
	const backlog = 14
	for _, observed := range []bool{true, false} {
		t.Run(fmt.Sprintf("observer %v", observed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rec := &stubObserver{}
				options := []Option{WithDriver(inmem.New()), WithPublishTopics("orders.created")}
				if observed {
					options = append(options, WithObserver(rec))
				}
				client, err := New(context.Background(), testClientConfig(t), options...)
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close(context.Background()) })
				var handled []Priority
				release := make(chan struct{})
				sub := promotionTestSubscription()
				sub.Prefetch, sub.HandlerTimeout = 64, 10*time.Second
				sub.Handlers = map[string]Handler{"orders.created": HandlerFunc(func(_ context.Context, event *Event) error {
					handled = append(handled, event.Priority())
					if len(handled) == 1 {
						<-release
					}
					<-time.After(time.Second)
					return nil
				})}
				runner, err := client.Subscribe(context.Background(), sub)
				require.NoError(t, err)
				goRun(t, runner)
				synctest.Wait()
				publish := func(priority Priority) {
					_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload", WithPriority(priority))
					require.NoError(t, err)
				}
				handleBacklog := func() {
					handled = nil
					for range 4 { // so the high lane is in the middle of its round when the low message comes
						publish(PriorityHigh)
						synctest.Wait()
					}
					publish(PriorityLow)
					for range backlog - 5 {
						publish(PriorityHigh)
					}
					synctest.Wait() // the runner holds all it can before the first handler returns
					release <- struct{}{}
					synctest.Sleep(backlog * time.Second)
					require.Len(t, handled, backlog)
					require.Equal(t, 1, slices.Index(handled, PriorityLow))
				}

				handleBacklog()
				if !observed {
					return
				}
				points := promotionPoints(rec)
				require.Len(t, points, 1)
				require.Equal(t, "orders.created", points[0].Topic)
				require.Equal(t, PriorityLow, points[0].Priority)
				require.Equal(t, "orders", points[0].Subscription)
				require.Equal(t, 1, points[0].LaneDepth)
				require.GreaterOrEqual(t, points[0].LaneWait, time.Second)
				require.Zero(t, points[0].Suppressed)
				handleBacklog()
				require.Len(t, promotionPoints(rec), 1, "the second promotion is within the window of the first")
			})
		})
	}
}
