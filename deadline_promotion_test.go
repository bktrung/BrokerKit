package brokerkit

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	//nolint:depguard // promotion dispatch tests exercise the runner through the in-memory driver.
	"github.com/bktrung/brokerkit/drivers/inmem"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/sched"
)

func promotionTestRunner(fake *clock.Fake, observer Observer, sub Subscription) *Runner {
	return &Runner{
		client:       &Client{options: clientOptions{clock: fake}, observer: observer},
		subscription: sub,
	}
}

func promotionTestSubscription() Subscription {
	return Subscription{
		Name:        "orders",
		Topics:      []string{"orders.created"},
		Priorities:  []Priority{PriorityMedium},
		Concurrency: 1,
		Fairness: FairnessConfig{
			Weights:        map[Priority]int{PriorityMedium: 1},
			Budgets:        map[Priority]time.Duration{PriorityMedium: time.Second},
			PrefetchFactor: 1,
		},
		Retry: RetryConfig{MaxAttempts: 1},
	}
}

func TestPromotionLimiterBehavior(t *testing.T) {
	t.Run("records_first_and_suppresses_inside_window_then_carries_and_resets", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(0, 0))
		limiter := newPromotionLimiter(promotionTestRunner(fake, &stubObserver{}, promotionTestSubscription()))
		require.NotNil(t, limiter)
		laneID := schedulerLaneID("orders.created", PriorityMedium, 0)
		enqueuedAt := fake.Now()

		fake.Advance(time.Second)
		firstAt := fake.Now()
		ev, ok := limiter.promotionEvent(sched.Promotion{LaneID: laneID, Depth: 3}, enqueuedAt, firstAt)
		require.True(t, ok)
		require.Equal(t, ObserverDeadlinePromoted, ev.Kind)
		require.True(t, ev.At.Equal(firstAt))
		require.Equal(t, "orders.created", ev.Topic)
		require.Equal(t, PriorityMedium, ev.Priority)
		require.Equal(t, "orders", ev.Subscription)
		require.Equal(t, time.Second, ev.LaneWait)
		require.Equal(t, 3, ev.LaneDepth)
		require.Zero(t, ev.Suppressed)

		fake.Advance(time.Second)
		_, ok = limiter.promotionEvent(sched.Promotion{LaneID: laneID, Depth: 2}, enqueuedAt, fake.Now())
		require.False(t, ok)
		fake.Advance(time.Second)
		_, ok = limiter.promotionEvent(sched.Promotion{LaneID: laneID, Depth: 1}, enqueuedAt, fake.Now())
		require.False(t, ok)

		fake.Advance(13 * time.Second)
		afterAt := fake.Now()
		ev, ok = limiter.promotionEvent(sched.Promotion{LaneID: laneID, Depth: 1}, enqueuedAt, afterAt)
		require.True(t, ok)
		require.Equal(t, 2, ev.Suppressed)
		require.True(t, ev.At.Equal(afterAt))

		fake.Advance(time.Second)
		_, ok = limiter.promotionEvent(sched.Promotion{LaneID: laneID, Depth: 1}, enqueuedAt, fake.Now())
		require.False(t, ok)

		fake.Advance(14 * time.Second)
		ev, ok = limiter.promotionEvent(sched.Promotion{LaneID: laneID, Depth: 1}, enqueuedAt, fake.Now())
		require.True(t, ok)
		require.Equal(t, 1, ev.Suppressed)

		fake.Advance(15 * time.Second)
		ev, ok = limiter.promotionEvent(sched.Promotion{LaneID: laneID, Depth: 1}, enqueuedAt, fake.Now())
		require.True(t, ok)
		require.Zero(t, ev.Suppressed)
	})

	t.Run("limits_lanes_independently", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(0, 0))
		sub := promotionTestSubscription()
		sub.Priorities = []Priority{PriorityHigh, PriorityLow}
		sub.Fairness.Weights = map[Priority]int{PriorityHigh: 1, PriorityLow: 1}
		sub.Fairness.Budgets = map[Priority]time.Duration{PriorityHigh: time.Second, PriorityLow: time.Second}
		limiter := newPromotionLimiter(promotionTestRunner(fake, &stubObserver{}, sub))
		highID := schedulerLaneID("orders.created", PriorityHigh, 0)
		lowID := schedulerLaneID("orders.created", PriorityLow, 0)
		enqueuedAt := fake.Now()
		fake.Advance(2 * time.Second)
		now := fake.Now()
		_, ok := limiter.promotionEvent(sched.Promotion{LaneID: highID, Depth: 1}, enqueuedAt, now)
		require.True(t, ok)
		_, ok = limiter.promotionEvent(sched.Promotion{LaneID: lowID, Depth: 1}, enqueuedAt, now)
		require.True(t, ok)
		_, ok = limiter.promotionEvent(sched.Promotion{LaneID: highID, Depth: 1}, enqueuedAt, now)
		require.False(t, ok)
		_, ok = limiter.promotionEvent(sched.Promotion{LaneID: lowID, Depth: 1}, enqueuedAt, now)
		require.False(t, ok)
	})

	t.Run("ignores_zero_and_unknown_lane", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(0, 0))
		limiter := newPromotionLimiter(promotionTestRunner(fake, &stubObserver{}, promotionTestSubscription()))
		_, ok := limiter.promotionEvent(sched.Promotion{}, fake.Now(), fake.Now())
		require.False(t, ok)
		_, ok = limiter.promotionEvent(sched.Promotion{LaneID: "no.such.lane", Depth: 1}, fake.Now(), fake.Now())
		require.False(t, ok)
	})

	t.Run("retry_lane_reports_topic_and_priority", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(0, 0))
		sub := promotionTestSubscription()
		sub.Priorities = []Priority{PriorityHigh}
		sub.Retry = RetryConfig{MaxAttempts: 2}
		limiter := newPromotionLimiter(promotionTestRunner(fake, &stubObserver{}, sub))
		retryID := schedulerLaneID("orders.created", PriorityHigh, 1)
		enqueuedAt := fake.Now()
		fake.Advance(time.Second)
		ev, ok := limiter.promotionEvent(sched.Promotion{LaneID: retryID, Depth: 1}, enqueuedAt, fake.Now())
		require.True(t, ok)
		require.Equal(t, "orders.created", ev.Topic)
		require.Equal(t, PriorityHigh, ev.Priority)
	})
}

func TestPromotionThroughRunnerScheduler(t *testing.T) {
	start := time.Unix(0, 0)
	fake := clock.NewFake(start)
	sub := Subscription{
		Name:        "orders",
		Topics:      []string{"orders.created"},
		Priorities:  []Priority{PriorityHigh, PriorityLow},
		Concurrency: 4,
		Fairness: FairnessConfig{
			Weights:        map[Priority]int{PriorityHigh: 8, PriorityLow: 1},
			Budgets:        map[Priority]time.Duration{PriorityHigh: time.Hour, PriorityLow: time.Second},
			PrefetchFactor: 2,
		},
		Retry: RetryConfig{MaxAttempts: 1},
	}
	runner := promotionTestRunner(fake, &stubObserver{}, sub)
	scheduler, err := newRunnerScheduler(runner)
	require.NoError(t, err)
	limiter := newPromotionLimiter(runner)
	require.NotNil(t, limiter)
	lowID := schedulerLaneID("orders.created", PriorityLow, 0)
	require.NoError(t, scheduler.Enqueue(lowID, sched.Item{Value: "low", EnqueuedAt: start}))
	require.NoError(t, scheduler.Enqueue(lowID, sched.Item{Value: "low2", EnqueuedAt: start}))
	require.NoError(t, scheduler.Enqueue(schedulerLaneID("orders.created", PriorityHigh, 0), sched.Item{Value: "high", EnqueuedAt: start}))
	fake.Advance(2 * time.Second)
	now := fake.Now()
	item, prom, ok := scheduler.Next()
	require.True(t, ok)
	require.Equal(t, "low", item.Value)
	require.Equal(t, lowID, prom.LaneID)
	require.Equal(t, 2, prom.Depth)
	ev, ok := limiter.promotionEvent(prom, item.EnqueuedAt, now)
	require.True(t, ok)
	require.Equal(t, "orders.created", ev.Topic)
	require.Equal(t, PriorityLow, ev.Priority)
	require.Equal(t, "orders", ev.Subscription)
	require.Equal(t, 2*time.Second, ev.LaneWait)
	require.Equal(t, 2, ev.LaneDepth)
}

// promotionRelayDriver reports each message its consumer hands over. The core reads them in channel
// order, so later handoffs prove the loop has already queued the low head before the test releases
// the handler.
type promotionRelayDriver struct {
	driver.Driver
	relayed chan struct{}
}

func (d *promotionRelayDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	conn, err := d.Driver.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &promotionRelayConn{Conn: conn, relayed: d.relayed}, nil
}

type promotionRelayConn struct {
	driver.Conn
	relayed chan struct{}
}

func (c *promotionRelayConn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	consumer, err := c.Conn.Consumer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &promotionRelayConsumer{Consumer: consumer, relayed: c.relayed, stop: make(chan struct{}), done: make(chan struct{})}, nil
}

type promotionRelayConsumer struct {
	driver.Consumer
	relayed chan struct{}
	lowSeen atomic.Bool
	highs   atomic.Int32
	stop    chan struct{}
	done    chan struct{}
	once    sync.Once
}

func (c *promotionRelayConsumer) Messages() <-chan driver.InboundMessage {
	out := make(chan driver.InboundMessage)
	go func() {
		defer close(out)
		defer close(c.done)
		for {
			select {
			case <-c.stop:
				c.drain()
				return
			case msg, ok := <-c.Consumer.Messages():
				if !ok {
					return
				}
				low := strings.HasSuffix(msg.Destination, ".low")
				high := strings.HasSuffix(msg.Destination, ".high")
				select {
				case out <- msg:
					if low {
						c.lowSeen.Store(true)
					}
					if high && c.lowSeen.Load() && c.highs.Add(1)%3 == 0 {
						select {
						case c.relayed <- struct{}{}:
						default:
						}
					}
				case <-c.stop:
					if msg.Settle != nil {
						_ = msg.Settle.Nack(context.Background(), driver.NackOptions{Requeue: true})
					}
					c.drain()
					return
				}
			}
		}
	}()
	return out
}

func (c *promotionRelayConsumer) Stop(ctx context.Context) error {
	if err := c.Drain(ctx); err != nil {
		return err
	}
	c.once.Do(func() { close(c.stop) })
	<-c.done
	return c.Consumer.Stop(ctx)
}

func (c *promotionRelayConsumer) Release(ctx context.Context) error {
	c.once.Do(func() { close(c.stop) })
	<-c.done
	return c.Consumer.Release(ctx)
}

func (c *promotionRelayConsumer) drain() {
	for {
		select {
		case msg, ok := <-c.Consumer.Messages():
			if !ok {
				return
			}
			if msg.Settle != nil {
				_ = msg.Settle.Nack(context.Background(), driver.NackOptions{Requeue: true})
			}
		default:
			return
		}
	}
}

// promotionDispatchRig is a real runner on a fake clock. Its handler blocks while a backlog builds,
// and then each call advances the clock.
type promotionDispatchRig struct {
	client  *Client
	ctx     context.Context
	cancel  context.CancelFunc
	runner  *Runner
	runDone chan error
	fake    *clock.Fake
	block   atomic.Pointer[chan struct{}]
	blocked chan struct{}
	relayed chan struct{}
	handled atomic.Int64
}

func newPromotionDispatchRig(t *testing.T, rec *stubObserver) *promotionDispatchRig {
	t.Helper()
	fake := clock.NewFake(time.Unix(0, 0))
	relayed := make(chan struct{}, 16)
	opts := []Option{WithDriver(&promotionRelayDriver{Driver: inmem.New(), relayed: relayed}), withClock(fake), WithPublishTopics("orders.created")}
	if rec != nil {
		opts = append(opts, WithObserver(rec))
	}
	client, err := New(context.Background(), testClientConfig(t), opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	rig := &promotionDispatchRig{client: client, fake: fake, blocked: make(chan struct{}, 16), relayed: relayed}
	handler := HandlerFunc(func(ctx context.Context, _ *Event) error {
		if ch := rig.block.Load(); ch != nil {
			select {
			case rig.blocked <- struct{}{}:
			default:
			}
			select {
			case <-*ch:
			case <-ctx.Done():
			}
		}
		rig.fake.Advance(time.Second)
		rig.handled.Add(1)
		return nil
	})
	sub := Subscription{
		Name:        "orders",
		Topics:      []string{"orders.created"},
		Mode:        Unordered,
		Concurrency: 1,
		Prefetch:    64,
		Priorities:  []Priority{PriorityHigh, PriorityLow},
		Fairness: FairnessConfig{
			Weights:        map[Priority]int{PriorityHigh: 8, PriorityLow: 1},
			Budgets:        map[Priority]time.Duration{PriorityHigh: time.Hour, PriorityLow: time.Second},
			PrefetchFactor: 2,
		},
		Retry:          RetryConfig{MaxAttempts: 1},
		HandlerTimeout: 10 * time.Second,
		Handlers:       map[string]Handler{"orders.created": handler},
	}
	ctx, cancel := context.WithCancel(context.Background())
	runner, err := client.Subscribe(ctx, sub)
	require.NoError(t, err)
	rig.ctx, rig.cancel, rig.runner, rig.runDone = ctx, cancel, runner, make(chan error, 1)
	go func() { rig.runDone <- runner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-rig.runDone:
		case <-time.After(5 * time.Second):
		}
	})
	waitOwnerReady(t, runner)
	return rig
}

func (r *promotionDispatchRig) publish(t *testing.T, priority Priority) {
	t.Helper()
	msgs := []Message{{EventType: "orders.created", Payload: map[string]int{"priority": int(priority)}, Opts: []PublishOption{WithPriority(priority)}}}
	deadline := time.Now().Add(5 * time.Second)
	for {
		res, err := r.client.Publisher().PublishBatch(r.ctx, msgs)
		require.NoError(t, err)
		if len(failedIndexes(res)) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("publish did not reach topology: %v", res.Results[failedIndexes(res)[0]].Err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (r *promotionDispatchRig) runPhase(t *testing.T, highBacklog int) {
	t.Helper()
	gate := make(chan struct{})
	var once sync.Once
	open := func() { once.Do(func() { close(gate) }) }
	t.Cleanup(open)
	r.block.Store(&gate)
	for {
		select {
		case <-r.relayed:
		default:
			goto drained
		}
	}
drained:
	r.publish(t, PriorityHigh)
	r.waitSignal(t, r.blocked, "blocking handler did not start")
	r.publish(t, PriorityLow)
	for range highBacklog {
		r.publish(t, PriorityHigh)
	}
	r.waitSignal(t, r.relayed, "low head did not reach the pipeline")
	open()
	r.block.Store(nil)
}

func (r *promotionDispatchRig) waitSignal(t *testing.T, sig <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-sig:
	case err := <-r.runDone:
		t.Fatalf("runner exited while waiting: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal(msg)
	}
}

func (r *promotionDispatchRig) waitCond(t *testing.T, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		select {
		case err := <-r.runDone:
			t.Fatalf("runner exited while waiting for %s: %v", msg, err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func promotionPoints(rec *stubObserver) []PointEvent {
	return rec.pointsOf(ObserverDeadlinePromoted)
}

// TestPromotionDispatchLoopWithoutObserverStillDrains covers the loop without its event limiter,
// which it builds only for an observer. A promotion there must not panic or stall.
func TestPromotionDispatchLoopWithoutObserverStillDrains(t *testing.T) {
	rig := newPromotionDispatchRig(t, nil)
	rig.runPhase(t, 8)
	rig.waitCond(t, "backlog was not handled", func() bool { return rig.handled.Load() == 10 })
}

func TestPromotionDispatchLoopRecordsOnePerWindow(t *testing.T) {
	rec := &stubObserver{}
	rig := newPromotionDispatchRig(t, rec)
	const perPhase = 10

	rig.runPhase(t, 8)
	rig.waitCond(t, "first deadline_promoted did not arrive", func() bool {
		return len(promotionPoints(rec)) == 1 && rig.handled.Load() == perPhase
	})
	first := promotionPoints(rec)[0]
	require.Equal(t, "orders.created", first.Topic)
	require.Equal(t, PriorityLow, first.Priority)
	require.Equal(t, "orders", first.Subscription)
	require.Equal(t, 1, first.LaneDepth)
	require.GreaterOrEqual(t, first.LaneWait, time.Second)
	require.Zero(t, first.Suppressed)

	rig.runPhase(t, 8)
	rig.waitCond(t, "second phase did not drain", func() bool { return rig.handled.Load() == 2*perPhase })
	require.Len(t, promotionPoints(rec), 1)
	_, _, records := rec.snapshot()
	for _, ev := range records {
		require.NotEmpty(t, ev.Kind)
	}
}
