package brokerkit_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"

	//nolint:depguard // these tests exercise the runner through the in-memory driver.
	"github.com/bktrung/brokerkit/drivers/inmem"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/testhook"
)

const (
	schedulingWindow  = 100
	schedulingBacklog = 200
	// Slower than the feed's refill, so both lanes stay backlogged. Unpaced, the window would
	// measure the feed and not the scheduler.
	schedulingPace = 50 * time.Microsecond
	// A deficit round is 9 picks, 8 of them favoured. 100 picks are 11 rounds and one more, so the
	// favoured share is 88 or 89 depending on where the cursor starts.
	schedulingShareTolerance = 5
	// Larger than the low budget and far below the high one, so only the low item can be promoted.
	schedulingPromotionAdvance = 200 * time.Millisecond
	// The feed can take two dispatches to place the low item, and promotion follows on the pick
	// after the advance. Without promotion the item waits for the high lane's 8-pick round.
	schedulingPromotionBound = 6
)

func TestRunnerSchedulerWeightedShare(t *testing.T) {
	for _, tc := range []struct {
		name     string
		weights  map[brokerkit.Priority]int
		favoured brokerkit.Priority
	}{
		{name: "high 8 low 1", weights: map[brokerkit.Priority]int{brokerkit.PriorityHigh: 8, brokerkit.PriorityLow: 1}, favoured: brokerkit.PriorityHigh},
		{name: "high 1 low 8", weights: map[brokerkit.Priority]int{brokerkit.PriorityHigh: 1, brokerkit.PriorityLow: 8}, favoured: brokerkit.PriorityLow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := runPriorityShare(t, tc.weights)
			high := countPriority(first, brokerkit.PriorityHigh)
			low := countPriority(first, brokerkit.PriorityLow)
			favoured := countPriority(first, tc.favoured)
			const want = 89
			if favoured < want-schedulingShareTolerance || favoured > want+schedulingShareTolerance || high+low != schedulingWindow {
				t.Fatalf("first %d priorities = high:%d low:%d, want %s:%d +/- %d", schedulingWindow, high, low, tc.favoured, want, schedulingShareTolerance)
			}
		})
	}
}

func TestRunnerSchedulerPromotesOverdueLowPriorityWork(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lowQueued := make(chan struct{})
	client, err := brokerkit.New(ctx, schedulingConfig(),
		brokerkit.WithDriver(&promotionDriver{Driver: testhook.Driver(fake), lowQueued: lowQueued}),
		testhook.ClientOption(fake).(brokerkit.Option),
	)
	require.NoError(t, err)
	defer func() { _ = client.Close(context.Background()) }()

	const highBacklog = 32
	started, release, allHighHandled := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var allHighOnce, firstOnce sync.Once
	dispatched := make(chan brokerkit.Priority, schedulingPromotionBound)
	var highHandled, position atomic.Int64
	sub := schedulingSubscription(
		map[brokerkit.Priority]int{brokerkit.PriorityHigh: 8, brokerkit.PriorityLow: 1},
		map[brokerkit.Priority]time.Duration{brokerkit.PriorityHigh: time.Hour, brokerkit.PriorityLow: schedulingPromotionAdvance / 2},
		func(_ context.Context, event *brokerkit.Event) error {
			firstOnce.Do(func() { close(started); <-release })
			if event.Priority() == brokerkit.PriorityHigh && highHandled.Add(1) >= highBacklog+1 {
				allHighOnce.Do(func() { close(allHighHandled) })
			}
			if position.Add(1) <= schedulingPromotionBound {
				dispatched <- event.Priority()
			}
			// The next pick runs after this handler returns, so the low item becomes overdue after
			// it is queued and before that pick.
			fake.Advance(schedulingPromotionAdvance)
			return nil
		},
	)
	// The high lane must hold a whole round. If it ran dry, an unpromoted low item could arrive
	// early.
	sub.Fairness.PrefetchFactor = 4
	runner, err := client.Subscribe(ctx, sub)
	require.NoError(t, err)
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()

	publishPriorityBatch(t, client, ctx, []brokerkit.Priority{brokerkit.PriorityHigh})
	waitSchedulingSignalOrRunner(t, started, runDone, "first high-priority handler did not start")
	publishPriorityBatch(t, client, ctx, []brokerkit.Priority{brokerkit.PriorityLow})
	publishPriorityBatch(t, client, ctx, repeatPriority(brokerkit.PriorityHigh, highBacklog))
	waitSchedulingSignalOrRunner(t, lowQueued, runDone, "low-priority item did not reach its scheduler lane")
	close(release)

	deadline := time.After(5 * time.Second)
	for range schedulingPromotionBound {
		select {
		case got := <-dispatched:
			if got != brokerkit.PriorityLow {
				continue
			}
			require.Greater(t, highBacklog-int(highHandled.Load()), 0)
			waitSchedulingSignal(t, allHighHandled, "high backlog did not drain after overdue low item ran")
			cancel()
			waitRunnerDone(t, runDone)
			return
		case err := <-runDone:
			t.Fatalf("overdue low item: Runner.Run() error = %v", err)
		case <-deadline:
			t.Fatal("overdue item was not dispatched")
		}
	}
	t.Fatalf("overdue low item was not dispatched within the first %d dispatches", schedulingPromotionBound)
}

type promotionDriver struct {
	driver.Driver
	lowQueued chan struct{}
}

func (d *promotionDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	conn, err := d.Driver.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &promotionConn{Conn: conn, lowQueued: d.lowQueued}, nil
}

type promotionConn struct {
	driver.Conn
	lowQueued chan struct{}
}

func (c *promotionConn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	consumer, err := c.Conn.Consumer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &promotionConsumer{Consumer: consumer, lowQueued: c.lowQueued, stopRelay: make(chan struct{}), relayDone: make(chan struct{})}, nil
}

type promotionConsumer struct {
	driver.Consumer
	lowQueued     chan struct{}
	lowSeen       atomic.Bool
	highAfterLow  atomic.Int32
	stopRelay     chan struct{}
	relayDone     chan struct{}
	stopRelayOnce sync.Once
}

func (c *promotionConsumer) Messages() <-chan driver.InboundMessage {
	messages := make(chan driver.InboundMessage)
	go func() {
		defer close(messages)
		defer close(c.relayDone)
		for {
			select {
			case <-c.stopRelay:
				c.drainInner()
				return
			case message, ok := <-c.Consumer.Messages():
				if !ok {
					return
				}
				low := strings.HasSuffix(message.Destination, ".low")
				high := strings.HasSuffix(message.Destination, ".high")
				select {
				case messages <- message:
					if low {
						c.lowSeen.Store(true)
					}
					if high && c.lowSeen.Load() && c.highAfterLow.Add(1) == 3 {
						close(c.lowQueued)
					}
				case <-c.stopRelay:
					if message.Settle != nil {
						_ = message.Settle.Nack(context.Background(), driver.NackOptions{Requeue: true})
					}
					c.drainInner()
					return
				}
			}
		}
	}()
	return messages
}

func (c *promotionConsumer) Stop(ctx context.Context) error {
	if err := c.Drain(ctx); err != nil {
		return err
	}
	c.stopRelayOnce.Do(func() { close(c.stopRelay) })
	<-c.relayDone
	return c.Consumer.Stop(ctx)
}

func (c *promotionConsumer) Release(ctx context.Context) error {
	c.stopRelayOnce.Do(func() { close(c.stopRelay) })
	<-c.relayDone
	return c.Consumer.Release(ctx)
}

func (c *promotionConsumer) drainInner() {
	for {
		select {
		case message, ok := <-c.Consumer.Messages():
			if !ok {
				return
			}
			if message.Settle != nil {
				_ = message.Settle.Nack(context.Background(), driver.NackOptions{Requeue: true})
			}
		default:
			return
		}
	}
}

func TestRunnerSchedulerPreservesOrderedKeys(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client, err := brokerkit.New(ctx, schedulingConfig(), brokerkit.WithDriver(inmem.New()))
	require.NoError(t, err)
	defer func() { _ = client.Close(context.Background()) }()

	var mu sync.Mutex
	sequence := make([]int, 0, 10)
	handledDone := make(chan struct{})
	var handledOnce sync.Once
	var active atomic.Int64
	var overlap atomic.Bool
	runner, err := client.Subscribe(ctx, schedulingSubscriptionWithMode(brokerkit.OrderedByKey, map[brokerkit.Priority]int{brokerkit.PriorityHigh: 1}, nil, func(_ context.Context, event *brokerkit.Event) error {
		if active.Add(1) != 1 {
			overlap.Store(true)
		}
		defer active.Add(-1)
		var payload struct {
			Sequence int `json:"sequence"`
		}
		if err := event.Decode(&payload); err != nil {
			return err
		}
		mu.Lock()
		sequence = append(sequence, payload.Sequence)
		count := len(sequence)
		mu.Unlock()
		if count == 10 {
			handledOnce.Do(func() { close(handledDone) })
		}
		return nil
	}))
	require.NoError(t, err)
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()

	for i := range 10 {
		publishMessages(t, client, ctx, []brokerkit.Message{{
			EventType: "orders.created",
			Payload:   map[string]int{"sequence": i},
			Opts:      []brokerkit.PublishOption{brokerkit.WithPriority(brokerkit.PriorityHigh), brokerkit.WithKey("same-key")},
		}})
	}
	waitSchedulingSignalOrRunner(t, handledDone, runDone, "ordered messages were not handled")
	cancel()
	waitRunnerDone(t, runDone)
	require.False(t, overlap.Load())
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, sequence)
}

func TestRunnerSchedulerRetriesThroughPipeline(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client, err := brokerkit.New(ctx, schedulingConfig(), brokerkit.WithDriver(testhook.Driver(fake)), testhook.ClientOption(fake).(brokerkit.Option))
	require.NoError(t, err)
	defer func() { _ = client.Close(context.Background()) }()

	first := make(chan struct{})
	second := make(chan int, 1)
	var firstOnce sync.Once
	sub := schedulingSubscription(map[brokerkit.Priority]int{brokerkit.PriorityHigh: 1}, nil, func(_ context.Context, event *brokerkit.Event) error {
		if event.Attempt() == 1 {
			firstOnce.Do(func() { close(first) })
			return errors.New("retry me")
		}
		second <- event.Attempt()
		return nil
	})
	sub.Priorities = []brokerkit.Priority{brokerkit.PriorityHigh}
	sub.Retry = brokerkit.RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Second}}
	runner, err := client.Subscribe(ctx, sub)
	require.NoError(t, err)
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()
	publishPriorityBatch(t, client, ctx, []brokerkit.Priority{brokerkit.PriorityHigh})
	waitSchedulingSignalOrRunner(t, first, runDone, "initial retry attempt did not run")

	deadline := time.After(5 * time.Second)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case attempt := <-second:
			require.Equal(t, 2, attempt)
			cancel()
			waitRunnerDone(t, runDone)
			return
		case err := <-runDone:
			t.Fatalf("retry destination: Runner.Run() error = %v", err)
		case <-deadline:
			t.Fatal("retry destination did not return through the pipeline")
		case <-ticker.C:
			fake.Advance(2 * time.Second)
		}
	}
}

func runPriorityShare(t *testing.T, weights map[brokerkit.Priority]int) []brokerkit.Priority {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client, err := brokerkit.New(ctx, schedulingConfig(), brokerkit.WithDriver(inmem.New()))
	require.NoError(t, err)
	defer func() { _ = client.Close(context.Background()) }()
	var mu sync.Mutex
	first := make([]brokerkit.Priority, 0, schedulingWindow)
	windowDone := make(chan struct{})
	var windowOnce sync.Once
	runner, err := client.Subscribe(ctx, schedulingSubscription(weights, nil, func(_ context.Context, event *brokerkit.Event) error {
		mu.Lock()
		first = append(first, event.Priority())
		pos := len(first)
		mu.Unlock()
		if pos == schedulingWindow {
			windowOnce.Do(func() { close(windowDone) })
		}
		time.Sleep(schedulingPace)
		return nil
	}))
	require.NoError(t, err)
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()
	publishPriorityBatch(t, client, ctx, append(repeatPriority(brokerkit.PriorityLow, schedulingBacklog), repeatPriority(brokerkit.PriorityHigh, schedulingBacklog)...))
	waitSchedulingSignalOrRunner(t, windowDone, runDone, "priority backlog did not fill the window")
	cancel()
	waitRunnerDone(t, runDone)
	mu.Lock()
	defer mu.Unlock()
	if len(first) > schedulingWindow {
		first = first[:schedulingWindow]
	}
	return append([]brokerkit.Priority(nil), first...)
}

func schedulingSubscription(weights map[brokerkit.Priority]int, budgets map[brokerkit.Priority]time.Duration, handler brokerkit.HandlerFunc) brokerkit.Subscription {
	return schedulingSubscriptionWithMode(brokerkit.Unordered, weights, budgets, handler)
}

func schedulingSubscriptionWithMode(mode brokerkit.Mode, weights map[brokerkit.Priority]int, budgets map[brokerkit.Priority]time.Duration, handler brokerkit.HandlerFunc) brokerkit.Subscription {
	return brokerkit.Subscription{
		Name: "scheduler-test", Topics: []string{"orders.created"}, Mode: mode, Concurrency: 1, Prefetch: 64,
		Priorities: []brokerkit.Priority{brokerkit.PriorityHigh, brokerkit.PriorityLow},
		Fairness:   brokerkit.FairnessConfig{Weights: weights, Budgets: budgets, DisableDeadlinePromotion: budgets == nil, PrefetchFactor: 2},
		Retry:      brokerkit.RetryConfig{MaxAttempts: 1}, HandlerTimeout: time.Second,
		Handlers: map[string]brokerkit.Handler{"orders.created": handler},
	}
}

func schedulingConfig() brokerkit.Config {
	return brokerkit.Config{
		Env: "test", Service: "scheduler", InstanceID: "worker-scheduling",
		Broker:    brokerkit.BrokerConfig{Driver: "inmem", DefaultPrefetch: 64},
		Topology:  brokerkit.TopologyConfig{Policy: brokerkit.TopologyDeclare, Priorities: []brokerkit.Priority{brokerkit.PriorityHigh, brokerkit.PriorityLow}},
		Codec:     brokerkit.CodecConfig{Default: "json", MaxHeaderBytes: brokerkit.CoreMaxHeaderBytes, MaxBodyBytes: 1 << 20},
		Lifecycle: brokerkit.LifecycleConfig{DrainTimeout: 10 * time.Second, HandlerGrace: time.Second, CloseTimeout: time.Second},
	}
}

func publishPriorityBatch(t *testing.T, client *brokerkit.Client, ctx context.Context, priorities []brokerkit.Priority) {
	t.Helper()
	messages := make([]brokerkit.Message, len(priorities))
	for i, p := range priorities {
		messages[i] = brokerkit.Message{EventType: "orders.created", Payload: map[string]int{"sequence": i}, Opts: []brokerkit.PublishOption{brokerkit.WithPriority(p)}}
	}
	publishMessages(t, client, ctx, messages)
}

// publishMessages retries only the messages that failed. A publish before the runner declares its
// topology fails per message with no batch error, so an unchecked result would lose messages
// silently.
func publishMessages(t *testing.T, client *brokerkit.Client, ctx context.Context, messages []brokerkit.Message) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for pending := messages; ; {
		result, err := client.Publisher().PublishBatch(ctx, pending)
		require.NoError(t, err)
		var retry []brokerkit.Message
		var firstErr error
		for i, m := range result.Results {
			if m.Err != nil {
				if firstErr == nil {
					firstErr = m.Err
				}
				retry = append(retry, pending[i])
			}
		}
		if len(retry) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("publish did not reach the topology: %v", firstErr)
		}
		pending = retry
		time.Sleep(time.Millisecond)
	}
}

func repeatPriority(priority brokerkit.Priority, count int) []brokerkit.Priority {
	out := make([]brokerkit.Priority, count)
	for i := range out {
		out[i] = priority
	}
	return out
}

func countPriority(priorities []brokerkit.Priority, wanted brokerkit.Priority) int {
	n := 0
	for _, p := range priorities {
		if p == wanted {
			n++
		}
	}
	return n
}

func waitSchedulingSignal(t *testing.T, signal <-chan struct{}, message string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(5 * time.Second):
		t.Fatal(message)
	}
}

func waitSchedulingSignalOrRunner(t *testing.T, signal <-chan struct{}, done <-chan error, message string) {
	t.Helper()
	select {
	case <-signal:
	case err := <-done:
		t.Fatalf("%s: Runner.Run() error = %v", message, err)
	case <-time.After(5 * time.Second):
		t.Fatal(message)
	}
}

func waitRunnerDone(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Runner.Run() did not return")
	}
}
