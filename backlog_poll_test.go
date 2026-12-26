package brokerkit

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/testhook"
)

const backlogTestDestination = "brokerkit.test.orders.created.medium"

// backlogRun runs one subscription that polls its backlog every second of the fake clock. Use it in
// a synctest bubble.
type backlogRun struct {
	fake       *clock.Fake
	driver     driver.Driver
	sub        Subscription
	interval   time.Duration
	unobserved bool

	client *Client
	runner *Runner
	obs    stubObserver
	logs   logSink
	done   chan error
}

func newBacklogRun(consumer driver.Consumer) *backlogRun {
	return &backlogRun{
		fake:     clock.NewFake(time.Unix(1000, 0)),
		interval: time.Second,
		driver: &stubDriver{conn: &stubConn{onConsume: func(context.Context, driver.ConsumerConfig) (driver.Consumer, error) {
			return consumer, nil
		}}},
		sub: Subscription{
			Name: "orders", Topics: []string{"orders.created"}, Concurrency: 1, Prefetch: 12,
			Priorities: []Priority{PriorityMedium}, Retry: RetryConfig{MaxAttempts: 1}, HandlerTimeout: 50 * time.Millisecond,
			Handlers: map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error { return nil })},
		},
	}
}

func (r *backlogRun) start(t *testing.T) {
	t.Helper()
	opts := []Option{
		WithDriver(r.driver), withClock(r.fake), WithBacklogPollInterval(r.interval),
		WithPublishTopics("orders.created"), WithLogger(slog.New(slog.NewTextHandler(&r.logs, nil))),
	}
	if !r.unobserved {
		opts = append(opts, WithObserver(&r.obs))
	}
	var err error
	r.client, err = New(context.Background(), testClientConfig(t), opts...)
	require.NoError(t, err)
	r.runner, err = r.client.Subscribe(context.Background(), r.sub)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	r.done = make(chan error, 1)
	go func() { r.done <- r.runner.Run(ctx); close(r.done) }()
	t.Cleanup(func() {
		cancel()
		<-r.done
		_ = r.client.Close(context.Background())
	})
	synctest.Wait()
}

func (r *backlogRun) tick() {
	r.fake.Advance(time.Second)
	synctest.Wait()
}

func (r *backlogRun) samples() []PointEvent { return r.obs.pointsOf(ObserverBacklogSampled) }

func lagConsumer(onLag func(context.Context) (map[string]int64, error)) *stubConsumer {
	consumer := newStubConsumer()
	consumer.onLag = onLag
	return consumer
}

type backlogReaderConsumer struct {
	*stubConsumer
	backlog map[string]driver.BacklogSample
}

func (c *backlogReaderConsumer) Backlog(context.Context) (map[string]driver.BacklogSample, error) {
	return c.backlog, nil
}

func TestBacklogPollReportsEachConsumeDestination(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newBacklogRun(lagConsumer(func(context.Context) (map[string]int64, error) {
			return map[string]int64{
				"brokerkit.test.orders.created.high": 7, "brokerkit.test.orders.created.medium": 8,
				"brokerkit.test.orders.updated.high": 9, "brokerkit.test.orders.updated.medium": 11,
				"brokerkit.test.orders.created.orders.medium.retry.1": 99, "unknown": 5,
			}, nil
		}))
		run.sub.Topics = []string{"orders.created", "orders.updated"}
		run.sub.Priorities = []Priority{PriorityHigh, PriorityMedium}
		run.sub.Retry = RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Second}}
		run.start(t)
		run.tick()
		sample := func(topic string, priority Priority, backlog int64) PointEvent {
			return PointEvent{Kind: ObserverBacklogSampled, At: time.Unix(1001, 0), Topic: topic, Subscription: "orders", Priority: priority, Backlog: backlog}
		}
		require.Equal(t, []PointEvent{
			sample("orders.created", PriorityHigh, 7), sample("orders.created", PriorityMedium, 8),
			sample("orders.updated", PriorityHigh, 9), sample("orders.updated", PriorityMedium, 11),
		}, run.samples())
	})
}

func TestBacklogPollPrefersBacklogReaderForHeadAge(t *testing.T) {
	for _, tc := range []struct {
		name       string
		enqueuedAt time.Time
		source     driver.EnqueueSource
		wantAge    time.Duration
		wantSource EnqueuedAtSource
	}{
		{"stamped by the producer", time.Unix(998, 0), driver.EnqueueSourceProducer, 3 * time.Second, EnqueuedAtProducer},
		{"a clock ahead of ours", time.Unix(1005, 0), driver.EnqueueSourceBroker, 0, EnqueuedAtBroker},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				consumer := &backlogReaderConsumer{newStubConsumer(), map[string]driver.BacklogSample{
					backlogTestDestination: {Lag: 9, HeadEnqueuedAt: tc.enqueuedAt, HeadSource: tc.source},
				}}
				run := newBacklogRun(consumer)
				run.start(t)
				run.tick()
				require.Zero(t, consumer.lags())
				require.Equal(t, []PointEvent{{
					Kind: ObserverBacklogSampled, At: time.Unix(1001, 0), Topic: "orders.created", Subscription: "orders", Priority: PriorityMedium,
					Backlog: 9, HeadAgeKnown: true, HeadAge: tc.wantAge, EnqueuedAtSource: tc.wantSource,
				}}, run.samples())
			})
		})
	}
}

func TestBacklogPollInMemoryDriver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newBacklogRun(nil)
		run.driver = testhook.Driver(run.fake)
		run.start(t)
		run.tick() // empty
		run.runner.mu.Lock()
		consumer := run.runner.consumer
		run.runner.mu.Unlock()
		require.NoError(t, consumer.(driver.Pauser).Pause())
		for range 2 {
			_, err := run.client.Publisher().Publish(context.Background(), "orders.created", "payload")
			require.NoError(t, err)
			run.tick()
		}
		type head struct {
			backlog int64
			known   bool
			age     time.Duration
			source  EnqueuedAtSource
		}
		var got []head
		for _, sample := range run.samples() {
			got = append(got, head{sample.Backlog, sample.HeadAgeKnown, sample.HeadAge, sample.EnqueuedAtSource})
		}
		require.Equal(t, []head{{0, false, 0, EnqueuedAtUnknown}, {1, true, time.Second, EnqueuedAtBroker}, {2, true, 2 * time.Second, EnqueuedAtBroker}}, got)
	})
}

func TestBacklogPollIsOffWithoutObserverOrInterval(t *testing.T) {
	for _, off := range []string{"observer", "interval"} {
		t.Run(off, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				consumer := newStubConsumer()
				run := newBacklogRun(consumer)
				if off == "observer" {
					run.unobserved = true
				} else {
					run.interval = -1
				}
				run.start(t)
				for range 3 {
					run.tick()
				}
				require.Zero(t, consumer.lags())
			})
		})
	}
}

// TestBacklogPollErrorsSkipTheTick pins that a failing broker is logged once when it starts to fail
// and once when it recovers, not on every tick. A driver that cannot tell its backlog is not failing.
func TestBacklogPollErrorsSkipTheTick(t *testing.T) {
	for _, tc := range []struct {
		err  error
		logs int
	}{{errors.New("lag boom"), 1}, {driver.ErrUnsupported, 0}} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				lagErr := tc.err
				consumer := lagConsumer(func(context.Context) (map[string]int64, error) {
					return map[string]int64{backlogTestDestination: 11}, lagErr
				})
				run := newBacklogRun(consumer)
				run.start(t)
				for range 2 {
					run.tick()
				}
				require.Equal(t, 2, consumer.lags())
				require.Empty(t, run.samples())
				require.Equal(t, tc.logs, strings.Count(run.logs.String(), "backlog poll failed"))
				lagErr = nil
				run.tick()
				require.Equal(t, tc.logs, strings.Count(run.logs.String(), "backlog poll recovered"))
				require.Len(t, run.samples(), 1)
				require.Equal(t, int64(11), run.samples()[0].Backlog)
			})
		})
	}
}

// TestBacklogPollEndsWithTheRunner pins that Drain and Run wait for a broker call in flight, that
// nothing polls the consumer after them, and that the call they cut off is not a failure to log.
func TestBacklogPollEndsWithTheRunner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		consumer := lagConsumer(func(ctx context.Context) (map[string]int64, error) {
			<-ctx.Done()
			<-release
			return nil, errors.New("connection closed")
		})
		run := newBacklogRun(consumer)
		run.start(t)
		run.tick()
		drained := make(chan error, 1)
		go func() { drained <- run.runner.Drain(context.Background()) }()
		synctest.Wait()
		require.Empty(t, run.done, "Run returned during a broker call")
		require.Empty(t, drained, "Drain returned during a broker call")
		close(release)
		require.NoError(t, <-run.done)
		require.NoError(t, <-drained)
		for range 3 {
			run.tick()
		}
		require.Equal(t, 1, consumer.lags())
		require.NotContains(t, run.logs.String(), "backlog poll failed")
	})
}

func TestBacklogPollPanicDoesNotStopConsuming(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		consumer := lagConsumer(func(context.Context) (map[string]int64, error) { panic("backlog poll test panic") })
		run := newBacklogRun(consumer)
		run.start(t)
		for range 3 {
			run.tick()
		}
		require.Equal(t, 1, strings.Count(run.logs.String(), "backlog poll panicked"))
		settler := &stubDelivery{}
		consumer.messages <- retryBridgeMessage(t, Envelope{SpecVersion: "1.0", ID: "after-panic", Source: "/test/orders", Type: "orders.created", Priority: PriorityMedium, Attempt: 1}, settler)
		synctest.Wait()
		require.Equal(t, 1, settler.acks())
		require.NoError(t, run.runner.Drain(context.Background()))
		require.NoError(t, <-run.done)
	})
}

// A broker call that never answers must end with its tick. Otherwise it would stop the backlog
// reports until the consumer is replaced.
func TestBacklogPollGivesUpOnAStuckBrokerCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		consumer := lagConsumer(func(ctx context.Context) (map[string]int64, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		run := newBacklogRun(consumer)
		run.start(t)
		for want := 1; want <= 2; want++ {
			run.fake.Advance(time.Second)
			synctest.Sleep(time.Second + time.Millisecond)
			require.Equal(t, want, consumer.lags())
		}
	})
}
