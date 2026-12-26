package brokerkit_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"

	//nolint:depguard // these tests exercise the runner through the in-memory driver.
	"github.com/bktrung/brokerkit/drivers/inmem"
)

func schedulingSubscription(handler brokerkit.HandlerFunc) brokerkit.Subscription {
	return brokerkit.Subscription{
		Name: "scheduler-test", Topics: []string{"orders.created"}, Concurrency: 1, Prefetch: 64,
		Priorities: []brokerkit.Priority{brokerkit.PriorityHigh, brokerkit.PriorityLow},
		Fairness:   brokerkit.FairnessConfig{DisableDeadlinePromotion: true, PrefetchFactor: 2},
		Retry:      brokerkit.RetryConfig{MaxAttempts: 1}, HandlerTimeout: time.Second,
		Handlers: map[string]brokerkit.Handler{"orders.created": handler},
	}
}

func schedulingConfig() brokerkit.Config {
	return brokerkit.Config{
		Env: "test", Service: "scheduler", InstanceID: "worker-scheduling",
		Broker:    brokerkit.BrokerConfig{Driver: "inmem", DefaultPrefetch: 64},
		Topology:  brokerkit.TopologyConfig{Policy: brokerkit.TopologyDeclare, Priorities: []brokerkit.Priority{brokerkit.PriorityHigh, brokerkit.PriorityMedium, brokerkit.PriorityLow}},
		Codec:     brokerkit.CodecConfig{Default: "json", MaxHeaderBytes: brokerkit.CoreMaxHeaderBytes, MaxBodyBytes: 1 << 20},
		Lifecycle: brokerkit.LifecycleConfig{DrainTimeout: 10 * time.Second, HandlerGrace: time.Second, CloseTimeout: time.Second},
	}
}

// startScheduling runs sub in a synctest bubble until it consumes. The end of the test closes the
// client, which also has to end Run without an error.
func startScheduling(t *testing.T, cfg brokerkit.Config, sub brokerkit.Subscription) *brokerkit.Client {
	t.Helper()
	client, err := brokerkit.New(context.Background(), cfg, brokerkit.WithDriver(inmem.New()), brokerkit.WithPublishTopics(sub.Topics...))
	require.NoError(t, err)
	runner, err := client.Subscribe(context.Background(), sub)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- runner.Run(context.Background()) }()
	t.Cleanup(func() {
		require.NoError(t, client.Close(context.Background()))
		require.NoError(t, <-done)
	})
	synctest.Wait()
	return client
}

// publishScheduling publishes a message for every option, with its index as the payload.
func publishScheduling(t *testing.T, client *brokerkit.Client, options ...brokerkit.PublishOption) {
	t.Helper()
	messages := make([]brokerkit.Message, len(options))
	for i, option := range options {
		messages[i] = brokerkit.Message{EventType: "orders.created", Payload: i, Opts: []brokerkit.PublishOption{option}}
	}
	result, err := client.Publisher().PublishBatch(context.Background(), messages)
	require.NoError(t, err)
	for i, r := range result.Results {
		require.NoError(t, r.Err, "message %d", i)
	}
}

func TestRunnerSchedulerWeightedShare(t *testing.T) {
	const backlog, window = 200, 100
	for _, tc := range []struct {
		name      string
		high, low int
		favoured  brokerkit.Priority
	}{
		{"high 8 low 1", 8, 1, brokerkit.PriorityHigh},
		{"high 1 low 8", 1, 8, brokerkit.PriorityLow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var favoured, handled int
				sub := schedulingSubscription(func(_ context.Context, event *brokerkit.Event) error {
					if handled++; handled <= window && event.Priority() == tc.favoured {
						favoured++
					}
					// Every other goroutine runs before time moves, so both lanes are full again.
					<-time.After(time.Millisecond)
					return nil
				})
				sub.Fairness.Weights = map[brokerkit.Priority]int{brokerkit.PriorityHigh: tc.high, brokerkit.PriorityLow: tc.low}
				client := startScheduling(t, schedulingConfig(), sub)
				publishScheduling(t, client, slices.Concat(
					slices.Repeat([]brokerkit.PublishOption{brokerkit.WithPriority(brokerkit.PriorityLow)}, backlog),
					slices.Repeat([]brokerkit.PublishOption{brokerkit.WithPriority(brokerkit.PriorityHigh)}, backlog),
				)...)
				synctest.Sleep(2 * backlog * time.Millisecond)
				require.Equal(t, 2*backlog, handled)
				// A round is 9 picks, 8 of them favoured, and 100 picks are 11 rounds and one more.
				require.InDelta(t, 89, favoured, 5)
			})
		})
	}
}

func TestRunnerSchedulerPreservesOrderedKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var sequence []int
		active := 0
		sub := schedulingSubscription(func(_ context.Context, event *brokerkit.Event) error {
			active++
			require.Equal(t, 1, active, "two messages of one key at once")
			var i int
			if err := event.Decode(&i); err != nil {
				return err
			}
			sequence = append(sequence, i)
			<-time.After(time.Millisecond)
			active--
			return nil
		})
		sub.Mode, sub.Concurrency, sub.Priorities = brokerkit.OrderedByKey, 4, []brokerkit.Priority{brokerkit.PriorityMedium}
		client := startScheduling(t, schedulingConfig(), sub)
		publishScheduling(t, client, slices.Repeat([]brokerkit.PublishOption{brokerkit.WithKey("same-key")}, 10)...)
		synctest.Sleep(10 * time.Millisecond)
		require.Equal(t, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, sequence)
	})
}

func TestRunnerSchedulerRetriesThroughPipeline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type attempt struct {
			number int
			at     time.Duration
		}
		start, attempts := time.Now(), []attempt(nil)
		sub := schedulingSubscription(func(_ context.Context, event *brokerkit.Event) error {
			attempts = append(attempts, attempt{event.Attempt(), time.Since(start)})
			if event.Attempt() == 1 {
				return errors.New("retry me")
			}
			return nil
		})
		sub.Retry = brokerkit.RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Second}}
		client := startScheduling(t, schedulingConfig(), sub)
		publishScheduling(t, client, brokerkit.WithPriority(brokerkit.PriorityHigh))
		synctest.Sleep(2 * time.Second)
		require.Equal(t, []attempt{{1, 0}, {2, time.Second}}, attempts)
	})
}

// The prefetch bounds the messages of all topics that a runner works on at once. It comes from the
// code, the environment, the file, the broker's default and at last the number of workers.
func TestPrefetchOverridePrecedenceControlsAdmission(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		workers                  int
		broker, loaded, explicit int
		environment              string
		want                     int
	}{
		{name: "automatic for 16 workers", workers: 16, want: 16},
		{name: "automatic for 128 workers", workers: 128, want: 128},
		{name: "automatic for 256 workers", workers: 256, want: 256},
		{name: "subscription budget", workers: 16, loaded: 2, want: 2},
		{name: "broker fallback", workers: 16, broker: 3, want: 3},
		{name: "environment overrides yaml", workers: 16, loaded: 2, environment: "4", want: 4},
		{name: "environment zero restores automatic", workers: 16, loaded: 2, environment: "0", want: 16},
		{name: "environment zero takes broker fallback", workers: 16, broker: 3, loaded: 2, environment: "0", want: 3},
		{name: "go overrides environment", workers: 16, loaded: 2, environment: "4", explicit: 5, want: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "config.yaml")
				content := fmt.Sprintf("brokerkit:\n  env: test\n  service: prefetch\n  broker:\n    driver: inmem\n    defaultPrefetch: %d\n  topology:\n    policy: declare\n  subscriptions:\n    prefetch-test:\n      topics: [prefetch.a, prefetch.b]\n      concurrency: %d\n      prefetch: %d\n      priorities: [medium]\n      handlerTimeout: 1s\n", tc.broker, tc.workers, tc.loaded)
				require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
				cfg, err := brokerkit.LoadConfig(path)
				require.NoError(t, err)
				if tc.environment != "" {
					t.Setenv("BROKERKIT_SUBSCRIPTIONS_PREFETCH_TEST_PREFETCH", tc.environment)
				}

				permits, started := make(chan struct{}), make(chan int, 2*tc.workers)
				handler := brokerkit.HandlerFunc(func(_ context.Context, event *brokerkit.Event) error {
					var i int
					if err := event.Decode(&i); err != nil {
						return err
					}
					started <- i
					<-permits
					return nil
				})
				client := startScheduling(t, cfg, brokerkit.Subscription{
					Name: "prefetch-test", Topics: []string{"prefetch.a", "prefetch.b"}, Concurrency: tc.workers, Prefetch: tc.explicit,
					Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}, HandlerTimeout: time.Second,
					Handlers: map[string]brokerkit.Handler{"orders.created": handler},
				})
				options := make([]brokerkit.PublishOption, 2*tc.workers)
				for i := range options {
					options[i] = brokerkit.WithTopic([]string{"prefetch.a", "prefetch.b"}[i%2])
				}
				publishScheduling(t, client, options...)
				synctest.Wait()
				require.Len(t, started, tc.want)
				permits <- struct{}{}
				synctest.Wait()
				require.Len(t, started, tc.want+1, "a settled message makes room for one more")
				close(permits)
				synctest.Wait()
				seen := make(map[int]bool)
				for range options {
					seen[<-started] = true
				}
				require.Len(t, seen, len(options), "every message is handled once")
				require.Empty(t, started)
			})
		})
	}
}
