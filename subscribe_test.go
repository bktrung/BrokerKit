package brokerkit

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
)

func TestSubscribeOrderedModeNeedsItsCapability(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		mode     Mode
		caps     driver.Capabilities
		feature  string
		wantMode FeatureMode
	}{
		{"key unavailable", OrderedByKey, driver.Capabilities{OrderedByPartition: true}, "ordered_by_key", FeatureUnavailable},
		{"key native", OrderedByKey, driver.Capabilities{OrderedByKey: true}, "ordered_by_key", FeatureNative},
		{"partition unavailable", OrderedByPartition, driver.Capabilities{OrderedByKey: true}, "ordered_by_partition", FeatureUnavailable},
		{"partition native", OrderedByPartition, driver.Capabilities{OrderedByPartition: true}, "ordered_by_partition", FeatureNative},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			conn := &testConn{caps: tc.caps, info: testBrokerInfo()}
			client, err := New(context.Background(), testClientConfig(t), WithDriver(&testDriver{conn: conn}))
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close(context.Background()) })
			require.Equal(t, tc.wantMode, featureStatus(client.Limits(), tc.feature).Mode)
			runner, err := client.Subscribe(context.Background(), Subscription{
				Name: "orders", Topics: []string{"orders.created"}, Mode: tc.mode, Concurrency: 2,
			})
			if tc.wantMode == FeatureUnavailable {
				require.Nil(t, runner)
				require.ErrorContains(t, err, tc.feature)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.mode, runner.subscription.Mode)
			require.Equal(t, 2, runner.subscription.Concurrency)
		})
	}
}

func TestOrderedByPartitionIsConfigurable(t *testing.T) {
	cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  subscriptions:\n    orders:\n      topics: [orders.created]\n      mode: orderedByPartition\n"))
	require.NoError(t, err)
	require.Equal(t, OrderedByPartition, cfg.Subscriptions["orders"].Mode)
	for _, value := range []string{"orderedByPartition", "ordered_by_partition"} {
		mode, err := parseMode(value)
		require.NoError(t, err)
		require.Equal(t, OrderedByPartition, mode)
	}
}

func TestSubscribeValidationErrors(t *testing.T) {
	t.Run("unsupported_mode", func(t *testing.T) {
		client := newPublishClient(t, &recordingProducer{})
		_, err := client.Subscribe(context.Background(), Subscription{Name: "orders", Topics: []string{"orders.created"}, Mode: Mode(99), Concurrency: 1})
		require.ErrorContains(t, err, "subscriptions.orders.mode")
	})
	for _, tc := range []struct {
		name, env string
		prefetch  int
	}{
		{name: "prefetch_ceiling_config", prefetch: 65536},
		{name: "prefetch_ceiling_env", env: "65536"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.env != "" {
				t.Setenv("BROKERKIT_SUBSCRIPTIONS_ORDERS_PREFETCH", tc.env)
			}
			client := newPublishClient(t, &recordingProducer{})
			_, err := client.Subscribe(context.Background(), Subscription{Name: "orders", Topics: []string{"orders.created"}, Prefetch: tc.prefetch})
			require.EqualError(t, err, "brokerkit: subscriptions.orders.prefetch 65536 must be at most 65535")
		})
	}
	t.Run("unknown_env_key", func(t *testing.T) {
		t.Setenv("BROKERKIT_SUBSCRIPTIONS_ORDERS_HANDLER_TIMEOUT_MS", "5s")
		client := newPublishClient(t, &recordingProducer{})
		_, err := client.Subscribe(context.Background(), Subscription{Name: "orders", Topics: []string{"orders.created"}})
		require.ErrorContains(t, err, "BROKERKIT_SUBSCRIPTIONS_ORDERS_HANDLER_TIMEOUT_MS")
	})
}

func TestSubscribeMergePrecedenceAndDefaults(t *testing.T) {
	t.Run("explicit_go_over_env_and_yaml", func(t *testing.T) {
		t.Setenv("BROKERKIT_SUBSCRIPTIONS_ORDERS_CONCURRENCY", "6")
		cfg, err := LoadConfig(writeConfig(t, `
brokerkit:
  env: test
  service: orders
  broker:
    driver: inmem
  subscriptions:
    orders:
      topics: [orders.created]
      concurrency: 8
      prefetch: 12
`))
		require.NoError(t, err)
		client, err := New(context.Background(), cfg, WithDriver(&testDriver{conn: &testConn{info: testBrokerInfo()}}))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		runner, err := client.Subscribe(context.Background(), Subscription{Name: "orders", Concurrency: 4})
		require.NoError(t, err)
		require.Equal(t, 4, runner.subscription.Concurrency)
		require.Equal(t, 12, runner.subscription.Prefetch)
	})
	t.Run("go_zero_cannot_override_yaml_policy", func(t *testing.T) {
		cfg, err := LoadConfig(writeConfig(t, `
brokerkit:
  env: test
  service: orders
  broker:
    driver: inmem
  subscriptions:
    orders:
      topics: [orders.created]
      unmatchedPolicy: deadletter
      fairness:
        disableDeadlinePromotion: true
`))
		require.NoError(t, err)
		client, err := New(context.Background(), cfg, WithDriver(&testDriver{conn: &testConn{info: testBrokerInfo()}}))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		runner, err := client.Subscribe(context.Background(), Subscription{Name: "orders"})
		require.NoError(t, err)
		require.Equal(t, DeadLetter, runner.subscription.UnmatchedPolicy)
		require.True(t, runner.subscription.Fairness.DisableDeadlinePromotion)
	})
	t.Run("go_built_retry_and_fairness_over_defaults", func(t *testing.T) {
		cfg := Config{
			Env: "test", Service: "orders", Broker: BrokerConfig{Driver: "inmem"},
			Subscriptions: map[string]SubscriptionConfig{
				"orders": {
					Topics:   []string{"orders.created"},
					Retry:    RetryConfig{MaxAttempts: 7},
					Fairness: FairnessConfig{Weights: map[Priority]int{PriorityHigh: 5, PriorityMedium: 2}},
				},
			},
		}
		client, err := New(context.Background(), cfg, WithDriver(&testDriver{conn: &testConn{info: testBrokerInfo()}}))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		runner, err := client.Subscribe(context.Background(), Subscription{Name: "orders"})
		require.NoError(t, err)
		wantRetry := defaultSubscription().Retry
		wantRetry.MaxAttempts = 7
		require.Equal(t, wantRetry, runner.subscription.Retry)
		wantFairness := defaultSubscription().Fairness
		wantFairness.Weights[PriorityHigh] = 5
		wantFairness.Weights[PriorityMedium] = 2
		require.Equal(t, wantFairness, runner.subscription.Fairness)
	})
}

func TestApplySubscriptionEnvironment(t *testing.T) {
	t.Run("stops_in_current_order", func(t *testing.T) {
		name := t.Name()
		clearSubscriptionEnvironment(t, name)
		prefix := subscriptionEnvPrefix(name)
		t.Setenv(envKey(prefix, "topics"), "orders.created")
		t.Setenv(envKey(prefix, "mode"), "invalid-mode")
		t.Setenv(envKey(prefix, "concurrency"), "invalid-concurrency")
		err := applySubscriptionEnvironment(name, &SubscriptionConfig{Mode: OrderedByKey, Concurrency: 9})
		require.ErrorContains(t, err, envKey(prefix, "mode"))
	})

	t.Run("allocates_fairness_maps_lazily", func(t *testing.T) {
		name := t.Name()
		clearSubscriptionEnvironment(t, name)
		t.Setenv(envKey(subscriptionEnvPrefix(name), "fairness.weights.high"), "7")
		cfg := SubscriptionConfig{}
		require.NoError(t, applySubscriptionEnvironment(name, &cfg))
		require.Equal(t, map[Priority]int{PriorityHigh: 7}, cfg.Fairness.Weights)
		require.Nil(t, cfg.Fairness.Budgets)

		name2 := name + "_existing"
		clearSubscriptionEnvironment(t, name2)
		t.Setenv(envKey(subscriptionEnvPrefix(name2), "fairness.weights.high"), "11")
		cfg = SubscriptionConfig{Fairness: FairnessConfig{Weights: map[Priority]int{PriorityLow: 3}}}
		require.NoError(t, applySubscriptionEnvironment(name2, &cfg))
		require.Equal(t, map[Priority]int{PriorityLow: 3, PriorityHigh: 11}, cfg.Fairness.Weights)
		require.Nil(t, cfg.Fairness.Budgets)

		name3 := name + "_budget"
		clearSubscriptionEnvironment(t, name3)
		t.Setenv(envKey(subscriptionEnvPrefix(name3), "fairness.budgets.medium"), "2s")
		cfg = SubscriptionConfig{}
		require.NoError(t, applySubscriptionEnvironment(name3, &cfg))
		require.Nil(t, cfg.Fairness.Weights)
		require.Equal(t, map[Priority]time.Duration{PriorityMedium: 2 * time.Second}, cfg.Fairness.Budgets)
	})

	t.Run("unknown_renamed_and_boundary_keys", func(t *testing.T) {
		for _, tc := range []struct {
			name, suffix, val string
			wantContains      []string
			notContains       string
		}{
			{name: "unknown", suffix: "CONCURENCY", val: "8", wantContains: []string{"CONCURENCY"}},
			{name: "renamed_aging_enabled", suffix: "FAIRNESS_AGING_ENABLED", val: "true", wantContains: []string{"FAIRNESS_AGING_ENABLED", "FAIRNESS_DISABLE_DEADLINE_PROMOTION=false"}},
			{name: "old_disable_aging", suffix: "FAIRNESS_DISABLE_AGING", val: "true", wantContains: []string{"FAIRNESS_DISABLE_AGING", "FAIRNESS_DISABLE_DEADLINE_PROMOTION"}},
			{name: "doubled_underscore", suffix: "_CONCURRENCY", val: "8", wantContains: []string{"_CONCURRENCY"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				subName := t.Name()
				clearSubscriptionEnvironment(t, subName)
				prefix := subscriptionEnvPrefix(subName)
				t.Setenv(prefix+tc.suffix, tc.val)
				cfg := SubscriptionConfig{}
				err := applySubscriptionEnvironment(subName, &cfg)
				require.Error(t, err)
				for _, s := range tc.wantContains {
					require.ErrorContains(t, err, prefix+tc.suffix)
					require.ErrorContains(t, err, s)
				}
				require.False(t, cfg.Fairness.DisableDeadlinePromotion)
			})
		}
		name := t.Name() + "_sorted"
		clearSubscriptionEnvironment(t, name)
		prefix := subscriptionEnvPrefix(name)
		first, later := prefix+"AAA_CONCURENCY", prefix+"ZZZ_CONCURENCY"
		t.Setenv(later, "8")
		t.Setenv(first, "9")
		err := applySubscriptionEnvironment(name, &SubscriptionConfig{})
		require.ErrorContains(t, err, first)
		require.NotContains(t, err.Error(), later)
	})

	t.Run("accepts_deadline_promotion_and_per_priority_keys", func(t *testing.T) {
		name := t.Name()
		clearSubscriptionEnvironment(t, name)
		prefix := subscriptionEnvPrefix(name)
		t.Setenv(prefix+"FAIRNESS_DISABLE_DEADLINE_PROMOTION", "true")
		for k, v := range map[string]int{"fairness.weights.high": 5, "fairness.weights.medium": 6, "fairness.weights.low": 7} {
			t.Setenv(envKey(prefix, k), strconv.Itoa(v))
		}
		cfg := SubscriptionConfig{}
		require.NoError(t, applySubscriptionEnvironment(name, &cfg))
		require.True(t, cfg.Fairness.DisableDeadlinePromotion)
		require.Equal(t, map[Priority]int{PriorityHigh: 5, PriorityMedium: 6, PriorityLow: 7}, cfg.Fairness.Weights)
	})

	t.Run("accepts_shared_prefix_variable", func(t *testing.T) {
		clearSubscriptionEnvironment(t, "orders")
		clearSubscriptionEnvironment(t, "ordersRetry")
		t.Setenv("BROKERKIT_SUBSCRIPTIONS_ORDERS_RETRY_MAX_ATTEMPTS", "3")
		var orders, ordersRetry SubscriptionConfig
		require.NoError(t, applySubscriptionEnvironment("orders", &orders))
		require.Equal(t, 3, orders.Retry.MaxAttempts)
		require.NoError(t, applySubscriptionEnvironment("ordersRetry", &ordersRetry))
		require.Zero(t, ordersRetry.Retry.MaxAttempts)
	})
}

func clearSubscriptionEnvironment(t *testing.T, name string) {
	t.Helper()
	keys := []string{
		"topics", "mode", "concurrency", "prefetch", "priorities",
		"handlerTimeout", "unmatchedPolicy", "fairness.retryWeightDivisor",
		"fairness.prefetchFactor", "fairness.disableDeadlinePromotion",
		"fairness.weights.high", "fairness.weights.medium", "fairness.weights.low",
		"fairness.budgets.high", "fairness.budgets.medium", "fairness.budgets.low",
		"retry.maxAttempts", "retry.initialInterval", "retry.multiplier",
		"retry.maxInterval", "retry.tiers",
	}
	prefix := subscriptionEnvPrefix(name)
	for _, key := range keys {
		full := envKey(prefix, key)
		prev, existed := os.LookupEnv(full)
		_ = os.Unsetenv(full)
		t.Cleanup(func() {
			if existed {
				_ = os.Setenv(full, prev)
			} else {
				_ = os.Unsetenv(full)
			}
		})
	}
}

func TestUnmatchedDiscardReasonIsNotDeathReason(t *testing.T) {
	discarded := Discarded{Reason: DiscardUnmatched}
	require.Equal(t, DiscardUnmatched, discarded.Reason)
	require.NotEqual(t, ReasonTerminal, DeathReason(discarded.Reason))
}

func TestTerminalNotificationsPreserveBoundedContextAndPanicRecovery(t *testing.T) {
	t.Parallel()
	observed := make(chan bool, 1)
	runner := &Runner{subscription: Subscription{
		OnDeadLetter: func(ctx context.Context, _ DeadLettered) {
			deadline, hasDeadline := ctx.Deadline()
			observed <- hasDeadline && time.Until(deadline) > 0 && time.Until(deadline) <= terminalNotificationTimeout
		},
	}}
	runnerNotifyDeadLetter(runner, context.Background(), DeadLettered{Reason: ReasonTerminal})
	require.True(t, waitCh(t, observed, time.Second, "terminal notification"))

	panicStarted := make(chan struct{})
	runner.subscription.OnDeadLetter = func(context.Context, DeadLettered) {
		close(panicStarted)
		panic("notification panic")
	}
	runnerNotifyDeadLetter(runner, context.Background(), DeadLettered{Reason: ReasonTerminal})
	waitSignal(t, panicStarted, time.Second, "panic notification did not start")
}

func testBrokerInfo() driver.BrokerInfo {
	return driver.BrokerInfo{Kind: "test", Version: "1"}
}
