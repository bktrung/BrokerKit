package brokerkit

import (
	"context"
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
			client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{caps: tc.caps}))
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
	const tooHigh = "brokerkit: subscriptions.orders.prefetch 65536 must be at most 65535"
	for _, tc := range []struct {
		name, envKey, envValue string
		sub                    Subscription
		wantErr                string
	}{
		{"unsupported mode", "", "", Subscription{Mode: Mode(99)}, "subscriptions.orders.mode"},
		{"prefetch over the ceiling", "", "", Subscription{Prefetch: 65536}, tooHigh},
		{"prefetch over the ceiling from the environment", "PREFETCH", "65536", Subscription{}, tooHigh},
		{"unknown environment key", "HANDLER_TIMEOUT_MS", "5s", Subscription{}, "BROKERKIT_SUBSCRIPTIONS_ORDERS_HANDLER_TIMEOUT_MS"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.envKey != "" {
				t.Setenv("BROKERKIT_SUBSCRIPTIONS_ORDERS_"+tc.envKey, tc.envValue)
			}
			tc.sub.Name, tc.sub.Topics = "orders", []string{"orders.created"}
			_, err := newPublishClient(t, &recordingProducer{}).Subscribe(context.Background(), tc.sub)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestSubscribeMergePrecedenceAndDefaults(t *testing.T) {
	subscribe := func(t *testing.T, cfg Config, sub Subscription) Subscription {
		t.Helper()
		client, err := New(context.Background(), cfg, WithDriver(&stubDriver{}))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		sub.Name = "orders"
		runner, err := client.Subscribe(context.Background(), sub)
		require.NoError(t, err)
		return runner.subscription
	}
	t.Run("Go over environment over YAML", func(t *testing.T) {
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
      unmatchedPolicy: deadletter
      fairness:
        disableDeadlinePromotion: true
`))
		require.NoError(t, err)
		require.Equal(t, 4, subscribe(t, cfg, Subscription{Concurrency: 4}).Concurrency)

		// A Go zero value does not count as chosen, so everything else comes from below it.
		got := subscribe(t, cfg, Subscription{})
		require.Equal(t, 6, got.Concurrency)
		require.Equal(t, 12, got.Prefetch)
		require.Equal(t, DeadLetter, got.UnmatchedPolicy)
		require.True(t, got.Fairness.DisableDeadlinePromotion)
	})
	t.Run("partial retry and fairness over defaults", func(t *testing.T) {
		got := subscribe(t, Config{
			Env: "test", Service: "orders", Broker: BrokerConfig{Driver: "inmem"},
			Subscriptions: map[string]SubscriptionConfig{"orders": {
				Topics:   []string{"orders.created"},
				Retry:    RetryConfig{MaxAttempts: 7},
				Fairness: FairnessConfig{Weights: map[Priority]int{PriorityHigh: 5, PriorityMedium: 2}},
			}},
		}, Subscription{})
		want := defaultSubscription()
		want.Retry.MaxAttempts = 7
		want.Fairness.Weights[PriorityHigh], want.Fairness.Weights[PriorityMedium] = 5, 2
		require.Equal(t, want.Retry, got.Retry)
		require.Equal(t, want.Fairness, got.Fairness)
	})
}

func TestApplySubscriptionEnvironment(t *testing.T) {
	t.Run("stops_in_current_order", func(t *testing.T) {
		name := t.Name()
		prefix := subscriptionEnvPrefix(name)
		t.Setenv(envKey(prefix, "topics"), "orders.created")
		t.Setenv(envKey(prefix, "mode"), "invalid-mode")
		t.Setenv(envKey(prefix, "concurrency"), "invalid-concurrency")
		err := applySubscriptionEnvironment(name, &SubscriptionConfig{Mode: OrderedByKey, Concurrency: 9})
		require.ErrorContains(t, err, envKey(prefix, "mode"))
	})

	// A map the environment does not touch stays nil, so it does not hide the YAML value.
	t.Run("allocates_fairness_maps_lazily", func(t *testing.T) {
		for i, tc := range []struct {
			key, value string
			cfg, want  FairnessConfig
		}{
			{"fairness.weights.high", "7", FairnessConfig{}, FairnessConfig{Weights: map[Priority]int{PriorityHigh: 7}}},
			{"fairness.weights.high", "11", FairnessConfig{Weights: map[Priority]int{PriorityLow: 3}}, FairnessConfig{Weights: map[Priority]int{PriorityLow: 3, PriorityHigh: 11}}},
			{"fairness.budgets.medium", "2s", FairnessConfig{}, FairnessConfig{Budgets: map[Priority]time.Duration{PriorityMedium: 2 * time.Second}}},
		} {
			name := t.Name() + strconv.Itoa(i)
			t.Setenv(envKey(subscriptionEnvPrefix(name), tc.key), tc.value)
			cfg := SubscriptionConfig{Fairness: tc.cfg}
			require.NoError(t, applySubscriptionEnvironment(name, &cfg))
			require.Equal(t, tc.want, cfg.Fairness)
		}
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
		t.Setenv("BROKERKIT_SUBSCRIPTIONS_ORDERS_RETRY_MAX_ATTEMPTS", "3")
		var orders, ordersRetry SubscriptionConfig
		require.NoError(t, applySubscriptionEnvironment("orders", &orders))
		require.Equal(t, 3, orders.Retry.MaxAttempts)
		require.NoError(t, applySubscriptionEnvironment("ordersRetry", &ordersRetry))
		require.Zero(t, ordersRetry.Retry.MaxAttempts)
	})
}
