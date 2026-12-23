package brokerkit

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func validateConfiguredConfig(cfg Config) error { return validateConfig(cfg, cfg.Broker.Driver, nil) }

func validValidationConfig() Config {
	cfg := defaultConfig()
	cfg.Env, cfg.Service, cfg.Broker.Driver = "test", "orders", "inmem"
	cfg.Subscriptions = map[string]SubscriptionConfig{
		"orders": {
			Topics:         []string{"orders"},
			Concurrency:    1,
			Prefetch:       64,
			Priorities:     []Priority{PriorityMedium},
			Retry:          RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Second}},
			HandlerTimeout: time.Second,
		},
	}
	return cfg
}

func withRetry(sub SubscriptionConfig, retry RetryConfig) SubscriptionConfig {
	sub.Retry = retry
	return sub
}

func withPriorities(sub SubscriptionConfig, priorities []Priority) SubscriptionConfig {
	sub.Priorities = priorities
	return sub
}

func invalidRetryValueCases() []struct {
	name, field string
	set         func(*RetryConfig)
} {
	return []struct {
		name, field string
		set         func(*RetryConfig)
	}{
		{"negative initial interval", "initialInterval", func(c *RetryConfig) { c.InitialInterval = -time.Second }},
		{"negative multiplier", "multiplier", func(c *RetryConfig) { c.Multiplier = -1 }},
		{"nan multiplier", "multiplier", func(c *RetryConfig) { c.Multiplier = math.NaN() }},
		{"pos inf multiplier", "multiplier", func(c *RetryConfig) { c.Multiplier = math.Inf(1) }},
		{"neg inf multiplier", "multiplier", func(c *RetryConfig) { c.Multiplier = math.Inf(-1) }},
		{"negative max interval", "maxInterval", func(c *RetryConfig) { c.MaxInterval = -time.Second }},
		{"negative retry tier", "tiers", func(c *RetryConfig) { c.Tiers = []time.Duration{-time.Second} }},
		{"tier past longest delay", "longest retry delay", func(c *RetryConfig) { c.Tiers = []time.Duration{maxRetryDelay + time.Millisecond} }},
		{"backoff past longest delay", "longest retry delay", func(c *RetryConfig) {
			c.MaxAttempts, c.Tiers, c.InitialInterval, c.Multiplier, c.MaxInterval = 3, nil, 30*24*time.Hour, 1, 0
		}},
	}
}

func TestLoadConfigStrictUnknownKeys(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, key, yaml string
	}{
		{"root unknown", "unknown", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  unknown: true\n"},
		{"broker nested unknown", "broker.kafka.typo", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: kafka\n    kafka:\n      typo: true\n"},
		{"fairness nested unknown", "deadlinePromotionEnbaled", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  subscriptions:\n    orders:\n      topics: [orders]\n      fairness:\n        deadlinePromotionEnbaled: false\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := LoadConfig(writeConfig(t, tc.yaml))
			require.ErrorContains(t, err, tc.key)
		})
	}
}

func TestLoadConfigParsingAndDefaults(t *testing.T) {
	t.Parallel()
	t.Run("kafka flattens options and keeps compatible defaults", func(t *testing.T) {
		t.Parallel()
		cfg, err := LoadConfig(writeConfig(t, `
brokerkit:
  env: test
  service: orders
  broker:
    driver: kafka
    endpoints: [kafka://broker:9092]
    connectTimeout: 4s
    kafka:
      compression: lz4
      sessionTimeout: 60s
      maxExpectedInstances: "3"
`))
		require.NoError(t, err)
		require.Equal(t, "lz4", cfg.Broker.DriverOptions["kafka.compression"])
		require.Equal(t, "3", cfg.Broker.DriverOptions["kafka.maxExpectedInstances"])
		require.Equal(t, 4*time.Second, cfg.Broker.ConnectTimeout)
		// A nonzero default would start bounding Close for callers who never asked for it.
		require.Zero(t, cfg.Lifecycle.ConsumerDrainTimeout)
		require.Equal(t, []string{"kafka://broker:9092"}, cfg.Broker.Endpoints)
		require.Equal(t, TopologyVerify, cfg.Topology.Policy)
		require.Equal(t, 1024*1024, cfg.Codec.MaxBodyBytes)
	})
	t.Run("bare kafka uses compatible rebalance drain default", func(t *testing.T) {
		t.Parallel()
		cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: kafka\n    endpoints: [kafka://broker:9092]\n"))
		require.NoError(t, err)
		require.Equal(t, 25*time.Second, cfg.Lifecycle.RebalanceDrainTimeout)
	})
	t.Run("rabbitmq management port flattened", func(t *testing.T) {
		t.Parallel()
		cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: rabbitmq\n    endpoints: [amqp://broker:5672/]\n    rabbitmq:\n      managementPort: 18080\n"))
		require.NoError(t, err)
		require.Equal(t, "18080", cfg.Broker.DriverOptions["rabbitmq.managementPort"])
	})
	t.Run("subscription decoding and fairness map merge", func(t *testing.T) {
		t.Parallel()
		cfg, err := LoadConfig(writeConfig(t, `
brokerkit:
  env: test
  service: orders
  broker:
    driver: inmem
  subscriptions:
    orders:
      topics: [com.za.order.created]
      mode: orderedByKey
      unmatchedPolicy: deadletter
      retry:
        tiers: [1s, 5s]
      fairness:
        weights: {high: 8}
        budgets: {high: 2s}
`))
		require.NoError(t, err)
		sub := cfg.Subscriptions["orders"]
		require.Equal(t, OrderedByKey, sub.Mode)
		require.Equal(t, DeadLetter, sub.UnmatchedPolicy)
		require.Equal(t, 5*time.Second, sub.Retry.DelayFor(3))
		defaults := defaultSubscription().Fairness
		require.Equal(t, 8, sub.Fairness.Weights[PriorityHigh])
		require.Equal(t, defaults.Weights[PriorityMedium], sub.Fairness.Weights[PriorityMedium])
		require.Equal(t, 2*time.Second, sub.Fairness.Budgets[PriorityHigh])
		require.Equal(t, defaults.Budgets[PriorityMedium], sub.Fairness.Budgets[PriorityMedium])
		require.Equal(t, defaultConfig().Broker.DefaultPrefetch, sub.Prefetch)
		require.Equal(t, cfg, normalizeConfig(cfg))
	})
	t.Run("broker defaultPrefetch fallback", func(t *testing.T) {
		t.Parallel()
		cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n    defaultPrefetch: 128\n  subscriptions:\n    orders:\n      topics: [orders]\n"))
		require.NoError(t, err)
		require.Equal(t, 128, cfg.Subscriptions["orders"].Prefetch)
	})
}

func TestLoadConfigEnvOverrides(t *testing.T) {
	t.Setenv("BROKERKIT_ENV", "environment")
	t.Setenv("BROKERKIT_BROKER_ENDPOINTS", "amqp://a, amqp://b,, ")
	cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: yaml\n  service: orders\n  broker:\n    driver: inmem\n"))
	require.NoError(t, err)
	require.Equal(t, "environment", cfg.Env)
	require.Equal(t, []string{"amqp://a", "amqp://b"}, cfg.Broker.Endpoints)
}

func TestLoadConfigValidationErrors(t *testing.T) {
	t.Parallel()
	const maxOrderedPrefetch = maxOrderedBufferEntries / 1024
	for _, tc := range []struct {
		name, yaml, want string
		wantExact        bool
	}{
		{"unsupported mode", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  subscriptions:\n    orders:\n      topics: [orders.created]\n      mode: invalid\n", "unsupported mode", false},
		{"nested priorities", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  subscriptions:\n    orders:\n      topics: [orders.created]\n      priorities: [[high, low]]\n", "cannot unmarshal", false},
		{"environment spelling of mode", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  subscriptions:\n    orders:\n      topics: [orders.created]\n      mode: ordered_by_key\n", `unsupported mode "ordered_by_key"`, false},
		{"environment spelling of unmatched policy", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  subscriptions:\n    orders:\n      topics: [orders.created]\n      unmatchedPolicy: DeadLetter\n", `unsupported unmatched policy "DeadLetter"`, false},
		{"empty topics", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  subscriptions:\n    orders: {}\n", "subscriptions.orders.topics", false},
		{"prefetch above ceiling", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  subscriptions:\n    orders:\n      topics: [orders]\n      prefetch: 65536\n", "brokerkit: subscriptions.orders.prefetch 65536 must be at most 65535", true},
		{"ordered buffer above bound", fmt.Sprintf("brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  subscriptions:\n    orders:\n      topics: [orders]\n      mode: orderedByKey\n      concurrency: 1024\n      prefetch: %d\n", maxOrderedPrefetch+1), fmt.Sprintf("brokerkit: subscriptions.orders: ordered mode needs concurrency x prefetch at most %d, got 1024 x %d", maxOrderedBufferEntries, maxOrderedPrefetch+1), true},
		{"unknown fairness priority", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  subscriptions:\n    orders:\n      topics: [orders]\n      fairness:\n        weights: {bogus: 99}\n", "fairness.weights.bogus", false},
		{"rabbit tls scheme mismatch", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: rabbitmq\n    endpoints: [amqp://broker:5672/]\n    tls:\n      enabled: true\n", "amqps://", false},
		{"kafka drain too long", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: kafka\n    endpoints: [kafka://broker:9092]\n  lifecycle:\n    rebalanceDrainTimeout: 30s\n", "rebalanceDrainTimeout", false},
		{"kafka malformed sessionTimeout", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: kafka\n    endpoints: [kafka://broker:9092]\n    kafka:\n      sessionTimeout: garbage\n", "sessionTimeout", false},
		{"rabbit malformed consumerTimeout", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: rabbitmq\n    endpoints: [amqp://broker:5672/]\n    rabbitmq:\n      consumerTimeout: garbage\n", "consumerTimeout", false},
		{"rabbit short consumerTimeout", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: rabbitmq\n    endpoints: [amqp://broker:5672/]\n    rabbitmq:\n      consumerTimeout: 10s\n  subscriptions:\n    orders:\n      topics: [orders]\n", "consumerTimeout", false},
		{"explicit yaml concurrency zero", "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  subscriptions:\n    orders:\n      topics: [orders.created]\n      concurrency: 0\n", "concurrency", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := LoadConfig(writeConfig(t, tc.yaml))
			if tc.wantExact {
				require.EqualError(t, err, tc.want)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
		})
	}
	t.Run("bounds at ceiling accepted", func(t *testing.T) {
		t.Parallel()
		cfg, err := LoadConfig(writeConfig(t, fmt.Sprintf("brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  subscriptions:\n    orders:\n      topics: [orders]\n      prefetch: 65535\n    ord:\n      topics: [ord]\n      mode: orderedByKey\n      concurrency: 1024\n      prefetch: %d\n", maxOrderedPrefetch)))
		require.NoError(t, err)
		require.Equal(t, 65535, cfg.Subscriptions["orders"].Prefetch)
		require.Equal(t, maxOrderedPrefetch, cfg.Subscriptions["ord"].Prefetch)
	})
}

func TestLoadConfigSecurityAndProdRules(t *testing.T) {
	t.Parallel()
	t.Run("rabbitmq prod requires quorum", func(t *testing.T) {
		t.Parallel()
		for _, qt := range []string{"", "garbage"} {
			_, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: prod\n  service: orders\n  broker:\n    driver: rabbitmq\n    endpoints: [amqp://broker:5672/]\n    rabbitmq:\n      queueType: "+qt+"\n"))
			require.ErrorContains(t, err, "queueType")
		}
		_, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: prod\n  service: orders\n  broker:\n    driver: rabbitmq\n    endpoints: [amqp://broker:5672/]\n"))
		require.ErrorContains(t, err, "queueType")
		_, err = LoadConfig(writeConfig(t, "brokerkit:\n  env: prod\n  service: orders\n  broker:\n    driver: rabbitmq\n    endpoints: [amqp://broker:5672/]\n    rabbitmq:\n      queueType: quorum\n"))
		require.NoError(t, err)
	})
	t.Run("network drivers require endpoints", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			drv     string
			wantErr bool
		}{
			{"kafka", true},
			{"rabbitmq", true},
			{"inmem", false},
		} {
			cfg := validValidationConfig()
			cfg.Broker.Driver = tc.drv
			err := validateConfiguredConfig(cfg)
			if tc.wantErr {
				require.ErrorContains(t, err, "broker.endpoints")
			} else {
				require.NoError(t, err)
			}
		}
	})
	t.Run("rejects production aliases", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			env     string
			wantErr bool
		}{
			{"prod", false},
			{"production", true},
			{"Production", true},
			{"PROD", true},
			{"Prod", true},
			{"prd", true},
			{"staging", false},
			{"dev", false},
			{"prod/us", true},
			{"prod.us", true},
			{"staging-eu", false},
		} {
			cfg := validValidationConfig()
			cfg.Env, cfg.Broker.Driver, cfg.Broker.Endpoints = tc.env, "kafka", []string{"kafka://broker:9092"}
			err := validateConfiguredConfig(cfg)
			if tc.wantErr {
				require.ErrorContains(t, err, tc.env)
				require.ErrorContains(t, err, "prod")
			} else {
				require.NoError(t, err)
			}
		}
	})
	t.Run("production SASL requires TLS", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			env, sasl string
			tls, err  bool
		}{
			{"prod", "plain", false, true},
			{"prod", "plain", true, false},
			{"prod", "", false, false},
			{"staging", "plain", false, false},
		} {
			cfg := validValidationConfig()
			cfg.Env, cfg.Broker.Driver, cfg.Broker.Endpoints = tc.env, "kafka", []string{"kafka://broker:9092"}
			cfg.Broker.SASL.Mechanism, cfg.Broker.TLS.Enabled = tc.sasl, tc.tls
			err := validateConfiguredConfig(cfg)
			if tc.err {
				require.ErrorContains(t, err, "broker.sasl.mechanism")
				require.ErrorContains(t, err, "broker.tls.enabled")
			} else {
				require.NoError(t, err)
			}
		}
	})
	t.Run("rabbitmq TLS requires amqps", func(t *testing.T) {
		t.Parallel()
		cfg := validValidationConfig()
		cfg.Broker.Driver, cfg.Broker.Endpoints, cfg.Broker.TLS.Enabled = "rabbitmq", []string{"amqps://broker:5671/"}, true
		require.NoError(t, validateConfiguredConfig(cfg))
		cfg.Broker.Endpoints = []string{"amqp://broker:5672/"}
		require.ErrorContains(t, validateConfiguredConfig(cfg), "amqps://")
	})
}

func TestValidateConfigAndSubscriptionBoundaries(t *testing.T) {
	t.Parallel()
	require.Equal(t, Unordered, Mode(0))
	require.Equal(t, Ignore, UnmatchedPolicy(0))

	t.Run("kafka timeout bounds", func(t *testing.T) {
		t.Parallel()
		cfg := validValidationConfig()
		cfg.Broker.Driver, cfg.Broker.Endpoints = "kafka", []string{"kafka://broker:9092"}
		cfg.Broker.DriverOptions = map[string]string{"kafka.rebalanceTimeout": "10s"}
		cfg.Lifecycle.RebalanceDrainTimeout = 25 * time.Second
		err := validateConfiguredConfig(cfg)
		for _, want := range []string{"kafka.rebalanceTimeout", "10s", "45s", "25s"} {
			require.ErrorContains(t, err, want)
		}
		cfg.Broker.DriverOptions = nil
		cfg.Lifecycle.RebalanceDrainTimeout = 27 * time.Second
		require.NoError(t, validateConfiguredConfig(cfg))
	})

	t.Run("rabbitmq consumerTimeout boundary", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name    string
			ht, ct  time.Duration
			wantErr bool
		}{
			{"overflow", 1 << 62, 90 * time.Second, true},
			{"exact boundary", time.Second + time.Nanosecond, 3*time.Second + 3*time.Nanosecond, false},
			{"one ns below", time.Second + time.Nanosecond, 3*time.Second + 2*time.Nanosecond, true},
			{"negative", time.Second, -time.Nanosecond, true},
		} {
			cfg := validValidationConfig()
			cfg.Broker.Driver, cfg.Broker.Endpoints = "rabbitmq", []string{"amqp://broker:5672/"}
			cfg.Broker.DriverOptions = map[string]string{"rabbitmq.consumerTimeout": tc.ct.String()}
			cfg.Lifecycle.DrainTimeout = tc.ht + time.Nanosecond
			sub := cfg.Subscriptions["orders"]
			sub.HandlerTimeout = tc.ht
			cfg.Subscriptions["orders"] = sub
			for _, err := range []error{validateConfiguredConfig(cfg), validateSubscription(cfg, cfg.Broker.Driver, "orders", sub)} {
				if tc.wantErr {
					require.EqualError(t, err, "brokerkit: broker.rabbitmq.consumerTimeout must be at least subscriptions.orders.handlerTimeout x 3")
				} else {
					require.NoError(t, err)
				}
			}
		}
	})

	t.Run("invalid retry values", func(t *testing.T) {
		for _, tc := range invalidRetryValueCases() {
			cfg := validValidationConfig()
			sub := cfg.Subscriptions["orders"]
			tc.set(&sub.Retry)
			cfg.Subscriptions["orders"] = sub
			require.ErrorContains(t, validateConfiguredConfig(cfg), tc.field, tc.name)
			require.ErrorContains(t, validateSubscription(cfg, cfg.Broker.Driver, "orders", sub), tc.field, tc.name)
		}
	})

	t.Run("shared subscription rejections", func(t *testing.T) {
		for _, tc := range []struct {
			name, want string
			set        func(*SubscriptionConfig)
		}{
			{"duplicate topic", "name the same topic", func(s *SubscriptionConfig) { s.Topics = []string{"orders", "orders"} }},
			{"versioned duplicate topic", "name the same topic", func(s *SubscriptionConfig) { s.Topics = []string{"orders", "orders.v2"} }},
			{"negative budget", "fairness.budgets", func(s *SubscriptionConfig) {
				s.Fairness.Budgets = map[Priority]time.Duration{PriorityMedium: -time.Second}
			}},
			{"negative retry weight divisor", "retryWeightDivisor", func(s *SubscriptionConfig) { s.Fairness.RetryWeightDivisor = -1 }},
			{"negative prefetch factor", "prefetchFactor", func(s *SubscriptionConfig) { s.Fairness.PrefetchFactor = -1 }},
			{"overflowing prefetch factor", "prefetch 65536", func(s *SubscriptionConfig) { s.Prefetch, s.Fairness.PrefetchFactor = 0, int(^uint(0)>>1) }},
			{"ordered buffer too large", "ordered mode", func(s *SubscriptionConfig) { s.Mode, s.Concurrency, s.Prefetch = OrderedByKey, 1024, maxPrefetch }},
			{"invalid mode", "subscriptions.orders.mode", func(s *SubscriptionConfig) { s.Mode = Mode(99) }},
			{"invalid unmatched policy", "subscriptions.orders.unmatchedPolicy", func(s *SubscriptionConfig) { s.UnmatchedPolicy = UnmatchedPolicy(99) }},
		} {
			cfg := validValidationConfig()
			sub := cfg.Subscriptions["orders"]
			tc.set(&sub)
			cfg.Subscriptions["orders"] = sub
			require.ErrorContains(t, validateConfig(cfg, cfg.Broker.Driver, nil), tc.want, tc.name)
			require.ErrorContains(t, validateSubscription(cfg, cfg.Broker.Driver, "orders", sub), tc.want, tc.name)
		}
	})

	t.Run("subscription names", func(t *testing.T) {
		cfg := validValidationConfig()
		sub := cfg.Subscriptions["orders"]
		// With a dot allowed, topic "orders.created" with subscription "worker" and topic "orders"
		// with subscription "created.worker" would name one queue.
		for _, name := range []string{"created.worker", "billing/worker", "billing worker"} {
			require.ErrorContains(t, validateSubscription(cfg, cfg.Broker.Driver, name, sub), name)
		}
		for _, name := range []string{"billing-worker", "billing_worker", "Worker2"} {
			require.NoError(t, validateSubscription(cfg, cfg.Broker.Driver, name, sub))
		}
	})

	t.Run("lifecycle and codec bounds", func(t *testing.T) {
		for _, set := range []func(*LifecycleConfig){
			func(c *LifecycleConfig) { c.DrainTimeout = -time.Second },
			func(c *LifecycleConfig) { c.HandlerGrace = -time.Second },
			func(c *LifecycleConfig) { c.ConsumerDrainTimeout = -time.Second },
			func(c *LifecycleConfig) { c.CloseTimeout = -time.Second },
			func(c *LifecycleConfig) { c.RebalanceDrainTimeout = -time.Second },
		} {
			cfg := validValidationConfig()
			cfg.Subscriptions = nil
			set(&cfg.Lifecycle)
			require.ErrorContains(t, validateConfiguredConfig(cfg), "lifecycle")
		}
		cfg := validValidationConfig()
		cfg.Lifecycle.DrainTimeout = 0
		require.ErrorContains(t, validateConfiguredConfig(cfg), "drainTimeout")
		require.ErrorContains(t, validateSubscription(cfg, cfg.Broker.Driver, "orders", cfg.Subscriptions["orders"]), "drainTimeout")
		for _, v := range []int{0, -1} {
			cfg = validValidationConfig()
			cfg.Codec.MaxHeaderBytes = v
			require.EqualError(t, validateConfiguredConfig(cfg), "brokerkit: codec.maxHeaderBytes must be positive")
		}
	})

	t.Run("invalid priority lists", func(t *testing.T) {
		for _, tc := range []struct {
			want string
			set  func(*Config)
		}{
			{"topology.priorities", func(c *Config) { c.Topology.Priorities = nil }},
			{"topology.priorities", func(c *Config) { c.Topology.Priorities = []Priority{Priority(99)} }},
			{"topology.priorities", func(c *Config) { c.Topology.Priorities = []Priority{PriorityHigh, PriorityHigh} }},
			{"subscriptions.orders.priorities", func(c *Config) { c.Subscriptions["orders"] = withPriorities(c.Subscriptions["orders"], nil) }},
			{"subscriptions.orders.priorities", func(c *Config) {
				c.Subscriptions["orders"] = withPriorities(c.Subscriptions["orders"], []Priority{Priority(99)})
			}},
			{"subscriptions.orders.priorities", func(c *Config) {
				c.Subscriptions["orders"] = withPriorities(c.Subscriptions["orders"], []Priority{PriorityMedium, PriorityMedium})
			}},
		} {
			cfg := validValidationConfig()
			tc.set(&cfg)
			require.ErrorContains(t, validateConfiguredConfig(cfg), tc.want)
		}
	})
}

func TestRetryDelayAndSafety(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cfg     RetryConfig
		attempt int
		want    time.Duration
	}{
		{"negative initial interval", RetryConfig{InitialInterval: -time.Second, Multiplier: 2}, 3, 4 * time.Second},
		{"zero initial interval", RetryConfig{Multiplier: 2}, 2, 2 * time.Second},
		{"zero multiplier", RetryConfig{InitialInterval: time.Second}, 3, 25 * time.Second},
		{"explicit tiers", RetryConfig{Tiers: []time.Duration{time.Second, 3 * time.Second, 9 * time.Second}}, 2, 3 * time.Second},
		{"beyond tier count", RetryConfig{Tiers: []time.Duration{time.Second, 3 * time.Second}}, 5, 3 * time.Second},
	} {
		require.Equal(t, tc.want, tc.cfg.DelayFor(tc.attempt), tc.name)
	}
	for _, tc := range []struct {
		name                            string
		retry                           RetryConfig
		attempt                         int
		wantZero, wantOverflow, wantErr bool
		wantSubstr                      string
	}{
		{"explicit growing multiplier", RetryConfig{MaxAttempts: 20, InitialInterval: time.Second, Multiplier: 5}, 16, false, true, true, "exceeds the longest retry delay"},
		{"default multiplier", RetryConfig{MaxAttempts: 20, InitialInterval: time.Second}, 16, false, true, true, "exceeds the longest retry delay"},
		{"default initial interval", RetryConfig{MaxAttempts: 20, Multiplier: 5}, 16, false, true, true, "exceeds the longest retry delay"},
		{"large initial interval", RetryConfig{MaxAttempts: 20, InitialInterval: 1 << 62, Multiplier: 2}, 2, false, true, true, "exceeds the longest retry delay"},
		{"shrinking ns", RetryConfig{MaxAttempts: 20, InitialInterval: 100 * time.Nanosecond, Multiplier: .5}, 19, true, false, true, ""},
		{"shrinking us", RetryConfig{MaxAttempts: 20, InitialInterval: time.Microsecond, Multiplier: .1}, 19, true, false, true, ""},
		{"shrinking with cap", RetryConfig{MaxAttempts: 20, InitialInterval: 100 * time.Nanosecond, Multiplier: .5, MaxInterval: time.Second}, 8, true, false, true, ""},
		{"default retry", defaultSubscription().Retry, 20, false, false, false, ""},
		{"implicit defaults before overflow", RetryConfig{MaxAttempts: 4}, 3, false, false, false, ""},
		{"explicit tiers no max", RetryConfig{MaxAttempts: 20, Multiplier: 5, Tiers: []time.Duration{time.Second, 2 * time.Second}}, 16, false, false, false, ""},
		{"no retries", RetryConfig{MaxAttempts: 1, Multiplier: 5}, 1, false, false, false, ""},
		{"decaying multiplier", RetryConfig{MaxAttempts: 20, InitialInterval: time.Second, Multiplier: .5}, 20, false, false, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.retry.DelayFor(tc.attempt)
			if tc.wantOverflow {
				require.Equal(t, time.Duration(math.MaxInt64), got)
			} else {
				require.Equal(t, tc.wantZero, got == 0)
			}
			cfg := validValidationConfig()
			cfg.Subscriptions["orders"] = withRetry(cfg.Subscriptions["orders"], tc.retry)
			err := validateConfiguredConfig(cfg)
			require.Equal(t, tc.wantErr, err != nil)
			if tc.wantSubstr != "" {
				require.ErrorContains(t, err, tc.wantSubstr)
			}
		})
	}
}

func TestAutomaticPrefetchAndFairnessBounds(t *testing.T) {
	t.Parallel()
	sub := validValidationConfig().Subscriptions["orders"]
	sub.Prefetch = 0
	require.Equal(t, 12, automaticSubscriptionPrefetch(sub))
	for _, tc := range []struct {
		name        string
		concurrency int
		weights     map[Priority]int
		priorities  []Priority
		want        int
	}{
		// ceil(256*1024/1024) * 2. Clipping the product before the division would give a smaller
		// share.
		{"product past bound", 256, map[Priority]int{PriorityMedium: 1024}, []Priority{PriorityMedium}, 512},
		// Two lanes of ceil(1024*40000/80000) * 2.
		{"total weight past bound", 1024, map[Priority]int{PriorityHigh: 40000, PriorityLow: 40000}, []Priority{PriorityHigh, PriorityLow}, 2048},
		// (ceil(80/13) + ceil(40/13) + max(ceil(10/13), 3)) * 2, where 3 is the minimum lane
		// capacity.
		{"uneven weights round up", 10, map[Priority]int{PriorityHigh: 8, PriorityMedium: 4, PriorityLow: 1}, []Priority{PriorityHigh, PriorityMedium, PriorityLow}, 28},
	} {
		s := validValidationConfig().Subscriptions["orders"]
		s.Prefetch, s.Retry, s.Concurrency, s.Priorities, s.Fairness.Weights, s.Fairness.PrefetchFactor = 0, RetryConfig{MaxAttempts: 1}, tc.concurrency, tc.priorities, tc.weights, 2
		require.Equal(t, tc.want, automaticSubscriptionPrefetch(s), tc.name)
	}
	for _, tc := range []struct {
		w       int
		wantErr bool
	}{
		{maxFairnessWeight, false},
		{maxFairnessWeight + 1, true},
	} {
		cfg := validValidationConfig()
		s := cfg.Subscriptions["orders"]
		s.Fairness.Weights = map[Priority]int{PriorityMedium: tc.w}
		cfg.Subscriptions["orders"] = s
		err := validateConfiguredConfig(cfg)
		if tc.wantErr {
			require.ErrorContains(t, err, "fairness.weights.medium must be between 1 and 65535")
		} else {
			require.NoError(t, err)
		}
	}
}

func TestNormalizeConfig(t *testing.T) {
	t.Parallel()
	defaults, subDefaults := defaultConfig(), defaultSubscription()
	cfg := normalizeConfig(Config{
		Env: "test", Service: "orders", Broker: BrokerConfig{Driver: "inmem"},
		Subscriptions: map[string]SubscriptionConfig{"orders": {Topics: []string{"orders.created"}, Retry: RetryConfig{MaxAttempts: 15}}},
	})
	require.NoError(t, validateConfiguredConfig(cfg))
	require.Equal(t, defaults.Codec.MaxHeaderBytes, cfg.Codec.MaxHeaderBytes)
	require.Equal(t, defaults.Lifecycle, cfg.Lifecycle)
	sub := cfg.Subscriptions["orders"]
	require.Equal(t, subDefaults.Concurrency, sub.Concurrency)
	require.Equal(t, defaults.Broker.DefaultPrefetch, sub.Prefetch)
	require.Equal(t, 15, sub.Retry.MaxAttempts)
	require.Equal(t, subDefaults.Retry.InitialInterval, sub.Retry.InitialInterval)

	cfg = normalizeConfig(Config{
		Broker:        BrokerConfig{DefaultPrefetch: 128},
		Topology:      TopologyConfig{Policy: TopologyNone},
		Codec:         CodecConfig{Default: "proto", MaxHeaderBytes: 4096, MaxBodyBytes: 2048},
		Lifecycle:     LifecycleConfig{DrainTimeout: 7 * time.Second, HandlerGrace: 3 * time.Second, CloseTimeout: 9 * time.Second, RebalanceDrainTimeout: 11 * time.Second},
		Subscriptions: map[string]SubscriptionConfig{"orders": {Concurrency: 3, Retry: RetryConfig{MaxAttempts: 2}, HandlerTimeout: 13 * time.Second}},
	})
	require.Equal(t, TopologyNone, cfg.Topology.Policy)
	require.Equal(t, 128, cfg.Subscriptions["orders"].Prefetch)
	require.Equal(t, CodecConfig{Default: "proto", MaxHeaderBytes: 4096, MaxBodyBytes: 2048}, cfg.Codec)
	require.Equal(t, 3, cfg.Subscriptions["orders"].Concurrency)

	path := writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n    defaultPrefetch: 128\n  subscriptions:\n    orders:\n      topics: [orders.created]\n      prefetch: 0\n")
	loaded, err := LoadConfig(path)
	require.NoError(t, err)
	require.Zero(t, loaded.Subscriptions["orders"].Prefetch)

	merged := mergeFairness(subDefaults.Fairness, FairnessConfig{Weights: map[Priority]int{PriorityHigh: 16}, Budgets: map[Priority]time.Duration{PriorityLow: 90 * time.Second}})
	require.Equal(t, 16, merged.Weights[PriorityHigh])
	require.Equal(t, subDefaults.Fairness.Weights[PriorityMedium], merged.Weights[PriorityMedium])
	require.Equal(t, 90*time.Second, merged.Budgets[PriorityLow])
	require.Equal(t, subDefaults.Fairness.Budgets[PriorityHigh], merged.Budgets[PriorityHigh])
}
