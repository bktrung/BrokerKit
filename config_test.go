package brokerkit

import (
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

// loadTestConfig loads a file for service orders in env test with this broker block. rest holds
// further top-level keys.
func loadTestConfig(t *testing.T, broker, rest string) (Config, error) {
	t.Helper()
	return LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker: "+broker+"\n  "+rest+"\n"))
}

func TestLoadConfigRejections(t *testing.T) {
	t.Parallel()
	orders := func(fields string) string { return "subscriptions: {orders: {" + fields + "}}" }
	for _, tc := range []struct{ name, broker, rest, wantErr string }{
		{"unknown key", "{driver: inmem}", "unknown: true", `unknown key "unknown"`},
		{"unknown driver option", "{driver: kafka, endpoints: [b:9092], kafka: {typo: true}}", "", "unknown broker.kafka.typo"},
		{"unknown nested key", "{driver: inmem}", orders("topics: [orders], fairness: {deadlinePromotionEnbaled: false}"), `unknown key "deadlinePromotionEnbaled"`},
		{"unknown fairness priority", "{driver: inmem}", orders("topics: [orders], fairness: {weights: {bogus: 99}}"), "fairness.weights.bogus"},
		{"nested priorities", "{driver: inmem}", orders("topics: [orders], priorities: [[high, low]]"), "cannot unmarshal"},
		// The environment is lenient about spelling, the file is not.
		{"environment spelling of mode", "{driver: inmem}", orders("topics: [orders], mode: ordered_by_key"), `unsupported mode "ordered_by_key"`},
		{"environment spelling of unmatched policy", "{driver: inmem}", orders("topics: [orders], unmatchedPolicy: DeadLetter"), `unsupported unmatched policy "DeadLetter"`},
		{"no topics", "{driver: inmem}", orders(""), "subscriptions.orders.topics"},
		// Written out, a zero is a mistake. It must not turn into the default.
		{"explicit zero concurrency", "{driver: inmem}", orders("topics: [orders], concurrency: 0"), "subscriptions.orders.concurrency must be between"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := loadTestConfig(t, tc.broker, tc.rest)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestLoadConfigParsingAndDefaults(t *testing.T) {
	t.Parallel()
	cfg, err := loadTestConfig(t, `{driver: kafka, endpoints: ["kafka://broker:9092"], connectTimeout: 4s, kafka: {compression: lz4, sessionTimeout: 60s, maxExpectedInstances: "3"}}`, "")
	require.NoError(t, err)
	require.Equal(t, map[string]string{"kafka.compression": "lz4", "kafka.sessionTimeout": "60s", "kafka.maxExpectedInstances": "3"}, cfg.Broker.DriverOptions)
	require.Equal(t, 4*time.Second, cfg.Broker.ConnectTimeout)
	require.Equal(t, []string{"kafka://broker:9092"}, cfg.Broker.Endpoints)
	require.Equal(t, TopologyVerify, cfg.Topology.Policy)
	require.Equal(t, 1024*1024, cfg.Codec.MaxBodyBytes)
	require.Equal(t, 25*time.Second, cfg.Lifecycle.RebalanceDrainTimeout)
	// A nonzero default would start bounding Close for callers who never asked for it.
	require.Zero(t, cfg.Lifecycle.ConsumerDrainTimeout)

	cfg, err = loadTestConfig(t, "{driver: inmem}", `subscriptions:
    orders:
      topics: [com.za.order.created]
      mode: orderedByKey
      unmatchedPolicy: deadletter
      retry: {tiers: [1s, 5s]}
      fairness: {weights: {high: 9}, budgets: {high: 2s}}`)
	require.NoError(t, err)
	sub, defaults := cfg.Subscriptions["orders"], defaultSubscription()
	require.Equal(t, OrderedByKey, sub.Mode)
	require.Equal(t, DeadLetter, sub.UnmatchedPolicy)
	require.Equal(t, 5*time.Second, sub.Retry.DelayFor(3))
	defaults.Fairness.Weights[PriorityHigh], defaults.Fairness.Budgets[PriorityHigh] = 9, 2*time.Second
	require.Equal(t, defaults.Fairness, sub.Fairness)
	require.Equal(t, defaultConfig().Broker.DefaultPrefetch, sub.Prefetch)
	require.Equal(t, cfg, normalizeConfig(cfg), "New normalizes a loaded config again")
}

func TestLoadConfigEnvOverrides(t *testing.T) {
	t.Setenv("BROKERKIT_ENV", "environment")
	t.Setenv("BROKERKIT_BROKER_ENDPOINTS", "amqp://a, amqp://b,, ")
	cfg, err := loadTestConfig(t, "{driver: inmem}", "")
	require.NoError(t, err)
	require.Equal(t, "environment", cfg.Env)
	require.Equal(t, []string{"amqp://a", "amqp://b"}, cfg.Broker.Endpoints)
}

// validConfigWith changes a valid configuration and its only subscription.
func validConfigWith(change func(*Config, *SubscriptionConfig)) Config {
	cfg := defaultConfig()
	cfg.Env, cfg.Service, cfg.Broker.Driver = "test", "orders", "inmem"
	sub := SubscriptionConfig{
		Topics: []string{"orders"}, Concurrency: 1, Prefetch: 64, Priorities: []Priority{PriorityMedium},
		Retry: RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Second}}, HandlerTimeout: time.Second,
	}
	change(&cfg, &sub)
	cfg.Subscriptions["orders"] = sub
	return cfg
}

func validateConfiguredConfig(cfg Config) error { return validateConfig(cfg, cfg.Broker.Driver, nil) }

func TestValidateConfig(t *testing.T) {
	t.Parallel()
	const maxOrderedPrefetch = maxOrderedBufferEntries / 1024
	setDriver := func(cfg *Config, env, name, endpoint string, options map[string]string) {
		cfg.Env, cfg.Broker.Driver, cfg.Broker.Endpoints, cfg.Broker.DriverOptions = env, name, []string{endpoint}, options
	}
	kafka := func(cfg *Config, env string, options map[string]string) {
		setDriver(cfg, env, "kafka", "kafka://broker:9092", options)
	}
	rabbitmq := func(cfg *Config, env string, options map[string]string) {
		setDriver(cfg, env, "rabbitmq", "amqp://broker:5672/", options)
	}
	consumerTimeout := func(handler, consumer time.Duration) func(*Config, *SubscriptionConfig) {
		return func(cfg *Config, sub *SubscriptionConfig) {
			rabbitmq(cfg, "test", map[string]string{"rabbitmq.consumerTimeout": consumer.String()})
			sub.HandlerTimeout, cfg.Lifecycle.DrainTimeout = handler, handler+time.Nanosecond
		}
	}
	const consumerTimeoutErr = "brokerkit: broker.rabbitmq.consumerTimeout must be at least subscriptions.orders.handlerTimeout x 3"
	for _, tc := range []struct {
		name    string
		wantErr string // empty for a valid configuration
		change  func(*Config, *SubscriptionConfig)
	}{
		{"valid", "", func(*Config, *SubscriptionConfig) {}},
		{"kafka without endpoints", "broker.endpoints", func(cfg *Config, _ *SubscriptionConfig) { cfg.Broker.Driver = "kafka" }},
		{"rabbitmq without endpoints", "broker.endpoints", func(cfg *Config, _ *SubscriptionConfig) { cfg.Broker.Driver = "rabbitmq" }},

		{"SASL without TLS in prod", "broker.sasl.mechanism requires broker.tls.enabled in prod", func(cfg *Config, _ *SubscriptionConfig) {
			kafka(cfg, "prod", nil)
			cfg.Broker.SASL.Mechanism = "plain"
		}},
		{"SASL with TLS in prod", "", func(cfg *Config, _ *SubscriptionConfig) {
			kafka(cfg, "prod", nil)
			cfg.Broker.SASL.Mechanism, cfg.Broker.TLS.Enabled = "plain", true
		}},
		{"SASL without TLS elsewhere", "", func(cfg *Config, _ *SubscriptionConfig) {
			kafka(cfg, "staging", nil)
			cfg.Broker.SASL.Mechanism = "plain"
		}},
		{"no SASL in prod", "", func(cfg *Config, _ *SubscriptionConfig) { kafka(cfg, "prod", nil) }},
		{"rabbitmq TLS on a plain endpoint", "amqps://", func(cfg *Config, _ *SubscriptionConfig) {
			rabbitmq(cfg, "test", nil)
			cfg.Broker.TLS.Enabled = true
		}},
		{"rabbitmq TLS", "", func(cfg *Config, _ *SubscriptionConfig) {
			setDriver(cfg, "test", "rabbitmq", "amqps://broker:5671/", nil)
			cfg.Broker.TLS.Enabled = true
		}},
		{"rabbitmq default queue type in prod", "queueType must be quorum in prod", func(cfg *Config, _ *SubscriptionConfig) { rabbitmq(cfg, "prod", nil) }},
		{"rabbitmq other queue type in prod", "queueType must be quorum in prod", func(cfg *Config, _ *SubscriptionConfig) {
			rabbitmq(cfg, "prod", map[string]string{"rabbitmq.queueType": "garbage"})
		}},
		{"rabbitmq quorum queues in prod", "", func(cfg *Config, _ *SubscriptionConfig) {
			rabbitmq(cfg, "prod", map[string]string{"rabbitmq.queueType": "quorum"})
		}},

		{"rebalance drain at the bound", "", func(cfg *Config, _ *SubscriptionConfig) {
			kafka(cfg, "test", nil)
			cfg.Lifecycle.RebalanceDrainTimeout = 27 * time.Second
		}},
		{"rebalance drain over the session timeout", "lifecycle.rebalanceDrainTimeout 30s exceeds 0.6 x broker.kafka.sessionTimeout 45s (broker.kafka.rebalanceTimeout=1m0s)", func(cfg *Config, _ *SubscriptionConfig) {
			kafka(cfg, "test", nil)
			cfg.Lifecycle.RebalanceDrainTimeout = 30 * time.Second
		}},
		{"rebalance drain over the rebalance timeout", "lifecycle.rebalanceDrainTimeout 25s exceeds 0.6 x broker.kafka.rebalanceTimeout 10s (broker.kafka.sessionTimeout=45s)", func(cfg *Config, _ *SubscriptionConfig) {
			kafka(cfg, "test", map[string]string{"kafka.rebalanceTimeout": "10s"})
		}},
		{"malformed session timeout", "kafka.sessionTimeout", func(cfg *Config, _ *SubscriptionConfig) {
			kafka(cfg, "test", map[string]string{"kafka.sessionTimeout": "garbage"})
		}},
		{"consumer timeout overflow", consumerTimeoutErr, consumerTimeout(1<<62, 90*time.Second)},
		{"consumer timeout at the bound", "", consumerTimeout(time.Second+time.Nanosecond, 3*time.Second+3*time.Nanosecond)},
		{"consumer timeout under the bound", consumerTimeoutErr, consumerTimeout(time.Second+time.Nanosecond, 3*time.Second+2*time.Nanosecond)},
		{"negative consumer timeout", consumerTimeoutErr, consumerTimeout(time.Second, -time.Nanosecond)},

		{"negative initial interval", "initialInterval", func(_ *Config, sub *SubscriptionConfig) { sub.Retry.InitialInterval = -time.Second }},
		{"negative multiplier", "multiplier", func(_ *Config, sub *SubscriptionConfig) { sub.Retry.Multiplier = -1 }},
		{"NaN multiplier", "multiplier", func(_ *Config, sub *SubscriptionConfig) { sub.Retry.Multiplier = math.NaN() }},
		{"infinite multiplier", "multiplier", func(_ *Config, sub *SubscriptionConfig) { sub.Retry.Multiplier = math.Inf(1) }},
		{"negative infinite multiplier", "multiplier", func(_ *Config, sub *SubscriptionConfig) { sub.Retry.Multiplier = math.Inf(-1) }},
		{"negative max interval", "maxInterval", func(_ *Config, sub *SubscriptionConfig) { sub.Retry.MaxInterval = -time.Second }},
		{"negative retry tier", "tiers", func(_ *Config, sub *SubscriptionConfig) { sub.Retry.Tiers = []time.Duration{-time.Second} }},
		{"tier over the longest delay", "exceeds the longest retry delay", func(_ *Config, sub *SubscriptionConfig) {
			sub.Retry.Tiers = []time.Duration{maxRetryDelay + time.Millisecond}
		}},
		{"backoff over the longest delay", "exceeds the longest retry delay", func(_ *Config, sub *SubscriptionConfig) {
			sub.Retry = RetryConfig{MaxAttempts: 3, InitialInterval: 30 * 24 * time.Hour, Multiplier: 1}
		}},

		{"duplicate topic", "name the same topic", func(_ *Config, sub *SubscriptionConfig) { sub.Topics = []string{"orders", "orders"} }},
		{"two versions of a topic", "name the same topic", func(_ *Config, sub *SubscriptionConfig) { sub.Topics = []string{"orders", "orders.v2"} }},
		{"unknown mode", "subscriptions.orders.mode", func(_ *Config, sub *SubscriptionConfig) { sub.Mode = 99 }},
		{"unknown unmatched policy", "subscriptions.orders.unmatchedPolicy", func(_ *Config, sub *SubscriptionConfig) { sub.UnmatchedPolicy = 99 }},
		{"negative budget", "fairness.budgets", func(_ *Config, sub *SubscriptionConfig) {
			sub.Fairness.Budgets = map[Priority]time.Duration{PriorityMedium: -time.Second}
		}},
		{"largest weight", "", func(_ *Config, sub *SubscriptionConfig) {
			sub.Fairness.Weights = map[Priority]int{PriorityMedium: maxFairnessWeight}
		}},
		{"weight over the largest", "fairness.weights.medium must be between 1 and 65535", func(_ *Config, sub *SubscriptionConfig) {
			sub.Fairness.Weights = map[Priority]int{PriorityMedium: maxFairnessWeight + 1}
		}},
		{"negative retry weight divisor", "retryWeightDivisor", func(_ *Config, sub *SubscriptionConfig) { sub.Fairness.RetryWeightDivisor = -1 }},
		{"negative prefetch factor", "prefetchFactor", func(_ *Config, sub *SubscriptionConfig) { sub.Fairness.PrefetchFactor = -1 }},
		{"overflowing prefetch factor", "prefetch 65536", func(_ *Config, sub *SubscriptionConfig) { sub.Prefetch, sub.Fairness.PrefetchFactor = 0, math.MaxInt }},
		{"largest prefetch", "", func(_ *Config, sub *SubscriptionConfig) { sub.Prefetch = 65535 }},
		{"prefetch over the largest", "brokerkit: subscriptions.orders.prefetch 65536 must be at most 65535", func(_ *Config, sub *SubscriptionConfig) { sub.Prefetch = 65536 }},
		{"largest ordered buffer", "", func(_ *Config, sub *SubscriptionConfig) {
			sub.Mode, sub.Concurrency, sub.Prefetch = OrderedByKey, 1024, maxOrderedPrefetch
		}},
		{"ordered buffer over the largest", "brokerkit: subscriptions.orders: ordered mode needs concurrency x prefetch at most", func(_ *Config, sub *SubscriptionConfig) {
			sub.Mode, sub.Concurrency, sub.Prefetch = OrderedByKey, 1024, maxOrderedPrefetch+1
		}},

		{"negative drain timeout", "lifecycle.drainTimeout", func(cfg *Config, _ *SubscriptionConfig) { cfg.Lifecycle.DrainTimeout = -time.Second }},
		{"handler timeout not below the drain timeout", "lifecycle.drainTimeout must exceed subscriptions.", func(cfg *Config, sub *SubscriptionConfig) {
			sub.HandlerTimeout = cfg.Lifecycle.DrainTimeout
		}},
		{"no drain timeout", "lifecycle.drainTimeout must be positive", func(cfg *Config, _ *SubscriptionConfig) { cfg.Lifecycle.DrainTimeout = 0 }},
		{"negative handler grace", "lifecycle.handlerGrace", func(cfg *Config, _ *SubscriptionConfig) { cfg.Lifecycle.HandlerGrace = -time.Second }},
		{"negative consumer drain timeout", "lifecycle.consumerDrainTimeout", func(cfg *Config, _ *SubscriptionConfig) { cfg.Lifecycle.ConsumerDrainTimeout = -time.Second }},
		{"negative close timeout", "lifecycle.closeTimeout", func(cfg *Config, _ *SubscriptionConfig) { cfg.Lifecycle.CloseTimeout = -time.Second }},
		{"negative rebalance drain timeout", "lifecycle.rebalanceDrainTimeout", func(cfg *Config, _ *SubscriptionConfig) { cfg.Lifecycle.RebalanceDrainTimeout = -time.Second }},
		{"no header bytes", "codec.maxHeaderBytes must be positive", func(cfg *Config, _ *SubscriptionConfig) { cfg.Codec.MaxHeaderBytes = 0 }},
		{"negative header bytes", "codec.maxHeaderBytes must be positive", func(cfg *Config, _ *SubscriptionConfig) { cfg.Codec.MaxHeaderBytes = -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := validateConfiguredConfig(validConfigWith(tc.change))
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
		})
	}

	for name, priorities := range map[string][]Priority{"none": nil, "unknown": {99}, "duplicate": {PriorityHigh, PriorityHigh}} {
		require.ErrorContains(t, validateConfiguredConfig(validConfigWith(func(cfg *Config, _ *SubscriptionConfig) { cfg.Topology.Priorities = priorities })), "topology.priorities", name)
		require.ErrorContains(t, validateConfiguredConfig(validConfigWith(func(_ *Config, sub *SubscriptionConfig) { sub.Priorities = priorities })), "subscriptions.orders.priorities", name)
	}

	// A malformed value fails at load even without a subscription to compare it against.
	cfg := validConfigWith(func(cfg *Config, _ *SubscriptionConfig) {
		rabbitmq(cfg, "test", map[string]string{"rabbitmq.consumerTimeout": "garbage"})
	})
	cfg.Subscriptions = nil
	require.ErrorContains(t, validateConfiguredConfig(cfg), "rabbitmq.consumerTimeout")
}

func TestValidateNames(t *testing.T) {
	t.Parallel()
	// Production rules apply to env prod only, so a name that looks like it must not slip past them.
	for env, valid := range map[string]bool{
		"prod": true, "staging": true, "dev": true, "staging-eu": true,
		"production": false, "Production": false, "PROD": false, "Prod": false, "prd": false, "prod/us": false, "prod.us": false,
	} {
		err := validateConfiguredConfig(validConfigWith(func(cfg *Config, _ *SubscriptionConfig) {
			cfg.Env, cfg.Broker.Driver, cfg.Broker.Endpoints = env, "kafka", []string{"kafka://broker:9092"}
		}))
		if valid {
			require.NoError(t, err, env)
		} else {
			require.ErrorContains(t, err, `env "`+env+`" must`)
		}
	}
	// With a dot allowed, topic "orders.created" with subscription "worker" and topic "orders" with
	// subscription "created.worker" would name one queue.
	cfg := validConfigWith(func(*Config, *SubscriptionConfig) {})
	for name, valid := range map[string]bool{
		"billing-worker": true, "billing_worker": true, "Worker2": true,
		"created.worker": false, "billing/worker": false, "billing worker": false,
	} {
		err := validateSubscription(cfg, cfg.Broker.Driver, name, cfg.Subscriptions["orders"])
		if valid {
			require.NoError(t, err, name)
		} else {
			require.ErrorContains(t, err, name)
		}
	}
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
	const tooLong, notPositive = "exceeds the longest retry delay", "retry delay must be positive"
	for _, tc := range []struct {
		name    string
		retry   RetryConfig
		attempt int
		wantErr string
	}{
		{"explicit growing multiplier", RetryConfig{MaxAttempts: 20, InitialInterval: time.Second, Multiplier: 5}, 16, tooLong},
		{"default multiplier", RetryConfig{MaxAttempts: 20, InitialInterval: time.Second}, 16, tooLong},
		{"default initial interval", RetryConfig{MaxAttempts: 20, Multiplier: 5}, 16, tooLong},
		{"large initial interval", RetryConfig{MaxAttempts: 20, InitialInterval: 1 << 62, Multiplier: 2}, 2, tooLong},
		{"shrinking ns", RetryConfig{MaxAttempts: 20, InitialInterval: 100 * time.Nanosecond, Multiplier: .5}, 19, notPositive},
		{"shrinking us", RetryConfig{MaxAttempts: 20, InitialInterval: time.Microsecond, Multiplier: .1}, 19, notPositive},
		{"shrinking with cap", RetryConfig{MaxAttempts: 20, InitialInterval: 100 * time.Nanosecond, Multiplier: .5, MaxInterval: time.Second}, 8, notPositive},
		{"default retry", defaultSubscription().Retry, 20, ""},
		{"implicit defaults before overflow", RetryConfig{MaxAttempts: 4}, 3, ""},
		{"explicit tiers no max", RetryConfig{MaxAttempts: 20, Multiplier: 5, Tiers: []time.Duration{time.Second, 2 * time.Second}}, 16, ""},
		{"no retries", RetryConfig{MaxAttempts: 1, Multiplier: 5}, 1, ""},
		{"decaying multiplier", RetryConfig{MaxAttempts: 20, InitialInterval: time.Second, Multiplier: .5}, 20, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A delay that overflows saturates. Wrapping around would retry at once.
			delay := tc.retry.DelayFor(tc.attempt)
			require.Equal(t, tc.wantErr == tooLong, delay == math.MaxInt64, "delay %d", delay)
			require.Equal(t, tc.wantErr == notPositive, delay == 0, "delay %d", delay)
			err := validateConfiguredConfig(validConfigWith(func(_ *Config, sub *SubscriptionConfig) { sub.Retry = tc.retry }))
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
		})
	}
}

func TestAutomaticPrefetch(t *testing.T) {
	t.Parallel()
	sub := validConfigWith(func(*Config, *SubscriptionConfig) {}).Subscriptions["orders"]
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
		s := validConfigWith(func(*Config, *SubscriptionConfig) {}).Subscriptions["orders"]
		s.Prefetch, s.Retry, s.Concurrency, s.Priorities, s.Fairness.Weights, s.Fairness.PrefetchFactor = 0, RetryConfig{MaxAttempts: 1}, tc.concurrency, tc.priorities, tc.weights, 2
		require.Equal(t, tc.want, automaticSubscriptionPrefetch(s), tc.name)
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

	// An explicit zero in the file asks for automatic sizing, so the broker default must not
	// replace it.
	loaded, err := loadTestConfig(t, "{driver: inmem, defaultPrefetch: 128}", "subscriptions: {automatic: {topics: [a], prefetch: 0}, unset: {topics: [b]}}")
	require.NoError(t, err)
	require.Zero(t, loaded.Subscriptions["automatic"].Prefetch)
	require.Equal(t, 128, loaded.Subscriptions["unset"].Prefetch)

	merged := mergeFairness(subDefaults.Fairness, FairnessConfig{Weights: map[Priority]int{PriorityHigh: 16}, Budgets: map[Priority]time.Duration{PriorityLow: 90 * time.Second}})
	require.Equal(t, 16, merged.Weights[PriorityHigh])
	require.Equal(t, subDefaults.Fairness.Weights[PriorityMedium], merged.Weights[PriorityMedium])
	require.Equal(t, 90*time.Second, merged.Budgets[PriorityLow])
	require.Equal(t, subDefaults.Fairness.Budgets[PriorityHigh], merged.Budgets[PriorityHigh])
}
