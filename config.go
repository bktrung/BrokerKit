package brokerkit

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/url"
	"os"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/bktrung/brokerkit/driver"
	kafkarules "github.com/bktrung/brokerkit/internal/kafka"
	"github.com/bktrung/brokerkit/internal/retry"
)

// maxPrefetch is the largest value the AMQP 0-9-1 basic.qos prefetch-count
// field can carry; above it the client library's unchecked narrowing turns
// the request into its opposite.
const maxPrefetch = 65535

// maxFairnessWeight is the largest fairness weight a priority may have.
// Weights are only ratios, and 65535:1 is already past any share a scheduler
// can express with at most 1024 handler slots; the bound is what lets the
// automatic prefetch compute a lane's share of the slots exactly, with no
// intermediate product able to overflow.
const maxFairnessWeight = 65535

// Config contains the SDK settings used to construct a Client. LoadConfig
// returns a normalized, validated Config; New also normalizes and validates
// values constructed directly in Go.
type Config struct {
	Env        string `yaml:"env"`
	Service    string `yaml:"service"`
	InstanceID string `yaml:"instanceId"`

	Broker        BrokerConfig                  `yaml:"broker"`
	Topology      TopologyConfig                `yaml:"topology"`
	Codec         CodecConfig                   `yaml:"codec"`
	Lifecycle     LifecycleConfig               `yaml:"lifecycle"`
	Subscriptions map[string]SubscriptionConfig `yaml:"subscriptions"`
}

// TopologyConfig controls which broker destinations a Client creates or
// verifies at startup. Policy selects creation, verification, or no startup
// topology check.
type TopologyConfig struct {
	Policy     TopologyPolicy `yaml:"policy"`
	Priorities []Priority     `yaml:"priorities"`
}

// CodecConfig selects the default codec and sets envelope header and body
// limits. New supplies defaults for zero fields.
type CodecConfig struct {
	Default        string `yaml:"default"`
	MaxHeaderBytes int    `yaml:"maxHeaderBytes"`
	MaxBodyBytes   int    `yaml:"maxBodyBytes"`
}

// LifecycleConfig sets the time limits used while a Client shuts down. Zero
// selects the package default for each field except ConsumerDrainTimeout, where
// zero disables that bound and leaves the caller's context as the limit.
// Negative values are invalid.
type LifecycleConfig struct {
	DrainTimeout time.Duration `yaml:"drainTimeout"`
	HandlerGrace time.Duration `yaml:"handlerGrace"`
	// ConsumerDrainTimeout bounds how long Close waits for subscription
	// runners to finish draining. It is its own budget, not another spend of
	// DrainTimeout: zero disables the bound and leaves the caller's context
	// as the only limit, which is the behavior every caller saw before this
	// field existed.
	ConsumerDrainTimeout  time.Duration `yaml:"consumerDrainTimeout"`
	CloseTimeout          time.Duration `yaml:"closeTimeout"`
	RebalanceDrainTimeout time.Duration `yaml:"rebalanceDrainTimeout"`
}

// Mode selects whether a Subscription preserves per-key delivery order. Its
// zero value, Unordered, makes no ordering guarantee.
type Mode int

const (
	// Unordered is the default delivery mode.
	Unordered Mode = iota
	// OrderedByKey requests per-key delivery order: deliveries that share a key
	// are handled one at a time. The guarantee ends at a retry: a delivery that
	// fails is acknowledged as soon as its retry copy is stored, which releases
	// the key, so a later delivery with that key is handled before the retry
	// comes back.
	OrderedByKey
)

// UnmatchedPolicy selects how an event with no matching handler is settled.
// Its zero value, Ignore, acknowledges the event without retaining a copy.
type UnmatchedPolicy int

const (
	// Ignore acknowledges unmatched events without retaining a copy.
	Ignore UnmatchedPolicy = iota
	// DeadLetter retains unmatched events in the dead-letter destination.
	DeadLetter
)

// FairnessConfig sets lane weights and wait budgets for a Subscription.
// Omitted values use the SDK defaults when the Subscription is resolved.
type FairnessConfig struct {
	Weights            map[Priority]int
	Budgets            map[Priority]time.Duration
	RetryWeightDivisor int
	PrefetchFactor     int
	// DisableDeadlinePromotion turns off serving a lane first once its oldest
	// item has waited past its budget. The zero value leaves deadline promotion
	// on, which is the default.
	DisableDeadlinePromotion bool
}

// RetryConfig sets retry delays and attempt limits for a Subscription. A
// non-empty Tiers slice takes precedence over the exponential delay fields.
// Zero fields use SDK defaults when the Subscription is resolved.
type RetryConfig struct {
	MaxAttempts     int
	InitialInterval time.Duration
	Multiplier      float64
	MaxInterval     time.Duration
	Tiers           []time.Duration
}

// ladder converts the subscription retry configuration into the decision
// package's ladder data. Every retry decision in the core reads the ladder
// through this conversion, so the two shapes cannot drift.
func (r RetryConfig) ladder() retry.Config {
	return retry.Config{
		MaxAttempts:     r.MaxAttempts,
		InitialInterval: r.InitialInterval,
		Multiplier:      r.Multiplier,
		MaxInterval:     r.MaxInterval,
		Tiers:           r.Tiers,
	}
}

// DelayFor returns the nominal delay for a one-based retry attempt. Attempts
// below one use the first retry. A non-empty Tiers slice selects its matching
// entry and reuses its last entry for later attempts. Otherwise InitialInterval
// defaults to one second, Multiplier defaults to five, and a positive
// MaxInterval caps the result.
func (r RetryConfig) DelayFor(attempt int) time.Duration {
	return r.ladder().DelayFor(attempt)
}

// tierCount returns the number of retry tiers the configured ladder has: the
// declared Tiers when set, otherwise one per attempt after the first. The lane
// plan, the destination tables and the default prefetch all derive from it, so
// a retry lane and its destination cannot disagree about how many exist.
func (r RetryConfig) tierCount() int {
	return r.ladder().TierCount()
}

// SubscriptionConfig contains the delivery settings that can be loaded from
// YAML. Handlers and lifecycle callbacks are supplied on Subscription.
type SubscriptionConfig struct {
	Topics      []string `yaml:"topics"`
	Mode        Mode     `yaml:"mode"`
	Concurrency int      `yaml:"concurrency"`
	// Prefetch is a total SDK admission cap. Zero retains automatic sizing
	// unless Broker.DefaultPrefetch supplies a positive fallback.
	Prefetch        int             `yaml:"prefetch"`
	Priorities      []Priority      `yaml:"priorities"`
	Fairness        FairnessConfig  `yaml:"fairness"`
	Retry           RetryConfig     `yaml:"retry"`
	HandlerTimeout  time.Duration   `yaml:"handlerTimeout"`
	UnmatchedPolicy UnmatchedPolicy `yaml:"unmatchedPolicy"`

	presence subscriptionPresence
}

// subscriptionPresence records YAML keys whose explicit zero value must win
// over a documented default during the later Go subscription merge.
type subscriptionPresence struct {
	Topics, Mode, Concurrency, Prefetch, Priorities  bool
	Fairness, Retry, HandlerTimeout, UnmatchedPolicy bool
}

// LoadConfig reads path, applies environment overrides, fills defaults, and
// validates the result. An empty path uses environment variables and defaults.
func LoadConfig(path string) (Config, error) {
	cfg := defaultConfig()
	if path != "" {
		data, err := os.ReadFile(path) // #nosec G304 -- LoadConfig intentionally reads its caller-selected configuration file.
		if err != nil {
			return Config{}, fmt.Errorf("brokerkit: read config %q: %w", path, err)
		}
		if err := decodeConfig(data, &cfg); err != nil {
			return Config{}, err
		}
	}
	applyEnvironment(&cfg)
	cfg = normalizeConfig(cfg)
	if err := validateConfig(cfg, cfg.Broker.Driver); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func defaultConfig() Config {
	return Config{
		Broker:        BrokerConfig{ConnectTimeout: 30 * time.Second},
		Topology:      TopologyConfig{Policy: TopologyVerify, Priorities: []Priority{PriorityHigh, PriorityMedium, PriorityLow}},
		Codec:         CodecConfig{Default: "json", MaxHeaderBytes: CoreMaxHeaderBytes, MaxBodyBytes: 1024 * 1024},
		Lifecycle:     LifecycleConfig{DrainTimeout: time.Minute, HandlerGrace: 5 * time.Second, CloseTimeout: 10 * time.Second, RebalanceDrainTimeout: 25 * time.Second},
		Subscriptions: map[string]SubscriptionConfig{},
	}
}

func effectiveHeaderLimit(configured, driver int) int {
	limit := CoreMaxHeaderBytes
	if configured > 0 {
		limit = min(limit, configured)
	}
	if driver > 0 {
		limit = min(limit, driver)
	}
	return limit
}

func resolvePrefetch(prefetch, brokerDefault int) int {
	if prefetch != 0 {
		return prefetch
	}
	if brokerDefault != 0 {
		return brokerDefault
	}
	return 0
}

func normalizeConfig(cfg Config) Config {
	defaults := defaultConfig()
	cfg.Codec.Default = cmp.Or(cfg.Codec.Default, defaults.Codec.Default)
	cfg.Codec.MaxBodyBytes = cmp.Or(cfg.Codec.MaxBodyBytes, defaults.Codec.MaxBodyBytes)
	cfg.Codec.MaxHeaderBytes = cmp.Or(cfg.Codec.MaxHeaderBytes, defaults.Codec.MaxHeaderBytes)

	if len(cfg.Topology.Priorities) == 0 {
		cfg.Topology.Priorities = append([]Priority(nil), defaults.Topology.Priorities...)
	}
	cfg.Lifecycle.DrainTimeout = cmp.Or(cfg.Lifecycle.DrainTimeout, defaults.Lifecycle.DrainTimeout)
	cfg.Lifecycle.HandlerGrace = cmp.Or(cfg.Lifecycle.HandlerGrace, defaults.Lifecycle.HandlerGrace)
	cfg.Lifecycle.CloseTimeout = cmp.Or(cfg.Lifecycle.CloseTimeout, defaults.Lifecycle.CloseTimeout)
	cfg.Lifecycle.RebalanceDrainTimeout = cmp.Or(cfg.Lifecycle.RebalanceDrainTimeout, defaults.Lifecycle.RebalanceDrainTimeout)
	if cfg.Subscriptions == nil {
		return cfg
	}
	subscriptions := make(map[string]SubscriptionConfig, len(cfg.Subscriptions))
	subDefaults := defaultSubscription()
	for name, subscription := range cfg.Subscriptions {
		p := subscription.presence
		if !p.Concurrency {
			subscription.Concurrency = cmp.Or(subscription.Concurrency, subDefaults.Concurrency)
		}
		if !p.Priorities && len(subscription.Priorities) == 0 {
			subscription.Priorities = append([]Priority(nil), subDefaults.Priorities...)
		}
		if !p.Retry {
			subscription.Retry = mergeRetry(subDefaults.Retry, subscription.Retry)
		}
		if !p.Fairness {
			subscription.Fairness = mergeFairness(subDefaults.Fairness, subscription.Fairness)
		}
		if !p.Prefetch {
			subscription.Prefetch = resolvePrefetch(subscription.Prefetch, cfg.Broker.DefaultPrefetch)
		}
		if !p.HandlerTimeout {
			subscription.HandlerTimeout = cmp.Or(subscription.HandlerTimeout, subDefaults.HandlerTimeout)
		}
		subscriptions[name] = subscription
	}
	cfg.Subscriptions = subscriptions
	return cfg
}

// rawNode captures a YAML subtree without tripping yaml.Decoder.KnownFields.
type rawNode struct{ node *yaml.Node }

func (n *rawNode) UnmarshalYAML(value *yaml.Node) error {
	n.node = value
	return nil
}

// decodeConfig decodes YAML into cfg, preserving defaults for omitted fields
// and rejecting unknown keys at every level.
func decodeConfig(data []byte, cfg *Config) error {
	var top struct {
		BrokerKit rawNode `yaml:"brokerkit"`
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&top); err != nil {
		return fmt.Errorf("brokerkit: invalid config: %w", err)
	}
	if top.BrokerKit.node == nil || top.BrokerKit.node.Kind == 0 || top.BrokerKit.node.Tag == "!!null" {
		return fmt.Errorf("brokerkit: missing brokerkit configuration")
	}
	return decodeBrokerKit(top.BrokerKit.node, cfg)
}

func decodeBrokerKit(node *yaml.Node, cfg *Config) error {
	if err := requireKnownKeys(node, "env", "service", "instanceId", "broker", "topology", "codec", "lifecycle", "subscriptions"); err != nil {
		return fmt.Errorf("brokerkit: invalid config: %w", err)
	}
	var raw struct {
		Env           string             `yaml:"env"`
		Service       string             `yaml:"service"`
		InstanceID    string             `yaml:"instanceId"`
		Broker        rawNode            `yaml:"broker"`
		Topology      rawNode            `yaml:"topology"`
		Codec         rawNode            `yaml:"codec"`
		Lifecycle     rawNode            `yaml:"lifecycle"`
		Subscriptions map[string]rawNode `yaml:"subscriptions"`
	}
	raw.Env, raw.Service, raw.InstanceID = cfg.Env, cfg.Service, cfg.InstanceID
	if err := node.Decode(&raw); err != nil {
		return fmt.Errorf("brokerkit: invalid config: %w", err)
	}
	cfg.Env, cfg.Service, cfg.InstanceID = raw.Env, raw.Service, raw.InstanceID
	if raw.Codec.node != nil && raw.Codec.node.Tag != "!!null" {
		if err := requireKnownKeys(raw.Codec.node, "default", "maxHeaderBytes", "maxBodyBytes"); err != nil {
			return fmt.Errorf("brokerkit: invalid config: %w", err)
		}
		if err := raw.Codec.node.Decode(&cfg.Codec); err != nil {
			return fmt.Errorf("brokerkit: invalid config: %w", err)
		}
	}
	if raw.Lifecycle.node != nil && raw.Lifecycle.node.Tag != "!!null" {
		if err := requireKnownKeys(raw.Lifecycle.node, "drainTimeout", "handlerGrace", "consumerDrainTimeout", "closeTimeout", "rebalanceDrainTimeout"); err != nil {
			return fmt.Errorf("brokerkit: invalid config: %w", err)
		}
		if err := raw.Lifecycle.node.Decode(&cfg.Lifecycle); err != nil {
			return fmt.Errorf("brokerkit: invalid config: %w", err)
		}
	}
	if raw.Broker.node != nil && raw.Broker.node.Tag != "!!null" {
		if err := decodeBroker(raw.Broker.node, &cfg.Broker); err != nil {
			return fmt.Errorf("brokerkit: invalid config: %w", err)
		}
	}
	if raw.Topology.node != nil && raw.Topology.node.Tag != "!!null" {
		if err := decodeTopology(raw.Topology.node, &cfg.Topology); err != nil {
			return fmt.Errorf("brokerkit: invalid config: %w", err)
		}
	}
	if raw.Subscriptions != nil {
		subs := make(map[string]SubscriptionConfig, len(raw.Subscriptions))
		for name, subRaw := range raw.Subscriptions {
			sub := defaultSubscription()
			if subRaw.node != nil && subRaw.node.Tag != "!!null" {
				if err := decodeSubscription(subRaw.node, &sub); err != nil {
					return fmt.Errorf("brokerkit: subscriptions.%s: %w", name, err)
				}
			}
			subs[name] = sub
		}
		cfg.Subscriptions = subs
	}
	return nil
}

func decodeTopology(node *yaml.Node, dst *TopologyConfig) error {
	if err := requireKnownKeys(node, "policy", "priorities"); err != nil {
		return err
	}
	var raw struct {
		Policy     rawTopologyPolicy `yaml:"policy"`
		Priorities []rawPriority     `yaml:"priorities"`
	}
	raw.Policy = rawTopologyPolicy(dst.Policy)
	if err := node.Decode(&raw); err != nil {
		return err
	}
	if hasMappingKey(node, "policy") {
		dst.Policy = TopologyPolicy(raw.Policy)
	}
	if hasMappingKey(node, "priorities") {
		dst.Priorities = toPriorities(raw.Priorities)
	}
	return nil
}

func hasMappingKey(node *yaml.Node, key string) bool {
	if node == nil || node.Kind != yaml.MappingNode {
		return false
	}
	for i := 0; i < len(node.Content); i += 2 {
		if node.Content[i].Value == key {
			return true
		}
	}
	return false
}

func toPriorities(raw []rawPriority) []Priority {
	out := make([]Priority, len(raw))
	for i, p := range raw {
		out[i] = Priority(p)
	}
	return out
}

func applyEnvironment(cfg *Config) {
	if v, ok := os.LookupEnv("BROKERKIT_ENV"); ok {
		cfg.Env = v
	}
	if v, ok := os.LookupEnv("BROKERKIT_SERVICE"); ok {
		cfg.Service = v
	}
	if v, ok := os.LookupEnv("BROKERKIT_INSTANCE_ID"); ok {
		cfg.InstanceID = v
	}
	if v, ok := os.LookupEnv("BROKERKIT_BROKER_DRIVER"); ok {
		cfg.Broker.Driver = v
	}
	if v, ok := os.LookupEnv("BROKERKIT_BROKER_ENDPOINTS"); ok {
		parts := strings.Split(v, ",")
		cfg.Broker.Endpoints = make([]string, 0, len(parts))
		for _, part := range parts {
			if endpoint := strings.TrimSpace(part); endpoint != "" {
				cfg.Broker.Endpoints = append(cfg.Broker.Endpoints, endpoint)
			}
		}
	}
}

// isNameSegment reports whether name contains only [A-Za-z0-9-_] so it can
// safely serve as one dot-separated destination segment.
func isNameSegment(name string) bool {
	if name == "" {
		return false
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
		default:
			return false
		}
	}
	return true
}

var productionEnvironmentAliases = map[string]struct{}{
	"prod":       {},
	"production": {},
	"prd":        {},
}

func validateConfig(cfg Config, driverName string) error {
	return validateConfigWithDriver(cfg, driverName, nil)
}

func validateConfigWithDriver(cfg Config, driverName string, drv driver.Driver) error {
	if cfg.Env == "" {
		return fmt.Errorf("brokerkit: env must not be empty")
	}
	if !isNameSegment(cfg.Env) {
		return fmt.Errorf("brokerkit: env %q must contain only letters, digits, '-' and '_'", cfg.Env)
	}
	if cfg.Service == "" {
		return fmt.Errorf("brokerkit: service must not be empty")
	}
	if _, ok := productionEnvironmentAliases[strings.ToLower(cfg.Env)]; ok && cfg.Env != "prod" {
		return fmt.Errorf("brokerkit: env %q must be exactly %q for production", cfg.Env, "prod")
	}
	knownBuiltinDriver := cfg.Broker.Driver == "kafka" || cfg.Broker.Driver == "rabbitmq" || cfg.Broker.Driver == "inmem"
	customDriverMatched := drv != nil && cfg.Broker.Driver != "" && cfg.Broker.Driver == driverName && !knownBuiltinDriver
	if !knownBuiltinDriver && !customDriverMatched {
		return fmt.Errorf("brokerkit: broker.driver %q is unsupported", cfg.Broker.Driver)
	}
	// The namespace is the driver this configuration declares, which is the
	// name a key carries in the file and the only name both callers of this
	// function agree on: LoadConfig has no driver instance at all, and New may
	// have opened one under a different name, which it logs as a mismatch
	// rather than reading back into the configuration. The check sits above the
	// rest of the driver checks so that a bad key still fails as early as the
	// decoder used to refuse it.
	if validator, ok := drv.(driver.ConfigValidator); ok {
		if err := validator.ValidateDriverOptions(cfg.Broker.DriverOptions); err != nil {
			return err
		}
	} else if err := validateOptionKeys(cfg.Broker.DriverOptions, cfg.Broker.Driver); err != nil {
		return err
	}
	if (driverName == "kafka" || driverName == "rabbitmq") && len(cfg.Broker.Endpoints) == 0 {
		return fmt.Errorf("brokerkit: broker.endpoints must not be empty")
	}
	if driverName == "inmem" && cfg.Env == "prod" {
		return fmt.Errorf("brokerkit: broker.driver inmem is not allowed in prod")
	}
	if cfg.Broker.MaxReconnectAttempts < 0 {
		return fmt.Errorf("brokerkit: broker.maxReconnectAttempts must not be negative")
	}
	if cfg.Broker.DefaultPrefetch < 0 || cfg.Broker.DefaultPrefetch > maxPrefetch {
		return fmt.Errorf("brokerkit: broker.defaultPrefetch must be between 0 and %d", maxPrefetch)
	}
	if cfg.Env == "prod" && cfg.Broker.SASL.Mechanism != "" && !cfg.Broker.TLS.Enabled {
		return fmt.Errorf("brokerkit: broker.sasl.mechanism requires broker.tls.enabled in prod")
	}
	if driverName == "rabbitmq" && cfg.Broker.TLS.Enabled {
		for _, endpoint := range cfg.Broker.Endpoints {
			parsed, err := url.Parse(endpoint)
			if err != nil {
				return errors.New("brokerkit: broker.tls.enabled requires a valid amqps:// endpoint")
			}
			if parsed.Scheme != "amqps" {
				return fmt.Errorf("brokerkit: broker.tls.enabled requires an amqps:// endpoint; got %q", parsed.Scheme)
			}
		}
	}

	if cfg.Env == "prod" && cfg.Broker.TLS.InsecureSkipVerify {
		return fmt.Errorf("brokerkit: broker.tls.insecureSkipVerify must be false in prod")
	}
	if cfg.Topology.Policy < TopologyDeclare || cfg.Topology.Policy > TopologyNone {
		return fmt.Errorf("brokerkit: topology.policy %d is unsupported", cfg.Topology.Policy)
	}
	if cfg.Env == "prod" && cfg.Topology.Policy == TopologyDeclare {
		return fmt.Errorf("brokerkit: topology.policy must not be declare in prod")
	}
	if cfg.Env == "prod" && driverName == "rabbitmq" && cfg.Broker.DriverOptions["rabbitmq.queueType"] != "quorum" {
		return fmt.Errorf("brokerkit: broker.rabbitmq.queueType must be quorum in prod")
	}
	if cfg.Codec.MaxBodyBytes <= 0 {
		return fmt.Errorf("brokerkit: codec.maxBodyBytes must be positive")
	}
	if cfg.Codec.MaxHeaderBytes <= 0 {
		return fmt.Errorf("brokerkit: codec.maxHeaderBytes must be positive")
	}
	if err := validateLifecycleConfig(cfg.Lifecycle); err != nil {
		return err
	}
	if err := validatePriorityList("topology.priorities", cfg.Topology.Priorities); err != nil {
		return err
	}
	if driverName == "rabbitmq" {
		// A malformed value must fail at load even with no subscription to
		// compare it against; validateSubscription checks the bound itself.
		if _, err := durationOption(cfg.Broker.DriverOptions, "rabbitmq.consumerTimeout", 90*time.Second); err != nil {
			return err
		}
	}
	for name, subscription := range cfg.Subscriptions {
		if err := validateSubscription(cfg, driverName, name, subscription); err != nil {
			return err
		}
	}
	if driverName == "kafka" {
		// Keep these fallback values synchronized with the Kafka driver.
		sessionTimeout, err := durationOption(cfg.Broker.DriverOptions, "kafka.sessionTimeout", 45*time.Second)
		if err != nil {
			return err
		}
		rebalanceTimeout, err := durationOption(cfg.Broker.DriverOptions, "kafka.rebalanceTimeout", 60*time.Second)
		if err != nil {
			return err
		}
		if kafkarules.ExceedsKafkaDrainBound(cfg.Lifecycle.RebalanceDrainTimeout, sessionTimeout) {
			return fmt.Errorf(
				"brokerkit: lifecycle.rebalanceDrainTimeout %s exceeds 0.6 x broker.kafka.sessionTimeout %s (broker.kafka.rebalanceTimeout=%s)",
				cfg.Lifecycle.RebalanceDrainTimeout,
				sessionTimeout,
				rebalanceTimeout,
			)
		}
		if kafkarules.ExceedsKafkaDrainBound(cfg.Lifecycle.RebalanceDrainTimeout, rebalanceTimeout) {
			return fmt.Errorf(
				"brokerkit: lifecycle.rebalanceDrainTimeout %s exceeds 0.6 x broker.kafka.rebalanceTimeout %s (broker.kafka.sessionTimeout=%s)",
				cfg.Lifecycle.RebalanceDrainTimeout,
				rebalanceTimeout,
				sessionTimeout,
			)
		}
	}
	return nil
}

func validatePrefetch(name string, prefetch int) error {
	if prefetch < 0 {
		return fmt.Errorf("brokerkit: subscriptions.%s.prefetch must be zero for automatic sizing or positive", name)
	}
	if prefetch > maxPrefetch {
		return fmt.Errorf("brokerkit: subscriptions.%s.prefetch %d must be at most %d", name, prefetch, maxPrefetch)
	}
	return nil
}

func validatePriorityList(path string, priorities []Priority) error {
	if len(priorities) == 0 {
		return fmt.Errorf("brokerkit: %s must not be empty", path)
	}
	seen := make(map[Priority]struct{}, len(priorities))
	for _, priority := range priorities {
		if !priority.Valid() {
			return fmt.Errorf("brokerkit: %s contains invalid priority %d", path, priority)
		}
		if _, ok := seen[priority]; ok {
			return fmt.Errorf("brokerkit: %s contains duplicate priority %s", path, priority.String())
		}
		seen[priority] = struct{}{}
	}
	return nil
}

func validateRetryConfig(path string, retry RetryConfig) error {
	if retry.MaxAttempts < 1 || retry.MaxAttempts > 20 {
		return fmt.Errorf("brokerkit: %s.maxAttempts must be between 1 and 20", path)
	}
	if retry.InitialInterval < 0 {
		return fmt.Errorf("brokerkit: %s.initialInterval must not be negative", path)
	}
	if retry.Multiplier < 0 || math.IsNaN(retry.Multiplier) || math.IsInf(retry.Multiplier, 0) {
		return fmt.Errorf("brokerkit: %s.multiplier must be finite and non-negative", path)
	}
	if retry.MaxInterval < 0 {
		return fmt.Errorf("brokerkit: %s.maxInterval must not be negative", path)
	}
	if retry.MaxAttempts > 1 && len(retry.Tiers) == 0 {
		for attempt := 1; attempt < retry.MaxAttempts; attempt++ {
			if retry.DelayFor(attempt) == 0 {
				return fmt.Errorf("brokerkit: %s retry delay must be positive", path)
			}
		}
	}
	for i, tier := range retry.Tiers {
		if tier <= 0 {
			return fmt.Errorf("brokerkit: %s.tiers[%d] must be positive", path, i)
		}
		if tier > maxRetryDelay {
			return fmt.Errorf("brokerkit: %s.tiers[%d] %s exceeds the longest retry delay, %s", path, i, tier, maxRetryDelay)
		}
	}
	for attempt := 1; attempt < retry.MaxAttempts; attempt++ {
		if delay := retry.DelayFor(attempt); delay > maxRetryDelay {
			return fmt.Errorf("brokerkit: %s retry delay %s after attempt %d exceeds the longest retry delay, %s", path, delay, attempt, maxRetryDelay)
		}
	}
	return nil
}

// maxRetryDelay is the longest retry delay a subscription may configure. A
// RabbitMQ message expiration is a 32-bit count of milliseconds, so a longer
// tier would release its copies early; the same limit applies to every driver
// so a configuration does not change meaning when the broker does.
const maxRetryDelay = math.MaxInt32 * time.Millisecond

func validateLifecycleConfig(lifecycle LifecycleConfig) error {
	// drainTimeout is not part of the general zero-means-unset rule: the
	// runtime does not merge a default onto it outside the LoadConfig path,
	// so a zero value would reach the drain deadline as unbounded shutdown
	// rather than a default. It must be positive, not merely non-negative.
	if lifecycle.DrainTimeout <= 0 {
		return fmt.Errorf("brokerkit: lifecycle.drainTimeout must be positive")
	}
	values := []struct {
		name  string
		value time.Duration
	}{
		{name: "handlerGrace", value: lifecycle.HandlerGrace},
		{name: "consumerDrainTimeout", value: lifecycle.ConsumerDrainTimeout},
		{name: "closeTimeout", value: lifecycle.CloseTimeout},
		{name: "rebalanceDrainTimeout", value: lifecycle.RebalanceDrainTimeout},
	}
	for _, item := range values {
		if item.value < 0 {
			return fmt.Errorf("brokerkit: lifecycle.%s must not be negative", item.name)
		}
	}
	return nil
}

func durationOption(options map[string]string, key string, fallback time.Duration) (time.Duration, error) {
	value, ok := options[key]
	if !ok {
		return fallback, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("brokerkit: %s %q must be a duration: %w", key, value, err)
	}
	return duration, nil
}

type rawTopologyPolicy TopologyPolicy

func (p *rawTopologyPolicy) UnmarshalYAML(value *yaml.Node) error {
	switch value.Value {
	case "declare":
		*p = rawTopologyPolicy(TopologyDeclare)
	case "verify":
		*p = rawTopologyPolicy(TopologyVerify)
	case "none":
		*p = rawTopologyPolicy(TopologyNone)
	default:
		return fmt.Errorf("unsupported topology policy %q", value.Value)
	}
	return nil
}

type rawMode Mode

func (m *rawMode) UnmarshalYAML(value *yaml.Node) error {
	switch value.Value {
	case "unordered":
		*m = rawMode(Unordered)
	case "orderedByKey":
		*m = rawMode(OrderedByKey)
	default:
		return fmt.Errorf("unsupported mode %q", value.Value)
	}
	return nil
}

type rawPolicy UnmatchedPolicy

func (p *rawPolicy) UnmarshalYAML(value *yaml.Node) error {
	switch value.Value {
	case "ignore":
		*p = rawPolicy(Ignore)
	case "deadletter":
		*p = rawPolicy(DeadLetter)
	default:
		return fmt.Errorf("unsupported unmatched policy %q", value.Value)
	}
	return nil
}

type rawPriority Priority

func (p *rawPriority) UnmarshalYAML(value *yaml.Node) error {
	priority, err := ParsePriority(value.Value)
	if err != nil {
		return err
	}
	*p = rawPriority(priority)
	return nil
}

func defaultSubscription() SubscriptionConfig {
	return SubscriptionConfig{
		Concurrency: 16, Priorities: []Priority{PriorityHigh, PriorityMedium, PriorityLow},
		Fairness: FairnessConfig{Weights: map[Priority]int{PriorityHigh: 8, PriorityMedium: 4, PriorityLow: 1}, Budgets: map[Priority]time.Duration{PriorityHigh: 5 * time.Second, PriorityMedium: 30 * time.Second, PriorityLow: 120 * time.Second}, RetryWeightDivisor: 2, PrefetchFactor: 2},
		Retry:    RetryConfig{MaxAttempts: 4, InitialInterval: time.Second, Multiplier: 5, MaxInterval: 30 * time.Second}, HandlerTimeout: 30 * time.Second,
	}
}

func decodeSubscription(node *yaml.Node, dst *SubscriptionConfig) error {
	if err := requireKnownKeys(node, "topics", "mode", "concurrency", "prefetch", "priorities", "fairness", "retry", "handlerTimeout", "unmatchedPolicy"); err != nil {
		return err
	}
	var raw struct {
		Topics          []string      `yaml:"topics"`
		Mode            rawMode       `yaml:"mode"`
		Concurrency     int           `yaml:"concurrency"`
		Prefetch        int           `yaml:"prefetch"`
		Priorities      []rawPriority `yaml:"priorities"`
		Fairness        rawNode       `yaml:"fairness"`
		Retry           rawNode       `yaml:"retry"`
		HandlerTimeout  time.Duration `yaml:"handlerTimeout"`
		UnmatchedPolicy rawPolicy     `yaml:"unmatchedPolicy"`
	}
	raw.Topics = dst.Topics
	raw.Mode = rawMode(dst.Mode)
	raw.Concurrency = dst.Concurrency
	raw.Prefetch = dst.Prefetch
	raw.HandlerTimeout = dst.HandlerTimeout
	raw.UnmatchedPolicy = rawPolicy(dst.UnmatchedPolicy)
	if err := node.Decode(&raw); err != nil {
		return err
	}
	dst.Topics = raw.Topics
	dst.Mode = Mode(raw.Mode)
	dst.Concurrency = raw.Concurrency
	dst.Prefetch = raw.Prefetch
	dst.HandlerTimeout = raw.HandlerTimeout
	dst.UnmatchedPolicy = UnmatchedPolicy(raw.UnmatchedPolicy)
	if hasMappingKey(node, "priorities") {
		dst.Priorities = toPriorities(raw.Priorities)
	}
	if raw.Fairness.node != nil && raw.Fairness.node.Tag != "!!null" {
		if err := decodeFairness(raw.Fairness.node, &dst.Fairness); err != nil {
			return err
		}
	}
	if raw.Retry.node != nil && raw.Retry.node.Tag != "!!null" {
		if err := decodeRetry(raw.Retry.node, &dst.Retry); err != nil {
			return err
		}
	}
	dst.presence = subscriptionPresenceFromNode(node)
	return nil
}

func decodeRetry(node *yaml.Node, dst *RetryConfig) error {
	if err := requireKnownKeys(node, "maxAttempts", "initialInterval", "multiplier", "maxInterval", "tiers"); err != nil {
		return err
	}
	raw := struct {
		MaxAttempts     int             `yaml:"maxAttempts"`
		InitialInterval time.Duration   `yaml:"initialInterval"`
		Multiplier      float64         `yaml:"multiplier"`
		MaxInterval     time.Duration   `yaml:"maxInterval"`
		Tiers           []time.Duration `yaml:"tiers"`
	}{dst.MaxAttempts, dst.InitialInterval, dst.Multiplier, dst.MaxInterval, dst.Tiers}
	if err := node.Decode(&raw); err != nil {
		return err
	}
	*dst = RetryConfig(raw)
	return nil
}

func mergePriorityMap[V any](dst *map[Priority]V, raw map[string]V, path string) error {
	if raw == nil {
		return nil
	}
	merged := maps.Clone(*dst)
	if merged == nil {
		merged = make(map[Priority]V, len(raw))
	}
	for name, val := range raw {
		priority, err := ParsePriority(name)
		if err != nil {
			return fmt.Errorf("brokerkit: %s.%s: %w", path, name, err)
		}
		merged[priority] = val
	}
	*dst = merged
	return nil
}

func decodeFairness(node *yaml.Node, dst *FairnessConfig) error {
	if err := requireKnownKeys(node, "weights", "budgets", "retryWeightDivisor", "prefetchFactor", "disableDeadlinePromotion"); err != nil {
		return err
	}
	var raw struct {
		Weights                  map[string]int           `yaml:"weights"`
		Budgets                  map[string]time.Duration `yaml:"budgets"`
		RetryWeightDivisor       int                      `yaml:"retryWeightDivisor"`
		PrefetchFactor           int                      `yaml:"prefetchFactor"`
		DisableDeadlinePromotion bool                     `yaml:"disableDeadlinePromotion"`
	}
	raw.RetryWeightDivisor = dst.RetryWeightDivisor
	raw.PrefetchFactor = dst.PrefetchFactor
	raw.DisableDeadlinePromotion = dst.DisableDeadlinePromotion
	if err := node.Decode(&raw); err != nil {
		return err
	}
	dst.RetryWeightDivisor = raw.RetryWeightDivisor
	dst.PrefetchFactor = raw.PrefetchFactor
	dst.DisableDeadlinePromotion = raw.DisableDeadlinePromotion
	if err := mergePriorityMap(&dst.Weights, raw.Weights, "fairness.weights"); err != nil {
		return err
	}
	return mergePriorityMap(&dst.Budgets, raw.Budgets, "fairness.budgets")
}

func subscriptionPresenceFromNode(node *yaml.Node) subscriptionPresence {
	var presence subscriptionPresence
	if node == nil || node.Kind != yaml.MappingNode {
		return presence
	}
	for i := 0; i < len(node.Content); i += 2 {
		switch node.Content[i].Value {
		case "topics":
			presence.Topics = true
		case "mode":
			presence.Mode = true
		case "concurrency":
			presence.Concurrency = true
		case "prefetch":
			presence.Prefetch = true
		case "priorities":
			presence.Priorities = true
		case "fairness":
			presence.Fairness = true
		case "retry":
			presence.Retry = true
		case "handlerTimeout":
			presence.HandlerTimeout = true
		case "unmatchedPolicy":
			presence.UnmatchedPolicy = true
		}
	}
	return presence
}

func requireKnownKeys(node *yaml.Node, keys ...string) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("brokerkit: expected mapping")
	}
	known := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		known[key] = struct{}{}
	}
	for i := 0; i < len(node.Content); i += 2 {
		if _, ok := known[node.Content[i].Value]; !ok {
			return fmt.Errorf("brokerkit: unknown key %q", node.Content[i].Value)
		}
	}
	return nil
}
