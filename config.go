package brokerkit

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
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

// Mode selects the delivery order a Subscription preserves. Its zero value,
// Unordered, makes no ordering guarantee.
type Mode int

const (
	// Unordered is the default delivery mode. Deliveries run in parallel, also
	// those from one Kafka partition, so handlers must protect shared state.
	Unordered Mode = iota
	// OrderedByKey requests per-key delivery order: deliveries that share a key
	// are handled one at a time, and different keys run in parallel. The guarantee ends at a retry: a delivery that
	// fails is acknowledged as soon as its retry copy is stored, which releases
	// the key, so a later delivery with that key is handled before the retry
	// comes back.
	OrderedByKey
	// OrderedByPartition requests one delivery at a time from each broker
	// partition of a destination, so a slow handler holds back its whole
	// partition. Partitions are handled concurrently. Retries end the guarantee
	// as they do for OrderedByKey. Subscribe refuses this mode on a broker
	// without partitions, such as RabbitMQ.
	OrderedByPartition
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

	// presence holds the YAML keys the block named, whose explicit zero value
	// must win over a documented default during the later Go subscription merge.
	presence map[string]bool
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
	if err := validateConfig(cfg, cfg.Broker.Driver, nil); err != nil {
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
		if !p["concurrency"] {
			subscription.Concurrency = cmp.Or(subscription.Concurrency, subDefaults.Concurrency)
		}
		if !p["priorities"] && len(subscription.Priorities) == 0 {
			subscription.Priorities = append([]Priority(nil), subDefaults.Priorities...)
		}
		if !p["retry"] {
			subscription.Retry = mergeRetry(subDefaults.Retry, subscription.Retry)
		}
		if !p["fairness"] {
			subscription.Fairness = mergeFairness(subDefaults.Fairness, subscription.Fairness)
		}
		if !p["prefetch"] {
			subscription.Prefetch = cmp.Or(subscription.Prefetch, cfg.Broker.DefaultPrefetch)
		}
		if !p["handlerTimeout"] {
			subscription.HandlerTimeout = cmp.Or(subscription.HandlerTimeout, subDefaults.HandlerTimeout)
		}
		subscriptions[name] = subscription
	}
	cfg.Subscriptions = subscriptions
	return cfg
}

// yamlFields maps each key a YAML block accepts to what decodes its value. It is
// the only place a key is spelled, so a key cannot be accepted and not read.
type yamlFields map[string]func(*yaml.Node) error

// decode applies fields to node and returns the keys it named. A null block
// leaves every default in place.
func (fields yamlFields) decode(node *yaml.Node) (map[string]bool, error) {
	if node.Kind == yaml.AliasNode {
		node = node.Alias
	}
	if node.Tag == "!!null" {
		return nil, nil
	}
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("brokerkit: line %d: expected mapping", node.Line)
	}
	seen := make(map[string]bool, len(node.Content)/2)
	for i := 0; i < len(node.Content); i += 2 {
		key := node.Content[i].Value
		decode, known := fields[key]
		if !known {
			return nil, fmt.Errorf("brokerkit: unknown key %q", key)
		}
		if seen[key] {
			return nil, fmt.Errorf("brokerkit: line %d: key %q is already set", node.Content[i].Line, key)
		}
		seen[key] = true
		if err := decode(node.Content[i+1]); err != nil {
			return nil, err
		}
	}
	return seen, nil
}

func (fields yamlFields) block(node *yaml.Node) error {
	_, err := fields.decode(node)
	return err
}

// blockAt is block with path in front of any error.
func (fields yamlFields) blockAt(path string) func(*yaml.Node) error {
	return func(node *yaml.Node) error {
		if err := fields.block(node); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		return nil
	}
}

func yamlValue(dst any) func(*yaml.Node) error {
	return func(node *yaml.Node) error { return node.Decode(dst) }
}

// yamlEnum accepts exactly the spellings in values.
func yamlEnum[T any](what string, values map[string]T, dst *T) func(*yaml.Node) error {
	return func(node *yaml.Node) error {
		if node.Kind == yaml.AliasNode {
			node = node.Alias
		}
		if node.Tag == "!!null" {
			return nil
		}
		value, known := values[node.Value]
		if !known {
			return fmt.Errorf("unsupported %s %q", what, node.Value)
		}
		*dst = value
		return nil
	}
}

func yamlPriorities(dst *[]Priority) func(*yaml.Node) error {
	return func(node *yaml.Node) error {
		var names []string
		if err := node.Decode(&names); err != nil {
			return err
		}
		*dst = make([]Priority, len(names))
		for i, name := range names {
			priority, err := ParsePriority(name)
			if err != nil {
				return err
			}
			(*dst)[i] = priority
		}
		return nil
	}
}

// yamlPriorityMap merges a map keyed by priority name over dst's defaults.
func yamlPriorityMap[V any](dst *map[Priority]V, path string) func(*yaml.Node) error {
	return func(node *yaml.Node) error {
		var raw map[string]V
		if err := node.Decode(&raw); err != nil {
			return err
		}
		for name, value := range raw {
			priority, err := ParsePriority(name)
			if err != nil {
				return fmt.Errorf("brokerkit: %s.%s: %w", path, name, err)
			}
			(*dst)[priority] = value
		}
		return nil
	}
}

// decodeConfig decodes YAML into cfg, preserving defaults for omitted fields
// and rejecting unknown keys at every level.
func decodeConfig(data []byte, cfg *Config) error {
	var document yaml.Node
	if err := yaml.NewDecoder(bytes.NewReader(data)).Decode(&document); err != nil {
		return fmt.Errorf("brokerkit: invalid config: %w", err)
	}
	found := false
	err := yamlFields{"brokerkit": func(node *yaml.Node) error {
		found = node.Tag != "!!null"
		return configFields(cfg).block(node)
	}}.block(document.Content[0])
	if err != nil {
		return fmt.Errorf("brokerkit: invalid config: %w", err)
	}
	if !found {
		return errors.New("brokerkit: missing brokerkit configuration")
	}
	return nil
}

func configFields(cfg *Config) yamlFields {
	return yamlFields{
		"env":        yamlValue(&cfg.Env),
		"service":    yamlValue(&cfg.Service),
		"instanceId": yamlValue(&cfg.InstanceID),
		"broker":     brokerFields(&cfg.Broker).block,
		"topology": yamlFields{
			"policy":     yamlEnum("topology policy", map[string]TopologyPolicy{"declare": TopologyDeclare, "verify": TopologyVerify, "none": TopologyNone}, &cfg.Topology.Policy),
			"priorities": yamlPriorities(&cfg.Topology.Priorities),
		}.block,
		"codec": yamlFields{
			"default":        yamlValue(&cfg.Codec.Default),
			"maxHeaderBytes": yamlValue(&cfg.Codec.MaxHeaderBytes),
			"maxBodyBytes":   yamlValue(&cfg.Codec.MaxBodyBytes),
		}.block,
		"lifecycle": yamlFields{
			"drainTimeout":          yamlValue(&cfg.Lifecycle.DrainTimeout),
			"handlerGrace":          yamlValue(&cfg.Lifecycle.HandlerGrace),
			"consumerDrainTimeout":  yamlValue(&cfg.Lifecycle.ConsumerDrainTimeout),
			"closeTimeout":          yamlValue(&cfg.Lifecycle.CloseTimeout),
			"rebalanceDrainTimeout": yamlValue(&cfg.Lifecycle.RebalanceDrainTimeout),
		}.block,
		"subscriptions": func(node *yaml.Node) error {
			var raw map[string]yaml.Node
			if err := node.Decode(&raw); err != nil {
				return err
			}
			for name, block := range raw {
				sub := defaultSubscription()
				var err error
				if sub.presence, err = subscriptionFields(&sub).decode(&block); err != nil {
					return fmt.Errorf("brokerkit: subscriptions.%s: %w", name, err)
				}
				cfg.Subscriptions[name] = sub
			}
			return nil
		},
	}
}

func subscriptionFields(sub *SubscriptionConfig) yamlFields {
	return yamlFields{
		"topics":      yamlValue(&sub.Topics),
		"mode":        yamlEnum("mode", map[string]Mode{"unordered": Unordered, "orderedByKey": OrderedByKey, "orderedByPartition": OrderedByPartition}, &sub.Mode),
		"concurrency": yamlValue(&sub.Concurrency),
		"prefetch":    yamlValue(&sub.Prefetch),
		"priorities":  yamlPriorities(&sub.Priorities),
		"fairness": yamlFields{
			"weights":                  yamlPriorityMap(&sub.Fairness.Weights, "fairness.weights"),
			"budgets":                  yamlPriorityMap(&sub.Fairness.Budgets, "fairness.budgets"),
			"retryWeightDivisor":       yamlValue(&sub.Fairness.RetryWeightDivisor),
			"prefetchFactor":           yamlValue(&sub.Fairness.PrefetchFactor),
			"disableDeadlinePromotion": yamlValue(&sub.Fairness.DisableDeadlinePromotion),
		}.block,
		"retry": yamlFields{
			"maxAttempts":     yamlValue(&sub.Retry.MaxAttempts),
			"initialInterval": yamlValue(&sub.Retry.InitialInterval),
			"multiplier":      yamlValue(&sub.Retry.Multiplier),
			"maxInterval":     yamlValue(&sub.Retry.MaxInterval),
			"tiers":           yamlValue(&sub.Retry.Tiers),
		}.block,
		"handlerTimeout":  yamlValue(&sub.HandlerTimeout),
		"unmatchedPolicy": yamlEnum("unmatched policy", map[string]UnmatchedPolicy{"ignore": Ignore, "deadletter": DeadLetter}, &sub.UnmatchedPolicy),
	}
}

func applyEnvironment(cfg *Config) {
	for name, dst := range map[string]*string{
		"BROKERKIT_ENV":           &cfg.Env,
		"BROKERKIT_SERVICE":       &cfg.Service,
		"BROKERKIT_INSTANCE_ID":   &cfg.InstanceID,
		"BROKERKIT_BROKER_DRIVER": &cfg.Broker.Driver,
	} {
		if v, ok := os.LookupEnv(name); ok {
			*dst = v
		}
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
// safely serve as one dot-separated destination segment. The environment is read
// back from the source up to its first slash, so a dot or a slash would let two
// configurations name the same queue: "prod/us" would share the destinations of
// "prod", and env "a" with topic "b.c" those of env "a.b" with topic "c".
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

func validateConfig(cfg Config, driverName string, drv driver.Driver) error {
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
	if err := validateOptionKeys(cfg.Broker.DriverOptions, cfg.Broker.Driver); err != nil {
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
	for i, tier := range retry.Tiers {
		if tier <= 0 {
			return fmt.Errorf("brokerkit: %s.tiers[%d] must be positive", path, i)
		}
		if tier > maxRetryDelay {
			return fmt.Errorf("brokerkit: %s.tiers[%d] %s exceeds the longest retry delay, %s", path, i, tier, maxRetryDelay)
		}
	}
	for attempt := 1; attempt < retry.MaxAttempts; attempt++ {
		delay := retry.DelayFor(attempt)
		if delay == 0 {
			return fmt.Errorf("brokerkit: %s retry delay must be positive", path)
		}
		if delay > maxRetryDelay {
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
	// normalizeConfig has already replaced a zero drainTimeout with the default.
	// Refuse one here all the same: a zero would reach the drain deadline as an
	// unbounded shutdown.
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

func defaultSubscription() SubscriptionConfig {
	return SubscriptionConfig{
		Concurrency: 16, Priorities: []Priority{PriorityHigh, PriorityMedium, PriorityLow},
		Fairness: FairnessConfig{Weights: map[Priority]int{PriorityHigh: 8, PriorityMedium: 4, PriorityLow: 1}, Budgets: map[Priority]time.Duration{PriorityHigh: 5 * time.Second, PriorityMedium: 30 * time.Second, PriorityLow: 120 * time.Second}, RetryWeightDivisor: 2, PrefetchFactor: 2},
		Retry:    RetryConfig{MaxAttempts: 4, InitialInterval: time.Second, Multiplier: 5, MaxInterval: 30 * time.Second}, HandlerTimeout: 30 * time.Second,
	}
}
