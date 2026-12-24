package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/util"
	"github.com/bktrung/brokerkit/internal/version"
)

// franz-go is pinned for the Kafka 4.2.1 fixture and its fetch, pause, commit,
// and rebalance behavior.

var (
	_ driver.Driver = Driver{}
	_ driver.Conn   = (*conn)(nil)
	_ driver.Admin  = (*admin)(nil)
)

var (
	errMissingEndpoints = errors.New("kafka: broker endpoints must not be empty")
	// Fixed text so URI credentials are never echoed in errors.
	errEndpointNotHostPort = errors.New("kafka: broker endpoints must be host:port; put credentials in broker.sasl")
	errBrokerConfig        = errors.New("kafka: invalid broker configuration")
	errProtocolResponse    = errors.New("kafka: invalid protocol response")
	errConnClosing         = errors.New("kafka: connection is closing")
)

// Driver is a stateless Kafka driver factory.
type Driver struct{}

const (
	franzMinProducerBatchBytes  = 512
	franzMaxProducerBatchBytes  = 1 << 30
	kafkaV2RecordBatchBaseBytes = 65
)

// parsedOptions holds all broker.kafka.* options parsed once in Open.
type parsedOptions struct {
	parsed               bool
	staticMembership     bool
	balancer             kgo.GroupBalancer
	compression          []kgo.CompressionCodec
	batchLinger          time.Duration
	fetchMaxBytes        int32
	fetchMaxWait         time.Duration
	maxUncommittedSpan   int64
	sessionTimeout       time.Duration
	rebalanceTimeout     time.Duration
	maxExpectedInstances int32
}

func defaultParsedOptions() parsedOptions {
	return parsedOptions{
		staticMembership:   true,
		balancer:           kgo.CooperativeStickyBalancer(),
		compression:        []kgo.CompressionCodec{kgo.SnappyCompression(), kgo.NoCompression()},
		batchLinger:        defaultKafkaBatchLinger,
		fetchMaxBytes:      defaultKafkaFetchMaxBytes,
		fetchMaxWait:       defaultKafkaFetchMaxWait,
		maxUncommittedSpan: defaultKafkaMaxUncommittedSpan,
		sessionTimeout:     defaultKafkaSessionTimeout,
		rebalanceTimeout:   defaultKafkaRebalanceTimeout,
	}
}

func parseOptions(options map[string]string) (parsedOptions, error) {
	staticMembership, err := resolveStaticMembership(options)
	if err != nil {
		return parsedOptions{}, err
	}
	balancer, err := resolveBalancer(options)
	if err != nil {
		return parsedOptions{}, err
	}
	compression, err := resolveCompression(options)
	if err != nil {
		return parsedOptions{}, err
	}
	batchLinger, err := resolveBatchLinger(options)
	if err != nil {
		return parsedOptions{}, err
	}
	fetchMaxBytes, err := resolveFetchMaxBytes(options)
	if err != nil {
		return parsedOptions{}, err
	}
	fetchMaxWait, err := resolveFetchMaxWait(options)
	if err != nil {
		return parsedOptions{}, err
	}
	maxUncommittedSpan, err := resolveMaxUncommittedSpan(options)
	if err != nil {
		return parsedOptions{}, err
	}
	sessionTimeout, err := resolveSessionTimeout(options)
	if err != nil {
		return parsedOptions{}, err
	}
	rebalanceTimeout, err := resolveRebalanceTimeoutOption(options)
	if err != nil {
		return parsedOptions{}, err
	}
	maxExpectedInstances, err := resolveMaxExpectedInstances(options)
	if err != nil {
		return parsedOptions{}, err
	}
	return parsedOptions{
		parsed:               true,
		staticMembership:     staticMembership,
		balancer:             balancer,
		compression:          compression,
		batchLinger:          batchLinger,
		fetchMaxBytes:        fetchMaxBytes,
		fetchMaxWait:         fetchMaxWait,
		maxUncommittedSpan:   maxUncommittedSpan,
		sessionTimeout:       sessionTimeout,
		rebalanceTimeout:     rebalanceTimeout,
		maxExpectedInstances: maxExpectedInstances,
	}, nil
}

func (o parsedOptions) producerOpts() []kgo.Opt {
	return []kgo.Opt{
		kgo.ProducerBatchCompression(o.compression...),
		kgo.ProducerLinger(o.batchLinger),
		// Without this, franz-go keeps a record that may already be written until the broker
		// answers, however long that takes, and Publish outlasts its context. The price is a
		// possible duplicate when the caller publishes it again.
		kgo.AllowIdempotentProduceCancellation(),
	}
}

func (o parsedOptions) consumerOpts() []kgo.Opt {
	return []kgo.Opt{
		kgo.FetchMaxBytes(o.fetchMaxBytes),
		kgo.SessionTimeout(o.sessionTimeout),
		kgo.RebalanceTimeout(o.rebalanceTimeout),
	}
}

// conn owns the client used for connection, producer, and metadata operations.
// Consumer instances clone clientOpts so each can own its consumer group.
type conn struct {
	client                *kgo.Client
	clientOpts            []kgo.Opt
	opts                  parsedOptions
	driverOptions         map[string]string
	instanceID            string
	logger                *slog.Logger
	rebalanceDrainTimeout time.Duration
	staticMembership      bool
	balancer              kgo.GroupBalancer
	caps                  driver.Capabilities
	info                  driver.BrokerInfo
	consumers             map[*consumer]struct{}
	producers             map[*producer]struct{}
	mu                    sync.RWMutex
	lifecycleMu           chan struct{}
	lifecycleOnce         sync.Once
	closeOnce             sync.Once
	publishFault          atomic.Int32
	closeFault            atomic.Bool
	publishFailed         atomic.Bool // the last publish had a record the client could not write
	closing               bool
	closed                bool
	// maintenanceGate serializes destructive metadata sequences. It is on the conn because Admin
	// returns a new facade per call, so a mutex on admin would not coordinate them.
	maintenanceGate chan struct{}
}

// effectiveOptions returns the pre-parsed options from Open, falling back to
// parsing driverOptions when a test builds or mutates a conn directly.
func (c *conn) effectiveOptions() (parsedOptions, error) {
	if c == nil {
		return defaultParsedOptions(), nil
	}
	if c.driverOptions != nil {
		return parseOptions(c.driverOptions)
	}
	if c.opts.parsed {
		return c.opts, nil
	}
	opts := defaultParsedOptions()
	opts.staticMembership = c.staticMembership
	if c.balancer != nil {
		opts.balancer = c.balancer
	}
	return opts, nil
}

// Name returns the stable Kafka driver key.
func (Driver) Name() string { return "kafka" }

// Capabilities reports the Kafka features available to every connection.
func (Driver) Capabilities() driver.Capabilities {
	return driver.Capabilities{
		PerMessageAck:       false,
		OrderedByKey:        true,
		OrderedByPartition:  true,
		NativeDeliveryCount: false,
		NativeDLQ:           false,
		ConsumerScaling:     driver.ScalingPartitionBound,
		Fanout:              driver.FanoutAtConsume,
		LagQueryable:        true,
	}
}

// Open establishes a Kafka connection after verifying liveness, metadata,
// broker configuration, and API versions.
func (Driver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("open", driver.KindTransient, err)
	}
	// Resolve every option before dialing, so a bad value is reported by its key and not as a
	// later connection or group failure.
	parsedOpts, err := parseOptions(cfg.DriverOptions)
	if err != nil {
		return nil, classify("open", driver.KindFatal, err)
	}
	if len(cfg.Endpoints) == 0 {
		return nil, classify("open", driver.KindFatal, errMissingEndpoints)
	}
	for _, endpoint := range cfg.Endpoints {
		if strings.Contains(endpoint, "://") || strings.Contains(endpoint, "@") {
			return nil, classify("open", driver.KindFatal, errEndpointNotHostPort)
		}
	}

	openCtx := ctx
	if cfg.ConnectTimeout > 0 {
		var cancel context.CancelFunc
		openCtx, cancel = context.WithTimeout(ctx, cfg.ConnectTimeout)
		defer cancel()
	}

	// Durability must not depend on franz-go defaults, and no test here can observe a
	// leader-only acknowledgement during a broker failure, so keep all-ISR acknowledgements
	// explicit. Idempotent writes stay enabled by default.
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Endpoints...),
		kgo.ClientID(cfg.ClientID),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	}
	if cfg.TLS != nil && cfg.TLS.Enabled {
		if err := validateTLSConfig(cfg.Endpoints, cfg.TLS); err != nil {
			return nil, classify("open", driver.KindFatal, err)
		}
		tlsConfig, err := util.BuildTLSConfig(cfg.TLS, "kafka")
		if err != nil {
			return nil, classify("open", driver.KindFatal, err)
		}
		opts = append(opts, kgo.DialTLSConfig(tlsConfig))
	}
	mechanism, err := makeSASLMechanism(cfg.SASL)
	if err != nil {
		return nil, classify("open", driver.KindFatal, err)
	}
	if mechanism != nil {
		opts = append(opts, kgo.SASL(mechanism))
	}
	var producerBatchBytes atomic.Int32
	producerBatchBytes.Store(int32(franzMinProducerBatchBytes))
	opts = append(opts, kgo.ProducerBatchMaxBytesFn(func(string) int32 {
		return producerBatchBytes.Load()
	}))
	// Consumer options go in the shared list because each consumer clones it for the client that
	// owns its group.
	opts = append(opts, parsedOpts.consumerOpts()...)
	// Keep producer opts off opts: franz-go compacts the codec slice in place,
	// and consumers clone opts concurrently.
	producerClientOpts := append(append([]kgo.Opt(nil), opts...), parsedOpts.producerOpts()...)

	client, err := kgo.NewClient(producerClientOpts...)
	if err != nil {
		return nil, classify("open", driver.KindFatal, err)
	}
	keepClient := false
	defer func() {
		if !keepClient {
			client.Close()
		}
	}()

	adm := kadm.NewClient(client)
	var (
		metadata        kadm.Metadata
		brokerSettings  brokerConfig
		versionResponse *kmsg.ApiVersionsResponse
	)
	for {
		if err := client.Ping(openCtx); err != nil {
			if retryErr := retryOpen(openCtx, err); retryErr != nil {
				return nil, retryErr
			}
			continue
		}
		metadata, err = adm.BrokerMetadata(openCtx)
		if err != nil {
			if retryErr := retryOpen(openCtx, err); retryErr != nil {
				return nil, retryErr
			}
			continue
		}
		brokerSettings, err = readBrokerConfig(openCtx, adm, metadata.Controller)
		if err != nil {
			if retryErr := retryOpen(openCtx, err); retryErr != nil {
				return nil, retryErr
			}
			continue
		}
		if err := validateKafkaSessionTimeout(parsedOpts.sessionTimeout, brokerSettings); err != nil {
			return nil, classify("open", driver.KindFatal, err)
		}
		versionResponse, err = apiVersions(openCtx, client)
		if err != nil {
			if retryErr := retryOpen(openCtx, err); retryErr != nil {
				return nil, retryErr
			}
			continue
		}
		break
	}

	effectiveBatchBytes, err := effectiveProducerBatchBytes(brokerSettings.messageMaxBytes)
	if err != nil {
		return nil, classify("open", driver.KindFatal, err)
	}
	producerBatchBytes.Store(int32(effectiveBatchBytes)) //nolint:gosec // effectiveProducerBatchBytes bounds the value to the int32 range.

	rebalanceDrainTimeout := cfg.RebalanceDrainTimeout
	if rebalanceDrainTimeout == 0 {
		rebalanceDrainTimeout = defaultKafkaRebalanceDrainTimeout
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	keepClient = true
	return &conn{
		client:                client,
		clientOpts:            append([]kgo.Opt(nil), opts...),
		opts:                  parsedOpts,
		instanceID:            cfg.InstanceID,
		logger:                logger,
		rebalanceDrainTimeout: rebalanceDrainTimeout,
		staticMembership:      parsedOpts.staticMembership,
		balancer:              parsedOpts.balancer,
		caps:                  brokerCapabilities(maxKafkaBodyBytes(effectiveBatchBytes)),
		info:                  brokerInfo(metadata, versionResponse),
		consumers:             make(map[*consumer]struct{}),
		producers:             make(map[*producer]struct{}),
		maintenanceGate:       make(chan struct{}, 1),
	}, nil
}

func resolveStaticMembership(options map[string]string) (bool, error) {
	value, ok := options["kafka.staticMembership"]
	if !ok {
		return true, nil
	}
	enabled, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("kafka: invalid staticMembership %q; must be a boolean", value)
	}
	return enabled, nil
}

func effectiveProducerBatchBytes(brokerLimit int) (int, error) {
	if brokerLimit < franzMinProducerBatchBytes {
		return 0, fmt.Errorf(
			"%w: message.max.bytes %d is below franz-go minimum %d",
			errBrokerConfig,
			brokerLimit,
			franzMinProducerBatchBytes,
		)
	}
	if brokerLimit > franzMaxProducerBatchBytes {
		return franzMaxProducerBatchBytes, nil
	}
	return brokerLimit, nil
}

func maxKafkaBodyBytes(batchLimit int) int {
	if batchLimit <= kafkaV2RecordBatchBaseBytes {
		return 0
	}
	low, high := 0, batchLimit-kafkaV2RecordBatchBaseBytes
	for low < high {
		mid := low + (high-low+1)/2
		if kafkaBareRecordBatchBytes(mid) <= batchLimit {
			low = mid
		} else {
			high = mid - 1
		}
	}
	return low
}

func kafkaPositiveVarintLen(value int) int {
	switch {
	case value < 1<<6:
		return 1
	case value < 1<<13:
		return 2
	case value < 1<<20:
		return 3
	case value < 1<<27:
		return 4
	default:
		return 5
	}
}

func kafkaBareRecordBatchBytes(bodyBytes int) int {
	recordLength := 1 + // attributes
		kbin.VarlongLen(0) + // timestamp delta
		kbin.VarintLen(0) + // offset delta
		kbin.VarintLen(0) + // empty key length
		kafkaPositiveVarintLen(bodyBytes) +
		bodyBytes +
		kbin.VarintLen(0) // empty header count
	return kafkaV2RecordBatchBaseBytes + kafkaPositiveVarintLen(recordLength) + recordLength
}

// brokerCapabilities adds the broker's size limit to the driver's capabilities. Kafka reports no
// header limit, so MaxHeaderBytes stays undeclared.
func brokerCapabilities(maxMessageBytes int) driver.Capabilities {
	caps := Driver{}.Capabilities()
	caps.MaxMessageBytes = maxMessageBytes
	caps.MaxHeaderBytes = 0
	return caps
}

type brokerConfig struct {
	messageMaxBytes           int
	groupMinSessionTimeout    time.Duration
	groupMaxSessionTimeout    time.Duration
	hasGroupMinSessionTimeout bool
	hasGroupMaxSessionTimeout bool
}

func readBrokerConfig(ctx context.Context, adm *kadm.Client, controller int32) (brokerConfig, error) {
	var (
		configs kadm.ResourceConfigs
		err     error
	)
	if controller >= 0 {
		configs, err = adm.DescribeBrokerConfigs(ctx, controller)
	} else {
		configs, err = adm.DescribeBrokerConfigs(ctx)
	}
	if err != nil {
		return brokerConfig{}, err
	}

	var settings brokerConfig
	messageMaxBytesFound := false
	for _, resource := range configs {
		if resource.Err != nil {
			return brokerConfig{}, resource.Err
		}
		for _, config := range resource.Configs {
			switch config.Key {
			case "message.max.bytes":
				if messageMaxBytesFound {
					continue
				}
				value := config.MaybeValue()
				limit, err := strconv.Atoi(value)
				if err != nil {
					return brokerConfig{}, fmt.Errorf("%w: invalid message.max.bytes %q", errBrokerConfig, value)
				}
				settings.messageMaxBytes = limit
				messageMaxBytesFound = true
			case "group.min.session.timeout.ms":
				timeout, err := parseKafkaSessionTimeoutConfig(config.Key, config.MaybeValue())
				if err != nil {
					return brokerConfig{}, err
				}
				settings.groupMinSessionTimeout = timeout
				settings.hasGroupMinSessionTimeout = true
			case "group.max.session.timeout.ms":
				timeout, err := parseKafkaSessionTimeoutConfig(config.Key, config.MaybeValue())
				if err != nil {
					return brokerConfig{}, err
				}
				settings.groupMaxSessionTimeout = timeout
				settings.hasGroupMaxSessionTimeout = true
			}
		}
	}
	if !messageMaxBytesFound {
		return brokerConfig{}, fmt.Errorf("%w: broker did not return message.max.bytes", errBrokerConfig)
	}
	return settings, nil
}

func parseKafkaSessionTimeoutConfig(key, value string) (time.Duration, error) {
	millis, err := strconv.ParseInt(value, 10, 64)
	if err != nil || millis < 0 || millis > int64((1<<63-1)/int64(time.Millisecond)) {
		return 0, fmt.Errorf("%w: invalid %s %q", errBrokerConfig, key, value)
	}
	return time.Duration(millis) * time.Millisecond, nil
}

func validateKafkaSessionTimeout(timeout time.Duration, settings brokerConfig) error {
	if settings.hasGroupMinSessionTimeout && timeout < settings.groupMinSessionTimeout {
		return fmt.Errorf(
			"%w: kafka.sessionTimeout %s is below broker group.min.session.timeout.ms %s",
			errBrokerConfig,
			timeout,
			settings.groupMinSessionTimeout,
		)
	}
	if settings.hasGroupMaxSessionTimeout && timeout > settings.groupMaxSessionTimeout {
		return fmt.Errorf(
			"%w: kafka.sessionTimeout %s is above broker group.max.session.timeout.ms %s",
			errBrokerConfig,
			timeout,
			settings.groupMaxSessionTimeout,
		)
	}
	return nil
}

// kafkaSoftwareVersion normalizes version to Kafka's accepted ClientSoftwareVersion pattern
// (alphanumeric, '.', '-', with an alphanumeric first and last character). A broker refuses the
// whole ApiVersions request otherwise, so "(devel)" becomes "devel" and "v1.2.3+dirty" becomes
// "v1.2.3-dirty".
func kafkaSoftwareVersion(version string) string {
	mapped := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '-':
			return r
		default:
			return '-'
		}
	}, version)
	if trimmed := strings.Trim(mapped, ".-"); trimmed != "" {
		return trimmed
	}
	return "unknown"
}

func apiVersions(ctx context.Context, client *kgo.Client) (*kmsg.ApiVersionsResponse, error) {
	request := kmsg.NewPtrApiVersionsRequest()
	request.Version = 4
	request.ClientSoftwareName = "brokerkit-kafka-driver"
	request.ClientSoftwareVersion = kafkaSoftwareVersion(version.SDK())
	response, err := client.Request(ctx, request)
	if err != nil {
		return nil, err
	}
	versions, ok := response.(*kmsg.ApiVersionsResponse)
	if !ok {
		return nil, fmt.Errorf("%w: unexpected ApiVersions response %T", errProtocolResponse, response)
	}
	if err := kerr.ErrorForCode(versions.ErrorCode); err != nil {
		return nil, err
	}
	return versions, nil
}

// brokerInfo leaves Version empty because Kafka does not report a release string.
func brokerInfo(metadata kadm.Metadata, versions *kmsg.ApiVersionsResponse) driver.BrokerInfo {
	info := driver.BrokerInfo{
		Kind:  "kafka",
		Nodes: make([]string, 0, len(metadata.Brokers)),
		Extra: make(map[string]string),
	}
	for _, broker := range metadata.Brokers {
		info.Nodes = append(info.Nodes, net.JoinHostPort(broker.Host, strconv.Itoa(int(broker.Port))))
	}
	if versions.FinalizedFeaturesEpoch >= 0 {
		for _, feature := range versions.FinalizedFeatures {
			if feature.Name == "metadata.version" {
				info.Extra["metadata.version"] = strconv.Itoa(int(feature.MaxVersionLevel))
				break
			}
		}
	}
	return info
}

// Capabilities returns the capabilities of this connection.
func (c *conn) Capabilities() driver.Capabilities { return c.caps }

// BrokerInfo returns metadata for the connected Kafka brokers.
func (c *conn) BrokerInfo() driver.BrokerInfo { return util.CopyBrokerInfo(c.info) }

// Producer creates a producer using cfg.
func (c *conn) Producer(ctx context.Context, cfg driver.ProducerConfig) (driver.Producer, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("producer", driver.KindTransient, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing || c.closed {
		return nil, classify("producer", driver.KindTransient, errConnClosing)
	}
	p := &producer{client: c.client, conn: c, cfg: cfg, clock: clock.NewReal()}
	if c.producers == nil {
		c.producers = make(map[*producer]struct{})
	}
	c.producers[p] = struct{}{}
	return p, nil
}

func (c *conn) admissionError(operation string) error {
	c.mu.RLock()
	closing := c.closing || c.closed
	c.mu.RUnlock()
	if closing {
		return classify(operation, driver.KindTransient, errConnClosing)
	}
	return nil
}

// Consumer creates a consumer group using cfg.
func (c *conn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	return newConsumer(ctx, c, cfg)
}

// Admin returns the topology administration surface for this connection.
func (c *conn) Admin() driver.Admin { return &admin{client: kadm.NewClient(c.client), conn: c} }

func (c *conn) acquireLifecycle(ctx context.Context) error {
	c.lifecycleOnce.Do(func() {
		c.lifecycleMu = make(chan struct{}, 1)
	})
	select {
	case c.lifecycleMu <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *conn) releaseLifecycle() { <-c.lifecycleMu }

func (c *conn) acquireMaintenance(ctx context.Context) error {
	select {
	case c.maintenanceGate <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *conn) releaseMaintenance() { <-c.maintenanceGate }

func (c *conn) log() *slog.Logger {
	if c.logger == nil {
		return slog.Default()
	}
	return c.logger
}

// Ping checks whether the Kafka cluster is reachable, and after a failed publish also whether the client
// can still publish. The client keeps a fatal answer to its producer ID request for good, so every later
// publish fails while the cluster stays reachable. Only a new client helps then. Ping does not ask for a
// producer ID without a failed publish, because a client that only consumes needs none.
func (c *conn) Ping(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("ping", driver.KindTransient, err)
	}
	if err := c.client.Ping(ctx); err != nil {
		return classify("ping", kafkaErrorKind(err), err)
	}
	if c.publishFailed.Load() {
		if _, _, err := c.client.ProducerID(ctx); err != nil && !kerr.IsRetriable(err) && !isContextError(err) {
			return classify("ping", kafkaErrorKind(err), fmt.Errorf("kafka: the client can no longer publish: %w", err))
		}
	}
	return nil
}

// Close releases the connection after its producers and consumers have closed.
func (c *conn) Close(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("close", driver.KindTransient, err)
	}
	if err := c.acquireLifecycle(ctx); err != nil {
		return classify("close", driver.KindTransient, err)
	}
	defer c.releaseLifecycle()
	if err := ctx.Err(); err != nil {
		return classify("close", driver.KindTransient, err)
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	if !c.closing && (len(c.consumers) != 0 || len(c.producers) != 0) {
		c.mu.Unlock()
		return classify("close", driver.KindFatal, driver.ErrResourcesOutstanding)
	}
	c.closing = true
	injected := c.closeFault.Swap(false)
	c.mu.Unlock()

	if injected {
		if _, hasDeadline := ctx.Deadline(); hasDeadline {
			<-ctx.Done()
			return classify("close", driver.KindTransient, ctx.Err())
		}
		return classify("close", driver.KindTransient, errors.New("injected close failure"))
	}

	c.closeOnce.Do(c.client.Close)
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return nil
}

func (c *conn) removeProducer(p *producer) {
	c.mu.Lock()
	delete(c.producers, p)
	c.mu.Unlock()
}

func validateSASLCredentials(settings *driver.SASLConfig) error {
	if settings.Username == "" || settings.Password == "" {
		return errors.New("kafka: SASL username and password must be non-empty")
	}
	return nil
}

func makeSASLMechanism(settings *driver.SASLConfig) (sasl.Mechanism, error) {
	if settings == nil {
		return nil, nil
	}
	switch strings.ToLower(settings.Mechanism) {
	case "":
		return nil, nil
	case "plain":
		if err := validateSASLCredentials(settings); err != nil {
			return nil, err
		}
		return plain.Auth{User: settings.Username, Pass: settings.Password}.AsMechanism(), nil
	case "scram-sha-256":
		if err := validateSASLCredentials(settings); err != nil {
			return nil, err
		}
		return scram.Auth{User: settings.Username, Pass: settings.Password}.AsSha256Mechanism(), nil
	case "scram-sha-512":
		if err := validateSASLCredentials(settings); err != nil {
			return nil, err
		}
		return scram.Auth{User: settings.Username, Pass: settings.Password}.AsSha512Mechanism(), nil
	default:
		return nil, fmt.Errorf("kafka: unsupported SASL mechanism %q", settings.Mechanism)
	}
}

func validateTLSConfig(endpoints []string, settings *driver.TLSConfig) error {
	if settings != nil && settings.Enabled && settings.InsecureSkipVerify && !util.IsTestEndpoint(endpoints, isLoopbackEndpoint) {
		return errors.New("kafka: insecure TLS is only allowed for a test endpoint")
	}
	return util.ValidateTLSConfig(settings)
}

func isLoopbackEndpoint(endpoint string) bool {
	host := endpoint
	if parsedHost, _, err := net.SplitHostPort(endpoint); err == nil {
		host = parsedHost
	} else if strings.Contains(endpoint, ":") {
		host = strings.TrimPrefix(strings.TrimSuffix(endpoint, "]"), "[")
		ip := net.ParseIP(host)
		return ip != nil && ip.IsLoopback()
	}
	return util.IsLoopbackHost(host)
}

func retryOpen(ctx context.Context, err error) error {
	kind := kafkaErrorKind(err)
	if kind != driver.KindTransient {
		return classify("open", kind, err)
	}
	if waitErr := util.WaitRetry(ctx, 250*time.Millisecond); waitErr != nil {
		return classify("open", driver.KindTransient, errors.Join(waitErr, err))
	}
	return nil
}

func kafkaErrorKind(err error) driver.Kind {
	switch {
	case errors.Is(err, kerr.TopicAuthorizationFailed),
		errors.Is(err, kerr.GroupAuthorizationFailed),
		errors.Is(err, kerr.ClusterAuthorizationFailed),
		errors.Is(err, kerr.TransactionalIDAuthorizationFailed),
		errors.Is(err, kerr.DelegationTokenAuthorizationFailed):
		return driver.KindPermission
	case errors.Is(err, kerr.MessageTooLarge),
		errors.Is(err, kerr.RecordListTooLarge):
		return driver.KindTooLarge
	case errors.Is(err, kerr.UnknownTopicOrPartition), errors.Is(err, kerr.UnknownTopicID):
		return driver.KindNotFound
	case errors.Is(err, kerr.SaslAuthenticationFailed),
		errors.Is(err, kerr.UnsupportedSaslMechanism),
		errors.Is(err, kerr.IllegalSaslState),
		errors.Is(err, kerr.UnsupportedVersion),
		errors.Is(err, kerr.InvalidRequest),
		errors.Is(err, kerr.SecurityDisabled),
		errors.Is(err, kerr.FencedInstanceID),
		errors.Is(err, kerr.InvalidTopicException),
		errors.Is(err, kerr.InvalidRecord),
		errors.Is(err, kerr.InvalidTimestamp),
		errors.Is(err, kerr.InvalidGroupID),
		errors.Is(err, kerr.InconsistentGroupProtocol),
		errors.Is(err, kerr.InvalidSessionTimeout),
		errors.Is(err, kerr.UnreleasedInstanceID),
		errors.Is(err, errBrokerConfig),
		errors.Is(err, errProtocolResponse):
		return driver.KindFatal
	default:
		return driver.KindTransient
	}
}

func classify(op string, kind driver.Kind, err error) error {
	if err == nil {
		return nil
	}
	return &driver.Error{Driver: "kafka", Op: op, K: kind, Err: err}
}
