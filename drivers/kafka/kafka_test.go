package kafka

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/driver/conformance"
)

// The core checks the drain bound against its own copy of the driver's default timeouts.
func TestConfigKafkaTimeoutFallbacksMatchDriverDefaults(t *testing.T) {
	for _, tc := range []struct {
		key, options string
		bound        time.Duration
	}{
		{"kafka.sessionTimeout", "", defaultKafkaSessionTimeout * 3 / 5},
		{"kafka.rebalanceTimeout", "      sessionTimeout: 60s\n", defaultKafkaRebalanceTimeout * 3 / 5},
	} {
		load := func(drain time.Duration) error {
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(path, fmt.Appendf(nil, `brokerkit:
  env: test
  service: orders
  broker:
    driver: kafka
    endpoints: [kafka://broker:9092]
    kafka:
%s  lifecycle:
    rebalanceDrainTimeout: %s
`, tc.options, drain), 0o600))
			_, err := brokerkit.LoadConfig(path)
			return err
		}
		require.NoError(t, load(tc.bound), "%s at its bound", tc.key)
		require.ErrorContains(t, load(tc.bound+time.Nanosecond), tc.key)
	}
}

func TestParseKafkaSessionTimeoutConfigRejectsDurationOverflow(t *testing.T) {
	_, err := parseKafkaSessionTimeoutConfig("group.min.session.timeout.ms", "9223372036854775807")
	require.ErrorIs(t, err, errBrokerConfig)
}

func TestValidateKafkaSessionTimeoutHonorsAvailableBrokerBounds(t *testing.T) {
	minimum := brokerConfig{groupMinSessionTimeout: 6 * time.Second, hasGroupMinSessionTimeout: true}
	maximum := brokerConfig{groupMaxSessionTimeout: 5 * time.Second, hasGroupMaxSessionTimeout: true}
	require.ErrorIs(t, validateKafkaSessionTimeout(5*time.Second, minimum), errBrokerConfig)
	require.ErrorIs(t, validateKafkaSessionTimeout(6*time.Second, maximum), errBrokerConfig)
	require.NoError(t, validateKafkaSessionTimeout(5*time.Second, brokerConfig{}), "the broker reported no bounds")
}

func TestValidateKafkaDrainTimeoutChecksBothGroupTimeouts(t *testing.T) {
	require.ErrorContains(t, validateKafkaDrainTimeout(nil, 40*time.Second), "kafka.sessionTimeout")
	custom := map[string]string{"kafka.sessionTimeout": "60s", "kafka.rebalanceTimeout": "50s"}
	require.ErrorContains(t, validateKafkaDrainTimeout(custom, 31*time.Second), "kafka.rebalanceTimeout")
}

// A broker refuses the whole ApiVersions request for a version outside its pattern, such as the
// "(devel)" of a test binary or a working-tree build.
func TestKafkaSoftwareVersionFitsTheBrokerPattern(t *testing.T) {
	for version, want := range map[string]string{
		"(devel)":                            "devel",
		"v0.1.0":                             "v0.1.0",
		"v0.0.0-20260923120000-abcdef123456": "v0.0.0-20260923120000-abcdef123456",
		"v1.2.3+dirty":                       "v1.2.3-dirty",
		"":                                   "unknown",
	} {
		require.Equal(t, want, kafkaSoftwareVersion(version), "%q", version)
	}
}

func TestCapabilityDeclarationAndBrokerLimits(t *testing.T) {
	want := driver.Capabilities{
		OrderedByKey:       true,
		OrderedByPartition: true,
		Fanout:             driver.FanoutAtConsume,
		ConsumerScaling:    driver.ScalingPartitionBound,
		LagQueryable:       true,
	}
	require.Equal(t, want, Driver{}.Capabilities())

	// A connection may add the broker's limits, but no capability the driver did not declare. Kafka
	// reports no header limit.
	want.MaxMessageBytes = 123456
	connected := brokerCapabilities(123456)
	require.Equal(t, want, connected)

	want.LagQueryable = false
	require.Equal(t, want, connected.Strict())
}

func TestEffectiveProducerBatchBytes(t *testing.T) {
	const maxBatchBytes = 1 << 30
	_, err := effectiveProducerBatchBytes(511)
	require.ErrorIs(t, err, errBrokerConfig)
	for brokerLimit, want := range map[int]int{512: 512, 123456: 123456, maxBatchBytes + 1: maxBatchBytes} {
		got, err := effectiveProducerBatchBytes(brokerLimit)
		require.NoError(t, err)
		require.Equal(t, want, got, "message.max.bytes %d", brokerLimit)
	}
}

// The limits sit where the length of a record or of its body needs one more varint byte.
func TestKafkaBodyLimitSizing(t *testing.T) {
	for _, tc := range []struct {
		name       string
		batchLimit int
		wantBody   int
	}{
		{"empty body", 72, 0},
		{"record length varint first boundary", 131, 58},
		{"body length varint first boundary", 138, 64},
		{"record length varint second boundary", 8260, 8185},
		{"body length varint second boundary", 8268, 8192},
		{"record length varint third boundary", 1048645, 1048568},
		{"body length varint third boundary", 1048654, 1048576},
		{"record length varint fourth boundary", 134217798, 134217719},
		{"body length varint fourth boundary", 134217808, 134217728},
		{"maximum batch limit", 1 << 30, (1 << 30) - 80},
	} {
		got := maxKafkaBodyBytes(tc.batchLimit)
		require.Equal(t, tc.wantBody, got, tc.name)
		if got > 0 {
			require.Equal(t, got-1, maxKafkaBodyBytes(tc.batchLimit-1), "%s: one byte less", tc.name)
		}
		require.LessOrEqual(t, kafkaBareRecordBatchBytes(got), tc.batchLimit, tc.name)
		require.Greater(t, kafkaBareRecordBatchBytes(got+1), tc.batchLimit, tc.name)
	}
}

func TestKafkaErrorKind(t *testing.T) {
	for want, causes := range map[driver.Kind][]error{
		driver.KindPermission: {
			kerr.TopicAuthorizationFailed, kerr.GroupAuthorizationFailed, kerr.ClusterAuthorizationFailed,
			kerr.TransactionalIDAuthorizationFailed, kerr.DelegationTokenAuthorizationFailed,
		},
		driver.KindTooLarge: {kerr.MessageTooLarge, kerr.RecordListTooLarge},
		driver.KindNotFound: {kerr.UnknownTopicOrPartition, kerr.UnknownTopicID},
		driver.KindFatal: {
			kerr.SaslAuthenticationFailed, kerr.UnsupportedSaslMechanism, kerr.IllegalSaslState,
			kerr.UnsupportedVersion, kerr.InvalidRequest, kerr.SecurityDisabled, kerr.FencedInstanceID,
			kerr.InvalidTopicException, kerr.InvalidRecord, kerr.InvalidTimestamp, kerr.InvalidGroupID,
			kerr.InconsistentGroupProtocol, kerr.InvalidSessionTimeout, kerr.UnreleasedInstanceID,
			errBrokerConfig, errProtocolResponse,
		},
		driver.KindTransient: {errors.New("unrecognised Kafka error")},
	} {
		for _, cause := range causes {
			require.Equal(t, want, kafkaErrorKind(fmt.Errorf("wrapped: %w", cause)), "%v", cause)
		}
	}
}

func TestStaticMembershipResolution(t *testing.T) {
	got, err := resolveStaticMembership(nil)
	require.NoError(t, err)
	require.True(t, got, "the default")
	for value, want := range map[string]bool{"true": true, "false": false} {
		got, err := resolveStaticMembership(map[string]string{"kafka.staticMembership": value})
		require.NoError(t, err)
		require.Equal(t, want, got, value)
	}
	_, err = resolveStaticMembership(map[string]string{"kafka.staticMembership": "invalid"})
	require.ErrorContains(t, err, "invalid")
}

func TestInsecureTLSRefusedOffLoopback(t *testing.T) {
	insecure := &driver.TLSConfig{Enabled: true, InsecureSkipVerify: true}
	const refusal = "insecure TLS is only allowed for a test endpoint"
	require.NoError(t, validateTLSConfig([]string{"localhost:9092", "127.0.0.1:9092", "[::1]:9092"}, insecure))
	for name, endpoints := range map[string][]string{
		"mixed loopback and non-loopback endpoints": {"localhost:9092", "broker.example.com:9092"},
		"hostname containing localhost":             {"localhost.attacker.example:9092"},
		"hostname containing loopback IP":           {"127.0.0.1.attacker.com:9092"},
		"empty endpoint list":                       {},
	} {
		require.ErrorContains(t, validateTLSConfig(endpoints, insecure), refusal, name)
	}
	_, err := (Driver{}).Open(context.Background(), driver.Config{
		Endpoints:      []string{"broker.example.com:9092"},
		ConnectTimeout: 100 * time.Millisecond,
		TLS:            insecure,
	})
	assertFatalOpenError(t, err, refusal)
}

func TestOpenRefusesURIEndpointsWithoutEchoingThem(t *testing.T) {
	for _, endpoint := range []string{"kafka://user:secret-value@127.0.0.1:1", "user:secret-value@127.0.0.1:1"} {
		_, err := (Driver{}).Open(context.Background(), driver.Config{
			Endpoints:      []string{endpoint},
			ConnectTimeout: 100 * time.Millisecond,
		})
		assertFatalOpenError(t, err, "must be host:port")
		if strings.Contains(err.Error(), "secret-value") || strings.Contains(err.Error(), "user") {
			t.Fatalf("Open error %q echoes the endpoint's credentials", err)
		}
	}
}

func TestOpenRefusesInvalidEndpointsAndSASL(t *testing.T) {
	endpoints := []string{"127.0.0.1:1"}
	for name, tc := range map[string]struct {
		cfg  driver.Config
		want string
	}{
		"no endpoints":         {driver.Config{}, "broker endpoints must not be empty"},
		"plain, no user":       {driver.Config{Endpoints: endpoints, SASL: &driver.SASLConfig{Mechanism: "plain", Password: "p"}}, "SASL username and password must be non-empty"},
		"scram-256, no secret": {driver.Config{Endpoints: endpoints, SASL: &driver.SASLConfig{Mechanism: "scram-sha-256", Username: "u"}}, "SASL username and password must be non-empty"},
		"scram-512, no user":   {driver.Config{Endpoints: endpoints, SASL: &driver.SASLConfig{Mechanism: "scram-sha-512", Password: "p"}}, "SASL username and password must be non-empty"},
	} {
		t.Run(name, func(t *testing.T) {
			tc.cfg.ConnectTimeout = 100 * time.Millisecond
			_, err := (Driver{}).Open(context.Background(), tc.cfg)
			assertFatalOpenError(t, err, tc.want)
		})
	}
}

// kafkaOptionCases sets every option to a value other than its default, so an option that is
// parsed but never passed to the client fails.
var kafkaOptionCases = []struct {
	name  string
	key   string
	value string
	opt   any
	want  []any
	def   []any
	bad   string
}{
	{
		name: "compression", key: "kafka.compression", value: "lz4", opt: kgo.ProducerBatchCompression,
		want: []any{[]kgo.CompressionCodec{kgo.Lz4Compression()}},
		def:  []any{[]kgo.CompressionCodec{kgo.SnappyCompression(), kgo.NoCompression()}},
		bad:  "brotli",
	},
	{
		name: "batchLinger", key: "kafka.batchLinger", value: "250ms", opt: kgo.ProducerLinger,
		want: []any{250 * time.Millisecond}, def: []any{10 * time.Millisecond}, bad: "250",
	},
	{
		name: "fetchMaxBytes", key: "kafka.fetchMaxBytes", value: "1048576", opt: kgo.FetchMaxBytes,
		want: []any{int32(1048576)}, def: []any{int32(50 << 20)}, bad: "0",
	},
	{
		name: "sessionTimeout", key: "kafka.sessionTimeout", value: "96s", opt: kgo.SessionTimeout,
		want: []any{96 * time.Second}, def: []any{45 * time.Second}, bad: "garbage",
	},
	{
		name: "rebalanceTimeout", key: "kafka.rebalanceTimeout", value: "180s", opt: kgo.RebalanceTimeout,
		want: []any{180 * time.Second}, def: []any{60 * time.Second}, bad: "-1s",
	},
}

func TestKafkaOptionsValidationAndDefaults(t *testing.T) {
	optValues := func(t *testing.T, options map[string]string, option any) []any {
		parsed, err := parseOptions(options)
		require.NoError(t, err)
		opts := append([]kgo.Opt{noDialKafkaOption()}, append(parsed.producerOpts(), parsed.consumerOpts()...)...)
		client, err := kgo.NewClient(opts...)
		require.NoError(t, err)
		defer client.Close()
		return client.OptValues(option)
	}
	for _, tc := range kafkaOptionCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, optValues(t, map[string]string{tc.key: tc.value}, tc.opt))
			require.Equal(t, tc.def, optValues(t, nil, tc.opt))
			// Nothing listens on this port, so an error that names the option shows that Open
			// refused it before it dialed.
			_, err := (Driver{}).Open(context.Background(), driver.Config{
				Endpoints: []string{"localhost:1"}, ConnectTimeout: 5 * time.Second, DriverOptions: map[string]string{tc.key: tc.bad},
			})
			assertFatalOpenError(t, err, tc.key)
		})
	}
	// Zero is a valid linger: it sends each batch at once.
	require.Equal(t, []any{time.Duration(0)}, optValues(t, map[string]string{"kafka.batchLinger": "0s"}, kgo.ProducerLinger))
	_, err := parseOptions(map[string]string{"kafka.batchLinger": "-1ms"})
	require.ErrorContains(t, err, "kafka.batchLinger")
}

func kafkaFaultInjector(raw driver.Conn) (conformance.FaultInjector, error) {
	conn, ok := raw.(*conn)
	if !ok {
		return nil, errors.New("Kafka fault injector received a different connection")
	}
	return func(ctx context.Context, kind conformance.FaultKind) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		switch kind {
		case conformance.FaultPublishFailure:
			conn.publishFault.Store(int32(driver.KindTransient) + 1)
			return nil
		case conformance.FaultFatalPublish:
			conn.publishFault.Store(int32(driver.KindFatal) + 1)
			return nil
		case conformance.FaultCloseFailure:
			conn.closeFault.Store(true)
			return nil
		case conformance.FaultConnectionDrop, conformance.FaultDeliveryFailure:
			return kafkaRequeueActive(ctx, conn, kind)
		case conformance.FaultLaneChannelClose:
			return kafkaCloseLane(ctx, conn)
		default:
			return fmt.Errorf("unsupported conformance fault %q", kind)
		}
	}, nil
}

func kafkaRequeueActive(ctx context.Context, conn *conn, kind conformance.FaultKind) error {
	conn.mu.RLock()
	consumers := make([]*consumer, 0, len(conn.consumers))
	for item := range conn.consumers {
		consumers = append(consumers, item)
	}
	conn.mu.RUnlock()

	for _, item := range consumers {
		item.mu.Lock()
		if item.stopped {
			item.mu.Unlock()
			continue
		}
		// A delivery nobody has received keeps its slot: requeuing it would hand the record out
		// again while its first message is still in the channel, which then could overflow.
		unread := make(map[*settler]bool, len(item.messages))
		for range len(item.messages) {
			message := <-item.messages
			unread[message.Settle.(*settler)] = true
			item.messages <- message
		}
		var settlers []*settler
		for _, o := range item.owned {
			for _, e := range o.entries {
				if e.delivery != nil && !unread[e.delivery] {
					settlers = append(settlers, e.delivery)
				}
			}
		}
		item.mu.Unlock()
		for _, settler := range settlers {
			if err := settler.Nack(ctx, driver.NackOptions{Requeue: true}); err != nil && !errors.Is(err, driver.ErrAlreadySettled) {
				return err
			}
		}
		item.sendError(classify("consumer", driver.KindTransient, fmt.Errorf("injected %s fault", kind)))
	}
	return nil
}

func kafkaCloseLane(ctx context.Context, conn *conn) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	conn.mu.RLock()
	consumers := make([]*consumer, 0, len(conn.consumers))
	for item := range conn.consumers {
		consumers = append(consumers, item)
	}
	conn.mu.RUnlock()

	candidates := make([]*consumer, 0, len(consumers))
	for _, item := range consumers {
		item.mu.Lock()
		if !item.stopped && !item.draining && len(item.destinations) >= 2 {
			candidates = append(candidates, item)
		}
		item.mu.Unlock()
	}
	if len(candidates) == 0 {
		return errors.New("lane channel close has no live consumer lane")
	}

	consumer := candidates[0]
	consumer.mu.Lock()
	if consumer.stopped || consumer.draining || len(consumer.destinations) < 2 {
		consumer.mu.Unlock()
		return errors.New("lane channel close has no live consumer lane")
	}
	destination := consumer.destinations[0]
	consumer.mu.Unlock()
	if err := consumer.Pause(destination); err != nil {
		return err
	}
	consumer.errorsMu.Lock()
	for {
		if consumer.errorsClosed {
			consumer.errorsMu.Unlock()
			return errors.New("lane channel close consumer stopped")
		}
		select {
		case _, ok := <-consumer.errors:
			if !ok {
				consumer.errorsMu.Unlock()
				return errors.New("lane channel close consumer stopped")
			}
		default:
			consumer.errorsMu.Unlock()
			consumer.sendError(classify("consumer", driver.KindTransient, fmt.Errorf("injected %s fault for %s", conformance.FaultLaneChannelClose, destination)))
			return nil
		}
	}
}
