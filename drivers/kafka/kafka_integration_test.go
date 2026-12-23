//go:build integration

package kafka

import (
	"context"
	"net"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/bktrung/brokerkit/driver"
)

func TestOpenPingClose(t *testing.T) {
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{kafkaEndpoint}, ClientID: "brokerkit-kafka-open-test"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	info := c.BrokerInfo()
	if info.Kind != "kafka" || info.Version != "" || len(info.Nodes) == 0 {
		t.Fatalf("BrokerInfo() = %+v, want kind=kafka, empty version, non-empty nodes", info)
	}
	for _, node := range info.Nodes {
		if host, port, err := net.SplitHostPort(node); err != nil || host == "" || port == "" {
			t.Fatalf("invalid node %q", node)
		}
	}
	if v, err := strconv.Atoi(info.Extra["metadata.version"]); err != nil || v <= 0 {
		t.Fatalf("metadata.version = %q, want positive int", info.Extra["metadata.version"])
	}
	if err := c.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := c.Close(ctx); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestCapabilitiesReadBrokerLimits(t *testing.T) {
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	raw, err := kgo.NewClient(kgo.SeedBrokers(kafkaEndpoint))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(raw.Close)
	admin := kadm.NewClient(raw)
	wantBytes, err := strconv.Atoi(brokerConfigValue(t, ctx, admin, "message.max.bytes"))
	if err != nil || wantBytes <= 0 {
		t.Fatalf("message.max.bytes parse err=%v val=%d", err, wantBytes)
	}

	opened, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{kafkaEndpoint}})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = opened.Close(context.Background()) })
	caps := opened.Capabilities()
	if caps.MaxMessageBytes <= 0 || caps.MaxMessageBytes >= wantBytes {
		t.Fatalf("MaxMessageBytes = %d, want in (0, %d)", caps.MaxMessageBytes, wantBytes)
	}
	topic := kafkaTestTopic(t, "capability-boundary")
	cleanupKafkaTopics(t, admin, topic)
	createKafkaTopic(t, admin, ctx, topic, 1)
	p := openTestProducer(t, ctx, opened.(*conn), caps)

	if err := p.Publish(ctx, driver.OutboundMessage{Destination: topic, Body: make([]byte, caps.MaxMessageBytes)}); err != nil {
		t.Fatalf("Publish(exact limit): %v", err)
	}
	requireClassified(t, p.Publish(ctx, driver.OutboundMessage{Destination: topic, Body: make([]byte, caps.MaxMessageBytes+1)}), driver.KindTooLarge)
	assertKafkaTopicDepth(t, admin, ctx, topic, 1)
}

func TestOpenRefusesInvalidEndpointsAndSASL(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  driver.Config
		want string
	}{
		{name: "nil endpoints", cfg: driver.Config{}, want: "broker endpoints must not be empty"},
		{name: "empty endpoints", cfg: driver.Config{Endpoints: []string{}}, want: "broker endpoints must not be empty"},
		{name: "plain/no user", cfg: driver.Config{Endpoints: []string{"127.0.0.1:1"}, ConnectTimeout: 100 * time.Millisecond, SASL: &driver.SASLConfig{Mechanism: "plain", Password: "p"}}, want: "SASL username and password must be non-empty"},
		{name: "scram256/no pass", cfg: driver.Config{Endpoints: []string{"127.0.0.1:1"}, ConnectTimeout: 100 * time.Millisecond, SASL: &driver.SASLConfig{Mechanism: "scram-sha-256", Username: "u"}}, want: "SASL username and password must be non-empty"},
		{name: "scram512/no user", cfg: driver.Config{Endpoints: []string{"127.0.0.1:1"}, ConnectTimeout: 100 * time.Millisecond, SASL: &driver.SASLConfig{Mechanism: "scram-sha-512", Password: "p"}}, want: "SASL username and password must be non-empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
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

func newKafkaOptionClient(t *testing.T, options map[string]string) *kgo.Client {
	t.Helper()
	parsed, err := parseOptions(options)
	if err != nil {
		t.Fatalf("parseOptions(%v): %v", options, err)
	}
	opts := append([]kgo.Opt{noDialKafkaOption()}, append(parsed.producerOpts(), parsed.consumerOpts()...)...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func TestKafkaOptionsValidationAndDefaults(t *testing.T) {
	defClient := newKafkaOptionClient(t, nil)
	for _, tc := range kafkaOptionCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := newKafkaOptionClient(t, map[string]string{tc.key: tc.value}).OptValues(tc.opt); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("%s=%s got %v, want %v", tc.key, tc.value, got, tc.want)
			}
			if got := defClient.OptValues(tc.opt); !reflect.DeepEqual(got, tc.def) {
				t.Fatalf("default %s got %v, want %v", tc.key, got, tc.def)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			// Nothing listens on this port, so an error that names the option shows that Open
			// refused it before it dialed.
			_, err := (Driver{}).Open(ctx, driver.Config{
				Endpoints: []string{"localhost:1"}, ClientID: "brokerkit-kafka-options-test",
				DriverOptions: map[string]string{tc.key: tc.bad},
			})
			if err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("Open(%s=%s) = %v, want refusal naming key", tc.key, tc.bad, err)
			}
			requireClassified(t, err, driver.KindFatal)
		})
	}
	// Zero is a valid linger: it sends each batch at once.
	t.Run("batchLinger zero and negative", func(t *testing.T) {
		if got := newKafkaOptionClient(t, map[string]string{"kafka.batchLinger": "0s"}).OptValues(kgo.ProducerLinger); !reflect.DeepEqual(got, []any{time.Duration(0)}) {
			t.Fatalf("batchLinger=0s got %v, want 0", got)
		}
		if _, err := parseOptions(map[string]string{"kafka.batchLinger": "-1ms"}); err == nil || !strings.Contains(err.Error(), "kafka.batchLinger") {
			t.Fatalf("batchLinger=-1ms = %v, want key-named refusal", err)
		}
	})
}

func TestKafkaOptionsReachOpenedClients(t *testing.T) {
	values := make(map[string]string, len(kafkaOptionCases))
	for _, tc := range kafkaOptionCases {
		values[tc.key] = tc.value
	}
	_, c, _ := openKafkaConsumerTest(t, values)
	for _, tc := range kafkaOptionCases {
		if got := c.client.OptValues(tc.opt); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s=%s got %v, want %v", tc.key, tc.value, got, tc.want)
		}
	}
}

func TestKafkaGroupTimeoutsReachBrokerGroupMetadata(t *testing.T) {
	ctx, c, admin := openKafkaConsumerTest(t, map[string]string{
		"kafka.fetchMaxBytes": "1048576", "kafka.sessionTimeout": "96s", "kafka.rebalanceTimeout": "180s",
	})
	topic, group := kafkaTestTopic(t, "options-group-timeout"), kafkaTestTopic(t, "options-group-timeout-group")
	cleanupKafkaTopics(t, admin, topic)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, ctx, topic, 1)
	publishKafkaMessage(t, openTestProducer(t, ctx, c, c.Capabilities()), ctx, topic, "group-timeout")

	val, err := c.Consumer(ctx, driver.ConsumerConfig{
		Group: group, Destinations: []string{topic}, Prefetch: 1, Effective: new(c.Capabilities()),
	})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	t.Cleanup(func() { closeKafkaConsumer(val) })
	if err := receiveKafkaMessage(t, val).Settle.Ack(ctx); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if got, want := val.(*consumer).client.OptValues(kgo.FetchMaxBytes), []any{int32(1048576)}; !reflect.DeepEqual(got, want) {
		t.Errorf("fetchMaxBytes = %v, want %v", got, want)
	}
	meta := kafkaGroupMetadata(t, ctx, admin, group)
	if len(meta.Members) == 0 {
		t.Fatalf("group %q has no members", group)
	}
	for _, m := range meta.Members {
		if time.Duration(m.SessionTimeoutMillis)*time.Millisecond != 96*time.Second ||
			time.Duration(m.RebalanceTimeoutMillis)*time.Millisecond != 180*time.Second {
			t.Errorf("member %q timeouts = (%dms, %dms), want (96s, 180s)", m.MemberID, m.SessionTimeoutMillis, m.RebalanceTimeoutMillis)
		}
	}
}

// kafkaGroupMetadata reads the group's stored state from __consumer_offsets, because describing
// a group does not return its members' timeouts.
func kafkaGroupMetadata(t *testing.T, parent context.Context, admin *kadm.Client, group string) kmsg.GroupMetadataValue {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	topics, err := admin.ListTopics(ctx, "__consumer_offsets")
	if err != nil {
		t.Fatalf("ListTopics(__consumer_offsets): %v", err)
	}
	offsets, ok := topics["__consumer_offsets"]
	if !ok {
		t.Fatal("missing __consumer_offsets topic")
	}
	parts := make(map[int32]kgo.Offset, len(offsets.Partitions))
	for p := range offsets.Partitions {
		parts[p] = kgo.NewOffset().AtStart()
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(kafkaEndpoint),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{"__consumer_offsets": parts}),
	)
	if err != nil {
		t.Fatalf("NewClient(__consumer_offsets): %v", err)
	}
	defer cl.Close()

	var (
		found  bool
		latest kmsg.GroupMetadataValue
	)
	for !found {
		if err := ctx.Err(); err != nil {
			t.Fatalf("group metadata for %q not found: %v", group, err)
		}
		fetches := cl.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatalf("poll __consumer_offsets: %v", errs)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			var k kmsg.GroupMetadataKey
			var m kmsg.GroupMetadataValue
			// Offset commits share this topic and also parse as group metadata. The protocol
			// type and the member list tell them apart. The topic keeps older generations until
			// compaction, so the last match is the current one.
			if k.ReadFrom(r.Key) == nil && k.Group == group && m.ReadFrom(r.Value) == nil && m.ProtocolType == "consumer" && len(m.Members) > 0 {
				latest, found = m, true
			}
		})
	}
	return latest
}
