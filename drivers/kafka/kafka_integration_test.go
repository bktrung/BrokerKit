//go:build integration

package kafka

import (
	"context"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/bktrung/brokerkit/driver"
)

func TestOpenPingClose(t *testing.T) {
	t.Parallel()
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

// The conformance suite publishes at this limit and one byte above it.
func TestCapabilitiesReadBrokerLimits(t *testing.T) {
	t.Parallel()
	ctx, c, admin := openKafkaAdminTest(t)
	limit, err := strconv.Atoi(brokerConfigValue(t, ctx, admin, "message.max.bytes"))
	if err != nil {
		t.Fatalf("message.max.bytes: %v", err)
	}
	if got, want := c.Capabilities().MaxMessageBytes, maxKafkaBodyBytes(limit); got <= 0 || got != want {
		t.Fatalf("MaxMessageBytes = %d, want %d for message.max.bytes %d", got, want, limit)
	}
}

func TestKafkaOptionsReachOpenedClients(t *testing.T) {
	t.Parallel()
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
	t.Parallel()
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

// groupPartition returns the partition of __consumer_offsets that holds a group. Kafka takes it from
// Java's String.hashCode. Reading only that one saves seconds over reading all 50.
func groupPartition(group string, partitions int) int32 {
	var hash int32
	for _, char := range []byte(group) {
		hash = 31*hash + int32(char)
	}
	return int32(max(hash, -hash) % int32(partitions)) //nolint:gosec // the broker has 50 partitions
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
	parts := map[int32]kgo.Offset{groupPartition(group, len(offsets.Partitions)): kgo.NewOffset().AtStart()}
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

func brokerConfigValue(t *testing.T, ctx context.Context, admin *kadm.Client, key string) string {
	t.Helper()
	meta, err := admin.Metadata(ctx)
	if err != nil {
		t.Fatalf("Metadata: %v", err)
	}
	configs, err := admin.DescribeBrokerConfigs(ctx, meta.Controller)
	if err != nil {
		t.Fatalf("DescribeBrokerConfigs: %v", err)
	}
	for _, res := range configs {
		if res.Err != nil {
			t.Fatalf("broker config resource: %v", res.Err)
		}
		for _, cfg := range res.Configs {
			if cfg.Key == key {
				return cfg.MaybeValue()
			}
		}
	}
	t.Fatalf("broker config missing %s", key)
	return ""
}

func TestOpenRejectsSessionTimeoutBelowBrokerMinimum(t *testing.T) {
	t.Parallel()
	ctx, _, admin := openKafkaAdminTest(t)
	raw := brokerConfigValue(t, ctx, admin, "group.min.session.timeout.ms")
	minMS, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || minMS <= 0 {
		t.Fatalf("group.min.session.timeout.ms = %q: %v", raw, err)
	}
	minimum := time.Duration(minMS) * time.Millisecond
	configured := minimum - time.Millisecond

	opened, err := (Driver{}).Open(ctx, driver.Config{
		Endpoints:     []string{kafkaEndpoint},
		DriverOptions: map[string]string{"kafka.sessionTimeout": configured.String()},
	})
	if err == nil {
		_ = opened.Close(context.Background())
		t.Fatalf("Open accepted %s below broker minimum %s", configured, minimum)
	}
	requireClassified(t, err, driver.KindFatal)
	for _, want := range []string{"kafka.sessionTimeout", configured.String(), "group.min.session.timeout.ms", minimum.String()} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Open error = %v, want %q", err, want)
		}
	}
}

// kafkaResetProxy is a TCP proxy in front of the broker. It can reset every connection, or keep them
// open and forward nothing.
//
// A client goes to the broker's advertised address once it has the metadata, so only the first dial,
// the metadata fetch and requests bound to the seed pass through here.
type kafkaResetProxy struct {
	listener  net.Listener
	target    string
	blackhole atomic.Bool
	mu        sync.Mutex
	pairs     [][2]net.Conn
}

func newKafkaResetProxy(t *testing.T, target string) *kafkaResetProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &kafkaResetProxy{listener: ln, target: target}
	t.Cleanup(p.stop)
	go func() {
		for {
			cli, err := p.listener.Accept()
			if err != nil {
				return
			}
			if p.blackhole.Load() {
				// Keep the socket open without forwarding so client timeouts fire.
				p.mu.Lock()
				p.pairs = append(p.pairs, [2]net.Conn{cli, nil})
				p.mu.Unlock()
				continue
			}
			up, err := net.Dial("tcp", p.target)
			if err != nil {
				_ = cli.Close()
				continue
			}
			p.mu.Lock()
			p.pairs = append(p.pairs, [2]net.Conn{cli, up})
			p.mu.Unlock()
			go p.relay(up, cli)
			go p.relay(cli, up)
		}
	}()
	return p
}

func (p *kafkaResetProxy) relay(dst, src net.Conn) {
	buf := make([]byte, 32*1024)
	for {
		n, err := src.Read(buf)
		if n > 0 && !p.blackhole.Load() {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (p *kafkaResetProxy) addr() string {
	return p.listener.Addr().String()
}

func (p *kafkaResetProxy) setBlackhole(on bool) {
	p.blackhole.Store(on)
}

func (p *kafkaResetProxy) reset() {
	p.mu.Lock()
	pairs := append([][2]net.Conn(nil), p.pairs...)
	p.pairs = nil
	p.mu.Unlock()
	for _, pair := range pairs {
		for _, s := range pair {
			if s == nil {
				continue
			}
			if tcp, ok := s.(*net.TCPConn); ok {
				_ = tcp.SetLinger(0)
			}
			_ = s.Close()
		}
	}
}

func (p *kafkaResetProxy) stop() {
	_ = p.listener.Close()
	p.reset()
}

func TestKafkaTransportDropBlackholeFailsOpenBoundedAndClassified(t *testing.T) {
	t.Parallel()
	requireBroker(t)
	proxy := newKafkaResetProxy(t, kafkaEndpoint)
	proxy.setBlackhole(true)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	opened, err := (Driver{}).Open(ctx, driver.Config{
		Endpoints:      []string{proxy.addr()},
		ClientID:       "brokerkit-kafka-blackhole-open",
		ConnectTimeout: 500 * time.Millisecond,
	})
	if opened != nil {
		_ = opened.Close(context.Background())
		t.Fatal("Open succeeded through blackholed TCP proxy")
	}
	if err == nil {
		t.Fatal("Open error = nil through blackholed TCP proxy")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Open took %s through blackholed proxy, want bounded shutdown", elapsed)
	}
	kind, ok := driver.Classify(err)
	if !ok || kind != driver.KindTransient {
		t.Fatalf("Open error = %v (kind=%v, ok=%t), want (KindTransient, true)", err, kind, ok)
	}
}

func TestKafkaTransportDropResetRecoversPublishConsumeCommitAndShutsDown(t *testing.T) {
	t.Parallel()
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, _, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "transport-drop-reset")
	group := "brokerkit-kafka-transport-drop-" + topic
	cleanupKafkaTopics(t, admin, topic)
	createKafkaTopic(t, admin, ctx, topic, 1)

	proxy := newKafkaResetProxy(t, kafkaEndpoint)
	opened, err := (Driver{}).Open(ctx, driver.Config{
		Endpoints:             []string{proxy.addr()},
		ClientID:              "brokerkit-kafka-transport-drop",
		RebalanceDrainTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("Open via proxy: %v", err)
	}
	t.Cleanup(func() { _ = opened.Close(context.Background()) })

	c := opened.(*conn)
	caps := c.Capabilities()
	producer, err := c.Producer(ctx, driver.ProducerConfig{Effective: &caps})
	if err != nil {
		t.Fatalf("Producer: %v", err)
	}
	consumer, err := c.Consumer(ctx, driver.ConsumerConfig{
		Group:        group,
		Destinations: []string{topic},
		Prefetch:     1,
		StartAt:      driver.StartEarliest,
		Effective:    &caps,
	})
	if err != nil {
		_ = producer.Close(context.Background())
		t.Fatalf("Consumer: %v", err)
	}

	deadline, _ := ctx.Deadline()
	// Phase 1: publish, consume, and commit before TCP reset.
	if err := producer.Publish(ctx, driver.OutboundMessage{Destination: topic, Body: []byte("before-reset")}); err != nil {
		t.Fatalf("Publish(before): %v", err)
	}
	before := receiveKafkaMessageBefore(t, consumer, deadline)
	if string(before.Body) != "before-reset" {
		t.Fatalf("before body = %q, want before-reset", before.Body)
	}
	if err := before.Settle.Ack(ctx); err != nil {
		t.Fatalf("Ack(before): %v", err)
	}

	// Sever active proxied sockets with TCP RST.
	proxy.reset()

	// Phase 2: publish, consume, and commit recover after TCP reset.
	if err := producer.Publish(ctx, driver.OutboundMessage{Destination: topic, Body: []byte("after-reset")}); err != nil {
		t.Fatalf("Publish(after): %v", err)
	}
	after := receiveKafkaMessageBefore(t, consumer, deadline)
	if string(after.Body) != "after-reset" {
		t.Fatalf("after body = %q, want after-reset", after.Body)
	}
	if err := after.Settle.Ack(ctx); err != nil {
		t.Fatalf("Ack(after): %v", err)
	}

	// Phase 3: bounded clean shutdown with no hung goroutines or leaked settlements.
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopCancel()
	if err := consumer.Stop(stopCtx); err != nil {
		t.Fatalf("consumer.Stop: %v", err)
	}
	if err := producer.Close(stopCtx); err != nil {
		t.Fatalf("producer.Close: %v", err)
	}
	if err := opened.Close(stopCtx); err != nil {
		t.Fatalf("conn.Close: %v", err)
	}
}

func TestKafkaTransportDropBlackholeDuringActiveConnectionBoundsClose(t *testing.T) {
	t.Parallel()
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	proxy := newKafkaResetProxy(t, kafkaEndpoint)
	opened, err := (Driver{}).Open(ctx, driver.Config{
		Endpoints:      []string{proxy.addr()},
		ClientID:       "brokerkit-kafka-blackhole-close",
		ConnectTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open via proxy: %v", err)
	}

	proxy.setBlackhole(true)
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer closeCancel()
	if err := opened.Close(closeCtx); err != nil {
		t.Fatalf("Close with blackholed proxy: %v", err)
	}
}
