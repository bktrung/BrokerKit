//go:build integration

package kafka

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func openKafkaAdminTest(t *testing.T) (context.Context, *conn, *kadm.Client) {
	t.Helper()
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	opened, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{kafkaEndpoint}, ClientID: "brokerkit-kafka-admin-test"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	c := opened.(*conn)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return ctx, c, kadm.NewClient(c.client)
}

func kafkaTestTopic(t *testing.T, label string) string {
	t.Helper()
	if label == "" {
		label = strings.ReplaceAll(t.Name(), "/", "-")
	}
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return fmt.Sprintf("brokerkit-kafka-%s-%s-%s", label, strings.ReplaceAll(t.Name(), "/", "-"), hex.EncodeToString(buf))
}

func cleanupKafkaTopics(t *testing.T, admin *kadm.Client, names ...string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resps, err := admin.DeleteTopics(ctx, names...)
		if err != nil {
			t.Errorf("DeleteTopics cleanup: %v", err)
			return
		}
		for _, name := range names {
			if r, ok := resps[name]; ok && r.Err != nil && !errors.Is(r.Err, kerr.UnknownTopicOrPartition) {
				t.Errorf("DeleteTopics cleanup %q: %v", name, r.Err)
			}
		}
	})
}

const (
	kafkaTopicVisibilityTimeout = 5 * time.Second
	kafkaTopicVisibilityPoll    = 10 * time.Millisecond
)

var kafkaTopicVisibilityCheck = kafkaTopicVisibleFromBroker

func kafkaTopicVisibleFromBroker(ctx context.Context, admin *kadm.Client, name string) (bool, error) {
	details, err := admin.ListTopics(kadm.WithAuthorizedOps(ctx), name)
	if err != nil {
		return false, err
	}
	d, ok := details[name]
	return ok && d.Err == nil && len(d.Partitions) > 0, nil
}

func waitKafkaTopicVisible(t *testing.T, ctx context.Context, admin *kadm.Client, name string) {
	t.Helper()
	wCtx, cancel := context.WithTimeout(ctx, kafkaTopicVisibilityTimeout)
	defer cancel()
	ticker := time.NewTicker(kafkaTopicVisibilityPoll)
	defer ticker.Stop()
	for {
		visible, err := kafkaTopicVisibilityCheck(wCtx, admin, name)
		if err != nil {
			t.Fatalf("ListTopics(%q): %v", name, err)
		}
		if visible {
			return
		}
		select {
		case <-wCtx.Done():
			t.Fatalf("topic %q not visible within %s: %v", name, kafkaTopicVisibilityTimeout, wCtx.Err())
		case <-ticker.C:
		}
	}
}

func createKafkaTopic(t *testing.T, admin *kadm.Client, ctx context.Context, name string, partitions int32) {
	t.Helper()
	createKafkaTopicWithConfig(t, admin, ctx, name, partitions, nil)
}

func createKafkaTopicWithConfig(t *testing.T, admin *kadm.Client, ctx context.Context, name string, partitions int32, cfg map[string]*string) {
	t.Helper()
	resp, err := admin.CreateTopic(ctx, partitions, -1, cfg, name)
	if err != nil {
		t.Fatalf("CreateTopic(%q): %v", name, err)
	}
	if resp.Err != nil {
		t.Fatalf("CreateTopic(%q) response: %v", name, resp.Err)
	}
	waitKafkaTopicVisible(t, ctx, admin, name)
}

func produceKafkaRecords(t *testing.T, client *kgo.Client, ctx context.Context, topic string, count int) {
	t.Helper()
	recs := make([]*kgo.Record, count)
	for i := range recs {
		recs[i] = &kgo.Record{Topic: topic, Value: fmt.Appendf(nil, "record-%d", i)}
	}
	if err := client.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		t.Fatalf("ProduceSync(%q): %v", topic, err)
	}
}

func namesContainAll(got []string, want ...string) bool {
	seen := make(map[string]struct{}, len(got))
	for _, n := range got {
		seen[n] = struct{}{}
	}
	for _, n := range want {
		if _, ok := seen[n]; !ok {
			return false
		}
	}
	return true
}

func kafkaCleanupPolicy(t *testing.T, ctx context.Context, admin *kadm.Client, topic string) kadm.Config {
	t.Helper()
	resources, err := admin.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		t.Fatalf("DescribeTopicConfigs(%q): %v", topic, err)
	}
	for _, res := range resources {
		if res.Name != topic {
			continue
		}
		if res.Err != nil {
			t.Fatalf("DescribeTopicConfigs(%q) response: %v", topic, res.Err)
		}
		for _, cfg := range res.Configs {
			if cfg.Key == "cleanup.policy" && cfg.Value != nil && *cfg.Value != "" {
				return cfg
			}
		}
	}
	t.Fatalf("DescribeTopicConfigs(%q) missing cleanup.policy", topic)
	return kadm.Config{}
}

func requireKafkaCompactionRefusal(t *testing.T, err error, topic, policy string) {
	t.Helper()
	var classified *driver.Error
	if !errors.As(err, &classified) || classified.Kind() != driver.KindFatal || classified.Driver != "kafka" || classified.Op != "ensure_topology" {
		t.Fatalf("compaction refusal = %#v, want fatal kafka ensure_topology", err)
	}
	if classified.Err == nil || !strings.Contains(classified.Err.Error(), topic) || !strings.Contains(classified.Err.Error(), policy) {
		t.Fatalf("compaction refusal cause = %v, want topic %q and policy %q", classified.Err, topic, policy)
	}
}

func TestCreateKafkaTopicWaitsForVisibility(t *testing.T) {
	ctx, _, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "visibility-wait")
	cleanupKafkaTopics(t, admin, topic)
	readyAt := time.Now().Add(2 * time.Second)
	orig := kafkaTopicVisibilityCheck
	t.Cleanup(func() { kafkaTopicVisibilityCheck = orig })
	kafkaTopicVisibilityCheck = func(ctx context.Context, admin *kadm.Client, name string) (bool, error) {
		if time.Now().Before(readyAt) {
			return false, nil
		}
		return kafkaTopicVisibleFromBroker(ctx, admin, name)
	}
	createKafkaTopic(t, admin, ctx, topic, 1)
	if ok, err := kafkaTopicVisibilityCheck(ctx, admin, topic); err != nil || !ok {
		t.Fatalf("topic %q visible=(%t, %v), want (true, nil)", topic, ok, err)
	}
}

func TestEnsureTopologyCreatesAndIsIdempotent(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	first, second := kafkaTestTopic(t, "create-first"), kafkaTestTopic(t, "create-second")
	cleanupKafkaTopics(t, admin, first, second)
	spec := driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: first}, {Name: second}}, Effective: c.Capabilities()}

	d1, err := c.Admin().EnsureTopology(ctx, spec)
	if err != nil || len(d1.CreatedDestinations) != 2 || !namesContainAll(d1.CreatedDestinations, first, second) || len(d1.ExistingDestinations) != 0 {
		t.Fatalf("first EnsureTopology = (%#v, %v)", d1, err)
	}
	if state, err := c.Admin().DescribeTopology(ctx, []string{first, second}); err != nil || len(state.Depth) != 2 {
		t.Fatalf("DescribeTopology = (%#v, %v)", state, err)
	}
	d2, err := c.Admin().EnsureTopology(ctx, spec)
	if err != nil || len(d2.CreatedDestinations) != 0 || len(d2.ExistingDestinations) != 2 || !namesContainAll(d2.ExistingDestinations, first, second) {
		t.Fatalf("second EnsureTopology = (%#v, %v)", d2, err)
	}
}

func TestEnsureTopologyPolicies(t *testing.T) {
	ctx, c, kadmin := openKafkaAdminTest(t)
	existing, verifyMissing, noneMissing := kafkaTestTopic(t, "pol-exist"), kafkaTestTopic(t, "pol-vm"), kafkaTestTopic(t, "pol-nm")
	cleanupKafkaTopics(t, kadmin, existing, verifyMissing, noneMissing)
	createKafkaTopic(t, kadmin, ctx, existing, 1)
	produceKafkaRecords(t, c.client, ctx, existing, 1)

	diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy: driver.TopologyVerify, Destinations: []driver.DestinationSpec{{Name: existing}}, Effective: c.Capabilities(),
	})
	if err != nil || len(diff.CreatedDestinations) != 0 || len(diff.ExistingDestinations) != 1 || diff.ExistingDestinations[0] != existing {
		t.Fatalf("TopologyVerify existing = (%#v, %v)", diff, err)
	}
	if _, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy: driver.TopologyVerify, Destinations: []driver.DestinationSpec{{Name: verifyMissing}}, Effective: c.Capabilities(),
	}); !errors.Is(err, driver.ErrDestinationMissing) {
		t.Fatalf("TopologyVerify missing = %v, want ErrDestinationMissing", err)
	}
	assertTopicPresent(t, ctx, kadmin, verifyMissing, false)

	noneSpec := driver.TopologySpec{Policy: driver.TopologyNone, Destinations: []driver.DestinationSpec{{Name: noneMissing}}, Effective: c.Capabilities()}
	if d, err := (&admin{}).EnsureTopology(context.Background(), noneSpec); err != nil || len(d.CreatedDestinations) != 0 || len(d.ExistingDestinations) != 0 || len(d.Orphaned) != 0 || d.OrphanScanError != "" {
		t.Fatalf("TopologyNone(nil) = (%#v, %v)", d, err)
	}
	if d, err := c.Admin().EnsureTopology(ctx, noneSpec); err != nil || len(d.CreatedDestinations) != 0 || len(d.ExistingDestinations) != 0 {
		t.Fatalf("TopologyNone = (%#v, %v)", d, err)
	}
	assertTopicPresent(t, ctx, kadmin, noneMissing, false)
}

func TestEnsureTopologyCompactionGuards(t *testing.T) {
	t.Run("creates delete-only retry and dlq", func(t *testing.T) {
		ctx, c, admin := openKafkaAdminTest(t)
		inherited, main, retry, dlq := kafkaTestTopic(t, "inh"), kafkaTestTopic(t, "main"), kafkaTestTopic(t, "retry"), kafkaTestTopic(t, "dlq")
		cleanupKafkaTopics(t, admin, inherited, main, retry, dlq)
		createKafkaTopic(t, admin, ctx, inherited, 1)
		wantInh := kafkaCleanupPolicy(t, ctx, admin, inherited)
		diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
			Policy: driver.TopologyDeclare,
			Destinations: []driver.DestinationSpec{
				{Name: main, Kind: driver.DestMain}, {Name: retry, Kind: driver.DestRetry}, {Name: dlq, Kind: driver.DestDLQ},
			},
			Effective: c.Capabilities(),
		})
		if err != nil || len(diff.CreatedDestinations) != 3 || !namesContainAll(diff.CreatedDestinations, main, retry, dlq) {
			t.Fatalf("EnsureTopology = (%#v, %v)", diff, err)
		}
		for _, tp := range []string{retry, dlq} {
			if got := kafkaCleanupPolicy(t, ctx, admin, tp); *got.Value != "delete" || got.Source != kmsg.ConfigSourceDynamicTopicConfig {
				t.Errorf("%q policy = %q (%v), want dynamic delete", tp, *got.Value, got.Source)
			}
		}
		if got := kafkaCleanupPolicy(t, ctx, admin, main); *got.Value != *wantInh.Value || got.Source != wantInh.Source || got.Source == kmsg.ConfigSourceDynamicTopicConfig {
			t.Fatalf("main policy = %q (%v), want inherited %q (%v)", *got.Value, got.Source, *wantInh.Value, wantInh.Source)
		}
	})
	for _, kind := range []driver.DestKind{driver.DestRetry, driver.DestDLQ} {
		for _, policy := range []string{"compact", "compact,delete", "delete,compact"} {
			t.Run(fmt.Sprintf("refuses-k%d-%s", kind, strings.ReplaceAll(policy, ",", "-")), func(t *testing.T) {
				ctx, c, admin := openKafkaAdminTest(t)
				topic := kafkaTestTopic(t, "comp")
				cleanupKafkaTopics(t, admin, topic)
				createKafkaTopicWithConfig(t, admin, ctx, topic, 1, map[string]*string{"cleanup.policy": new(policy)})
				before := kafkaCleanupPolicy(t, ctx, admin, topic)
				for _, mode := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify} {
					_, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
						Policy: mode, Destinations: []driver.DestinationSpec{{Name: topic, Kind: kind}}, Effective: c.Capabilities(),
					})
					if after := kafkaCleanupPolicy(t, ctx, admin, topic); *after.Value != *before.Value || after.Source != before.Source {
						t.Fatalf("EnsureTopology mutated %q policy", topic)
					}
					requireKafkaCompactionRefusal(t, err, topic, *before.Value)
				}
			})
		}
	}
	t.Run("uses role not name and admits compact main with delete retry and dlq", func(t *testing.T) {
		ctx, c, admin := openKafkaAdminTest(t)
		main := kafkaTestTopic(t, "main.retry.1.dlq")
		retry, dlq := kafkaTestTopic(t, "neutral-retry"), kafkaTestTopic(t, "neutral-dlq")
		cleanupKafkaTopics(t, admin, main, retry, dlq)
		createKafkaTopicWithConfig(t, admin, ctx, main, 1, map[string]*string{"cleanup.policy": new("compact")})
		createKafkaTopicWithConfig(t, admin, ctx, retry, 1, map[string]*string{"cleanup.policy": new("compact")})
		for _, mode := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify} {
			diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
				Policy: mode, Destinations: []driver.DestinationSpec{{Name: main, Kind: driver.DestMain}}, Effective: c.Capabilities(),
			})
			if err != nil || !namesContainAll(diff.ExistingDestinations, main) {
				t.Fatalf("compact main mode %d = (%#v, %v)", mode, diff, err)
			}
			_, err = c.Admin().EnsureTopology(ctx, driver.TopologySpec{
				Policy: mode, Destinations: []driver.DestinationSpec{{Name: main, Kind: driver.DestMain}, {Name: retry, Kind: driver.DestRetry}}, Effective: c.Capabilities(),
			})
			requireKafkaCompactionRefusal(t, err, retry, "compact")
		}
		safeRetry := kafkaTestTopic(t, "safe-retry")
		cleanupKafkaTopics(t, admin, safeRetry)
		for _, tp := range []string{safeRetry, dlq} {
			createKafkaTopicWithConfig(t, admin, ctx, tp, 1, map[string]*string{"cleanup.policy": new("delete")})
		}
		for _, mode := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify} {
			diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
				Policy: mode,
				Destinations: []driver.DestinationSpec{
					{Name: main, Kind: driver.DestMain}, {Name: safeRetry, Kind: driver.DestRetry}, {Name: dlq, Kind: driver.DestDLQ},
				},
				Effective: c.Capabilities(),
			})
			if err != nil || len(diff.CreatedDestinations) != 0 || len(diff.ExistingDestinations) != 3 {
				t.Fatalf("safe mixed mode %d = (%#v, %v)", mode, diff, err)
			}
		}
	})
}

func TestEnsureTopologyOrphanScan(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	prefix := kafkaTestTopic(t, "orphan-scope")
	orphan, outside := prefix+"-orphan", kafkaTestTopic(t, "outside-scope")
	cleanupKafkaTopics(t, admin, orphan, outside)
	createKafkaTopic(t, admin, ctx, orphan, 1)
	createKafkaTopic(t, admin, ctx, outside, 1)
	produceKafkaRecords(t, c.client, ctx, orphan, 3)

	for _, policy := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify} {
		diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{Policy: policy, Scope: []string{prefix}, Effective: c.Capabilities()})
		if err != nil || diff.OrphanScanError != "" || len(diff.Orphaned) != 1 || diff.Orphaned[0].Name != orphan || diff.Orphaned[0].Messages != 3 {
			t.Fatalf("policy %d orphan scan = (%#v, %v)", policy, diff, err)
		}
	}
	empty, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{Effective: c.Capabilities()})
	if err != nil || len(empty.Orphaned) != 0 || empty.OrphanScanError == "" {
		t.Fatalf("empty-scope = (%#v, %v), want OrphanScanError", empty, err)
	}
}

func TestPruneRefusesConnectionConsumer(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "prune-consumer")
	cleanupKafkaTopics(t, admin, topic)
	createKafkaTopic(t, admin, ctx, topic, 1)
	sub, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{topic}, Prefetch: 1, Effective: new(c.Capabilities())})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	t.Cleanup(func() { _ = sub.Stop(ctx) })
	res, err := c.Admin().(driver.Maintenance).Prune(ctx, []string{topic})
	if err != nil || len(res) != 1 || res[0].Deleted || res[0].Reason == "" {
		t.Fatalf("Prune = (%#v, %v), want refused with reason", res, err)
	}
}

// kafkaBrokerWrites counts requests written to the broker. It lets a test prove that a call sent
// nothing.
type kafkaBrokerWrites struct{ requests atomic.Int64 }

func (c *kafkaBrokerWrites) OnBrokerWrite(kgo.BrokerMetadata, int16, int, time.Duration, time.Duration, error) {
	c.requests.Add(1)
}

func TestEnsureTopologyUnderTopologyNoneRecordsDelaysWithoutContactingTheBroker(t *testing.T) {
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	counter := &kafkaBrokerWrites{}
	cl, err := kgo.NewClient(kgo.SeedBrokers(kafkaEndpoint), kgo.ClientID("brokerkit-kafka-none-delay-test"), kgo.WithHooks(counter))
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	t.Cleanup(cl.Close)
	c := &conn{client: cl}

	before := counter.requests.Load()
	diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy:       driver.TopologyNone,
		Destinations: []driver.DestinationSpec{{Name: kafkaTestTopic(t, "none-delay"), Delay: 1500 * time.Millisecond}},
		Effective:    (Driver{}).Capabilities(),
	})
	if err != nil || counter.requests.Load()-before != 0 || len(diff.CreatedDestinations) != 0 || len(diff.ExistingDestinations) != 0 {
		t.Fatalf("TopologyNone = (%#v, %v) writes=%d", diff, err, counter.requests.Load()-before)
	}

	// Positive control: the same counter must move when a call does reach the broker. Otherwise
	// a hook that never fires would also read zero above.
	created := kafkaTestTopic(t, "none-delay-control")
	cleanupKafkaTopics(t, kadm.NewClient(cl), created)
	before = counter.requests.Load()
	declared, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: created, Delay: 1500 * time.Millisecond}},
		Effective:    (Driver{}).Capabilities(),
	})
	if err != nil || counter.requests.Load()-before == 0 || !namesContainAll(declared.CreatedDestinations, created) {
		t.Fatalf("TopologyDeclare control = (%#v, %v) writes=%d", declared, err, counter.requests.Load()-before)
	}
}

func TestPublicSubscriptionHonoursRetryDelayUnderTopologyNone(t *testing.T) {
	requireBroker(t)
	adminCtx, _, admin := openKafkaAdminTest(t)
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	suffix := hex.EncodeToString(buf)
	topic, group := "bk-none-retry-"+suffix, "bk-none-grp-"+suffix
	topics := []string{
		fmt.Sprintf("brokerkit.test.%s.medium", topic),
		fmt.Sprintf("brokerkit.test.%s.dlq.%s", topic, group),
		fmt.Sprintf("brokerkit.test.unknown.dlq.%s", group),
	}
	for tier := 1; tier <= 3; tier++ {
		topics = append(topics, fmt.Sprintf("brokerkit.test.%s.%s.medium.retry.%d", topic, group, tier))
	}
	cleanupKafkaTopics(t, admin, topics...)
	cleanupKafkaGroups(t, admin, group)
	for _, name := range topics {
		createKafkaTopic(t, admin, adminCtx, name, 1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	client, err := brokerkit.New(ctx, kafkaPublicTestConfig(),
		brokerkit.WithDriver(Driver{}), brokerkit.WithTopology(brokerkit.TopologyNone), brokerkit.WithPublishTopics(topic),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = client.Close(context.Background())
		}
	})

	const eventType = "topology.none.retry.delay.v1"
	var (
		mu       sync.Mutex
		attempts []time.Time
		done     = make(chan struct{})
		once     sync.Once
	)
	wall := clock.NewReal()
	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name: group, Topics: []string{topic}, Concurrency: 1, Prefetch: 4,
		Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}, HandlerTimeout: 5 * time.Second,
		Handlers: map[string]brokerkit.Handler{
			eventType: brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				mu.Lock()
				attempts = append(attempts, wall.Now())
				n := len(attempts)
				mu.Unlock()
				if n == 1 {
					return errors.New("first attempt fails")
				}
				once.Do(func() { close(done) })
				return nil
			}),
		},
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()
	if _, err := client.Publisher().Publish(ctx, eventType, map[string]string{"id": "retry-delay"}, brokerkit.WithTopic(topic)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("retry not delivered: %v", ctx.Err())
	}
	mu.Lock()
	elapsed := attempts[1].Sub(attempts[0])
	count := len(attempts)
	mu.Unlock()
	if count != 2 || elapsed < 800*time.Millisecond || elapsed > 10*time.Second {
		t.Fatalf("attempts=%d elapsed=%s, want 2 attempts ~1s apart", count, elapsed)
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true
	waitRunnerStop(t, runDone)
}

func TestPublicSubscriptionRejectsCompactingRetryBeforeConsumption(t *testing.T) {
	adminCtx, c, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "public-compacting-retry")
	gn := kafkaTestTopic(t, "public-compacting-retry-group")
	// The retry topic name contains both the topic and the group, and Kafka limits a topic name
	// to 249 characters. Keep only the unique end of the group name.
	group := "compaction-" + gn[len(gn)-16:]
	main := fmt.Sprintf("brokerkit.test.%s.medium", topic)
	compactingRetry := fmt.Sprintf("brokerkit.test.%s.%s.medium.retry.1", topic, group)
	topics := []string{
		main, fmt.Sprintf("brokerkit.test.%s.dlq.%s", topic, group), fmt.Sprintf("brokerkit.test.unknown.dlq.%s", group),
		compactingRetry, fmt.Sprintf("brokerkit.test.%s.%s.medium.retry.2", topic, group), fmt.Sprintf("brokerkit.test.%s.%s.medium.retry.3", topic, group),
	}
	cleanupKafkaTopics(t, admin, topics...)
	cleanupKafkaGroups(t, admin, group)
	for _, name := range topics {
		policy := "delete"
		if name == compactingRetry {
			policy = "compact"
		}
		createKafkaTopicWithConfig(t, admin, adminCtx, name, 1, map[string]*string{"cleanup.policy": new(policy)})
	}

	rec := &recordingKafkaDriver{created: make(chan *consumer, 8)}
	client, err := brokerkit.New(adminCtx, kafkaPublicTestConfig(),
		brokerkit.WithDriver(rec), brokerkit.WithTopology(brokerkit.TopologyDeclare), brokerkit.WithPublishTopics(topic),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close(context.Background()) })

	const eventType = "compaction.guard.queued.v1"
	var handled atomic.Int32
	runner, err := client.Subscribe(adminCtx, brokerkit.Subscription{
		Name: group, Topics: []string{topic}, Concurrency: 1, Prefetch: 4,
		Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}, HandlerTimeout: time.Second,
		Handlers: map[string]brokerkit.Handler{
			eventType: brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error { handled.Add(1); return nil }),
		},
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if _, err := client.Publisher().Publish(adminCtx, eventType, map[string]string{"id": "queued-before-run"}, brokerkit.WithTopic(topic)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if q, err := c.Admin().DescribeTopology(adminCtx, []string{main}); err != nil || q.Depth[main] != 1 {
		t.Fatalf("main depth = (%#v, %v), want 1", q, err)
	}
	runCtx, cancel := context.WithTimeout(adminCtx, 3*time.Second)
	defer cancel()
	runErr := runner.Run(runCtx)
	select {
	case cv := <-rec.created:
		t.Errorf("created consumer %p before refusing compacted retry", cv)
	default:
	}
	if got := handled.Load(); got != 0 {
		t.Errorf("handled %d queued events, want 0", got)
	}
	if after := kafkaCleanupPolicy(t, adminCtx, admin, compactingRetry); *after.Value != "compact" || after.Source != kmsg.ConfigSourceDynamicTopicConfig {
		t.Errorf("mutated retry policy to %q (%v)", *after.Value, after.Source)
	}
	requireKafkaCompactionRefusal(t, runErr, compactingRetry, "compact")
}
