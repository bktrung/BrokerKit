//go:build integration

package kafka

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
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

func waitKafkaTopicVisible(t *testing.T, ctx context.Context, admin *kadm.Client, name string) {
	t.Helper()
	wCtx, cancel := context.WithTimeout(ctx, kafkaTopicVisibilityTimeout)
	defer cancel()
	ticker := time.NewTicker(kafkaTopicVisibilityPoll)
	defer ticker.Stop()
	for {
		details, err := admin.ListTopics(kadm.WithAuthorizedOps(wCtx), name)
		if err != nil {
			t.Fatalf("ListTopics(%q): %v", name, err)
		}
		if d, ok := details[name]; ok && d.Err == nil && len(d.Partitions) > 0 {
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
	return !slices.ContainsFunc(want, func(name string) bool { return !slices.Contains(got, name) })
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

func TestEnsureTopologyCompactionGuards(t *testing.T) {
	t.Parallel()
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
	for policy, kind := range map[string]driver.DestKind{"compact": driver.DestRetry, "compact,delete": driver.DestDLQ} {
		t.Run("refuses "+strings.ReplaceAll(policy, ",", " and "), func(t *testing.T) {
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
	t.Run("uses role not name and admits compact main with delete retry and dlq", func(t *testing.T) {
		ctx, c, admin := openKafkaAdminTest(t)
		main, retry, dlq := kafkaTestTopic(t, "main.retry.1.dlq"), kafkaTestTopic(t, "neutral-retry"), kafkaTestTopic(t, "neutral-dlq")
		cleanupKafkaTopics(t, admin, main, retry, dlq)
		for topic, policy := range map[string]string{main: "compact", retry: "delete", dlq: "delete"} {
			createKafkaTopicWithConfig(t, admin, ctx, topic, 1, map[string]*string{"cleanup.policy": new(policy)})
		}
		for _, mode := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify} {
			diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
				Policy: mode,
				Destinations: []driver.DestinationSpec{
					{Name: main, Kind: driver.DestMain}, {Name: retry, Kind: driver.DestRetry}, {Name: dlq, Kind: driver.DestDLQ},
				},
				Effective: c.Capabilities(),
			})
			if err != nil || len(diff.CreatedDestinations) != 0 || len(diff.ExistingDestinations) != 3 {
				t.Fatalf("safe mixed mode %d = (%#v, %v)", mode, diff, err)
			}
		}
	})
}

// The conformance suite checks the scan of TopologyDeclare.
func TestTopologyVerifyReportsOrphans(t *testing.T) {
	t.Parallel()
	ctx, c, admin := openKafkaAdminTest(t)
	prefix := kafkaTestTopic(t, "orphan-scope")
	orphan := prefix + "-orphan"
	cleanupKafkaTopics(t, admin, orphan)
	createKafkaTopic(t, admin, ctx, orphan, 1)
	produceKafkaRecords(t, c.client, ctx, orphan, 3)

	diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{Policy: driver.TopologyVerify, Scope: []string{prefix}, Effective: c.Capabilities()})
	if err != nil || diff.OrphanScanError != "" || len(diff.Orphaned) != 1 || diff.Orphaned[0].Name != orphan || diff.Orphaned[0].Messages != 3 {
		t.Fatalf("orphan scan = (%#v, %v)", diff, err)
	}
}

// kafkaBrokerWrites counts requests written to the broker. It lets a test prove that a call sent
// nothing.
type kafkaBrokerWrites struct{ requests atomic.Int64 }

func (c *kafkaBrokerWrites) OnBrokerWrite(kgo.BrokerMetadata, int16, int, time.Duration, time.Duration, error) {
	c.requests.Add(1)
}

func TestEnsureTopologyUnderTopologyNoneRecordsDelaysWithoutContactingTheBroker(t *testing.T) {
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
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

func cleanupKafkaGroups(t *testing.T, admin *kadm.Client, names ...string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		responses, err := admin.DeleteGroups(ctx, names...)
		if err != nil {
			t.Errorf("DeleteGroups cleanup: %v", err)
			return
		}
		for _, name := range names {
			if r, ok := responses[name]; ok && r.Err != nil && !errors.Is(r.Err, kerr.GroupIDNotFound) {
				t.Errorf("DeleteGroups cleanup %q: %v", name, r.Err)
			}
		}
	})
}

func startKafkaTestConsumer(t *testing.T, topic, group string) *kgo.Client {
	t.Helper()
	assigned := make(chan struct{}, 1)
	c, err := kgo.NewClient(
		kgo.SeedBrokers(kafkaEndpoint),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) {
			select {
			case assigned <- struct{}{}:
			default:
			}
		}),
	)
	if err != nil {
		t.Fatalf("NewClient consumer: %v", err)
	}
	pollCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		_ = c.PollFetches(pollCtx)
	}()
	t.Cleanup(func() {
		cancel()
		<-pollDone
		c.Close()
	})
	select {
	case <-assigned:
	case <-pollCtx.Done():
		t.Fatalf("consumer not assigned: %v", pollCtx.Err())
	}
	return c
}

func assertTopicPresent(t *testing.T, ctx context.Context, admin *kadm.Client, topic string, wantPresent bool) {
	t.Helper()
	details, err := admin.ListTopics(kadm.WithAuthorizedOps(ctx), topic)
	if err != nil {
		t.Fatalf("ListTopics(%q): %v", topic, err)
	}
	d, ok := details[topic]
	if wantPresent {
		if !ok || d.Err != nil {
			t.Fatalf("topic %q = %#v (ok=%t), want present", topic, d, ok)
		}
		return
	}
	if ok && d.Err == nil {
		t.Fatalf("topic %q unexpectedly visible", topic)
	}
	if ok && d.Err != nil && !errors.Is(d.Err, kerr.UnknownTopicOrPartition) && !errors.Is(d.Err, kerr.UnknownTopicID) {
		t.Fatalf("ListTopics(%q) err = %v", topic, d.Err)
	}
}

func TestConcurrentPurgeCountsRecordsOnce(t *testing.T) {
	t.Parallel()
	ctx, c, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "purge-concurrent")
	cleanupKafkaTopics(t, admin, topic)
	createKafkaTopic(t, admin, ctx, topic, 1)
	produceKafkaRecords(t, c.client, ctx, topic, 5)

	type res struct {
		n   int64
		err error
	}
	ch := make(chan res, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			n, err := c.Admin().(driver.Maintenance).Purge(ctx, topic)
			ch <- res{n: n, err: err}
		})
	}
	wg.Wait()
	close(ch)
	var total int64
	for r := range ch {
		if r.err != nil {
			t.Fatalf("concurrent Purge: %v", r.err)
		}
		total += r.n
	}
	if total != 5 {
		t.Fatalf("concurrent Purge total = %d, want 5", total)
	}
}

func TestConcurrentPurgeAcrossConnectionsDoesNotShareGate(t *testing.T) {
	t.Parallel()
	ctx1, c1, admin1 := openKafkaAdminTest(t)
	ctx2, c2, admin2 := openKafkaAdminTest(t)
	t1, t2 := kafkaTestTopic(t, "purge-sep-1"), kafkaTestTopic(t, "purge-sep-2")
	cleanupKafkaTopics(t, admin1, t1)
	cleanupKafkaTopics(t, admin2, t2)
	createKafkaTopic(t, admin1, ctx1, t1, 1)
	createKafkaTopic(t, admin2, ctx2, t2, 1)
	produceKafkaRecords(t, c1.client, ctx1, t1, 1)
	produceKafkaRecords(t, c2.client, ctx2, t2, 1)

	c1.maintenanceGate <- struct{}{}
	held := true
	defer func() {
		if held {
			<-c1.maintenanceGate
		}
	}()
	firstDone := make(chan error, 1)
	go func() { _, err := c1.Admin().(driver.Maintenance).Purge(ctx1, t1); firstDone <- err }()
	select {
	case err := <-firstDone:
		t.Fatalf("first Purge bypassed held gate: %v", err)
	default:
	}
	sCtx, cancel := context.WithTimeout(ctx2, 3*time.Second)
	defer cancel()
	_, secondErr := c2.Admin().(driver.Maintenance).Purge(sCtx, t2)
	<-c1.maintenanceGate
	held = false
	if secondErr != nil {
		t.Fatalf("second Purge waited on first gate: %v", secondErr)
	}
	if err := <-firstDone; err != nil {
		t.Fatalf("first Purge: %v", err)
	}
}

// The consumer here belongs to another client, so only the broker's group state shows it.
func TestPruneWaitsForAnotherClientsConsumerToLeave(t *testing.T) {
	t.Parallel()
	ctx, c, admin, topic, group := setupConsumerTopic(t, "prune", 1)
	m := c.Admin().(driver.Maintenance)
	sub := startKafkaTestConsumer(t, topic, group)
	res, err := m.Prune(ctx, []string{topic})
	if err != nil || len(res) != 1 || res[0].Deleted || !strings.Contains(res[0].Reason, "consumer") {
		t.Fatalf("Prune = (%#v, %v), want attached-consumer refusal", res, err)
	}
	assertTopicPresent(t, ctx, admin, topic, true)

	sub.Close()
	described, err := admin.DescribeGroups(ctx, group)
	if err != nil || described[group].Err != nil || described[group].State != "Empty" {
		t.Fatalf("DescribeGroups = %#v err=%v, want Empty", described[group], err)
	}
	res, err = m.Prune(ctx, []string{topic})
	if err != nil || len(res) != 1 || !res[0].Deleted {
		t.Fatalf("Prune = (%#v, %v), want deleted", res, err)
	}
	assertTopicPresent(t, ctx, admin, topic, false)
}

func TestPurgeReportsMissingTopic(t *testing.T) {
	t.Parallel()
	ctx, c, _ := openKafkaAdminTest(t)
	_, err := c.Admin().(driver.Maintenance).Purge(ctx, kafkaTestTopic(t, "purge-missing"))
	if !errors.Is(err, driver.ErrDestinationMissing) || !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Fatalf("Purge missing = %v, want ErrDestinationMissing and UnknownTopicOrPartition", err)
	}
}

func TestEnsureTopologyPartitionFloor(t *testing.T) {
	t.Parallel()
	ctx, c, admin := openKafkaAdminTest(t)
	unset, two := kafkaTestTopic(t, "floor-default"), kafkaTestTopic(t, "floor-two")
	cleanupKafkaTopics(t, admin, unset, two)
	ensure := func(destination driver.DestinationSpec) error {
		_, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{destination}, Effective: c.Capabilities()})
		return err
	}
	requirePartitions := func(topic string, want int) {
		t.Helper()
		details, err := admin.ListTopics(ctx, topic)
		if err != nil || details[topic].Err != nil || len(details[topic].Partitions) != want {
			t.Fatalf("ListTopics(%q) = %#v err=%v, want %d partitions", topic, details[topic], err, want)
		}
	}
	if err := ensure(driver.DestinationSpec{Name: two, Partitions: 2}); err != nil {
		t.Fatalf("EnsureTopology without a floor: %v", err)
	}
	requirePartitions(two, 2)

	c.driverOptions = map[string]string{"kafka.maxExpectedInstances": "3"}
	if err := ensure(driver.DestinationSpec{Name: unset}); err != nil {
		t.Fatalf("EnsureTopology with a floor: %v", err)
	}
	requirePartitions(unset, 3)
	err := ensure(driver.DestinationSpec{Name: two})
	if err == nil || !strings.Contains(err.Error(), two) || !strings.Contains(err.Error(), "maxExpectedInstances") {
		t.Fatalf("EnsureTopology of an existing topic = %v, want floor rejection", err)
	}
	requireClassified(t, err, driver.KindFatal)
}

func TestEnsureTopologyDrift(t *testing.T) {
	t.Parallel()
	ctx, c, admin := openKafkaAdminTest(t)
	dest := kafkaTestTopic(t, "drift")
	cleanupKafkaTopics(t, admin, dest)
	createKafkaTopic(t, admin, ctx, dest, 1)
	produceKafkaRecords(t, c.client, ctx, dest, 1)

	diff, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy: driver.TopologyVerify, Destinations: []driver.DestinationSpec{{Name: dest, Partitions: 3}}, Effective: c.Capabilities(),
	})
	if err != nil || len(diff.Drifted) != 1 || diff.Drifted[0] != (driver.ArgumentDrift{Name: dest, Argument: "partitions", Want: "3", Got: "1"}) {
		t.Fatalf("drift = (%#v, %v), want partitions 3 vs 1", diff, err)
	}
	clean, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy: driver.TopologyVerify, Destinations: []driver.DestinationSpec{{Name: dest}}, Effective: c.Capabilities(),
	})
	if err != nil || len(clean.Drifted) != 0 {
		t.Fatalf("clean = (%#v, %v), want no drift", clean, err)
	}
	_, err = c.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy: driver.TopologyVerify, Destinations: []driver.DestinationSpec{{Name: dest, DeliveryLimit: 5}}, Effective: c.Capabilities(),
	})
	if err == nil || !strings.Contains(err.Error(), "delivery limit") {
		t.Fatalf("TopologyVerify err = %v, want delivery limit error", err)
	}
	requireClassified(t, err, driver.KindFatal)
}

func TestDescribeTopologyDepth(t *testing.T) {
	t.Parallel()
	ctx, c, admin := openKafkaAdminTest(t)
	dest, missing := kafkaTestTopic(t, "depth"), kafkaTestTopic(t, "depth-missing")
	cleanupKafkaTopics(t, admin, dest, missing)
	createKafkaTopic(t, admin, ctx, dest, 1)
	produceKafkaRecords(t, c.client, ctx, dest, 5)

	state, err := c.Admin().DescribeTopology(ctx, []string{dest})
	if err != nil || state.Depth[dest] != 5 {
		t.Fatalf("DescribeTopology = (%#v, %v), want depth 5", state, err)
	}
	if _, err := c.Admin().DescribeTopology(ctx, []string{missing}); !errors.Is(err, driver.ErrDestinationMissing) {
		t.Fatalf("DescribeTopology(missing) = %v, want ErrDestinationMissing", err)
	}
	ends, err := admin.ListEndOffsets(ctx, dest)
	if err != nil {
		t.Fatalf("ListEndOffsets: %v", err)
	}
	deleted, err := admin.DeleteRecords(ctx, ends.Offsets())
	if err != nil || (deleted.Error() != nil && !errors.Is(deleted.Error(), kerr.UnknownTopicOrPartition)) {
		t.Fatalf("DeleteRecords: err=%v resp=%v", err, deleted.Error())
	}
	if state, err = c.Admin().DescribeTopology(ctx, []string{dest}); err != nil || state.Depth[dest] != 0 {
		t.Fatalf("DescribeTopology after truncate = (%#v, %v), want depth 0", state, err)
	}
}
