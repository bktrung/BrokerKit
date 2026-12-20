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
	opened, err := (Driver{}).Open(ctx, driver.Config{
		Endpoints: []string{kafkaEndpoint},
		ClientID:  "brokerkit-kafka-admin-test",
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	connection, ok := opened.(*conn)
	if !ok {
		t.Fatalf("Open() returned %T, want *conn", opened)
	}
	t.Cleanup(func() { _ = connection.Close(context.Background()) })
	return ctx, connection, kadm.NewClient(connection.client)
}

func kafkaTestTopic(t *testing.T, label string) string {
	t.Helper()
	suffix := strings.ReplaceAll(t.Name(), "/", "-")
	if label == "" {
		label = suffix
	}
	random := make([]byte, 8)
	if _, err := rand.Read(random); err != nil {
		t.Fatalf("generate unique topic suffix: %v", err)
	}
	return fmt.Sprintf("brokerkit-kafka-%s-%s-%s", label, suffix, hex.EncodeToString(random))
}

func cleanupKafkaTopics(t *testing.T, admin *kadm.Client, names ...string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		responses, err := admin.DeleteTopics(ctx, names...)
		if err != nil {
			t.Errorf("DeleteTopics cleanup: %v", err)
			return
		}
		for _, name := range names {
			response, ok := responses[name]
			if ok && response.Err != nil && !errors.Is(response.Err, kerr.UnknownTopicOrPartition) {
				t.Errorf("DeleteTopics cleanup %q: %v", name, response.Err)
			}
		}
	})
}

const (
	kafkaTopicVisibilityTimeout = 5 * time.Second
	kafkaTopicVisibilityPoll    = 10 * time.Millisecond
)

type kafkaTopicVisibilityProbe func(context.Context, *kadm.Client, string) (bool, error)

var kafkaTopicVisibilityCheck kafkaTopicVisibilityProbe = kafkaTopicVisibleFromBroker

func kafkaTopicVisibleFromBroker(ctx context.Context, admin *kadm.Client, name string) (bool, error) {
	details, err := admin.ListTopics(kadm.WithAuthorizedOps(ctx), name)
	if err != nil {
		return false, err
	}
	detail, ok := details[name]
	return ok && detail.Err == nil && len(detail.Partitions) > 0, nil
}

func waitKafkaTopicVisible(t *testing.T, ctx context.Context, admin *kadm.Client, name string) {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, kafkaTopicVisibilityTimeout)
	defer cancel()
	ticker := time.NewTicker(kafkaTopicVisibilityPoll) //nolint:forbidigo // broker visibility polling needs a bounded wall-clock retry
	defer ticker.Stop()
	for {
		visible, err := kafkaTopicVisibilityCheck(waitCtx, admin, name)
		if err != nil {
			t.Fatalf("ListTopics(%q) while waiting for visibility: %v", name, err)
		}
		if visible {
			return
		}
		select {
		case <-waitCtx.Done():
			t.Fatalf("topic %q did not become visible within %s: %v", name, kafkaTopicVisibilityTimeout, waitCtx.Err())
		case <-ticker.C:
		}
	}
}

func createKafkaTopic(t *testing.T, admin *kadm.Client, ctx context.Context, name string, partitions int32) {
	t.Helper()
	response, err := admin.CreateTopic(ctx, partitions, -1, nil, name)
	if err != nil {
		t.Fatalf("CreateTopic(%q): %v", name, err)
	}
	if response.Err != nil {
		t.Fatalf("CreateTopic(%q) response: %v", name, response.Err)
	}
	waitKafkaTopicVisible(t, ctx, admin, name)
}

func produceKafkaRecords(t *testing.T, client *kgo.Client, ctx context.Context, topic string, count int) {
	t.Helper()
	records := make([]*kgo.Record, count)
	for i := range records {
		records[i] = &kgo.Record{Topic: topic, Value: fmt.Appendf(nil, "record-%d", i)}
	}
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatalf("ProduceSync(%q): %v", topic, err)
	}
}

func namesContainAll(got []string, want ...string) bool {
	seen := make(map[string]struct{}, len(got))
	for _, name := range got {
		seen[name] = struct{}{}
	}
	for _, name := range want {
		if _, ok := seen[name]; !ok {
			return false
		}
	}
	return true
}

func TestCreateKafkaTopicWaitsForVisibility(t *testing.T) {
	ctx, _, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "visibility-wait")
	cleanupKafkaTopics(t, admin, topic)

	readyAt := time.Now().Add(2 * time.Second) //nolint:forbidigo // deterministic mutation keeps the forced state hidden
	originalCheck := kafkaTopicVisibilityCheck
	t.Cleanup(func() { kafkaTopicVisibilityCheck = originalCheck })
	kafkaTopicVisibilityCheck = func(ctx context.Context, admin *kadm.Client, name string) (bool, error) {
		now := time.Now() //nolint:forbidigo // deterministic mutation controls the forced state
		if now.Before(readyAt) {
			return false, nil
		}
		return kafkaTopicVisibleFromBroker(ctx, admin, name)
	}

	createKafkaTopic(t, admin, ctx, topic, 1)
	visible, err := kafkaTopicVisibilityCheck(ctx, admin, topic)
	if err != nil {
		t.Fatalf("topic visibility probe: %v", err)
	}
	if !visible {
		t.Fatalf("topic %q is not visible after createKafkaTopic returned", topic)
	}
}

func TestClassifyAdminErrorKinds(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want driver.Kind
	}{
		{name: "unknown topic", err: kerr.UnknownTopicOrPartition, want: driver.KindNotFound},
		{name: "invalid topic", err: kerr.InvalidTopicException, want: driver.KindFatal},
		{name: "invalid partitions", err: kerr.InvalidPartitions, want: driver.KindFatal},
		{name: "invalid replication factor", err: kerr.InvalidReplicationFactor, want: driver.KindFatal},
		{name: "invalid config", err: kerr.InvalidConfig, want: driver.KindFatal},
		{name: "unmapped leader unavailable", err: kerr.LeaderNotAvailable, want: driver.KindTransient},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotErr := classifyAdminError("test", tc.err)
			var classified *driver.Error
			if !errors.As(gotErr, &classified) {
				t.Fatalf("classifyAdminError(%v) = %T, want *driver.Error", tc.err, gotErr)
			}
			if got := classified.Kind(); got != tc.want {
				t.Fatalf("classifyAdminError(%v).Kind() = %s, want %s", tc.err, got, tc.want)
			}
		})
	}
}

func TestClassifyAdminErrorOffsetLookupMissingDestination(t *testing.T) {
	cases := []struct {
		name     string
		kafkaErr error
	}{
		{
			name:     "unknown topic or partition",
			kafkaErr: kerr.UnknownTopicOrPartition,
		},
		{
			name:     "unknown topic id",
			kafkaErr: kerr.UnknownTopicID,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outerErr := fmt.Errorf("list offsets: %w", tc.kafkaErr)
			err := classifyAdminError("describe_topology", outerErr)
			if !errors.Is(err, driver.ErrDestinationMissing) {
				t.Fatalf("classifyAdminError error = %v, want ErrDestinationMissing", err)
			}
			if !errors.Is(err, tc.kafkaErr) {
				t.Fatalf("classifyAdminError error = %v, want Kafka error %v", err, tc.kafkaErr)
			}
			kind, ok := driver.Classify(err)
			if !ok || kind != driver.KindNotFound {
				t.Fatalf("classifyAdminError classification = (%v, %t), want (%v, true)", kind, ok, driver.KindNotFound)
			}
		})
	}
}

func TestEnsureTopologyCreatesAndIsIdempotent(t *testing.T) {
	ctx, connection, admin := openKafkaAdminTest(t)
	first := kafkaTestTopic(t, "create-first")
	second := kafkaTestTopic(t, "create-second")
	cleanupKafkaTopics(t, admin, first, second)
	spec := driver.TopologySpec{
		Destinations: []driver.DestinationSpec{
			{Name: first},
			{Name: second},
		},
		Effective: connection.Capabilities(),
	}
	started := clock.NewReal().Now()
	firstDiff, err := connection.Admin().EnsureTopology(ctx, spec)
	elapsed := clock.NewReal().Since(started)
	if err != nil {
		t.Fatalf("first EnsureTopology: %v", err)
	}
	t.Logf("EnsureTopology create visibility wait: %s", elapsed)
	if !namesContainAll(firstDiff.CreatedDestinations, first, second) || len(firstDiff.CreatedDestinations) != 2 {
		t.Fatalf("first CreatedDestinations = %v, want exactly %q and %q", firstDiff.CreatedDestinations, first, second)
	}
	if len(firstDiff.ExistingDestinations) != 0 {
		t.Fatalf("first ExistingDestinations = %v, want empty", firstDiff.ExistingDestinations)
	}
	state, err := connection.Admin().DescribeTopology(ctx, []string{first, second})
	if err != nil {
		t.Fatalf("DescribeTopology immediately after EnsureTopology: %v", err)
	}
	if len(state.Depth) != 2 {
		t.Fatalf("DescribeTopology depth = %#v, want both created topics", state.Depth)
	}

	secondDiff, err := connection.Admin().EnsureTopology(ctx, spec)
	if err != nil {
		t.Fatalf("second EnsureTopology: %v", err)
	}
	if len(secondDiff.CreatedDestinations) != 0 {
		t.Fatalf("second CreatedDestinations = %v, want empty", secondDiff.CreatedDestinations)
	}
	if !namesContainAll(secondDiff.ExistingDestinations, first, second) || len(secondDiff.ExistingDestinations) != 2 {
		t.Fatalf("second ExistingDestinations = %v, want exactly %q and %q", secondDiff.ExistingDestinations, first, second)
	}
}

func TestEnsureTopologyPolicies(t *testing.T) {
	ctx, connection, kafkaAdmin := openKafkaAdminTest(t)
	existing := kafkaTestTopic(t, "policy-existing")
	verifyMissing := kafkaTestTopic(t, "policy-verify-missing")
	noneMissing := kafkaTestTopic(t, "policy-none-missing")
	cleanupKafkaTopics(t, kafkaAdmin, existing, verifyMissing, noneMissing)
	createKafkaTopic(t, kafkaAdmin, ctx, existing, 1)
	produceKafkaRecords(t, connection.client, ctx, existing, 1)

	verifyDiff, err := connection.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy:       driver.TopologyVerify,
		Destinations: []driver.DestinationSpec{{Name: existing}},
		Effective:    connection.Capabilities(),
	})
	if err != nil {
		t.Fatalf("TopologyVerify existing: %v", err)
	}
	if len(verifyDiff.CreatedDestinations) != 0 || len(verifyDiff.ExistingDestinations) != 1 || verifyDiff.ExistingDestinations[0] != existing {
		t.Fatalf("TopologyVerify existing diff = %#v, want only existing %q", verifyDiff, existing)
	}

	_, err = connection.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy:       driver.TopologyVerify,
		Destinations: []driver.DestinationSpec{{Name: verifyMissing}},
		Effective:    connection.Capabilities(),
	})
	if err == nil {
		t.Error("TopologyVerify missing returned nil error")
	} else if !errors.Is(err, driver.ErrDestinationMissing) {
		t.Fatalf("TopologyVerify missing error = %v, want ErrDestinationMissing", err)
	}
	verifyDetails, err := kafkaAdmin.ListTopics(kadm.WithAuthorizedOps(ctx), verifyMissing)
	if err != nil {
		t.Fatalf("ListTopics(%q) after verify: %v", verifyMissing, err)
	}
	if detail, ok := verifyDetails[verifyMissing]; ok && detail.Err == nil {
		t.Fatalf("TopologyVerify created missing topic %q", verifyMissing)
	}

	noneSpec := driver.TopologySpec{
		Policy:       driver.TopologyNone,
		Destinations: []driver.DestinationSpec{{Name: noneMissing}},
		Effective:    connection.Capabilities(),
	}
	noneDiff, err := (&admin{}).EnsureTopology(context.Background(), noneSpec)
	if err != nil {
		t.Fatalf("TopologyNone without client: %v", err)
	}
	if len(noneDiff.CreatedExchanges) != 0 ||
		len(noneDiff.CreatedDestinations) != 0 ||
		len(noneDiff.CreatedBindings) != 0 ||
		len(noneDiff.ExistingExchanges) != 0 ||
		len(noneDiff.ExistingDestinations) != 0 ||
		len(noneDiff.ExistingBindings) != 0 ||
		len(noneDiff.Orphaned) != 0 ||
		noneDiff.OrphanScanError != "" ||
		len(noneDiff.Drifted) != 0 {
		t.Fatalf("TopologyNone without client diff = %#v, want zero diff", noneDiff)
	}

	noneDiff, err = connection.Admin().EnsureTopology(ctx, noneSpec)
	if err != nil {
		t.Fatalf("TopologyNone: %v", err)
	}
	if len(noneDiff.CreatedDestinations) != 0 || len(noneDiff.ExistingDestinations) != 0 {
		t.Fatalf("TopologyNone diff = %#v, want zero diff", noneDiff)
	}
	noneDetails, err := kafkaAdmin.ListTopics(kadm.WithAuthorizedOps(ctx), noneMissing)
	if err != nil {
		t.Fatalf("ListTopics(%q) after none: %v", noneMissing, err)
	}
	if detail, ok := noneDetails[noneMissing]; ok && detail.Err == nil {
		t.Fatalf("TopologyNone created missing topic %q", noneMissing)
	}
}

func createKafkaTopicWithCleanupPolicy(t *testing.T, admin *kadm.Client, ctx context.Context, name, policy string) {
	t.Helper()
	response, err := admin.CreateTopic(ctx, 1, -1, map[string]*string{"cleanup.policy": new(policy)}, name)
	if err != nil {
		t.Fatalf("CreateTopic(%q): %v", name, err)
	}
	if response.Err != nil {
		t.Fatalf("CreateTopic(%q) response: %v", name, response.Err)
	}
	waitKafkaTopicVisible(t, ctx, admin, name)
}

func kafkaCleanupPolicy(t *testing.T, ctx context.Context, admin *kadm.Client, topic string) kadm.Config {
	t.Helper()
	resources, err := admin.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		t.Fatalf("DescribeTopicConfigs(%q): %v", topic, err)
	}
	for _, resource := range resources {
		if resource.Name != topic {
			continue
		}
		if resource.Err != nil {
			t.Fatalf("DescribeTopicConfigs(%q) response: %v", topic, resource.Err)
		}
		for _, config := range resource.Configs {
			if config.Key == "cleanup.policy" && config.Value != nil && *config.Value != "" {
				return config
			}
		}
	}
	t.Fatalf("DescribeTopicConfigs(%q) omitted readable cleanup.policy", topic)
	return kadm.Config{}
}

func requireKafkaCompactionRefusal(t *testing.T, err error, topic, policy string) {
	t.Helper()
	var classified *driver.Error
	if !errors.As(err, &classified) {
		t.Fatalf("compaction refusal = %v (%T), want *driver.Error", err, err)
	}
	if classified.Kind() != driver.KindFatal || classified.Driver != "kafka" || classified.Op != "ensure_topology" {
		t.Fatalf("compaction refusal = %#v, want fatal kafka ensure_topology", classified)
	}
	if classified.Err == nil || !strings.Contains(classified.Err.Error(), topic) || !strings.Contains(classified.Err.Error(), policy) {
		t.Fatalf("compaction refusal cause = %v, want topic %q and observed policy %q", classified.Err, topic, policy)
	}
}

func TestEnsureTopologyCreatesDeleteOnlyRetryAndDLQ(t *testing.T) {
	ctx, connection, admin := openKafkaAdminTest(t)
	inherited := kafkaTestTopic(t, "inherited-reference")
	main := kafkaTestTopic(t, "created-main")
	retry := kafkaTestTopic(t, "created-retry")
	dlq := kafkaTestTopic(t, "created-dlq")
	cleanupKafkaTopics(t, admin, inherited, main, retry, dlq)
	createKafkaTopic(t, admin, ctx, inherited, 1)
	wantInherited := kafkaCleanupPolicy(t, ctx, admin, inherited)

	diff, err := connection.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy: driver.TopologyDeclare,
		Destinations: []driver.DestinationSpec{
			{Name: main, Kind: driver.DestMain},
			{Name: retry, Kind: driver.DestRetry},
			{Name: dlq, Kind: driver.DestDLQ},
		},
		Effective: connection.Capabilities(),
	})
	if err != nil {
		t.Fatalf("EnsureTopology: %v", err)
	}
	if len(diff.CreatedDestinations) != 3 || !namesContainAll(diff.CreatedDestinations, main, retry, dlq) {
		t.Fatalf("CreatedDestinations = %v, want all three roles", diff.CreatedDestinations)
	}
	for _, topic := range []string{retry, dlq} {
		got := kafkaCleanupPolicy(t, ctx, admin, topic)
		if *got.Value != "delete" || got.Source != kmsg.ConfigSourceDynamicTopicConfig {
			t.Errorf("%q cleanup.policy = %q (source %v), want explicit topic delete", topic, *got.Value, got.Source)
		}
	}
	gotMain := kafkaCleanupPolicy(t, ctx, admin, main)
	if *gotMain.Value != *wantInherited.Value || gotMain.Source != wantInherited.Source || gotMain.Source == kmsg.ConfigSourceDynamicTopicConfig {
		t.Fatalf("main cleanup.policy = %q (source %v), want inherited %q (source %v)", *gotMain.Value, gotMain.Source, *wantInherited.Value, wantInherited.Source)
	}
}

func testKafkaCompactingDestinationRefused(t *testing.T, kind driver.DestKind) {
	t.Helper()
	for _, policy := range []string{"compact", "compact,delete", "delete,compact"} {
		t.Run(strings.ReplaceAll(policy, ",", "-"), func(t *testing.T) {
			ctx, connection, admin := openKafkaAdminTest(t)
			topic := kafkaTestTopic(t, "neutral-owned")
			cleanupKafkaTopics(t, admin, topic)
			createKafkaTopicWithCleanupPolicy(t, admin, ctx, topic, policy)
			before := kafkaCleanupPolicy(t, ctx, admin, topic)
			for _, mode := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify} {
				t.Run(fmt.Sprintf("mode-%d", mode), func(t *testing.T) {
					_, err := connection.Admin().EnsureTopology(ctx, driver.TopologySpec{
						Policy:       mode,
						Destinations: []driver.DestinationSpec{{Name: topic, Kind: kind}},
						Effective:    connection.Capabilities(),
					})
					after := kafkaCleanupPolicy(t, ctx, admin, topic)
					if *after.Value != *before.Value || after.Source != before.Source {
						t.Fatalf("EnsureTopology mutated %q cleanup.policy from %q (source %v) to %q (source %v)", topic, *before.Value, before.Source, *after.Value, after.Source)
					}
					requireKafkaCompactionRefusal(t, err, topic, *before.Value)
				})
			}
		})
	}
}

func TestEnsureTopologyRefusesCompactingRetry(t *testing.T) {
	testKafkaCompactingDestinationRefused(t, driver.DestRetry)
}

func TestEnsureTopologyRefusesCompactingDLQ(t *testing.T) {
	testKafkaCompactingDestinationRefused(t, driver.DestDLQ)
}

func TestEnsureTopologyCompactionGuardUsesDestinationRole(t *testing.T) {
	ctx, connection, admin := openKafkaAdminTest(t)
	main := kafkaTestTopic(t, "main.retry.1.dlq")
	retry := kafkaTestTopic(t, "neutral-lane")
	cleanupKafkaTopics(t, admin, main, retry)
	for _, topic := range []string{main, retry} {
		createKafkaTopicWithCleanupPolicy(t, admin, ctx, topic, "compact")
	}
	for _, mode := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify} {
		t.Run(fmt.Sprintf("mode-%d", mode), func(t *testing.T) {
			t.Run("main-only", func(t *testing.T) {
				diff, err := connection.Admin().EnsureTopology(ctx, driver.TopologySpec{
					Policy:       mode,
					Destinations: []driver.DestinationSpec{{Name: main, Kind: driver.DestMain}},
					Effective:    connection.Capabilities(),
				})
				if err != nil {
					t.Fatalf("compacting main-only EnsureTopology: %v", err)
				}
				if !namesContainAll(diff.ExistingDestinations, main) {
					t.Fatalf("ExistingDestinations = %v, want compacting main %q", diff.ExistingDestinations, main)
				}
			})
			_, err := connection.Admin().EnsureTopology(ctx, driver.TopologySpec{
				Policy: mode,
				Destinations: []driver.DestinationSpec{
					{Name: main, Kind: driver.DestMain},
					{Name: retry, Kind: driver.DestRetry},
				},
				Effective: connection.Capabilities(),
			})
			for _, topic := range []string{main, retry} {
				if got := kafkaCleanupPolicy(t, ctx, admin, topic); *got.Value != "compact" || got.Source != kmsg.ConfigSourceDynamicTopicConfig {
					t.Fatalf("EnsureTopology mutated %q cleanup.policy = %q (source %v)", topic, *got.Value, got.Source)
				}
			}
			requireKafkaCompactionRefusal(t, err, retry, "compact")
		})
	}
}

func TestEnsureTopologyAdmitsDeleteRetryAndDLQWithCompactingMain(t *testing.T) {
	ctx, connection, admin := openKafkaAdminTest(t)
	main := kafkaTestTopic(t, "safe-main")
	retry := kafkaTestTopic(t, "safe-retry")
	dlq := kafkaTestTopic(t, "safe-dlq")
	cleanupKafkaTopics(t, admin, main, retry, dlq)
	createKafkaTopicWithCleanupPolicy(t, admin, ctx, main, "compact")
	for _, topic := range []string{retry, dlq} {
		createKafkaTopicWithCleanupPolicy(t, admin, ctx, topic, "delete")
	}
	for _, mode := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify} {
		diff, err := connection.Admin().EnsureTopology(ctx, driver.TopologySpec{
			Policy: mode,
			Destinations: []driver.DestinationSpec{
				{Name: main, Kind: driver.DestMain},
				{Name: retry, Kind: driver.DestRetry},
				{Name: dlq, Kind: driver.DestDLQ},
			},
			Effective: connection.Capabilities(),
		})
		if err != nil {
			t.Fatalf("safe mixed EnsureTopology mode %d: %v", mode, err)
		}
		if len(diff.CreatedDestinations) != 0 || len(diff.ExistingDestinations) != 3 || !namesContainAll(diff.ExistingDestinations, main, retry, dlq) {
			t.Fatalf("safe mixed topology diff = %#v, want all three existing roles", diff)
		}
	}
	for topic, want := range map[string]string{main: "compact", retry: "delete", dlq: "delete"} {
		got := kafkaCleanupPolicy(t, ctx, admin, topic)
		if *got.Value != want || got.Source != kmsg.ConfigSourceDynamicTopicConfig {
			t.Errorf("%q cleanup.policy = %q (source %v), want unchanged explicit %q", topic, *got.Value, got.Source, want)
		}
	}
}

func TestEnsureTopologyOrphanScan(t *testing.T) {
	ctx, connection, admin := openKafkaAdminTest(t)
	prefix := kafkaTestTopic(t, "orphan-scope")
	orphan := prefix + "-orphan"
	outside := kafkaTestTopic(t, "outside-scope")
	cleanupKafkaTopics(t, admin, orphan, outside)
	createKafkaTopic(t, admin, ctx, orphan, 1)
	createKafkaTopic(t, admin, ctx, outside, 1)
	produceKafkaRecords(t, connection.client, ctx, orphan, 3)

	diff, err := connection.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Scope:     []string{prefix},
		Effective: connection.Capabilities(),
	})
	if err != nil {
		t.Fatalf("EnsureTopology scoped orphan scan: %v", err)
	}
	if diff.OrphanScanError != "" {
		t.Fatalf("scoped OrphanScanError = %q, want empty", diff.OrphanScanError)
	}
	if len(diff.Orphaned) != 1 || diff.Orphaned[0].Name != orphan || diff.Orphaned[0].Messages != 3 {
		t.Fatalf("scoped Orphaned = %#v, want %q with depth 3", diff.Orphaned, orphan)
	}
	verify, err := connection.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy:    driver.TopologyVerify,
		Scope:     []string{prefix},
		Effective: connection.Capabilities(),
	})
	if err != nil {
		t.Fatalf("Verify scoped orphan scan with no destinations: %v", err)
	}
	if verify.OrphanScanError != "" || len(verify.Orphaned) != 1 ||
		verify.Orphaned[0].Name != orphan || verify.Orphaned[0].Messages != 3 {
		t.Fatalf("Verify zero-destination scoped result = %#v, want %q with depth 3", verify, orphan)
	}

	emptyScope, err := connection.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Effective: connection.Capabilities(),
	})
	if err != nil {
		t.Fatalf("EnsureTopology empty orphan scope: %v", err)
	}
	if len(emptyScope.Orphaned) != 0 || emptyScope.OrphanScanError == "" {
		t.Fatalf("empty-scope result = %#v, want empty Orphaned and non-empty OrphanScanError", emptyScope)
	}
}

func TestPruneRefusesConnectionConsumer(t *testing.T) {
	ctx, connection, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "prune-consumer")
	cleanupKafkaTopics(t, admin, topic)
	createKafkaTopic(t, admin, ctx, topic, 1)

	consumer, err := connection.Consumer(ctx, driver.ConsumerConfig{
		Destinations: []string{topic},
		Prefetch:     1,
		Effective:    connection.Capabilities(),
	})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	t.Cleanup(func() { _ = consumer.Stop(ctx) })

	maintenance, ok := connection.Admin().(driver.Maintenance)
	if !ok {
		t.Fatalf("Admin does not implement driver.Maintenance")
	}
	results, err := maintenance.Prune(ctx, []string{topic})
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("Prune results = %v, want 1", results)
	}
	result := results[0]
	if result.Deleted || result.Reason == "" {
		t.Fatalf("Prune(%q) = %+v, want refused with a reason", topic, result)
	}
}

// kafkaBrokerWrites counts every request a franz-go client writes to a broker.
// A count that does not move is the evidence that a call made no round trip.
type kafkaBrokerWrites struct{ requests atomic.Int64 }

func (c *kafkaBrokerWrites) OnBrokerWrite(kgo.BrokerMetadata, int16, int, time.Duration, time.Duration, error) {
	c.requests.Add(1)
}

func TestEnsureTopologyUnderTopologyNoneRecordsDelaysWithoutContactingTheBroker(t *testing.T) {
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)

	counter := &kafkaBrokerWrites{}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(kafkaEndpoint),
		kgo.ClientID("brokerkit-kafka-none-delay-test"),
		kgo.WithHooks(counter),
	)
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	t.Cleanup(client.Close)
	connection := &conn{client: client, delays: make(map[string][]delayDeclaration)}

	destination := kafkaTestTopic(t, "none-delay")
	const delay = 1500 * time.Millisecond
	before := counter.requests.Load()
	diff, err := connection.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Policy:       driver.TopologyNone,
		Destinations: []driver.DestinationSpec{{Name: destination, Delay: delay}},
		Effective:    (Driver{}).Capabilities(),
	})
	if err != nil {
		t.Fatalf("EnsureTopology(TopologyNone): %v", err)
	}
	if writes := counter.requests.Load() - before; writes != 0 {
		t.Fatalf("EnsureTopology(TopologyNone) wrote %d broker requests, want 0", writes)
	}
	if len(diff.CreatedDestinations) != 0 || len(diff.ExistingDestinations) != 0 {
		t.Fatalf("TopologyNone diff = %#v, want no destinations", diff)
	}
	// The declaration is recorded even though nothing was created: the
	// conformance inspector reads a record's due time from the delay in force
	// when it was published, and a TopologyNone deployment creates no topic for
	// that delay to come from anywhere else.
	if got, known := connection.destinationDelayAt(destination, clock.NewReal().Now()); !known || got != delay {
		t.Fatalf("destinationDelayAt(%q) = (%s, %t), want (%s, true)", destination, got, known, delay)
	}

	// The zero above is only evidence if this counter can see a round trip at
	// all, so the same client makes a declarative call next.
	created := kafkaTestTopic(t, "none-delay-control")
	cleanupKafkaTopics(t, kadm.NewClient(client), created)
	before = counter.requests.Load()
	declared, err := connection.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: created, Delay: delay}},
		Effective:    (Driver{}).Capabilities(),
	})
	if err != nil {
		t.Fatalf("EnsureTopology(TopologyDeclare): %v", err)
	}
	if writes := counter.requests.Load() - before; writes == 0 {
		t.Fatal("positive control: EnsureTopology(TopologyDeclare) wrote no broker requests")
	}
	if !namesContainAll(declared.CreatedDestinations, created) {
		t.Fatalf("CreatedDestinations = %v, want %q", declared.CreatedDestinations, created)
	}
}

func TestPublicSubscriptionHonoursRetryDelayUnderTopologyNone(t *testing.T) {
	requireBroker(t)
	adminCtx, _, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "topology-none-retry")
	group := kafkaTestTopic(t, "topology-none-retry-group")
	main := fmt.Sprintf("brokerkit.test.%s.medium", topic)
	deadLetter := fmt.Sprintf("brokerkit.test.%s.dlq.%s", topic, group)
	unknownDeadLetter := fmt.Sprintf("brokerkit.test.unknown.dlq.%s", group)
	// The default ladder is three tiers (MaxAttempts 4), so a TopologyNone
	// deployment has to create every retry destination itself. Only tier 1 is
	// exercised below; the rest exist so the consumer subscribes to topics the
	// broker knows.
	topics := []string{main, deadLetter, unknownDeadLetter}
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
		brokerkit.WithDriver(Driver{}),
		brokerkit.WithTopology(brokerkit.TopologyNone),
		brokerkit.WithPublishTopics(topic),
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
		attemptsMu sync.Mutex
		attempts   []time.Time
		done       = make(chan struct{})
		doneOnce   sync.Once
	)
	wall := clock.NewReal()
	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name:        group,
		Topics:      []string{topic},
		Concurrency: 1,
		// One topic, one priority and the default ladder's four lanes
		// (main plus three retry tiers), so prefetch must cover all four.
		Prefetch:       4,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		HandlerTimeout: 5 * time.Second,
		Handlers: map[string]brokerkit.Handler{
			eventType: brokerkit.HandlerFunc(func(_ context.Context, _ *brokerkit.Event) error {
				attemptsMu.Lock()
				attempts = append(attempts, wall.Now())
				count := len(attempts)
				attemptsMu.Unlock()
				if count == 1 {
					return errors.New("first attempt fails")
				}
				doneOnce.Do(func() { close(done) })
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
		t.Fatalf("the retried message was not delivered again: %v", ctx.Err())
	}

	attemptsMu.Lock()
	got := append([]time.Time(nil), attempts...)
	attemptsMu.Unlock()
	if len(got) != 2 {
		t.Fatalf("handler attempts = %d, want 2", len(got))
	}
	elapsed := got[1].Sub(got[0])
	t.Logf("second attempt arrived %s after the failed attempt (tier-1 nominal delay 1s)", elapsed)
	if elapsed < 800*time.Millisecond {
		t.Fatalf("second attempt arrived %s after the failed attempt, want the tier-1 delay of about 1s", elapsed)
	}
	if elapsed > 10*time.Second {
		t.Fatalf("second attempt arrived %s after the failed attempt, want no longer than 10s", elapsed)
	}

	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true
	runWaitCtx, runWaitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer runWaitCancel()
	select {
	case runErr := <-runDone:
		if runErr != nil && !errors.Is(runErr, context.Canceled) {
			t.Fatalf("Runner.Run: %v", runErr)
		}
	case <-runWaitCtx.Done():
		t.Fatal("Runner.Run did not stop after Close")
	}
}

func TestPublicSubscriptionRejectsCompactingRetryBeforeConsumption(t *testing.T) {
	adminCtx, connection, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "public-compacting-retry")
	groupName := kafkaTestTopic(t, "public-compacting-retry-group")
	// Public retry destinations embed both names, so keep the unique group short
	// enough that the test's descriptive topic name cannot exceed Kafka's limit.
	group := "compaction-" + groupName[len(groupName)-16:]
	main := fmt.Sprintf("brokerkit.test.%s.medium", topic)
	compactingRetry := fmt.Sprintf("brokerkit.test.%s.%s.medium.retry.1", topic, group)
	topics := []string{
		main,
		fmt.Sprintf("brokerkit.test.%s.dlq.%s", topic, group),
		fmt.Sprintf("brokerkit.test.unknown.dlq.%s", group),
		compactingRetry,
		fmt.Sprintf("brokerkit.test.%s.%s.medium.retry.2", topic, group),
		fmt.Sprintf("brokerkit.test.%s.%s.medium.retry.3", topic, group),
	}
	// Register every default-ladder resource before startup, including resources
	// the unguarded baseline might create if it unexpectedly accepts the retry.
	cleanupKafkaTopics(t, admin, topics...)
	cleanupKafkaGroups(t, admin, group)
	for _, name := range topics {
		policy := "delete"
		if name == compactingRetry {
			policy = "compact"
		}
		createKafkaTopicWithCleanupPolicy(t, admin, adminCtx, name, policy)
	}

	recording := &recordingKafkaDriver{created: make(chan *consumer, 8)}
	client, err := brokerkit.New(adminCtx, kafkaPublicTestConfig(),
		brokerkit.WithDriver(recording),
		brokerkit.WithTopology(brokerkit.TopologyDeclare),
		brokerkit.WithPublishTopics(topic),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close(context.Background()) })

	const eventType = "compaction.guard.queued.v1"
	var handled atomic.Int32
	runner, err := client.Subscribe(adminCtx, brokerkit.Subscription{
		Name:           group,
		Topics:         []string{topic},
		Concurrency:    1,
		Prefetch:       4,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		HandlerTimeout: time.Second,
		Handlers: map[string]brokerkit.Handler{
			eventType: brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				handled.Add(1)
				return nil
			}),
		},
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if _, err := client.Publisher().Publish(adminCtx, eventType, map[string]string{"id": "queued-before-run"}, brokerkit.WithTopic(topic)); err != nil {
		t.Fatalf("Publish valid queued event: %v", err)
	}
	queued, err := connection.Admin().DescribeTopology(adminCtx, []string{main})
	if err != nil {
		t.Fatalf("DescribeTopology before Run: %v", err)
	}
	if queued.Depth[main] != 1 {
		t.Fatalf("main depth before Run = %d, want one queued valid event", queued.Depth[main])
	}

	runCtx, cancel := context.WithTimeout(adminCtx, 3*time.Second)
	defer cancel()
	runErr := runner.Run(runCtx)
	select {
	case created := <-recording.created:
		t.Errorf("Runner.Run created consumer %p before refusing compacted retry", created)
	default:
	}
	if got := handled.Load(); got != 0 {
		t.Errorf("handler processed %d queued events, want none before topology refusal", got)
	}
	after := kafkaCleanupPolicy(t, adminCtx, admin, compactingRetry)
	if *after.Value != "compact" || after.Source != kmsg.ConfigSourceDynamicTopicConfig {
		t.Errorf("Runner.Run mutated retry cleanup.policy to %q (source %v)", *after.Value, after.Source)
	}
	requireKafkaCompactionRefusal(t, runErr, compactingRetry, "compact")
}
