//go:build integration

package kafka

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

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

func TestMaintenanceGateHonorsContext(t *testing.T) {
	_, c, _ := openKafkaAdminTest(t)
	c.maintenanceGate <- struct{}{}
	defer func() { <-c.maintenanceGate }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.acquireMaintenance(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("acquireMaintenance = %v, want context.Canceled", err)
	}
}

func TestPurgeEmptiesAndKeepsTopic(t *testing.T) {
	ctx, c, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "purge")
	cleanupKafkaTopics(t, admin, topic)
	createKafkaTopic(t, admin, ctx, topic, 1)
	produceKafkaRecords(t, c.client, ctx, topic, 5)

	m := c.Admin().(driver.Maintenance)
	if got, err := m.Purge(ctx, topic); err != nil || got != 5 {
		t.Fatalf("Purge = (%d, %v), want (5, nil)", got, err)
	}
	assertKafkaTopicDepth(t, admin, ctx, topic, 0)
	if got, err := m.Purge(ctx, topic); err != nil || got != 0 {
		t.Fatalf("second Purge = (%d, %v), want (0, nil)", got, err)
	}
}

func TestConcurrentPurgeCountsRecordsOnce(t *testing.T) {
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

func TestPruneBehavior(t *testing.T) {
	t.Run("non-empty", func(t *testing.T) {
		ctx, c, admin := openKafkaAdminTest(t)
		topic := kafkaTestTopic(t, "prune-non-empty")
		cleanupKafkaTopics(t, admin, topic)
		createKafkaTopic(t, admin, ctx, topic, 1)
		produceKafkaRecords(t, c.client, ctx, topic, 3)
		res, err := c.Admin().(driver.Maintenance).Prune(ctx, []string{topic})
		if err != nil || len(res) != 1 || res[0].Deleted || !strings.Contains(res[0].Reason, "3") {
			t.Fatalf("Prune = (%#v, %v), want refusal naming 3", res, err)
		}
		assertTopicPresent(t, ctx, admin, topic, true)
	})
	t.Run("attached-consumer", func(t *testing.T) {
		ctx, c, admin := openKafkaAdminTest(t)
		topic, group := kafkaTestTopic(t, "prune-attached"), kafkaTestTopic(t, "grp-attached")
		cleanupKafkaTopics(t, admin, topic)
		cleanupKafkaGroups(t, admin, group)
		createKafkaTopic(t, admin, ctx, topic, 1)
		sub := startKafkaTestConsumer(t, topic, group)
		res, err := c.Admin().(driver.Maintenance).Prune(ctx, []string{topic})
		if err != nil || len(res) != 1 || res[0].Deleted || !strings.Contains(res[0].Reason, "consumer") {
			t.Fatalf("Prune = (%#v, %v), want attached-consumer refusal", res, err)
		}
		sub.Close()
		assertTopicPresent(t, ctx, admin, topic, true)
	})
	t.Run("after-consumer-close", func(t *testing.T) {
		ctx, c, admin := openKafkaAdminTest(t)
		topic, group := kafkaTestTopic(t, "prune-closed"), kafkaTestTopic(t, "grp-closed")
		cleanupKafkaTopics(t, admin, topic)
		cleanupKafkaGroups(t, admin, group)
		createKafkaTopic(t, admin, ctx, topic, 1)
		startKafkaTestConsumer(t, topic, group).Close()
		described, err := admin.DescribeGroups(ctx, group)
		if err != nil || described[group].Err != nil || described[group].State != "Empty" {
			t.Fatalf("DescribeGroups = %#v err=%v, want Empty", described[group], err)
		}
		res, err := c.Admin().(driver.Maintenance).Prune(ctx, []string{topic})
		if err != nil || len(res) != 1 || !res[0].Deleted {
			t.Fatalf("Prune = (%#v, %v), want deleted", res, err)
		}
		assertTopicPresent(t, ctx, admin, topic, false)
	})
	t.Run("missing", func(t *testing.T) {
		ctx, c, _ := openKafkaAdminTest(t)
		topic := kafkaTestTopic(t, "prune-missing")
		res, err := c.Admin().(driver.Maintenance).Prune(ctx, []string{topic})
		if err != nil || len(res) != 1 || res[0].Deleted || !strings.Contains(res[0].Reason, "does not exist") {
			t.Fatalf("Prune = (%#v, %v), want missing reason", res, err)
		}
	})
}

func TestPurgeReportsMissingTopic(t *testing.T) {
	ctx, c, _ := openKafkaAdminTest(t)
	_, err := c.Admin().(driver.Maintenance).Purge(ctx, kafkaTestTopic(t, "purge-missing"))
	if !errors.Is(err, driver.ErrDestinationMissing) || !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Fatalf("Purge missing = %v, want ErrDestinationMissing and UnknownTopicOrPartition", err)
	}
}
