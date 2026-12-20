//go:build integration

package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
)

type rebalanceNotificationMessage struct {
	ID string `json:"id"`
}

func kafkaPublicTestConfig() brokerkit.Config {
	return brokerkit.Config{
		Env:     "test",
		Service: "kafka-rebalance-notification",
		Broker: brokerkit.BrokerConfig{
			Driver: "kafka", Endpoints: []string{kafkaEndpoint},
			ConnectTimeout: 10 * time.Second, DefaultPrefetch: 1,
		},
		Topology: brokerkit.TopologyConfig{Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}},
		Codec:    brokerkit.CodecConfig{Default: "json", MaxHeaderBytes: brokerkit.CoreMaxHeaderBytes, MaxBodyBytes: 1 << 20},
		Lifecycle: brokerkit.LifecycleConfig{
			DrainTimeout: 10 * time.Second, HandlerGrace: time.Second,
			CloseTimeout: time.Second, RebalanceDrainTimeout: time.Second,
		},
	}
}

type recordingKafkaDriver struct{ created chan *consumer }

func (*recordingKafkaDriver) Name() string                     { return "kafka" }
func (recordingKafkaDriver) Capabilities() driver.Capabilities { return (Driver{}).Capabilities() }

func (d *recordingKafkaDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	opened, err := (Driver{}).Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &recordingKafkaConn{Conn: opened, created: d.created}, nil
}

type recordingKafkaConn struct {
	driver.Conn
	created chan *consumer
}

func (c *recordingKafkaConn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	val, err := c.Conn.Consumer(ctx, cfg)
	if err == nil {
		if cv, ok := val.(*consumer); ok {
			select {
			case c.created <- cv:
			default:
			}
		}
	}
	return val, err
}

func waitRunnerStop(t *testing.T, runDone <-chan error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	select {
	case err := <-runDone:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("Runner.Run: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Runner.Run did not stop")
	}
}

func TestPublicRunnerConsumesKafkaMessagesAfterAssignmentNotification(t *testing.T) {
	requireBroker(t)
	adminCtx, _, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "public-runner")
	group := kafkaTestTopic(t, "public-runner-group")
	cleanupKafkaTopics(t, admin,
		fmt.Sprintf("brokerkit.test.%s.medium", topic),
		fmt.Sprintf("brokerkit.test.%s.dlq.%s", topic, group),
		fmt.Sprintf("brokerkit.test.unknown.dlq.%s", group),
	)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, adminCtx, fmt.Sprintf("brokerkit.test.%s.medium", topic), 1)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	client, err := brokerkit.New(ctx, kafkaPublicTestConfig(),
		brokerkit.WithDriver(Driver{}), brokerkit.WithTopology(brokerkit.TopologyDeclare), brokerkit.WithPublishTopics(topic),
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

	const (
		eventType = "kafka.rebalance.notification.v1"
		published = 5
	)
	var (
		arrivals atomic.Int64
		mu       sync.Mutex
		received = make(map[string]int, published)
		done     = make(chan struct{})
		once     sync.Once
	)
	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name: group, Topics: []string{topic}, Concurrency: 1, Prefetch: 1,
		Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}, Retry: brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: 5 * time.Second,
		Handlers: map[string]brokerkit.Handler{
			eventType: brokerkit.HandlerFunc(func(_ context.Context, ev *brokerkit.Event) error {
				var msg rebalanceNotificationMessage
				if err := ev.Decode(&msg); err != nil {
					return brokerkit.Terminal(err)
				}
				mu.Lock()
				received[ev.ID()]++
				mu.Unlock()
				if arrivals.Add(1) == published {
					once.Do(func() { close(done) })
				}
				return nil
			}),
		},
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()

	want := make(map[string]struct{}, published)
	for i := range published {
		msg := rebalanceNotificationMessage{ID: fmt.Sprintf("message-%d", i)}
		id, err := client.Publisher().Publish(ctx, eventType, msg, brokerkit.WithTopic(topic), brokerkit.WithIdempotencyKey(msg.ID))
		if err != nil {
			t.Fatalf("Publish(%q): %v", msg.ID, err)
		}
		want[id] = struct{}{}
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("received %d/%d: %v", arrivals.Load(), published, ctx.Err())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(received) != len(want) {
		t.Fatalf("received = %#v, want %#v", received, want)
	}
	for id := range want {
		if received[id] != 1 {
			t.Fatalf("id %q count = %d, want 1", id, received[id])
		}
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true
	waitRunnerStop(t, runDone)
}

func TestPublicRunnerReconnectsAfterTransientConsumerError(t *testing.T) {
	requireBroker(t)
	adminCtx, _, admin := openKafkaAdminTest(t)
	topic, group := kafkaTestTopic(t, "public-reconnect"), kafkaTestTopic(t, "public-reconnect-group")
	physical := fmt.Sprintf("brokerkit.test.%s.medium", topic)
	cleanupKafkaTopics(t, admin, physical)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, adminCtx, physical, 1)

	drv := &recordingKafkaDriver{created: make(chan *consumer, 8)}
	client, err := brokerkit.New(context.Background(), kafkaPublicTestConfig(),
		brokerkit.WithDriver(drv), brokerkit.WithTopology(brokerkit.TopologyNone),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	closed := false
	runCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		if !closed {
			_ = client.Close(context.Background())
		}
	})
	runner, err := client.Subscribe(runCtx, brokerkit.Subscription{
		Name: group, Topics: []string{topic}, Concurrency: 1, Prefetch: 1,
		Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}, Retry: brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: 5 * time.Second,
		Handlers: map[string]brokerkit.Handler{
			"kafka.rebalance.notification.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error { return nil }),
		},
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(runCtx) }()

	awaitConsumer := func(label string) *consumer {
		t.Helper()
		ctx, c := context.WithTimeout(context.Background(), 15*time.Second)
		defer c()
		select {
		case cv := <-drv.created:
			waitForKafkaConsumerState(t, cv, label, func() bool {
				cv.mu.Lock()
				defer cv.mu.Unlock()
				return len(cv.owned) > 0
			})
			return cv
		case <-ctx.Done():
			t.Fatalf("consumer not created for %s: %v", label, ctx.Err())
			return nil
		}
	}
	first := awaitConsumer("initial assignment")
	select {
	case err := <-runDone:
		t.Fatalf("Runner.Run stopped on assignment notification: %v", err)
	case <-time.After(time.Second):
	}
	first.sendError(classify("consumer", driver.KindTransient, errors.New("injected transient consumer failure")))
	if second := awaitConsumer("reconnected assignment"); second == first {
		t.Fatal("transient consumer error reused original consumer")
	}
	cancel()
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true
	waitRunnerStop(t, runDone)
}
