//go:build integration

package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
)

func TestPublicRunnerConsumesKafkaMessagesAfterAssignmentNotification(t *testing.T) {
	requireBroker(t)
	adminCtx, _, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "public-runner")
	physicalTopic := fmt.Sprintf("brokerkit.test.%s.medium", topic)
	group := kafkaTestTopic(t, "public-runner-group")
	deadLetterTopic := fmt.Sprintf("brokerkit.test.%s.dlq.%s", topic, group)
	unknownDeadLetterTopic := fmt.Sprintf("brokerkit.test.unknown.dlq.%s", group)
	cleanupKafkaTopics(t, admin, physicalTopic, deadLetterTopic, unknownDeadLetterTopic)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, adminCtx, physicalTopic, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	client, err := brokerkit.New(ctx, kafkaPublicTestConfig(),
		brokerkit.WithDriver(Driver{}),
		brokerkit.WithTopology(brokerkit.TopologyDeclare),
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

	const (
		eventType = "kafka.rebalance.notification.v1"
		published = 5
	)
	var (
		arrivals   atomic.Int64
		receivedMu sync.Mutex
		received   = make(map[string]int, published)
		done       = make(chan struct{})
		doneOnce   sync.Once
	)
	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name:           group,
		Topics:         []string{topic},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: 5 * time.Second,
		Handlers: map[string]brokerkit.Handler{
			eventType: brokerkit.HandlerFunc(func(_ context.Context, event *brokerkit.Event) error {
				var message rebalanceNotificationMessage
				if err := event.Decode(&message); err != nil {
					return brokerkit.Terminal(err)
				}
				receivedMu.Lock()
				received[event.ID()]++
				receivedMu.Unlock()
				if arrivals.Add(1) == published {
					doneOnce.Do(func() { close(done) })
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

	expected := make(map[string]struct{}, published)
	for sequence := range published {
		message := rebalanceNotificationMessage{ID: fmt.Sprintf("message-%d", sequence)}
		publishedID, err := client.Publisher().Publish(ctx, eventType, message, brokerkit.WithTopic(topic), brokerkit.WithIdempotencyKey(message.ID))
		if err != nil {
			t.Fatalf("Publish(%q): %v", message.ID, err)
		}
		expected[publishedID] = struct{}{}
	}

	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("received %d of %d messages: %v", arrivals.Load(), published, ctx.Err())
	}

	receivedMu.Lock()
	got := make(map[string]int, len(received))
	maps.Copy(got, received)
	receivedMu.Unlock()
	if gotCount := arrivals.Load(); gotCount != published {
		t.Fatalf("handler arrivals = %d, want %d", gotCount, published)
	}
	if len(got) != len(expected) {
		t.Fatalf("received identities = %#v, want %#v", got, expected)
	}
	for id := range expected {
		if got[id] != 1 {
			t.Fatalf("received identity %q count = %d, want 1; all=%#v", id, got[id], got)
		}
	}
	t.Logf("Kafka public Runner observed message count=%d identities=%v", arrivals.Load(), got)

	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true
	runWaitCtx, runWaitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	select {
	case runErr := <-runDone:
		runWaitCancel()
		if runErr != nil && !errors.Is(runErr, context.Canceled) {
			t.Fatalf("Runner.Run: %v", runErr)
		}
	case <-runWaitCtx.Done():
		runWaitCancel()
		t.Fatal("Runner.Run did not stop after Close")
	}
}

func TestPublicRunnerReconnectsAfterTransientConsumerError(t *testing.T) {
	requireBroker(t)
	adminCtx, _, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "public-reconnect")
	physicalTopic := fmt.Sprintf("brokerkit.test.%s.medium", topic)
	group := kafkaTestTopic(t, "public-reconnect-group")
	cleanupKafkaTopics(t, admin, physicalTopic)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, adminCtx, physicalTopic, 1)

	driverUnderTest := &recordingKafkaDriver{created: make(chan *consumer, 8)}
	client, err := brokerkit.New(context.Background(), kafkaPublicTestConfig(),
		brokerkit.WithDriver(driverUnderTest),
		brokerkit.WithTopology(brokerkit.TopologyNone),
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
		Name:           group,
		Topics:         []string{topic},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 1},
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

	first := receiveRecordedKafkaConsumer(t, driverUnderTest.created)
	waitForKafkaConsumerState(t, first, "initial assignment", func() bool {
		first.mu.Lock()
		defer first.mu.Unlock()
		return len(first.owned) > 0
	})
	stillRunningCtx, stillRunningCancel := context.WithTimeout(context.Background(), time.Second)
	select {
	case runErr := <-runDone:
		stillRunningCancel()
		t.Fatalf("Runner.Run stopped on assignment notification: %v", runErr)
	case <-stillRunningCtx.Done():
	}
	stillRunningCancel()

	first.sendError(classify("consumer", driver.KindTransient, errors.New("injected transient consumer failure")))
	second := receiveRecordedKafkaConsumer(t, driverUnderTest.created)
	if first == second {
		t.Fatal("transient consumer error reused the original consumer")
	}
	waitForKafkaConsumerState(t, second, "reconnected assignment", func() bool {
		second.mu.Lock()
		defer second.mu.Unlock()
		return len(second.owned) > 0
	})

	cancel()
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true
	runWaitCtx, runWaitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	select {
	case runErr := <-runDone:
		runWaitCancel()
		if runErr != nil && !errors.Is(runErr, context.Canceled) {
			t.Fatalf("Runner.Run after cancellation: %v", runErr)
		}
	case <-runWaitCtx.Done():
		runWaitCancel()
		t.Fatal("Runner.Run did not stop after cancellation")
	}
}

type rebalanceNotificationMessage struct {
	ID string `json:"id"`
}

func kafkaPublicTestConfig() brokerkit.Config {
	return brokerkit.Config{
		Env:     "test",
		Service: "kafka-rebalance-notification",
		Broker: brokerkit.BrokerConfig{
			Driver:          "kafka",
			Endpoints:       []string{kafkaEndpoint},
			ConnectTimeout:  10 * time.Second,
			DefaultPrefetch: 1,
		},
		Topology: brokerkit.TopologyConfig{
			Priorities: []brokerkit.Priority{brokerkit.PriorityMedium},
		},
		Codec: brokerkit.CodecConfig{
			Default:        "json",
			MaxHeaderBytes: brokerkit.CoreMaxHeaderBytes,
			MaxBodyBytes:   1 << 20,
		},
		Lifecycle: brokerkit.LifecycleConfig{
			DrainTimeout:          10 * time.Second,
			HandlerGrace:          time.Second,
			CloseTimeout:          time.Second,
			RebalanceDrainTimeout: time.Second,
		},
	}
}

type recordingKafkaDriver struct {
	created chan *consumer
}

func (*recordingKafkaDriver) Name() string { return "kafka" }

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
	value, err := c.Conn.Consumer(ctx, cfg)
	if err == nil {
		if consumerValue, ok := value.(*consumer); ok {
			select {
			case c.created <- consumerValue:
			default:
			}
		}
	}
	return value, err
}

func receiveRecordedKafkaConsumer(t *testing.T, consumers <-chan *consumer) *consumer {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	select {
	case consumerValue := <-consumers:
		return consumerValue
	case <-ctx.Done():
		t.Fatalf("Kafka consumer was not created: %v", ctx.Err())
		return nil
	}
}
