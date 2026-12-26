package kafkastress

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/drivers/kafka"
)

// TestClientReplacesAProducerThatFailedForGood refuses one producer ID request with an error the Kafka
// client never retries. Every later publish through that client fails, although the broker is healthy,
// so the driver has to replace it. The connection stays.
func TestClientReplacesAProducerThatFailedForGood(t *testing.T) {
	t.Parallel()
	b := newBroker(t, newLedger(scopeRecord, drainBound), 1, false, "brokerkit.test.orders.medium")
	b.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.InitProducerID}, Err: kerr.UnknownServerError, Count: 1})
	log := &syncLog{}
	client, err := brokerkit.New(context.Background(), brokerkit.Config{
		Env: "test", Service: "billing", InstanceID: "publisher",
		Broker:   brokerkit.BrokerConfig{Driver: "kafka", Endpoints: b.ListenAddrs(), ConnectTimeout: 5 * time.Second},
		Topology: brokerkit.TopologyConfig{Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}},
		Codec:    brokerkit.CodecConfig{Default: "json"},
	}, brokerkit.WithDriver(kafka.Driver{}), brokerkit.WithTopology(brokerkit.TopologyNone),
		brokerkit.WithLogger(slog.New(slog.NewTextHandler(log, nil))))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close(context.Background()) }()
	publish := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, err := client.Publisher().Publish(ctx, "orders.v1", "body", brokerkit.WithTopic("orders"), brokerkit.WithKey("same"))
		return err
	}
	if err := publish(); err == nil {
		t.Fatal("the first publish succeeded, so the producer ID request was not refused")
	}
	deadline := time.Now().Add(15 * time.Second)
	for err = publish(); err != nil; err = publish() {
		if time.Now().After(deadline) {
			t.Fatalf("the client never published again: %v; health: %v", err, client.Health(context.Background()))
		}
		time.Sleep(100 * time.Millisecond)
	}
	if strings.Contains(log.String(), "reconnect") {
		t.Fatalf("the client reconnected:\n%s", log)
	}
}

// TestSubscriptionContinuesOnceItMayPublish refuses producer IDs the way Kafka does for a user that may not
// write to any topic. Dead-letter copies wait until the permission is there, and then the subscription
// continues without a restart or a reconnect, and no message is handled twice.
func TestSubscriptionContinuesOnceItMayPublish(t *testing.T) {
	t.Parallel()
	const messages, bad = 40, 10
	topics := []string{"brokerkit.test.orders.medium", coreDeadLetters}
	b := newBroker(t, newLedger(scopeRecord, drainBound), 1, false, topics...)
	config := brokerkit.Config{
		Env: "test", Service: "billing", InstanceID: "one",
		Broker:   brokerkit.BrokerConfig{Driver: "kafka", Endpoints: b.ListenAddrs(), ConnectTimeout: 5 * time.Second},
		Topology: brokerkit.TopologyConfig{Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}},
		Codec:    brokerkit.CodecConfig{Default: "json"},
	}
	open := func(options ...brokerkit.Option) *brokerkit.Client {
		client, err := brokerkit.New(context.Background(), config,
			append(options, brokerkit.WithDriver(kafka.Driver{}), brokerkit.WithTopology(brokerkit.TopologyNone))...)
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	seeder := open()
	for i := range messages {
		if _, err := seeder.Publisher().Publish(context.Background(), "orders.v1", i, brokerkit.WithTopic("orders"), brokerkit.WithKey(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := seeder.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	refused := b.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.InitProducerID}, Err: kerr.ClusterAuthorizationFailed, Count: -1})
	log := &syncLog{}
	client := open(brokerkit.WithLogger(slog.New(slog.NewTextHandler(log, nil))))
	defer func() { _ = client.Close(context.Background()) }()
	var mu sync.Mutex
	handled := map[int]int{}
	runner, err := client.Subscribe(context.Background(), brokerkit.Subscription{
		Name: "billing", Topics: []string{"orders"}, Priorities: []brokerkit.Priority{brokerkit.PriorityMedium},
		Concurrency: 4, HandlerTimeout: 5 * time.Second,
		Handlers: map[string]brokerkit.Handler{"orders.v1": brokerkit.HandlerFunc(func(_ context.Context, event *brokerkit.Event) error {
			var i int
			if err := event.Decode(&i); err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			handled[i]++
			if i < bad {
				return brokerkit.Terminal(errors.New("bad message"))
			}
			return nil
		})},
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = runner.Run(context.Background()) }()

	time.Sleep(3 * time.Second)
	if err := client.Ready(context.Background()); err == nil || !strings.Contains(err.Error(), "CLUSTER_AUTHORIZATION_FAILED") {
		t.Fatalf("Ready() = %v, want the refused copy", err)
	}
	if err := client.Health(context.Background()); err != nil {
		t.Fatalf("Health() = %v while copies wait", err)
	}
	refused.Remove()

	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(handled)
	}
	for deadline := time.Now().Add(15 * time.Second); count() < messages || client.Ready(context.Background()) != nil; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("handled %d of %d messages; ready: %v", count(), messages, client.Ready(context.Background()))
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for i, times := range handled {
		if times != 1 {
			t.Errorf("message %d was handled %d times", i, times)
		}
	}
	if strings.Contains(log.String(), "reconnect") {
		t.Errorf("the client reconnected:\n%s", log)
	}
}

// TestRefusedPublisherOpensFewClients publishes without permission from many goroutines. The driver looks
// for a client that works, but not for every message, and closes the ones it gives up.
func TestRefusedPublisherOpensFewClients(t *testing.T) {
	b := newBroker(t, newLedger(scopeRecord, drainBound), 1, false, "orders")
	requests := b.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.InitProducerID}, Err: kerr.ClusterAuthorizationFailed, Count: -1})
	before := runtime.NumGoroutine()
	conn := connect(t, b, "publisher", memberConfig{})
	producer, err := conn.Producer(context.Background(), driver.ProducerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	const duration = 3500 * time.Millisecond
	var publishers sync.WaitGroup
	for start, i := time.Now(), 0; i < 16; i++ {
		publishers.Go(func() {
			for time.Since(start) < duration {
				if err := producer.Publish(context.Background(), driver.OutboundMessage{Destination: "orders", Body: []byte("body")}); err == nil {
					t.Error("a refused publish succeeded")
				}
			}
		})
	}
	publishers.Wait()
	if clients := requests.Hits(); clients < 2 || clients > 5 {
		t.Errorf("%d clients asked for a producer ID in %s, want about one per second", clients, duration)
	}
	requests.Remove()
	time.Sleep(time.Second)
	if err := producer.Publish(context.Background(), driver.OutboundMessage{Destination: "orders", Body: []byte("body")}); err != nil {
		t.Errorf("publish with permission = %v", err)
	}
	if err := errors.Join(producer.Close(context.Background()), conn.Close(context.Background())); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); runtime.NumGoroutine() > before+2; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines before, %d after", before, runtime.NumGoroutine())
		}
	}
}
