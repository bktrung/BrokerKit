package inmem

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

// successorFamilyDriver exposes the raw conn so the test can observe the
// consumer attach on the driver side while the core drives everything else.
type successorFamilyDriver struct {
	Driver
	conn *conn
}

func (d *successorFamilyDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	opened, err := d.Driver.Open(ctx, cfg)
	if err == nil {
		d.conn, _ = opened.(*conn)
	}
	return opened, err
}

// TestDeadLetterSuccessorReachesTheDeclaredConsumerFamily proves the
// undeclared-family refusal against this broker's own rules: a
// publish to a destination the declared topology does not contain fails
// rather than being created lazily. A message published with a foreign event
// type onto the orders.created topic must dead-letter into the orders.created
// family; deriving the successor topic from the event type would target the
// undeclared payments.charged family and the broker would refuse every
// republish attempt, releasing the consumer instead of settling the delivery.
func TestDeadLetterSuccessorReachesTheDeclaredConsumerFamily(t *testing.T) {
	ctx := t.Context()
	broker := &successorFamilyDriver{}
	client, err := brokerkit.New(ctx, successorFamilyConfig(), brokerkit.WithDriver(broker),
		brokerkit.WithPublishTopics("orders.created"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(context.Background()) })

	deadLettered := make(chan brokerkit.DeadLettered, 4)
	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name:       "orders",
		Topics:     []string{"orders.created"},
		Priorities: []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:      brokerkit.RetryConfig{MaxAttempts: 1},
		OnDeadLetter: func(_ context.Context, deadLetter brokerkit.DeadLettered) {
			deadLettered <- deadLetter
		},
		Handlers: map[string]brokerkit.Handler{
			"payments.charged.v2": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				return errors.New("terminal handler failure")
			}),
		},
		HandlerTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()

	// The subscription group consumes from latest, so anything published
	// before the consumer attaches is skipped by design. Wait for the attach
	// here, where the consumer registry is directly observable.
	realClock := clock.NewReal()
	attachCtx, attachCancel := context.WithTimeout(ctx, 10*time.Second)
	defer attachCancel()
	for {
		broker.conn.mu.Lock()
		var attached bool
		if dest := broker.conn.destinations["brokerkit.test.orders.created.medium"]; dest != nil {
			attached = len(dest.consumers) > 0
		}
		broker.conn.mu.Unlock()
		if attached {
			break
		}
		if err := realClock.Sleep(attachCtx, 5*time.Millisecond); err != nil {
			t.Fatal("the runner never attached its consumer")
		}
	}

	if _, err := client.Publisher().Publish(ctx, "payments.charged.v2", map[string]string{"id": "1"}, brokerkit.WithTopic("orders.created")); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}

	watchdog := realClock.Timer(10 * time.Second)
	defer watchdog.Stop()
	select {
	case deadLetter := <-deadLettered:
		// The consuming family's DLQ for env=test, logical topic
		// orders.created, subscription orders.
		const want = "brokerkit.test.orders.created.dlq.orders"
		if deadLetter.Destination != want {
			t.Fatalf("dead-letter destination = %q, want %q", deadLetter.Destination, want)
		}
	case err := <-runDone:
		t.Fatalf("runner stopped before the dead-letter hand-off: %v", err)
	case <-watchdog.C:
		t.Fatal("no DeadLettered notification arrived; the successor likely targeted an undeclared family and was refused")
	}
}

func successorFamilyConfig() brokerkit.Config {
	return brokerkit.Config{
		Env:     "test",
		Service: "orders",
		Broker: brokerkit.BrokerConfig{
			Driver:          "inmem",
			ConnectTimeout:  5 * time.Second,
			DefaultPrefetch: 8,
		},
		Topology: brokerkit.TopologyConfig{
			AutoCreate: true,
			Priorities: []brokerkit.Priority{brokerkit.PriorityMedium},
		},
		Codec: brokerkit.CodecConfig{
			Default:        "json",
			MaxHeaderBytes: brokerkit.CoreMaxHeaderBytes,
			MaxBodyBytes:   1 << 20,
		},
		Lifecycle: brokerkit.LifecycleConfig{
			DrainTimeout:          5 * time.Second,
			HandlerGrace:          time.Second,
			CloseTimeout:          time.Second,
			RebalanceDrainTimeout: time.Second,
		},
	}
}
