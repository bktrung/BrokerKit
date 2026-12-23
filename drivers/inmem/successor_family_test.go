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

// successorFamilyDriver exposes the raw conn, so the test can see the consumer attach.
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

// TestDeadLetterSuccessorReachesTheDeclaredConsumerFamily publishes a foreign event type
// onto orders.created. It must dead-letter into the orders.created family. Deriving the
// successor topic from the event type would target the undeclared payments.charged family,
// which this broker refuses instead of creating, so the delivery would never settle.
func TestDeadLetterSuccessorReachesTheDeclaredConsumerFamily(t *testing.T) {
	ctx := t.Context()
	broker := &successorFamilyDriver{}
	cfg := testBrokerConfig("orders", "", 5*time.Second, time.Second, time.Second)
	cfg.Broker.ConnectTimeout = 5 * time.Second
	cfg.Broker.DefaultPrefetch = 8
	cfg.Lifecycle.RebalanceDrainTimeout = time.Second
	client, err := brokerkit.New(ctx, cfg, brokerkit.WithDriver(broker), brokerkit.WithPublishTopics("orders.created"))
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
		OnDeadLetter: func(_ context.Context, dl brokerkit.DeadLettered) {
			deadLettered <- dl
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

	waitUntil(t, 10*time.Second, func() bool {
		broker.conn.mu.Lock()
		defer broker.conn.mu.Unlock()
		dest := broker.conn.destinations["brokerkit.test.orders.created.medium"]
		return dest != nil && len(dest.consumers) > 0
	}, "the runner never attached its consumer")

	if _, err := client.Publisher().Publish(ctx, "payments.charged.v2", map[string]string{"id": "1"}, brokerkit.WithTopic("orders.created")); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}
	watchdog := clock.NewReal().Timer(10 * time.Second)
	defer watchdog.Stop()
	select {
	case dl := <-deadLettered:
		const want = "brokerkit.test.orders.created.dlq.orders"
		if dl.Destination != want {
			t.Fatalf("dead-letter destination = %q, want %q", dl.Destination, want)
		}
	case err := <-runDone:
		t.Fatalf("runner stopped before the dead-letter hand-off: %v", err)
	case <-watchdog.C:
		t.Fatal("no DeadLettered notification arrived")
	}
}
