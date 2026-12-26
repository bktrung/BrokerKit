package kafkastress

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/drivers/kafka"
	"github.com/twmb/franz-go/pkg/kfake"
)

const (
	rateWorkers = 64
	rateHandler = 10 * time.Millisecond
	rateWindow  = 5 * time.Second
)

// consumeRate returns the handled messages per second of one service through the public API, over
// a backlog it cannot finish inside the window.
func consumeRate(t *testing.T, partitions int, mode brokerkit.Mode, prefetch int) float64 {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	client, err := brokerkit.New(ctx, brokerkit.Config{
		Env: "test", Service: "rate", InstanceID: "rate-1",
		Broker: brokerkit.BrokerConfig{
			Driver: "kafka", Endpoints: cluster.ListenAddrs(),
			DriverOptions: map[string]string{"kafka.maxExpectedInstances": strconv.Itoa(partitions)},
		},
		Topology: brokerkit.TopologyConfig{
			Policy: brokerkit.TopologyDeclare, Priorities: []brokerkit.Priority{brokerkit.PriorityMedium},
		},
	}, brokerkit.WithDriver(kafka.Driver{}), brokerkit.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))), brokerkit.WithPublishTopics("orders.placed"))
	if err != nil {
		t.Fatal(err)
	}

	publisher := client.Publisher()
	backlog := int((rateWindow + 3*time.Second) / rateHandler * rateWorkers)
	publishers := make(chan int)
	failed := make(chan error, 1)
	var published atomic.Int64
	for range 128 {
		go func() {
			for i := range publishers {
				if _, err := publisher.Publish(ctx, "orders.placed", i, brokerkit.WithKey(strconv.Itoa(i%5000))); err != nil {
					select {
					case failed <- err:
					default:
					}
				}
				published.Add(1)
			}
		}()
	}
	for i := range backlog {
		publishers <- i
	}
	close(publishers)
	for published.Load() < int64(backlog) {
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case err := <-failed:
		t.Fatalf("publish: %v", err)
	default:
	}

	var handled atomic.Int64
	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name: "rate", Topics: []string{"orders.placed"}, Mode: mode, Concurrency: rateWorkers, Prefetch: prefetch,
		Priorities: []brokerkit.Priority{brokerkit.PriorityMedium},
		Handlers: map[string]brokerkit.Handler{
			"orders.placed": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				time.Sleep(rateHandler)
				handled.Add(1)
				return nil
			}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	for handled.Load() == 0 {
		select {
		case err := <-done:
			t.Fatalf("subscription ended: %v", err)
		case <-time.After(5 * time.Millisecond):
		}
	}
	time.Sleep(time.Second)
	before := handled.Load()
	time.Sleep(rateWindow)
	rate := float64(handled.Load()-before) / rateWindow.Seconds()
	closeCtx, cancelClose := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelClose()
	if err := client.Close(closeCtx); err != nil {
		t.Errorf("close: %v", err)
	}
	return rate
}

// TestConsumeRate reports throughput. It runs on request because it needs an idle machine.
func TestConsumeRate(t *testing.T) {
	if os.Getenv("BROKERKIT_RATE") == "" {
		t.Skip("set BROKERKIT_RATE=1 to measure throughput")
	}
	for _, partitions := range []int{8, 64} {
		for name, mode := range map[string]brokerkit.Mode{"unordered": brokerkit.Unordered, "ordered by key": brokerkit.OrderedByKey} {
			for _, prefetch := range []int{0, rateWorkers} { // 0 sizes it automatically, which never uses up the total
				rate := consumeRate(t, partitions, mode, prefetch)
				ideal := float64(rateWorkers) / rateHandler.Seconds()
				t.Logf("%d partitions, %s, prefetch %d: %.0f msgs/s, %.0f%% of ideal", partitions, name, prefetch, rate, 100*rate/ideal)
			}
		}
	}
}
