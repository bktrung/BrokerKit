package brokerkit_test

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/brokerkitotel"

	//nolint:depguard // the lifecycle test exercises the public client through the in-memory driver.
	"github.com/bktrung/brokerkit/drivers/inmem"

	//nolint:depguard // provider construction is part of the brokerkitotel lifecycle check.
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	//nolint:depguard // provider construction is part of the brokerkitotel lifecycle check.
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func TestClientGoroutineLeak(t *testing.T) {
	t.Run("publish-only client", func(t *testing.T) {
		assertNoClientGoroutineLeak(t, func(t *testing.T) {
			client := newGoroutineLeakClient(t)
			if _, err := client.Publisher().Publish(context.Background(), "orders.created", map[string]string{"id": "publish-only"}); err != nil {
				t.Fatal(err)
			}
			if err := closeGoroutineLeakClient(client); err != nil {
				t.Fatal(err)
			}
		})
	})
	t.Run("subscribe run drain close", func(t *testing.T) {
		assertNoClientGoroutineLeak(t, func(t *testing.T) {
			runGoroutineLeakSubscribeDrainClose(t, nil)
		})
	})
	t.Run("run canceled then close", func(t *testing.T) {
		assertNoClientGoroutineLeak(t, func(t *testing.T) {
			client := newGoroutineLeakClient(t)
			runCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			handled := make(chan struct{})
			runner, err := client.Subscribe(context.Background(), goroutineLeakSubscription(handled))
			if err != nil {
				t.Fatal(err)
			}
			runDone := make(chan error, 1)
			go func() { runDone <- runner.Run(runCtx) }()
			if _, err := client.Publisher().Publish(context.Background(), "orders.created", map[string]string{"id": "cancel"}); err != nil {
				t.Fatal(err)
			}
			waitGoroutineLeakSignal(t, handled, "handler did not observe the published event")
			cancel()
			waitGoroutineLeakRun(t, runDone)
			if err := closeGoroutineLeakClient(client); err != nil {
				t.Fatal(err)
			}
		})
	})
	t.Run("close without drain", func(t *testing.T) {
		assertNoClientGoroutineLeak(t, func(t *testing.T) {
			client := newGoroutineLeakClient(t)
			runCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			handled := make(chan struct{})
			runner, err := client.Subscribe(context.Background(), goroutineLeakSubscription(handled))
			if err != nil {
				t.Fatal(err)
			}
			runDone := make(chan error, 1)
			go func() { runDone <- runner.Run(runCtx) }()
			if _, err := client.Publisher().Publish(context.Background(), "orders.created", map[string]string{"id": "close"}); err != nil {
				t.Fatal(err)
			}
			waitGoroutineLeakSignal(t, handled, "handler did not observe the published event")
			if err := closeGoroutineLeakClient(client); err != nil {
				t.Fatal(err)
			}
			waitGoroutineLeakRun(t, runDone)
		})
	})
	t.Run("subscribe run drain close with brokerkitotel", func(t *testing.T) {
		assertNoClientGoroutineLeak(t, func(t *testing.T) {
			meterProvider := sdkmetric.NewMeterProvider()
			tracerProvider := sdktrace.NewTracerProvider()
			observer, err := brokerkitotel.New(
				brokerkitotel.WithMeterProvider(meterProvider),
				brokerkitotel.WithTracerProvider(tracerProvider),
			)
			if err != nil {
				t.Fatal(err)
			}
			runGoroutineLeakSubscribeDrainClose(t, func(t *testing.T) {
				if err := meterProvider.Shutdown(context.Background()); err != nil {
					t.Fatal(err)
				}
				if err := tracerProvider.Shutdown(context.Background()); err != nil {
					t.Fatal(err)
				}
			}, brokerkit.WithObserver(observer))
		})
	})
}

func assertNoClientGoroutineLeak(t *testing.T, run func(*testing.T)) {
	t.Helper()
	before := map[string]struct{}{}
	if stacks := brokerkit.ModuleGoroutineStacks(); stacks != "<none>" {
		for block := range strings.SplitSeq(stacks, "\n\n") {
			if header, _, ok := strings.Cut(block, "\n"); ok {
				if rest, ok := strings.CutPrefix(header, "goroutine "); ok {
					if id, _, ok := strings.Cut(rest, " "); ok {
						before[id] = struct{}{}
					}
				}
			}
		}
	}
	run(t)
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	poll := time.NewTicker(5 * time.Millisecond)
	defer poll.Stop()
	for {
		var leaked []string
		if stacks := brokerkit.ModuleGoroutineStacks(); stacks != "<none>" {
			for block := range strings.SplitSeq(stacks, "\n\n") {
				if header, _, ok := strings.Cut(block, "\n"); ok {
					if rest, ok := strings.CutPrefix(header, "goroutine "); ok {
						if id, _, ok := strings.Cut(rest, " "); ok {
							if _, existed := before[id]; !existed {
								leaked = append(leaked, block)
							}
						}
					}
				}
			}
		}
		if len(leaked) == 0 {
			return
		}
		select {
		case <-deadline.C:
			t.Fatalf("module-owned goroutines outlived close:\n%s", strings.Join(leaked, "\n\n"))
		case <-poll.C:
		}
	}
}

func newGoroutineLeakClient(t *testing.T, opts ...brokerkit.Option) *brokerkit.Client {
	t.Helper()
	baseOpts := []brokerkit.Option{
		brokerkit.WithDriver(inmem.New()),
		brokerkit.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		brokerkit.WithPublishTopics("orders.created"),
	}
	baseOpts = append(baseOpts, opts...)
	client, err := brokerkit.New(context.Background(), goroutineLeakConfig(), baseOpts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = closeGoroutineLeakClient(client) })
	return client
}

func goroutineLeakConfig() brokerkit.Config {
	return brokerkit.Config{
		Env:     "test",
		Service: "orders",
		Broker:  brokerkit.BrokerConfig{Driver: "inmem"},
		Topology: brokerkit.TopologyConfig{
			AutoCreate: true,
		},
	}
}

func closeGoroutineLeakClient(client *brokerkit.Client) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return client.Close(ctx)
}

func runGoroutineLeakSubscribeDrainClose(t *testing.T, afterClose func(*testing.T), opts ...brokerkit.Option) {
	t.Helper()
	client := newGoroutineLeakClient(t, opts...)
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	handled := make(chan struct{})
	runner, err := client.Subscribe(context.Background(), goroutineLeakSubscription(handled))
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(runCtx) }()
	if _, err := client.Publisher().Publish(context.Background(), "orders.created", map[string]string{"id": "drain"}); err != nil {
		t.Fatal(err)
	}
	waitGoroutineLeakSignal(t, handled, "handler did not observe the published event")
	if err := drainGoroutineLeakRunner(runner); err != nil {
		t.Fatal(err)
	}
	waitGoroutineLeakRun(t, runDone)
	if err := closeGoroutineLeakClient(client); err != nil {
		t.Fatal(err)
	}
	if afterClose != nil {
		afterClose(t)
	}
}

func goroutineLeakSubscription(handled chan<- struct{}) brokerkit.Subscription {
	return brokerkit.Subscription{
		Name:           "orders",
		Topics:         []string{"orders.created"},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Second,
		Handlers: map[string]brokerkit.Handler{
			"orders.created": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				if handled != nil {
					close(handled)
				}
				return nil
			}),
		},
	}
}

func drainGoroutineLeakRunner(runner *brokerkit.Runner) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return runner.Drain(ctx)
}

func waitGoroutineLeakSignal(t *testing.T, signal <-chan struct{}, message string) {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-signal:
	case <-timer.C:
		t.Fatal(message)
	}
}

func waitGoroutineLeakRun(t *testing.T, runDone <-chan error) {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-runDone:
	case <-timer.C:
		t.Fatal("Run did not return")
	}
}
