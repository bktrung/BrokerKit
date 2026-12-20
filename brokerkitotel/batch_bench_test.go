package brokerkitotel

import (
	"context"
	"testing"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/drivers/inmem"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func BenchmarkObserverConcurrentStartFinish(b *testing.B) {
	ctx := context.Background()
	start := brokerkit.StartEvent{
		Kind:         brokerkit.ObserverProcess,
		At:           time.Unix(100, 0),
		Topic:        "orders.created",
		Subscription: "orders",
	}
	finish := brokerkit.FinishEvent{
		Kind: brokerkit.ObserverProcess,
		At:   start.At.Add(time.Second),
	}
	received := brokerkit.PointEvent{
		Kind:         brokerkit.ObserverDeliveryReceived,
		At:           finish.At,
		Topic:        start.Topic,
		Subscription: start.Subscription,
	}

	b.Run("metrics_only", func(b *testing.B) {
		meterProvider := sdkmetric.NewMeterProvider()
		observer, err := New(WithMeterProvider(meterProvider))
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { //nolint:contextcheck // benchmark cleanup uses a provider-owned context.
			if err := meterProvider.Shutdown(context.Background()); err != nil {
				b.Error(err)
			}
		})
		observer.Record(brokerkit.PointEvent{Kind: brokerkit.ObserverDriverSelected, DriverName: "inmem"}) //nolint:contextcheck // Record has no context parameter in brokerkit.Observer.
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_, token := observer.Start(ctx, start)
				observer.Record(received)      //nolint:contextcheck // Record has no context parameter in brokerkit.Observer.
				observer.Finish(token, finish) //nolint:contextcheck // Finish has no context parameter in brokerkit.Observer.
			}
		})
	})

	b.Run("metrics_and_tracer", func(b *testing.B) {
		meterProvider := sdkmetric.NewMeterProvider()
		tracerProvider := sdktrace.NewTracerProvider()
		observer, err := New(
			WithMeterProvider(meterProvider),
			WithTracerProvider(tracerProvider),
		)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { //nolint:contextcheck // benchmark cleanup uses provider-owned contexts.
			if err := meterProvider.Shutdown(context.Background()); err != nil {
				b.Error(err)
			}
			if err := tracerProvider.Shutdown(context.Background()); err != nil {
				b.Error(err)
			}
		})
		observer.Record(brokerkit.PointEvent{Kind: brokerkit.ObserverDriverSelected, DriverName: "inmem"}) //nolint:contextcheck // Record has no context parameter in brokerkit.Observer.
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_, token := observer.Start(ctx, start)
				observer.Finish(token, finish) //nolint:contextcheck // Finish has no context parameter in brokerkit.Observer.
				observer.Record(received)      //nolint:contextcheck // Record has no context parameter in brokerkit.Observer.
			}
		})
	})
}

func BenchmarkBatchPublishCreateSpans(b *testing.B) {
	for _, enabled := range []bool{true, false} {
		b.Run(createSpanBenchmarkName(enabled), func(b *testing.B) {
			provider := sdktrace.NewTracerProvider()
			observer, err := New(WithTracerProvider(provider), WithCreateSpans(enabled))
			if err != nil {
				b.Fatal(err)
			}
			client, err := brokerkit.New(context.Background(), benchmarkConfig(), brokerkit.WithObserver(observer), brokerkit.WithDriver(inmem.New()))
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() {
				if err := client.Close(context.Background()); err != nil {
					b.Error(err)
				}
				if err := provider.Shutdown(context.Background()); err != nil {
					b.Error(err)
				}
			})

			messages := make([]brokerkit.Message, 100)
			for index := range messages {
				messages[index] = brokerkit.Message{
					EventType: "orders.created.v1",
					Payload:   map[string]int{"index": index},
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := client.Publisher().PublishBatch(context.Background(), messages); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func createSpanBenchmarkName(enabled bool) string {
	if enabled {
		return "create_on"
	}
	return "create_off"
}

func benchmarkConfig() brokerkit.Config {
	return brokerkit.Config{
		Env:        "bench",
		Service:    "brokerkitotel",
		InstanceID: "bench",
		Broker: brokerkit.BrokerConfig{
			Driver:          "inmem",
			ConnectTimeout:  30 * time.Second,
			DefaultPrefetch: 64,
		},
		Topology: brokerkit.TopologyConfig{
			AutoCreate: true,
			Priorities: []brokerkit.Priority{brokerkit.PriorityHigh, brokerkit.PriorityMedium, brokerkit.PriorityLow},
		},
		Codec: brokerkit.CodecConfig{
			Default:        "json",
			MaxHeaderBytes: brokerkit.CoreMaxHeaderBytes,
			MaxBodyBytes:   1 << 20,
		},
		Lifecycle: brokerkit.LifecycleConfig{
			DrainTimeout:          time.Minute,
			HandlerGrace:          5 * time.Second,
			CloseTimeout:          10 * time.Second,
			RebalanceDrainTimeout: 25 * time.Second,
		},
		Subscriptions: map[string]brokerkit.SubscriptionConfig{},
	}
}
