package otelkit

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
	start := brokerkit.StartEvent{Kind: brokerkit.ObserverProcess, At: time.Unix(100, 0), Topic: "orders.created", Subscription: "orders"}
	finish := brokerkit.FinishEvent{Kind: brokerkit.ObserverProcess, At: start.At.Add(time.Second)}
	received := brokerkit.PointEvent{Kind: brokerkit.ObserverDeliveryReceived, At: finish.At, Topic: start.Topic, Subscription: start.Subscription}

	for _, tc := range []struct {
		name   string
		traces bool
	}{
		{name: "metrics_only", traces: false},
		{name: "metrics_and_tracer", traces: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			meterProvider := sdkmetric.NewMeterProvider()
			opts := []Option{WithMeterProvider(meterProvider)}
			b.Cleanup(func() { //nolint:contextcheck // benchmark cleanup uses a provider-owned context.
				if err := meterProvider.Shutdown(context.Background()); err != nil {
					b.Error(err)
				}
			})
			if tc.traces {
				tracerProvider := sdktrace.NewTracerProvider()
				opts = append(opts, WithTracerProvider(tracerProvider))
				b.Cleanup(func() { //nolint:contextcheck // benchmark cleanup uses a provider-owned context.
					if err := tracerProvider.Shutdown(context.Background()); err != nil {
						b.Error(err)
					}
				})
			}
			observer, err := New(opts...)
			if err != nil {
				b.Fatal(err)
			}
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
	}
}

func BenchmarkBatchPublishCreateSpans(b *testing.B) {
	messages := make([]brokerkit.Message, 100)
	for i := range messages {
		messages[i] = brokerkit.Message{EventType: "orders.created.v1", Payload: map[string]int{"index": i}}
	}
	for _, tc := range []struct {
		name    string
		enabled bool
	}{
		{name: "create_on", enabled: true},
		{name: "create_off", enabled: false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			provider := sdktrace.NewTracerProvider()
			observer, err := New(WithTracerProvider(provider), WithCreateSpans(tc.enabled))
			if err != nil {
				b.Fatal(err)
			}
			client, err := brokerkit.New(context.Background(), brokerkit.Config{
				Env: "bench", Service: "otelkit", InstanceID: "bench",
				Broker:    brokerkit.BrokerConfig{Driver: "inmem", ConnectTimeout: 30 * time.Second, DefaultPrefetch: 64},
				Topology:  brokerkit.TopologyConfig{Policy: brokerkit.TopologyDeclare, Priorities: []brokerkit.Priority{brokerkit.PriorityHigh, brokerkit.PriorityMedium, brokerkit.PriorityLow}},
				Codec:     brokerkit.CodecConfig{Default: "json", MaxHeaderBytes: brokerkit.CoreMaxHeaderBytes, MaxBodyBytes: 1 << 20},
				Lifecycle: brokerkit.LifecycleConfig{DrainTimeout: time.Minute, HandlerGrace: 5 * time.Second, CloseTimeout: 10 * time.Second, RebalanceDrainTimeout: 25 * time.Second},
			}, brokerkit.WithObserver(observer), brokerkit.WithDriver(inmem.New()))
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
