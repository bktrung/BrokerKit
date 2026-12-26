package otelkit

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/drivers/inmem"
	"github.com/bktrung/brokerkit/internal/version"
)

func TestObserverNoOpValuesAcceptEveryEvent(t *testing.T) {
	t.Parallel()

	kinds := []brokerkit.ObserverKind{
		brokerkit.ObserverPublish, brokerkit.ObserverMessageBuilt, brokerkit.ObserverProcess,
		brokerkit.ObserverSettle, brokerkit.ObserverDrain, brokerkit.ObserverDeliveryReceived,
		brokerkit.ObserverDeliveryLost,
		brokerkit.ObserverRetryScheduled, brokerkit.ObserverDeadLetterDecided,
		brokerkit.ObserverDeadLetterPublished, brokerkit.ObserverDeadLetterFailed,
		brokerkit.ObserverPoisonRejected, brokerkit.ObserverBacklogSampled,
		brokerkit.ObserverConnectionLost, brokerkit.ObserverConnectionRestored,
		brokerkit.ObserverDriverSelected, brokerkit.ObserverDeadlinePromoted,
	}
	for _, observer := range []*Observer{nil, {}, providerlessObserver(t)} {
		for _, kind := range kinds {
			ctx, token := observer.Start(context.Background(), brokerkit.StartEvent{Kind: kind, At: time.Unix(1, 0)})
			require.NotNil(t, ctx, "Start(%q) returned nil context", kind)
			observer.Finish(token, brokerkit.FinishEvent{Kind: kind, At: time.Unix(2, 0), Outcome: brokerkit.ObserverOutcomeOK})
			observer.Record(brokerkit.PointEvent{Kind: kind, At: time.Unix(3, 0)})
		}
	}
}

func TestFinishDeletesSpanStateForMismatchedKind(t *testing.T) {
	tel := newTestTelemetry(t, false, true)
	base := time.Unix(100, 0)
	_, token := tel.observer.Start(context.Background(), brokerkit.StartEvent{Kind: brokerkit.ObserverProcess, At: base})
	require.Len(t, tel.observer.starts, 1)

	tel.observer.Finish(token, brokerkit.FinishEvent{Kind: brokerkit.ObserverPublish, At: base.Add(time.Second)})
	require.Empty(t, tel.observer.starts)
	tel.observer.Finish(token, brokerkit.FinishEvent{Kind: brokerkit.ObserverProcess, At: base.Add(2 * time.Second)})
	require.Empty(t, tel.observer.starts)
	require.Empty(t, tel.exporter.GetSpans())
}

func providerlessObserver(t *testing.T) *Observer {
	t.Helper()
	observer, err := New()
	require.NoError(t, err)
	return observer
}

func TestMetricsOnlyFinishHasNoExemplar(t *testing.T) {
	tel := newTestTelemetry(t, true, false)
	base := time.Unix(100, 0)
	_, token := tel.observer.Start(context.Background(), brokerkit.StartEvent{Kind: brokerkit.ObserverProcess, At: base})
	tel.observer.Finish(token, brokerkit.FinishEvent{Kind: brokerkit.ObserverProcess, At: base.Add(time.Second), Outcome: brokerkit.ObserverOutcomeOK})

	histogram := asHistogram(t, tel.collect(t)["messaging.process.duration"])
	require.Len(t, histogram.DataPoints, 1)
	require.Empty(t, histogram.DataPoints[0].Exemplars)

	for _, tc := range []struct {
		kind        brokerkit.ObserverKind
		deadLetters int64
		poisonDrops int64
	}{
		{brokerkit.ObserverPoisonRejected, 0, 1},
		{brokerkit.ObserverDeadLetterPublished, 1, 0},
	} {
		t.Run(string(tc.kind), func(t *testing.T) {
			sub := newTestTelemetry(t, true, false)
			sub.observer.Record(brokerkit.PointEvent{
				Kind: brokerkit.ObserverDriverSelected, DriverName: "inmem",
				ServerAddress: "127.0.0.1", ServerPort: 19092,
			})
			sub.observer.Record(brokerkit.PointEvent{
				Kind: tc.kind, Topic: "orders.created", ConsumerGroup: "orders",
				Priority: brokerkit.PriorityHigh, ErrorClass: brokerkit.ErrorClassPoison, Reason: brokerkit.ReasonPoison,
			})
			counts := map[string]int64{}
			for name, instrument := range sub.collect(t) {
				sum := asSum[int64](t, instrument)
				require.Len(t, sum.DataPoints, 1)
				counts[name] = sum.DataPoints[0].Value
				require.Equal(t, map[string]string{
					"messaging.system": "brokerkit.inmem", "messaging.destination.name": "orders.created",
					"messaging.consumer.group.name": "orders", "brokerkit.priority": "high",
					"error.type": "brokerkit_poison", "reason": "poison",
					"server.address": "127.0.0.1", "server.port": "19092",
				}, stringAttributes(sum.DataPoints[0].Attributes))
			}
			require.Equal(t, tc.deadLetters, counts["brokerkit.messaging.dead_letters"])
			require.Equal(t, tc.poisonDrops, counts["brokerkit.messaging.poison_dropped"])
		})
	}
}

type scopeRecordingMeterProvider struct {
	metricnoop.MeterProvider
	name, version string
}

func (p *scopeRecordingMeterProvider) Meter(name string, opts ...metric.MeterOption) metric.Meter {
	p.name, p.version = name, metric.NewMeterConfig(opts...).InstrumentationVersion()
	return p.MeterProvider.Meter(name, opts...)
}

type scopeRecordingTracerProvider struct {
	tracenoop.TracerProvider
	name, version string
}

func (p *scopeRecordingTracerProvider) Tracer(name string, opts ...trace.TracerOption) trace.Tracer {
	config := trace.NewTracerConfig(opts...)
	p.name, p.version = name, config.InstrumentationVersion()
	return p.TracerProvider.Tracer(name, opts...)
}

func TestNewStampsTheSDKVersionOnItsInstrumentationScope(t *testing.T) {
	meters := &scopeRecordingMeterProvider{}
	tracers := &scopeRecordingTracerProvider{}
	_, err := New(WithMeterProvider(meters), WithTracerProvider(tracers))
	require.NoError(t, err)
	require.Equal(t, instrumentationName, meters.name)
	require.Equal(t, version.SDK(), meters.version)
	require.Equal(t, instrumentationName, tracers.name)
	require.Equal(t, version.SDK(), tracers.version)
	require.NotEmpty(t, version.SDK())
}

func TestBindClientAdmitsOneConcurrentOwner(t *testing.T) {
	const contenders = 16
	for name, observer := range map[string]*Observer{"zero": {}, "providerless": providerlessObserver(t)} {
		t.Run(name, func(t *testing.T) {
			start := make(chan struct{})
			unbinds := make(chan func(), contenders)
			errs := make(chan error, contenders)
			var wg sync.WaitGroup
			for range contenders {
				wg.Go(func() {
					<-start
					unbind, err := observer.BindClient()
					if err != nil {
						errs <- err
						return
					}
					unbinds <- unbind
				})
			}
			close(start)
			wg.Wait()
			close(unbinds)
			close(errs)

			require.Len(t, unbinds, 1, "exactly one concurrent BindClient may own the observer")
			for err := range errs {
				require.ErrorIs(t, err, errObserverBound)
			}
			owner := <-unbinds
			require.NotNil(t, owner)
			owner()
			again, err := observer.BindClient()
			require.NoError(t, err, "a released observer must be bindable again")
			again()
		})
	}
}

func TestStaleUnbindKeepsNewerBinding(t *testing.T) {
	observer := providerlessObserver(t)
	first, err := observer.BindClient()
	require.NoError(t, err)
	first()
	second, err := observer.BindClient()
	require.NoError(t, err)

	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { <-start; first() })
	}
	close(start)
	wg.Wait()
	_, err = observer.BindClient()
	require.ErrorIs(t, err, errObserverBound, "a stale unbind released a newer binding")

	second()
	second()
	third, err := observer.BindClient()
	require.NoError(t, err)
	third()
}

func TestNilObserverBindClientIsNoOp(t *testing.T) {
	var observer *Observer
	for range 2 {
		unbind, err := observer.BindClient()
		require.NoError(t, err)
		require.Nil(t, unbind)
	}
}

func TestInjectTraceUsesConfiguredPropagator(t *testing.T) {
	provider := sdktrace.NewTracerProvider()
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	ctx, span := provider.Tracer("test").Start(context.Background(), "send")
	defer span.End()

	observer, err := New(WithTracerProvider(provider), WithPropagator(propagation.TraceContext{}))
	require.NoError(t, err)
	traceParent, traceState := observer.InjectTrace(ctx)
	require.Regexp(t, `^00-[0-9a-f]{32}-[0-9a-f]{16}-01$`, traceParent)
	require.Empty(t, traceState)

	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	require.Equal(t, carrier.Get("traceparent"), traceParent)
}

func TestInjectTraceDoesNotUseGlobalPropagatorWhenUnconfigured(t *testing.T) {
	previous := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(markerPropagator{})
	t.Cleanup(func() { otel.SetTextMapPropagator(previous) })

	provider := sdktrace.NewTracerProvider()
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	ctx, span := provider.Tracer("test").Start(context.Background(), "send")
	defer span.End()

	observer, err := New(WithTracerProvider(provider))
	require.NoError(t, err)
	traceParent, traceState := observer.InjectTrace(ctx)
	require.Empty(t, traceParent)
	require.Empty(t, traceState)
}

type markerPropagator struct{}

func (markerPropagator) Inject(context.Context, propagation.TextMapCarrier) {
	panic("global propagator was used")
}

func (markerPropagator) Extract(ctx context.Context, _ propagation.TextMapCarrier) context.Context {
	return ctx
}

func (markerPropagator) Fields() []string { return []string{"marker"} }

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
