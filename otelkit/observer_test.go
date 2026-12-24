package otelkit

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/internal/version"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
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
