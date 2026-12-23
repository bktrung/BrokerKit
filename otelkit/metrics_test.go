package otelkit

import (
	"context"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/drivers/inmem"
	"github.com/bktrung/brokerkit/testkit"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type testTelemetry struct {
	reader         *sdkmetric.ManualReader
	exporter       *tracetest.InMemoryExporter
	meterProvider  *sdkmetric.MeterProvider
	tracerProvider *sdktrace.TracerProvider
	observer       *Observer
}

func newTestTelemetry(t *testing.T, withMetrics, withTraces bool, extra ...Option) *testTelemetry {
	t.Helper()
	ctx := context.Background()
	tel := &testTelemetry{}
	opts := make([]Option, 0, len(extra)+2)
	if withMetrics {
		tel.reader = sdkmetric.NewManualReader()
		tel.meterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(tel.reader))
		t.Cleanup(func() { require.NoError(t, tel.meterProvider.Shutdown(ctx)) })
		opts = append(opts, WithMeterProvider(tel.meterProvider))
	}
	if withTraces {
		tel.exporter = tracetest.NewInMemoryExporter()
		tel.tracerProvider = sdktrace.NewTracerProvider(sdktrace.WithSyncer(tel.exporter))
		t.Cleanup(func() { require.NoError(t, tel.tracerProvider.Shutdown(ctx)) })
		opts = append(opts, WithTracerProvider(tel.tracerProvider))
	}
	opts = append(opts, extra...)
	observer, err := New(opts...)
	require.NoError(t, err)
	tel.observer = observer
	return tel
}

func (tel *testTelemetry) collect(t *testing.T) map[string]metricdata.Metrics {
	t.Helper()
	var collected metricdata.ResourceMetrics
	require.NoError(t, tel.reader.Collect(context.Background(), &collected))
	seen := make(map[string]metricdata.Metrics)
	for _, scope := range collected.ScopeMetrics {
		for _, metric := range scope.Metrics {
			seen[metric.Name] = metric
		}
	}
	return seen
}

func TestMetricsAndSpansUseConsumerGroupPrecedence(t *testing.T) {
	for _, test := range []struct {
		name, group, want string
	}{
		{name: "explicit group", group: "orders-workers", want: "orders-workers"},
		{name: "subscription fallback", want: "orders"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			tel := newTestTelemetry(t, true, true)
			base := time.Unix(100, 0)
			for _, kind := range []brokerkit.ObserverKind{brokerkit.ObserverProcess, brokerkit.ObserverSettle} {
				_, token := tel.observer.Start(ctx, brokerkit.StartEvent{
					Kind: kind, At: base, Topic: "orders.created",
					Subscription: "orders", ConsumerGroup: test.group,
				})
				tel.observer.Finish(token, brokerkit.FinishEvent{
					Kind: kind, At: base.Add(time.Second), Topic: "orders.created",
					Subscription: "orders", ConsumerGroup: test.group, Outcome: brokerkit.ObserverOutcomeOK,
				})
			}
			tel.observer.Record(brokerkit.PointEvent{
				Kind: brokerkit.ObserverDeliveryReceived, At: base, Topic: "orders.created",
				Subscription: "orders", ConsumerGroup: test.group,
			})
			seen := tel.collect(t)
			consumed := asSum[int64](t, seen["messaging.client.consumed.messages"])
			require.Len(t, consumed.DataPoints, 1)
			require.Equal(t, int64(1), consumed.DataPoints[0].Value)
			require.Equal(t, test.want, stringAttributes(consumed.DataPoints[0].Attributes)["messaging.consumer.group.name"])
			for _, name := range []string{"messaging.process.duration", "messaging.client.operation.duration"} {
				duration := asHistogram(t, seen[name])
				require.Len(t, duration.DataPoints, 1)
				require.Equal(t, uint64(1), duration.DataPoints[0].Count)
				require.Equal(t, test.want, stringAttributes(duration.DataPoints[0].Attributes)["messaging.consumer.group.name"])
			}
			spans := tel.exporter.GetSpans()
			require.Equal(t, test.want, spanAttributes(spanNamed(t, spans, "process orders.created", 0))["messaging.consumer.group.name"])
			require.Equal(t, test.want, spanAttributes(spanNamed(t, spans, "settle", 0))["messaging.consumer.group.name"])
		})
	}
}

func TestPublishBatchAttributesResolveIndependently(t *testing.T) {
	for _, test := range []struct {
		name     string
		topics   [2]string
		priority [2]brokerkit.Priority
		want     map[string]string
	}{
		{
			name:     "same topic mixed priorities",
			topics:   [2]string{"orders.created", "orders.created"},
			priority: [2]brokerkit.Priority{brokerkit.PriorityHigh, brokerkit.PriorityLow},
			want:     map[string]string{"messaging.destination.name": "orders.created"},
		},
		{
			name:     "same topic high priority",
			topics:   [2]string{"orders.created", "orders.created"},
			priority: [2]brokerkit.Priority{brokerkit.PriorityHigh, brokerkit.PriorityHigh},
			want:     map[string]string{"messaging.destination.name": "orders.created", "brokerkit.priority": "high"},
		},
		{
			name:     "mixed topics high priority",
			topics:   [2]string{"orders.created", "orders.updated"},
			priority: [2]brokerkit.Priority{brokerkit.PriorityHigh, brokerkit.PriorityHigh},
			want:     map[string]string{"brokerkit.priority": "high"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			tel := newTestTelemetry(t, true, true)
			client, err := brokerkit.New(ctx, brokerkit.Config{
				Env: "test", Service: "attribution",
				Broker:   brokerkit.BrokerConfig{Driver: "inmem"},
				Topology: brokerkit.TopologyConfig{Policy: brokerkit.TopologyDeclare},
			}, brokerkit.WithDriver(inmem.New()), brokerkit.WithPublishTopics("orders.created", "orders.updated"), brokerkit.WithObserver(tel.observer))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, client.Close(ctx)) })
			result, err := client.Publisher().PublishBatch(ctx, []brokerkit.Message{
				{EventType: "orders.created.v1", Payload: "first", Opts: []brokerkit.PublishOption{brokerkit.WithTopic(test.topics[0]), brokerkit.WithPriority(test.priority[0])}},
				{EventType: "orders.created.v1", Payload: "second", Opts: []brokerkit.PublishOption{brokerkit.WithTopic(test.topics[1]), brokerkit.WithPriority(test.priority[1])}},
			})
			require.NoError(t, err)
			require.Len(t, result.Results, 2)
			for _, message := range result.Results {
				require.NoError(t, message.Err)
				require.NotEmpty(t, message.ID)
			}
			seen := tel.collect(t)
			sent := asSum[int64](t, seen["messaging.client.sent.messages"])
			require.Len(t, sent.DataPoints, 1)
			require.Equal(t, int64(2), sent.DataPoints[0].Value)
			operation := asHistogram(t, seen["messaging.client.operation.duration"])
			require.Len(t, operation.DataPoints, 1)
			require.Equal(t, uint64(1), operation.DataPoints[0].Count)
			want := maps.Clone(test.want)
			want["messaging.operation.name"] = "publish"
			want["messaging.system"] = "brokerkit.inmem"
			require.Equal(t, want, stringAttributes(sent.DataPoints[0].Attributes))
			require.Equal(t, want, stringAttributes(operation.DataPoints[0].Attributes))
			spanName := "send"
			if topic := test.want["messaging.destination.name"]; topic != "" {
				spanName += " " + topic
			}
			attrs := spanAttributes(spanNamed(t, tel.exporter.GetSpans(), spanName, 0))
			if priority, known := test.want["brokerkit.priority"]; known {
				require.Equal(t, priority, attrs["brokerkit.priority"])
			} else {
				require.NotContains(t, attrs, "brokerkit.priority")
			}
		})
	}
}

func TestMetricsUseEventTimesAndBoundedAttributes(t *testing.T) {
	ctx := context.Background()
	tel := newTestTelemetry(t, true, false)
	base := time.Unix(100, 0)
	tel.observer.Record(brokerkit.PointEvent{
		Kind: brokerkit.ObserverDriverSelected, At: base,
		DriverName: "inmem", ServerAddress: "127.0.0.1", ServerPort: 19092,
	})

	_, pubTok := tel.observer.Start(ctx, brokerkit.StartEvent{
		Kind: brokerkit.ObserverPublish, At: base, Topic: "orders.created", Priority: brokerkit.PriorityHigh,
	})
	tel.observer.Finish(pubTok, brokerkit.FinishEvent{
		Kind: brokerkit.ObserverPublish, At: base.Add(2 * time.Second), Topic: "orders.created",
		Priority: brokerkit.PriorityHigh, PriorityKnown: true, Outcome: brokerkit.ObserverOutcomeOK,
		Results: []brokerkit.ObserverMessageResult{{ID: "published-1"}, {ID: "published-2"}, {ErrorClass: brokerkit.ErrorClassOther}},
	})

	_, procTok := tel.observer.Start(ctx, brokerkit.StartEvent{
		Kind: brokerkit.ObserverProcess, At: base.Add(3 * time.Second), Topic: "orders.created",
		Subscription: "orders", ConsumerGroup: "orders", Priority: brokerkit.PriorityHigh, Attempt: 2,
	})
	tel.observer.Finish(procTok, brokerkit.FinishEvent{
		Kind: brokerkit.ObserverProcess, At: base.Add(4 * time.Second), Topic: "orders.created",
		Subscription: "orders", ConsumerGroup: "orders", Priority: brokerkit.PriorityHigh, PriorityKnown: true,
		Attempt: 2, Outcome: brokerkit.ObserverOutcomeError, ErrorClass: brokerkit.ErrorClassRetryable,
	})

	_, settleTok := tel.observer.Start(ctx, brokerkit.StartEvent{
		Kind: brokerkit.ObserverSettle, At: base.Add(5 * time.Second), Topic: "orders.created",
		Subscription: "orders", ConsumerGroup: "orders", Priority: brokerkit.PriorityHigh,
	})
	tel.observer.Finish(settleTok, brokerkit.FinishEvent{
		Kind: brokerkit.ObserverSettle, At: base.Add(6 * time.Second), Topic: "orders.created",
		Subscription: "orders", ConsumerGroup: "orders", Priority: brokerkit.PriorityHigh, PriorityKnown: true,
		Outcome: brokerkit.ObserverOutcomeOK,
	})

	for _, source := range []brokerkit.EnqueuedAtSource{brokerkit.EnqueuedAtBroker, brokerkit.EnqueuedAtProducer} {
		tel.observer.Record(brokerkit.PointEvent{
			Kind: brokerkit.ObserverDeliveryReceived, At: base.Add(8 * time.Second), Topic: "orders.created",
			Subscription: "orders", ConsumerGroup: "orders", Priority: brokerkit.PriorityHigh,
			EnqueuedAt: base.Add(7 * time.Second), EnqueuedAtSource: source,
		})
	}
	tel.observer.Record(brokerkit.PointEvent{
		Kind: brokerkit.ObserverBacklogSampled, At: base.Add(9 * time.Second), Topic: "orders.created",
		Subscription: "orders", Priority: brokerkit.PriorityHigh,
		Backlog: 7, HeadAge: 1500 * time.Millisecond, HeadAgeKnown: true, EnqueuedAtSource: brokerkit.EnqueuedAtBroker,
	})
	tel.observer.Record(brokerkit.PointEvent{
		Kind: brokerkit.ObserverDeadlinePromoted, At: base.Add(10 * time.Second), Topic: "orders.created",
		Subscription: "orders", Priority: brokerkit.PriorityHigh, LaneWait: 250 * time.Millisecond, Suppressed: 2,
	})
	tel.observer.Record(brokerkit.PointEvent{
		Kind: brokerkit.ObserverRetryScheduled, At: base.Add(11 * time.Second), Topic: "orders.created",
		Subscription: "orders", Priority: brokerkit.PriorityHigh, ErrorClass: brokerkit.ErrorClassRetryable,
	})
	tel.observer.Record(brokerkit.PointEvent{
		Kind: brokerkit.ObserverDeadLetterPublished, At: base.Add(12 * time.Second), Topic: "orders.created",
		Subscription: "orders", Priority: brokerkit.PriorityHigh, ErrorClass: brokerkit.ErrorClassMaxAttempts, Reason: brokerkit.ReasonMaxAttempts,
	})

	seen := tel.collect(t)
	expectedUnits := map[string]string{
		"messaging.client.sent.messages":           "{message}",
		"messaging.client.consumed.messages":       "{message}",
		"messaging.client.operation.duration":      "s",
		"messaging.process.duration":               "s",
		"brokerkit.messaging.broker.wait.duration": "s",
		"brokerkit.messaging.backlog.messages":     "",
		"brokerkit.messaging.backlog.oldest.age":   "s",
		"brokerkit.messaging.deadline.promotions":  "",
		"brokerkit.messaging.lane.wait.duration":   "s",
		"brokerkit.messaging.retries":              "",
		"brokerkit.messaging.dead_letters":         "",
	}
	require.Len(t, seen, len(expectedUnits))
	for name, unit := range expectedUnits {
		require.Equal(t, unit, seen[name].Unit, name)
	}

	common := map[string]string{
		"brokerkit.priority":            "high",
		"messaging.consumer.group.name": "orders",
		"messaging.destination.name":    "orders.created",
		"messaging.system":              "brokerkit.inmem",
		"server.address":                "127.0.0.1",
		"server.port":                   "19092",
	}
	withAttrs := func(extra map[string]string) map[string]string {
		out := maps.Clone(common)
		maps.Copy(out, extra)
		return out
	}

	pubAttrs := map[string]string{
		"brokerkit.priority":         "high",
		"messaging.destination.name": "orders.created",
		"messaging.operation.name":   "publish",
		"messaging.system":           "brokerkit.inmem",
		"server.address":             "127.0.0.1",
		"server.port":                "19092",
	}
	sent := asSum[int64](t, seen["messaging.client.sent.messages"])
	require.Equal(t, int64(2), sent.DataPoints[0].Value)
	require.Equal(t, pubAttrs, stringAttributes(sent.DataPoints[0].Attributes))

	consumed := asSum[int64](t, seen["messaging.client.consumed.messages"])
	require.Equal(t, int64(2), consumed.DataPoints[0].Value)
	require.Equal(t, withAttrs(map[string]string{"messaging.operation.name": "receive"}), stringAttributes(consumed.DataPoints[0].Attributes))

	wait := asHistogram(t, seen["brokerkit.messaging.broker.wait.duration"])
	require.Equal(t, uint64(1), wait.DataPoints[0].Count)
	require.InDelta(t, 1.0, wait.DataPoints[0].Sum, 1e-6)
	require.Equal(t, common, stringAttributes(wait.DataPoints[0].Attributes))

	process := asHistogram(t, seen["messaging.process.duration"])
	require.Equal(t, uint64(1), process.DataPoints[0].Count)
	require.InDelta(t, 1.0, process.DataPoints[0].Sum, 1e-6)
	require.Equal(t, withAttrs(map[string]string{"error.type": "brokerkit_retryable", "messaging.operation.name": "process"}), stringAttributes(process.DataPoints[0].Attributes))

	operation := asHistogram(t, seen["messaging.client.operation.duration"])
	require.Len(t, operation.DataPoints, 2)
	for _, dp := range operation.DataPoints {
		attrs := stringAttributes(dp.Attributes)
		require.Equal(t, uint64(1), dp.Count)
		switch attrs["messaging.operation.name"] {
		case "publish":
			require.InDelta(t, 2.0, dp.Sum, 1e-6)
			require.Equal(t, pubAttrs, attrs)
		case "settle":
			require.InDelta(t, 1.0, dp.Sum, 1e-6)
			require.Equal(t, withAttrs(map[string]string{"messaging.operation.name": "settle"}), attrs)
		default:
			t.Fatalf("unexpected operation name %q", attrs["messaging.operation.name"])
		}
	}

	require.Equal(t, int64(7), asGauge[int64](t, seen["brokerkit.messaging.backlog.messages"]).DataPoints[0].Value)
	require.Equal(t, common, stringAttributes(asGauge[int64](t, seen["brokerkit.messaging.backlog.messages"]).DataPoints[0].Attributes))
	require.InDelta(t, 1.5, asGauge[float64](t, seen["brokerkit.messaging.backlog.oldest.age"]).DataPoints[0].Value, 1e-6)
	require.Equal(t, common, stringAttributes(asGauge[float64](t, seen["brokerkit.messaging.backlog.oldest.age"]).DataPoints[0].Attributes))
	require.Equal(t, int64(3), asSum[int64](t, seen["brokerkit.messaging.deadline.promotions"]).DataPoints[0].Value)
	require.Equal(t, common, stringAttributes(asSum[int64](t, seen["brokerkit.messaging.deadline.promotions"]).DataPoints[0].Attributes))
	laneWait := asHistogram(t, seen["brokerkit.messaging.lane.wait.duration"])
	require.InDelta(t, 0.25, laneWait.DataPoints[0].Sum, 1e-6)
	require.Equal(t, common, stringAttributes(laneWait.DataPoints[0].Attributes))
	retries := asSum[int64](t, seen["brokerkit.messaging.retries"])
	require.Equal(t, int64(1), retries.DataPoints[0].Value)
	require.Equal(t, withAttrs(map[string]string{"error.type": "brokerkit_retryable"}), stringAttributes(retries.DataPoints[0].Attributes))
	deadLetters := asSum[int64](t, seen["brokerkit.messaging.dead_letters"])
	require.Equal(t, int64(1), deadLetters.DataPoints[0].Value)
	require.Equal(t, withAttrs(map[string]string{"error.type": "brokerkit_max_attempts", "reason": "max_attempts"}), stringAttributes(deadLetters.DataPoints[0].Attributes))
}

func TestBothProvidersRecordMetricAndSpanKinds(t *testing.T) {
	for _, test := range []struct {
		name       string
		kind       brokerkit.ObserverKind
		metricName string
		spanName   string
	}{
		{name: "publish", kind: brokerkit.ObserverPublish, metricName: "messaging.client.operation.duration", spanName: "send orders.created"},
		{name: "process", kind: brokerkit.ObserverProcess, metricName: "messaging.process.duration", spanName: "process orders.created"},
		{name: "settle", kind: brokerkit.ObserverSettle, metricName: "messaging.client.operation.duration", spanName: "settle"},
	} {
		t.Run(test.name, func(t *testing.T) {
			tel := newTestTelemetry(t, true, true)
			base := time.Unix(100, 0)
			start := brokerkit.StartEvent{Kind: test.kind, At: base, Topic: "orders.created", Subscription: "orders"}
			_, token := tel.observer.Start(context.Background(), start)
			tel.observer.Finish(token, brokerkit.FinishEvent{
				Kind: test.kind, At: base.Add(time.Second), Topic: start.Topic, Subscription: start.Subscription, Outcome: brokerkit.ObserverOutcomeOK,
			})
			histogram := asHistogram(t, tel.collect(t)[test.metricName])
			require.Len(t, histogram.DataPoints, 1)
			require.Equal(t, uint64(1), histogram.DataPoints[0].Count)
			require.InDelta(t, 1.0, histogram.DataPoints[0].Sum, 1e-6)
			spans := tel.exporter.GetSpans()
			require.Len(t, spans, 1)
			require.Equal(t, test.spanName, spans[0].Name)
		})
	}
}

func TestUnknownErrorClassAndDeathReasonUseOther(t *testing.T) {
	tel := newTestTelemetry(t, true, false)
	base := time.Unix(100, 0)
	_, token := tel.observer.Start(context.Background(), brokerkit.StartEvent{Kind: brokerkit.ObserverProcess, At: base})
	tel.observer.Finish(token, brokerkit.FinishEvent{
		Kind: brokerkit.ObserverProcess, At: base.Add(time.Second), Outcome: brokerkit.ObserverOutcomeError, ErrorClass: brokerkit.ErrorClass("future_error"),
	})
	for i, reason := range []brokerkit.DeathReason{"future_reason", brokerkit.ReasonMaxAttempts, brokerkit.ReasonPanic} {
		tel.observer.Record(brokerkit.PointEvent{Kind: brokerkit.ObserverDeadLetterPublished, At: base.Add(time.Duration(i+2) * time.Second), Reason: reason})
	}
	seen := tel.collect(t)
	require.Equal(t, "_OTHER", stringAttributes(asHistogram(t, seen["messaging.process.duration"]).DataPoints[0].Attributes)["error.type"])
	got := map[string]int64{}
	for _, dp := range asSum[int64](t, seen["brokerkit.messaging.dead_letters"]).DataPoints {
		got[stringAttributes(dp.Attributes)["error.type"]] = dp.Value
	}
	require.Equal(t, map[string]int64{"_OTHER": 1, "brokerkit_max_attempts": 1, "brokerkit_panic": 1}, got)
}

func TestMetricsOnlyForeignTokenRequiresStartTime(t *testing.T) {
	tel := newTestTelemetry(t, true, false)
	base := time.Unix(100, 0)
	tel.observer.Finish(brokerkit.Token{Kind: brokerkit.ObserverProcess, Handle: 999}, brokerkit.FinishEvent{Kind: brokerkit.ObserverProcess, At: base.Add(time.Second)})
	tel.observer.Finish(brokerkit.Token{Kind: brokerkit.ObserverProcess, Start: base, Handle: 999}, brokerkit.FinishEvent{Kind: brokerkit.ObserverProcess, At: base.Add(time.Second)})
	process := asHistogram(t, tel.collect(t)["messaging.process.duration"])
	require.Len(t, process.DataPoints, 1)
	require.Equal(t, uint64(1), process.DataPoints[0].Count)
	require.InDelta(t, 1.0, process.DataPoints[0].Sum, 1e-6)
}

func TestMetricsOnlyMismatchedFinishKindIsIgnored(t *testing.T) {
	tel := newTestTelemetry(t, true, false)
	base := time.Unix(100, 0)
	_, procTok := tel.observer.Start(context.Background(), brokerkit.StartEvent{Kind: brokerkit.ObserverProcess, At: base})
	tel.observer.Finish(procTok, brokerkit.FinishEvent{Kind: brokerkit.ObserverProcess, At: base.Add(time.Second)})
	_, pubTok := tel.observer.Start(context.Background(), brokerkit.StartEvent{Kind: brokerkit.ObserverPublish, At: base})
	tel.observer.Finish(pubTok, brokerkit.FinishEvent{Kind: brokerkit.ObserverPublish, At: base.Add(time.Second), Outcome: brokerkit.ObserverOutcomeOK})

	before := tel.collect(t)
	tel.observer.Finish(brokerkit.Token{Kind: brokerkit.ObserverProcess, Start: base, Handle: 999}, brokerkit.FinishEvent{Kind: brokerkit.ObserverPublish, At: base.Add(time.Second)})
	after := tel.collect(t)
	for _, name := range []string{"messaging.process.duration", "messaging.client.operation.duration"} {
		require.Equal(t, asHistogram(t, before[name]).DataPoints[0].Count, asHistogram(t, after[name]).DataPoints[0].Count)
		require.Equal(t, asHistogram(t, before[name]).DataPoints[0].Sum, asHistogram(t, after[name]).DataPoints[0].Sum)
	}
}

func TestInternalPublishSentMetric(t *testing.T) {
	tel := newTestTelemetry(t, true, false)
	base := time.Unix(200, 0)
	tel.observer.Record(brokerkit.PointEvent{Kind: brokerkit.ObserverDriverSelected, At: base, DriverName: "inmem"})
	_, token := tel.observer.Start(context.Background(), brokerkit.StartEvent{
		Kind: brokerkit.ObserverPublish, At: base, Topic: "orders.retry",
		Priority: brokerkit.PriorityLow, Route: brokerkit.PublishRouteRetry, BatchSize: 1,
	})
	tel.observer.Finish(token, brokerkit.FinishEvent{
		Kind: brokerkit.ObserverPublish, At: base.Add(time.Second), Topic: "orders.retry",
		Priority: brokerkit.PriorityLow, PriorityKnown: true, Destination: "brokerkit.test.orders.retry.1", Outcome: brokerkit.ObserverOutcomeOK,
	})
	data := asSum[int64](t, tel.collect(t)["messaging.client.sent.messages"])
	require.Len(t, data.DataPoints, 1)
	require.Equal(t, int64(1), data.DataPoints[0].Value)
	require.Equal(t, map[string]string{
		"brokerkit.priority":         "low",
		"messaging.destination.name": "orders.retry",
		"messaging.operation.name":   "publish",
		"messaging.system":           "brokerkit.inmem",
	}, stringAttributes(data.DataPoints[0].Attributes))
}

func TestPublishBatchPartialFailureOmitsErrorTypeFromSentCount(t *testing.T) {
	tel := newTestTelemetry(t, true, false)
	base := time.Unix(200, 0)
	tel.observer.Record(brokerkit.PointEvent{Kind: brokerkit.ObserverDriverSelected, At: base, DriverName: "inmem"})
	_, token := tel.observer.Start(context.Background(), brokerkit.StartEvent{
		Kind: brokerkit.ObserverPublish, At: base, Topic: "orders.created",
		Priority: brokerkit.PriorityHigh, Route: brokerkit.PublishRoutePrimary, BatchSize: 3,
	})
	tel.observer.Finish(token, brokerkit.FinishEvent{
		Kind: brokerkit.ObserverPublish, At: base.Add(time.Second), Topic: "orders.created",
		Priority: brokerkit.PriorityHigh, PriorityKnown: true,
		Outcome: brokerkit.ObserverOutcomeError, ErrorClass: brokerkit.ErrorClassDriverTransient,
		Results: []brokerkit.ObserverMessageResult{
			{ID: "msg-1"},
			{ID: "msg-2"},
			{ErrorClass: brokerkit.ErrorClassDriverTransient},
		},
	})
	seen := tel.collect(t)
	sent := asSum[int64](t, seen["messaging.client.sent.messages"])
	require.Len(t, sent.DataPoints, 1)
	require.Equal(t, int64(2), sent.DataPoints[0].Value)
	require.NotContains(t, stringAttributes(sent.DataPoints[0].Attributes), "error.type")

	op := asHistogram(t, seen["messaging.client.operation.duration"])
	require.Len(t, op.DataPoints, 1)
	require.Equal(t, string(brokerkit.ErrorClassDriverTransient), stringAttributes(op.DataPoints[0].Attributes)["error.type"])
}

func TestRecordPriorityAttributionGuards(t *testing.T) {
	for _, tc := range []struct {
		name     string
		event    brokerkit.PointEvent
		metric   string
		want     string
		hasValue bool
	}{
		{
			name:   "delivery with empty topic omits default priority",
			event:  brokerkit.PointEvent{Kind: brokerkit.ObserverDeliveryReceived, Topic: "", Priority: brokerkit.PriorityMedium},
			metric: "messaging.client.consumed.messages",
		},
		{
			name:     "delivery with known topic keeps PriorityMedium",
			event:    brokerkit.PointEvent{Kind: brokerkit.ObserverDeliveryReceived, Topic: "orders.created", Priority: brokerkit.PriorityMedium},
			metric:   "messaging.client.consumed.messages",
			want:     "medium",
			hasValue: true,
		},
		{
			name:   "delivery with invalid priority omits attribute",
			event:  brokerkit.PointEvent{Kind: brokerkit.ObserverDeliveryReceived, Topic: "orders.created", Priority: brokerkit.Priority(99)},
			metric: "messaging.client.consumed.messages",
		},
		{
			name:   "dead letter with invalid priority omits attribute",
			event:  brokerkit.PointEvent{Kind: brokerkit.ObserverDeadLetterPublished, Topic: "orders.created", Priority: brokerkit.Priority(99)},
			metric: "brokerkit.messaging.dead_letters",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tel := newTestTelemetry(t, true, false)
			tel.observer.Record(tc.event)
			sum := asSum[int64](t, tel.collect(t)[tc.metric])
			require.Len(t, sum.DataPoints, 1)
			attrs := stringAttributes(sum.DataPoints[0].Attributes)
			if tc.hasValue {
				require.Equal(t, tc.want, attrs["brokerkit.priority"])
			} else {
				require.NotContains(t, attrs, "brokerkit.priority")
			}
		})
	}

	// Verify attrs itself enforces priority.Valid() even if priorityKnown is true.
	tel := newTestTelemetry(t, true, false)
	attrs := tel.observer.attrs(brokerkit.ObserverDeliveryReceived, "orders.created", "orders", brokerkit.Priority(99), true, "", "", nil)
	for _, kv := range attrs {
		require.NotEqual(t, "brokerkit.priority", string(kv.Key))
	}
}

func TestBrokerWaitClampsNegativeDuration(t *testing.T) {
	tel := newTestTelemetry(t, true, false)
	base := time.Unix(200, 0)
	tel.observer.Record(brokerkit.PointEvent{
		Kind: brokerkit.ObserverDeliveryReceived, At: base, Topic: "orders.created",
		Subscription: "orders", Priority: brokerkit.PriorityMedium,
		EnqueuedAt: base.Add(500 * time.Millisecond), EnqueuedAtSource: brokerkit.EnqueuedAtBroker,
	})
	wait := asHistogram(t, tel.collect(t)["brokerkit.messaging.broker.wait.duration"])
	require.Len(t, wait.DataPoints, 1)
	require.Equal(t, uint64(1), wait.DataPoints[0].Count)
	require.Zero(t, wait.DataPoints[0].Sum)
	minVal, hasMin := wait.DataPoints[0].Min.Value()
	require.True(t, hasMin)
	require.Zero(t, minVal)
	maxVal, hasMax := wait.DataPoints[0].Max.Value()
	require.True(t, hasMax)
	require.Zero(t, maxVal)
}

func TestMetricsOnRealBrokerKitSmoke(t *testing.T) {
	tel := newTestTelemetry(t, true, true)
	client := testkit.NewClient(t, brokerkit.WithObserver(tel.observer), brokerkit.WithBacklogPollInterval(-1))
	ctx, cancel := context.WithCancel(context.Background())
	var mu sync.Mutex
	attempts := 0
	retried, done := make(chan struct{}), make(chan struct{})
	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name: "orders", Topics: []string{"orders.created"}, Concurrency: 1, Prefetch: 4,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{time.Second}},
		HandlerTimeout: time.Second, UnmatchedPolicy: brokerkit.Ignore,
		Handlers: map[string]brokerkit.Handler{
			"orders.created.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				mu.Lock()
				attempts++
				attempt := attempts
				mu.Unlock()
				if attempt == 1 {
					close(retried)
					return errors.New("retry")
				}
				close(done)
				return nil
			}),
		},
	})
	require.NoError(t, err)
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = runner.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-stopped })

	client.Deliver(t, "orders.created.v1", map[string]string{"id": "smoke"})
	<-retried
	require.Eventually(t, func() bool {
		m, ok := tel.collect(t)["brokerkit.messaging.retries"]
		return ok && asSum[int64](t, m).DataPoints[0].Value >= 1
	}, 2*time.Second, 5*time.Millisecond, "retry metric was not recorded")
	client.Advance(time.Second)
	<-done
	require.NoError(t, runner.Drain(context.Background()))

	seen := tel.collect(t)
	require.Contains(t, seen, "messaging.client.consumed.messages")
	require.Contains(t, seen, "messaging.process.duration")
	require.Contains(t, seen, "brokerkit.messaging.retries")
	require.NotEmpty(t, tel.exporter.GetSpans())
	for _, dp := range asHistogram(t, seen["messaging.process.duration"]).DataPoints {
		require.NotEmpty(t, dp.Exemplars, "metrics+traces process duration must carry exemplars")
	}
}

func asSum[N int64 | float64](t *testing.T, metric metricdata.Metrics) metricdata.Sum[N] {
	t.Helper()
	value, ok := metric.Data.(metricdata.Sum[N])
	require.True(t, ok, "metric %q data = %T", metric.Name, metric.Data)
	return value
}

func asHistogram(t *testing.T, metric metricdata.Metrics) metricdata.Histogram[float64] {
	t.Helper()
	value, ok := metric.Data.(metricdata.Histogram[float64])
	require.True(t, ok, "metric %q data = %T", metric.Name, metric.Data)
	return value
}

func asGauge[N int64 | float64](t *testing.T, metric metricdata.Metrics) metricdata.Gauge[N] {
	t.Helper()
	value, ok := metric.Data.(metricdata.Gauge[N])
	require.True(t, ok, "metric %q data = %T", metric.Name, metric.Data)
	return value
}

func stringAttributes(set attribute.Set) map[string]string {
	out := make(map[string]string)
	for _, kv := range set.ToSlice() {
		out[string(kv.Key)] = kv.Value.String()
	}
	return out
}
