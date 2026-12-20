package brokerkitotel

import (
	"context"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/brokerkittest"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/drivers/inmem"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestMetricsAndSpansUseConsumerGroupPrecedence(t *testing.T) {
	tests := []struct {
		name  string
		group string
		want  string
	}{
		{name: "explicit group", group: "orders-workers", want: "orders-workers"},
		{name: "subscription fallback", want: "orders"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			reader := sdkmetric.NewManualReader()
			meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() { require.NoError(t, meterProvider.Shutdown(ctx)) })
			exporter := tracetest.NewInMemoryExporter()
			tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
			t.Cleanup(func() { require.NoError(t, tracerProvider.Shutdown(ctx)) })
			observer, err := New(WithMeterProvider(meterProvider), WithTracerProvider(tracerProvider))
			require.NoError(t, err)
			base := time.Unix(100, 0)
			for _, kind := range []brokerkit.ObserverKind{brokerkit.ObserverProcess, brokerkit.ObserverSettle} {
				_, token := observer.Start(ctx, brokerkit.StartEvent{
					Kind: kind, At: base, Topic: "orders.created",
					Subscription: "orders", ConsumerGroup: test.group,
				})
				observer.Finish(token, brokerkit.FinishEvent{
					Kind: kind, At: base.Add(time.Second), Topic: "orders.created",
					Subscription: "orders", ConsumerGroup: test.group, Outcome: brokerkit.ObserverOutcomeOK,
				})
			}
			observer.Record(brokerkit.PointEvent{
				Kind: brokerkit.ObserverDeliveryReceived, At: base, Topic: "orders.created",
				Subscription: "orders", ConsumerGroup: test.group,
			})
			var collected metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(ctx, &collected))
			seen := make(map[string]metricdata.Metrics)
			for _, scope := range collected.ScopeMetrics {
				for _, metric := range scope.Metrics {
					seen[metric.Name] = metric
				}
			}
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
			spans := exporter.GetSpans()
			require.Equal(t, test.want, spanAttributes(spanNamed(t, spans, "process orders.created", 0))["messaging.consumer.group.name"])
			require.Equal(t, test.want, spanAttributes(spanNamed(t, spans, "settle", 0))["messaging.consumer.group.name"])
		})
	}
}

func TestPublishBatchAttributesResolveIndependently(t *testing.T) {
	tests := []struct {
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
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			reader := sdkmetric.NewManualReader()
			meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() { require.NoError(t, meterProvider.Shutdown(ctx)) })
			exporter := tracetest.NewInMemoryExporter()
			tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
			t.Cleanup(func() { require.NoError(t, tracerProvider.Shutdown(ctx)) })
			observer, err := New(WithMeterProvider(meterProvider), WithTracerProvider(tracerProvider))
			require.NoError(t, err)
			client, err := brokerkit.New(ctx, brokerkit.Config{
				Env: "test", Service: "attribution",
				Broker:   brokerkit.BrokerConfig{Driver: "inmem"},
				Topology: brokerkit.TopologyConfig{AutoCreate: true},
			}, brokerkit.WithDriver(inmem.New()), brokerkit.WithPublishTopics("orders.created", "orders.updated"), brokerkit.WithObserver(observer))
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
			var collected metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(ctx, &collected))
			seen := make(map[string]metricdata.Metrics)
			for _, scope := range collected.ScopeMetrics {
				for _, metric := range scope.Metrics {
					seen[metric.Name] = metric
				}
			}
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
			send := spanNamed(t, exporter.GetSpans(), spanName, 0)
			attrs := spanAttributes(send)
			if priority, known := test.want["brokerkit.priority"]; known {
				require.Equal(t, priority, attrs["brokerkit.priority"])
			} else {
				require.NotContains(t, attrs, "brokerkit.priority")
			}
		})
	}
}

func TestMetricsUseEventTimesAndBoundedAttributes(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })

	observer, err := New(WithMeterProvider(provider))
	require.NoError(t, err)

	base := time.Unix(100, 0)
	observer.Record(brokerkit.PointEvent{
		Kind:          brokerkit.ObserverDriverSelected,
		At:            base,
		DriverName:    "inmem",
		ServerAddress: "127.0.0.1",
		ServerPort:    19092,
	})

	publishStart := brokerkit.StartEvent{
		Kind:     brokerkit.ObserverPublish,
		At:       base,
		Topic:    "orders.created",
		Priority: brokerkit.PriorityHigh,
	}
	_, publishToken := observer.Start(context.Background(), publishStart)
	observer.Finish(publishToken, brokerkit.FinishEvent{
		Kind:          brokerkit.ObserverPublish,
		At:            base.Add(2 * time.Second),
		Topic:         publishStart.Topic,
		Priority:      publishStart.Priority,
		PriorityKnown: true,
		Outcome:       brokerkit.ObserverOutcomeOK,
		Results: []brokerkit.ObserverMessageResult{
			{ID: "published-1"},
			{ID: "published-2"},
			{ErrorClass: brokerkit.ErrorClassOther},
		},
	})

	processStart := brokerkit.StartEvent{
		Kind:          brokerkit.ObserverProcess,
		At:            base.Add(3 * time.Second),
		Topic:         "orders.created",
		Subscription:  "orders",
		ConsumerGroup: "orders",
		Priority:      brokerkit.PriorityHigh,
		Attempt:       2,
	}
	_, processToken := observer.Start(context.Background(), processStart)
	observer.Finish(processToken, brokerkit.FinishEvent{
		Kind:          brokerkit.ObserverProcess,
		At:            base.Add(4 * time.Second),
		Topic:         processStart.Topic,
		Subscription:  processStart.Subscription,
		ConsumerGroup: processStart.ConsumerGroup,
		Priority:      processStart.Priority,
		PriorityKnown: true,
		Attempt:       2,
		Outcome:       brokerkit.ObserverOutcomeError,
		ErrorClass:    brokerkit.ErrorClassRetryable,
		Terminal:      false,
	})

	settleStart := brokerkit.StartEvent{
		Kind:          brokerkit.ObserverSettle,
		At:            base.Add(5 * time.Second),
		Topic:         "orders.created",
		Subscription:  "orders",
		ConsumerGroup: "orders",
		Priority:      brokerkit.PriorityHigh,
	}
	_, settleToken := observer.Start(context.Background(), settleStart)
	observer.Finish(settleToken, brokerkit.FinishEvent{
		Kind:          brokerkit.ObserverSettle,
		At:            base.Add(6 * time.Second),
		Topic:         settleStart.Topic,
		Subscription:  settleStart.Subscription,
		ConsumerGroup: settleStart.ConsumerGroup,
		Priority:      settleStart.Priority,
		PriorityKnown: true,
		Outcome:       brokerkit.ObserverOutcomeOK,
	})

	observer.Record(brokerkit.PointEvent{
		Kind:             brokerkit.ObserverDeliveryReceived,
		At:               base.Add(8 * time.Second),
		Topic:            "orders.created",
		Subscription:     "orders",
		ConsumerGroup:    "orders",
		Priority:         brokerkit.PriorityHigh,
		EnqueuedAt:       base.Add(7 * time.Second),
		EnqueuedAtSource: brokerkit.EnqueuedAtBroker,
	})
	observer.Record(brokerkit.PointEvent{
		Kind:             brokerkit.ObserverDeliveryReceived,
		At:               base.Add(8 * time.Second),
		Topic:            "orders.created",
		Subscription:     "orders",
		ConsumerGroup:    "orders",
		Priority:         brokerkit.PriorityHigh,
		EnqueuedAt:       base.Add(7 * time.Second),
		EnqueuedAtSource: brokerkit.EnqueuedAtProducer,
	})
	observer.Record(brokerkit.PointEvent{
		Kind:             brokerkit.ObserverBacklogSampled,
		At:               base.Add(9 * time.Second),
		Topic:            "orders.created",
		Subscription:     "orders",
		Priority:         brokerkit.PriorityHigh,
		Backlog:          7,
		HeadAge:          1500 * time.Millisecond,
		HeadAgeKnown:     true,
		EnqueuedAtSource: brokerkit.EnqueuedAtBroker,
	})
	observer.Record(brokerkit.PointEvent{
		Kind:         brokerkit.ObserverDeadlinePromoted,
		At:           base.Add(10 * time.Second),
		Topic:        "orders.created",
		Subscription: "orders",
		Priority:     brokerkit.PriorityHigh,
		LaneWait:     250 * time.Millisecond,
		Suppressed:   2,
	})
	observer.Record(brokerkit.PointEvent{
		Kind:         brokerkit.ObserverRetryScheduled,
		At:           base.Add(11 * time.Second),
		Topic:        "orders.created",
		Subscription: "orders",
		Priority:     brokerkit.PriorityHigh,
		ErrorClass:   brokerkit.ErrorClassRetryable,
	})
	observer.Record(brokerkit.PointEvent{
		Kind:         brokerkit.ObserverDeadLetterPublished,
		At:           base.Add(12 * time.Second),
		Topic:        "orders.created",
		Subscription: "orders",
		Priority:     brokerkit.PriorityHigh,
		ErrorClass:   brokerkit.ErrorClassMaxAttempts,
		Reason:       brokerkit.ReasonMaxAttempts,
	})

	var metrics metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &metrics))

	expected := map[string]struct {
		unit string
		kind string
	}{
		"messaging.client.sent.messages":           {unit: "{message}", kind: "sum"},
		"messaging.client.consumed.messages":       {unit: "{message}", kind: "sum"},
		"messaging.client.operation.duration":      {unit: "s", kind: "histogram"},
		"messaging.process.duration":               {unit: "s", kind: "histogram"},
		"brokerkit.messaging.broker.wait.duration": {unit: "s", kind: "histogram"},
		"brokerkit.messaging.backlog.messages":     {unit: "", kind: "gauge"},
		"brokerkit.messaging.backlog.oldest.age":   {unit: "s", kind: "gauge"},
		"brokerkit.messaging.deadline.promotions":  {unit: "", kind: "sum"},
		"brokerkit.messaging.lane.wait.duration":   {unit: "s", kind: "histogram"},
		"brokerkit.messaging.retries":              {unit: "", kind: "sum"},
		"brokerkit.messaging.dead_letters":         {unit: "", kind: "sum"},
	}
	seen := make(map[string]metricdata.Metrics)
	for _, scope := range metrics.ScopeMetrics {
		for _, metric := range scope.Metrics {
			seen[metric.Name] = metric
		}
	}
	require.Len(t, seen, len(expected))
	for name, want := range expected {
		metric, ok := seen[name]
		require.True(t, ok, "missing metric %q", name)
		require.Equal(t, want.unit, metric.Unit, name)
		switch want.kind {
		case "sum":
			_, ok = metric.Data.(metricdata.Sum[int64])
		case "gauge":
			if name == "brokerkit.messaging.backlog.oldest.age" {
				_, ok = metric.Data.(metricdata.Gauge[float64])
			} else {
				_, ok = metric.Data.(metricdata.Gauge[int64])
			}
		case "histogram":
			_, ok = metric.Data.(metricdata.Histogram[float64])
		}
		require.True(t, ok, "%s has unexpected aggregation %T", name, metric.Data)
	}

	sent := asSum[int64](t, seen["messaging.client.sent.messages"])
	require.Len(t, sent.DataPoints, 1)
	require.Equal(t, int64(2), sent.DataPoints[0].Value)
	require.Equal(t, map[string]string{
		"brokerkit.priority":         "high",
		"messaging.destination.name": "orders.created",
		"messaging.operation.name":   "publish",
		"messaging.system":           "brokerkit.inmem",
		"server.address":             "127.0.0.1",
		"server.port":                "19092",
	}, stringAttributes(sent.DataPoints[0].Attributes))

	consumed := asSum[int64](t, seen["messaging.client.consumed.messages"])
	require.Len(t, consumed.DataPoints, 1)
	require.Equal(t, int64(2), consumed.DataPoints[0].Value)
	require.Equal(t, map[string]string{
		"brokerkit.priority":            "high",
		"messaging.consumer.group.name": "orders",
		"messaging.destination.name":    "orders.created",
		"messaging.operation.name":      "receive",
		"messaging.system":              "brokerkit.inmem",
		"server.address":                "127.0.0.1",
		"server.port":                   "19092",
	}, stringAttributes(consumed.DataPoints[0].Attributes))

	wait := asHistogram(t, seen["brokerkit.messaging.broker.wait.duration"])
	require.Len(t, wait.DataPoints, 1)
	require.Equal(t, uint64(1), wait.DataPoints[0].Count)
	require.InDelta(t, 1.0, wait.DataPoints[0].Sum, 0.000001)
	require.Equal(t, map[string]string{
		"brokerkit.priority":            "high",
		"messaging.consumer.group.name": "orders",
		"messaging.destination.name":    "orders.created",
		"messaging.system":              "brokerkit.inmem",
		"server.address":                "127.0.0.1",
		"server.port":                   "19092",
	}, stringAttributes(wait.DataPoints[0].Attributes))

	process := asHistogram(t, seen["messaging.process.duration"])
	require.Len(t, process.DataPoints, 1)
	require.Equal(t, uint64(1), process.DataPoints[0].Count)
	require.InDelta(t, 1.0, process.DataPoints[0].Sum, 0.000001)
	require.Equal(t, map[string]string{
		"error.type":                    "brokerkit_retryable",
		"brokerkit.priority":            "high",
		"messaging.consumer.group.name": "orders",
		"messaging.destination.name":    "orders.created",
		"messaging.operation.name":      "process",
		"messaging.system":              "brokerkit.inmem",
		"server.address":                "127.0.0.1",
		"server.port":                   "19092",
	}, stringAttributes(process.DataPoints[0].Attributes))
	operation := asHistogram(t, seen["messaging.client.operation.duration"])
	require.Len(t, operation.DataPoints, 2)
	for _, dataPoint := range operation.DataPoints {
		attrs := stringAttributes(dataPoint.Attributes)
		switch attrs["messaging.operation.name"] {
		case "publish":
			require.Equal(t, uint64(1), dataPoint.Count)
			require.InDelta(t, 2.0, dataPoint.Sum, 0.000001)
			require.Equal(t, map[string]string{
				"brokerkit.priority":         "high",
				"messaging.destination.name": "orders.created",
				"messaging.operation.name":   "publish",
				"messaging.system":           "brokerkit.inmem",
				"server.address":             "127.0.0.1",
				"server.port":                "19092",
			}, attrs)
		case "settle":
			require.Equal(t, uint64(1), dataPoint.Count)
			require.InDelta(t, 1.0, dataPoint.Sum, 0.000001)
			require.Equal(t, map[string]string{
				"brokerkit.priority":            "high",
				"messaging.consumer.group.name": "orders",
				"messaging.destination.name":    "orders.created",
				"messaging.operation.name":      "settle",
				"messaging.system":              "brokerkit.inmem",
				"server.address":                "127.0.0.1",
				"server.port":                   "19092",
			}, attrs)
		default:
			t.Fatalf("unexpected operation name %q", attrs["messaging.operation.name"])
		}
	}

	commonPointAttrs := map[string]string{
		"brokerkit.priority":            "high",
		"messaging.consumer.group.name": "orders",
		"messaging.destination.name":    "orders.created",
		"messaging.system":              "brokerkit.inmem",
		"server.address":                "127.0.0.1",
		"server.port":                   "19092",
	}
	backlog := asGauge[int64](t, seen["brokerkit.messaging.backlog.messages"])
	require.Len(t, backlog.DataPoints, 1)
	require.Equal(t, int64(7), backlog.DataPoints[0].Value)
	require.Equal(t, commonPointAttrs, stringAttributes(backlog.DataPoints[0].Attributes))
	oldest := asGauge[float64](t, seen["brokerkit.messaging.backlog.oldest.age"])
	require.Len(t, oldest.DataPoints, 1)
	require.InDelta(t, 1.5, oldest.DataPoints[0].Value, 0.000001)
	require.Equal(t, commonPointAttrs, stringAttributes(oldest.DataPoints[0].Attributes))
	promotions := asSum[int64](t, seen["brokerkit.messaging.deadline.promotions"])
	require.Equal(t, int64(3), promotions.DataPoints[0].Value)
	require.Equal(t, commonPointAttrs, stringAttributes(promotions.DataPoints[0].Attributes))
	laneWait := asHistogram(t, seen["brokerkit.messaging.lane.wait.duration"])
	require.Len(t, laneWait.DataPoints, 1)
	require.Equal(t, uint64(1), laneWait.DataPoints[0].Count)
	require.InDelta(t, 0.25, laneWait.DataPoints[0].Sum, 0.000001)
	require.Equal(t, commonPointAttrs, stringAttributes(laneWait.DataPoints[0].Attributes))
	retries := asSum[int64](t, seen["brokerkit.messaging.retries"])
	require.Equal(t, int64(1), retries.DataPoints[0].Value)
	retryAttrs := make(map[string]string, len(commonPointAttrs)+1)
	maps.Copy(retryAttrs, commonPointAttrs)
	retryAttrs["error.type"] = "brokerkit_retryable"
	require.Equal(t, retryAttrs, stringAttributes(retries.DataPoints[0].Attributes))
	deadLetters := asSum[int64](t, seen["brokerkit.messaging.dead_letters"])
	require.Equal(t, int64(1), deadLetters.DataPoints[0].Value)
	require.Equal(t, map[string]string{
		"error.type":                    "brokerkit_max_attempts",
		"brokerkit.priority":            "high",
		"messaging.consumer.group.name": "orders",
		"messaging.destination.name":    "orders.created",
		"messaging.system":              "brokerkit.inmem",
		"reason":                        "max_attempts",
		"server.address":                "127.0.0.1",
		"server.port":                   "19092",
	}, stringAttributes(deadLetters.DataPoints[0].Attributes))
}

func TestBothProvidersRecordMetricAndSpanKinds(t *testing.T) {
	tests := []struct {
		name       string
		kind       brokerkit.ObserverKind
		metricName string
		spanName   string
	}{
		{
			name:       "publish",
			kind:       brokerkit.ObserverPublish,
			metricName: "messaging.client.operation.duration",
			spanName:   "send orders.created",
		},
		{
			name:       "process",
			kind:       brokerkit.ObserverProcess,
			metricName: "messaging.process.duration",
			spanName:   "process orders.created",
		},
		{
			name:       "settle",
			kind:       brokerkit.ObserverSettle,
			metricName: "messaging.client.operation.duration",
			spanName:   "settle",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() { require.NoError(t, meterProvider.Shutdown(context.Background())) })

			exporter := tracetest.NewInMemoryExporter()
			tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
			t.Cleanup(func() { require.NoError(t, tracerProvider.Shutdown(context.Background())) })

			observer, err := New(
				WithMeterProvider(meterProvider),
				WithTracerProvider(tracerProvider),
			)
			require.NoError(t, err)

			base := time.Unix(100, 0)
			start := brokerkit.StartEvent{
				Kind:         test.kind,
				At:           base,
				Topic:        "orders.created",
				Subscription: "orders",
			}
			_, token := observer.Start(context.Background(), start)
			observer.Finish(token, brokerkit.FinishEvent{
				Kind:         test.kind,
				At:           base.Add(time.Second),
				Topic:        start.Topic,
				Subscription: start.Subscription,
				Outcome:      brokerkit.ObserverOutcomeOK,
			})

			var collected metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(context.Background(), &collected))
			seen := make(map[string]metricdata.Metrics)
			for _, scope := range collected.ScopeMetrics {
				for _, metric := range scope.Metrics {
					seen[metric.Name] = metric
				}
			}
			histogram := asHistogram(t, seen[test.metricName])
			require.Len(t, histogram.DataPoints, 1)
			require.Equal(t, uint64(1), histogram.DataPoints[0].Count)
			require.InDelta(t, 1.0, histogram.DataPoints[0].Sum, 0.000001)

			spans := exporter.GetSpans()
			require.Len(t, spans, 1)
			require.Equal(t, test.spanName, spans[0].Name)
		})
	}
}

func TestUnknownErrorClassAndDeathReasonUseOther(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })

	observer, err := New(WithMeterProvider(provider))
	require.NoError(t, err)
	base := time.Unix(100, 0)
	_, token := observer.Start(context.Background(), brokerkit.StartEvent{
		Kind: brokerkit.ObserverProcess,
		At:   base,
	})
	observer.Finish(token, brokerkit.FinishEvent{
		Kind:       brokerkit.ObserverProcess,
		At:         base.Add(time.Second),
		Outcome:    brokerkit.ObserverOutcomeError,
		ErrorClass: brokerkit.ErrorClass("future_error"),
	})
	observer.Record(brokerkit.PointEvent{
		Kind:       brokerkit.ObserverDeadLetterPublished,
		At:         base.Add(2 * time.Second),
		ErrorClass: "",
		Reason:     brokerkit.DeathReason("future_reason"),
	})

	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &collected))
	seen := make(map[string]metricdata.Metrics)
	for _, scope := range collected.ScopeMetrics {
		for _, metric := range scope.Metrics {
			seen[metric.Name] = metric
		}
	}
	process := asHistogram(t, seen["messaging.process.duration"])
	require.Len(t, process.DataPoints, 1)
	require.Equal(t, "_OTHER", stringAttributes(process.DataPoints[0].Attributes)["error.type"])
	deadLetters := asSum[int64](t, seen["brokerkit.messaging.dead_letters"])
	require.Len(t, deadLetters.DataPoints, 1)
	require.Equal(t, "_OTHER", stringAttributes(deadLetters.DataPoints[0].Attributes)["error.type"])
}

func TestMetricsOnlyForeignTokenRequiresStartTime(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })

	observer, err := New(WithMeterProvider(provider))
	require.NoError(t, err)

	base := time.Unix(100, 0)
	observer.Finish(
		brokerkit.Token{Kind: brokerkit.ObserverProcess, Handle: 999},
		brokerkit.FinishEvent{Kind: brokerkit.ObserverProcess, At: base.Add(time.Second)},
	)
	observer.Finish(
		brokerkit.Token{Kind: brokerkit.ObserverProcess, Start: base, Handle: 999},
		brokerkit.FinishEvent{Kind: brokerkit.ObserverProcess, At: base.Add(time.Second)},
	)

	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &collected))
	seen := make(map[string]metricdata.Metrics)
	for _, scope := range collected.ScopeMetrics {
		for _, metric := range scope.Metrics {
			seen[metric.Name] = metric
		}
	}
	process := asHistogram(t, seen["messaging.process.duration"])
	require.Len(t, process.DataPoints, 1)
	require.Equal(t, uint64(1), process.DataPoints[0].Count)
	require.InDelta(t, 1.0, process.DataPoints[0].Sum, 0.000001)
}

func TestMetricsOnlyMismatchedFinishKindIsIgnored(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })

	observer, err := New(WithMeterProvider(provider))
	require.NoError(t, err)

	base := time.Unix(100, 0)
	_, processToken := observer.Start(context.Background(), brokerkit.StartEvent{
		Kind: brokerkit.ObserverProcess,
		At:   base,
	})
	observer.Finish(processToken, brokerkit.FinishEvent{
		Kind: brokerkit.ObserverProcess,
		At:   base.Add(time.Second),
	})
	_, publishToken := observer.Start(context.Background(), brokerkit.StartEvent{
		Kind: brokerkit.ObserverPublish,
		At:   base,
	})
	observer.Finish(publishToken, brokerkit.FinishEvent{
		Kind:    brokerkit.ObserverPublish,
		At:      base.Add(time.Second),
		Outcome: brokerkit.ObserverOutcomeOK,
	})

	collect := func() map[string]metricdata.Metrics {
		var collected metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &collected))
		seen := make(map[string]metricdata.Metrics)
		for _, scope := range collected.ScopeMetrics {
			for _, metric := range scope.Metrics {
				seen[metric.Name] = metric
			}
		}
		return seen
	}

	before := collect()
	beforeProcess := asHistogram(t, before["messaging.process.duration"])
	beforeOperation := asHistogram(t, before["messaging.client.operation.duration"])
	require.Len(t, beforeProcess.DataPoints, 1)
	require.Len(t, beforeOperation.DataPoints, 1)

	observer.Finish(
		brokerkit.Token{Kind: brokerkit.ObserverProcess, Start: base, Handle: 999},
		brokerkit.FinishEvent{Kind: brokerkit.ObserverPublish, At: base.Add(time.Second)},
	)

	after := collect()
	afterProcess := asHistogram(t, after["messaging.process.duration"])
	afterOperation := asHistogram(t, after["messaging.client.operation.duration"])
	require.Equal(t, beforeProcess.DataPoints[0].Count, afterProcess.DataPoints[0].Count)
	require.Equal(t, beforeProcess.DataPoints[0].Sum, afterProcess.DataPoints[0].Sum)
	require.Equal(t, beforeOperation.DataPoints[0].Count, afterOperation.DataPoints[0].Count)
	require.Equal(t, beforeOperation.DataPoints[0].Sum, afterOperation.DataPoints[0].Sum)
}

func TestInternalPublishSentMetric(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })

	observer, err := New(WithMeterProvider(provider))
	require.NoError(t, err)
	base := time.Unix(200, 0)
	observer.Record(brokerkit.PointEvent{
		Kind:       brokerkit.ObserverDriverSelected,
		At:         base,
		DriverName: "inmem",
	})
	_, token := observer.Start(context.Background(), brokerkit.StartEvent{
		Kind:      brokerkit.ObserverPublish,
		At:        base,
		Topic:     "orders.retry",
		Priority:  brokerkit.PriorityLow,
		Route:     brokerkit.PublishRouteRetry,
		BatchSize: 1,
	})
	observer.Finish(token, brokerkit.FinishEvent{
		Kind:          brokerkit.ObserverPublish,
		At:            base.Add(time.Second),
		Topic:         "orders.retry",
		Priority:      brokerkit.PriorityLow,
		PriorityKnown: true,
		Destination:   "brokerkit.test.orders.retry.1",
		Outcome:       brokerkit.ObserverOutcomeOK,
	})

	var metrics metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &metrics))
	var sent metricdata.Metrics
	for _, scope := range metrics.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name == "messaging.client.sent.messages" {
				sent = metric
			}
		}
	}
	require.Equal(t, "messaging.client.sent.messages", sent.Name)
	data := asSum[int64](t, sent)
	require.Len(t, data.DataPoints, 1)
	require.Equal(t, int64(1), data.DataPoints[0].Value)
	require.Equal(t, map[string]string{
		"brokerkit.priority":         "low",
		"messaging.destination.name": "orders.retry",
		"messaging.operation.name":   "publish",
		"messaging.system":           "brokerkit.inmem",
	}, stringAttributes(data.DataPoints[0].Attributes))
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

func TestMetricsOnRealBrokerKitScenarios(t *testing.T) {
	t.Parallel()

	scenarios := []struct {
		name string
		run  func(*testing.T, *brokerkittest.Client, *brokerkittest.Recorder)
	}{
		{name: "success", run: runRealSuccess},
		{name: "retry", run: runRealRetry},
		{name: "dead letter", run: runRealDeadLetter},
		{name: "panic", run: runRealPanic},
		{name: "drain", run: runRealDrain},
	}
	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()
			reader := sdkmetric.NewManualReader()
			provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })

			observer, err := New(WithMeterProvider(provider))
			require.NoError(t, err)
			recorder := brokerkittest.NewRecorder()
			client := brokerkittest.NewClient(t, brokerkit.WithObserver(&realObserver{
				metrics:  observer,
				recorder: recorder,
				tokens:   make(map[uint64]realTokens),
			}), brokerkit.WithBacklogPollInterval(-1))
			scenario.run(t, client, recorder)

			var collected metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(context.Background(), &collected))
			names := make(map[string]bool)
			for _, scope := range collected.ScopeMetrics {
				for _, metric := range scope.Metrics {
					names[metric.Name] = true
				}
			}
			require.True(t, names["messaging.client.consumed.messages"])
			require.True(t, names["messaging.process.duration"])
		})
	}
}

type realRunner struct {
	runner *brokerkit.Runner
}

type realTokens struct {
	metrics  brokerkit.Token
	recorder brokerkit.Token
}

type realObserver struct {
	metrics  brokerkit.Observer
	recorder *brokerkittest.Recorder

	mu     sync.Mutex
	next   uint64
	tokens map[uint64]realTokens
}

func (o *realObserver) Start(ctx context.Context, event brokerkit.StartEvent) (context.Context, brokerkit.Token) {
	ctx, metricsToken := o.metrics.Start(ctx, event)
	ctx, recorderToken := o.recorder.Start(ctx, event)
	o.mu.Lock()
	o.next++
	handle := o.next
	o.tokens[handle] = realTokens{metrics: metricsToken, recorder: recorderToken}
	o.mu.Unlock()
	return ctx, brokerkit.Token{Kind: event.Kind, Start: event.At, Handle: handle}
}

func (o *realObserver) Finish(token brokerkit.Token, event brokerkit.FinishEvent) {
	o.mu.Lock()
	tokens, ok := o.tokens[token.Handle]
	if ok {
		delete(o.tokens, token.Handle)
	}
	o.mu.Unlock()
	if !ok {
		return
	}
	o.metrics.Finish(tokens.metrics, event)
	o.recorder.Finish(tokens.recorder, event)
}

func (o *realObserver) Record(event brokerkit.PointEvent) {
	o.metrics.Record(event)
	o.recorder.Record(event)
}

func realSubscription(handler brokerkit.HandlerFunc, maxAttempts int) brokerkit.Subscription {
	return brokerkit.Subscription{
		Name:            "orders",
		Topics:          []string{"orders.created"},
		Concurrency:     1,
		Prefetch:        4,
		Priorities:      []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:           brokerkit.RetryConfig{MaxAttempts: maxAttempts, Tiers: []time.Duration{time.Second}},
		HandlerTimeout:  time.Second,
		UnmatchedPolicy: brokerkit.Ignore,
		Handlers:        map[string]brokerkit.Handler{"orders.created.v1": handler},
	}
}

func startRealRunner(t *testing.T, client *brokerkittest.Client, subscription brokerkit.Subscription) realRunner {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	runner, err := client.Subscribe(ctx, subscription)
	require.NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = runner.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return realRunner{runner: runner}
}

func waitRealCounts(t *testing.T, recorder *brokerkittest.Recorder, want map[brokerkit.ObserverKind]int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := recorder.Wait(ctx, func(calls []brokerkittest.ObserverCall) bool {
		got := make(map[brokerkit.ObserverKind]int)
		for _, call := range calls {
			got[call.Kind]++
		}
		for kind, count := range want {
			if got[kind] < count {
				return false
			}
		}
		return true
	})
	require.NoError(t, err)
}

func runRealSuccess(t *testing.T, client *brokerkittest.Client, recorder *brokerkittest.Recorder) {
	t.Helper()
	handled := make(chan struct{})
	startRealRunner(t, client, realSubscription(func(context.Context, *brokerkit.Event) error {
		close(handled)
		return nil
	}, 1))
	client.Deliver(t, "orders.created.v1", map[string]string{"id": "success"})
	<-handled
	waitRealCounts(t, recorder, map[brokerkit.ObserverKind]int{
		brokerkit.ObserverDriverSelected:   1,
		brokerkit.ObserverPublish:          2,
		brokerkit.ObserverMessageBuilt:     2,
		brokerkit.ObserverDeliveryReceived: 1,
		brokerkit.ObserverProcess:          1,
		brokerkit.ObserverSettle:           1,
	})
}

func runRealRetry(t *testing.T, client *brokerkittest.Client, recorder *brokerkittest.Recorder) {
	t.Helper()
	first, second := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	attempts := 0
	startRealRunner(t, client, realSubscription(func(context.Context, *brokerkit.Event) error {
		mu.Lock()
		attempts++
		attempt := attempts
		mu.Unlock()
		if attempt == 1 {
			close(first)
			return errors.New("retry")
		}
		close(second)
		return nil
	}, 2))
	client.Deliver(t, "orders.created.v1", map[string]string{"id": "retry"})
	<-first
	waitRealCounts(t, recorder, map[brokerkit.ObserverKind]int{
		brokerkit.ObserverRetryScheduled: 1,
		brokerkit.ObserverSettle:         2,
	})
	client.Advance(time.Second)
	<-second
	waitRealCounts(t, recorder, map[brokerkit.ObserverKind]int{
		brokerkit.ObserverProcess: 2,
	})
}

func runRealDeadLetter(t *testing.T, client *brokerkittest.Client, recorder *brokerkittest.Recorder) {
	t.Helper()
	handled := make(chan struct{})
	startRealRunner(t, client, realSubscription(func(context.Context, *brokerkit.Event) error {
		close(handled)
		return errors.New("dead letter")
	}, 1))
	client.Deliver(t, "orders.created.v1", map[string]string{"id": "dead-letter"})
	<-handled
	waitRealCounts(t, recorder, map[brokerkit.ObserverKind]int{
		brokerkit.ObserverDeadLetterPublished: 1,
		brokerkit.ObserverSettle:              1,
	})
}

func runRealPanic(t *testing.T, client *brokerkittest.Client, recorder *brokerkittest.Recorder) {
	t.Helper()
	handled := make(chan struct{})
	startRealRunner(t, client, realSubscription(func(context.Context, *brokerkit.Event) error {
		defer close(handled)
		panic("handler panic")
	}, 1))
	client.Deliver(t, "orders.created.v1", map[string]string{"id": "panic"})
	<-handled
	waitRealCounts(t, recorder, map[brokerkit.ObserverKind]int{
		brokerkit.ObserverDeadLetterPublished: 1,
		brokerkit.ObserverSettle:              1,
	})
}

func runRealDrain(t *testing.T, client *brokerkittest.Client, recorder *brokerkittest.Recorder) {
	t.Helper()
	started, release := make(chan struct{}), make(chan struct{})
	run := startRealRunner(t, client, realSubscription(func(context.Context, *brokerkit.Event) error {
		close(started)
		<-release
		return nil
	}, 1))
	client.Deliver(t, "orders.created.v1", map[string]string{"id": "drain"})
	<-started
	drained := make(chan error, 1)
	go func() { drained <- run.runner.Drain(context.Background()) }()
	waitRealCounts(t, recorder, map[brokerkit.ObserverKind]int{
		brokerkit.ObserverDrain: 1,
	})
	close(release)
	require.NoError(t, <-drained)
	waitRealCounts(t, recorder, map[brokerkit.ObserverKind]int{
		brokerkit.ObserverProcess: 1,
		brokerkit.ObserverSettle:  1,
	})
}

// ownershipTelemetry is one application's shared OpenTelemetry providers,
// readable synchronously so a test can assert what each Client exported.
type ownershipTelemetry struct {
	reader         *sdkmetric.ManualReader
	exporter       *tracetest.InMemoryExporter
	meterProvider  *sdkmetric.MeterProvider
	tracerProvider *sdktrace.TracerProvider
}

// newOwnershipTelemetry registers provider shutdown first, so the Clients a
// test registers afterwards close before the providers they report through.
func newOwnershipTelemetry(t *testing.T) ownershipTelemetry {
	t.Helper()
	ctx := context.Background()
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, meterProvider.Shutdown(ctx)) })
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() { require.NoError(t, tracerProvider.Shutdown(ctx)) })
	return ownershipTelemetry{reader: reader, exporter: exporter, meterProvider: meterProvider, tracerProvider: tracerProvider}
}

func (o ownershipTelemetry) observer(t *testing.T) *Observer {
	t.Helper()
	observer, err := New(WithMeterProvider(o.meterProvider), WithTracerProvider(o.tracerProvider))
	require.NoError(t, err)
	return observer
}

// sentByEndpoint returns the sent-message count per server.address and
// server.port, failing on any series that is not the inmem system.
func (o ownershipTelemetry) sentByEndpoint(t *testing.T) map[string]int64 {
	t.Helper()
	var collected metricdata.ResourceMetrics
	require.NoError(t, o.reader.Collect(context.Background(), &collected))
	out := make(map[string]int64)
	for _, scope := range collected.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name != "messaging.client.sent.messages" {
				continue
			}
			for _, point := range asSum[int64](t, metric).DataPoints {
				attrs := stringAttributes(point.Attributes)
				require.Equal(t, "brokerkit.inmem", attrs["messaging.system"])
				out[attrs["server.address"]+":"+attrs["server.port"]] += point.Value
			}
		}
	}
	return out
}

// sendSpanEndpoints returns the server.address and server.port of every
// exported primary send span, in the order the spans ended.
func (o ownershipTelemetry) sendSpanEndpoints() []string {
	var out []string
	for _, span := range o.exporter.GetSpans() {
		if span.Name != "send orders.created" {
			continue
		}
		attrs := spanAttributes(span)
		out = append(out, attrs["server.address"]+":"+attrs["server.port"])
	}
	return out
}

const (
	ownershipEndpointA = "amqp://a.example:5672"
	ownershipEndpointB = "amqp://b.example:5672"
	ownershipLabelA    = "a.example:5672"
	ownershipLabelB    = "b.example:5672"
	ownershipRemedy    = "create one brokerkitotel.New per Client and share the OpenTelemetry providers"
)

func ownershipConfig(endpoint string) brokerkit.Config {
	return brokerkit.Config{
		Env: "test", Service: "ownership",
		Broker:   brokerkit.BrokerConfig{Driver: "inmem", Endpoints: []string{endpoint}},
		Topology: brokerkit.TopologyConfig{AutoCreate: true},
	}
}

// newOwnershipClient returns the New result unchanged so a test can assert a
// refusal, and registers Close for any Client that New did return.
func newOwnershipClient(t *testing.T, observer brokerkit.Observer, endpoint string, d driver.Driver) (*brokerkit.Client, error) {
	t.Helper()
	client, err := brokerkit.New(context.Background(), ownershipConfig(endpoint),
		brokerkit.WithDriver(d), brokerkit.WithObserver(observer),
		brokerkit.WithPublishTopics("orders.created"), brokerkit.WithBacklogPollInterval(-1))
	if client != nil {
		t.Cleanup(func() { require.NoError(t, client.Close(context.Background())) })
	}
	return client, err
}

func publishOwnershipMessage(t *testing.T, client *brokerkit.Client) {
	t.Helper()
	_, err := client.Publisher().Publish(context.Background(), "orders.created.v1", "payload", brokerkit.WithTopic("orders.created"))
	require.NoError(t, err)
}

func requireOwnershipRefusal(t *testing.T, client *brokerkit.Client, err error) {
	t.Helper()
	require.ErrorContains(t, err, "brokerkitotel: observer is already attached to a Client")
	require.ErrorContains(t, err, ownershipRemedy)
	require.Nil(t, client)
}

func TestSharedObserverRejectsSecondClientWithoutRelabeling(t *testing.T) {
	for _, test := range []struct {
		name      string
		endpointB string
	}{
		{name: "different endpoint", endpointB: ownershipEndpointB},
		{name: "same endpoint", endpointB: ownershipEndpointA},
	} {
		t.Run(test.name, func(t *testing.T) {
			telemetry := newOwnershipTelemetry(t)
			observer := telemetry.observer(t)
			clientA, err := newOwnershipClient(t, observer, ownershipEndpointA, inmem.New())
			require.NoError(t, err)
			publishOwnershipMessage(t, clientA)

			clientB, err := newOwnershipClient(t, observer, test.endpointB, inmem.New())
			requireOwnershipRefusal(t, clientB, err)

			publishOwnershipMessage(t, clientA)
			require.Equal(t, map[string]int64{ownershipLabelA: 2}, telemetry.sentByEndpoint(t))
			require.Equal(t, []string{ownershipLabelA, ownershipLabelA}, telemetry.sendSpanEndpoints())
		})
	}
}

func TestSeparateObserversKeepClientEndpointLabels(t *testing.T) {
	telemetry := newOwnershipTelemetry(t)
	observerA := telemetry.observer(t)
	observerB := telemetry.observer(t)
	clientA, err := newOwnershipClient(t, observerA, ownershipEndpointA, inmem.New())
	require.NoError(t, err)
	clientB, err := newOwnershipClient(t, observerB, ownershipEndpointB, inmem.New())
	require.NoError(t, err, "a second Observer on the same providers must attach to its own Client")

	publishOwnershipMessage(t, clientA)
	publishOwnershipMessage(t, clientB)
	publishOwnershipMessage(t, clientA)
	require.Equal(t, map[string]int64{ownershipLabelA: 2, ownershipLabelB: 1}, telemetry.sentByEndpoint(t))
	require.Equal(t, []string{ownershipLabelA, ownershipLabelB, ownershipLabelA}, telemetry.sendSpanEndpoints())

	// Binding belongs to each Observer, not to the providers it shares: both
	// stay owned by their own Client.
	for _, observer := range []*Observer{observerA, observerB} {
		clientC, err := newOwnershipClient(t, observer, ownershipEndpointB, inmem.New())
		requireOwnershipRefusal(t, clientC, err)
	}
}

// failOpenDriver is the inmem driver whose Open fails, so New fails after it
// has bound the observer.
type failOpenDriver struct {
	inmem.Driver
	err error
}

func (d failOpenDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	return nil, d.err
}

func TestFailedNewReleasesObserverBinding(t *testing.T) {
	telemetry := newOwnershipTelemetry(t)
	observer := telemetry.observer(t)
	errOpen := errors.New("open refused")
	failed, err := newOwnershipClient(t, observer, ownershipEndpointA, failOpenDriver{Driver: inmem.New(), err: errOpen})
	require.ErrorIs(t, err, errOpen)
	require.Nil(t, failed)

	client, err := newOwnershipClient(t, observer, ownershipEndpointB, inmem.New())
	require.NoError(t, err, "a failed New must not keep the observer bound")
	publishOwnershipMessage(t, client)
	require.Equal(t, map[string]int64{ownershipLabelB: 1}, telemetry.sentByEndpoint(t))
	require.Equal(t, []string{ownershipLabelB}, telemetry.sendSpanEndpoints())

	// The working Client holds a real binding, so the release above was a
	// rollback and not the absence of any binding.
	other, err := newOwnershipClient(t, observer, ownershipEndpointA, inmem.New())
	requireOwnershipRefusal(t, other, err)
}

func TestClosedClientObserverCanBeReused(t *testing.T) {
	ctx := context.Background()
	telemetry := newOwnershipTelemetry(t)
	observer := telemetry.observer(t)
	clientA, err := newOwnershipClient(t, observer, ownershipEndpointA, inmem.New())
	require.NoError(t, err)
	publishOwnershipMessage(t, clientA)
	require.NoError(t, clientA.Close(ctx))

	clientB, err := newOwnershipClient(t, observer, ownershipEndpointB, inmem.New())
	require.NoError(t, err, "a closed Client must release its observer")
	publishOwnershipMessage(t, clientB)

	// A's repeated Close is a no-op and cannot release B's attachment.
	require.NoError(t, clientA.Close(ctx))
	clientC, err := newOwnershipClient(t, observer, ownershipEndpointA, inmem.New())
	requireOwnershipRefusal(t, clientC, err)

	require.Equal(t, map[string]int64{ownershipLabelA: 1, ownershipLabelB: 1}, telemetry.sentByEndpoint(t))
	require.Equal(t, []string{ownershipLabelA, ownershipLabelB}, telemetry.sendSpanEndpoints())

	require.NoError(t, clientB.Close(ctx))
	clientD, err := newOwnershipClient(t, observer, ownershipEndpointA, inmem.New())
	require.NoError(t, err)
	publishOwnershipMessage(t, clientD)
	require.Equal(t, map[string]int64{ownershipLabelA: 2, ownershipLabelB: 1}, telemetry.sentByEndpoint(t))
}
