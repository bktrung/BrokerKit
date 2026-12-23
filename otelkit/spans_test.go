package otelkit

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/drivers/inmem"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestSpansUseEventTimesLinksAttributesAndStatus(t *testing.T) {
	tel := newTestTelemetry(t, false, true, WithPropagator(propagation.TraceContext{}))
	base := time.Unix(100, 0)
	publishCtx, pubTok := tel.observer.Start(context.Background(), brokerkit.StartEvent{
		Kind: brokerkit.ObserverPublish, At: base, Topic: "orders.created",
		Priority: brokerkit.PriorityHigh, Route: brokerkit.PublishRoutePrimary,
		Destination: "brokerkit.test.orders.created.high", BatchSize: 2,
	})
	for i := range 2 {
		offset := time.Duration(i+1) * time.Second
		_, tok := tel.observer.Start(publishCtx, brokerkit.StartEvent{
			Kind: brokerkit.ObserverMessageBuilt, At: base.Add(offset), Topic: "orders.created",
			Priority: brokerkit.PriorityHigh, Destination: "brokerkit.test.orders.created.high",
		})
		tel.observer.Finish(tok, brokerkit.FinishEvent{
			Kind: brokerkit.ObserverMessageBuilt, At: base.Add(offset + 500*time.Millisecond), Topic: "orders.created",
			Priority: brokerkit.PriorityHigh, PriorityKnown: true,
			Destination: "brokerkit.test.orders.created.high", Outcome: brokerkit.ObserverOutcomeOK,
		})
	}
	tel.observer.Finish(pubTok, brokerkit.FinishEvent{
		Kind: brokerkit.ObserverPublish, At: base.Add(3 * time.Second),
		Priority: brokerkit.PriorityHigh, PriorityKnown: true, Outcome: brokerkit.ObserverOutcomeOK,
	})

	inboundTraceID, err := trace.TraceIDFromHex("11111111111111111111111111111111")
	require.NoError(t, err)
	inboundSpanID, err := trace.SpanIDFromHex("2222222222222222")
	require.NoError(t, err)
	inboundCtx := trace.ContextWithRemoteSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: inboundTraceID, SpanID: inboundSpanID, TraceFlags: trace.FlagsSampled,
	}))

	processCtx, procTok := tel.observer.Start(inboundCtx, brokerkit.StartEvent{
		Kind: brokerkit.ObserverProcess, At: base.Add(4 * time.Second), Topic: "orders.created",
		Subscription: "orders", Priority: brokerkit.PriorityHigh, Attempt: 2,
		Destination: "brokerkit.test.orders.orders",
		TraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", TraceState: "rojo=1",
	})
	require.True(t, trace.SpanFromContext(processCtx).SpanContext().IsValid())
	_, handlerSpan := tel.tracerProvider.Tracer("test").Start(processCtx, "handler")
	handlerSpan.End(trace.WithTimestamp(base.Add(4500 * time.Millisecond)))
	tel.observer.Finish(procTok, brokerkit.FinishEvent{
		Kind: brokerkit.ObserverProcess, At: base.Add(5 * time.Second), Topic: "orders.created",
		Subscription: "orders", Priority: brokerkit.PriorityHigh, PriorityKnown: true, Attempt: 2,
		Destination: "brokerkit.test.orders.orders", Outcome: brokerkit.ObserverOutcomeError, ErrorClass: brokerkit.ErrorClassRetryable,
	})

	_, repubTok := tel.observer.Start(processCtx, brokerkit.StartEvent{
		Kind: brokerkit.ObserverPublish, At: base.Add(6 * time.Second), Topic: "orders.created",
		Priority: brokerkit.PriorityHigh, Attempt: 2, Route: brokerkit.PublishRouteRetry,
		Destination: "brokerkit.test.orders.retry.1", BatchSize: 1,
	})
	tel.observer.Finish(repubTok, brokerkit.FinishEvent{
		Kind: brokerkit.ObserverPublish, At: base.Add(7 * time.Second), Outcome: brokerkit.ObserverOutcomeOK,
	})

	_, settleTok := tel.observer.Start(context.Background(), brokerkit.StartEvent{
		Kind: brokerkit.ObserverSettle, At: base.Add(8 * time.Second),
		Destination: "brokerkit.test.orders.orders", Operation: brokerkit.SettleAck,
	})
	tel.observer.Finish(settleTok, brokerkit.FinishEvent{
		Kind: brokerkit.ObserverSettle, At: base.Add(9 * time.Second), Outcome: brokerkit.ObserverOutcomeOK,
	})

	spans := tel.exporter.GetSpans()
	require.Len(t, spans, 7)

	publish := spanNamed(t, spans, "send orders.created", 0)
	require.Equal(t, trace.SpanKindProducer, publish.SpanKind)
	require.Equal(t, base, publish.StartTime)
	require.Equal(t, base.Add(3*time.Second), publish.EndTime)
	require.Equal(t, "primary", spanAttributes(publish)["brokerkit.route"])
	require.Equal(t, "high", spanAttributes(publish)["brokerkit.priority"])
	require.Equal(t, "brokerkit.test.orders.created.high", spanAttributes(publish)["brokerkit.destination"])
	require.Len(t, publish.Links, 2)

	create := spanNamed(t, spans, "create orders.created", 0)
	require.Equal(t, trace.SpanKindProducer, create.SpanKind)
	require.Equal(t, base.Add(time.Second), create.StartTime)
	require.Equal(t, base.Add(1500*time.Millisecond), create.EndTime)
	require.Equal(t, publish.SpanContext, create.Parent)
	require.Equal(t, "high", spanAttributes(create)["brokerkit.priority"])
	require.Equal(t, "brokerkit.test.orders.created.high", spanAttributes(create)["brokerkit.destination"])

	process := spanNamed(t, spans, "process orders.created", 0)
	require.Equal(t, trace.SpanKindConsumer, process.SpanKind)
	require.False(t, process.Parent.IsValid())
	traceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	require.NoError(t, err)
	require.Equal(t, traceID, process.Links[0].SpanContext.TraceID())
	require.Equal(t, base.Add(4*time.Second), process.StartTime)
	require.Equal(t, base.Add(5*time.Second), process.EndTime)
	require.Equal(t, codes.Error, process.Status.Code)
	require.Equal(t, "brokerkit_retryable", spanAttributes(process)["error.type"])
	require.Equal(t, "2", spanAttributes(process)["brokerkit.attempt"])

	republish := spanNamed(t, spans, "send orders.created", 1)
	require.Equal(t, trace.SpanKindProducer, republish.SpanKind)
	require.False(t, republish.Parent.IsValid())
	require.Len(t, republish.Links, 1)
	require.Equal(t, process.SpanContext, republish.Links[0].SpanContext)
	require.Equal(t, "retry", spanAttributes(republish)["brokerkit.route"])
	require.Equal(t, "brokerkit.test.orders.retry.1", spanAttributes(republish)["brokerkit.destination"])

	settle := spanNamed(t, spans, "settle", 0)
	require.Equal(t, trace.SpanKindClient, settle.SpanKind)
	require.Equal(t, base.Add(8*time.Second), settle.StartTime)
	require.Equal(t, base.Add(9*time.Second), settle.EndTime)
	require.Equal(t, "settle", spanAttributes(settle)["messaging.operation.type"])
	require.Equal(t, "ack", spanAttributes(settle)["messaging.operation.name"])
}

func TestSettleSpanUsesSemConvAttributes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		operation brokerkit.SettleOperation
		wantName  string
	}{
		{name: "ack", operation: brokerkit.SettleAck, wantName: "ack"},
		{name: "nack", operation: brokerkit.SettleNack, wantName: "nack"},
		{name: "empty", operation: "", wantName: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tel := newTestTelemetry(t, false, true)
			base := time.Unix(100, 0)
			_, tok := tel.observer.Start(context.Background(), brokerkit.StartEvent{
				Kind: brokerkit.ObserverSettle, At: base, Operation: tc.operation,
			})
			tel.observer.Finish(tok, brokerkit.FinishEvent{
				Kind: brokerkit.ObserverSettle, At: base.Add(time.Second), Outcome: brokerkit.ObserverOutcomeOK,
			})
			attrs := spanAttributes(spanNamed(t, tel.exporter.GetSpans(), "settle", 0))
			require.Equal(t, "settle", attrs["messaging.operation.type"])
			if tc.wantName == "" {
				require.NotContains(t, attrs, "messaging.operation.name")
			} else {
				require.Equal(t, tc.wantName, attrs["messaging.operation.name"])
			}
		})
	}
}

func TestPrimaryPublishSpanSetsDestinationNameViaPublisher(t *testing.T) {
	ctx := context.Background()
	tel := newTestTelemetry(t, false, true)
	client, err := brokerkit.New(ctx, brokerkit.Config{
		Env: "test", Service: "span-destination",
		Broker:   brokerkit.BrokerConfig{Driver: "inmem"},
		Topology: brokerkit.TopologyConfig{Policy: brokerkit.TopologyDeclare},
	}, brokerkit.WithDriver(inmem.New()), brokerkit.WithPublishTopics("orders.created"), brokerkit.WithObserver(tel.observer))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close(ctx)) })

	_, err = client.Publisher().Publish(ctx, "orders.created.v1", map[string]string{"id": "1"}, brokerkit.WithTopic("orders.created"))
	require.NoError(t, err)

	publish := spanNamed(t, tel.exporter.GetSpans(), "send orders.created", 0)
	attrs := spanAttributes(publish)
	require.Equal(t, "orders.created", attrs["messaging.destination.name"])
	require.Equal(t, "send", attrs["messaging.operation.type"])
}

func TestPrimaryPublishSpanNameFollowsBatchTopics(t *testing.T) {
	for _, tc := range []struct {
		name        string
		topics      [2]string
		finishTopic string
		want        string
	}{
		{name: "uniform finish topic", topics: [2]string{"orders.created", "orders.created"}, finishTopic: "orders.created", want: "send orders.created"},
		{name: "mixed topics", topics: [2]string{"orders.created", "invoices.created"}, want: "send"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tel := newTestTelemetry(t, false, true, WithCreateSpans(true))
			base := time.Unix(100, 0)
			publishCtx, pubTok := tel.observer.Start(context.Background(), brokerkit.StartEvent{
				Kind: brokerkit.ObserverPublish, At: base, Route: brokerkit.PublishRoutePrimary, BatchSize: 2,
			})
			for i, topic := range tc.topics {
				offset := time.Duration(i+1) * time.Second
				_, tok := tel.observer.Start(publishCtx, brokerkit.StartEvent{
					Kind: brokerkit.ObserverMessageBuilt, At: base.Add(offset), Topic: topic,
				})
				tel.observer.Finish(tok, brokerkit.FinishEvent{
					Kind: brokerkit.ObserverMessageBuilt, At: base.Add(offset + 500*time.Millisecond),
				})
			}
			tel.observer.Finish(pubTok, brokerkit.FinishEvent{
				Kind: brokerkit.ObserverPublish, At: base.Add(3 * time.Second), Topic: tc.finishTopic,
			})
			spans := tel.exporter.GetSpans()
			require.Len(t, spans, 3)
			publish := spanNamed(t, spans, tc.want, 0)
			require.Equal(t, tc.want, publish.Name)
			if tc.finishTopic != "" {
				require.Equal(t, tc.finishTopic, spanAttributes(publish)["messaging.destination.name"])
			} else {
				require.NotContains(t, spanAttributes(publish), "messaging.destination.name")
			}
		})
	}
}

func TestSpanAttributesUseOneConsumerGroup(t *testing.T) {
	tel := newTestTelemetry(t, false, true)
	_, token := tel.observer.Start(context.Background(), brokerkit.StartEvent{
		Kind: brokerkit.ObserverProcess, At: time.Unix(100, 0),
		Topic: "orders.created", Subscription: "orders", ConsumerGroup: "orders-workers",
	})
	tel.observer.Finish(token, brokerkit.FinishEvent{
		Kind: brokerkit.ObserverProcess, At: time.Unix(101, 0),
		Topic: "orders.created", Subscription: "orders", ConsumerGroup: "orders-workers", Outcome: brokerkit.ObserverOutcomeOK,
	})
	spans := tel.exporter.GetSpans()
	require.Len(t, spans, 1)
	count := 0
	for _, attr := range spans[0].Attributes {
		if string(attr.Key) == "messaging.consumer.group.name" {
			count++
		}
	}
	require.Equal(t, 1, count)
	require.Equal(t, "orders-workers", spanAttributes(spans[0])["messaging.consumer.group.name"])
}

func TestCreateSpansCanBeDisabledAndOrphanFinishDoesNotLeak(t *testing.T) {
	tel := newTestTelemetry(t, false, true, WithCreateSpans(false))
	ctx := context.Background()
	gotCtx, token := tel.observer.Start(ctx, brokerkit.StartEvent{
		Kind: brokerkit.ObserverMessageBuilt, At: time.Unix(100, 0), Topic: "orders.created",
	})
	require.Equal(t, ctx, gotCtx)
	require.Zero(t, token.Handle)
	tel.observer.Finish(token, brokerkit.FinishEvent{Kind: brokerkit.ObserverMessageBuilt, At: time.Unix(101, 0)})
	tel.observer.Finish(brokerkit.Token{Kind: brokerkit.ObserverPublish, Handle: 999}, brokerkit.FinishEvent{
		Kind: brokerkit.ObserverPublish, At: time.Unix(101, 0), Outcome: brokerkit.ObserverOutcomeOK,
	})
	require.Empty(t, tel.exporter.GetSpans())
}

func TestUnknownSpanErrorClassUsesOther(t *testing.T) {
	tel := newTestTelemetry(t, false, true)
	_, token := tel.observer.Start(context.Background(), brokerkit.StartEvent{
		Kind: brokerkit.ObserverProcess, At: time.Unix(100, 0), Topic: "orders.created",
	})
	tel.observer.Finish(token, brokerkit.FinishEvent{
		Kind: brokerkit.ObserverProcess, At: time.Unix(101, 0),
		Outcome: brokerkit.ObserverOutcomeError, ErrorClass: brokerkit.ErrorClass("future_error"),
	})
	spans := tel.exporter.GetSpans()
	require.Len(t, spans, 1)
	require.Equal(t, "_OTHER", spanAttributes(spans[0])["error.type"])
	require.Equal(t, codes.Error, spans[0].Status.Code)
}

func TestTraceOnlyObserverPutsTheEndpointOnSpans(t *testing.T) {
	tel := newTestTelemetry(t, false, true)
	base := time.Unix(100, 0)
	tel.observer.Record(brokerkit.PointEvent{Kind: brokerkit.ObserverDriverSelected, At: base, DriverName: "kafka", ServerAddress: "127.0.0.1", ServerPort: 9092})
	_, token := tel.observer.Start(context.Background(), brokerkit.StartEvent{Kind: brokerkit.ObserverPublish, At: base, Topic: "orders.created", Priority: brokerkit.PriorityHigh})
	tel.observer.Finish(token, brokerkit.FinishEvent{Kind: brokerkit.ObserverPublish, At: base.Add(time.Second), Topic: "orders.created", Priority: brokerkit.PriorityHigh, Outcome: brokerkit.ObserverOutcomeOK})

	spans := tel.exporter.GetSpans()
	require.Len(t, spans, 1)
	attrs := spanAttributes(spans[0])
	require.Equal(t, "127.0.0.1", attrs["server.address"], "a trace-only observer must still carry the broker endpoint")
	require.Equal(t, "9092", attrs["server.port"])
}

func spanNamed(t *testing.T, spans tracetest.SpanStubs, name string, occurrence int) tracetest.SpanStub {
	t.Helper()
	seen := 0
	for _, span := range spans {
		if span.Name == name {
			if seen == occurrence {
				return span
			}
			seen++
		}
	}
	t.Fatalf("span %q occurrence %d not found", name, occurrence)
	return tracetest.SpanStub{}
}

func spanAttributes(span tracetest.SpanStub) map[string]string {
	attrs := make(map[string]string, len(span.Attributes))
	for _, kv := range span.Attributes {
		attrs[string(kv.Key)] = fmt.Sprint(kv.Value.AsInterface())
	}
	return attrs
}
