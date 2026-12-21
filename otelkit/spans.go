package otelkit

import (
	"context"

	"github.com/bktrung/brokerkit"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/semconv/v1.43.0/messagingconv"
	"go.opentelemetry.io/otel/trace"
)

func (o *Observer) startSpan(ctx context.Context, event brokerkit.StartEvent) (context.Context, trace.Span, trace.Span) {
	if ctx == nil {
		ctx = context.Background()
	}

	name := spanName(event)
	options := []trace.SpanStartOption{
		trace.WithSpanKind(spanKind(event.Kind)),
		trace.WithTimestamp(event.At),
		trace.WithAttributes(o.spanAttributes(event)...),
	}
	if event.Kind == brokerkit.ObserverProcess {
		options = append(options, trace.WithNewRoot())
		if linkCtx := o.extractContext(event); trace.SpanContextFromContext(linkCtx).IsValid() {
			options = append(options, trace.WithLinks(trace.LinkFromContext(linkCtx)))
		}
	} else if event.Kind == brokerkit.ObserverPublish && event.Route != brokerkit.PublishRoutePrimary {
		options = append(options, trace.WithNewRoot())
		if trace.SpanContextFromContext(ctx).IsValid() {
			options = append(options, trace.WithLinks(trace.LinkFromContext(ctx)))
		}
	}
	spanCtx, span := o.tracer.Start(ctx, name, options...)
	return spanCtx, span, trace.SpanFromContext(ctx)
}

func (o *Observer) finishSpan(token brokerkit.Token, event brokerkit.FinishEvent, start startState) {
	if start.span == nil {
		return
	}

	if event.Kind == brokerkit.ObserverPublish && event.Topic != "" {
		start.span.SetName("send " + event.Topic)
		start.span.SetAttributes(attribute.String("messaging.destination.name", event.Topic))
	}
	if event.Kind == brokerkit.ObserverPublish && event.PriorityKnown {
		start.span.SetAttributes(attribute.String("brokerkit.priority", event.Priority.String()))
	}

	if event.Kind == brokerkit.ObserverMessageBuilt && start.parentSpan != nil && start.span.SpanContext().IsValid() {
		start.parentSpan.AddLink(trace.Link{SpanContext: start.span.SpanContext()})
	}
	if event.ErrorClass != "" {
		class := normalizeErrorClass(event.ErrorClass)
		start.span.SetAttributes(attribute.String("error.type", string(class)))
	}
	if event.Outcome == brokerkit.ObserverOutcomeError {
		class := normalizeErrorClass(event.ErrorClass)
		if class == "" {
			class = brokerkit.ErrorClassOther
			start.span.SetAttributes(attribute.String("error.type", string(class)))
		}
		start.span.SetStatus(codes.Error, string(class))
	}
	start.span.End(trace.WithTimestamp(event.At))
}

func spanStartKind(kind brokerkit.ObserverKind) bool {
	switch kind {
	case brokerkit.ObserverPublish, brokerkit.ObserverMessageBuilt, brokerkit.ObserverProcess, brokerkit.ObserverSettle:
		return true
	default:
		return false
	}
}

func spanKind(kind brokerkit.ObserverKind) trace.SpanKind {
	switch kind {
	case brokerkit.ObserverPublish, brokerkit.ObserverMessageBuilt:
		return trace.SpanKindProducer
	case brokerkit.ObserverProcess:
		return trace.SpanKindConsumer
	case brokerkit.ObserverSettle:
		return trace.SpanKindClient
	default:
		return trace.SpanKindInternal
	}
}

func spanName(event brokerkit.StartEvent) string {
	switch event.Kind {
	case brokerkit.ObserverPublish:
		if event.Topic != "" {
			return "send " + event.Topic
		}
		return "send"
	case brokerkit.ObserverMessageBuilt:
		return "create " + event.Topic
	case brokerkit.ObserverProcess:
		return "process " + event.Topic
	case brokerkit.ObserverSettle:
		return "settle"
	default:
		return string(event.Kind)
	}
}

func (o *Observer) spanAttributes(event brokerkit.StartEvent) []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, 10)
	if event.Topic != "" {
		attrs = append(attrs, attribute.String("messaging.destination.name", event.Topic))
	}
	if event.MessageID != "" {
		attrs = append(attrs, attribute.String("messaging.message.id", event.MessageID))
	}
	consumerGroup := resolvedConsumerGroup(event.ConsumerGroup, event.Subscription)
	if consumerGroup != "" {
		attrs = append(attrs, attribute.String("messaging.consumer.group.name", consumerGroup))
	}
	if operation := spanOperation(event); operation != "" {
		attrs = append(attrs, attribute.String("messaging.operation.type", operation))
	}
	if event.Kind == brokerkit.ObserverSettle && event.Operation != "" {
		attrs = append(attrs, attribute.String("messaging.operation.name", string(event.Operation)))
	}
	if event.Priority.Valid() && (event.Kind != brokerkit.ObserverPublish || (event.Route != brokerkit.PublishRoutePrimary && event.Route != "")) {
		attrs = append(attrs, attribute.String("brokerkit.priority", event.Priority.String()))
	}
	if event.Attempt > 0 {
		attrs = append(attrs, attribute.Int("brokerkit.attempt", event.Attempt))
	}
	if event.Route != "" {
		attrs = append(attrs, attribute.String("brokerkit.route", string(event.Route)))
	}
	if event.Destination != "" {
		attrs = append(attrs, attribute.String("brokerkit.destination", event.Destination))
	}

	endpoint := o.endpoint.Load()
	if endpoint != nil && endpoint.serverAddr != "" {
		attrs = append(attrs, attribute.String("server.address", endpoint.serverAddr))
	}
	if endpoint != nil && endpoint.serverPort != 0 {
		attrs = append(attrs, attribute.Int("server.port", endpoint.serverPort))
	}
	return attrs
}

func spanOperation(event brokerkit.StartEvent) string {
	switch event.Kind {
	case brokerkit.ObserverPublish:
		return string(messagingconv.OperationTypeSend)
	case brokerkit.ObserverMessageBuilt:
		return string(messagingconv.OperationTypeCreate)
	case brokerkit.ObserverProcess:
		return string(messagingconv.OperationTypeProcess)
	case brokerkit.ObserverSettle:
		return string(messagingconv.OperationTypeSettle)
	default:
		return ""
	}
}

func (o *Observer) extractContext(event brokerkit.StartEvent) context.Context {
	if o == nil || o.propagator == nil || event.TraceParent == "" {
		return context.Background()
	}
	carrier := propagation.MapCarrier{"traceparent": event.TraceParent}
	if event.TraceState != "" {
		carrier["tracestate"] = event.TraceState
	}
	return o.propagator.Extract(context.Background(), carrier)
}
