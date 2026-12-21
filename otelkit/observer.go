package otelkit

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/internal/version"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/semconv/v1.43.0/messagingconv"
	"go.opentelemetry.io/otel/trace"
)

var (
	_              brokerkit.Observer       = (*Observer)(nil)
	_              brokerkit.ObserverBinder = (*Observer)(nil)
	observerHandle atomic.Uint64
)

// errObserverBound is the refusal a second live Client receives. It names the
// supported shape because the endpoint an Observer reports is one value: two
// Clients sharing it would relabel each other's telemetry.
var errObserverBound = errors.New("otelkit: observer is already attached to a Client; create one otelkit.New per Client and share the OpenTelemetry providers")

type endpointInfo struct {
	system     string
	serverAddr string
	serverPort int
}

// Observer implements brokerkit.Observer with OpenTelemetry metrics and spans. Observer
// methods are safe for concurrent calls. The zero value and a nil *Observer
// record no telemetry.
//
// A non-nil Observer, including the zero value, attaches to one live Client at
// a time through [Observer.BindClient]: create one Observer per Client and share
// the OpenTelemetry providers between them. Concurrent safety is not sharing
// safety; an Observer reports the endpoint of the Client it is attached to.
type Observer struct {
	metrics *metrics

	tracer      trace.Tracer
	propagator  propagation.TextMapPropagator
	createSpans bool

	mu     sync.Mutex
	starts map[uint64]startState
	// bound is guarded by mu and is true while a Client holds this Observer's
	// attachment. It is checked only at bind and release, never per event.
	bound    bool
	endpoint atomic.Pointer[endpointInfo]
}

type startState struct {
	kind       brokerkit.ObserverKind
	span       trace.Span
	parentSpan trace.Span
}

// instrumentationName names the meter and tracer this package creates.
const instrumentationName = "github.com/bktrung/brokerkit/otelkit"

// New returns an Observer configured with application-owned providers. New
// creates no exporter, never reads a global provider, and reports instrument
// creation errors through otel.Handle while returning the usable Observer.
func New(opts ...Option) (*Observer, error) {
	cfg := config{createSpans: true}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	observer := &Observer{
		propagator:  cfg.propagator,
		createSpans: cfg.createSpans,
	}
	if cfg.meterProvider != nil {
		observer.metrics = newMetrics(cfg.meterProvider.Meter(instrumentationName, metric.WithInstrumentationVersion(version.SDK())))
	}
	if cfg.tracerProvider != nil {
		observer.tracer = cfg.tracerProvider.Tracer(instrumentationName, trace.WithInstrumentationVersion(version.SDK()))
	}
	if observer.tracer != nil {
		observer.starts = make(map[uint64]startState)
	}
	return observer, nil
}

// BindClient attaches Observer to one live BrokerKit Client; brokerkit.New calls it. A second
// attachment fails, with an error naming the fix, until the returned unbind is
// called. Concurrent calls are safe and at most one succeeds while the Observer
// is free. Unbind is safe for concurrent and repeated calls and releases only
// the attachment it was returned with, never a later one. The zero Observer
// follows the same rule; a nil receiver returns nil, nil. Unbind does not wait
// for observer calls in flight and does not reset recorded state.
func (o *Observer) BindClient() (func(), error) {
	if o == nil {
		return nil, nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.bound {
		return nil, errObserverBound
	}
	o.bound = true
	// The OnceFunc is per attachment, not per Observer. Without it a stale
	// release clears a newer binding: Client A closes and its unbind runs,
	// Client B binds, and then A's unbind is called a second time, setting bound
	// false while B is still attached, so a third Client binds alongside B and
	// relabels B's telemetry.
	return sync.OnceFunc(func() {
		o.mu.Lock()
		o.bound = false
		o.mu.Unlock()
	}), nil
}

// Start returns a token when the event starts a metric-bearing or span-bearing
// stage; otherwise it returns a zero token. It starts spans for publish,
// message_built, process, and settle events when a tracer is configured, except
// that message_built spans can be disabled with [WithCreateSpans]. The returned
// context carries a span when one is started. Process spans are roots linked
// to valid inbound trace context. A nil receiver returns ctx and a zero token.
func (o *Observer) Start(ctx context.Context, event brokerkit.StartEvent) (context.Context, brokerkit.Token) {
	if o == nil {
		return ctx, brokerkit.Token{}
	}
	next := ctx
	var token brokerkit.Token
	if o.metrics != nil && metricStartKind(event.Kind) {
		token = brokerkit.Token{
			Kind:   event.Kind,
			Start:  event.At,
			Handle: observerHandle.Add(1),
		}
	}
	if o.tracer != nil && spanStartKind(event.Kind) && (event.Kind != brokerkit.ObserverMessageBuilt || o.createSpans) {
		var span trace.Span
		var parentSpan trace.Span
		next, span, parentSpan = o.startSpan(ctx, event)
		if token.Handle == 0 {
			token = brokerkit.Token{
				Kind:   event.Kind,
				Start:  event.At,
				Handle: observerHandle.Add(1),
			}
		}
		o.mu.Lock()
		if o.starts == nil {
			o.starts = make(map[uint64]startState)
		}
		o.starts[token.Handle] = startState{
			kind:       event.Kind,
			span:       span,
			parentSpan: parentSpan,
		}
		o.mu.Unlock()
	}
	return next, token
}

// Finish records configured metrics for supported kinds and ends a span
// associated with a matching token. With metrics but no tracing, a nonzero
// handle, nonzero start time, and matching kind make publish, process, and
// settle finishes eligible for metric recording. With tracing, the token must
// identify a start recorded by this Observer; tokens without a recorded start
// are ignored. The first Finish call that finds a recorded start consumes it,
// even if its kind mismatches; a mismatched span is then dropped without being
// ended, so it is never exported, and no metric is recorded.
func (o *Observer) Finish(token brokerkit.Token, event brokerkit.FinishEvent) {
	if o == nil || token.Handle == 0 {
		return
	}

	var start startState
	if o.tracer != nil {
		var ok bool
		o.mu.Lock()
		start, ok = o.starts[token.Handle]
		if ok {
			delete(o.starts, token.Handle)
		}
		o.mu.Unlock()
		if !ok || token.Kind != event.Kind || start.kind != token.Kind {
			return
		}
	} else if o.metrics == nil || token.Start.IsZero() || token.Kind != event.Kind {
		return
	}

	if o.metrics != nil && metricStartKind(event.Kind) {
		endpoint := o.endpoint.Load()
		consumerGroup := resolvedConsumerGroup(event.ConsumerGroup, event.Subscription)
		attrs := o.attrs(event.Kind, event.Topic, consumerGroup, event.Priority, event.PriorityKnown, event.ErrorClass, "", endpoint)
		system := messagingconv.SystemAttr(o.systemAttr(endpoint))
		seconds := event.At.Sub(token.Start).Seconds()
		recordingCtx := context.Background()
		if start.span != nil {
			recordingCtx = trace.ContextWithSpan(recordingCtx, start.span)
		}
		switch event.Kind {
		case brokerkit.ObserverPublish:
			if o.metrics.sent != nil {
				var successful int64
				for _, result := range event.Results {
					if result.ErrorClass == "" && result.ID != "" {
						successful++
					}
				}
				if successful == 0 && len(event.Results) == 0 && event.Outcome == brokerkit.ObserverOutcomeOK {
					successful = 1
				}
				if successful != 0 {
					sentAttrs := attrs
					if event.ErrorClass != "" {
						sentAttrs = o.attrs(event.Kind, event.Topic, consumerGroup, event.Priority, event.PriorityKnown, "", "", endpoint)
					}
					o.metrics.sent.Add(recordingCtx, successful, "publish", system, sentAttrs...)
				}
			}
			if o.metrics.operation != nil {
				o.metrics.operation.Record(recordingCtx, seconds, "publish", system, attrs...)
			}
		case brokerkit.ObserverProcess:
			if o.metrics.process != nil {
				o.metrics.process.Record(recordingCtx, seconds, "process", system, attrs...)
			}
		case brokerkit.ObserverSettle:
			if o.metrics.operation != nil {
				o.metrics.operation.Record(recordingCtx, seconds, "settle", system, attrs...)
			}
		}
	}
	o.finishSpan(token, event, start)
}

// Record emits metrics for supported point events when metrics are configured.
// Driver-selection events update the endpoint data that metrics and spans
// carry, with or without metrics. Missing broker enqueue time
// metadata omits the broker-wait histogram but not the delivery count. For
// backlog samples, missing broker enqueue time or an unknown head age omits
// only the age histogram, not the backlog message gauge.
func (o *Observer) Record(event brokerkit.PointEvent) {
	if o == nil {
		return
	}
	// The endpoint is recorded whether or not metrics are configured: spans
	// read it for server.address and server.port too.
	if event.Kind == brokerkit.ObserverDriverSelected {
		o.recordDriver(event)
		return
	}
	if o.metrics == nil {
		return
	}
	switch event.Kind {
	case brokerkit.ObserverDeliveryReceived:
		if o.metrics.consumed == nil && (o.metrics.brokerWait == nil || event.EnqueuedAtSource != brokerkit.EnqueuedAtBroker || event.EnqueuedAt.IsZero()) {
			return
		}
	case brokerkit.ObserverBacklogSampled:
		if o.metrics.backlogMessages == nil && (o.metrics.backlogOldestAge == nil || event.EnqueuedAtSource != brokerkit.EnqueuedAtBroker || !event.HeadAgeKnown) {
			return
		}
	case brokerkit.ObserverDeadlinePromoted:
		if o.metrics.deadlinePromotions == nil && o.metrics.laneWait == nil {
			return
		}
	case brokerkit.ObserverRetryScheduled:
		if o.metrics.retries == nil {
			return
		}
	case brokerkit.ObserverDeadLetterPublished:
		if o.metrics.deadLetters == nil {
			return
		}
	case brokerkit.ObserverPoisonRejected:
		if o.metrics.poisonDropped == nil {
			return
		}
	default:
		return
	}

	endpoint := o.endpoint.Load()
	priorityKnown := event.Priority.Valid() && (event.Kind != brokerkit.ObserverDeliveryReceived || event.Topic != "")
	attrs := o.attrs(event.Kind, event.Topic, resolvedConsumerGroup(event.ConsumerGroup, event.Subscription), event.Priority, priorityKnown, event.ErrorClass, event.Reason, endpoint)
	system := messagingconv.SystemAttr(o.systemAttr(endpoint))
	ctx := context.Background()
	switch event.Kind {
	case brokerkit.ObserverDeliveryReceived:
		if o.metrics.consumed != nil {
			o.metrics.consumed.Add(ctx, 1, "receive", system, attrs...)
		}
		if o.metrics.brokerWait != nil && event.EnqueuedAtSource == brokerkit.EnqueuedAtBroker && !event.EnqueuedAt.IsZero() {
			customAttrs := customMetricAttributes(attrs, system)
			wait := max(event.At.Sub(event.EnqueuedAt), 0)
			o.metrics.brokerWait.Record(ctx, wait.Seconds(), metric.WithAttributes(customAttrs...))
		}
	case brokerkit.ObserverBacklogSampled:
		customAttrs := customMetricAttributes(attrs, system)
		if o.metrics.backlogMessages != nil {
			o.metrics.backlogMessages.Record(ctx, event.Backlog, metric.WithAttributes(customAttrs...))
		}
		if o.metrics.backlogOldestAge != nil && event.EnqueuedAtSource == brokerkit.EnqueuedAtBroker && event.HeadAgeKnown {
			o.metrics.backlogOldestAge.Record(ctx, event.HeadAge.Seconds(), metric.WithAttributes(customAttrs...))
		}
	case brokerkit.ObserverDeadlinePromoted:
		customAttrs := customMetricAttributes(attrs, system)
		if o.metrics.deadlinePromotions != nil {
			o.metrics.deadlinePromotions.Add(ctx, int64(1+event.Suppressed), metric.WithAttributes(customAttrs...))
		}
		if o.metrics.laneWait != nil {
			o.metrics.laneWait.Record(ctx, event.LaneWait.Seconds(), metric.WithAttributes(customAttrs...))
		}
	case brokerkit.ObserverRetryScheduled:
		customAttrs := customMetricAttributes(attrs, system)
		if o.metrics.retries != nil {
			o.metrics.retries.Add(ctx, 1, metric.WithAttributes(customAttrs...))
		}
	case brokerkit.ObserverDeadLetterPublished:
		customAttrs := customMetricAttributes(attrs, system)
		if o.metrics.deadLetters != nil {
			o.metrics.deadLetters.Add(ctx, 1, metric.WithAttributes(customAttrs...))
		}
	case brokerkit.ObserverPoisonRejected:
		customAttrs := customMetricAttributes(attrs, system)
		if o.metrics.poisonDropped != nil {
			o.metrics.poisonDropped.Add(ctx, 1, metric.WithAttributes(customAttrs...))
		}
	}
}

func (o *Observer) recordDriver(event brokerkit.PointEvent) {
	system := "brokerkit.unknown"
	if event.DriverName != "" {
		system = "brokerkit." + event.DriverName
	}
	o.endpoint.Store(&endpointInfo{
		system:     system,
		serverAddr: event.ServerAddress,
		serverPort: event.ServerPort,
	})
}

func (o *Observer) systemAttr(endpoint *endpointInfo) string {
	if endpoint == nil || endpoint.system == "" {
		return "brokerkit.unknown"
	}
	return endpoint.system
}

func resolvedConsumerGroup(consumerGroup, subscription string) string {
	if consumerGroup != "" {
		return consumerGroup
	}
	return subscription
}

func (o *Observer) attrs(kind brokerkit.ObserverKind, topic, consumerGroup string, priority brokerkit.Priority, priorityKnown bool, class brokerkit.ErrorClass, reason brokerkit.DeathReason, endpoint *endpointInfo) []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, 6)
	if topic != "" {
		attrs = append(attrs, attribute.String("messaging.destination.name", topic))
	}
	if consumerGroup != "" {
		attrs = append(attrs, attribute.String("messaging.consumer.group.name", consumerGroup))
	}
	if priorityKnown && priority.Valid() && metricCarriesPriority(kind) {
		attrs = append(attrs, attribute.String("brokerkit.priority", priority.String()))
	}
	if class == "" && reason != "" {
		class = classForReason(reason)
	}
	if class != "" {
		attrs = append(attrs, attribute.String("error.type", string(normalizeErrorClass(class))))
	}
	if (kind == brokerkit.ObserverDeadLetterPublished || kind == brokerkit.ObserverPoisonRejected) && reason != "" {
		attrs = append(attrs, attribute.String("reason", reason.String()))
	}

	if endpoint != nil && endpoint.serverAddr != "" {
		attrs = append(attrs, attribute.String("server.address", endpoint.serverAddr))
	}
	if endpoint != nil && endpoint.serverPort != 0 {
		attrs = append(attrs, attribute.Int("server.port", endpoint.serverPort))
	}
	return attrs
}

func customMetricAttributes(attrs []attribute.KeyValue, system messagingconv.SystemAttr) []attribute.KeyValue {
	out := make([]attribute.KeyValue, 0, len(attrs)+1)
	out = append(out, attrs...)
	return append(out, attribute.String("messaging.system", string(system)))
}

func metricStartKind(kind brokerkit.ObserverKind) bool {
	switch kind {
	case brokerkit.ObserverPublish, brokerkit.ObserverProcess, brokerkit.ObserverSettle:
		return true
	default:
		return false
	}
}

func metricCarriesPriority(kind brokerkit.ObserverKind) bool {
	switch kind {
	case brokerkit.ObserverPublish, brokerkit.ObserverProcess, brokerkit.ObserverSettle,
		brokerkit.ObserverDeliveryReceived, brokerkit.ObserverRetryScheduled,
		brokerkit.ObserverDeadLetterDecided, brokerkit.ObserverDeadLetterPublished,
		brokerkit.ObserverDeadLetterFailed, brokerkit.ObserverPoisonRejected,
		brokerkit.ObserverBacklogSampled, brokerkit.ObserverDeadlinePromoted:
		return true
	default:
		return false
	}
}

func classForReason(reason brokerkit.DeathReason) brokerkit.ErrorClass {
	switch reason {
	case brokerkit.ReasonDecode:
		return brokerkit.ErrorClassDecode
	case brokerkit.ReasonExpired:
		return brokerkit.ErrorClassExpired
	case brokerkit.ReasonMaxAttempts:
		return brokerkit.ErrorClassMaxAttempts
	case brokerkit.ReasonPanic:
		return brokerkit.ErrorClassPanic
	case brokerkit.ReasonPoison:
		return brokerkit.ErrorClassPoison
	case brokerkit.ReasonTerminal:
		return brokerkit.ErrorClassTerminal
	case brokerkit.ReasonUnmatched:
		return brokerkit.ErrorClassUnmatched
	default:
		return brokerkit.ErrorClassOther
	}
}

func normalizeErrorClass(class brokerkit.ErrorClass) brokerkit.ErrorClass {
	switch class {
	case "":
		return ""
	case brokerkit.ErrorClassRetryable, brokerkit.ErrorClassTerminal, brokerkit.ErrorClassDropped,
		brokerkit.ErrorClassDecode, brokerkit.ErrorClassPanic, brokerkit.ErrorClassExpired,
		brokerkit.ErrorClassUnmatched, brokerkit.ErrorClassMaxAttempts, brokerkit.ErrorClassPoison,
		brokerkit.ErrorClassDriverTransient, brokerkit.ErrorClassDriverFatal,
		brokerkit.ErrorClassDriverNotFound, brokerkit.ErrorClassDriverTooLarge,
		brokerkit.ErrorClassDriverPermission, brokerkit.ErrorClassDriverNotification,
		brokerkit.ErrorClassOther:
		return class
	default:
		return brokerkit.ErrorClassOther
	}
}
