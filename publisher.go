package brokerkit

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

// Publisher publishes encoded events through a Client's connected driver. A
// publisher returned by Client.Publisher may be shared by concurrent goroutines;
// its zero value is not connected.
type Publisher struct {
	client *Client
}

type publishOptions struct {
	topic          string
	key            string
	subject        string
	priority       Priority
	idempotencyKey string
	correlationID  string
	causedBy       *Event
	headers        map[string]string
	expiry         *time.Time
	maxAttempts    int
}

// PublishOption configures one Publish or PublishBatch call. Construct options
// with the With* functions; the zero value is invalid.
type PublishOption struct {
	apply func(*publishOptions) error
}

// Message is one item in PublishBatch, with a required event type, payload, and
// options that apply only to that item. Its zero value cannot be published.
type Message struct {
	EventType string
	Payload   any
	Opts      []PublishOption
}

// BatchResult reports each message's outcome in input order. Partial failures
// appear in the corresponding MessageResult entries; the batch is not atomic.
type BatchResult struct {
	Results []MessageResult
}

// MessageResult contains one publish outcome. ID is empty when Err is set.
type MessageResult struct {
	ID  string
	Err error
}

// WithTopic overrides the topic derived from the event type. A non-empty value
// is normalized the same way as an event type; an empty value leaves the
// original event type in use.
func WithTopic(topic string) PublishOption {
	return publishOption(func(options *publishOptions) error { options.topic = topic; return nil })
}

// WithKey sets the partition key. An empty key falls back to the subject and
// then the event ID.
func WithKey(key string) PublishOption {
	return publishOption(func(options *publishOptions) error { options.key = key; return nil })
}

// WithSubject sets the business subject and uses it as the default partition
// key when no key is set.
func WithSubject(subject string) PublishOption {
	return publishOption(func(options *publishOptions) error { options.subject = subject; return nil })
}

// WithPriority selects the delivery lane. An undeclared priority returns an
// error when the message is published.
func WithPriority(priority Priority) PublishOption {
	return publishOption(func(options *publishOptions) error { options.priority = priority; return nil })
}

// WithIdempotencyKey sets the application's stable deduplication key. An empty
// key falls back to the generated event ID.
func WithIdempotencyKey(key string) PublishOption {
	return publishOption(func(options *publishOptions) error { options.idempotencyKey = key; return nil })
}

// WithCorrelationID sets the workflow correlation identifier.
func WithCorrelationID(id string) PublishOption {
	return publishOption(func(options *publishOptions) error { options.correlationID = id; return nil })
}

// WithCausedBy links the new event to an earlier event and inherits its
// correlation and trace context when those values are not overridden.
func WithCausedBy(event *Event) PublishOption {
	return publishOption(func(options *publishOptions) error { options.causedBy = event; return nil })
}

// WithHeader sets a user extension header. Reserved keys are rejected when the
// message is published.
func WithHeader(key, value string) PublishOption {
	return publishOption(func(options *publishOptions) error {
		if options.headers == nil {
			options.headers = make(map[string]string)
		}
		options.headers[key] = value
		return nil
	})
}

// WithExpiry sets the event's expiration time.
func WithExpiry(expiry time.Time) PublishOption {
	return publishOption(func(options *publishOptions) error { options.expiry = &expiry; return nil })
}

// WithMaxAttempts caps this event's retry ladder below the subscription policy.
func WithMaxAttempts(attempts int) PublishOption {
	return publishOption(func(options *publishOptions) error {
		if attempts < 1 {
			return fmt.Errorf("brokerkit: WithMaxAttempts requires attempts >= 1")
		}
		options.maxAttempts = attempts
		return nil
	})
}

func publishOption(apply func(*publishOptions) error) PublishOption {
	return PublishOption{apply: apply}
}

// Publish encodes payload, builds its envelope, and waits for durable broker
// acknowledgement before returning the event ID.
//
// The topic is derived from eventType, unless WithTopic supplies a value to
// derive instead. A trailing version segment of the form .v<N> is stripped,
// and a value without that suffix is used as-is.
func (p *Publisher) Publish(ctx context.Context, eventType string, payload any, opts ...PublishOption) (string, error) {
	var msg [1]Message
	msg[0] = Message{EventType: eventType, Payload: payload, Opts: opts}
	var results [1]MessageResult
	if err := p.publishBatchInto(ctx, msg[:], results[:]); err != nil {
		return "", err
	}
	if results[0].Err != nil {
		return "", results[0].Err
	}
	return results[0].ID, nil
}

// PublishBatch publishes messages synchronously without an atomicity claim.
// It waits for durable acknowledgement, reports per-message partial failures
// in BatchResult, and returns transport-wide failures as the method error.
func (p *Publisher) PublishBatch(ctx context.Context, messages []Message) (BatchResult, error) {
	result := BatchResult{Results: make([]MessageResult, len(messages))}
	err := p.publishBatchInto(ctx, messages, result.Results)
	return result, err
}

func (p *Publisher) publishBatchInto(ctx context.Context, messages []Message, results []MessageResult) error {
	if p == nil || p.client == nil {
		return errors.New("brokerkit: publisher is not connected")
	}
	if len(messages) == 0 {
		return nil
	}
	results = results[:len(messages)]

	// Close is a barrier: a publish admitted here, before closing is set,
	// is counted as in flight for Close's idle wait for the rest of this
	// call, however long buildOutbound's caller-supplied codec work takes.
	// A publish that reaches this check after Close has already set closing
	// is rejected immediately; it is never given the chance to slip through
	// a later check while Close is already tearing the connection down.
	p.client.mu.Lock()
	if err := p.client.admit(workPublishEntry, 0); err != nil {
		p.client.mu.Unlock()
		return err
	}
	// The connection and its incarnation are one value, read in the section
	// that records this publish as in flight: the admission the producer build
	// later takes belongs to the connection that was current when the publish
	// was admitted, and the epoch travels with it as the claim the build is
	// re-checked against. Reading the epoch anywhere else would compare a claim
	// about one incarnation against another.
	current := p.client.current
	epoch := current.epoch
	effective := p.client.effective
	headerMaxBytes := effectiveHeaderLimit(p.client.config.Codec.MaxHeaderBytes, effective.MaxHeaderBytes)
	options := p.client.options
	source := p.client.source
	producerIdentity := p.client.producer
	maxBodyBytes := p.client.config.Codec.MaxBodyBytes
	beginPublish(p.client)
	p.client.mu.Unlock()
	defer endPublish(p.client)

	// The observer is read once after the admission section releases c.mu.
	// recordObserverPanic takes c.mu, so the publish start must come after
	// the Unlock above. Values only; nothing escapes on the nil path.
	observer := p.client.observer
	observeCtx := ctx
	var publishGuard observerFinishGuard
	observed := false
	if observer != nil {
		start := StartEvent{
			Kind:      ObserverPublish,
			At:        options.clock.Now(),
			Route:     PublishRoutePrimary,
			BatchSize: len(messages),
		}
		nextCtx, token := p.client.observeStart(ctx, start)
		observeCtx = nextCtx
		publishGuard = p.client.newObserverGuard(ObserverPublish, token)
		observed = true
		defer publishGuard.abandon()
	}

	var singleOutbound [1]driver.OutboundMessage
	var singleID [1]string
	var outbound []driver.OutboundMessage
	var ids []string
	if len(messages) == 1 {
		outbound = singleOutbound[:]
		ids = singleID[:]
	} else {
		outbound = make([]driver.OutboundMessage, len(messages))
		ids = make([]string, len(messages))
	}
	var publishFields primaryPublishFields
	for i, message := range messages {
		outboundMessage, id, err := buildOutbound(ctx, observeCtx, p.client, options, effective, headerMaxBytes, source, producerIdentity, message, &publishFields)
		if err != nil {
			methodErr := fmt.Errorf("brokerkit: message %d: %w", i, err)
			if observed {
				finishPrimaryPublish(&publishGuard, FinishEvent{Outcome: ObserverOutcomeError, ErrorClass: errorClassOf(methodErr)}, results)
			}
			return methodErr
		}
		// codec.maxBodyBytes is a caller-facing guardrail: it exists so an
		// application publish with an oversized payload fails fast and
		// visibly, the same way an oversized inbound delivery is
		// dead-lettered. It is enforced only here, on a publish this call
		// originated. The SDK's own retry, DLQ, and backstop republishes
		// (worker.go) carry the already-received body forward unchanged and
		// are deliberately exempt: applying this limit to a successor copy
		// would turn a body that was already accepted once into a new,
		// silent message-loss path, which is exactly the class of bug the
		// SDK's own retry and DLQ handling exists to prevent.
		if maxBodyBytes > 0 && len(outboundMessage.Body) > maxBodyBytes {
			methodErr := fmt.Errorf("brokerkit: message %d: body exceeds codec.maxBodyBytes (%d)", i, maxBodyBytes)
			if observed {
				finishPrimaryPublish(&publishGuard, FinishEvent{Outcome: ObserverOutcomeError, ErrorClass: errorClassOf(methodErr)}, results)
			}
			return methodErr
		}
		outbound[i] = outboundMessage
		ids[i] = id
	}
	var publishTopic string
	var publishPriority Priority
	if publishFields.set && !publishFields.topicMixed {
		publishTopic = publishFields.topic
	}
	priorityKnown := publishFields.set && !publishFields.priorityMixed
	if priorityKnown {
		publishPriority = publishFields.priority
	}

	// This publish was already admitted by its entry gate above and is counted
	// in Close's idle wait, so the lifecycle may legitimately have moved to
	// Draining by now; only a closed client, a torn-down producer, or a failed
	// or replaced connection stop it from proceeding. The producer-teardown
	// refusal cannot fire on this path: beginPublish above already counted this
	// call as in flight, and producerTeardown is only set once the publish-idle
	// wait observes zero in-flight publishes, which cannot happen while this
	// call is one of them. Moving beginPublish to run after this check would
	// break that.
	built := p.client.sharedProducer(ctx, workPublish, epoch, nil)
	if built.refused != nil {
		if observed {
			finishPrimaryPublish(&publishGuard, FinishEvent{Topic: publishTopic, Priority: publishPriority, PriorityKnown: priorityKnown, Outcome: ObserverOutcomeError, ErrorClass: errorClassOf(built.refused)}, results)
		}
		return built.refused
	}
	if built.buildErr != nil {
		warnUnclassifiedWithContext(p.client.options.logger, observeCtx, built.buildErr)
		requestReconnectOnTransient(ctx, p.client, built.buildErr, epoch)
		methodErr := fmt.Errorf("brokerkit: create publisher: %w", built.buildErr)
		if observed {
			finishPrimaryPublish(&publishGuard, FinishEvent{Topic: publishTopic, Priority: publishPriority, PriorityKnown: priorityKnown, Outcome: ObserverOutcomeError, ErrorClass: errorClassOf(methodErr)}, results)
		}
		return methodErr
	}
	publishErr := built.producer.Publish(ctx, outbound...)
	if publishErr == nil {
		for i, id := range ids {
			results[i].ID = id //nolint:gosec // results was resliced to len(messages) == len(ids).
		}
		if observed {
			finishPrimaryPublish(&publishGuard, FinishEvent{Topic: publishTopic, Priority: publishPriority, PriorityKnown: priorityKnown, Outcome: ObserverOutcomeOK}, results)
		}
		return nil
	}

	warnPublishError(p.client.options.logger, observeCtx, publishErr)
	requestReconnectOnTransient(ctx, p.client, publishErr, epoch)
	partial, ok := errors.AsType[*driver.PublishError](publishErr)
	if ok && len(partial.Failed) > 0 && !failedIndexesInRange(partial.Failed, len(ids)) {
		// A failure the report cannot place on a message leaves no way to tell
		// which messages were published, so the whole batch reads as failed.
		publishErr = fmt.Errorf("brokerkit: the driver reported a failed message outside the batch: %w", publishErr)
		partial = nil
	}
	if partial != nil && len(partial.Failed) > 0 {
		for i, id := range ids {
			results[i].ID = id //nolint:gosec // results was resliced to len(messages) == len(ids).
		}
		failed := make([]int, 0, len(partial.Failed))
		for index := range partial.Failed {
			failed = append(failed, index)
		}
		slices.Sort(failed)
		for _, index := range failed {
			cause := partial.Failed[index]
			if cause == nil {
				// The driver listed the message as failed without saying
				// why; it still failed, so it must not read as published.
				cause = errPublishFailedWithoutCause
			}
			results[index].ID = ""
			results[index].Err = cause
		}
		if observed {
			var firstErr error
			for _, r := range results {
				if r.Err != nil {
					firstErr = r.Err
					break
				}
			}
			finishPrimaryPublish(&publishGuard, FinishEvent{Topic: publishTopic, Priority: publishPriority, PriorityKnown: priorityKnown, Outcome: ObserverOutcomeError, ErrorClass: errorClassOf(firstErr)}, results)
		}
		return nil
	}
	for i := range results {
		results[i].Err = publishErr
	}
	if observed {
		finishPrimaryPublish(&publishGuard, FinishEvent{Topic: publishTopic, Priority: publishPriority, PriorityKnown: priorityKnown, Outcome: ObserverOutcomeError, ErrorClass: errorClassOf(publishErr)}, results)
	}
	return publishErr
}

// finishPrimaryPublish keeps raw application errors outside the observer
// boundary. Callers gate it on observation so an unobserved publish does not
// allocate or classify an additional result slice.
func finishPrimaryPublish(guard *observerFinishGuard, event FinishEvent, results []MessageResult) {
	event.Results = make([]ObserverMessageResult, len(results))
	for i, result := range results {
		event.Results[i] = ObserverMessageResult{ID: result.ID, ErrorClass: errorClassOf(result.Err)}
	}
	guard.finishWith(event)
}

func failedIndexesInRange(failed map[int]error, size int) bool {
	for index := range failed {
		if index < 0 || index >= size {
			return false
		}
	}
	return true
}

// errPublishFailedWithoutCause stands in for the nil cause of a message a
// driver reported as failed.
var errPublishFailedWithoutCause = errors.New("brokerkit: the driver reported the message as not published without a cause")

func warnPublishError(logger *slog.Logger, ctx context.Context, err error) {
	if logger == nil {
		return
	}
	if partial, ok := errors.AsType[*driver.PublishError](err); ok {
		indexes := make([]int, 0, len(partial.Failed))
		for index := range partial.Failed {
			indexes = append(indexes, index)
		}
		slices.Sort(indexes)
		for _, index := range indexes {
			warnUnclassifiedWithContext(logger, ctx, partial.Failed[index])
		}
		return
	}
	warnUnclassifiedWithContext(logger, ctx, err)
}

func warnUnclassifiedWithContext(logger *slog.Logger, ctx context.Context, err error) {
	if logger == nil || err == nil {
		return
	}
	if _, classified := driver.Classify(err); !classified {
		logger.LogAttrs(ctx, slog.LevelWarn, "brokerkit unclassified publish error", slog.Any("error", err))
	}
}

type primaryPublishFields struct {
	topic         string
	priority      Priority
	set           bool
	topicMixed    bool
	priorityMixed bool
}

func (f *primaryPublishFields) record(topic string, priority Priority) {
	if f == nil {
		return
	}
	if !f.set {
		f.topic = topic
		f.priority = priority
		f.set = true
		return
	}
	f.topicMixed = f.topicMixed || f.topic != topic
	f.priorityMixed = f.priorityMixed || f.priority != priority
}

func buildOutbound(ctx, observeCtx context.Context, c *Client, options clientOptions, effective driver.Capabilities, headerMaxBytes int, source, producerIdentity string, message Message, fields *primaryPublishFields) (driver.OutboundMessage, string, error) {
	if err := ctx.Err(); err != nil {
		return driver.OutboundMessage{}, "", err
	}
	if message.EventType == "" {
		return driver.OutboundMessage{}, "", errors.New("event type must not be empty")
	}
	publish := publishOptions{priority: PriorityMedium}
	for _, option := range message.Opts {
		if option.apply == nil {
			return driver.OutboundMessage{}, "", errors.New("nil publish option")
		}
		if err := option.apply(&publish); err != nil {
			return driver.OutboundMessage{}, "", err
		}
	}
	if !publish.priority.Valid() {
		return driver.OutboundMessage{}, "", ErrInvalidPriority
	}
	now := options.clock.Now().UTC()
	id, err := newEventID(now)
	if err != nil {
		return driver.OutboundMessage{}, "", err
	}
	body, err := options.codec.Encode(message.Payload)
	if err != nil {
		return driver.OutboundMessage{}, "", fmt.Errorf("encode payload: %w", err)
	}
	topicInput := message.EventType
	if publish.topic != "" {
		topicInput = publish.topic
	}
	topic := topicFor(topicInput)
	if err := validatePublishTopic(options, topic, topicInput); err != nil {
		return driver.OutboundMessage{}, "", err
	}
	fields.record(topic, publish.priority)
	partitionKey := publish.key
	if partitionKey == "" {
		partitionKey = publish.subject
	}
	if partitionKey == "" {
		partitionKey = id
	}
	envelope := Envelope{
		SpecVersion:     "1.0",
		ID:              id,
		Source:          source,
		Type:            message.EventType,
		Time:            now,
		DataContentType: options.codec.ContentType(),
		Subject:         publish.subject,
		IdempotencyKey:  publish.idempotencyKey,
		Priority:        publish.priority,
		Attempt:         1,
		CorrelationID:   publish.correlationID,
		Producer:        producerIdentity,
		PartitionKey:    publish.key,
		Expiry:          publish.expiry,
		MaxAttempts:     publish.maxAttempts,
		Extensions:      publish.headers,
	}
	if envelope.IdempotencyKey == "" {
		envelope.IdempotencyKey = id
	}
	if publish.causedBy != nil {
		envelope.CausationID = eventID(publish.causedBy)
		if publish.correlationID == "" {
			envelope.CorrelationID = publish.causedBy.envelope.CorrelationID
			if envelope.CorrelationID == "" {
				envelope.CorrelationID = eventID(publish.causedBy)
			}
		}
		envelope.TraceParent = publish.causedBy.envelope.TraceParent
		envelope.TraceState = publish.causedBy.envelope.TraceState
	}
	// The message_built stage starts after the ID and the envelope identity
	// are known and before EncodeHeaders. The observer and the injector are
	// read once from the client; options stays the by-value snapshot the
	// publish uses. The guard is a value, and nothing escapes when the
	// observer is nil.
	observer := c.observer
	injector := c.traceInjector
	var guard observerFinishGuard
	var base FinishEvent
	observed := false
	entryPoint := publishEntryPoint(source, topic, publish.priority)
	if observer != nil {
		correlationID := envelope.CorrelationID
		if correlationID == "" {
			correlationID = id
		}
		destination := entryPoint
		start := StartEvent{
			Kind:          ObserverMessageBuilt,
			At:            options.clock.Now(),
			Topic:         topic,
			Destination:   destination,
			MessageID:     id,
			EventType:     message.EventType,
			Priority:      publish.priority,
			Attempt:       1,
			CorrelationID: correlationID,
		}
		nextCtx, token := c.observeStart(observeCtx, start)
		observeCtx = nextCtx
		base = FinishEvent{
			Topic:         topic,
			Destination:   destination,
			MessageID:     id,
			EventType:     message.EventType,
			Priority:      publish.priority,
			PriorityKnown: true,
			Attempt:       1,
			CorrelationID: correlationID,
		}
		guard = c.newObserverGuard(ObserverMessageBuilt, token)
		observed = true
		defer guard.abandon()
	}
	if injector != nil {
		traceParent, traceState := c.injectTrace(observeCtx)
		if traceParent != "" {
			envelope.TraceParent = traceParent
			envelope.TraceState = traceState
		}
	}
	headerMap, err := envelope.EncodeHeaders(headerMaxBytes)
	if err != nil {
		if observed {
			finish := base
			finish.Outcome = ObserverOutcomeError
			finish.ErrorClass = errorClassOf(err)
			guard.finishWith(finish)
		}
		return driver.OutboundMessage{}, "", err
	}
	if observed {
		finish := base
		finish.Outcome = ObserverOutcomeOK
		guard.finishWith(finish)
	}
	return driver.OutboundMessage{
		Destination: entryPoint,
		EntryPoint:  isFanoutEntryPoint(effective),
		Key:         []byte(partitionKey),
		Headers:     headerSlice(headerMap),
		Body:        body,
		Priority:    priorityHint(publish.priority),
	}, id, nil
}

func topicFor(eventType string) string {
	before, after, found := strings.CutLast(eventType, ".v")
	if !found || after == "" {
		return eventType
	}
	for _, char := range after {
		if char < '0' || char > '9' {
			return eventType
		}
	}
	return before
}

func validatePublishTopic(options clientOptions, topic, topicInput string) error {
	if !options.publishTopicsSet {
		return nil
	}
	if slices.Contains(options.publishTopics, topic) {
		return nil
	}
	return fmt.Errorf("topic %q derived from input %q was not listed in WithPublishTopics; listed topics: %v", topic, topicInput, options.publishTopics)
}

func priorityHint(priority Priority) uint8 {
	switch priority {
	case PriorityHigh:
		return 1
	case PriorityLow:
		return 2
	default:
		return 0
	}
}

func sourceEnvironment(source string) string {
	env := strings.TrimPrefix(source, "/")
	if index := strings.IndexByte(env, '/'); index >= 0 {
		env = env[:index]
	}
	return env
}

func publishEntryPoint(source, topic string, priority Priority) string {
	return "brokerkit." + sourceEnvironment(source) + "." + topic + "." + priority.String()
}

// isFanoutEntryPoint reports whether a publish entry point is declared as a
// fan-out exchange under the given effective capability set.
//
// This is the one place that decision is made, and both the publish path
// (buildOutbound, deciding OutboundMessage.EntryPoint) and the topology-declare
// path (publisherTopologySpec, deciding whether to declare an exchange or a
// plain destination) call it with the same effective value. Computing the
// same boolean twice from two independent reads would let a publish be
// marked as an entry point on a capability set where the exchange was never
// declared; funnelling both decisions through one function on one value
// makes that divergence structurally impossible rather than merely unlikely.
func isFanoutEntryPoint(effective driver.Capabilities) bool {
	return effective.Fanout == driver.FanoutAtPublish
}

func publisherTopologySpec(effective driver.Capabilities, source string, topics []string, priorities []Priority) driver.TopologySpec {
	result := driver.TopologySpec{Effective: effective}
	for _, topic := range topics {
		for _, priority := range priorities {
			entryPoint := publishEntryPoint(source, topic, priority)
			if isFanoutEntryPoint(effective) {
				result.Exchanges = append(result.Exchanges, driver.ExchangeSpec{Name: entryPoint, Kind: "fanout", Durable: true})
			} else {
				result.Destinations = append(result.Destinations, driver.DestinationSpec{Name: entryPoint, Kind: driver.DestMain, Durable: true})
			}
		}
	}
	return result
}

func newEventID(now time.Time) (string, error) {
	var raw [16]byte
	if _, err := cryptorand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate event id: %w", err)
	}
	var timestamp [8]byte
	binary.BigEndian.PutUint64(timestamp[:], uint64(now.UnixMilli()))
	copy(raw[:6], timestamp[2:])
	raw[6] = (raw[6] & 0x0f) | 0x70
	raw[8] = (raw[8] & 0x3f) | 0x80
	var buf [36]byte
	hex.Encode(buf[0:8], raw[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], raw[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], raw[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], raw[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:36], raw[10:16])
	return string(buf[:]), nil
}

func eventID(event *Event) string {
	if event == nil {
		return ""
	}
	return event.envelope.ID
}
