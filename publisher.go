package brokerkit

import (
	"cmp"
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
	contentType    string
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

// WithContentType encodes this message with the codec registered for
// contentType through WithCodec, instead of the client's publishing codec. The
// value must equal the codec's ContentType exactly. Publishing fails when no
// codec is registered for it, and an empty value keeps the client's codec.
func WithContentType(contentType string) PublishOption {
	return publishOption(func(options *publishOptions) error { options.contentType = contentType; return nil })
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
	c := p.client

	// Close is a barrier: a publish admitted here is counted as in flight for
	// Close's idle wait for the rest of this call, however long buildOutbound's
	// caller-supplied codec work takes. The connection's incarnation is read in
	// the same section, so the producer admission later re-checks the claim of
	// the connection this publish was admitted on.
	c.mu.Lock()
	if err := c.admit(workPublishEntry, 0); err != nil {
		c.mu.Unlock()
		return err
	}
	epoch, effective := c.current.epoch, c.effective
	beginPublish(c)
	c.mu.Unlock()
	defer endPublish(c)

	if c.observer == nil {
		_, err := c.publishAdmitted(ctx, ctx, epoch, effective, messages, results)
		return err
	}
	// The observer runs only after c.mu is released, because recording a panic in
	// it takes c.mu.
	observeCtx, token := c.observeStart(ctx, StartEvent{
		Kind:      ObserverPublish,
		At:        c.options.clock.Now(),
		Route:     PublishRoutePrimary,
		BatchSize: len(messages),
	})
	guard := c.newObserverGuard(ObserverPublish, token)
	defer guard.abandon()
	fields, err := c.publishAdmitted(ctx, observeCtx, epoch, effective, messages, results)
	finishPrimaryPublish(&guard, fields, err, results)
	return err
}

// publishAdmitted builds and sends one admitted batch and fills results. The
// returned fields are zero when a message could not be built.
func (c *Client) publishAdmitted(ctx, observeCtx context.Context, epoch uint64, effective driver.Capabilities, messages []Message, results []MessageResult) (primaryPublishFields, error) {
	var single [1]driver.OutboundMessage
	outbound := single[:]
	if len(messages) > 1 {
		outbound = make([]driver.OutboundMessage, len(messages))
	}
	headerMaxBytes := effectiveHeaderLimit(c.config.Codec.MaxHeaderBytes, effective.MaxHeaderBytes)
	maxBodyBytes := c.config.Codec.MaxBodyBytes
	var fields primaryPublishFields
	for i, message := range messages {
		built, id, err := c.buildOutbound(ctx, observeCtx, effective, headerMaxBytes, message, &fields)
		// This limit applies only to a publish this call originated. The SDK's
		// retry and dead-letter republishes carry an already accepted body
		// forward and are exempt: refusing them would lose the message.
		if err == nil && maxBodyBytes > 0 && len(built.Body) > maxBodyBytes {
			err = fmt.Errorf("body exceeds codec.maxBodyBytes (%d)", maxBodyBytes)
		}
		if err != nil {
			clear(results)
			return primaryPublishFields{}, fmt.Errorf("brokerkit: message %d: %w", i, err)
		}
		outbound[i] = built
		results[i].ID = id
	}

	// The call is already counted in Close's idle wait, so the lifecycle may
	// have moved to Draining by now; only a closed client or a failed or
	// replaced connection stops it here. The producer teardown cannot: it is set
	// only once no publish is in flight, and this one was counted before this
	// check. Counting it later would lose that guarantee.
	shared := c.sharedProducer(ctx, workPublish, epoch, nil)
	if shared.refused != nil {
		clear(results)
		return fields, shared.refused
	}
	if shared.buildErr != nil {
		clear(results)
		warnUnclassifiedWithContext(c.options.logger, observeCtx, shared.buildErr)
		requestReconnectIfDown(ctx, c, shared.buildErr, epoch)
		return fields, fmt.Errorf("brokerkit: create publisher: %w", shared.buildErr)
	}
	err := shared.producer.Publish(ctx, outbound...)
	if err == nil {
		return fields, nil
	}
	warnPublishError(c.options.logger, observeCtx, err)
	requestReconnectIfDown(ctx, c, err, epoch)
	if partial, ok := errors.AsType[*driver.PublishError](err); ok && len(partial.Failed) > 0 {
		if failedIndexesInRange(partial.Failed, len(results)) {
			for index, cause := range partial.Failed {
				if cause == nil {
					// The driver listed the message as failed without saying
					// why; it still failed, so it must not read as published.
					cause = errPublishFailedWithoutCause
				}
				results[index] = MessageResult{Err: cause}
			}
			return fields, nil
		}
		// A failure the report cannot place on a message leaves no way to tell
		// which messages were published, so the whole batch reads as failed.
		err = fmt.Errorf("brokerkit: the driver reported a failed message outside the batch: %w", err)
	}
	for i := range results {
		results[i] = MessageResult{Err: err}
	}
	return fields, err
}

// finishPrimaryPublish keeps raw application errors outside the observer
// boundary: the event carries the class of err, or of the first message that
// failed when the call itself succeeded.
func finishPrimaryPublish(guard *observerFinishGuard, fields primaryPublishFields, err error, results []MessageResult) {
	event := FinishEvent{Outcome: ObserverOutcomeOK, Results: make([]ObserverMessageResult, len(results))}
	for i, result := range results {
		event.Results[i] = ObserverMessageResult{ID: result.ID, ErrorClass: errorClassOf(result.Err)}
		if err == nil {
			err = result.Err
		}
	}
	if err != nil {
		event.Outcome, event.ErrorClass = ObserverOutcomeError, errorClassOf(err)
	}
	if !fields.topicMixed {
		event.Topic = fields.topic
	}
	if fields.set && !fields.priorityMixed {
		event.Priority, event.PriorityKnown = fields.priority, true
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
	if !f.set {
		f.topic = topic
		f.priority = priority
		f.set = true
		return
	}
	f.topicMixed = f.topicMixed || f.topic != topic
	f.priorityMixed = f.priorityMixed || f.priority != priority
}

func (c *Client) buildOutbound(ctx, observeCtx context.Context, effective driver.Capabilities, headerMaxBytes int, message Message, fields *primaryPublishFields) (driver.OutboundMessage, string, error) {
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
	options := &c.options
	now := options.clock.Now().UTC()
	id, err := newEventID(now)
	if err != nil {
		return driver.OutboundMessage{}, "", err
	}
	payloadCodec := options.codec
	if publish.contentType != "" {
		selected, ok := options.codecsByContentType[publish.contentType]
		if !ok {
			return driver.OutboundMessage{}, "", fmt.Errorf("WithContentType: no codec registered for %q", publish.contentType)
		}
		payloadCodec = selected
	}
	body, err := payloadCodec.Encode(message.Payload)
	if err != nil {
		return driver.OutboundMessage{}, "", fmt.Errorf("encode payload: %w", err)
	}
	if body == nil {
		// Kafka stores a nil body as a null value, which deletes the key on a
		// compacted topic. An event is never a delete, whatever the codec returned.
		body = []byte{}
	}
	topicInput := cmp.Or(publish.topic, message.EventType)
	topic := topicFor(topicInput)
	if err := validatePublishTopic(options, topic, topicInput); err != nil {
		return driver.OutboundMessage{}, "", err
	}
	fields.record(topic, publish.priority)
	partitionKey := cmp.Or(publish.key, publish.subject, id)
	envelope := Envelope{
		SpecVersion:     "1.0",
		ID:              id,
		Source:          c.source,
		Type:            message.EventType,
		Time:            now,
		DataContentType: payloadCodec.ContentType(),
		Subject:         publish.subject,
		IdempotencyKey:  cmp.Or(publish.idempotencyKey, id),
		Priority:        publish.priority,
		Attempt:         1,
		CorrelationID:   publish.correlationID,
		Producer:        c.producer,
		PartitionKey:    publish.key,
		Expiry:          publish.expiry,
		MaxAttempts:     publish.maxAttempts,
		Extensions:      publish.headers,
	}
	if publish.causedBy != nil {
		envelope.CausationID = publish.causedBy.ID()
		if publish.correlationID == "" {
			envelope.CorrelationID = cmp.Or(publish.causedBy.envelope.CorrelationID, publish.causedBy.ID())
		}
		envelope.TraceParent = publish.causedBy.envelope.TraceParent
		envelope.TraceState = publish.causedBy.envelope.TraceState
	}
	// The message_built stage covers trace injection and header encoding.
	var guard observerFinishGuard
	var finish FinishEvent
	entryPoint := publishEntryPoint(c.source, topic, publish.priority)
	if c.observer != nil {
		correlationID := cmp.Or(envelope.CorrelationID, id)
		var token Token
		observeCtx, token = c.observeStart(observeCtx, StartEvent{
			Kind:          ObserverMessageBuilt,
			At:            options.clock.Now(),
			Topic:         topic,
			Destination:   entryPoint,
			MessageID:     id,
			EventType:     message.EventType,
			Priority:      publish.priority,
			Attempt:       1,
			CorrelationID: correlationID,
		})
		finish = FinishEvent{
			Outcome:       ObserverOutcomeOK,
			Topic:         topic,
			Destination:   entryPoint,
			MessageID:     id,
			EventType:     message.EventType,
			Priority:      publish.priority,
			PriorityKnown: true,
			Attempt:       1,
			CorrelationID: correlationID,
		}
		guard = c.newObserverGuard(ObserverMessageBuilt, token)
		defer guard.abandon()
	}
	if c.traceInjector != nil {
		traceParent, traceState := c.injectTrace(observeCtx)
		if traceParent != "" {
			envelope.TraceParent = traceParent
			envelope.TraceState = traceState
		}
	}
	headers, err := envelope.encode(headerMaxBytes)
	if err != nil {
		finish.Outcome, finish.ErrorClass = ObserverOutcomeError, errorClassOf(err)
	}
	guard.finishWith(finish) // no-op without an observer
	if err != nil {
		return driver.OutboundMessage{}, "", err
	}
	return driver.OutboundMessage{
		Destination: entryPoint,
		EntryPoint:  isFanoutEntryPoint(effective),
		Key:         []byte(partitionKey),
		Headers:     headers.driverHeaders(),
		Body:        body,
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

func validatePublishTopic(options *clientOptions, topic, topicInput string) error {
	if !options.publishTopicsSet {
		return nil
	}
	if slices.Contains(options.publishTopics, topic) {
		return nil
	}
	return fmt.Errorf("topic %q derived from input %q was not listed in WithPublishTopics; listed topics: %v", topic, topicInput, options.publishTopics)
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
