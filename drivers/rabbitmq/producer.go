package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/wire"
)

// publishChannelCount sets the number of shared confirm-mode channels per producer
// to keep quorum queue commit pipelines saturated under high offered load.
const publishChannelCount = 16

type publishChannel struct {
	channel *amqp.Channel
	watcher *publishWatcher
	// writing admits one segment writer, so a socket the broker stopped reading
	// holds at most one abandoned goroutine per channel.
	writing chan struct{}
}

type producer struct {
	conn    *conn
	next    atomic.Uint64
	opening [publishChannelCount]chan struct{} // per-slot open token; channel so waits honor ctx

	mu       sync.Mutex
	closed   bool
	channels [publishChannelCount]*publishChannel
	active   int
	idle     chan struct{}
}

var _ driver.Producer = (*producer)(nil)

func newProducer(ctx context.Context, conn *conn, cfg driver.ProducerConfig) (*producer, error) {
	_ = cfg
	p := &producer{conn: conn}
	for slot := range p.opening {
		p.opening[slot] = make(chan struct{}, 1)
	}
	channel, err := p.openChannel(ctx)
	if err != nil {
		return nil, err
	}
	p.channels[0] = channel
	return p, nil
}

func (p *producer) openChannel(ctx context.Context) (*publishChannel, error) {
	if err := p.conn.awaitUnblocked(ctx); err != nil {
		return nil, classify("producer", driver.KindTransient, err)
	}
	raw, err := p.conn.openChannel(ctx)
	if err != nil {
		return nil, classifyAMQP("producer", driver.KindTransient, err)
	}
	confirming := make(chan error, 1)
	if !p.conn.startDetached(func() { confirming <- raw.Confirm(false) }) {
		return nil, classify("producer", driver.KindTransient, amqp.ErrClosed)
	}
	select {
	case err = <-confirming:
	case <-ctx.Done():
		p.conn.startChannelClose(raw)
		return nil, classify("producer", driver.KindTransient, p.conn.deadlineError(ctx))
	}
	if err != nil {
		_ = p.conn.awaitChannelClose(ctx, p.conn.startChannelClose(raw))
		return nil, classifyAMQP("producer", driver.KindFatal, err)
	}
	returns := raw.NotifyReturn(make(chan amqp.Return, 16))
	closes := raw.NotifyClose(make(chan *amqp.Error, 1))
	return &publishChannel{channel: raw, watcher: startPublishWatcher(p.conn, returns, closes), writing: make(chan struct{}, 1)}, nil
}

// Publish sends messages in argument order and waits for broker confirmations.
func (p *producer) Publish(ctx context.Context, msgs ...driver.OutboundMessage) error {
	if err := ctx.Err(); err != nil {
		return classify("publish", driver.KindTransient, err)
	}
	if len(msgs) == 0 {
		return nil
	}
	if raw := p.conn.publishFault.Swap(0); raw != 0 {
		kind := driver.Kind(raw - 1)
		failed := make(map[int]error, len(msgs))
		for index := range msgs {
			failed[index] = classify("publish", kind, errors.New("injected publish fault"))
		}
		return &driver.PublishError{Failed: failed}
	}
	if !p.enter() {
		return classify("publish", driver.KindTransient, amqp.ErrClosed)
	}
	defer p.exit()

	failed := make(map[int]error)
	for base := 0; base < len(msgs); {
		consumed, err := p.publishSegment(ctx, msgs, base, failed)
		base += consumed
		if err != nil {
			for index := base; index < len(msgs); index++ {
				if _, decided := failed[index]; !decided {
					failed[index] = err
				}
			}
			break
		}
	}
	if len(failed) != 0 {
		return &driver.PublishError{Failed: failed}
	}
	return nil
}

func (p *producer) enter() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.active++
	if p.active == 1 {
		p.idle = make(chan struct{})
	}
	return true
}

func (p *producer) exit() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.active--
	if p.active == 0 {
		close(p.idle)
		p.idle = nil
	}
}

type outboundMessage struct {
	index      int
	exchange   string
	routingKey string
	publishing amqp.Publishing
	confirm    publishConfirmation
}

type publishConfirmation interface {
	Done() <-chan struct{}
	Acked() bool
	WaitContext(ctx context.Context) (bool, error)
}

const (
	maxRepublishes     = 8
	maxSegmentMessages = 4096
)

// publishSegment encodes up to maxSegmentMessages with distinct MessageIds so
// basic.return can attribute each return unambiguously, preserving per-call order.
func (p *producer) publishSegment(ctx context.Context, msgs []driver.OutboundMessage, base int, failed map[int]error) (int, error) {
	var pending []outboundMessage
	seen := make(map[string]struct{})
	consumed := 0
	for offset, message := range msgs[base:] {
		publishing, err := amqpPublishing(message)
		if err != nil {
			failed[base+offset] = err
			consumed = offset + 1
			continue
		}
		if _, repeated := seen[publishing.MessageId]; repeated || len(pending) == maxSegmentMessages {
			break
		}
		seen[publishing.MessageId] = struct{}{}
		exchange, routingKey, expiration := p.target(message)
		publishing.Expiration = expiration
		pending = append(pending, outboundMessage{
			index:      base + offset,
			exchange:   exchange,
			routingKey: routingKey,
			publishing: publishing,
		})
		consumed = offset + 1
	}

	for attempt := 0; len(pending) != 0; attempt++ {
		if attempt > maxRepublishes {
			err := classify("publish", driver.KindTransient, amqp.ErrClosed)
			failAll(pending, err, failed)
			return consumed, err
		}
		channel, err := p.reserve(ctx, messageIDs(pending))
		if err != nil {
			failAll(pending, err, failed)
			return consumed, err
		}
		result := p.write(ctx, channel, pending)
		outcome := p.decide(ctx, channel, pending[:result.written], pending[result.written:], result, failed)
		if outcome.err != nil {
			return consumed, outcome.err
		}
		pending = outcome.republish
	}
	return consumed, nil
}

func messageIDs(messages []outboundMessage) []string {
	ids := make([]string, len(messages))
	for index, message := range messages {
		ids[index] = message.publishing.MessageId
	}
	return ids
}

func failAll(messages []outboundMessage, err error, failed map[int]error) {
	for _, message := range messages {
		failed[message.index] = err
	}
}

type writeResult struct {
	written int
	err     error
	// abandoned means the writer still owns the unwritten messages: it may be
	// blocked inside the socket write of the first one.
	abandoned bool
}

// write sends segment in order and returns when ctx ends even if the socket write
// is stuck, because amqp091 cannot interrupt one without closing the connection.
func (p *producer) write(ctx context.Context, channel *publishChannel, segment []outboundMessage) writeResult {
	return p.writeWith(ctx, channel, segment, func(item outboundMessage) (publishConfirmation, error) {
		return channel.channel.PublishWithDeferredConfirmWithContext(ctx, item.exchange, item.routingKey, true, false, item.publishing)
	})
}

func (p *producer) writeWith(ctx context.Context, channel *publishChannel, segment []outboundMessage, send func(outboundMessage) (publishConfirmation, error)) writeResult {
	select {
	case channel.writing <- struct{}{}:
	case <-ctx.Done():
		return writeResult{err: classify("publish", driver.KindTransient, p.conn.deadlineError(ctx))}
	}
	w := &segmentWriter{confirms: make([]publishConfirmation, len(segment)), done: make(chan struct{})}
	items := slices.Clone(segment)
	started := p.conn.startDetached(func() {
		err := w.run(ctx, p.conn, items, send)
		<-channel.writing
		if w.finish(err) {
			return
		}
		// The caller left. Its ids stay reserved until no late return can carry them.
		for _, confirm := range w.confirms[w.left:w.written] {
			<-confirm.Done()
		}
		channel.watcher.release(messageIDs(items[w.left:]))
	})
	if !started {
		<-channel.writing
		return writeResult{err: classify("publish", driver.KindTransient, amqp.ErrClosed)}
	}
	select {
	case <-w.done:
	case <-ctx.Done():
	}
	written, abandoned := w.leave()
	for index := range segment[:written] {
		segment[index].confirm = w.confirms[index]
	}
	if abandoned {
		return writeResult{written: written, abandoned: true, err: classify("publish", driver.KindTransient, p.conn.deadlineError(ctx))}
	}
	return writeResult{written: written, err: w.err}
}

// segmentWriter hands a segment's confirms from the writing goroutine to its
// caller. Whichever of finish and leave runs first decides who releases the rest.
type segmentWriter struct {
	confirms []publishConfirmation
	done     chan struct{}

	mu       sync.Mutex
	written  int
	left     int
	finished bool
	gone     bool
	err      error
}

func (w *segmentWriter) run(ctx context.Context, c *conn, items []outboundMessage, send func(outboundMessage) (publishConfirmation, error)) error {
	for index, item := range items {
		// Gate each message because PublishWithDeferredConfirmWithContext only checks ctx on entry.
		if err := c.awaitUnblocked(ctx); err != nil {
			return classify("publish", driver.KindTransient, err)
		}
		confirm, err := send(item)
		if err != nil {
			return classifyAMQP("publish", driver.KindTransient, err)
		}
		w.mu.Lock()
		w.confirms[index] = confirm
		w.written++
		w.mu.Unlock()
	}
	return nil
}

func (w *segmentWriter) finish(err error) (callerWaiting bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.gone {
		return false
	}
	w.finished, w.err = true, err
	close(w.done)
	return true
}

func (w *segmentWriter) leave() (written int, abandoned bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.finished {
		return w.written, false
	}
	w.gone, w.left = true, w.written
	return w.written, true
}

type segmentOutcome struct {
	republish []outboundMessage
	err       error
}

// decide awaits confirms, settles resolved ids with the watcher, and classifies outcomes.
// Undecided tail messages are republished on another channel only when the close blames
// a named cause belonging to another caller's message.
func (p *producer) decide(ctx context.Context, channel *publishChannel, written, unwritten []outboundMessage, result writeResult, failed map[int]error) segmentOutcome {
	writeErr := result.err
	var waitErr error
	resolved := make([]bool, len(written))
	acked := make([]bool, len(written))
	var settled, unresolvedIDs []string
	var unresolved []publishConfirmation
	for index, item := range written {
		if waitErr == nil {
			ok, err := item.confirm.WaitContext(ctx)
			if err == nil {
				resolved[index], acked[index] = true, ok
				settled = append(settled, item.publishing.MessageId)
				continue
			}
			waitErr = classify("publish", driver.KindTransient, err)
		}
		select {
		case <-item.confirm.Done():
			resolved[index], acked[index] = true, item.confirm.Acked()
			settled = append(settled, item.publishing.MessageId)
		default:
			unresolvedIDs = append(unresolvedIDs, item.publishing.MessageId)
			unresolved = append(unresolved, item.confirm)
		}
	}
	if (waitErr != nil && writeErr != nil) || result.abandoned {
		waitErr = writeErr
	}
	if !result.abandoned {
		settled = append(settled, messageIDs(unwritten)...)
	}
	// Wait for the close notification before settling so the watcher reports the close reason.
	if errors.Is(writeErr, amqp.ErrClosed) {
		select {
		case <-channel.watcher.shut:
		case <-ctx.Done():
		}
	}
	var reply watcherReply
	if len(settled) != 0 {
		reply = channel.watcher.settle(settled)
	}
	if len(unresolved) != 0 {
		channel.releaseWhenResolved(p.conn, unresolvedIDs, unresolved)
	}

	var undecided []outboundMessage
	republishable := true
	for index, item := range written {
		switch {
		case !resolved[index]:
			failed[item.index] = waitErr
		case acked[index]:
			if len(undecided) != 0 {
				republishable = false
			}
			if returnedErr, ok := reply.returned[item.publishing.MessageId]; ok {
				failed[item.index] = parkingFailure(item.routingKey, p.conn.queueKind, returnedErr)
			}
		case reply.closed:
			undecided = append(undecided, item)
		default:
			failed[item.index] = classify("publish", driver.KindTransient, errors.New("rabbitmq: publisher confirm was negative"))
		}
	}
	if waitErr != nil {
		failAll(undecided, waitErr, failed)
		failAll(unwritten, waitErr, failed)
		return segmentOutcome{err: waitErr}
	}
	if !reply.closed {
		failAll(unwritten, writeErr, failed)
		return segmentOutcome{err: writeErr}
	}

	undecided = append(undecided, unwritten...)
	if len(undecided) == 0 {
		return segmentOutcome{}
	}
	blamed, named := closeBlame(reply.closeErr)
	if !named {
		// Unmatched 403 on a multi-message or shared channel cannot pin blame to one
		// culprit, so republish bystanders safely instead of falsely failing with KindPermission.
		if kind, ok := driver.Classify(reply.closeErr); ok && kind == driver.KindPermission &&
			(len(undecided) > 1 || reply.shared) {
			if republishable {
				return segmentOutcome{republish: undecided}
			}
			lost := classify("publish", driver.KindTransient, amqp.ErrClosed)
			failAll(undecided, lost, failed)
			return segmentOutcome{err: lost}
		}
		failAll(undecided, reply.closeErr, failed)
		return segmentOutcome{err: reply.closeErr}
	}
	culprit := slices.ContainsFunc(undecided, blamed)
	if !culprit && republishable {
		return segmentOutcome{republish: undecided}
	}
	lost := classify("publish", driver.KindTransient, amqp.ErrClosed)
	for _, item := range undecided {
		if blamed(item) {
			failed[item.index] = reply.closeErr
			continue
		}
		failed[item.index] = lost
	}
	return segmentOutcome{err: lost}
}

// releaseWhenResolved holds abandoned ids until their confirms resolve so a delayed
// basic.return cannot be misattributed to a later caller reusing the same MessageId.
func (c *publishChannel) releaseWhenResolved(conn *conn, ids []string, confirms []publishConfirmation) {
	work := func() {
		for _, confirm := range confirms {
			<-confirm.Done()
		}
		c.watcher.release(ids)
	}
	if !conn.startDetached(work) {
		work()
	}
}

func (p *producer) reserve(ctx context.Context, ids []string) (*publishChannel, error) {
	start := p.next.Add(1)
	deadRounds := 0
	for {
		var busy <-chan struct{}
		var openErr error
		for offset := range uint64(publishChannelCount) {
			slot := int((start + offset) % publishChannelCount)
			channel, err := p.channelIn(ctx, slot)
			if err != nil {
				openErr = err
				continue
			}
			held, live := channel.watcher.register(ids)
			if !live {
				p.retire(slot, channel)
				continue
			}
			if held == nil {
				return channel, nil
			}
			if busy == nil {
				busy = held
			}
		}
		if busy == nil {
			if openErr != nil {
				return nil, openErr
			}
			deadRounds++
			if deadRounds > 1 {
				return nil, classify("publish", driver.KindTransient, amqp.ErrClosed)
			}
			continue
		}
		select {
		case <-busy:
		case <-ctx.Done():
			return nil, classify("publish", driver.KindTransient, ctx.Err())
		}
	}
}

func (p *producer) channelIn(ctx context.Context, slot int) (*publishChannel, error) {
	if channel, closed := p.slotChannel(slot); closed {
		return nil, classify("publish", driver.KindTransient, amqp.ErrClosed)
	} else if channel != nil {
		return channel, nil
	}
	select {
	case p.opening[slot] <- struct{}{}:
	case <-ctx.Done():
		return nil, classify("publish", driver.KindTransient, ctx.Err())
	}
	defer func() { <-p.opening[slot] }()
	if channel, closed := p.slotChannel(slot); closed {
		return nil, classify("publish", driver.KindTransient, amqp.ErrClosed)
	} else if channel != nil {
		return channel, nil
	}
	fresh, err := p.openChannel(ctx)
	if err != nil {
		return nil, err
	}
	// Re-check closed under mu so a channel opened concurrently with Close cannot leak.
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = p.conn.awaitChannelClose(ctx, p.conn.startChannelClose(fresh.channel))
		return nil, classify("publish", driver.KindTransient, amqp.ErrClosed)
	}
	p.channels[slot] = fresh
	p.mu.Unlock()
	return fresh, nil
}

func (p *producer) slotChannel(slot int) (channel *publishChannel, closed bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, true
	}
	return p.channels[slot], false
}

func (p *producer) retire(slot int, channel *publishChannel) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.channels[slot] == channel {
		p.channels[slot] = nil
	}
}

// closeBlame identifies messages blamed by a size-refusal 406, a missing-exchange 404,
// or an exchange/queue ACCESS_REFUSED 403.
func closeBlame(closeErr error) (blamed func(outboundMessage) bool, named bool) {
	if limit, refused := sizeRefusalLimit(closeErr); refused {
		return func(message outboundMessage) bool { return len(message.publishing.Body) > limit }, true
	}
	amqpErr, ok := errors.AsType[*amqp.Error](closeErr)
	if !ok {
		return nil, false
	}
	switch {
	case amqpErr.Code == amqp.NotFound && strings.HasPrefix(amqpErr.Reason, missingExchangePrefix):
		return func(message outboundMessage) bool {
			return message.exchange != "" && strings.HasPrefix(amqpErr.Reason, missingExchangePrefix+message.exchange+"' in vhost '")
		}, true
	case amqpErr.Code == amqp.AccessRefused && strings.HasPrefix(amqpErr.Reason, refusedExchangePrefix):
		return func(message outboundMessage) bool {
			return message.exchange != "" && strings.HasPrefix(amqpErr.Reason, refusedExchangePrefix+message.exchange+"' in vhost '")
		}, true
	case amqpErr.Code == amqp.AccessRefused && strings.HasPrefix(amqpErr.Reason, refusedQueuePrefix):
		return func(message outboundMessage) bool {
			return message.exchange == "" && message.routingKey != "" && strings.HasPrefix(amqpErr.Reason, refusedQueuePrefix+message.routingKey+"' in vhost '")
		}, true
	}
	return nil, false
}

const (
	missingExchangePrefix = "NOT_FOUND - no exchange '"
	refusedExchangePrefix = "ACCESS_REFUSED - access to exchange '"
	refusedQueuePrefix    = "ACCESS_REFUSED - access to queue '"
)

func (p *producer) target(message driver.OutboundMessage) (exchange, routingKey, expiration string) {
	p.conn.mu.RLock()
	delay, isDeferred := p.conn.deferred[message.Destination]
	p.conn.mu.RUnlock()
	if isDeferred {
		return "", parkQueueName(message.Destination), strconv.FormatInt(parkDelayMillis(delay), 10)
	}
	if message.EntryPoint {
		return message.Destination, "", ""
	}
	return "", message.Destination, ""
}

const (
	maxParkDelayMillis  int64 = 2147483647
	parkingSuffix             = ".park"
	maxShortStringBytes       = 255
)

func returnedPublishError(returned amqp.Return) error {
	reason := fmt.Errorf("rabbitmq: publish returned by broker: %d %s", returned.ReplyCode, returned.ReplyText)
	if returned.ReplyCode == 312 {
		return classify("publish", driver.KindNotFound, errors.Join(driver.ErrDestinationMissing, reason))
	}
	return classify("publish", driver.KindFatal, reason)
}

func parkingFailure(routingKey string, kind queueKind, err error) error {
	destination, isParking := parkQueueParts(routingKey)
	if !isParking || !errors.Is(err, driver.ErrDestinationMissing) {
		return err
	}
	return fmt.Errorf(
		"rabbitmq: parking destination %q is missing: a delayed or retried message is parked there"+
			" until its delay expires, so the adapter declares the queue durable under TopologyDeclare"+
			" and requires it under TopologyVerify, and under TopologyNone the operator provisions it"+
			" with the declare arguments %s: %w",
		routingKey, declareArgumentsText(parkArguments(destination, kind)), err,
	)
}

func declareArgumentsText(args amqp.Table) string {
	keys := slices.Sorted(maps.Keys(args))
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		if text, ok := args[key].(string); ok {
			parts = append(parts, key+"="+strconv.Quote(text))
			continue
		}
		parts = append(parts, fmt.Sprintf("%s=%v", key, args[key]))
	}
	return strings.Join(parts, ", ")
}

func amqpPublishing(message driver.OutboundMessage) (amqp.Publishing, error) {
	headers := make(amqp.Table, len(message.Headers)+1)
	publishing := amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		Headers:      headers,
		// An abandoned write can still read the body after Publish returns it to the caller.
		Body: slices.Clone(message.Body),
	}
	// Stored outside cloudEvents: so the transport key does not surface as a portable header.
	if len(message.Key) > 0 {
		headers[partitionKeyHeader] = string(message.Key)
	}
	for _, header := range message.Headers {
		value := string(header.Value)
		switch header.Key {
		case wire.ID:
			publishing.MessageId = value
			headers["cloudEvents:id"] = value
		case wire.Time:
			parsed, err := time.Parse(time.RFC3339Nano, value)
			if err != nil {
				return amqp.Publishing{}, classify("publish", driver.KindFatal,
					fmt.Errorf("invalid time header: %w", err))
			}
			publishing.Timestamp = parsed
			headers["cloudEvents:time"] = value
		case wire.Type:
			publishing.Type = value
			headers["cloudEvents:type"] = value
		case wire.DataContentType:
			publishing.ContentType = value
		case wire.CorrelationID:
			publishing.CorrelationId = value
		default:
			key := "cloudEvents:" + header.Key
			if len(key) > maxShortStringBytes {
				return amqp.Publishing{}, classify("publish", driver.KindTooLarge,
					fmt.Errorf("header key is %d bytes, over the AMQP short-string limit of %d",
						len(key), maxShortStringBytes))
			}
			headers[key] = value
		}
	}
	// Reject oversized AMQP short-string properties before writing; amqp091-go otherwise
	// drops the entire connection mid-frame during header serialization.
	for _, property := range [...]struct{ name, value string }{
		{"CorrelationId", publishing.CorrelationId},
		{"MessageId", publishing.MessageId},
		{"Type", publishing.Type},
		{"ContentType", publishing.ContentType},
	} {
		if len(property.value) > maxShortStringBytes {
			return amqp.Publishing{}, classify("publish", driver.KindTooLarge,
				fmt.Errorf("property %s is %d bytes, over the AMQP short-string limit of %d",
					property.name, len(property.value), maxShortStringBytes))
		}
	}
	return publishing, nil
}

// Close stops new publishes, waits for active work, and closes the producer's channels.
func (p *producer) Close(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("producer.close", driver.KindTransient, err)
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	idle := p.idle
	p.mu.Unlock()

	if idle != nil {
		select {
		case <-idle:
		case <-ctx.Done():
		}
	}
	closes := p.startChannelCloses()
	p.conn.removeProducer(p)

	var failures []error
	for _, done := range closes {
		if err := p.conn.awaitChannelClose(ctx, done); err != nil && !errors.Is(err, amqp.ErrClosed) {
			failures = append(failures, err)
		}
	}
	if err := errors.Join(failures...); err != nil {
		return classifyAMQP("producer.close", driver.KindTransient, err)
	}
	return nil
}

func (p *producer) startChannelCloses() []<-chan error {
	p.mu.Lock()
	var channels []*publishChannel
	for slot, channel := range p.channels {
		if channel != nil {
			channels = append(channels, channel)
			p.channels[slot] = nil
		}
	}
	p.mu.Unlock()
	closes := make([]<-chan error, 0, len(channels))
	for _, channel := range channels {
		closes = append(closes, p.conn.startChannelClose(channel.channel))
	}
	return closes
}
