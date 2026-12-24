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

// publishChannelCount sets the number of shared confirm-mode channels per producer to keep quorum
// queue commit pipelines saturated under high offered load. The broker works through each channel's
// publishes in order. At 100k offered messages per second against one quorum queue, 16 channels
// published about 45k per second and 4 about 32k. Below saturation the two measured the same. The
// count does not bound the messages in flight, because calls share channels. A slot opens its
// channel on first use.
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

	// mu guards the fields below and is never held across a broker round trip. idle closes when
	// active returns to zero, which is what Close waits for.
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
	// Open the first channel now, so a connection that cannot provide a confirm-mode channel fails
	// here and not at the first publish.
	channel, err := p.openChannel(ctx)
	if err != nil {
		return nil, err
	}
	p.channels[0] = channel
	return p, nil
}

// openChannel waits out a known block first, because a blocking broker does not answer Confirm. It
// registers no confirmation listener: each publish waits on its own DeferredConfirmation, and a
// listener nobody reads would stall the client's frame reader.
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
// Concurrent calls may overlap; each keeps the order of its own messages.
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

// maxRepublishes bounds how often other calls' messages may close the channel under one segment
// before it fails transient.
//
// maxSegmentMessages bounds memory: a segment encodes every message, about 3 KiB each plus a copy
// of the body, before it writes the first. The cost is one confirm round trip per 4096 messages.
const (
	maxRepublishes     = 8
	maxSegmentMessages = 4096
)

// publishSegment encodes up to maxSegmentMessages with distinct MessageIds so
// basic.return can attribute each return unambiguously, preserving per-call order. The next segment
// starts only after this one is decided, so the order holds even when it uses another channel. The
// core stamps a unique id on every message, so its calls split only at the size bound. Messages
// without an id go one per segment.
//
// It returns how many messages it consumed. An error means nothing after those was published, and
// the caller fails the rest with it.
func (p *producer) publishSegment(ctx context.Context, msgs []driver.OutboundMessage, base int, failed map[int]error) (int, error) {
	var pending []outboundMessage
	seen := make(map[string]struct{})
	consumed := 0
	for offset, message := range msgs[base:] {
		publishing, err := amqpPublishing(message)
		if err != nil {
			// Only this message fails; the ones around it still publish.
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

// run stops at the first message that does not go out. Skipping it would put the later ones on the
// broker ahead of it.
func (w *segmentWriter) run(ctx context.Context, c *conn, items []outboundMessage, send func(outboundMessage) (publishConfirmation, error)) error {
	for index, item := range items {
		// Gate each message because PublishWithDeferredConfirmWithContext only checks ctx on entry.
		// A batch that began before an alarm must not keep writing into it. Waiting for the unblock
		// also avoids the retry storm that failing every publish during an alarm would cause.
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
//
// A confirm that resolves without an ack on a closed channel is undecided, not refused: when a
// channel shuts down, the client resolves every confirm it still holds as not acked. Acks it had
// read before that are already resolved.
//
// Undecided messages, with the unwritten ones behind them, are republished on another channel only
// when the close names a cause that belongs to another caller's message, or is a permission refusal
// that cannot be pinned on this one. A republished message may already have reached the queue. That
// duplicate is allowed by at-least-once and is the same one a retrying caller would make. They must
// be the tail of what was written: republishing one behind an acked message would reorder the call.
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
	// Prefer the write's error: it can name the broker block that holds up the messages in flight too.
	if (waitErr != nil && writeErr != nil) || result.abandoned {
		waitErr = writeErr
	}
	if !result.abandoned {
		settled = append(settled, messageIDs(unwritten)...)
	}
	// Wait for the close notification before settling so the watcher reports the close reason.
	// The client marks a channel closed first and sends the notification only after taking the
	// channel's lock, so a publish holding that lock can fail with ErrClosed before the watcher
	// has heard anything.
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
	// Everything was decided before the close, so it costs this call nothing. The next segment
	// reserves an open channel.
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
//
// The race: call A publishes X, its context ends, and it frees X's id. Call B publishes a retry
// copy, which keeps the same id. The broker then returns A's X, and the watcher files that return
// under B, so B reports a routed message as unroutable. The broker sends a return before the ack of
// the same message, so once A's confirm has resolved, its return is already with the watcher and is
// dropped together with the id.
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

// reserve picks the channel a segment runs on and registers its ids there. It passes over a channel
// on which another call holds one of the ids and waits only when every usable channel does. A
// failed open is reported only when no slot has a usable channel. Finding every channel closed
// twice in a row means the connection is not keeping channels open, so the segment fails transient.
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
	// Re-check closed under mu so a channel opened concurrently with Close cannot leak. Close sets
	// closed before it empties the slots, so a slot filled before that is one Close sees, and a
	// channel that arrives later is closed here.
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

// retire empties the slot of a channel that has closed. There is nothing to close, and the watcher
// ends once the calls registered on it have settled.
func (p *producer) retire(slot int, channel *publishChannel) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.channels[slot] == channel {
		p.channels[slot] = nil
	}
}

// closeBlame identifies messages blamed by a size-refusal 406, a missing-exchange 404,
// or an exchange/queue ACCESS_REFUSED 403. named is false when the close names no message.
//
// The size check blames every message over the limit, not only the one that closed the channel, and
// never one at or under it. A quorum queue commits asynchronously, so the close can overtake the
// confirm of a good message in front of the refused one, and that message must not be blamed.
//
// A 404 never blames a message sent through the default exchange: that exchange always exists, and
// the broker returns a message to a missing queue instead of closing the channel. The prefix checks
// include the text after the name because a name can contain quotes of its own.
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

// target trusts message.EntryPoint for fan-out. The core has already resolved that, and a second
// lookup in this driver's own state could disagree with what the core declared. A message to a
// delayed destination goes to its parking queue and carries the delay as its expiration.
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

// maxParkDelayMillis is the longest message expiration RabbitMQ accepts. maxShortStringBytes is the
// AMQP short-string limit, whose length prefix is one byte.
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

// parkingFailure names the missing parking queue and how to create it, because the broker's own
// answer is a 312 NO_ROUTE that names no queue. The arguments are rendered from parkArguments, so
// the text cannot tell an operator to create a queue that TopologyVerify would then report as
// drift. Durability is a declare flag and not an argument, so the text says it in words. The error
// kind is unchanged.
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
			// A dead-letter copy of a message that could not be decoded keeps the headers it came
			// with. Refusing it for its time would stop the subscription for good.
			if parsed, err := time.Parse(time.RFC3339Nano, value); err == nil {
				publishing.Timestamp = parsed
			}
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
	// drops the entire connection mid-frame during header serialization. That would fail every
	// call on the connection with an error that reads transient, so the caller would retry forever.
	// KindTooLarge says the message can never be accepted. The error leaves out the value, which
	// may be sensitive.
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
// The context bounds these waits.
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

	// Let publishes in flight finish while their channels are open. If ctx ends first, the closes
	// below resolve every confirm they still wait on.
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

// startChannelCloses takes each channel out of its slot, so each close starts exactly once.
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
