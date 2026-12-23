package rabbitmq

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

type lane struct {
	owner       *consumer
	destination string
	channel     *amqp.Channel
	// channelMu serializes channel RPCs (AMQP replies are uncorrelated) and guards tag.
	channelMu    sync.Mutex
	closeDone    chan struct{} // set once closing starts; written only by the teardown owner
	tag          string
	prefetch     int
	deliveriesMu sync.Mutex // guards deliveries, staleDeliveries, draining, and generation together
	// The broker can cancel this lane's consumer at any time, which closes deliveries.
	// attachReplacement installs the next channel and moves generation in one step, so a
	// reader that compares generations cannot miss a replacement. staleDeliveries holds
	// channels replaced before the reader took them; the reader empties them so the client's
	// goroutine behind each one can end.
	deliveries      <-chan amqp.Delivery
	staleDeliveries []<-chan amqp.Delivery
	draining        <-chan amqp.Delivery
	generation      uint64
	// replacedC wakes a reader whose deliveries channel has closed.
	replacedC chan struct{}
	pending   chan laneDelivery
	emitting  atomic.Int32
	// Admission fields guarded by owner.mu.
	admissionLimit int
	admitted       int
	admissionWake  chan struct{}
	paused         bool
}

// laneDelivery carries the generation of the consumer it came from. Admission needs it to tell
// whether the broker still counts the delivery against the lane's window.
type laneDelivery struct {
	amqp.Delivery
	generation uint64
}

func (l *lane) deliveriesState() (<-chan amqp.Delivery, uint64) {
	l.deliveriesMu.Lock()
	defer l.deliveriesMu.Unlock()
	return l.deliveries, l.generation
}

func (l *lane) takeDeliveries(drained uint64) (stale []<-chan amqp.Delivery, deliveries <-chan amqp.Delivery, generation uint64) {
	l.deliveriesMu.Lock()
	defer l.deliveriesMu.Unlock()
	if len(l.staleDeliveries) > 0 {
		stale = l.staleDeliveries
		l.staleDeliveries = nil
	}
	deliveries = l.deliveries
	generation = l.generation
	if deliveries != nil && generation > drained {
		l.draining = deliveries
	} else {
		l.draining = nil
	}
	return stale, deliveries, generation
}

func (l *lane) takeStaleDeliveries() []<-chan amqp.Delivery {
	l.deliveriesMu.Lock()
	defer l.deliveriesMu.Unlock()
	if len(l.staleDeliveries) == 0 {
		return nil
	}
	stale := l.staleDeliveries
	l.staleDeliveries = nil
	return stale
}

// attachReplacement is the only writer of lane.deliveries. nil means no consumer is coming, which
// ends the lane instead of leaving the reader waiting.
//
// The teardown state is read here under c.mu, not trusted from the caller, because teardown may
// have begun while the Consume RPC was in flight. A live channel installed after Drain's cancel
// pass would leave the reader waiting on a consumer that Drain has already gone past.
func (c *consumer) attachReplacement(lane *lane, deliveries <-chan amqp.Delivery) {
	c.mu.Lock()
	if c.state != teardownOpen {
		deliveries = nil
	}
	lane.deliveriesMu.Lock()
	if lane.deliveries != nil && lane.deliveries != lane.draining {
		lane.staleDeliveries = append(lane.staleDeliveries, lane.deliveries)
	}
	lane.deliveries = deliveries
	lane.generation++
	lane.deliveriesMu.Unlock()
	c.releaseCancelledAdmissionsLocked(lane)
	c.mu.Unlock()
	select {
	case lane.replacedC <- struct{}{}:
	default:
	}
}

// releaseCancelledAdmissionsLocked frees prefetch window slots for older generations because the
// broker already reclaimed those unsettled deliveries on cancel. Without this, a prefetch of 1 and
// a handler past the broker's consumer timeout would block every delivery, the redelivered one
// included, until that handler returns.
//
// The settlers stay registered: their handlers still run, and Stop still counts them as
// outstanding. Neither order charges a cancelled delivery. One admitted before the attachment is
// swept here; one still in lane.pending is seen as stale by tryAdmit. Both sides hold c.mu when
// they use the generation.
func (c *consumer) releaseCancelledAdmissionsLocked(lane *lane) {
	released := false
	for s := range c.settlers {
		if s.counted && s.lane == lane && s.generation < lane.generation {
			s.counted = false
			c.admitted--
			lane.admitted--
			released = true
		}
	}
	if released {
		c.wakeAdmissionsLocked()
	}
}

// wakeAdmissionsLocked wakes every lane, because any of them may be waiting on the shared cap. A
// single shared token could wake a lane whose own window is still full and strand another.
func (c *consumer) wakeAdmissionsLocked() {
	for _, lane := range c.lanes {
		select {
		case lane.admissionWake <- struct{}{}:
		default:
		}
	}
}

func (c *consumer) ending() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state != teardownOpen
}

// awaitAttachment waits for the replacement of a deliveries channel the reader has emptied. False
// means the lane is finished: the consumer is ending, or no replacement could be attached.
func (c *consumer) awaitAttachment(lane *lane, drained uint64) bool {
	for {
		if c.ending() {
			return false
		}
		deliveries, generation := lane.deliveriesState()
		if generation > drained {
			return deliveries != nil
		}
		select {
		case <-lane.replacedC:
		case <-c.forwarderStopC:
			return false
		}
	}
}

func (c *consumer) drainStaleDeliveries(stale []<-chan amqp.Delivery) bool {
	for _, ch := range stale {
		for ch != nil {
			select {
			case _, ok := <-ch:
				if !ok {
					ch = nil
				}
			case <-c.stoppedC:
				return false
			}
		}
	}
	return true
}

// readDeliveries outlives any single broker consumer: it moves to each replacement while the
// forwarder and lane.pending stay as they are, so a recovered lane does not look like a restart.
func (c *consumer) readDeliveries(lane *lane) {
	defer close(lane.pending)
	drained := uint64(0)
	for {
		stale, deliveries, generation := lane.takeDeliveries(drained)
		if !c.drainStaleDeliveries(stale) {
			return
		}
		if deliveries == nil || generation <= drained {
			if !c.awaitAttachment(lane, drained) {
				c.drainStaleDeliveries(lane.takeStaleDeliveries())
				return
			}
			continue
		}
		drained = generation
		for delivery := range deliveries {
			if c.ending() {
				// Dropped locally but left unacked, so the broker requeues it when the lane closes.
				continue
			}
			if c.readerSendHook != nil {
				c.readerSendHook(lane)
			}
			select {
			case lane.pending <- laneDelivery{Delivery: delivery, generation: drained}:
			case <-c.stoppedC:
				return
			}
		}
	}
}

// emitMessages is the lane's only forwarder. A message abandoned at teardown is only released
// locally; it stays unacked, so the broker requeues it when the channel closes.
func (c *consumer) emitMessages(lane *lane) {
	defer func() {
		if c.forwarderExitHook != nil {
			c.forwarderExitHook()
		}
	}()
	for {
		var (
			item laneDelivery
			ok   bool
		)
		select {
		case item, ok = <-lane.pending:
			if !ok {
				return
			}
		case <-c.forwarderStopC:
			return
		}
		admitted := c.admitMessage(lane, item)
		if admitted == nil {
			return
		}
		message := c.inboundMessage(lane.destination, item.Delivery, admitted, c.effective().NativeDeliveryCount, c.trustBrokerTimestamp)
		select {
		// If the stop signal is ready too, select may still choose the send. That is correct: the
		// message was admitted before the stop.
		case c.messages <- message:
		case <-c.forwarderStopC:
			c.release(admitted)
			return
		}
	}
}

func (c *consumer) admitMessage(lane *lane, item laneDelivery) *settler {
	lane.emitting.Add(1)
	defer lane.emitting.Add(-1)
	for {
		if admitted, ending := c.tryAdmit(lane, item); admitted != nil || ending {
			return admitted
		}
		select {
		case <-lane.admissionWake:
		case <-c.forwarderStopC:
			return nil
		}
	}
}

// tryAdmit charges the delivery to the prefetch windows. A stale generation is not
// charged because the broker already reclaimed it.
func (c *consumer) tryAdmit(lane *lane, item laneDelivery) (admitted *settler, ending bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state != teardownOpen {
		return nil, true
	}
	stale := item.generation < lane.generation
	full := c.cfg.Prefetch > 0 && c.admitted >= c.cfg.Prefetch ||
		lane.admissionLimit > 0 && lane.admitted >= lane.admissionLimit
	if lane.paused || full && !stale {
		return nil, false
	}
	admitted = &settler{owner: c, lane: lane, acknowledger: item.Acknowledger, tag: item.DeliveryTag, generation: item.generation, counted: !stale}
	c.settlers[admitted] = struct{}{}
	if !stale {
		c.admitted++
		lane.admitted++
	}
	return admitted, false
}

func (c *consumer) watchClose(closes <-chan *amqp.Error) {
	defer c.events.Done()
	select {
	case err, ok := <-closes:
		if !ok || err == nil {
			if !c.ending() {
				c.sendError(classify("consumer", driver.KindTransient, amqp.ErrClosed))
			}
			return
		}
		if err.Server && err.Code >= 501 && err.Code <= 504 {
			c.sendError(classify("consumer", driver.KindFatal, err))
			return
		}
		var cause error = err
		if err.Code == 404 {
			cause = errors.Join(driver.ErrDestinationMissing, err)
		}
		c.sendError(classify("consumer", driver.KindTransient, cause))
	case <-c.stoppedC:
	}
}

// watchCancel handles a basic.cancel sent by the broker, for example when a handler holds a
// delivery past x-consumer-timeout. amqp091 then only closes the deliveries channel, which looks
// like a normal end of stream: without this watcher the lane would stop delivering and report
// nothing.
func (c *consumer) watchCancel(lane *lane, cancels <-chan string) {
	defer c.events.Done()
	for {
		select {
		case _, ok := <-cancels:
			if !ok {
				// The channel itself shut down, so no replacement can come. End the lane or its reader
				// waits for good. watchClose reports the cause.
				c.attachReplacement(lane, nil)
				return
			}
		case <-c.stoppedC:
			return
		}
		c.reestablish(lane)
	}
}

// reestablish attaches a new consumer and also reports the cancel. The usual cause is a handler
// that outran the timeout, and a silent recovery would hide a cancel that keeps repeating.
func (c *consumer) reestablish(lane *lane) {
	if c.ending() {
		c.attachReplacement(lane, nil)
		return
	}
	c.sendError(classify("consumer", driver.KindNotification, fmt.Errorf("rabbitmq: broker cancelled the consumer for destination %q", lane.destination)))
	lane.channelMu.Lock()
	// Re-check under channelMu. Drain marks the state first and then cancels under this lock, so
	// either Drain cancels the tag attached below or no tag is attached. With only the check above,
	// Drain could cancel the old tag in between and leave the new one holding deliveries that
	// nobody reads.
	if c.ending() {
		lane.channelMu.Unlock()
		c.attachReplacement(lane, nil)
		return
	}
	tag := nextConsumerTag()
	deliveries, err := lane.channel.Consume(lane.destination, tag, false, c.consumeExclusive(lane.destination), false, false, nil)
	if err == nil {
		lane.tag = tag
	}
	lane.channelMu.Unlock()
	if err != nil {
		if !errors.Is(err, amqp.ErrClosed) {
			c.sendError(reestablishFailure(lane.destination, err))
		}
		c.attachReplacement(lane, nil)
		return
	}
	c.attachReplacement(lane, deliveries)
}

// reestablishFailure reports even 404/403 as KindTransient so the core rebuilds the consumer. The
// rebuild goes through topology repair, so a destination that is back resumes every lane and one
// that is still gone fails the subscription. The not-found and permission kinds would end the
// subscription at once. The broker's own error stays reachable through errors.As.
func reestablishFailure(destination string, err error) error {
	cause := err
	if isNotFound(err) {
		cause = errors.Join(driver.ErrDestinationMissing, err)
	}
	return classify("consumer", driver.KindTransient, fmt.Errorf("re-establishing destination %q: %w", destination, cause))
}

// release drops only local accounting. After a settlement there is nothing left to nack, and an
// abandoned delivery must stay unacked so that closing the lane requeues it.
func (c *consumer) release(settler *settler) {
	c.mu.Lock()
	if _, exists := c.settlers[settler]; !exists {
		c.mu.Unlock()
		return
	}
	delete(c.settlers, settler)
	if settler.counted {
		c.admitted--
		settler.lane.admitted--
	}
	c.wakeAdmissionsLocked()
	c.mu.Unlock()
}
