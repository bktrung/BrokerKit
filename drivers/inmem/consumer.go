package inmem

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

type consumer struct {
	conn         *conn
	cfg          driver.ConsumerConfig
	destinations []string
	messages     chan driver.InboundMessage
	errs         chan error
	paused       map[string]bool
	draining     bool
	stopped      bool
	startAfter   map[string]uint64
	outstanding  int
	unsettled    map[string]int
	unsettledKey map[deliveryKey]int
	ackDeadline  time.Duration
	inflight     map[*settler]struct{}
	offer        feedOffer
	offering     bool
	feedCh       chan feedOffer
	cancelCh     chan struct{}
	ackCh        chan bool
	feedDone     chan struct{}
}

type deliveryKey struct {
	destination string
	key         string
}

var _ driver.Consumer = (*consumer)(nil)

// Messages returns the channel of delivered messages. The channel closes when Stop or Release completes.
func (c *consumer) Messages() <-chan driver.InboundMessage { return c.messages }

// Errors returns asynchronous consumer errors. The channel closes when Stop or Release completes.
func (c *consumer) Errors() <-chan error { return c.errs }

// Pause pauses delivery from the listed destinations. With no destinations, it pauses all destinations assigned to this consumer.
func (c *consumer) Pause(destinations ...string) error {
	return c.setPaused(destinations, true)
}

// Resume resumes delivery from the listed destinations. With no destinations, it resumes all destinations assigned to this consumer.
func (c *consumer) Resume(destinations ...string) error {
	return c.setPaused(destinations, false)
}

func (c *consumer) setPaused(destinations []string, paused bool) error {
	c.conn.lock()
	defer c.conn.mu.Unlock()
	if c.stopped {
		return classify("consumer", driver.KindFatal, errors.New("consumer stopped"))
	}
	if len(destinations) == 0 {
		destinations = c.destinations
	}
	for _, name := range destinations {
		if !slices.Contains(c.destinations, name) {
			return classify("consumer", driver.KindNotFound, driver.ErrDestinationMissing)
		}
	}
	for _, name := range destinations {
		c.paused[name] = paused
	}
	c.conn.dispatchLocked()
	c.conn.signalWake()
	return nil
}

// Drain stops new deliveries while leaving outstanding messages available for settlement.
func (c *consumer) Drain(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("drain", driver.KindTransient, err)
	}
	c.conn.lock()
	defer c.conn.mu.Unlock()
	c.draining = true
	c.conn.signalWake()
	return nil
}

// Stop ends the consumer and closes its message and error channels. It returns an error while messages remain unsettled.
func (c *consumer) Stop(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return classify("stop", driver.KindTransient, fmt.Errorf("%w: %w", driver.ErrDrainTimeout, err))
		}
		return classify("stop", driver.KindTransient, err)
	}
	c.conn.lock()
	defer c.conn.mu.Unlock()
	if c.stopped {
		return nil
	}
	if c.outstanding != 0 {
		return classify("stop", driver.KindFatal, fmt.Errorf("%w: cannot stop with %d outstanding messages", driver.ErrResourcesOutstanding, c.outstanding))
	}
	c.stopped = true
	c.stopFeederLocked()
	c.detachLocked()
	close(c.messages)
	close(c.errs)
	c.conn.dispatchLocked()
	c.conn.signalWake()
	return nil
}

// Release ends the consumer, requeues its unsettled messages, and closes its message and error channels.
func (c *consumer) Release(ctx context.Context) error {
	c.conn.lock()
	defer c.conn.mu.Unlock()
	if c.stopped {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return classify("release", driver.KindTransient, err)
	}
	now := c.conn.clock.Now()
	for _, delivery := range sortedInflight(c.inflight, nil) {
		c.conn.requeueDeliveryLocked(delivery, now)
	}
	c.stopped = true
	c.stopFeederLocked()
	c.detachLocked()
	close(c.messages)
	close(c.errs)
	c.conn.dispatchLocked()
	c.conn.signalWake()
	return nil
}

func (c *consumer) feed() {
	defer close(c.feedDone)
	for offer := range c.feedCh {
		accepted := false
		select {
		case c.messages <- offer.inbound:
			accepted = true
		case <-c.cancelCh:
		}
		c.ackCh <- accepted
		if accepted {
			c.conn.signalWake()
		}
	}
}

func (c *consumer) offerLocked(dest *destination, msg *queuedMessage, now time.Time) {
	if c.offering || c.stopped || c.draining {
		return
	}
	if c.feedCh == nil {
		c.feedCh = make(chan feedOffer, 1)
		c.cancelCh = make(chan struct{}, 1)
		c.ackCh = make(chan bool, 1)
		c.feedDone = make(chan struct{})
		go c.feed()
	}
	inbound, delivery := c.conn.inboundAtLocked(c, dest.spec.Name, msg, now)
	offer := feedOffer{dest: dest, msg: msg, inbound: inbound, delivery: delivery}
	c.offer = offer
	c.offering = true
	c.conn.activeOffers++
	c.feedCh <- offer
}

func (c *consumer) cancelOfferLocked() {
	if !c.offering {
		return
	}
	offer := c.offer
	c.offering = false
	c.offer = feedOffer{}
	c.conn.activeOffers--
	c.cancelCh <- struct{}{}
	accepted := <-c.ackCh
	select {
	case <-c.cancelCh:
	default:
	}
	if accepted {
		c.conn.commitOfferLocked(c, offer)
	}
}

func (c *consumer) stopFeederLocked() {
	c.cancelOfferLocked()
	if c.feedCh != nil {
		close(c.feedCh)
		<-c.feedDone
		c.feedCh = nil
	}
}

// detachLocked removes the consumer from its destinations.
// Caller must hold c.conn.mu.
func (c *consumer) detachLocked() {
	for _, name := range c.destinations {
		destination := c.conn.destinations[name]
		delete(destination.consumers, c)
		destination.order = slices.DeleteFunc(destination.order, func(current *consumer) bool {
			return current == c
		})
		if c.cfg.Group == "" {
			for _, message := range destination.messages {
				if message.attempts != nil {
					delete(message.attempts, deliveryTarget{consumer: c})
				}
			}
		}
	}
	delete(c.conn.consumers, c)
}

var _ driver.Pauser = (*consumer)(nil)

func (c *consumer) effectiveCapabilities() driver.Capabilities {
	if c.cfg.Effective == nil {
		return c.conn.caps
	}
	return *c.cfg.Effective
}

// Lag returns the eligible backlog count for each destination assigned to this consumer.
func (c *consumer) Lag(ctx context.Context) (map[string]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("lag", driver.KindTransient, err)
	}
	if !c.effectiveCapabilities().LagQueryable {
		return nil, classify("lag", driver.KindFatal, driver.ErrUnsupported)
	}
	c.conn.lock()
	defer c.conn.mu.Unlock()
	c.conn.dispatchLocked()
	out := make(map[string]int64, len(c.destinations))
	for _, name := range c.destinations {
		// Stop keeps the names this consumer was attached to, so a Prune after
		// Stop can have deleted one of them. Look it up rather than assume it.
		destination, ok := c.conn.destinations[name]
		if !ok {
			return nil, classify("lag", driver.KindNotFound, driver.ErrDestinationMissing)
		}
		out[name] = c.backlogSampleLocked(destination, name).Lag
	}
	return out, nil
}

type settler struct {
	mu          sync.Mutex
	conn        *conn
	consumer    *consumer
	message     *queuedMessage
	settled     bool
	deliveredAt time.Time
}

var _ driver.Settler = (*settler)(nil)

// Ack acknowledges the delivery and releases its outstanding slot.
func (s *settler) Ack(ctx context.Context) error { return s.settle(ctx, driver.NackOptions{}, false) }

// Nack settles the delivery negatively. When Requeue is true, the message is returned for redelivery.
func (s *settler) Nack(ctx context.Context, opt driver.NackOptions) error {
	return s.settle(ctx, opt, true)
}

func (s *settler) settle(ctx context.Context, opt driver.NackOptions, nack bool) error {
	if err := ctx.Err(); err != nil {
		return classify("settle", driver.KindTransient, err)
	}
	s.conn.lock()
	defer s.conn.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.settled {
		return classify("settle", driver.KindFatal, driver.ErrAlreadySettled)
	}
	if nack && s.conn.failNextNack {
		s.conn.failNextNack = false
		s.conn.nackFailures++
		return classify("nack", driver.KindTransient, errors.New("injected nack failure"))
	}
	if !nack && s.conn.failNextAck {
		s.conn.failNextAck = false
		s.conn.ackFailures++
		return classify("ack", driver.KindTransient, errors.New("injected ack failure"))
	}
	s.retireLocked()
	if nack && opt.Requeue {
		s.message.recordRequeue(s.consumer, s.conn.clock.Now())
		if dest, ok := s.conn.destinations[s.message.message.Destination]; ok {
			dest.requeueLocked(s.message)
		}
	}
	s.conn.dispatchLocked()
	s.conn.signalWake()
	return nil
}

// retireLocked releases a delivery's credit and key affinity after admission.
// The caller must hold s.conn.mu and s.mu and reject already-settled deliveries.
func (s *settler) retireLocked() {
	s.settled = true
	delete(s.consumer.inflight, s)
	if s.consumer.outstanding > 0 {
		s.consumer.outstanding--
	}
	name := s.message.message.Destination
	if s.consumer.unsettled[name] > 0 {
		s.consumer.unsettled[name]--
	}
	key := s.message.key
	if key == "" && len(s.message.message.Key) != 0 {
		key = string(s.message.message.Key)
		s.message.key = key
	}
	if key != "" {
		keyID := deliveryKey{destination: name, key: key}
		if s.consumer.unsettledKey[keyID] > 1 {
			s.consumer.unsettledKey[keyID]--
		} else {
			delete(s.consumer.unsettledKey, keyID)
			affinity := affinityKey{group: s.consumer.cfg.Group, key: key}
			if dest, ok := s.conn.destinations[name]; ok && dest.affinity[affinity] == s.consumer {
				delete(dest.affinity, affinity)
			}
		}
	}
}
