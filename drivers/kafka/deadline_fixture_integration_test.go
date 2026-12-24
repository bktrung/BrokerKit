//go:build integration

package kafka

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/driver/conformance"
	"github.com/bktrung/brokerkit/internal/clock"
)

// deadlineFixture models an ack deadline, which Kafka does not have, as a consumer that dies
// before committing. When Advance expires any outstanding delivery, it releases the consumer and
// reopens it on the same group. The release gives back every unsettled record, not only the
// expired one.
type deadlineFixture struct {
	conn        *conn
	mu          sync.Mutex
	deadlineNow time.Time
	consumers   map[*deadlineConsumer]struct{}
}

func newDeadlineFixture(raw driver.Conn) (conformance.DeadlineFixture, error) {
	connection, ok := raw.(*conn)
	if !ok {
		return nil, errors.New("kafka conformance deadline fixture received a different connection")
	}
	return &deadlineFixture{
		conn:        connection,
		deadlineNow: clock.NewReal().Now(),
		consumers:   make(map[*deadlineConsumer]struct{}),
	}, nil
}

func (f *deadlineFixture) Consumer(ctx context.Context, deadline time.Duration, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.Group == "" {
		group, err := newConsumerGroup()
		if err != nil {
			return nil, err
		}
		cfg.Group = group
	}
	c, err := f.conn.Consumer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	managed := newDeadlineConsumer(f, ctx, deadline, cfg, c)
	f.mu.Lock()
	f.consumers[managed] = struct{}{}
	f.mu.Unlock()
	return managed, nil
}

func (f *deadlineFixture) Now() time.Time { return clock.NewReal().Now() }

func (f *deadlineFixture) syntheticNow() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deadlineNow
}

func (f *deadlineFixture) Advance(duration time.Duration) {
	f.mu.Lock()
	f.deadlineNow = f.deadlineNow.Add(duration)
	now := f.deadlineNow
	consumers := make([]*deadlineConsumer, 0, len(f.consumers))
	for c := range f.consumers {
		consumers = append(consumers, c)
	}
	f.mu.Unlock()
	for _, c := range consumers {
		if c.hasExpiredLocked(now) {
			c.expire(now)
		}
	}
}

func (f *deadlineFixture) remove(c *deadlineConsumer) {
	f.mu.Lock()
	delete(f.consumers, c)
	f.mu.Unlock()
}

type deadlineConsumer struct {
	fixture  *deadlineFixture
	conn     *conn
	ctx      context.Context
	deadline time.Duration
	cfg      driver.ConsumerConfig

	mu          sync.Mutex
	current     driver.Consumer
	outstanding map[*deadlineSettler]time.Time
	closed      bool
	wake        chan struct{}
	done        chan struct{}
	closeOnce   sync.Once
	opMu        sync.Mutex
	messages    chan driver.InboundMessage
	errors      chan error
}

func newDeadlineConsumer(f *deadlineFixture, ctx context.Context, deadline time.Duration, cfg driver.ConsumerConfig, c driver.Consumer) *deadlineConsumer {
	m := &deadlineConsumer{
		fixture: f, conn: f.conn, ctx: ctx, deadline: deadline, cfg: cfg,
		current: c, outstanding: make(map[*deadlineSettler]time.Time),
		wake: make(chan struct{}), done: make(chan struct{}),
		messages: make(chan driver.InboundMessage), errors: make(chan error, 8),
	}
	go forwardDeadlineChan(m, func(c driver.Consumer) <-chan driver.InboundMessage { return c.Messages() }, m.messages, m.wrapMessage)
	go forwardDeadlineChan(m, func(c driver.Consumer) <-chan error { return c.Errors() }, m.errors, func(err error) (error, func(), bool) { return err, nil, true }) //nolint:staticcheck // generic channel-wrapper callback signature
	return m
}

func (c *deadlineConsumer) Messages() <-chan driver.InboundMessage { return c.messages }
func (c *deadlineConsumer) Errors() <-chan error                   { return c.errors }

// active locks opMu and returns the live underlying consumer, or (nil, false)
// if already closed.
func (c *deadlineConsumer) active() (driver.Consumer, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, true, nil
	}
	if c.current == nil {
		return nil, false, errors.New("kafka deadline fixture consumer is unavailable")
	}
	return c.current, false, nil
}

func (c *deadlineConsumer) Pause(destinations ...string) error {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	cur, closed, err := c.active()
	if closed || err != nil {
		return err
	}
	pauser, ok := cur.(driver.Pauser)
	if !ok {
		return driver.ErrUnsupported
	}
	return pauser.Pause(destinations...)
}

func (c *deadlineConsumer) Resume(destinations ...string) error {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	cur, closed, err := c.active()
	if closed || err != nil {
		return err
	}
	pauser, ok := cur.(driver.Pauser)
	if !ok {
		return driver.ErrUnsupported
	}
	return pauser.Resume(destinations...)
}

func (c *deadlineConsumer) Drain(ctx context.Context) error {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	cur, closed, err := c.active()
	if closed || err != nil {
		return err
	}
	return cur.Drain(ctx)
}

func (c *deadlineConsumer) Lag(ctx context.Context) (map[string]int64, error) {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	cur, closed, err := c.active()
	if closed || err != nil {
		return nil, err
	}
	return cur.Lag(ctx)
}

func (c *deadlineConsumer) Stop(ctx context.Context) error {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	cur, closed, err := c.active()
	if closed || err != nil {
		return err
	}
	if err := cur.Stop(ctx); err != nil {
		return err
	}
	return c.finish(ctx)
}

func (c *deadlineConsumer) Release(ctx context.Context) error {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	cur, closed, err := c.active()
	if closed || err != nil {
		return err
	}
	if err := cur.Release(ctx); err != nil {
		return err
	}
	return c.finish(ctx)
}

func (c *deadlineConsumer) hasExpiredLocked(now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	for _, exp := range c.outstanding {
		if !now.Before(exp) {
			return true
		}
	}
	return false
}

func (c *deadlineConsumer) expire(now time.Time) {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	c.mu.Lock()
	if c.closed || c.current == nil {
		c.mu.Unlock()
		return
	}
	expired := false
	for _, exp := range c.outstanding {
		if !now.Before(exp) {
			expired = true
			break
		}
	}
	if !expired {
		c.mu.Unlock()
		return
	}
	old := c.current
	c.current = nil
	c.signalWakeLocked()
	c.mu.Unlock()

	if err := old.Release(c.ctx); err != nil {
		c.mu.Lock()
		if !c.closed {
			c.current = old
			c.signalWakeLocked()
		}
		c.mu.Unlock()
		c.reportError(err)
		return
	}
	replacement, err := c.conn.Consumer(c.ctx, c.cfg)
	if err != nil {
		c.reportError(err)
		return
	}
	c.mu.Lock()
	clear(c.outstanding)
	c.current = replacement
	c.signalWakeLocked()
	c.mu.Unlock()
}

func (c *deadlineConsumer) finish(ctx context.Context) error {
	var deleteErr error
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.current = nil
		clear(c.outstanding)
		close(c.done)
		c.signalWakeLocked()
		c.mu.Unlock()
		c.fixture.remove(c)
		resp, err := kadm.NewClient(c.conn.client).DeleteGroup(ctx, c.cfg.Group)
		if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
			deleteErr = err
		} else if resp.Err != nil && !errors.Is(resp.Err, kerr.GroupIDNotFound) {
			deleteErr = resp.Err
		}
	})
	return deleteErr
}

func (c *deadlineConsumer) signalWakeLocked() {
	close(c.wake)
	c.wake = make(chan struct{})
}

func (c *deadlineConsumer) reportError(err error) {
	select {
	case c.errors <- err:
	default:
	}
}

func (c *deadlineConsumer) wrapMessage(msg driver.InboundMessage) (driver.InboundMessage, func(), bool) {
	if msg.Settle == nil {
		return msg, nil, true
	}
	s := &deadlineSettler{owner: c, inner: msg.Settle}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return driver.InboundMessage{}, nil, false
	}
	c.outstanding[s] = c.fixture.syntheticNow().Add(c.deadline)
	c.mu.Unlock()
	msg.Settle = s
	return msg, s.finish, true
}

func forwardDeadlineChan[T any](c *deadlineConsumer, src func(driver.Consumer) <-chan T, dst chan<- T, wrap func(T) (T, func(), bool)) {
	defer close(dst)
	for {
		c.mu.Lock()
		cur, wake := c.current, c.wake
		c.mu.Unlock()
		if cur == nil {
			select {
			case <-c.done:
				return
			case <-wake:
				continue
			}
		}
		in := src(cur)
	pump:
		for {
			select {
			case val, ok := <-in:
				if !ok {
					select {
					case <-c.done:
						return
					case <-wake:
						break pump
					}
				}
				wrapped, cancel, keep := wrap(val)
				if !keep {
					return
				}
				select {
				case dst <- wrapped:
				case <-c.done:
					if cancel != nil {
						cancel()
					}
					return
				case <-wake:
					if cancel != nil {
						cancel()
					}
					break pump
				}
			case <-c.done:
				return
			case <-wake:
				break pump
			}
		}
	}
}

func (c *deadlineConsumer) forget(s *deadlineSettler) {
	c.mu.Lock()
	delete(c.outstanding, s)
	c.mu.Unlock()
}

type deadlineSettler struct {
	owner *deadlineConsumer
	inner driver.Settler
	once  sync.Once
}

func (s *deadlineSettler) Start() error {
	if starter, ok := s.inner.(driver.Starter); ok {
		return starter.Start()
	}
	return nil
}

func (s *deadlineSettler) Ack(ctx context.Context) error {
	err := s.inner.Ack(ctx)
	if err == nil {
		s.finish()
	}
	return err
}

func (s *deadlineSettler) Nack(ctx context.Context, opts driver.NackOptions) error {
	err := s.inner.Nack(ctx, opts)
	if err == nil {
		s.finish()
	}
	return err
}

func (s *deadlineSettler) finish() { s.once.Do(func() { s.owner.forget(s) }) }
