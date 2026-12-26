package inmem

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/testhook"
)

// Driver opens in-memory broker connections. Its zero value and the value returned by New create an isolated broker for each Open call.
// NewShared returns a driver whose connections share one broker.
type Driver struct {
	clock   clock.Clock
	minimal bool
	shared  *sharedBroker
}

const (
	// These limits exercise limit reporting and enforcement. They do not reflect the
	// capacity of the in-memory store.
	maxMessageBytes = 1 << 20
	maxHeaderBytes  = 64 << 10

	// maxDestinationHistory bounds the messages a destination retains to replay for a
	// group that joins from earliest after they left the queue. Groups that have already
	// joined are served from the queue, not from history. Without a bound, continuous
	// publishing grows it for the life of the connection. At the cap the oldest entry is
	// evicted first, as on a broker with bounded retention.
	maxDestinationHistory = 10000
)

var _ driver.Driver = Driver{}

// New returns a driver whose connections read time from the real clock source.
func New() Driver { return Driver{} }

// NewShared returns a driver whose repeated Open calls share one broker and read
// time from the real clock source.
func NewShared() Driver {
	return Driver{shared: &sharedBroker{}}
}

// init registers a fake-clock driver factory for tests in this module. The clock type is
// internal, so New cannot accept one, and deferred delivery must share the test's clock
// or advancing it releases nothing.
func init() {
	testhook.RegisterDriver(func(c clock.Clock) driver.Driver { return Driver{clock: c} })
}

// Name returns the stable in-memory driver key.
func (Driver) Name() string { return "inmem" }

// Capabilities reports the features provided by the in-memory driver. It supports per-message acknowledgements, key ordering, native delays, delivery counts, unrestricted consumer scaling, and lag queries.
//
// The driver also reports a 1 MiB message-body limit and a 64 KiB header limit.
func (d Driver) Capabilities() driver.Capabilities {
	caps := driver.Capabilities{
		PerMessageAck:       true,
		OrderedByKey:        true,
		OrderedByPartition:  true,
		NativeDelay:         true,
		NativeDeliveryCount: true,
		ConsumerScaling:     driver.ScalingFree,
		LagQueryable:        true,
		MaxMessageBytes:     maxMessageBytes,
		MaxHeaderBytes:      maxHeaderBytes,
	}
	if d.minimal {
		// minimal weakens declarations so the capability suite runs the denied side of each
		// one. ScalingPartitionBound is declared only to run that branch: dispatch does not
		// enforce it, so the checks must use one consumer.
		caps.OrderedByKey = false
		caps.OrderedByPartition = false
		caps.ConsumerScaling = driver.ScalingPartitionBound
		caps.MaxMessageBytes = 0
		caps.MaxHeaderBytes = 0
	}
	return caps
}

type sharedBroker struct {
	mu   sync.Mutex
	conn *conn
	refs int
}

// Open creates an in-memory connection, isolated unless d came from NewShared.
func (d Driver) Open(ctx context.Context, _ driver.Config) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("open", driver.KindTransient, err)
	}
	if d.shared != nil {
		d.shared.mu.Lock()
		defer d.shared.mu.Unlock()
		if d.shared.conn == nil {
			isolated := d
			isolated.shared = nil
			opened, err := isolated.Open(ctx, driver.Config{})
			if err != nil {
				return nil, err
			}
			d.shared.conn = opened.(*conn)
		}
		d.shared.refs++
		return &sharedConn{Conn: d.shared.conn, broker: d.shared}, nil
	}

	c := d.clock
	if c == nil {
		c = clock.NewReal()
	}
	conn := &conn{
		clock:        c,
		caps:         d.Capabilities(),
		info:         driver.BrokerInfo{Kind: "inmem", Version: "1"},
		destinations: make(map[string]*destination),
		history:      make(map[string][]*queuedMessage),
		consumers:    make(map[*consumer]struct{}),
		groups:       make(map[string]*groupState),
		wake:         make(chan struct{}, 1),
		done:         make(chan struct{}),
		pumpDone:     make(chan struct{}),
	}
	go conn.pump()
	return conn, nil
}

type sharedConn struct {
	driver.Conn
	broker    *sharedBroker
	mu        sync.RWMutex
	closed    bool
	producers int
	consumers int
}

type sharedProducer struct {
	*producer
	handle   *sharedConn
	released bool
}

func (p *sharedProducer) Close(ctx context.Context) error {
	p.handle.mu.Lock()
	defer p.handle.mu.Unlock()
	if err := p.producer.Close(ctx); err != nil {
		return err
	}
	if !p.released {
		p.released = true
		p.handle.producers--
	}
	return nil
}

type sharedConsumer struct {
	*consumer
	handle   *sharedConn
	released bool
}

func (c *sharedConsumer) Stop(ctx context.Context) error {
	c.handle.mu.Lock()
	defer c.handle.mu.Unlock()
	if err := c.consumer.Stop(ctx); err != nil {
		return err
	}
	if !c.released {
		c.released = true
		c.handle.consumers--
	}
	return nil
}

func (c *sharedConsumer) Release(ctx context.Context) error {
	c.handle.mu.Lock()
	defer c.handle.mu.Unlock()
	if err := c.consumer.Release(ctx); err != nil {
		return err
	}
	if !c.released {
		c.released = true
		c.handle.consumers--
	}
	return nil
}

// Close releases this handle to a shared broker. The underlying connection
// closes when the last handle closes and its producers and consumers are closed.
func (c *sharedConn) Close(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("close", driver.KindTransient, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	if c.producers != 0 || c.consumers != 0 {
		return classify("close", driver.KindFatal, driver.ErrResourcesOutstanding)
	}
	c.broker.mu.Lock()
	defer c.broker.mu.Unlock()
	if c.broker.refs > 1 {
		c.broker.refs--
		c.closed = true
		return nil
	}
	if err := c.Conn.Close(ctx); err != nil {
		return err
	}
	c.broker.refs = 0
	c.broker.conn = nil
	c.closed = true
	return nil
}

// isClosed checks handle.mu only so it never inverts the handle.mu -> conn.mu lock order.
func (c *sharedConn) isClosed() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.closed
}

// Admin returns the topology administration surface for this handle. Its operations
// refuse once this handle closes, even while other handles keep the shared connection
// open.
func (c *sharedConn) Admin() driver.Admin {
	return &admin{conn: c.Conn.(*conn), handle: c}
}

// Producer refuses on a closed handle with the error a closed connection returns.
func (c *sharedConn) Producer(ctx context.Context, cfg driver.ProducerConfig) (driver.Producer, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("producer", driver.KindTransient, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, classify("producer", driver.KindFatal, driver.ErrResourcesOutstanding)
	}
	p, err := c.Conn.Producer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	c.producers++
	return &sharedProducer{producer: p.(*producer), handle: c}, nil
}

// Consumer refuses on a closed handle with the error a closed connection returns.
func (c *sharedConn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("consumer", driver.KindTransient, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, classify("consumer", driver.KindFatal, driver.ErrResourcesOutstanding)
	}
	cs, err := c.Conn.Consumer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	c.consumers++
	return &sharedConsumer{consumer: cs.(*consumer), handle: c}, nil
}

// Ping reports a closed handle as a closed connection, even while the shared
// connection stays open for other handles.
func (c *sharedConn) Ping(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("ping", driver.KindTransient, err)
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return classify("ping", driver.KindTransient, errors.New("connection closed"))
	}
	return c.Conn.Ping(ctx)
}

type conn struct {
	mu sync.Mutex

	clock            clock.Clock
	caps             driver.Capabilities
	info             driver.BrokerInfo
	destinations     map[string]*destination
	history          map[string][]*queuedMessage
	consumers        map[*consumer]struct{}
	groups           map[string]*groupState
	producers        int
	closed           bool
	closing          bool
	failPublish      bool
	failPublishFatal bool
	closeFault       bool
	failNextAck      bool
	failNextNack     bool
	ackFailures      uint64
	nackFailures     uint64
	nextRef          atomic.Uint64
	nextMessage      atomic.Uint64
	wake             chan struct{}
	done             chan struct{}
	pumpDone         chan struct{}
	closeOnce        sync.Once
}

var _ driver.Conn = (*conn)(nil)

type destination struct {
	spec         driver.DestinationSpec
	messages     []*queuedMessage
	consumers    map[*consumer]struct{}
	affinity     map[affinityKey]*consumer
	order        []*consumer
	next         map[string]int
	delayChanged bool
}

// affinityKey identifies one group's key affinity on one destination. A single holder per
// key would give the message twice to the holder's group and withhold it from the others.
type affinityKey struct {
	group string
	key   string
}

// groupState is one named group's claim on destinations. positions holds the sequence
// floor set when the group joined a destination; settlement never moves it. members
// outlives the group's consumers, so a message the group has not received is not retired
// by the groups that are still attached.
type groupState struct {
	positions map[string]uint64
	members   map[string]bool
}

// deliveryTarget identifies the scope of per-target retry state: a named
// consumer group, or an individual ungrouped consumer.
type deliveryTarget struct {
	group    string
	consumer *consumer
}

type messageAttempt struct {
	deliveryCount int
	due           time.Time
}

type queuedMessage struct {
	// message is immutable; queued and history entries may share its payload.
	message         driver.OutboundMessage
	enqueuedAt      time.Time
	deliveryCount   int
	sequence        uint64
	due             time.Time
	key             string
	deliveredGroups map[string]bool
	attempts        map[deliveryTarget]messageAttempt
}

func (m *queuedMessage) attemptKey(cs *consumer) deliveryTarget {
	if cs.cfg.Group != "" {
		return deliveryTarget{group: cs.cfg.Group}
	}
	return deliveryTarget{consumer: cs}
}

func (m *queuedMessage) effectiveDue(cs *consumer) time.Time {
	if cs != nil && m.attempts != nil {
		if att, ok := m.attempts[m.attemptKey(cs)]; ok && !att.due.IsZero() {
			return att.due
		}
	}
	return m.due
}

func (m *queuedMessage) effectiveDeliveryCount(cs *consumer) int {
	if cs != nil && m.attempts != nil {
		if att, ok := m.attempts[m.attemptKey(cs)]; ok {
			return att.deliveryCount
		}
	}
	return m.deliveryCount
}

func (m *queuedMessage) recordRequeue(cs *consumer, now time.Time) {
	if m.attempts == nil {
		m.attempts = make(map[deliveryTarget]messageAttempt)
	}
	key := m.attemptKey(cs)
	att := m.attempts[key]
	att.deliveryCount++
	att.due = now
	m.attempts[key] = att
	if m.deliveredGroups != nil {
		delete(m.deliveredGroups, cs.cfg.Group)
	}
}

// Capabilities returns the capabilities of this connection.
func (c *conn) Capabilities() driver.Capabilities { return c.caps }

// BrokerInfo returns broker metadata for this connection.
func (c *conn) BrokerInfo() driver.BrokerInfo { return c.info }

// Admin returns the topology administration surface for this connection.
func (c *conn) Admin() driver.Admin { return &admin{conn: c} }

// Producer creates a producer using cfg.
func (c *conn) Producer(ctx context.Context, cfg driver.ProducerConfig) (driver.Producer, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("producer", driver.KindTransient, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.closing {
		return nil, classify("producer", driver.KindFatal, driver.ErrResourcesOutstanding)
	}
	c.producers++
	return &producer{conn: c, cfg: cfg}, nil
}

// Consumer creates a consumer using cfg.
func (c *conn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	return c.newConsumer(ctx, cfg, 0)
}

// newConsumer creates a consumer. A positive ackDeadline requeues a delivery left
// unsettled for that long, in place of a broker's consumer timeout. Only the conformance
// deadline fixture sets one.
func (c *conn) newConsumer(ctx context.Context, cfg driver.ConsumerConfig, ackDeadline time.Duration) (driver.Consumer, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("consumer", driver.KindTransient, err)
	}
	if len(cfg.Destinations) == 0 {
		return nil, classify("consumer", driver.KindFatal, errors.New("no destinations"))
	}
	if (cfg.Ordering == driver.OrderingKey && !c.caps.OrderedByKey) || (cfg.Ordering == driver.OrderingPartition && !c.caps.OrderedByPartition) {
		return nil, classify("consumer", driver.KindFatal, fmt.Errorf("%w: ordering %d", driver.ErrUnsupported, cfg.Ordering))
	}
	destinations := dedupStrings(cfg.Destinations)
	cfg.Destinations = append([]string(nil), destinations...)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.closing {
		return nil, classify("consumer", driver.KindFatal, driver.ErrResourcesOutstanding)
	}
	for _, name := range destinations {
		if _, ok := c.destinations[name]; !ok {
			return nil, classify("consumer", driver.KindNotFound, driver.ErrDestinationMissing)
		}
	}
	for _, name := range destinations {
		for existing := range c.destinations[name].consumers {
			if existing.cfg.Group == cfg.Group && (cfg.Ordering == driver.OrderingKey || existing.cfg.Ordering == driver.OrderingKey) {
				return nil, classify("consumer", driver.KindFatal, errors.New("exclusive consumer already attached"))
			}
		}
	}
	startAfter := make(map[string]uint64, len(destinations))
	if cfg.Group != "" {
		group := c.groups[cfg.Group]
		if group == nil {
			group = &groupState{
				positions: make(map[string]uint64, len(destinations)),
				members:   make(map[string]bool, len(destinations)),
			}
			c.groups[cfg.Group] = group
		}
		var newlyJoined []string
		for _, name := range destinations {
			if !group.members[name] {
				group.members[name] = true
				if cfg.StartAt == driver.StartLatest {
					group.positions[name] = c.nextMessage.Load()
				} else {
					newlyJoined = append(newlyJoined, name)
				}
			}
			startAfter[name] = group.positions[name]
		}
		if len(newlyJoined) > 0 {
			c.replayHistoryLocked(cfg.Group, newlyJoined, startAfter)
		}
	} else if cfg.StartAt == driver.StartLatest {
		for _, name := range destinations {
			startAfter[name] = c.nextMessage.Load()
		}
	}
	// The channel holds every delivery the budget admits, so a dispatch never blocks.
	capacity := cfg.Prefetch
	if capacity <= 0 {
		capacity = 0
		for _, name := range destinations {
			capacity += destinationLimit(cfg, name)
		}
	}
	cs := &consumer{
		conn:         c,
		cfg:          cfg,
		destinations: destinations,
		messages:     make(chan driver.InboundMessage, capacity),
		errs:         make(chan error, 1),
		paused:       make(map[string]bool),
		unsettled:    make(map[string]int),
		unsettledKey: make(map[deliveryKey]int),
		startAfter:   startAfter,
		ackDeadline:  ackDeadline,
		inflight:     make(map[*settler]struct{}),
	}
	for _, name := range destinations {
		c.destinations[name].consumers[cs] = struct{}{}
		c.destinations[name].order = append(c.destinations[name].order, cs)
	}
	c.consumers[cs] = struct{}{}
	c.dispatchLocked()
	c.signalWake()
	return cs, nil
}

func (c *conn) replayHistoryLocked(group string, destinations []string, startAfter map[string]uint64) {
	for _, name := range destinations {
		dest := c.destinations[name]
		current := make(map[uint64]struct{}, len(dest.messages))
		for _, message := range dest.messages {
			current[message.sequence] = struct{}{}
		}
		for _, original := range c.history[name] {
			if original.sequence <= startAfter[name] {
				continue
			}
			if _, ok := current[original.sequence]; ok {
				continue
			}
			deliveredGroups := make(map[string]bool, len(c.groups))
			for existing, state := range c.groups {
				// This group never joined the destination, so the copy must not wait for it.
				if !state.members[name] {
					continue
				}
				deliveredGroups[existing] = existing != group
			}
			// Replay serves only a new named group, and the loop above does not cover the
			// anonymous group. Leaving it unmarked would offer the copy to an attached
			// ungrouped consumer that already received the original.
			deliveredGroups[""] = true
			dest.messages = append(dest.messages, &queuedMessage{
				message:         cloneOutbound(original.message),
				enqueuedAt:      original.enqueuedAt,
				deliveryCount:   original.deliveryCount,
				sequence:        original.sequence,
				due:             original.due,
				key:             string(original.message.Key),
				deliveredGroups: deliveredGroups,
			})
		}
		slices.SortStableFunc(dest.messages, func(a, b *queuedMessage) int { return cmp.Compare(a.sequence, b.sequence) })
	}
}

// recordHistoryLocked appends entry to destination's replay history, evicting the oldest entry at capacity.
// Eviction re-slices, so a publish at capacity copies the history only when append runs
// out of backing array, not every time.
func (c *conn) recordHistoryLocked(destination string, entry *queuedMessage) {
	entry.enqueuedAt = c.clock.Now()
	entries := c.history[destination]
	if len(entries) == maxDestinationHistory {
		entries[0] = nil
		entries = append(entries[1:], entry)
	} else {
		entries = append(entries, entry)
	}
	c.history[destination] = entries
}

// Ping checks whether the connection is still open.
func (c *conn) Ping(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("ping", driver.KindTransient, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.closing {
		return classify("ping", driver.KindTransient, errors.New("connection closed"))
	}
	return nil
}

// Close releases the connection after its producers and consumers have closed.
func (c *conn) Close(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("close", driver.KindTransient, err)
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	// Reject the precondition before marking teardown started so admission
	// remains open when resources are still outstanding.
	if !c.closing && (c.producers != 0 || len(c.consumers) != 0) {
		c.mu.Unlock()
		return classify("close", driver.KindFatal, driver.ErrResourcesOutstanding)
	}
	c.closing = true
	if c.closeFault {
		c.closeFault = false
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			c.mu.Unlock()
			return classify("close", driver.KindTransient, errors.New("injected close failure"))
		}
		c.mu.Unlock()
		<-ctx.Done()
		return classify("close", driver.KindTransient, ctx.Err())
	}
	c.closed = true
	c.closeOnce.Do(func() { close(c.done) })
	c.mu.Unlock()
	<-c.pumpDone
	return nil
}

func (c *conn) signalWake() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// ReleaseDue dispatches deferred messages whose scheduled delivery time has arrived.
func (c *conn) ReleaseDue() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.dispatchLocked()
	c.signalWake()
}

func (c *conn) pump() {
	defer close(c.pumpDone)
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return
		}
		now := c.clock.Now()
		c.expireDeadlinesAtLocked(now)
		c.dispatchAtLocked(now)
		next, ok := c.nextDueAtLocked(now)
		c.mu.Unlock()
		if !ok {
			select {
			case <-c.wake:
			case <-c.done:
				return
			}
			continue
		}
		d := max(next.Sub(now), 0)
		t := c.clock.Timer(d)
		select {
		case <-t.C:
		case <-c.wake:
			t.Stop()
		case <-c.done:
			t.Stop()
			return
		}
	}
}

// nextDueAtLocked returns the earliest future timer wake time for deferred
// messages, retry backoffs, and ack deadlines. Past-due messages are skipped
// because dispatchAtLocked(now) just attempted every eligible non-full consumer.
// Counting one that no consumer can take would arm a zero-length timer on every pass.
// Skipping it is safe only because every change that can make it takeable (attach,
// resume, settle, stop, release, requeue) dispatches and calls signalWake under c.mu.
func (c *conn) nextDueAtLocked(now time.Time) (time.Time, bool) {
	var next time.Time
	for _, dest := range c.destinations {
		for _, message := range dest.messages {
			if !message.due.IsZero() && now.Before(message.due) {
				next = minTime(next, message.due)
			}
			for target, att := range message.attempts {
				if att.due.IsZero() || message.deliveredGroups[target.group] {
					continue
				}
				if target.consumer != nil && (target.consumer.stopped || target.consumer.draining) {
					continue
				}
				if now.Before(att.due) {
					next = minTime(next, att.due)
				}
			}
		}
	}
	for consumer := range c.consumers {
		if consumer.ackDeadline <= 0 {
			continue
		}
		for delivery := range consumer.inflight {
			due := delivery.deliveredAt.Add(consumer.ackDeadline)
			next = minTime(next, due)
		}
	}
	return next, !next.IsZero()
}

func minTime(current, candidate time.Time) time.Time {
	if candidate.IsZero() {
		return current
	}
	if current.IsZero() || candidate.Before(current) {
		return candidate
	}
	return current
}

func sortedInflight(inflight map[*settler]struct{}, filter func(*settler) bool) []*settler {
	out := make([]*settler, 0, len(inflight))
	for delivery := range inflight {
		if filter == nil || filter(delivery) {
			out = append(out, delivery)
		}
	}
	slices.SortFunc(out, func(a, b *settler) int {
		return cmp.Compare(a.message.sequence, b.message.sequence)
	})
	return out
}

func (c *conn) expireDeadlinesLocked() {
	c.expireDeadlinesAtLocked(c.clock.Now())
}

func (c *conn) expireDeadlinesAtLocked(now time.Time) {
	for consumer := range c.consumers {
		if consumer.ackDeadline <= 0 {
			continue
		}
		deliveries := sortedInflight(consumer.inflight, func(d *settler) bool {
			return !now.Before(d.deliveredAt.Add(consumer.ackDeadline))
		})
		for _, delivery := range deliveries {
			c.requeueDeliveryLocked(delivery, now)
		}
	}
}

func (c *conn) requeueDeliveryLocked(delivery *settler, now time.Time) {
	delivery.mu.Lock()
	if delivery.settled {
		delivery.mu.Unlock()
		return
	}
	delivery.retireLocked()
	delivery.lost = true
	delivery.mu.Unlock()
	delivery.consumer.drainRetiredLocked()
	consumer := delivery.consumer
	name := delivery.message.message.Destination
	delivery.message.recordRequeue(consumer, now)
	if dest, ok := c.destinations[name]; ok {
		dest.requeueLocked(delivery.message)
	}
}

// drainRetiredLocked removes already-retired deliveries sitting unread in
// cs.messages while preserving the FIFO order of live deliveries.
// Caller must hold c.mu.
func (cs *consumer) drainRetiredLocked() {
	if cs.stopped {
		return
	}
	n := len(cs.messages)
	if n == 0 {
		return
	}
	var kept []driver.InboundMessage
	for range n {
		select {
		case msg, ok := <-cs.messages:
			if !ok {
				return
			}
			if s, ok := msg.Settle.(*settler); ok && s.settled {
				continue
			}
			kept = append(kept, msg)
		default:
			goto restore
		}
	}
restore:
	for _, msg := range kept {
		select {
		case cs.messages <- msg:
		default:
		}
	}
}

// requeueLocked inserts message at its ascending sequence position unless it is
// already present in the destination queue. A message stays queued while any member
// group still lacks it, so a requeue can find it there. A second entry would never
// leave: once every group holds the message, no consumer is eligible for the extra copy.
func (d *destination) requeueLocked(message *queuedMessage) {
	if slices.Contains(d.messages, message) {
		return
	}
	idx := len(d.messages)
	for i, existing := range d.messages {
		if message.sequence < existing.sequence {
			idx = i
			break
		}
	}
	d.messages = slices.Insert(d.messages, idx, message)
}

func (c *conn) dropInFlightLocked(op string) {
	now := c.clock.Now()
	for consumer := range c.consumers {
		select {
		case consumer.errs <- classify(op, driver.KindTransient, errors.New("injected connection fault")):
		default:
		}
		for _, delivery := range sortedInflight(consumer.inflight, nil) {
			c.requeueDeliveryLocked(delivery, now)
		}
	}
	c.dispatchLocked()
	c.signalWake()
}

func (d *destination) hasEligibleConsumer() bool {
	for _, consumer := range d.order {
		if consumer.stopped || consumer.draining || consumer.paused[d.spec.Name] {
			continue
		}
		if consumer.canReceive(d.spec.Name) {
			return true
		}
	}
	return false
}

func (c *conn) recordDeliveryLocked(dest *destination, cs *consumer, msg *queuedMessage, delivery *settler, idx int) {
	cs.outstanding++
	cs.unsettled[dest.spec.Name]++
	cs.inflight[delivery] = struct{}{}
	if msg.deliveredGroups == nil {
		msg.deliveredGroups = make(map[string]bool)
	}
	msg.deliveredGroups[cs.cfg.Group] = true
	key := msg.key
	if key != "" {
		dest.affinity[affinityKey{group: cs.cfg.Group, key: key}] = cs
		cs.unsettledKey[deliveryKey{destination: dest.spec.Name, key: key}]++
	}
	if idx >= 0 && c.messageComplete(dest, msg) {
		dest.messages = append(dest.messages[:idx], dest.messages[idx+1:]...)
	}
}

func (c *conn) dispatchLocked() {
	c.dispatchAtLocked(c.clock.Now())
}

func (c *conn) dispatchAtLocked(now time.Time) {
	for _, name := range c.destinationNamesLocked() {
		dest := c.destinations[name]
		for i := 0; i < len(dest.messages) && dest.hasEligibleConsumer(); {
			msg := dest.messages[i]
			if msg.attempts == nil && !dest.delayChanged && now.Before(msg.due) {
				break // Messages are in sequence order under one delay, so every later one is due later still.
			}
			cs := dest.selectConsumer(msg, now)
			if cs == nil {
				i++
				continue
			}
			inbound, delivery := c.inboundAtLocked(cs, dest.spec.Name, msg, now)
			// This cannot block while c.mu is held: the channel has room for the whole
			// budget, and a retired delivery leaves it before its slot is freed.
			cs.messages <- inbound
			c.recordDeliveryLocked(dest, cs, msg, delivery, i)
		}
	}
}

func (c *conn) destinationNamesLocked() []string {
	names := make([]string, 0, len(c.destinations))
	for name := range c.destinations {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// selectConsumer picks the next consumer message can be handed to now. Groups are
// tried in attach order; a key held by one consumer goes only to that consumer. A holder
// that cannot take the message makes only its own group wait, not the groups behind it.
func (d *destination) selectConsumer(message *queuedMessage, now time.Time) *consumer {
	for i, first := range d.order {
		group := first.cfg.Group
		if message.deliveredGroups[group] || slices.ContainsFunc(d.order[:i], func(cs *consumer) bool { return cs.cfg.Group == group }) {
			continue
		}
		holder := d.affinity[affinityKey{group: group, key: message.key}]
		var ready []*consumer
		for _, cs := range d.order[i:] {
			if cs.cfg.Group != group || (holder != nil && cs != holder) || !cs.eligibleFor(message, d.spec.Name) {
				continue
			}
			if now.Before(message.effectiveDue(cs)) {
				continue
			}
			ready = append(ready, cs)
		}
		if len(ready) == 0 {
			continue
		}
		if holder != nil {
			return holder
		}
		// A consumer without a prefetch budget gets a second message only when no group peer is idle.
		busy := func(cs *consumer) bool { return cs.cfg.Prefetch <= 0 && len(cs.messages) > 0 }
		if slices.ContainsFunc(ready, func(cs *consumer) bool { return !busy(cs) }) {
			ready = slices.DeleteFunc(ready, busy)
		}
		next := d.next[group] % len(ready)
		d.next[group] = next + 1
		return ready[next]
	}
	return nil
}

// messageComplete reports whether every group with a claim on dest has received message.
// A named group keeps its claim after its consumers leave, so the message waits for it. A
// group whose floor is at or above the message has no claim: visible never offers it the
// message, so waiting for it would strand the message for the life of the connection. The
// anonymous group counts only while an ungrouped consumer is attached. A destination with
// no claim at all retires nothing.
func (c *conn) messageComplete(dest *destination, message *queuedMessage) bool {
	groups := 0
	for name, group := range c.groups {
		if !group.members[dest.spec.Name] || message.sequence <= group.positions[dest.spec.Name] {
			continue
		}
		groups++
		if !message.deliveredGroups[name] {
			return false
		}
	}
	for _, cs := range dest.order {
		if cs.stopped || cs.draining || cs.cfg.Group != "" {
			continue
		}
		if message.sequence <= cs.startAfter[dest.spec.Name] {
			continue
		}
		groups++
		if !message.deliveredGroups[""] {
			return false
		}
	}
	return groups > 0
}

func (c *consumer) canReceive(destination string) bool {
	if c.cfg.Prefetch > 0 && c.outstanding >= c.cfg.Prefetch {
		return false
	}
	if c.cfg.Ordering == driver.OrderingPartition {
		for peer := range c.conn.destinations[destination].consumers {
			if peer.cfg.Group == c.cfg.Group && peer.unsettled[destination] > 0 {
				return false
			}
		}
		return true
	}
	return c.unsettled[destination] < destinationLimit(c.cfg, destination)
}

func destinationLimit(cfg driver.ConsumerConfig, destination string) int {
	limit, ok := cfg.PerDestination[destination]
	if !ok {
		limit = cfg.Prefetch
	}
	return max(limit, 1)
}

func (c *consumer) visible(message *queuedMessage, destination string) bool {
	return message.sequence > c.startAfter[destination]
}

// eligibleFor reports whether c can be given message from destination now:
// still attached, not paused there, inside its prefetch budget, and past the
// floor its group was created at. One selection asks this question at several
// points, so the decision is stated once.
func (c *consumer) eligibleFor(message *queuedMessage, destination string) bool {
	return !c.stopped && !c.draining && !c.paused[destination] &&
		c.canReceive(destination) && c.visible(message, destination)
}

func (c *conn) inboundAtLocked(cs *consumer, destination string, msg *queuedMessage, now time.Time) (driver.InboundMessage, *settler) {
	c.nextRef.Add(1)
	delivery := &settler{conn: c, consumer: cs, message: msg, deliveredAt: now}
	return driver.InboundMessage{
		Destination:      destination,
		Key:              cloneBytes(msg.message.Key),
		Headers:          cloneHeaders(msg.message.Headers),
		Body:             cloneBytes(msg.message.Body),
		DeliveryCount:    deliveryCount(cs.effectiveCapabilities(), msg.effectiveDeliveryCount(cs)),
		ReceivedAt:       now,
		EnqueuedAt:       msg.enqueuedAt,
		EnqueuedAtSource: driver.EnqueueSourceBroker,
		Ref:              driver.BrokerRef{Tag: c.nextRef.Load(), Raw: destination},
		Settle:           delivery,
	}, delivery
}

// Backlog reports queue depth and, when available, the enqueue time of each destination's head message.
func (c *consumer) Backlog(ctx context.Context) (map[string]driver.BacklogSample, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("backlog", driver.KindTransient, err)
	}
	if !c.effectiveCapabilities().LagQueryable {
		return nil, classify("backlog", driver.KindFatal, driver.ErrUnsupported)
	}
	c.conn.mu.Lock()
	defer c.conn.mu.Unlock()
	c.conn.dispatchLocked()
	out := make(map[string]driver.BacklogSample, len(c.destinations))
	for _, name := range c.destinations {
		// Same stopped-consumer case as Lag: a destination pruned after Stop is
		// gone from the connection while its name remains on this consumer.
		destination, ok := c.conn.destinations[name]
		if !ok {
			return nil, classify("backlog", driver.KindNotFound, driver.ErrDestinationMissing)
		}
		out[name] = c.backlogSampleLocked(destination, name)
	}
	return out, nil
}

func (c *consumer) backlogSampleLocked(dest *destination, name string) driver.BacklogSample {
	var sample driver.BacklogSample
	group := c.cfg.Group
	for _, message := range dest.messages {
		if !c.visible(message, name) || message.deliveredGroups[group] {
			continue
		}
		sample.Lag++
		if !message.enqueuedAt.IsZero() &&
			(sample.HeadEnqueuedAt.IsZero() || message.enqueuedAt.Before(sample.HeadEnqueuedAt)) {
			sample.HeadEnqueuedAt = message.enqueuedAt
		}
	}
	if !sample.HeadEnqueuedAt.IsZero() {
		sample.HeadSource = driver.EnqueueSourceBroker
	}
	return sample
}

func dedupStrings(values []string) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		if !slices.Contains(out, value) {
			out = append(out, value)
		}
	}
	return out
}

func deliveryCount(caps driver.Capabilities, count int) int {
	if !caps.NativeDeliveryCount {
		return -1
	}
	return count
}

func cloneBytes(v []byte) []byte { return append([]byte(nil), v...) }

func cloneHeaders(v []driver.Header) []driver.Header {
	out := make([]driver.Header, len(v))
	for i, h := range v {
		out[i] = driver.Header{Key: h.Key, Value: cloneBytes(h.Value)}
	}
	return out
}

func classify(op string, kind driver.Kind, err error) error {
	if err == nil {
		return nil
	}
	return &driver.Error{Driver: "inmem", Op: op, K: kind, Err: err}
}
