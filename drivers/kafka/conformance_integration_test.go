//go:build integration

package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/driver/conformance"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestConformance(t *testing.T) {
	t.Parallel()
	requireBroker(t)
	// RebalanceDrainTimeout must cover a retried leave. A leave right after an assignment can
	// cancel the session while its offset fetch is in flight. The client then closes that
	// connection and sends the leave again after its first retry backoff, about 250ms.
	report := conformance.Run(t, conformance.Suite{
		Driver: delayRecordingDriver{},
		Config: driver.Config{
			Endpoints:             []string{kafkaEndpoint},
			ClientID:              "brokerkit-kafka-conformance",
			RebalanceDrainTimeout: time.Second,
		},
		NewInspector: kafkaInspector,
		NewFaultInjector: func(raw driver.Conn) (conformance.FaultInjector, error) {
			if wrapped, ok := raw.(*delayRecordingConn); ok {
				raw = wrapped.conn
			}
			return kafkaFaultInjector(raw)
		},
		NewDeadlineFixture: func(raw driver.Conn) (conformance.DeadlineFixture, error) {
			if wrapped, ok := raw.(*delayRecordingConn); ok {
				raw = wrapped.conn
			}
			return newDeadlineFixture(raw)
		},
	})
	// The window checks skip themselves for a driver that never holds several records of a
	// partition. This one does, so a skip means that they stopped testing it.
	for _, profile := range report.Profiles {
		for _, group := range profile.Groups {
			if group.Name == "window" && len(group.Skipped) > 0 {
				t.Errorf("%s profile skipped window checks: %+v", profile.Profile, group.Skipped)
			}
		}
	}
}

type delayDeclaration struct {
	at    time.Time
	delay time.Duration
}

type delayRecordingDriver struct {
	Driver
}

func (d delayRecordingDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	opened, err := d.Driver.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	base, ok := opened.(*conn)
	if !ok {
		return opened, nil
	}
	wrapped := &delayRecordingConn{
		conn:   base,
		delays: make(map[string][]delayDeclaration),
		closed: make(chan struct{}),
	}
	go wrapped.refreshMetadata()
	return wrapped, nil
}

type delayRecordingConn struct {
	*conn
	mu     sync.RWMutex
	delays map[string][]delayDeclaration

	closeOnce sync.Once
	closed    chan struct{}
}

// refreshMetadata keeps the client asking for metadata. franz-go reports an unknown topic only after
// several refreshes, which are 5s apart by default, so each check that publishes to a missing topic
// would otherwise take 20s.
func (c *delayRecordingConn) refreshMetadata() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-c.closed:
			return
		case <-ticker.C:
			c.client.ForceMetadataRefresh()
		}
	}
}

func (c *delayRecordingConn) Close(ctx context.Context) error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.conn.Close(ctx)
}

func (c *delayRecordingConn) Admin() driver.Admin {
	return &delayRecordingAdmin{
		inner: c.conn.Admin().(*admin),
		owner: c,
	}
}

func (c *delayRecordingConn) recordDestinationDelays(destinations []driver.DestinationSpec) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := clock.NewReal().Now()
	for _, destination := range destinations {
		history := c.delays[destination.Name]
		if len(history) > 0 && history[len(history)-1].delay == destination.Delay {
			continue
		}
		c.delays[destination.Name] = append(history, delayDeclaration{at: now, delay: destination.Delay})
	}
}

func (c *delayRecordingConn) clearDestinationDelay(destination string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.delays, destination)
}

type delayRecordingAdmin struct {
	inner *admin
	owner *delayRecordingConn
}

var (
	_ driver.Admin       = (*delayRecordingAdmin)(nil)
	_ driver.Maintenance = (*delayRecordingAdmin)(nil)
)

func (a *delayRecordingAdmin) EnsureTopology(ctx context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	diff, err := a.inner.EnsureTopology(ctx, spec)
	if err != nil {
		return diff, err
	}
	a.owner.recordDestinationDelays(spec.Destinations)
	return diff, nil
}

func (a *delayRecordingAdmin) DescribeTopology(ctx context.Context, names []string) (driver.TopologyState, error) {
	return a.inner.DescribeTopology(ctx, names)
}

func (a *delayRecordingAdmin) Purge(ctx context.Context, destination string) (int64, error) {
	return a.inner.Purge(ctx, destination)
}

func (a *delayRecordingAdmin) Prune(ctx context.Context, names []string) ([]driver.PruneResult, error) {
	results, err := a.inner.Prune(ctx, names)
	if err != nil {
		return results, err
	}
	for _, result := range results {
		if result.Deleted || result.Reason == "destination does not exist" {
			a.owner.clearDestinationDelay(result.Name)
		}
	}
	return results, nil
}

func kafkaInspector(raw driver.Conn) (conformance.Inspect, error) {
	var (
		base     *conn
		recorder *delayRecordingConn
	)
	switch typed := raw.(type) {
	case *delayRecordingConn:
		recorder = typed
		base = typed.conn
	case *conn:
		base = typed
	default:
		return nil, errors.New("Kafka inspector received a different connection")
	}
	admin := kadm.NewClient(base.client)
	return func(ctx context.Context, destination string) (conformance.BrokerView, error) {
		if err := ctx.Err(); err != nil {
			return conformance.BrokerView{}, err
		}

		var active []*consumer
		base.mu.RLock()
		for consumer := range base.consumers {
			active = append(active, consumer)
		}
		base.mu.RUnlock()

		var (
			sharedGroup string
			unsettled   int64
			finished    int64 // settled behind an earlier record, so the stored position has not passed them
		)
		matches := 0
		for _, consumer := range active {
			consumer.mu.Lock()
			_, subscribed := consumer.budgets[destination]
			if subscribed && !consumer.stopped {
				if matches == 0 {
					sharedGroup = consumer.group
				} else if consumer.group == "" || consumer.group != sharedGroup {
					consumer.mu.Unlock()
					return conformance.BrokerView{}, fmt.Errorf("kafka inspector: destination %q has multiple live consumers with different groups (%q vs %q)", destination, sharedGroup, consumer.group)
				}
				matches++
				unsettled += int64(consumer.unsettled[destination])
				for key, o := range consumer.owned {
					if key.destination != destination {
						continue
					}
					for _, e := range o.entries {
						if e.state == entrySettled {
							finished++
						}
					}
				}
			}
			consumer.mu.Unlock()
		}
		starts, err := listKafkaOffsetsWithTimeout(ctx, clock.NewReal(), backlogOffsetLookupTimeout, func(listCtx context.Context) (kadm.ListedOffsets, error) {
			return admin.ListStartOffsets(listCtx, destination)
		})
		if err != nil {
			return conformance.BrokerView{}, classifyKafkaOffsetError("inspect", err)
		}
		ends, err := listKafkaOffsetsWithTimeout(ctx, clock.NewReal(), backlogOffsetLookupTimeout, func(listCtx context.Context) (kadm.ListedOffsets, error) {
			return admin.ListEndOffsets(listCtx, destination)
		})
		if err != nil {
			return conformance.BrokerView{}, classifyKafkaOffsetError("inspect", err)
		}
		endPartitions, ok := ends[destination]
		if !ok {
			return conformance.BrokerView{}, classify("inspect", driver.KindNotFound, fmt.Errorf("destination %q is missing: %w", destination, driver.ErrDestinationMissing))
		}

		var committed kadm.OffsetResponses
		if matches > 0 && sharedGroup != "" {
			committed, err = admin.FetchOffsets(ctx, sharedGroup)
			if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
				return conformance.BrokerView{}, classifyKafkaOffsetError("inspect", err)
			}
		}

		var ready int64
		committedOffsets := make(map[int32]int64)
		for partition, end := range endPartitions {
			start, ok := starts.Lookup(destination, partition)
			if !ok {
				return conformance.BrokerView{}, fmt.Errorf("kafka inspector: destination %q partition %d has no start offset", destination, partition)
			}
			committedOffset := start.Offset
			if matches > 0 && sharedGroup != "" {
				if response, exists := committed.Lookup(destination, partition); exists {
					if response.Err != nil {
						return conformance.BrokerView{}, classifyKafkaOffsetError("inspect", response.Err)
					}
					if response.At >= 0 {
						committedOffset = response.At
					}
				}
			}
			if end.Offset > committedOffset {
				ready += end.Offset - committedOffset
				committedOffsets[partition] = committedOffset
			}
		}
		auxiliary, err := countDeferredRecords(ctx, base, recorder, destination, committedOffsets)
		if err != nil {
			return conformance.BrokerView{}, err
		}
		// Kafka reports committed and retained offsets, not deliveries already
		// handed to Messages. Keep those driver-held deliveries in Unsettled and
		// subtract the not-yet-due records counted as Auxiliary, so Ready is the
		// count a caller can still ask for.
		ready -= unsettled
		ready -= finished
		ready -= auxiliary
		if ready < 0 {
			ready = 0
		}
		return conformance.BrokerView{Ready: ready, Unsettled: unsettled, Auxiliary: auxiliary}, nil
	}, nil
}

// inspectorConsumerDelay returns the delay of a live consumer that subscribed to
// the destination, for a record the connection has no declaration for at all.
// The topology that declares a destination declares its delay with it, so this
// is the exception rather than the rule.
func inspectorConsumerDelay(connection *conn, destination string) (time.Duration, bool) {
	connection.mu.RLock()
	active := make([]*consumer, 0, len(connection.consumers))
	for consumer := range connection.consumers {
		active = append(active, consumer)
	}
	connection.mu.RUnlock()
	for _, consumer := range active {
		consumer.mu.Lock()
		delay, known := consumer.cfg.Delays[destination]
		subscribed := !consumer.stopped
		if _, ok := consumer.budgets[destination]; !ok {
			subscribed = false
		}
		consumer.mu.Unlock()
		if subscribed && known {
			return delay, true
		}
	}
	return 0, false
}

func countDeferredRecords(ctx context.Context, base *conn, recorder *delayRecordingConn, destination string, offsets map[int32]int64) (int64, error) {
	if len(offsets) == 0 {
		return 0, nil
	}
	fallback, hasFallback := inspectorConsumerDelay(base, destination)
	partitions := map[string]map[int32]kgo.Offset{destination: {}}
	var expected int64
	for partition, offset := range offsets {
		partitions[destination][partition] = kgo.NewOffset().At(offset)
	}
	ends, err := kadm.NewClient(base.client).ListEndOffsets(ctx, destination)
	if err != nil {
		return 0, classifyKafkaOffsetError("inspect", err)
	}
	for partition, end := range ends[destination] {
		if offset, ok := offsets[partition]; ok && end.Offset > offset {
			expected += end.Offset - offset
		}
	}
	if expected == 0 {
		return 0, nil
	}

	opts := append([]kgo.Opt(nil), base.clientOpts...)
	opts = append(opts,
		kgo.ConsumePartitions(partitions),
		kgo.FetchMaxWait(50*time.Millisecond),
	)
	probe, err := kgo.NewClient(opts...)
	if err != nil {
		return 0, classify("inspect", driver.KindFatal, err)
	}
	defer probe.Close()

	var (
		fetched   int64
		auxiliary int64
	)
	for fetched < expected {
		fetches := probe.PollRecords(ctx, int(expected-fetched))
		for _, fetchErr := range fetches.Errors() {
			if errors.Is(fetchErr.Err, context.Canceled) || errors.Is(fetchErr.Err, context.DeadlineExceeded) {
				if ctx.Err() != nil {
					return 0, ctx.Err()
				}
				continue
			}
			return 0, classifyKafkaOffsetError("inspect", fetchErr.Err)
		}
		records := fetches.Records()
		if len(records) == 0 {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			continue
		}
		for _, record := range records {
			// A record's own publish instant decides which delay deferred it:
			// a destination defers a record by the delay it declares, and a
			// destination that declared none until after this record was
			// published did not defer it. A record the connection has no
			// declaration for falls back to a live consumer's config, and one
			// with neither is ready as it stands.
			var (
				delay time.Duration
				known bool
			)
			if recorder != nil {
				delay, known = recorder.destinationDelayAt(destination, record.Timestamp)
			}
			if !known {
				delay, known = fallback, hasFallback
			}
			if !known || delay <= 0 || record.Timestamp.IsZero() {
				continue
			}
			// The same due time the consumer derives, including the rounding to
			// the resolution the broker stores a timestamp at: a record this
			// count calls ready is one the consumer would admit now.
			due := record.Timestamp.Truncate(kafkaTimestampPrecision).Add(kafkaTimestampPrecision).Add(delay)
			if due.After(clock.NewReal().Now()) {
				auxiliary++
			}
		}
		fetched += int64(len(records))
	}
	return auxiliary, nil
}

// destinationDelayAt reports the delay the destination had declared for a
// record published at instant at, and whether it had declared one at all. A
// record published before the destination's first declaration was not deferred
// by it, which a caller reads as a zero delay and reports as ready.
//
// A record's timestamp is the publish instant rounded down to the millisecond
// the broker stores, so a declaration anywhere inside that millisecond is in
// force for the record. This history lives strictly in the integration test
// wrapper so production connections never retain unbounded destination state.
func (c *delayRecordingConn) destinationDelayAt(destination string, at time.Time) (time.Duration, bool) {
	latest := at.Truncate(kafkaTimestampPrecision).Add(kafkaTimestampPrecision)
	c.mu.RLock()
	defer c.mu.RUnlock()
	var (
		delay time.Duration
		known bool
	)
	for _, declared := range c.delays[destination] {
		if declared.at.After(latest) {
			break
		}
		delay, known = declared.delay, true
	}
	return delay, known
}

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
