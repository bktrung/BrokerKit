package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/wire"
)

// partitionKeyHeader carries OutboundMessage.Key outside cloudEvents: because fanout ignores routing keys.
const partitionKeyHeader = "x-brokerkit-partition-key"

var consumerSequence atomic.Uint64

type teardownState uint8

const (
	teardownOpen teardownState = iota
	teardownDraining
	teardownStopped
	teardownTearingDown
	teardownFinished
)

type consumer struct {
	conn                 *conn
	cfg                  driver.ConsumerConfig
	clock                clock.Clock
	trustBrokerTimestamp bool
	lanes                []*lane
	byName               map[string]*lane
	messages             chan driver.InboundMessage
	errors               *errorBuffer
	stoppedC             chan struct{}
	forwarderStopC       chan struct{}
	// Test-only synchronization seams; nil in production.
	forwarderExitHook func()
	readerSendHook    func(*lane)
	cancelHook        func()
	channelCloseHook  func(*lane) error

	mu           sync.Mutex
	state        teardownState
	teardownDone chan struct{} // fresh per teardown attempt; wakes waiters to re-inspect state

	outstanding int
	settlers    map[*settler]struct{}
	admitted    int // settlers currently charged to broker prefetch windows

	readers           sync.WaitGroup
	forward           sync.WaitGroup
	events            sync.WaitGroup
	forwarderStopOnce sync.Once
	stoppedOnce       sync.Once
}

type lane struct {
	owner       *consumer
	destination string
	channel     *amqp.Channel
	// channelMu serializes channel RPCs (AMQP replies are uncorrelated) and guards tag.
	channelMu       sync.Mutex
	closeMu         sync.Mutex
	closeOutcome    *laneCloseOutcome
	tag             string
	prefetch        int
	deliveriesMu    sync.Mutex // guards deliveries, staleDeliveries, draining, and generation together
	deliveries      <-chan amqp.Delivery
	staleDeliveries []<-chan amqp.Delivery
	draining        <-chan amqp.Delivery
	generation      uint64
	replacedC       chan struct{}
	pending         chan laneDelivery
	resume          chan struct{}
	emitting        atomic.Int32
	// Admission fields guarded by owner.mu.
	admissionLimit int
	admitted       int
	admissionWake  chan struct{}

	mu     sync.Mutex
	paused bool
}

type laneDelivery struct {
	amqp.Delivery
	generation uint64
}

type laneCloseOutcome struct {
	done chan struct{}
}

var (
	_ driver.Consumer      = (*consumer)(nil)
	_ driver.BacklogReader = (*consumer)(nil)
)

type consumerConstructionPhase uint8

const (
	consumerConstructionStarted consumerConstructionPhase = iota
	consumerConstructionLaneReady
	consumerConstructionReady
)

var consumerConstructionHook func(*consumer, consumerConstructionPhase)

func newConsumer(ctx context.Context, conn *conn, cfg driver.ConsumerConfig) (*consumer, error) {
	seen := make(map[string]struct{}, len(cfg.Destinations))
	for _, destination := range cfg.Destinations {
		if _, exists := seen[destination]; exists {
			return nil, classify("consumer", driver.KindFatal, fmt.Errorf("duplicate destination %q", destination))
		}
		seen[destination] = struct{}{}
	}
	if err := validateBrokerPrefetch(cfg, conn.brokerPrefetch); err != nil {
		return nil, classify("consumer", driver.KindFatal, err)
	}

	c := &consumer{
		conn:                 conn,
		cfg:                  cfg,
		clock:                clock.NewReal(),
		trustBrokerTimestamp: conn.trustBrokerTimestamp,
		byName:               make(map[string]*lane, len(cfg.Destinations)),
		messages:             make(chan driver.InboundMessage, totalPrefetch(cfg, conn.brokerPrefetch)),
		errors:               newErrorBuffer(),
		stoppedC:             make(chan struct{}),
		forwarderStopC:       make(chan struct{}),
		settlers:             make(map[*settler]struct{}),
	}
	rollback := func(err error) (*consumer, error) { //nolint:contextcheck // construction rollback must close opened lanes even after caller cancel
		_ = c.rollbackConstruction()
		return nil, err
	}
	if hook := consumerConstructionHook; hook != nil {
		hook(c, consumerConstructionStarted)
	}
	for index, destination := range cfg.Destinations {
		prefetch := effectivePrefetch(cfg, destination, index, conn.brokerPrefetch)
		channel, err := conn.openChannel(ctx)
		if err != nil {
			return rollback(classifyAMQP("consumer", driver.KindTransient, err))
		}
		if err := channel.Qos(prefetch, 0, false); err != nil {
			_ = conn.awaitChannelClose(ctx, conn.startChannelClose(channel))
			return rollback(classifyAMQP("consumer", driver.KindFatal, err))
		}
		tag := nextConsumerTag()
		// Register cancel/close listeners before Consume so early shutdowns are not dropped silently.
		cancels := channel.NotifyCancel(make(chan string, 1))
		closes := channel.NotifyClose(make(chan *amqp.Error, 1))
		exclusive := c.consumeExclusive(destination)
		deliveries, err := channel.Consume(destination, tag, false, exclusive, false, false, nil)
		if err != nil {
			_ = conn.awaitChannelClose(ctx, conn.startChannelClose(channel))
			if exclusive && isExclusiveUseRefusal(err) {
				return rollback(classify("consumer", driver.KindFatal, fmt.Errorf("exclusive consumer refused: %w", err)))
			}
			return rollback(classifyAMQP("consumer", driver.KindNotFound, err))
		}
		lane := &lane{
			owner:          c,
			destination:    destination,
			channel:        channel,
			tag:            tag,
			prefetch:       prefetch,
			admissionLimit: cfg.DestinationPrefetch(index),
			admissionWake:  make(chan struct{}, 1),
			deliveries:     deliveries,
			generation:     1,
			replacedC:      make(chan struct{}, 1),
			pending:        make(chan laneDelivery, prefetch),
			resume:         make(chan struct{}),
		}
		if cfg.Prefetch <= 0 {
			lane.admissionLimit = 0
		}
		c.mu.Lock()
		c.lanes = append(c.lanes, lane)
		c.byName[destination] = lane
		c.mu.Unlock()
		c.readers.Go(func() { c.readDeliveries(lane) })
		c.forward.Go(func() { c.emitMessages(lane) })
		c.events.Add(2)
		go c.watchClose(closes)
		go c.watchCancel(lane, cancels)
		if hook := consumerConstructionHook; hook != nil {
			hook(c, consumerConstructionLaneReady)
		}
	}
	if conn.brokerPrefetch > 0 {
		conn.log().Info(
			"RabbitMQ consumer opened with broker prefetch",
			"option", brokerPrefetchOption,
			"value", conn.brokerPrefetch,
			"destinations", len(cfg.Destinations),
		)
	}
	return c, nil
}

func totalPrefetch(cfg driver.ConsumerConfig, brokerPrefetch int) int {
	total := 0
	for index, destination := range cfg.Destinations {
		total += effectivePrefetch(cfg, destination, index, brokerPrefetch)
	}
	if cfg.Prefetch > 0 && cfg.Prefetch < total {
		total = cfg.Prefetch
	}
	if total < 1 {
		return 1
	}
	return total
}

func validateBrokerPrefetch(cfg driver.ConsumerConfig, brokerPrefetch int) error {
	if brokerPrefetch == 0 {
		return nil
	}
	for index, destination := range cfg.Destinations {
		coreWindow := cfg.DestinationPrefetch(index)
		if brokerPrefetch < coreWindow {
			return fmt.Errorf(
				"rabbitmq: invalid %s %d for destination %q: must be at least core window %d",
				brokerPrefetchOption, brokerPrefetch, destination, coreWindow,
			)
		}
	}
	return nil
}

func effectivePrefetch(cfg driver.ConsumerConfig, _ string, index, brokerPrefetch int) int {
	if brokerPrefetch > 0 {
		return brokerPrefetch
	}
	return cfg.DestinationPrefetch(index)
}

const closeLockWait = time.Second

// closeLanesWithContext closes each lane once under channelMu when free (up to closeLockWait
// across all lanes) so an overlapping Cancel cannot steal close-ok indefinitely.
func (c *consumer) closeLanesWithContext(ctx context.Context, op string) error {
	deadline := c.clock.Now().Add(closeLockWait)
	for _, lane := range c.lanes {
		lane.closeMu.Lock()
		outcome := lane.closeOutcome
		if outcome != nil {
			lane.closeMu.Unlock()
			if err := waitLaneClose(ctx, outcome); err != nil {
				return classify(op, driver.KindTransient, err)
			}
			continue
		}
		if err := ctx.Err(); err != nil {
			lane.closeMu.Unlock()
			return classify(op, driver.KindTransient, err)
		}
		locked, forced := lockBeforeContext(ctx, c.clock, &lane.channelMu, deadline)
		if !locked && !forced {
			err := ctx.Err()
			lane.closeMu.Unlock()
			if err == nil {
				err = context.DeadlineExceeded
			}
			return classify(op, driver.KindTransient, err)
		}
		outcome = &laneCloseOutcome{done: make(chan struct{})}
		lane.closeOutcome = outcome
		lane.closeMu.Unlock()

		closeFn := lane.channel.Close
		if hook := c.channelCloseHook; hook != nil {
			closeFn = func() error { return hook(lane) }
		}
		finish := func(_ error) {
			lane.closeMu.Lock()
			if locked {
				lane.channelMu.Unlock()
			}
			close(outcome.done)
			lane.closeMu.Unlock()
		}
		c.conn.startChannelCloseWithFinish(closeFn, finish)
		if err := waitLaneClose(ctx, outcome); err != nil {
			return classify(op, driver.KindTransient, err)
		}
	}
	return nil
}

func waitLaneClose(ctx context.Context, outcome *laneCloseOutcome) error {
	select {
	case <-outcome.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func lockBeforeContext(ctx context.Context, clk clock.Clock, mu *sync.Mutex, deadline time.Time) (locked, deadlineReached bool) {
	for wait := time.Millisecond; ; wait = min(2*wait, 20*time.Millisecond) {
		if err := ctx.Err(); err != nil {
			return false, false
		}
		if mu.TryLock() {
			return true, false
		}
		if !clk.Now().Before(deadline) {
			return false, true
		}
		timer := clk.Timer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return false, false
		}
	}
}

func (c *consumer) rollbackConstruction() error {
	c.mu.Lock()
	c.state = teardownStopped
	c.mu.Unlock()
	c.stopSignals()
	_ = c.closeLanesWithContext(context.Background(), "consumer_rollback")
	c.readers.Wait()
	c.forward.Wait()
	c.events.Wait()
	if c.errors != nil {
		c.errors.close()
	}
	return nil
}

// Messages returns the channel of delivered messages. The channel closes when Stop or Release completes.
func (c *consumer) Messages() <-chan driver.InboundMessage { return c.messages }

// Errors returns asynchronous consumer errors. The channel closes when Stop or Release completes.
func (c *consumer) Errors() <-chan error { return c.errors.out }

// nextConsumerTag generates a fresh tag; RabbitMQ rejects reusing a cancelled tag with NOT_ALLOWED.
func nextConsumerTag() string {
	return "brokerkit-consumer-" + strconv.FormatUint(consumerSequence.Add(1), 10)
}

func (c *consumer) consumeExclusive(destination string) bool {
	return c.cfg.Exclusive && (c.conn == nil || !c.conn.isSingleActiveConsumer(destination))
}

func isExclusiveUseRefusal(err error) bool {
	amqpErr, ok := errors.AsType[*amqp.Error](err)
	return ok && amqpErr.Code == 403 && strings.Contains(amqpErr.Reason, "in exclusive use")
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

// releaseCancelledAdmissionsLocked frees prefetch window slots for older generations
// because the broker already reclaimed those unsettled deliveries on cancel.
func (c *consumer) releaseCancelledAdmissionsLocked(lane *lane) {
	released := false
	for s := range c.settlers {
		if s.counted && s.destination == lane.destination && s.generation < lane.generation {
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
		case <-c.stoppedC:
			return false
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
		case c.messages <- message:
		case <-c.forwarderStopC:
			c.release(admitted)
			return
		case <-c.stoppedC:
			c.release(admitted)
			return
		}
	}
}

func (c *consumer) admitMessage(lane *lane, item laneDelivery) *settler {
	lane.emitting.Add(1)
	defer lane.emitting.Add(-1)
	var admitted *settler
	for admitted == nil {
		c.mu.Lock()
		if c.state != teardownOpen {
			c.mu.Unlock()
			return nil
		}
		lane.mu.Lock()
		paused := lane.paused
		var resume <-chan struct{}
		if paused {
			resume = lane.resume
		}
		lane.mu.Unlock()
		stale := item.generation < lane.generation
		if !paused && (stale || ((c.cfg.Prefetch <= 0 || c.admitted < c.cfg.Prefetch) &&
			(lane.admissionLimit <= 0 || lane.admitted < lane.admissionLimit))) {
			admitted = &settler{owner: c, destination: lane.destination, delivery: item.Delivery, generation: item.generation, counted: !stale}
			c.settlers[admitted] = struct{}{}
			c.outstanding++
			if !stale {
				c.admitted++
				lane.admitted++
			}
		}
		c.mu.Unlock()
		if admitted == nil {
			select {
			case <-lane.admissionWake:
			case <-resume:
			case <-c.forwarderStopC:
				return nil
			case <-c.stoppedC:
				return nil
			}
		}
	}
	return admitted
}

func (c *consumer) hasDestination(destination string) bool {
	for _, lane := range c.lanes {
		if lane.destination == destination {
			return true
		}
	}
	return false
}

var _ driver.Pauser = (*consumer)(nil)

// effective returns the capabilities selected by the core, or the connection's
// when the core left them unset.
func (c *consumer) effective() driver.Capabilities {
	if c.cfg.Effective == nil {
		return c.conn.caps
	}
	return *c.cfg.Effective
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

func (c *consumer) watchCancel(lane *lane, cancels <-chan string) {
	defer c.events.Done()
	for {
		select {
		case _, ok := <-cancels:
			if !ok {
				c.attachReplacement(lane, nil)
				return
			}
		case <-c.stoppedC:
			return
		}
		c.reestablish(lane)
	}
}

func (c *consumer) reestablish(lane *lane) {
	if c.ending() {
		c.attachReplacement(lane, nil)
		return
	}
	c.sendError(classify("consumer", driver.KindNotification, fmt.Errorf("rabbitmq: broker cancelled the consumer for destination %q", lane.destination)))
	lane.channelMu.Lock()
	// Re-check under channelMu to stay ordered against Drain's cancel pass.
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

// reestablishFailure reports even 404/403 as KindTransient so the core rebuilds the consumer
// generation instead of keeping a dead lane running silently.
func reestablishFailure(destination string, err error) error {
	cause := err
	if isNotFound(err) {
		cause = errors.Join(driver.ErrDestinationMissing, err)
	}
	return classify("consumer", driver.KindTransient, fmt.Errorf("re-establishing destination %q: %w", destination, cause))
}

const maxSevereErrors = 4

type errorTier uint8

const (
	tierFatal errorTier = iota + 1
	tierSevere
	tierRecovery
	tierNote
)

type errorEntry struct {
	err error
	seq uint64
}

// errorBuffer coalesces consumer errors by severity so notifications and severe
// non-fatal reports can never evict fatal errors or the sole recovery signal.
// Pending tiers are delivered in order: fatal, severe non-fatal, recovery, notification.
// The relay goroutine starts lazily only when out is full and errors remain queued.
type errorBuffer struct {
	out chan error

	mu          sync.Mutex
	fatal       errorEntry
	fatalSeen   bool
	severe      []errorEntry
	recovery    errorEntry
	note        errorEntry
	seq         uint64
	closed      bool
	started     bool
	relayActive bool
	wake        chan struct{}
	stop        chan struct{}
	done        chan struct{}
}

func newErrorBuffer() *errorBuffer {
	return &errorBuffer{
		out:  make(chan error, 1),
		wake: make(chan struct{}, 1),
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
}

func (c *consumer) sendError(err error) {
	c.errors.send(err)
}

func (b *errorBuffer) send(err error) {
	if err == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.addLocked(err)
	if !b.relayActive {
		if entry, tier := b.peekLocked(); entry.err != nil {
			select {
			case b.out <- entry.err:
				b.consumeLocked(entry.seq, tier)
			default:
			}
		}
		if next, _ := b.peekLocked(); next.err != nil {
			b.relayActive = true
			if !b.started {
				b.started = true
				go b.run()
			}
			select {
			case b.wake <- struct{}{}:
			default:
			}
		}
		return
	}
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *errorBuffer) close() {
	b.mu.Lock()
	alreadyClosed, started := b.closed, b.started
	if !alreadyClosed {
		b.closed = true
		if started {
			close(b.stop)
		} else {
			close(b.out)
		}
	}
	b.mu.Unlock()
	if started {
		<-b.done
	}
}

func (b *errorBuffer) run() {
	defer close(b.done)
	defer close(b.out)
	for {
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return
		}
		if !b.relayActive {
			b.mu.Unlock()
			select {
			case <-b.wake:
			case <-b.stop:
				return
			}
			continue
		}
		entry, tier := b.peekLocked()
		if entry.err == nil {
			b.relayActive = false
			b.mu.Unlock()
			continue
		}
		b.mu.Unlock()
		select {
		case b.out <- entry.err:
			b.mu.Lock()
			b.consumeLocked(entry.seq, tier)
			b.mu.Unlock()
		case <-b.wake:
		case <-b.stop:
			return
		}
	}
}

func (b *errorBuffer) addLocked(err error) {
	b.seq++
	entry := errorEntry{err: err, seq: b.seq}
	kind, classified := driver.Classify(err)
	switch {
	case classified && kind == driver.KindFatal:
		b.fatalSeen = true
		if b.fatal.err == nil {
			b.fatal = entry
		}
	case classified && (kind == driver.KindNotFound || kind == driver.KindPermission || kind == driver.KindTooLarge):
		if len(b.severe) < maxSevereErrors {
			b.severe = append(b.severe, entry)
		}
	case classified && kind == driver.KindNotification:
		b.note = entry
	default:
		// Unclassified, KindTransient, or any unknown kind acts as a recovery signal.
		if !b.fatalSeen && b.recovery.err == nil {
			b.recovery = entry
		}
	}
}

func (b *errorBuffer) peekLocked() (errorEntry, errorTier) {
	switch {
	case b.fatal.err != nil:
		return b.fatal, tierFatal
	case len(b.severe) > 0:
		return b.severe[0], tierSevere
	case b.recovery.err != nil:
		return b.recovery, tierRecovery
	case b.note.err != nil:
		return b.note, tierNote
	default:
		return errorEntry{}, 0
	}
}

func (b *errorBuffer) consumeLocked(seq uint64, tier errorTier) {
	switch tier {
	case tierFatal:
		if b.fatal.seq == seq {
			b.fatal = errorEntry{}
		}
	case tierSevere:
		if len(b.severe) > 0 && b.severe[0].seq == seq {
			b.severe[0] = errorEntry{}
			b.severe = b.severe[1:]
			if len(b.severe) == 0 {
				b.severe = nil
			}
		}
	case tierRecovery:
		if b.recovery.seq == seq {
			b.recovery = errorEntry{}
		}
	case tierNote:
		if b.note.seq == seq {
			b.note = errorEntry{}
		}
	}
}

func (c *consumer) inboundMessage(destination string, delivery amqp.Delivery, settler *settler, nativeCount, trustBrokerTimestamp bool) driver.InboundMessage {
	return inboundMessageAt(destination, delivery, settler, nativeCount, trustBrokerTimestamp, c.clock.Now())
}

func inboundMessageAt(destination string, delivery amqp.Delivery, settler *settler, nativeCount, trustBrokerTimestamp bool, receivedAt time.Time) driver.InboundMessage {
	headers := amqpHeaders(delivery)
	enqueuedAt, enqueuedAtSource := inboundEnqueueTime(delivery, trustBrokerTimestamp)
	return driver.InboundMessage{
		Destination:      destination,
		Key:              headerValue(delivery.Headers[partitionKeyHeader]),
		Headers:          headers,
		Body:             append([]byte(nil), delivery.Body...),
		DeliveryCount:    deliveryCount(delivery, nativeCount),
		ReceivedAt:       receivedAt,
		EnqueuedAt:       enqueuedAt,
		EnqueuedAtSource: enqueuedAtSource,
		Ref:              driver.BrokerRef{Tag: delivery.DeliveryTag},
		Settle:           settler,
	}
}

func inboundEnqueueTime(delivery amqp.Delivery, trustBrokerTimestamp bool) (time.Time, driver.EnqueueSource) {
	if trustBrokerTimestamp {
		if timestamp, ok := timestampInMilliseconds(delivery.Headers["timestamp_in_ms"]); ok {
			return time.UnixMilli(timestamp), driver.EnqueueSourceBroker
		}
	}
	if value, ok := delivery.Headers["cloudEvents:time"]; ok {
		var raw string
		switch v := value.(type) {
		case string:
			raw = v
		case []byte:
			raw = string(v)
		default:
			raw = string(headerValue(v))
		}
		if timestamp, err := time.Parse(time.RFC3339Nano, raw); err == nil {
			return timestamp, driver.EnqueueSourceProducer
		}
	}
	if !delivery.Timestamp.IsZero() {
		return time.Unix(delivery.Timestamp.Unix(), 0), driver.EnqueueSourceProducer
	}
	return time.Time{}, driver.EnqueueSourceUnknown
}

func timestampInMilliseconds(value any) (int64, bool) {
	switch value := value.(type) {
	case int:
		return int64(value), true
	case int8:
		return int64(value), true
	case int16:
		return int64(value), true
	case int32:
		return int64(value), true
	case int64:
		return value, true
	case uint:
		if uint64(value) > uint64(^uint64(0)>>1) {
			return 0, false
		}
		return int64(value), true
	case uint8:
		return int64(value), true
	case uint16:
		return int64(value), true
	case uint32:
		return int64(value), true
	case uint64:
		if value > uint64(^uint64(0)>>1) {
			return 0, false
		}
		return int64(value), true
	case string:
		timestamp, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		return timestamp, err == nil
	case []byte:
		timestamp, err := strconv.ParseInt(strings.TrimSpace(string(value)), 10, 64)
		return timestamp, err == nil
	default:
		return 0, false
	}
}

// Lag returns the backlog count for each destination assigned to this consumer.
func (c *consumer) Lag(ctx context.Context) (map[string]int64, error) {
	return c.readLag(ctx, "lag")
}

// Backlog reports the queued count and, for classic queues when available, the enqueue time of the oldest message.
func (c *consumer) Backlog(ctx context.Context) (map[string]driver.BacklogSample, error) {
	lag, err := c.readLag(ctx, "backlog")
	if err != nil {
		return nil, err
	}
	out := make(map[string]driver.BacklogSample, len(c.lanes))
	for _, lane := range c.lanes {
		sample := driver.BacklogSample{Lag: lag[lane.destination]}
		if c.conn.queueKind == queueKindClassic {
			if err := ctx.Err(); err != nil {
				return nil, classify("backlog", driver.KindTransient, err)
			}
			queue, err := c.conn.management.getQueue(ctx, lane.destination)
			if err == nil {
				sample.HeadEnqueuedAt, sample.HeadSource = queue.headEnqueuedAt()
			} else if ctx.Err() != nil {
				return nil, classify("backlog", driver.KindTransient, ctx.Err())
			}
		}
		out[lane.destination] = sample
	}
	return out, nil
}

func (c *consumer) readLag(ctx context.Context, operation string) (map[string]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify(operation, driver.KindTransient, err)
	}
	if !c.effective().LagQueryable {
		return nil, classify(operation, driver.KindFatal, driver.ErrUnsupported)
	}
	a := &admin{conn: c.conn}
	ch := adminChannel{admin: a}
	defer ch.close()
	lag := make(map[string]int64, len(c.lanes))
	for _, lane := range c.lanes {
		if err := ctx.Err(); err != nil {
			return nil, classify(operation, driver.KindTransient, err)
		}
		ready, err := a.inspectQueueOn(ctx, &ch, lane.destination)
		if err != nil {
			if isNotFound(err) {
				return nil, classify(operation, driver.KindNotFound, errors.Join(driver.ErrDestinationMissing, fmt.Errorf("destination %q is missing", lane.destination)))
			}
			return nil, classifyAMQP(operation, driver.KindTransient, err)
		}
		lag[lane.destination] = ready
	}
	return lag, nil
}

// deliveryCount checks x-acquired-count (RabbitMQ 4.x) and x-delivery-count (pre-4.0).
func deliveryCount(delivery amqp.Delivery, nativeCount bool) int {
	if !nativeCount {
		return -1
	}
	for _, name := range []string{"x-acquired-count", "x-delivery-count"} {
		if count, ok := headerCount(delivery.Headers[name]); ok {
			return count
		}
	}
	if delivery.Redelivered {
		return -1
	}
	return 0
}

const maxCount = int(^uint(0) >> 1)

func headerCount(value any) (int, bool) {
	switch count := value.(type) {
	case int:
		return count, true
	case int8:
		return int(count), true
	case int16:
		return int(count), true
	case int32:
		return int(count), true
	case int64:
		if count > int64(maxCount) {
			return maxCount, true
		}
		return int(count), true
	case uint:
		if count > uint(maxCount) {
			return maxCount, true
		}
		return int(count), true
	case uint8:
		return int(count), true
	case uint16:
		return int(count), true
	case uint32:
		return int(count), true
	case uint64:
		if count > uint64(maxCount) {
			return maxCount, true
		}
		return int(count), true
	default:
		return 0, false
	}
}

func headerValue(value any) []byte {
	switch value := value.(type) {
	case nil:
		return nil
	case []byte:
		return append([]byte(nil), value...)
	case string:
		return []byte(value)
	case bool:
		return []byte(strconv.FormatBool(value))
	case int:
		return []byte(strconv.Itoa(value))
	case int8:
		return []byte(strconv.FormatInt(int64(value), 10))
	case int16:
		return []byte(strconv.FormatInt(int64(value), 10))
	case int32:
		return []byte(strconv.FormatInt(int64(value), 10))
	case int64:
		return []byte(strconv.FormatInt(value, 10))
	case uint:
		return []byte(strconv.FormatUint(uint64(value), 10))
	case uint8:
		return []byte(strconv.FormatUint(uint64(value), 10))
	case uint16:
		return []byte(strconv.FormatUint(uint64(value), 10))
	case uint32:
		return []byte(strconv.FormatUint(uint64(value), 10))
	case uint64:
		return []byte(strconv.FormatUint(value, 10))
	default:
		return fmt.Append(nil, value)
	}
}

// Pause pauses delivery from the listed destinations. With no destinations, it pauses all subscribed destinations.
func (c *consumer) Pause(destinations ...string) error {
	return c.setPaused(destinations, true)
}

// Resume resumes delivery from the listed destinations. With no destinations, it resumes all subscribed destinations.
func (c *consumer) Resume(destinations ...string) error {
	return c.setPaused(destinations, false)
}

func (c *consumer) setPaused(destinations []string, paused bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state >= teardownStopped {
		return classify("consumer", driver.KindFatal, errors.New("consumer stopped"))
	}
	targets := destinations
	if len(targets) == 0 {
		targets = c.cfg.Destinations
	}
	for _, destination := range targets {
		if _, ok := c.byName[destination]; !ok {
			return classify("consumer", driver.KindNotFound, driver.ErrDestinationMissing)
		}
	}
	for _, destination := range targets {
		lane := c.byName[destination]
		lane.mu.Lock()
		if lane.paused == paused {
			lane.mu.Unlock()
			continue
		}
		lane.paused = paused
		if !paused {
			close(lane.resume)
			lane.resume = make(chan struct{})
		}
		lane.mu.Unlock()
	}
	return nil
}

// Drain stops new deliveries while keeping outstanding messages settleable.
func (c *consumer) Drain(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("drain", driver.KindTransient, err)
	}
	c.mu.Lock()
	if c.state >= teardownStopped {
		c.mu.Unlock()
		return nil
	}
	c.state = teardownDraining
	c.stopForwarders()
	lanes := append([]*lane(nil), c.lanes...)
	c.mu.Unlock()

	var drainErr error
	for _, lane := range lanes {
		if err := cancelConsumer(ctx, lane); err != nil && !errors.Is(err, amqp.ErrClosed) {
			drainErr = classifyAMQP("drain", driver.KindTransient, err)
			break
		}
	}
	c.forward.Wait()
	return drainErr
}

func (c *consumer) stopForwarders() {
	c.forwarderStopOnce.Do(func() { close(c.forwarderStopC) })
}

func (c *consumer) stopSignals() {
	c.stopForwarders()
	c.stoppedOnce.Do(func() { close(c.stoppedC) })
}

func (c *consumer) stopAndWait(ctx context.Context, op string, closeLanes bool) error {
	c.stopSignals()
	if closeLanes {
		if err := c.closeLanesWithContext(ctx, op); err != nil {
			return err
		}
	}
	if err := c.waitReaders(ctx, op); err != nil {
		return err
	}
	if err := c.waitForwarders(ctx, op); err != nil {
		return err
	}
	return c.waitEvents(ctx, op)
}

func waitFor(ctx context.Context, op string, wg *sync.WaitGroup) error {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return teardownContextError(op, ctx.Err())
	}
}

func (c *consumer) waitReaders(ctx context.Context, op string) error {
	return waitFor(ctx, op, &c.readers)
}

func (c *consumer) waitForwarders(ctx context.Context, op string) error {
	return waitFor(ctx, op, &c.forward)
}

func (c *consumer) waitEvents(ctx context.Context, op string) error {
	return waitFor(ctx, op, &c.events)
}

// cancelConsumer runs outside the teardown WaitGroups because a stuck Cancel holds channelMu
// until channel close unblocks amqp091's Channel.call.
func cancelConsumer(ctx context.Context, lane *lane) error {
	result := make(chan error, 1)
	go func() {
		lane.channelMu.Lock()
		defer lane.channelMu.Unlock()
		if hook := lane.owner.cancelHook; hook != nil {
			hook()
		}
		result <- lane.channel.Cancel(lane.tag, false)
	}()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stop drains the consumer and closes its channels after every delivered message has been settled.
func (c *consumer) Stop(ctx context.Context) error {
	return c.teardown(ctx, "stop")
}

// Release abandons unsettled deliveries, closes the consumer, and lets RabbitMQ redeliver them.
func (c *consumer) Release(ctx context.Context) error {
	return c.teardown(ctx, "release")
}

func (c *consumer) teardown(ctx context.Context, op string) error {
	var prepared bool
	var prepareErr error
	for {
		c.mu.Lock()
		if c.state == teardownFinished {
			c.mu.Unlock()
			return nil
		}
		if c.state == teardownTearingDown {
			attempt := c.teardownDone
			c.mu.Unlock()
			select {
			case <-attempt:
				continue
			case <-ctx.Done():
				return teardownContextError(op, ctx.Err())
			}
		}
		stopped := c.state >= teardownStopped
		if op == "stop" && !stopped && prepared && prepareErr != nil {
			c.mu.Unlock()
			return prepareErr
		}
		if err := ctx.Err(); err != nil && (op != "stop" || !prepared || prepareErr != nil || stopped) {
			c.mu.Unlock()
			return teardownContextError(op, err)
		}
		if op == "stop" && !stopped {
			if !prepared {
				c.mu.Unlock()
				prepareErr = c.prepareStop(ctx)
				prepared = true
				continue
			}
			if c.outstanding != 0 {
				count := c.outstanding
				c.mu.Unlock()
				return classify("stop", driver.KindFatal, fmt.Errorf("%w: %d outstanding messages", driver.ErrResourcesOutstanding, count))
			}
		}
		c.state = teardownTearingDown
		c.teardownDone = make(chan struct{})
		c.mu.Unlock()

		var err error
		if op == "stop" {
			if prepared && prepareErr == nil {
				err = c.closeLanesWithContext(context.Background(), "stop") //nolint:contextcheck // preserve Stop's unbounded final lane close after drain
			} else {
				err = c.closeLanesWithContext(ctx, "stop")
				if errors.Is(err, context.DeadlineExceeded) {
					err = teardownContextError("stop", errors.Unwrap(err))
				}
				if err == nil {
					err = c.stopAndWait(ctx, "stop", false)
				}
			}
		} else {
			err = c.stopAndWait(ctx, "release", true)
		}
		if err == nil {
			c.conn.removeConsumer(c)
			close(c.messages)
			c.errors.close()
		}
		c.mu.Lock()
		if err == nil {
			c.state = teardownFinished
		} else {
			c.state = teardownStopped
		}
		close(c.teardownDone)
		c.mu.Unlock()
		return err
	}
}

func (c *consumer) prepareStop(ctx context.Context) error {
	if err := c.Drain(ctx); err != nil {
		if errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, driver.ErrDrainTimeout) {
			return teardownContextError("stop", err)
		}
		return err
	}
	c.mu.Lock()
	claimed := c.state >= teardownStopped
	c.mu.Unlock()
	if claimed {
		return nil
	}
	return c.stopAndWait(ctx, "stop", false)
}

func teardownContextError(op string, err error) error {
	if op == "stop" && errors.Is(err, context.DeadlineExceeded) {
		err = fmt.Errorf("%w: %w", driver.ErrDrainTimeout, err)
	}
	return classify(op, driver.KindTransient, err)
}

func (c *consumer) release(settler *settler) {
	c.mu.Lock()
	if _, exists := c.settlers[settler]; !exists {
		c.mu.Unlock()
		return
	}
	delete(c.settlers, settler)
	c.outstanding--
	if settler.counted {
		c.admitted--
		if lane := c.byName[settler.destination]; lane != nil {
			lane.admitted--
		}
	}
	c.wakeAdmissionsLocked()
	c.mu.Unlock()
}

func amqpHeaders(delivery amqp.Delivery) []driver.Header {
	headers := make([]driver.Header, 0, len(delivery.Headers)+5)
	for key, value := range delivery.Headers {
		name, prefixed := strings.CutPrefix(key, "cloudEvents:")
		if !prefixed {
			continue
		}
		headers = append(headers, driver.Header{Key: name, Value: headerValue(value)})
	}
	explicit := len(headers)
	hasHeader := func(key string) bool {
		for i := range explicit {
			if headers[i].Key == key {
				return true
			}
		}
		return false
	}
	setProperty := func(key, value string) {
		if value == "" || hasHeader(key) {
			return
		}
		headers = append(headers, driver.Header{Key: key, Value: []byte(value)})
	}
	setProperty(wire.ID, delivery.MessageId)
	setProperty(wire.Type, delivery.Type)
	setProperty(wire.DataContentType, delivery.ContentType)
	setProperty(wire.CorrelationID, delivery.CorrelationId)
	if !delivery.Timestamp.IsZero() && !hasHeader(wire.Time) {
		headers = append(headers, driver.Header{Key: wire.Time, Value: []byte(delivery.Timestamp.Format(time.RFC3339Nano))})
	}
	slices.SortFunc(headers, func(a, b driver.Header) int {
		return strings.Compare(a.Key, b.Key)
	})
	return headers
}
