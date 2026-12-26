package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

var consumerSequence atomic.Uint64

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

	settlers map[*settler]struct{}
	admitted int // settlers currently charged to broker prefetch windows

	readers           sync.WaitGroup
	forward           sync.WaitGroup
	events            sync.WaitGroup
	forwarderStopOnce sync.Once
	stoppedOnce       sync.Once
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

// newConsumer opens one channel per destination, so each lane has its own broker credit. A failure
// partway closes the lanes already opened and joins their goroutines.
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
		// Register both listeners before Consume. A queue deleted during the attach can close the
		// channel at once, and amqp091 closes a listener registered after that without sending it an
		// error, so the broker's reason would be lost.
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
	// Broker credit can exceed what tryAdmit lets through. Charged deliveries never pass
	// cfg.Prefetch, so a larger buffer would only waste memory.
	if cfg.Prefetch > 0 && cfg.Prefetch < total {
		total = cfg.Prefetch
	}
	if total < 1 {
		return 1
	}
	return total
}

// validateBrokerPrefetch rejects an override below any lane's SDK window, because broker credit
// would then keep that lane from ever filling its window. Zero means no override.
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

// effectivePrefetch returns the broker credit of one destination. The override applies to each
// destination and is not a total to split. It does not widen the SDK's own lane windows.
func effectivePrefetch(cfg driver.ConsumerConfig, _ string, index, brokerPrefetch int) int {
	if brokerPrefetch > 0 {
		return brokerPrefetch
	}
	return cfg.DestinationPrefetch(index)
}

// rollbackConstruction joins without a bound: the caller's context may already be over, and nobody
// else holds the half-built consumer to retry its teardown.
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
	return c.cfg.Ordering != driver.OrderingNone && (c.conn == nil || !c.conn.isSingleActiveConsumer(destination))
}

func isExclusiveUseRefusal(err error) bool {
	amqpErr, ok := errors.AsType[*amqp.Error](err)
	return ok && amqpErr.Code == 403 && strings.Contains(amqpErr.Reason, "in exclusive use")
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
			// The head timestamp only enriches the sample. A failed read leaves it unknown and keeps
			// the usable count, unless the caller's own context ended.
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
		c.byName[destination].paused = paused
	}
	c.wakeAdmissionsLocked()
	return nil
}
