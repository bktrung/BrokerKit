package rabbitmq

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/util"
)

var (
	errMissingEndpoints            = errors.New("rabbitmq: broker endpoints must not be empty")
	errUnsupportedHostlessEndpoint = errors.New("rabbitmq: endpoint without a host is unsupported; use an explicit host, for example amqp://localhost/orders")
)

var _ driver.Driver = Driver{}

// Driver is a stateless RabbitMQ driver factory.
type Driver struct{}

// Name returns the stable RabbitMQ driver key.
func (Driver) Name() string { return "rabbitmq" }

type queueKind string

const (
	queueKindQuorum  queueKind = "quorum"
	queueKindClassic queueKind = "classic"
)

const (
	brokerPrefetchOption       = "rabbitmq.brokerPrefetch"
	maxBrokerPrefetch          = 1<<16 - 1
	trustBrokerTimestampOption = "rabbitmq.trustBrokerTimestamp"
)

func resolveTrustBrokerTimestamp(options map[string]string) (bool, error) {
	configured := strings.TrimSpace(options[trustBrokerTimestampOption])
	if configured == "" {
		return false, nil
	}
	trusted, err := strconv.ParseBool(configured)
	if err != nil {
		return false, fmt.Errorf("rabbitmq: invalid %s %q: want a boolean", trustBrokerTimestampOption, options[trustBrokerTimestampOption])
	}
	return trusted, nil
}

func configuredQueueKind(options map[string]string) (queueKind, error) {
	switch strings.ToLower(strings.TrimSpace(options["rabbitmq.queueType"])) {
	case "", string(queueKindQuorum):
		return queueKindQuorum, nil
	case string(queueKindClassic):
		return queueKindClassic, nil
	default:
		return "", fmt.Errorf("rabbitmq: unsupported queueType %q; supported values: quorum, classic, or empty", options["rabbitmq.queueType"])
	}
}

func resolveBrokerPrefetch(options map[string]string) (int, error) {
	configured, present := options[brokerPrefetchOption]
	if !present {
		return 0, nil
	}
	prefetch, err := strconv.Atoi(configured)
	if err != nil || prefetch < 1 || prefetch > maxBrokerPrefetch {
		return 0, fmt.Errorf(
			"rabbitmq: invalid %s %q; want an integer from 1 to %d",
			brokerPrefetchOption, configured, maxBrokerPrefetch,
		)
	}
	return prefetch, nil
}

func capabilitiesForQueueKind(kind queueKind) driver.Capabilities {
	caps := Driver{}.Capabilities()
	if kind == queueKindClassic {
		caps.NativeDeliveryCount = false
		caps.NativeDLQ = false
	}
	return caps
}

// Capabilities reports the default RabbitMQ capabilities for quorum queues.
// Classic queues report no native delivery counts or native dead-letter queues.
// NativeDelay is false because the driver emulates a delay: the message waits in a parking queue
// until its expiration passes.
func (Driver) Capabilities() driver.Capabilities {
	return driver.Capabilities{
		PerMessageAck:       true,
		OrderedByKey:        true,
		NativeDelay:         false,
		NativeDeliveryCount: true,
		NativeDLQ:           true,
		ConsumerScaling:     driver.ScalingFree,
		Fanout:              driver.FanoutAtPublish,
		LagQueryable:        true,
	}
}

// openRefusalPasses is how many consecutive passes every endpoint may refuse a dial, for a reason
// retrying cannot repair, before Open returns that refusal. One refused pass proves nothing:
// amqp091-go reports a socket that dies during authentication or connection.open as a 403 it makes
// up itself, and it does not advertise authentication_failure_close, without which the broker drops
// the socket on bad credentials instead of saying why. Rejected credentials therefore look like a
// handshake cut off by a broker restart or a load-balancer reset. At 250ms per pass the budget is
// about 5s, which outlasts those events without spending the whole connect timeout on a refusal
// that will not change.
const openRefusalPasses = 20

var openRetryWait = func(ctx context.Context) error {
	return util.WaitRetry(ctx, 250*time.Millisecond)
}

// Open establishes a RabbitMQ connection, retrying failed dials until ctx or ConnectTimeout expires
// or every endpoint refuses with a non-transient error for openRefusalPasses consecutive passes.
func (Driver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("open", driver.KindTransient, err)
	}
	if err := validateSASL(cfg.SASL); err != nil {
		return nil, classify("open", driver.KindFatal, err)
	}
	queueKind, err := configuredQueueKind(cfg.DriverOptions)
	if err != nil {
		return nil, classify("open", driver.KindFatal, err)
	}
	trustBrokerTimestamp, err := resolveTrustBrokerTimestamp(cfg.DriverOptions)
	if err != nil {
		return nil, classify("open", driver.KindFatal, err)
	}
	brokerPrefetch, err := resolveBrokerPrefetch(cfg.DriverOptions)
	if err != nil {
		return nil, classify("open", driver.KindFatal, err)
	}
	consumerTimeout, err := resolveConsumerTimeout(cfg.DriverOptions)
	if err != nil {
		return nil, classify("open", driver.KindFatal, err)
	}
	if _, err := configuredManagementPort(cfg.DriverOptions); err != nil {
		return nil, classify("open", driver.KindFatal, err)
	}
	if len(cfg.Endpoints) == 0 {
		return nil, classify("open", driver.KindFatal, errMissingEndpoints)
	}
	amqpConfig, err := makeAMQPConfig(cfg)
	if err != nil {
		return nil, classify("open", driver.KindFatal, err)
	}
	openCtx := ctx
	if cfg.ConnectTimeout > 0 {
		var cancel context.CancelFunc
		openCtx, cancel = context.WithTimeout(ctx, cfg.ConnectTimeout)
		defer cancel()
	}

	endpoints := make([]resolvedEndpoint, len(cfg.Endpoints))
	for index, endpoint := range cfg.Endpoints {
		if err := openCtx.Err(); err != nil {
			return nil, classify("open", driver.KindTransient, err)
		}
		resolved, err := resolveEndpoint(endpoint, cfg)
		if err != nil {
			return nil, classify("open", driver.KindFatal, err)
		}
		endpoints[index] = resolved
	}
	// refusal is kept apart from lastErr and is not reset per pass. A pass that saw both keeps
	// retrying for the endpoint that may come back, while an Open that runs out of time still
	// names the refusal, which no retry repairs, even if the last pass never reached that endpoint.
	var lastErr, refusal error
	refusedPasses := 0
	for {
		transient := false
		for _, endpoint := range endpoints {
			if err := openCtx.Err(); err != nil {
				return nil, openTimeoutError(err, refusal, lastErr, refusedPasses)
			}
			attemptConfig := amqpConfig
			attemptConfig.SASL = endpoint.sasl
			conn, err := dial(openCtx, endpoint.endpoint, attemptConfig, cfg.ConnectTimeout)
			if err == nil {
				management, err := managementClientForEndpoint(endpoint, cfg)
				if err != nil {
					_ = conn.Close()
					return nil, classify("open", driver.KindFatal, err)
				}
				return newConn(conn, management, cfg.Logger, queueKind, trustBrokerTimestamp, brokerPrefetch, consumerTimeout), nil
			}
			lastErr = err
			if kind, _ := driver.Classify(classifyOpen(err)); kind == driver.KindTransient {
				transient = true
				continue
			}
			refusal = err
		}
		if transient {
			refusedPasses = 0
		} else {
			refusedPasses++
			if refusedPasses >= openRefusalPasses {
				return nil, classifyOpen(refusal)
			}
		}
		if err := openCtx.Err(); err != nil {
			return nil, openTimeoutError(err, refusal, lastErr, refusedPasses)
		}
		if err := openRetryWait(openCtx); err != nil {
			return nil, openTimeoutError(err, refusal, lastErr, refusedPasses)
		}
	}
}

// classifyOpen decides a 530 the broker sent in reply to connection.open by its text, because the
// code alone is ambiguous. These two are permission refusals that retrying cannot repair:
//
//	NOT_ALLOWED - vhost <name> not found
//	NOT_ALLOWED - access to vhost '<name>' refused for user '<user>'
//
// A vhost at its connection limit gets the second text followed by ": connection limit (<n>) is
// reached". That clears when other connections close, so it stays transient. An unknown 530 also
// stays transient: the worst case is waiting out the timeout, not giving up on a broker that would
// have let Open in.
func classifyOpen(err error) error {
	if amqpErr, ok := errors.AsType[*amqp.Error](err); ok && amqpErr.Server && amqpErr.Code == amqp.NotAllowed {
		reason := amqpErr.Reason
		missing := strings.HasPrefix(reason, "NOT_ALLOWED - vhost ") && strings.HasSuffix(reason, " not found")
		denied := strings.HasPrefix(reason, "NOT_ALLOWED - access to vhost ") && strings.HasSuffix(reason, "'")
		if missing || denied {
			return classify("open", driver.KindPermission, err)
		}
	}
	return classifyAMQP("open", driver.KindTransient, err)
}

// openCause prefers the refusal over a more recent transient error from another endpoint, because
// the refusal is the one cause the caller can act on.
func openCause(refusal, lastErr error) error {
	if refusal != nil {
		return refusal
	}
	return lastErr
}

func openTimeoutError(err, refusal, lastErr error, refusedPasses int) error {
	joined := errors.Join(err, openCause(refusal, lastErr))
	if errors.Is(err, context.DeadlineExceeded) && refusal != nil && refusedPasses > 0 {
		if kind, _ := driver.Classify(classifyOpen(refusal)); kind == driver.KindPermission {
			return classify("open", driver.KindPermission, joined)
		}
	}
	return classify("open", driver.KindTransient, joined)
}

type conn struct {
	mu                   sync.RWMutex
	topologyMu           sync.Mutex
	amqp                 *amqp.Connection
	caps                 driver.Capabilities
	info                 driver.BrokerInfo
	queueKind            queueKind
	trustBrokerTimestamp bool
	logger               *slog.Logger
	brokerPrefetch       int
	consumerTimeout      time.Duration
	management           *managementClient
	closed               bool
	closing              bool
	closeAttempt         *connectionCloseOutcome
	active               map[*consumer]struct{}
	producers            map[*producer]struct{}
	publishFault         atomic.Int32 // 0 = unset; otherwise driver.Kind + 1
	closeFault           atomic.Bool
	deferred             map[string]time.Duration
	singleActive         map[string]struct{}
	durabilityUpgrades   map[string]struct{}
	// blocked is outside mu so Ping and publish never queue behind write locks.
	blocked atomic.Pointer[blockedState]
	// blockMu serializes block transitions, so a waiter that holds a state always holds the
	// channel that the end of that state closes.
	blockMu    sync.Mutex
	blockWatch sync.WaitGroup
	// detachMu gates registration on detachWatch, not the work or the join. Without the gate:
	// a producer Close times out while Publish still resolves confirmations, conn.Close starts
	// Wait, and Publish then adds a worker as the last one calls Done, so Wait panics or
	// returns without joining it. detaching refuses every registration after that point.
	detachMu    sync.Mutex
	detaching   bool
	detachDone  chan struct{}
	detachWatch sync.WaitGroup
}

// blockedState is the broker's latest connection.blocked notification. It is replaced as a whole,
// never changed, so a reader sees a reason and a channel that belong together. cleared closes on
// connection.unblocked or when the connection closes, so no waiter is left behind. The reason only
// goes into error text: nothing may branch on which resource the broker ran out of.
type blockedState struct {
	reason  string
	cleared chan struct{}
}

func (s *blockedState) message() string {
	if s.reason == "" {
		return "rabbitmq: connection blocked by broker"
	}
	return "rabbitmq: connection blocked by broker: " + s.reason
}

// blockedEventBuffer keeps amqp091-go's frame reader from stalling on block transitions. The reader
// sends each notification itself, waits up to 5s on a full channel, and then drops it. A stall
// holds up the whole connection, and a dropped unblock would leave a healthy connection looking
// blocked for good.
const blockedEventBuffer = 4

// startDetached runs work on a goroutine that Close joins. It returns false once shutdown has
// sealed registration; the caller must then refuse its operation or run the work inline, which
// cannot block for long because the transport is already closed.
func (c *conn) startDetached(work func()) bool {
	c.detachMu.Lock()
	defer c.detachMu.Unlock()
	if c.detaching {
		return false
	}
	c.detachWatch.Go(work)
	return true
}

// startChannelClose closes channel off the caller's goroutine. Channel.Close waits for close-ok,
// and a broker that has stopped reading the connection never sends it, so a caller whose context
// has ended must not be held by it.
func (c *conn) startChannelClose(channel *amqp.Channel) <-chan error {
	return c.startChannelCloseWithFinish(channel.Close, nil)
}

// startChannelCloseWithFinish runs finish on the same tracked goroutine as closeFn, so a lane close
// has released channelMu and published its completion before conn.Close stops waiting.
func (c *conn) startChannelCloseWithFinish(closeFn func() error, finish func(error)) <-chan error {
	done := make(chan error, 1)
	work := func() {
		err := closeFn()
		if finish != nil {
			finish(err)
		}
		done <- err
	}
	if !c.startDetached(work) {
		work()
	}
	return done
}

// waitDetached seals registration once the transport is shut down and joins the tracked work. One
// waiter goroutine survives a caller's deadline, and a retry joins it. No opener slips past the
// seal: openChannel registers while holding c.mu for reading, so Close cannot set closing until
// that registration is done, and once closing is set an opener is refused before it registers.
func (c *conn) waitDetached(ctx context.Context) error {
	c.detachMu.Lock()
	start := c.detachDone == nil
	if start {
		c.detaching = true
		c.detachDone = make(chan struct{})
	}
	done := c.detachDone
	c.detachMu.Unlock()
	if start {
		go func() {
			c.blockWatch.Wait()
			c.detachWatch.Wait()
			close(done)
		}()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type channelOpenResult struct {
	channel *amqp.Channel
	err     error
}

// openChannel bounds the caller's wait on amqp091's contextless Channel RPC, not the RPC itself.
// Exactly one side owns the opened channel. The unbuffered send hands it over only to a caller that
// is still receiving; if ctx ended first, the worker closes the late channel. With a buffered send
// that late channel would have no owner.
func (c *conn) openChannel(ctx context.Context) (*amqp.Channel, error) {
	c.mu.RLock()
	if err := c.channelOpenErrorLocked(ctx); err != nil {
		c.mu.RUnlock()
		return nil, err
	}
	raw := c.amqp
	result := make(chan channelOpenResult)
	started := c.startDetached(func() {
		channel, err := raw.Channel()
		if err == nil {
			c.mu.RLock()
			err = c.channelOpenErrorLocked(ctx)
			c.mu.RUnlock()
			if err != nil {
				// Close inline: this worker is already registered, and shutdown could seal the gate
				// before a second registration.
				_ = channel.Close()
				channel = nil
			}
		}
		select {
		case result <- channelOpenResult{channel: channel, err: err}:
		case <-ctx.Done():
			if channel != nil {
				_ = channel.Close()
			}
		}
	})
	c.mu.RUnlock()
	if !started {
		return nil, amqp.ErrClosed
	}

	select {
	case opened := <-result:
		if opened.err != nil {
			return nil, opened.err
		}
		// Close may have started after the worker's own check. This side owns the channel now, so it
		// closes it.
		c.mu.RLock()
		err := c.channelOpenErrorLocked(ctx)
		c.mu.RUnlock()
		if err != nil {
			_ = c.awaitChannelClose(ctx, c.startChannelClose(opened.channel))
			return nil, err
		}
		return opened.channel, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *conn) channelOpenErrorLocked(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.closed || c.closing || c.amqp.IsClosed() {
		return amqp.ErrClosed
	}
	return nil
}

// awaitChannelClose waits for a close startChannelClose began, for as long as ctx allows. The
// result channel is buffered, so a close that ends after its caller left still exits, and its error
// is dropped on purpose.
func (c *conn) awaitChannelClose(ctx context.Context, done <-chan error) error {
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// watchBlocks is the only reader of the notify channel. amqp091 closes that channel when the
// connection shuts down, which ends this goroutine.
func (c *conn) watchBlocks(events <-chan amqp.Blocking) {
	for event := range events {
		if event.Active {
			c.block(event.Reason)
			continue
		}
		c.unblock()
	}
	// The connection is gone, so no unblock can arrive any more. Release the waiters here.
	c.unblock()
}

// block keeps the cleared channel when a block repeats, so waiters parked on the first notification
// are not orphaned by the newer reason.
func (c *conn) block(reason string) {
	c.blockMu.Lock()
	defer c.blockMu.Unlock()
	if current := c.blocked.Load(); current != nil {
		c.blocked.Store(&blockedState{reason: reason, cleared: current.cleared})
		return
	}
	c.blocked.Store(&blockedState{reason: reason, cleared: make(chan struct{})})
}

func (c *conn) unblock() {
	c.blockMu.Lock()
	defer c.blockMu.Unlock()
	current := c.blocked.Load()
	if current == nil {
		return
	}
	// Clear the state before closing the channel, so a woken waiter re-reads it as unblocked and
	// does not park again on a channel that never closes twice.
	c.blocked.Store(nil)
	close(current.cleared)
}

// awaitUnblocked returns nil once the broker is not blocking publishers, or when the connection
// closes under the block. If ctx ends first, the error names the block and wraps ctx's error. It
// re-reads the state after each wake because a second block may already have started.
func (c *conn) awaitUnblocked(ctx context.Context) error {
	for {
		state := c.blocked.Load()
		if state == nil {
			return nil
		}
		select {
		case <-state.cleared:
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", state.message(), ctx.Err())
		}
	}
}

// deadlineError names a reported broker block as the reason ctx ended.
func (c *conn) deadlineError(ctx context.Context) error {
	return cmp.Or(c.awaitUnblocked(ctx), ctx.Err())
}

var _ driver.Conn = (*conn)(nil)

func newConn(amqpConn *amqp.Connection, management *managementClient, logger *slog.Logger, kind queueKind, trustBrokerTimestamp bool, brokerPrefetch int, consumerTimeout time.Duration) *conn {
	if logger == nil {
		logger = slog.Default()
	}
	connection := &conn{
		amqp:                 amqpConn,
		caps:                 capabilitiesForQueueKind(kind),
		info:                 brokerInfo(amqpConn),
		queueKind:            kind,
		trustBrokerTimestamp: trustBrokerTimestamp,
		logger:               logger,
		brokerPrefetch:       brokerPrefetch,
		consumerTimeout:      consumerTimeout,
		management:           management,
		active:               make(map[*consumer]struct{}),
		producers:            make(map[*producer]struct{}),
		deferred:             make(map[string]time.Duration),
	}
	blocked := amqpConn.NotifyBlocked(make(chan amqp.Blocking, blockedEventBuffer))
	connection.blockWatch.Go(func() { connection.watchBlocks(blocked) })
	return connection
}

func (c *conn) log() *slog.Logger {
	if c.logger == nil {
		return slog.Default()
	}
	return c.logger
}

// reportDurabilityUpgrade warns once per destination that the queue is durable although the spec
// asked for non-durable. Quorum queues are durable by definition, and a silent upgrade would leave
// the operator with a queue that differs from its configuration.
func (c *conn) reportDurabilityUpgrade(destination string) {
	c.mu.Lock()
	if c.durabilityUpgrades == nil {
		c.durabilityUpgrades = make(map[string]struct{})
	}
	_, reported := c.durabilityUpgrades[destination]
	c.durabilityUpgrades[destination] = struct{}{}
	c.mu.Unlock()
	if reported {
		return
	}
	c.log().Warn("RabbitMQ quorum queue kind declares a non-durable destination as durable", "destination", destination)
}

// Capabilities returns the capabilities of this connection.
func (c *conn) Capabilities() driver.Capabilities { return c.caps }

// BrokerInfo returns a copy of the connected broker metadata.
func (c *conn) BrokerInfo() driver.BrokerInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return util.CopyBrokerInfo(c.info)
}

// Producer creates a producer using cfg.
func (c *conn) Producer(ctx context.Context, cfg driver.ProducerConfig) (driver.Producer, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("producer", driver.KindTransient, err)
	}
	c.mu.RLock()
	if c.closed || c.closing || c.amqp.IsClosed() {
		c.mu.RUnlock()
		return nil, classify("producer", driver.KindTransient, amqp.ErrClosed)
	}
	c.mu.RUnlock()
	producer, err := newProducer(ctx, c, cfg)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.closed || c.closing || c.amqp.IsClosed() {
		c.mu.Unlock()
		// The producer was never registered, so nothing else will close its channels.
		for _, done := range producer.startChannelCloses() {
			_ = c.awaitChannelClose(ctx, done)
		}
		return nil, classify("producer", driver.KindTransient, amqp.ErrClosed)
	}
	c.producers[producer] = struct{}{}
	c.mu.Unlock()
	return producer, nil
}

// Consumer creates a consumer using cfg.
func (c *conn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("consumer", driver.KindTransient, err)
	}
	c.mu.Lock()
	err := c.consumerAdmissionLocked(cfg)
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if len(cfg.Destinations) == 0 {
		return nil, classify("consumer", driver.KindFatal, errors.New("no destinations"))
	}
	consumer, err := newConsumer(ctx, c, cfg)
	if err != nil {
		return nil, err
	}
	if hook := consumerConstructionHook; hook != nil {
		hook(consumer, consumerConstructionReady)
	}
	c.mu.Lock()
	err = c.consumerAdmissionLocked(cfg)
	if err == nil {
		c.active[consumer] = struct{}{}
		c.mu.Unlock()
		return consumer, nil
	}
	c.mu.Unlock()
	if releaseErr := consumer.Release(context.WithoutCancel(ctx)); releaseErr != nil {
		return nil, errors.Join(err, releaseErr)
	}
	return nil, err
}

func (c *conn) consumerAdmissionLocked(cfg driver.ConsumerConfig) error {
	if c.closed || c.closing || c.amqp.IsClosed() {
		return classify("consumer", driver.KindTransient, amqp.ErrClosed)
	}
	if cfg.Ordering == driver.OrderingPartition {
		return classify("consumer", driver.KindFatal, fmt.Errorf("%w: a RabbitMQ queue has no partitions to order by", driver.ErrUnsupported))
	}
	if cfg.Ordering != driver.OrderingNone {
		for _, destination := range cfg.Destinations {
			for active := range c.active {
				if active.byName[destination] != nil {
					return classify("consumer", driver.KindFatal, fmt.Errorf("exclusive consumer refused: destination %q already has a consumer", destination))
				}
			}
		}
	}
	for active := range c.active {
		if active.cfg.Ordering == driver.OrderingNone {
			continue
		}
		for _, destination := range cfg.Destinations {
			if active.byName[destination] != nil {
				return classify("consumer", driver.KindFatal, fmt.Errorf("exclusive consumer refused: destination %q already has an exclusive consumer", destination))
			}
		}
	}
	return nil
}

// Admin returns the topology administration surface for this connection.
func (c *conn) Admin() driver.Admin { return &admin{conn: c} }

func (c *conn) removeConsumer(consumer *consumer) {
	c.mu.Lock()
	delete(c.active, consumer)
	c.mu.Unlock()
}

// Ping checks whether the RabbitMQ connection is reachable.
func (c *conn) Ping(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("ping", driver.KindTransient, err)
	}
	c.mu.RLock()
	if c.closed || c.closing || c.amqp.IsClosed() {
		c.mu.RUnlock()
		return classify("ping", driver.KindTransient, amqp.ErrClosed)
	}
	// Report a block before the channel round trip below: a blocking broker has stopped reading
	// this connection, so it would never answer channel.open.
	if blocked := c.blocked.Load(); blocked != nil {
		c.mu.RUnlock()
		return classify("ping", driver.KindTransient, errors.New(blocked.message()))
	}
	c.mu.RUnlock()
	channel, err := c.openChannel(ctx)
	if err != nil {
		return classifyAMQP("ping", driver.KindTransient, err)
	}
	if err := c.awaitChannelClose(ctx, c.startChannelClose(channel)); err != nil && !errors.Is(err, amqp.ErrClosed) {
		return classifyAMQP("ping", driver.KindTransient, err)
	}
	return nil
}

// connectionCloseOutcome is one close attempt, shared by every caller that joins it. real is false
// for an injected failure, which never touches the library.
type connectionCloseOutcome struct {
	done chan struct{}
	err  error
	real bool
}

// Close releases the connection after its producers and consumers have closed.
// Concurrent callers share one connection-owned close attempt under their own contexts. A caller
// whose context ends leaves that attempt running, and a retry joins it.
func (c *conn) Close(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("close", driver.KindTransient, err)
	}
	c.mu.Lock()
	if attempt := c.closeAttempt; attempt != nil {
		select {
		case <-attempt.done:
			// A real attempt that returned an error still closed the transport: both library close
			// methods defer the shutdown even when the deadline interrupts close-ok. Its initiator got
			// the error, and a retry only has to join the detached work.
			c.closed = attempt.real
			c.closeAttempt = nil
		default:
		}
	}
	if c.closed {
		c.mu.Unlock()
		if err := c.waitDetached(ctx); err != nil {
			return classify("close", driver.KindTransient, err)
		}
		return nil
	}
	attempt := c.closeAttempt
	initiating := attempt == nil
	if attempt == nil {
		// Checked before closing is set, so a refused Close leaves the connection usable.
		if !c.closing && (len(c.active) != 0 || len(c.producers) != 0) {
			c.mu.Unlock()
			return classify("close", driver.KindFatal, driver.ErrResourcesOutstanding)
		}
		// closing stays true even if a synthetic closeFault fails so retries proceed directly to teardown.
		c.closing = true
		attempt = &connectionCloseOutcome{done: make(chan struct{}), real: !c.closeFault.Swap(false)}
		c.closeAttempt = attempt
		c.mu.Unlock()
		if !attempt.real {
			// Run an injected failure inline, so its caller can retry as soon as it returns.
			c.runConnectionClose(ctx, attempt)
		} else {
			go c.runConnectionClose(ctx, attempt)
		}
	} else {
		c.mu.Unlock()
	}
	select {
	case <-attempt.done:
		closeErr := attempt.err
		if attempt.real {
			// Only the initiator reports the close-ok error. A joiner asked for the shutdown, and that
			// has happened.
			if !initiating {
				closeErr = nil
			}
			if err := c.waitDetached(ctx); err != nil {
				closeErr = errors.Join(closeErr, classify("close", driver.KindTransient, err))
			}
		}
		return closeErr
	case <-ctx.Done():
		return classify("close", driver.KindTransient, ctx.Err())
	}
}

func (c *conn) runConnectionClose(ctx context.Context, attempt *connectionCloseOutcome) {
	deadline, hasDeadline := ctx.Deadline()
	var err error
	if !attempt.real {
		if hasDeadline {
			<-ctx.Done()
			err = ctx.Err()
		} else {
			err = errors.New("injected close failure")
		}
	} else if hasDeadline {
		err = c.amqp.CloseDeadline(deadline)
	} else {
		err = c.amqp.Close()
	}
	// ErrClosed means the connection was already down before this attempt, which is what Close wants.
	if err != nil && !errors.Is(err, amqp.ErrClosed) {
		attempt.err = classifyAMQP("close", driver.KindTransient, err)
	}
	c.mu.Lock()
	c.closed = attempt.real && attempt.err == nil
	if !attempt.real || attempt.err == nil {
		c.closeAttempt = nil
	}
	close(attempt.done)
	c.mu.Unlock()
}

const defaultConnectTimeout = 30 * time.Second

func resolveConnectTimeout(connectTimeout time.Duration) time.Duration {
	if connectTimeout <= 0 {
		return defaultConnectTimeout
	}
	return connectTimeout
}

// dial closes the socket when ctx ends because DialConfig takes no context; that fails
// the handshake at once, so DialConfig always returns before dial does.
func dial(ctx context.Context, endpoint string, amqpConfig amqp.Config, connectTimeout time.Duration) (*amqp.Connection, error) {
	ctx, cancel := context.WithTimeout(ctx, resolveConnectTimeout(connectTimeout))
	defer cancel()
	release := func() bool { return true }
	amqpConfig.Dial = func(network, addr string) (net.Conn, error) {
		socket, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		release = context.AfterFunc(ctx, func() { _ = socket.Close() })
		return socket, nil
	}
	if amqpConfig.TLSClientConfig != nil {
		// Clone because amqp091 mutates empty ServerName to the dialed host.
		amqpConfig.TLSClientConfig = amqpConfig.TLSClientConfig.Clone()
	}
	connection, err := amqp.DialConfig(endpoint, amqpConfig)
	// release reports false when ctx ended first. The socket is then closed or closing, so a
	// connection that completed in the same moment is unusable and must not be returned.
	if release() && err == nil {
		return connection, nil
	}
	if err == nil {
		_ = connection.Close()
	}
	return nil, cmp.Or(ctx.Err(), err)
}

func validateEndpoint(endpoint string) error {
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return errors.New("rabbitmq: invalid endpoint")
	}
	if parsed.Hostname() == "" {
		return errUnsupportedHostlessEndpoint
	}
	if parsed.Scheme != "amqps" && !isLoopbackEndpoint(endpoint) {
		return errors.New("rabbitmq: plaintext connection to non-loopback host requires an amqps:// endpoint")
	}
	return nil
}

func makeAMQPConfig(cfg driver.Config) (amqp.Config, error) {
	config := amqp.Config{Properties: amqp.NewConnectionProperties()}
	if cfg.ClientID != "" {
		config.Properties.SetClientConnectionName(cfg.ClientID)
	}
	if cfg.TLS == nil || !cfg.TLS.Enabled {
		return config, nil
	}
	if cfg.TLS.InsecureSkipVerify && !util.IsTestEndpoint(cfg.Endpoints, isLoopbackEndpoint) {
		return config, errors.New("rabbitmq: insecure TLS is only allowed for a test endpoint")
	}
	tlsConfig, err := util.BuildTLSConfig(cfg.TLS, "rabbitmq")
	if err != nil {
		return config, err
	}
	config.TLSClientConfig = tlsConfig
	return config, nil
}

func validateSASL(settings *driver.SASLConfig) error {
	if settings == nil {
		return nil
	}
	switch strings.ToLower(settings.Mechanism) {
	case "":
		if settings.Username != "" || settings.Password != "" {
			return errors.New("rabbitmq: SASL credentials require a mechanism; set PLAIN, AMQPLAIN, or EXTERNAL")
		}
		return nil
	case "plain", "amqplain", "external":
		return nil
	default:
		return fmt.Errorf("rabbitmq: unsupported SASL mechanism %q; supported mechanisms: PLAIN, AMQPLAIN, EXTERNAL, or empty", settings.Mechanism)
	}
}

// isLoopbackEndpoint matches the whole host, so a name such as "evil-localhost.example.com" does
// not qualify for plaintext or insecure TLS.
func isLoopbackEndpoint(endpoint string) bool {
	parsed, err := url.Parse(endpoint)
	return err == nil && util.IsLoopbackHost(parsed.Hostname())
}

func brokerInfo(connection *amqp.Connection) driver.BrokerInfo {
	version := ""
	if value, ok := connection.Properties["version"].(string); ok {
		version = value
	}
	if version == "" && (connection.Major != 0 || connection.Minor != 0) {
		version = fmt.Sprintf("%d.%d", connection.Major, connection.Minor)
	}
	return driver.BrokerInfo{Kind: "rabbitmq", Version: version}
}

func classify(op string, kind driver.Kind, err error) error {
	if err == nil {
		return nil
	}
	return &driver.Error{Driver: "rabbitmq", Op: op, K: kind, Err: err}
}

func classifyAMQP(op string, fallback driver.Kind, err error) error {
	if err == nil {
		return nil
	}
	kind := fallback
	if amqpErr, ok := errors.AsType[*amqp.Error](err); ok {
		switch amqpErr.Code {
		case 403:
			kind = driver.KindPermission
		case 404:
			kind = driver.KindNotFound
			err = errors.Join(driver.ErrDestinationMissing, err)
		case 501, 502, 503, 504:
			// Client-side 501-504 signals a lost transport (FrameError/ErrClosed) and stays transient;
			// server-sent 501-504 reports protocol misuse and stays fatal. The caller's fallback must not
			// decide this: the Qos, Confirm and topology calls pass fatal, so a connection lost while a
			// consumer reopens would end the subscription.
			if amqpErr.Server {
				kind = driver.KindFatal
			} else {
				kind = driver.KindTransient
			}
		}
	}
	return classify(op, kind, err)
}

// classifyPublishClose reports size refusals as KindTooLarge, missing destinations
// as KindNotFound (joining driver.ErrDestinationMissing), permission denials as
// KindPermission, and all other channel closes as transient so the core reconnects.
// That includes a server-sent 501-504, which classifyAMQP calls fatal. The broker answers a message
// whose headers exceed its frame limit that way, and only a new connection recovers from it.
func classifyPublishClose(err error) error {
	if _, refused := sizeRefusalLimit(err); refused {
		return classify("publish", driver.KindTooLarge, err)
	}
	if amqpErr, ok := errors.AsType[*amqp.Error](err); ok {
		switch amqpErr.Code {
		case amqp.NotFound:
			return classify("publish", driver.KindNotFound, errors.Join(driver.ErrDestinationMissing, err))
		case amqp.AccessRefused:
			return classify("publish", driver.KindPermission, err)
		}
	}
	return classify("publish", driver.KindTransient, err)
}

const sizeLimitPrefix = "max size "

// sizeRefusalLimit returns the limit the broker named when it refused a publish for its size. The
// code cannot decide it: every failed publish precondition is a 406, a bad expiration included.
// RabbitMQ words the refusal in two ways, and the matched phrases are what both share:
//
//	PRECONDITION_FAILED - message size 16777217 is larger than configured max size 16777216
//	PRECONDITION_FAILED - message size 16777217 is larger than max size 16777216
//
// The limit follows the last "max size"; the number after "message size" is the refused message's.
// Without a readable limit no message can be blamed, so that 406 counts as an ordinary close.
func sizeRefusalLimit(err error) (int, bool) {
	amqpErr, ok := errors.AsType[*amqp.Error](err)
	if !ok ||
		amqpErr.Code != 406 ||
		!strings.Contains(amqpErr.Reason, "message size") ||
		!strings.Contains(amqpErr.Reason, "larger than") {
		return 0, false
	}
	_, rest, found := strings.CutLast(amqpErr.Reason, sizeLimitPrefix)
	if !found {
		return 0, false
	}
	var limit int
	if _, scanErr := fmt.Sscanf(rest, "%d", &limit); scanErr != nil || limit <= 0 {
		return 0, false
	}
	return limit, true
}

func (c *conn) removeProducer(producer *producer) {
	c.mu.Lock()
	delete(c.producers, producer)
	c.mu.Unlock()
}
