package rabbitmq

import (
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

// openRefusalPasses absorbs transient handshake drops reported as synthetic 403s
// (~5s at 250ms per pass) before returning a persistent permission refusal.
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

// classifyOpen treats broker-sent 530 missing/refused vhost responses as permission errors
// while keeping connection-limit 530s transient.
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
	blocked     atomic.Pointer[blockedState]
	blockMu     sync.Mutex
	blockWatch  sync.WaitGroup
	detachMu    sync.Mutex
	detaching   bool
	detachDone  chan struct{}
	detachWatch sync.WaitGroup
}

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

// blockedEventBuffer avoids stalling amqp091-go's frame reader on block transitions.
const blockedEventBuffer = 4

func (c *conn) startDetached(work func()) bool {
	c.detachMu.Lock()
	defer c.detachMu.Unlock()
	if c.detaching {
		return false
	}
	c.detachWatch.Go(work)
	return true
}

func (c *conn) startChannelClose(channel *amqp.Channel) <-chan error {
	return c.startChannelCloseWithFinish(channel.Close, nil)
}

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

// openChannel bounds caller wait on amqp091's contextless Channel RPC.
// An unbuffered send ensures a late open after ctx cancel is closed by the worker.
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

func (c *conn) awaitChannelClose(ctx context.Context, done <-chan error) error {
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *conn) watchBlocks(events <-chan amqp.Blocking) {
	for event := range events {
		if event.Active {
			c.block(event.Reason)
			continue
		}
		c.unblock()
	}
	c.unblock()
}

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
	c.blocked.Store(nil)
	close(current.cleared)
}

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
	if cfg.Exclusive {
		for _, destination := range cfg.Destinations {
			for active := range c.active {
				if active.hasDestination(destination) {
					return classify("consumer", driver.KindFatal, fmt.Errorf("exclusive consumer refused: destination %q already has a consumer", destination))
				}
			}
		}
	}
	for active := range c.active {
		if !active.cfg.Exclusive {
			continue
		}
		for _, destination := range cfg.Destinations {
			if active.hasDestination(destination) {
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

type connectionCloseOutcome struct {
	done chan struct{}
	err  error
	real bool
}

// Close releases the connection after its producers and consumers have closed.
// Concurrent callers share one connection-owned close attempt under their own contexts.
func (c *conn) Close(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("close", driver.KindTransient, err)
	}
	c.mu.Lock()
	if attempt := c.closeAttempt; attempt != nil {
		select {
		case <-attempt.done:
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

func dial(ctx context.Context, endpoint string, amqpConfig amqp.Config, connectTimeout time.Duration) (*amqp.Connection, error) {
	timeout := resolveConnectTimeout(connectTimeout)
	handshakeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	deadline, _ := handshakeCtx.Deadline()
	var mu sync.Mutex
	var raw net.Conn
	var abandoned bool
	dialer := &net.Dialer{Timeout: timeout}
	amqpConfig.Dial = func(network, addr string) (net.Conn, error) {
		socket, err := dialer.DialContext(handshakeCtx, network, addr)
		if err != nil {
			return nil, err
		}
		// Bound TLS and AMQP handshakes; amqp091 clears the deadline in openComplete.
		if err := socket.SetDeadline(deadline); err != nil {
			_ = socket.Close()
			return nil, err
		}
		mu.Lock()
		if abandoned {
			mu.Unlock()
			_ = socket.Close()
			return nil, handshakeCtx.Err()
		}
		raw = socket
		mu.Unlock()
		return socket, nil
	}
	if amqpConfig.TLSClientConfig != nil {
		// Clone because amqp091 mutates empty ServerName to the dialed host.
		amqpConfig.TLSClientConfig = amqpConfig.TLSClientConfig.Clone()
	}
	result := make(chan *amqp.Connection, 1)
	errResult := make(chan error, 1)
	go func() {
		connection, dialErr := amqp.DialConfig(endpoint, amqpConfig)
		if dialErr != nil {
			errResult <- dialErr
			return
		}
		result <- connection
	}()
	select {
	case connection := <-result:
		mu.Lock()
		raw = nil
		mu.Unlock()
		return connection, nil
	case err := <-errResult:
		mu.Lock()
		socket := raw
		raw = nil
		mu.Unlock()
		if socket != nil {
			_ = socket.Close()
		}
		return nil, err
	case <-handshakeCtx.Done():
		mu.Lock()
		abandoned = true
		socket := raw
		raw = nil
		mu.Unlock()
		if socket != nil {
			_ = socket.Close()
		}
		go func() {
			select {
			case connection := <-result:
				_ = connection.Close()
			case <-errResult: //nolint:errcheck // handshake abandoned; late error has no caller
			}
		}()
		return nil, handshakeCtx.Err()
	}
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
			// server-sent 501-504 reports protocol misuse and stays fatal.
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

// sizeRefusalLimit extracts the broker's max message size from a 406 PRECONDITION_FAILED
// ("message size X is larger than [configured] max size N").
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
