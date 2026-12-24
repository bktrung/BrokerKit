package brokerkit

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bktrung/brokerkit/codec"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
	"github.com/bktrung/brokerkit/internal/version"
)

var errClientReconnecting = errors.New("brokerkit: client is reconnecting")

const reconnectDriverInitialInterval = 500 * time.Millisecond

const reconnectDriverMaxInterval = 30 * time.Second

// reconnectRequest asks the supervisor to rebuild the connection at epoch.
type reconnectRequest struct {
	cause error
	epoch uint64
}

// failedSubscription records one stopped subscription. owner is the runner that
// wrote the entry so a superseded runner cannot overwrite it.
type failedSubscription struct {
	err   error
	owner *Runner
}

// currentConnection pairs the live connection with its incarnation epoch so
// readers under c.mu always observe a consistent pair.
type currentConnection struct {
	conn  driver.Conn
	epoch uint64
}

// unreleasedConsumer is a consumer whose Release failed, retained with its
// connection epoch so a later Close or connection retirement retries Release.
type unreleasedConsumer struct {
	epoch    uint64
	consumer driver.Consumer
}

// Client owns a broker connection and coordinates publishing, subscriptions,
// health checks, and shutdown. Create a Client with New; its zero value is not
// usable. Client methods may be called concurrently.
type Client struct {
	limits         Limits
	effective      driver.Capabilities
	options        clientOptions
	observer       Observer
	traceInjector  TraceInjector
	observerPanics map[ObserverKind]struct{}
	// backlogPollInterval is resolved in New (0 -> 15s, negative disables).
	backlogPollInterval time.Duration
	driverName          string
	serverAddress       string
	serverPort          int
	config              Config
	source              string
	producer            string
	producerHandle      driver.Producer

	mu sync.Mutex
	// lifecycle tracks Ready -> Draining -> Closed (or Aborted if retryable).
	lifecycle *lifecycle.Machine
	// conn tracks connReconnecting vs connLive; connNone/connFailed derive from
	// current.conn == nil and reconnectErr != nil.
	conn            connState
	activePublishes int
	// publishIdle is created by a waiter and closed when activePublishes hits zero.
	publishIdle chan struct{}
	// producerTeardown is set under mu once activePublishes hits zero during Close,
	// blocking new successor publishes before flush/producer close.
	producerTeardown    bool
	runners             map[*Runner]struct{}
	failedSubscriptions map[string]failedSubscription
	unreleasedConsumers []unreleasedConsumer

	current           currentConnection
	retirements       []*retiredConnection
	reconnectErr      error
	reconnectRequests chan reconnectRequest
	reconnectRandom   func() float64
	pinging           atomic.Bool // a failed publish has a ping in progress
	supervisorCtx     context.Context
	supervisorCancel  context.CancelFunc
	supervisorDone    chan struct{}
	// attempt is the wake that rebuild waiters park on; attemptErr caches the last
	// outcome. The wake is released and replaced when the connection is swapped and
	// when an attempt ends without a swap. A waiter captures it under mu with the
	// epoch and compares epochs after it fires: a moved epoch is a new connection,
	// and an unchanged one means the attempt ended without one.
	attempt    *rebuildAttempt
	attemptErr error

	// retirementWake is a cap-1 level trigger guarded by mu.
	retirementWake     chan struct{}
	retirementLoopDone chan struct{}

	// Pending shutdown calls rejoined on retried Close instead of restarted.
	producerCloseWait <-chan error
	connCloseWait     <-chan error

	// observerUnbind is taken once by terminal Close and run outside mu.
	observerUnbind func()
}

// New applies opts, normalizes and validates cfg, and opens the supplied driver
// before returning. Startup errors are returned before any publish or subscribe
// call. Env and Service remain required for hand-built configurations.
// If topology setup fails after Open, New waits for rollback success, failure,
// or Lifecycle.CloseTimeout and joins the setup and rollback errors. Rollback
// ignores caller cancellation; a timed-out driver call may still be running.
//
// If the configured observer implements [ObserverBinder], New binds it after
// validation and before opening the driver. A refused binding fails New with
// the observer's error wrapped and nothing opened; a binding New acquired is
// released again if New fails later, and otherwise belongs to the Client until
// Close completes.
func New(ctx context.Context, cfg Config, opts ...Option) (*Client, error) {
	jsonCodec := codec.JSON{}
	options := clientOptions{
		codec:               jsonCodec,
		codecsByContentType: map[string]codec.Codec{jsonCodec.ContentType(): jsonCodec},
		codecsByName:        map[string]codec.Codec{jsonCodec.Name(): jsonCodec},
		clock:               clock.NewReal(),
	}
	for _, option := range opts {
		if option == nil {
			return nil, fmt.Errorf("brokerkit: nil option")
		}
		if err := option(&options); err != nil {
			return nil, err
		}
	}
	backlogPollInterval := options.backlogPollInterval
	if backlogPollInterval == 0 {
		backlogPollInterval = 15 * time.Second
	} else if backlogPollInterval > 0 && backlogPollInterval < time.Second {
		return nil, fmt.Errorf("brokerkit: WithBacklogPollInterval requires at least 1s, got %v", backlogPollInterval)
	}
	options.backlogPollInterval = backlogPollInterval
	if options.driver == nil {
		return nil, fmt.Errorf("brokerkit: New requires WithDriver")
	}
	driverName := options.driver.Name()
	configuredDriverName := cfg.Broker.Driver
	if driverName != configuredDriverName {
		logDriverIdentityMismatch(options.logger, configuredDriverName, driverName)
	}
	cfg = normalizeConfig(cfg)
	// Apply the option first, so validation checks the policy that takes effect.
	if options.topologyPolicySet {
		cfg.Topology.Policy = options.topologyPolicy
	}
	if err := validateConfig(cfg, driverName, options.driver); err != nil {
		return nil, err
	}
	if _, ok := options.codecsByName[cfg.Codec.Default]; !ok {
		return nil, fmt.Errorf("brokerkit: codec.default %q is not registered", cfg.Codec.Default)
	}
	// Bind before Open so a refused observer leaves no connection to tear down.
	var observerUnbind func()
	if binder, ok := options.observer.(ObserverBinder); ok {
		unbind, err := binder.BindClient()
		if err != nil {
			return nil, fmt.Errorf("brokerkit: bind observer: %w", err)
		}
		observerUnbind = unbind
	}
	// One rollback covers every later return, so a failed New never keeps the
	// observer from a Client built after it.
	constructed := false
	defer func() {
		if !constructed && observerUnbind != nil {
			observerUnbind()
		}
	}()
	connection, err := options.driver.Open(ctx, driverConfig(cfg, options.logger))
	if err != nil {
		return nil, fmt.Errorf("brokerkit: open %s driver: %w", driverName, err)
	}
	if connection == nil {
		return nil, fmt.Errorf("brokerkit: open %s driver: driver returned a nil connection", driverName)
	}
	capabilities := connection.Capabilities()
	effective := capabilities
	if options.strictPortability {
		effective = effective.Strict()
	}
	supervisorCtx, supervisorCancel := context.WithCancel(context.Background())
	client := &Client{
		current:             currentConnection{conn: connection, epoch: 1},
		lifecycle:           lifecycle.New(),
		effective:           effective,
		options:             options,
		observer:            options.observer,
		backlogPollInterval: backlogPollInterval,
		driverName:          driverName,
		config:              cfg,
		source:              fmt.Sprintf("/%s/%s", cfg.Env, cfg.Service),
		producer:            fmt.Sprintf("%s/%s/%s", cfg.Service, cfg.Env, cfg.InstanceID),
		reconnectRequests:   make(chan reconnectRequest, 1),
		reconnectRandom:     rand.Float64,
		supervisorCtx:       supervisorCtx,
		supervisorCancel:    supervisorCancel,
		supervisorDone:      make(chan struct{}),
		attempt:             &rebuildAttempt{done: make(chan struct{})},
		retirementWake:      make(chan struct{}, 1),
		retirementLoopDone:  make(chan struct{}),
		runners:             make(map[*Runner]struct{}),
		failedSubscriptions: make(map[string]failedSubscription),
		observerUnbind:      observerUnbind,
	}
	if client.observer != nil {
		client.observerPanics = make(map[ObserverKind]struct{})
		if injector, ok := client.observer.(TraceInjector); ok {
			client.traceInjector = injector
		}
		if len(cfg.Broker.Endpoints) > 0 {
			host, port := endpointAddress(cfg.Broker.Endpoints[0])
			client.serverAddress = host
			client.serverPort = port
		}
	}
	client.limits = limitsFor(driverName, connection.BrokerInfo(), effective)
	// The client's lifecycle stays Ready until Close. Reconnecting and Failed are
	// runner states: a connection being rebuilt is tracked by the connection axis.
	_ = client.lifecycle.Transition(lifecycle.Ready)
	logCapabilities(client)
	if err := client.ensurePublisherTopology(ctx); err != nil {
		supervisorCancel()
		closeErr := runWithClockTimeout(context.WithoutCancel(ctx), options.clock, cfg.Lifecycle.CloseTimeout, "close", connection.Close)
		return nil, errors.Join(err, closeErr)
	}
	if client.observer != nil {
		client.observeRecord(PointEvent{
			Kind:          ObserverDriverSelected,
			At:            client.options.clock.Now(),
			DriverName:    driverName,
			SDKVersion:    version.SDK(),
			ServerAddress: client.serverAddress,
			ServerPort:    client.serverPort,
		})
	}
	go client.reconnectSupervisor()
	go client.retirementRetryLoop() //nolint:contextcheck // background loop uses c.supervisorCtx, not New's ctx.
	constructed = true
	return client, nil
}

func logDriverIdentityMismatch(logger *slog.Logger, configuredName, injectedName string) {
	if logger == nil {
		return
	}
	logger.Warn("brokerkit driver identity mismatch",
		"configured_driver", configuredName,
		"injected_driver", injectedName,
	)
}

func (c *Client) ensurePublisherTopology(ctx context.Context) error {
	c.mu.Lock()
	conn := c.current.conn
	effective := c.effective
	c.mu.Unlock()
	return c.ensurePublisherTopologyOn(ctx, conn, effective)
}

func (c *Client) ensurePublisherTopologyOn(ctx context.Context, conn driver.Conn, effective driver.Capabilities) error {
	policy := c.config.Topology.Policy
	if !c.options.publishTopicsSet || policy == driver.TopologyNone {
		return nil
	}
	if conn == nil {
		return errors.New("brokerkit: publisher topology requires a connected driver")
	}
	admin := conn.Admin()
	if admin == nil {
		return errors.New("brokerkit: publisher topology requires driver admin")
	}
	spec := publisherTopologySpec(effective, c.source, c.options.publishTopics, c.config.Topology.Priorities)
	spec.Policy = policy
	diff, err := admin.EnsureTopology(ctx, spec)
	if err != nil {
		return fmt.Errorf("brokerkit: ensure publisher topology: %w", err)
	}
	logTopologyDrift(lastResortClientLogger(c), diff)
	return nil
}

func logTopologyDrift(logger *slog.Logger, diff driver.TopologyDiff) {
	for _, drift := range diff.Drifted {
		logger.Warn("brokerkit topology argument drift",
			"destination", drift.Name,
			"argument", drift.Argument,
			"want", drift.Want,
			"got", drift.Got,
		)
	}
}

// Publisher returns a reusable publisher bound to this Client's connection and
// configured codec. Publish calls through it may run concurrently. A nil Client
// returns an unconnected Publisher.
func (c *Client) Publisher() *Publisher {
	return &Publisher{client: c}
}

func (c *Client) codecForContentType(contentType string) (codec.Codec, error) {
	if contentType == "" {
		return c.options.codecsByName[c.config.Codec.Default], nil // New checked it is registered
	}
	selected, ok := c.options.codecsByContentType[contentType]
	if !ok {
		return nil, fmt.Errorf("brokerkit: no codec registered for datacontenttype %q", contentType)
	}
	return selected, nil
}

func configuredClientLogger(c *Client) *slog.Logger {
	if c == nil {
		return nil
	}
	return c.options.logger
}

func lastResortClientLogger(c *Client) *slog.Logger {
	if logger := configuredClientLogger(c); logger != nil {
		return logger
	}
	return slog.Default()
}

func logCapabilities(c *Client) {
	if c.options.logger == nil {
		return
	}
	for _, feature := range c.limits.Features {
		if feature.Mode == FeatureNative {
			continue
		}
		attrs := []any{"driver", c.limits.Driver, "broker", c.limits.Broker, "feature", feature.Feature, "mode", featureModeString(feature.Mode)}
		if feature.Detail != "" {
			attrs = append(attrs, "detail", feature.Detail)
		}
		warn := feature.Mode == FeatureUnavailable && capabilityRequired(c, feature.Feature)
		if warn {
			c.options.logger.Warn("brokerkit capability unavailable", attrs...)
		} else if feature.Mode == FeatureUnavailable {
			c.options.logger.Info("brokerkit capability unavailable", attrs...)
		} else {
			c.options.logger.Info("brokerkit capability emulated", attrs...)
		}
	}
}

// Health checks the broker connection and reports stopped subscription runners.
// It returns a ping error, an admission error joined with stopped-subscription
// errors when the connection failed, or unhealthy-subscription errors.
// A nil Client returns an error.
func (c *Client) Health(ctx context.Context) error {
	if c == nil {
		return fmt.Errorf("brokerkit: client is not connected")
	}
	c.mu.Lock()
	if err := c.admit(workHealth, 0); err != nil {
		if (c.connStateLocked() == connFailed || c.connStateLocked() == connReconnecting) && c.lifecycleLocked() != lifecycle.Closed {
			if failed := failedRunnerHealthLocked(c); failed != nil {
				err = errors.Join(err, failed)
			}
		}
		c.mu.Unlock()
		return err
	}
	conn := c.current.conn
	c.mu.Unlock()
	if err := conn.Ping(ctx); err != nil {
		return err
	}
	c.mu.Lock()
	failedErr := failedRunnerHealthLocked(c)
	c.mu.Unlock()
	return failedErr
}

func failedRunnerHealthLocked(c *Client) error {
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(c.failedSubscriptions)) {
		if err := c.failedSubscriptions[name].err; err != nil {
			errs = append(errs, fmt.Errorf("brokerkit: subscription %s failed: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

// Ready returns nil only when Health returns nil and every registered
// subscription's runner has started Run and admitted a consumer. Otherwise the
// error names the subscriptions that are not consuming, joined with Health's
// error.
//
// Ready also fails while a subscription waits to publish a retry or dead-letter
// copy, because it starts no new message until then. The error gives the cause.
// Health stays nil: restarting the process would not help, and would repeat
// finished work.
//
// Ready is stricter than Health. Health does not wait for a runner to open its
// first consumer, so it can pass while Ready fails. Ready fails again while a
// runner waits for a reconnect. With no registered subscriptions, Ready and
// Health agree. A nil Client returns an error.
func (c *Client) Ready(ctx context.Context) error {
	if c == nil {
		return fmt.Errorf("brokerkit: client is not connected")
	}
	// Both answers are needed: a connection that pings says nothing about a
	// consumer that has not attached, and a consuming runner says nothing
	// about a connection that stopped answering. Join reports whichever
	// failed, with the subscriptions named in the text.
	return errors.Join(c.notConsuming(), c.Health(ctx))
}

// notConsuming returns one error per registered subscription whose runner has
// not admitted a consumer, or waits to publish a copy. Names are ordered so the
// text does not depend on map order. A runner that has not started Run has no
// lifecycle yet, and it is reported as not started rather than as a state it
// never entered.
func (c *Client) notConsuming() error {
	type pendingSubscription struct {
		name string
		err  error
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	pending := make([]pendingSubscription, 0, len(c.runners))
	for runner := range c.runners {
		name := runner.subscription.Name
		runner.mu.Lock()
		life := runner.lifecycle
		runner.mu.Unlock()
		if cause := runner.holds.waiting(); cause != nil {
			pending = append(pending, pendingSubscription{name, fmt.Errorf("brokerkit: subscription %s waits to publish a retry or dead-letter copy: %w", name, cause)})
			continue
		}
		if life != nil && life.State() == lifecycle.Ready {
			continue
		}
		state := "not started"
		if life != nil {
			state = life.State().String()
		}
		pending = append(pending, pendingSubscription{name, fmt.Errorf("brokerkit: subscription %s is not consuming (lifecycle %s)", name, state)})
	}
	slices.SortFunc(pending, func(a, b pendingSubscription) int { return strings.Compare(a.name, b.name) })
	errs := make([]error, len(pending))
	for i, subscription := range pending {
		errs[i] = subscription.err
	}
	return errors.Join(errs...)
}

// recordFailedSubscription records err for name, owned by owner.
func (c *Client) recordFailedSubscription(name string, err error, owner *Runner) {
	if c == nil || err == nil || owner == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.recordFailedSubscriptionLocked(name, err, owner)
}

// recordFailedSubscriptionLocked writes an entry a runner has not written
// before, and marks that runner as having recorded. A fatal consumer error is
// recorded early and the runner's exit is recorded again; both land on the one
// entry of that name, so the map is bounded by the subscription names. The caller
// holds c.mu.
func (c *Client) recordFailedSubscriptionLocked(name string, err error, owner *Runner) {
	owner.recordedFailure = true
	c.failedSubscriptions[name] = failedSubscription{err: err, owner: owner}
}

// recordRunnerExitLocked records runner's exit error without overwriting a
// newer runner's entry or re-adding a cleared name. Caller holds c.mu.
func (c *Client) recordRunnerExitLocked(runner *Runner, err error) {
	name := runner.subscription.Name
	if !runner.recordedFailure || c.failedSubscriptions[name].owner == runner {
		c.recordFailedSubscriptionLocked(name, err, runner)
	}
}

// clearFailedSubscription removes any recorded failure for name.
func (c *Client) clearFailedSubscription(name string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.failedSubscriptions, name)
}

// Close drains active work, joins the reconnect supervisor and retired
// teardowns, and releases the current producer and connection. New work is
// refused from the moment it begins. A concurrent call returns an error, and a
// nil or fully closed Client returns nil.
//
// Each wait is bounded by ctx and its own Lifecycle timeout, so the total can
// exceed one CloseTimeout. A wait that expires, a retired teardown that fails, or
// a connection that fails to close leaves the Client retryable. Retrying Close
// rejoins calls that are still running instead of starting them twice, and gives
// each failed teardown one new attempt. An error from a runner that has stopped
// or from the producer's own close is returned without keeping the Client open.
//
// Terminal shutdown releases an [ObserverBinder] binding so the observer can be
// bound to a new Client; a Close that leaves the Client retryable keeps it.
func (c *Client) Close(ctx context.Context) error {
	if c == nil {
		return nil
	}
	runners, alreadyClosed, err := c.beginClose()
	if err != nil {
		return err
	}
	if alreadyClosed {
		return nil
	}
	drainErr := c.drainRunners(ctx, runners)
	if !allRunnersExited(runners) {
		return c.failClose(drainErr)
	}
	if err := c.waitForPublishes(ctx); err != nil {
		return c.failClose(joinNonNil(drainErr, err))
	}
	if err := c.waitForSupervisor(ctx); err != nil {
		return c.failClose(joinNonNil(drainErr, err))
	}
	if err := c.closeRetirements(ctx); err != nil {
		return c.failClose(joinNonNil(drainErr, err))
	}
	return joinNonNil(drainErr, c.closeResources(ctx))
}

func joinNonNil(first, second error) error {
	if first == nil {
		return second
	}
	if second == nil {
		return first
	}
	return errors.Join(first, second)
}

// waitForSupervisor transfers retirement ownership to Close. If the supervisor
// timed out joining an old teardown, it may still be running, but after this
// barrier no reconnect waiter can consume its result or register another one.
// The retirement retry loop is joined here too: it returns when the supervisor
// context is cancelled, which beginClose did, so the barrier is also where its
// ownership of the retirements ends.
func (c *Client) waitForSupervisor(ctx context.Context) error {
	return runWithClockTimeout(ctx, c.options.clock, c.config.Lifecycle.CloseTimeout, "reconnect", func(waitCtx context.Context) error {
		select {
		case <-c.supervisorDone:
		case <-waitCtx.Done():
			return waitCtx.Err()
		}
		select {
		case <-c.retirementLoopDone:
			return nil
		case <-waitCtx.Done():
			return waitCtx.Err()
		}
	})
}

// beginClose enters Draining and cancels the supervisor. Already-closed
// clients return alreadyClosed=true; concurrent Close calls are rejected. An
// Aborted client proceeds: its Close failed part way, and a retry drains again.
func (c *Client) beginClose() ([]*Runner, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch c.lifecycleLocked() {
	case lifecycle.Closed:
		return nil, true, nil
	case lifecycle.Draining:
		return nil, false, fmt.Errorf("brokerkit: client is closing")
	}
	_ = c.lifecycle.Transition(lifecycle.Draining)
	runners := make([]*Runner, 0, len(c.runners))
	for runner := range c.runners {
		runners = append(runners, runner)
	}
	c.supervisorCancel()
	return runners, false, nil
}

// failClose ends a Close attempt that could not finish. Admission stays shut, and
// whatever the attempt did not release stays owned, so a later Close continues it.
func (c *Client) failClose(err error) error {
	c.mu.Lock()
	_ = c.lifecycle.Transition(lifecycle.Aborted)
	c.mu.Unlock()
	return err
}

// drainRunners waits for every runner to drain. ConsumerDrainTimeout bounds the
// wait because a driver call that hangs before a runner finishes would otherwise
// hold Close open; zero leaves ctx as the only bound.
func (c *Client) drainRunners(ctx context.Context, runners []*Runner) error {
	return runWithClockTimeout(ctx, c.options.clock, c.config.Lifecycle.ConsumerDrainTimeout, "consumer drain", func(drainCtx context.Context) error {
		runnerErrors := make(chan error, len(runners))
		var drain sync.WaitGroup
		for _, runner := range runners {
			drain.Go(func() {
				if err := runner.Drain(drainCtx); err != nil {
					runnerErrors <- err
				}
			})
		}
		drain.Wait()
		close(runnerErrors)
		var drainErrors []error
		for err := range runnerErrors {
			drainErrors = append(drainErrors, err)
		}
		return errors.Join(drainErrors...)
	})
}

func allRunnersExited(runners []*Runner) bool {
	for _, runner := range runners {
		if !runner.drainedOrExited() {
			return false
		}
	}
	return true
}

// publishQuiescence waits until activePublishes reaches zero. It re-checks under
// c.mu after each idle generation closes, because a successor publish can start
// the next one at once. onQuiescent runs under c.mu at the moment zero is
// observed, so the caller can bar further publishes in the same step.
func (c *Client) publishQuiescence(waitCtx context.Context, onQuiescent func()) error {
	for {
		c.mu.Lock()
		if c.activePublishes == 0 {
			if onQuiescent != nil {
				onQuiescent()
			}
			c.mu.Unlock()
			return nil
		}
		if c.publishIdle == nil {
			c.publishIdle = make(chan struct{})
		}
		idle := c.publishIdle
		c.mu.Unlock()
		select {
		case <-idle:
		case <-waitCtx.Done():
			return waitCtx.Err()
		}
	}
}

func (c *Client) waitForPublishes(ctx context.Context) error {
	idleTimeout := c.config.Lifecycle.DrainTimeout
	return runWithClockTimeout(ctx, c.options.clock, idleTimeout, "drain", func(waitCtx context.Context) error {
		return c.publishQuiescence(waitCtx, func() {
			c.producerTeardown = true
		})
	})
}

// keepUnreleasedConsumer records a consumer whose Release failed, with the
// connection epoch it was opened on. The driver still has the consumer
// registered, which is what makes the connection carrying it refuse to close,
// so the client owes it one more release. A consumer that is already kept is
// kept once: a second failed release of the same consumer is the same entry.
func (c *Client) keepUnreleasedConsumer(consumer driver.Consumer, epoch uint64) {
	if c == nil || consumer == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, kept := range c.unreleasedConsumers {
		if kept.consumer == consumer {
			return
		}
	}
	c.unreleasedConsumers = append(c.unreleasedConsumers, unreleasedConsumer{epoch: epoch, consumer: consumer})
}

// forgetUnreleasedConsumer drops one kept consumer whose release attempt
// resolved it, either because it released or because the connection it
// belonged to is gone.
func (c *Client) forgetUnreleasedConsumer(entry unreleasedConsumer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.unreleasedConsumers = slices.DeleteFunc(c.unreleasedConsumers, func(kept unreleasedConsumer) bool {
		return kept.consumer == entry.consumer
	})
}

// releaseKeptConsumers re-releases the consumers a failed Release left
// registered on the driver, bounded by Lifecycle.CloseTimeout, before the
// connection carrying them is closed. Each success drops the entry; each
// failure keeps it and is returned joined, so a retried Client.Close attempts
// it again. This is the second attempt the client owes a consumer whose
// teardown failed while the client was still running, and it is what lets a
// close that failed once succeed on a later call.
func (c *Client) releaseKeptConsumers(ctx context.Context) error {
	c.mu.Lock()
	kept := append([]unreleasedConsumer(nil), c.unreleasedConsumers...)
	c.mu.Unlock()
	var errs []error
	for _, entry := range kept {
		err := runWithClockTimeout(ctx, c.options.clock, c.config.Lifecycle.CloseTimeout, "close", entry.consumer.Release)
		if err != nil {
			errs = append(errs, fmt.Errorf("brokerkit: release consumer on connection epoch %d: %w", entry.epoch, err))
			continue
		}
		c.forgetUnreleasedConsumer(entry)
	}
	return errors.Join(errs...)
}

// retireKeptConsumers leaves failed releases owned by their retired epoch.
// The enclosing retirement attempt bounds waiting, not individual driver calls,
// so a hung Release cannot be overtaken by the connection close.
func (c *Client) retireKeptConsumers(ctx context.Context, epoch uint64) error {
	c.mu.Lock()
	kept := make([]unreleasedConsumer, 0, len(c.unreleasedConsumers))
	for _, entry := range c.unreleasedConsumers {
		if entry.epoch == epoch {
			kept = append(kept, entry)
		}
	}
	c.mu.Unlock()
	for _, entry := range kept {
		if err := entry.consumer.Release(ctx); err != nil {
			return fmt.Errorf("brokerkit: release consumer on connection epoch %d: %w", entry.epoch, err)
		}
		c.forgetUnreleasedConsumer(entry)
	}
	return nil
}

// closeHandle starts fn once and rejoins *slot on retries so a timed-out
// shutdown call is never duplicated.
func (c *Client) closeHandle(ctx context.Context, slot *<-chan error, fn func(context.Context) error) (error, bool) {
	c.mu.Lock()
	wait := *slot
	if wait == nil {
		//nolint:contextcheck // shutdown call must outlive the attempt and is rejoined on retry.
		wait = startPhase(context.Background(), fn)
		*slot = wait
	}
	c.mu.Unlock()
	err, resolved := joinPhase(ctx, c.options.clock, c.config.Lifecycle.CloseTimeout, "close", wait)
	if resolved {
		c.mu.Lock()
		*slot = nil
		c.mu.Unlock()
	}
	return err, resolved
}

func (c *Client) closeResources(ctx context.Context) error {
	c.mu.Lock()
	producer := c.producerHandle
	conn := c.current.conn
	c.mu.Unlock()
	if err := c.releaseKeptConsumers(ctx); err != nil {
		return c.failClose(err)
	}
	var producerCloseErr error
	if producer != nil {
		err, resolved := c.closeHandle(ctx, &c.producerCloseWait, producer.Close)
		if !resolved {
			// The driver contract forbids closing a connection before its
			// producers are closed, so the connection stays untouched while
			// this call is still running. A retried Close rejoins the call.
			if c.options.logger != nil {
				c.options.logger.Warn("brokerkit producer close did not return in time", "error", err)
			}
			return c.failClose(err)
		}
		c.mu.Lock()
		c.producerHandle = nil
		c.mu.Unlock()
		if err != nil && c.options.logger != nil {
			c.options.logger.Warn("brokerkit producer close failed", "error", err)
		}
		producerCloseErr = err
	}
	return c.closeConnection(ctx, conn, producerCloseErr)
}

func (c *Client) closeConnection(ctx context.Context, conn driver.Conn, producerCloseErr error) error {
	c.mu.Lock()
	needRetirements := c.connCloseWait == nil && len(c.retirements) > 0
	c.mu.Unlock()
	if needRetirements {
		if err := c.closeRetirements(ctx); err != nil {
			return c.failClose(errors.Join(producerCloseErr, err))
		}
		c.mu.Lock()
		stillPending := c.connCloseWait == nil && len(c.retirements) > 0
		c.mu.Unlock()
		if stillPending {
			return c.failClose(errors.Join(producerCloseErr, errors.New("brokerkit: discarded producer cleanup pending")))
		}
	}
	connErr, resolved := c.closeHandle(ctx, &c.connCloseWait, conn.Close)
	closeErr := connErr
	if producerCloseErr != nil {
		closeErr = errors.Join(producerCloseErr, connErr)
	}
	if !resolved || connErr != nil {
		return c.failClose(closeErr)
	}
	return c.finishClose(producerCloseErr)
}

func (c *Client) finishClose(producerCloseErr error) error {
	// Keep the lifecycle in Draining until unbind returns. Moving to Closed first
	// opens this interleaving: this goroutine sets Closed and releases mu; a second
	// Close finds Closed and returns nil; its caller builds a new Client with the
	// same observer, and BindClient refuses it because the binding is still held.
	//
	// unbind is user code, so it runs outside mu. It does not wait for observer
	// calls in flight: a publish finishing on another goroutine may still deliver
	// its Finish afterwards, and dropping that would break the Start/Finish pair.
	c.mu.Lock()
	unbind := c.observerUnbind
	c.observerUnbind = nil
	c.mu.Unlock()
	if unbind != nil {
		unbind()
	}
	c.mu.Lock()
	_ = c.lifecycle.Transition(lifecycle.Closed)
	c.mu.Unlock()
	return producerCloseErr
}

// errNilProducer is unclassified, so it never asks for a reconnect: a driver
// that returned no producer said nothing about the connection.
var errNilProducer = errors.New("driver returned a nil producer")

// producerResult is what asking for the shared producer produced: the producer
// to publish through, the connection incarnation it was admitted on, and at
// most one failure. refused is the admission that turned the publish away,
// which a caller returns unchanged because that is exactly what its own gate
// returned before; buildErr is the driver's own failure or a nil producer,
// which each caller reports in its own way. A result with neither failure
// carries a producer, and one with either carries no producer.
type producerResult struct {
	producer driver.Producer
	epoch    uint64
	refused  error
	buildErr error
}

// sharedProducer returns the client's shared producer, building it outside c.mu
// if absent. onProducer runs under c.mu upon admission so publish accounting
// cannot race Close's publish-idle check.
//
// Building reaches the broker, so admission is checked again before the producer
// is installed: one built across a swap or while Close tore the producer down is
// closed instead. Of two concurrent builders, one installs and the other's
// producer is closed.
func (c *Client) sharedProducer(ctx context.Context, kind workKind, claim uint64, onProducer func(*Client)) producerResult {
	c.mu.Lock()
	if err := c.admit(kind, claim); err != nil {
		c.mu.Unlock()
		return producerResult{refused: err}
	}
	// The connection and its incarnation are one value, read in the section
	// that decides whether this call builds a producer: the producer is built
	// on that connection, and the admission after it compares the claim that
	// came with it.
	current := c.current
	conn := current.conn
	epoch := current.epoch
	effective := c.effective
	producer := c.producerHandle
	if producer != nil {
		if onProducer != nil {
			onProducer(c)
		}
		c.mu.Unlock()
		return producerResult{producer: producer, epoch: epoch}
	}
	c.mu.Unlock()

	built, err := conn.Producer(ctx, driver.ProducerConfig{Effective: &effective})
	if err == nil && built == nil {
		err = errNilProducer
	}
	if err != nil {
		return producerResult{epoch: epoch, buildErr: err}
	}

	var loser driver.Producer
	c.mu.Lock()
	err = c.admit(kind, epoch)
	if err == nil {
		if c.producerHandle != nil {
			producer = c.producerHandle
			loser = built
		} else {
			producer = built
			c.producerHandle = built
		}
		if onProducer != nil {
			onProducer(c)
		}
	}
	c.mu.Unlock()
	if loser != nil {
		closeDiscardedProducer(c, loser, epoch, ctx)
	}
	if err != nil {
		closeDiscardedProducer(c, built, epoch, ctx)
		return producerResult{epoch: epoch, refused: err}
	}
	return producerResult{producer: producer, epoch: epoch}
}

// publishMessages sends core-generated successor messages through the client's
// shared producer, on the admission every publish through that producer uses.
func publishMessages(c *Client, ctx context.Context, messages ...driver.OutboundMessage) error {
	if len(messages) == 0 {
		return nil
	}
	result := c.sharedProducer(ctx, workPublish, 0, beginPublish)
	if result.refused != nil {
		return result.refused
	}
	if result.buildErr != nil {
		requestReconnectIfDown(ctx, c, result.buildErr, result.epoch)
		return result.buildErr
	}
	defer endPublish(c)
	err := result.producer.Publish(ctx, messages...)
	requestReconnectIfDown(ctx, c, err, result.epoch)
	return err
}

// requestReconnectIfDown triggers a reconnect when a publish failed as if the connection at epoch were
// broken and the connection does not answer a ping either. A reconnect replaces every consumer, so
// finished messages can be delivered again. A slow broker, a short deadline or one broken destination is
// no reason for that.
func requestReconnectIfDown(ctx context.Context, c *Client, err error, epoch uint64) {
	if impliesBrokenConnection(ctx, err) {
		c.reconnectUnlessPingAnswers(context.WithoutCancel(ctx), err, epoch)
	}
}

// requestReconnectIfDownAsync does the same without making the caller wait for the ping: an application's
// publish has to return at its deadline. One ping at a time answers for every publish that failed
// meanwhile.
func requestReconnectIfDownAsync(ctx context.Context, c *Client, err error, epoch uint64) {
	if c == nil || !impliesBrokenConnection(ctx, err) || !c.pinging.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer c.pinging.Store(false)
		c.reconnectUnlessPingAnswers(c.supervisorCtx, err, epoch)
	}()
}

// reconnectUnlessPingAnswers must not get the context of the failed publish: that may have ended, and a
// ping on it would fail on a healthy connection.
func (c *Client) reconnectUnlessPingAnswers(ctx context.Context, cause error, epoch uint64) {
	c.mu.Lock()
	conn, current := c.current.conn, c.current.epoch
	c.mu.Unlock()
	if conn == nil || current != epoch {
		return
	}
	if runWithClockTimeout(ctx, c.options.clock, c.config.Lifecycle.CloseTimeout, "ping", conn.Ping) == nil {
		return
	}
	_ = c.requestReconnect(cause, epoch)
}

func closeDiscardedProducer(c *Client, producer driver.Producer, epoch uint64, ctx context.Context) {
	if producer == nil {
		return
	}
	c.mu.Lock()
	boundedOnly := c.lifecycleLocked() == lifecycle.Closed || c.connCloseWait != nil
	retired := &retiredConnection{epoch: epoch, producer: producer}
	if !boundedOnly {
		c.retirements = append(c.retirements, retired)
	}
	c.mu.Unlock()
	if boundedOnly {
		// Close can finish (or start closing its connection) while an uncounted
		// core producer build is still at the driver. Its late result has no
		// retirement owner left to retry it; preserve bounded cleanup and
		// logging rather than reopening the client or orphaning a retirement.
		if err := runWithClockTimeout(context.WithoutCancel(ctx), c.options.clock, c.config.Lifecycle.CloseTimeout, "close", producer.Close); err != nil {
			lastResortClientLogger(c).Warn("brokerkit discarded producer close failed", "error", err)
		}
		return
	}
	c.startRetirement(ctx, retired)
	if err, _ := c.joinRetirement(context.WithoutCancel(ctx), retired); err != nil {
		lastResortClientLogger(c).Warn("brokerkit discarded producer close failed", "error", err)
	}
}

// impliesBrokenConnection reports whether a failed publish is a reason to doubt the connection.
//
// A PublishError counts only when a failed message carries a cause the driver
// itself classified transient. PublishError.Kind cannot decide this: it counts an
// unclassified cause as transient, which is a retry hint for the caller and says
// nothing about the connection.
//
// A canceled call that reports that same cancellation is ignored, so a shutdown
// that cancels its publishes does not start a reconnect. Any other error from a
// canceled call still counts, because the connection may have been broken before
// the caller gave up. So does an expired deadline the driver classified transient:
// a broker that stopped confirming is what runs a publish out of time.
func impliesBrokenConnection(ctx context.Context, err error) bool {
	if err == nil || (errors.Is(ctx.Err(), context.Canceled) && errors.Is(err, context.Canceled)) {
		return false
	}
	if kind, classified := driver.Classify(err); !classified || kind != driver.KindTransient {
		return false
	}
	partial, ok := errors.AsType[*driver.PublishError](err)
	return !ok || carriesTransientCause(partial)
}

// carriesTransientCause reports whether any failed message in a batch carries
// an error its driver classified transient.
func carriesTransientCause(partial *driver.PublishError) bool {
	for _, cause := range partial.Failed {
		if kind, classified := driver.Classify(cause); classified && kind == driver.KindTransient {
			return true
		}
	}
	return false
}

func beginPublish(c *Client) {
	c.activePublishes++
}

func endPublish(c *Client) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.activePublishes--
	if c.activePublishes == 0 && c.publishIdle != nil {
		close(c.publishIdle)
		c.publishIdle = nil
	}
}

func driverConfig(cfg Config, logger *slog.Logger) driver.Config {
	result := driver.Config{
		Endpoints:             append([]string(nil), cfg.Broker.Endpoints...),
		ClientID:              cmp.Or(cfg.InstanceID, cfg.Service),
		InstanceID:            cfg.InstanceID,
		RebalanceDrainTimeout: cfg.Lifecycle.RebalanceDrainTimeout,
		ConnectTimeout:        cfg.Broker.ConnectTimeout,
		Logger:                logger,
		DriverOptions:         maps.Clone(cfg.Broker.DriverOptions),
	}
	if cfg.Broker.TLS.Enabled {
		tls := cfg.Broker.TLS
		result.TLS = &tls
	}
	if cfg.Broker.SASL.Mechanism != "" {
		sasl := cfg.Broker.SASL
		result.SASL = &sasl
	}
	return result
}
