package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/lifecycle"
	"github.com/bktrung/brokerkit/internal/retry"
)

var reconnectPolicy = retry.Config{
	InitialInterval: reconnectDriverInitialInterval,
	Multiplier:      2,
	MaxInterval:     reconnectDriverMaxInterval,
}

const (
	// retirementCeiling caps owned failed retirements before reconnect is refused.
	retirementCeiling = 8
	// maxRetirementRetryInterval caps doubling retry backoff.
	maxRetirementRetryInterval = time.Minute
)

var errRetirementsExhausted = errors.New("retirement ceiling reached")

func retireCeilingError(count int) error {
	return fmt.Errorf("brokerkit: %d retired connections failed to close: %w", count, errRetirementsExhausted)
}

func retirementBackoff(retries int, closeTimeout time.Duration) time.Duration {
	d := closeTimeout
	for range retries {
		if d >= maxRetirementRetryInterval/2 {
			return maxRetirementRetryInterval
		}
		d *= 2
	}
	return d
}

func (c *Client) reconnectSupervisor() {
	defer close(c.supervisorDone)
	// The supervisor's own exit ends whatever attempt was in flight, so the
	// wake is released here too, however the loop ended: a cancelled context, a
	// request that arrived after it, or a panic unwinding through reconnectOnce.
	// Every release replaces the channel, so an exit that follows an attempt
	// end releases the waiters that arrived in between rather than closing a
	// channel that is already closed.
	defer func() {
		c.mu.Lock()
		c.finishReconnectLocked(c.supervisorCtx.Err())
		c.mu.Unlock()
	}()
	for {
		select {
		case request := <-c.reconnectRequests:
			// The epoch the request names is the connection the caller wants
			// rebuilt. A swap that happened while the request waited is the
			// answer to it: the caller was released by that swap, and running
			// an attempt now would rebuild a connection nobody holds.
			c.mu.Lock()
			if request.claim != nil {
				if request.claim.released {
					c.mu.Unlock()
					continue
				}
				request.claim.claimed = true
			}
			stale := c.staleClaimLocked(request.epoch)
			c.mu.Unlock()
			if stale {
				c.finishReconnect(nil)
				continue
			}
			observer := c.observer
			var lostAt time.Time
			if observer != nil {
				lostAt = c.options.clock.Now()
				c.observeRecord(PointEvent{
					Kind:          ObserverConnectionLost,
					At:            lostAt,
					ErrorClass:    errorClassOf(request.cause),
					ServerAddress: c.serverAddress,
					ServerPort:    c.serverPort,
				})
			}
			lastResortClientLogger(c).Warn("brokerkit reconnect started", "error", request.cause)
			reconnectErr := c.reconnectOnce(c.supervisorCtx, request.cause)
			if reconnectErr == nil && observer != nil {
				restoredAt := c.options.clock.Now()
				c.observeRecord(PointEvent{
					Kind:          ObserverConnectionRestored,
					At:            restoredAt,
					Downtime:      restoredAt.Sub(lostAt),
					ServerAddress: c.serverAddress,
					ServerPort:    c.serverPort,
				})
			}
			c.finishReconnect(reconnectErr)
		case <-c.supervisorCtx.Done():
			c.mu.Lock()
			c.finishReconnectLocked(c.supervisorCtx.Err())
			c.mu.Unlock()
			return
		}
	}
}

// rebuildAttempt pairs one wake channel with the outcome of the attempt that
// closes it, so consecutive attempts never overwrite each other's error.
type rebuildAttempt struct {
	done chan struct{}
	err  error
}

// wakeLocked returns the wake a waiter parks on, creating it for a client that
// has not released one yet. The zero Client is a shape this package's tests
// build directly, and a nil attempt could not be released.
func (c *Client) wakeLocked() *rebuildAttempt {
	if c.attempt == nil {
		c.attempt = &rebuildAttempt{done: make(chan struct{})}
	}
	return c.attempt
}

// wakeWaitersLocked stores err on the ending attempt, closes its channel, and
// installs a fresh attempt. Caller holds c.mu.
func (c *Client) wakeWaitersLocked(err error) {
	c.attemptErr = err
	ended := c.wakeLocked()
	ended.err = err
	close(ended.done)
	c.attempt = &rebuildAttempt{done: make(chan struct{})}
}

// requestReconnect asks the supervisor to rebuild the connection at epoch.
// Returns nil when the caller should wait on the active rebuild wake.
func (c *Client) requestReconnect(cause error, epoch uint64) error {
	if cause == nil {
		cause = errClientReconnecting
	}
	c.mu.Lock()
	if err := c.admit(workReconnect, 0); err != nil {
		c.mu.Unlock()
		return err
	}
	if c.conn == connReconnecting || c.staleClaimLocked(epoch) {
		// An attempt already owns the client, or the swap has already replaced
		// the connection the caller asked about. Either way a second request
		// would start a second attempt for a change the caller is waiting on.
		c.mu.Unlock()
		return nil
	}
	// The client reports the reconnect from here rather than from the
	// supervisor's receive: the request is in flight from this point, and a
	// runner that starts now must wait for it instead of opening a consumer on
	// the connection this attempt is about to replace.
	c.conn = connReconnecting
	c.mu.Unlock()

	claim := &reconnectClaim{}
	select {
	case c.reconnectRequests <- reconnectRequest{cause: cause, epoch: epoch, claim: claim}:
		// The request is in the channel, and a supervisor still running will
		// serve it. One that is already leaving will not: it cannot be told
		// apart from a request that arrived after its last receive, and a
		// caller left waiting for an attempt that will never run would hold a
		// runner in Reconnecting until its own context ends.
		if err := c.supervisorCtx.Err(); err == nil {
			return nil
		} else {
			c.releaseUnservedRequest(epoch, claim, err)
			return err
		}
	case <-c.supervisorCtx.Done():
		err := c.supervisorCtx.Err()
		c.releaseUnservedRequest(epoch, claim, err)
		return err
	}
}

// releaseUnservedRequest undoes the reconnect claim a request that no
// supervisor will serve recorded, and releases the callers waiting on it. The
// claim guards against a supervisor that already received the request and
// started reconnectOnce, and the epoch guards against a swap that replaced the
// connection since the request was made.
func (c *Client) releaseUnservedRequest(epoch uint64, claim *reconnectClaim, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if claim != nil {
		if claim.claimed {
			return
		}
		claim.released = true
	}
	if c.staleClaimLocked(epoch) {
		return
	}
	c.finishReconnectLocked(err)
}

func (c *Client) finishReconnect(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.finishReconnectLocked(err)
}

// finishReconnectLocked clears connReconnecting and wakes waiters. Caller holds c.mu.
func (c *Client) finishReconnectLocked(err error) {
	c.conn = connLive
	c.wakeWaitersLocked(err)
}

// reconnectRefusedAtCeiling latches reconnectErr and returns it once failed
// retirements reach retirementCeiling.
func (c *Client) reconnectRefusedAtCeiling() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.retirements) < retirementCeiling {
		return nil
	}
	c.reconnectErr = retireCeilingError(len(c.retirements))
	return c.reconnectErr
}

func (c *Client) reconnectOnce(ctx context.Context, cause error) error {
	c.abandonRunners(ctx)
	if err := c.publishQuiescence(ctx, nil); err != nil {
		return err
	}

	c.mu.Lock()
	oldConn := c.current.conn
	oldEpoch := c.current.epoch
	oldProducer := c.producerHandle
	c.mu.Unlock()

	for attempt := 1; ; attempt++ {
		if err := c.reconnectRefusedAtCeiling(); err != nil {
			if logger := configuredClientLogger(c); logger != nil {
				logger.Error("brokerkit reconnect refused: retirement ceiling reached", "error", err)
			}
			return err
		}
		delay := retry.FullJitter(reconnectPolicy.DelayFor(attempt), c.reconnectSample())
		if err := c.options.clock.Sleep(ctx, delay); err != nil {
			return err
		}
		connection, err := c.options.driver.Open(ctx, driverConfig(c.config, c.options.logger))
		if err == nil {
			if connection == nil {
				err = errors.New("reconnect returned no connection")
			} else {
				capabilities := connection.Capabilities()
				effective := capabilities
				if c.options.strictPortability {
					effective = effective.Strict()
				}
				err = c.ensurePublisherTopologyOn(ctx, connection, effective)
				if err == nil {
					err = c.ensureSubscriptionTopologiesOn(ctx, connection, effective)
				}
				if err == nil {
					c.mu.Lock()
					if c.lifecycleLocked() != lifecycle.Ready {
						c.mu.Unlock()
						c.closeOrRetain(ctx, &retiredConnection{conn: connection})
						return errors.New("brokerkit: client is closing")
					}
					// The connection and the number of its incarnation are
					// installed as one value here, inside this one critical
					// section, so a reader that holds mu sees the new connection
					// with the new number and never the old one with it, and a
					// waiter parked on the old incarnation is released with the
					// number of the connection that replaced it.
					c.current = currentConnection{conn: connection, epoch: c.current.epoch + 1}
					c.effective = effective
					c.limits = limitsFor(c.options.driver.Name(), connection.BrokerInfo(), effective)
					c.reconnectErr = nil
					c.producerHandle = nil
					c.wakeWaitersLocked(nil)
					c.mu.Unlock()
					c.retireConnection(ctx, oldProducer, oldConn, oldEpoch)
					return nil
				}
			}
		}
		if connection != nil {
			c.closeOrRetain(ctx, &retiredConnection{conn: connection})
		}
		if err == nil {
			err = errors.New("brokerkit: reconnect returned no connection")
		}
		kind, classified := driver.Classify(err)
		if classified && kind != driver.KindTransient {
			c.mu.Lock()
			c.reconnectErr = err
			c.mu.Unlock()
			if logger := configuredClientLogger(c); logger != nil {
				logger.Error("brokerkit fatal reconnect failure", "error", err)
			}
			return err
		}
		if c.config.Broker.MaxReconnectAttempts > 0 && attempt >= c.config.Broker.MaxReconnectAttempts {
			reconnectErr := &driver.Error{
				Driver: c.options.driver.Name(),
				Op:     "reconnect",
				K:      driver.KindFatal,
				Err:    fmt.Errorf("reconnect attempts exhausted after %d attempt(s): %w", attempt, err),
			}
			c.mu.Lock()
			c.reconnectErr = reconnectErr
			c.mu.Unlock()
			if logger := configuredClientLogger(c); logger != nil {
				logger.Error("brokerkit reconnect attempts exhausted", "error", reconnectErr)
			}
			return reconnectErr
		}
	}
}

// awaitRebuild optionally requests a reconnect for epoch and waits on the
// rebuild wake until it ends, ctx cancels, or drain closes.
func (c *Client) awaitRebuild(ctx context.Context, cause error, epoch uint64, drain <-chan struct{}) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	attempt := c.wakeLocked()
	reconnecting := c.conn == connReconnecting
	if epoch == 0 {
		// A caller with no incarnation of its own holds the current one: the
		// change it is waiting for is the next swap, which is what a caller
		// that only needs the connection to be live waits for.
		epoch = c.current.epoch
	}
	ask := cause != nil && !reconnecting && !c.staleClaimLocked(epoch)
	c.mu.Unlock()
	if ask {
		// A rebuild abandons every runner on the client. A runner whose Drain
		// started while its consumer release was failing arrives here with a
		// cause but no use for a new connection, so it leaves without asking.
		select {
		case <-drain:
			return errRunnerDraining
		default:
		}
		if err := c.requestReconnect(cause, epoch); err != nil {
			return err
		}
	}
	// A wait parks only where something will release it. An attempt in flight
	// releases the wake captured here, and a request this call sends is served
	// by the attempt it starts or dropped by the swap that answered it. With
	// neither, nothing would ever release the park, so the state is read
	// instead: that is a caller arriving after the change it would have waited
	// for has already happened.
	var attemptErr error
	waited := reconnecting || ask
	if waited {
		select {
		case <-attempt.done:
			attemptErr = attempt.err
		case <-ctx.Done():
			return ctx.Err()
		case <-drain:
			return errRunnerDraining
		}
	}
	c.mu.Lock()
	moved := c.staleClaimLocked(epoch)
	state := c.connStateLocked()
	life := c.lifecycleLocked()
	if !waited {
		attemptErr = c.attemptErr
	}
	reconnectErr := c.reconnectErr
	c.mu.Unlock()
	switch {
	case moved:
		return nil
	case state == connFailed:
		return reconnectErr
	case attemptErr != nil:
		// The attempt ended without replacing the connection, so its own
		// outcome is what the caller gets: a fatal failure, an exhausted
		// budget, or the cancellation that ended the attempt.
		return attemptErr
	case life != lifecycle.Ready:
		return errRunnerDraining
	case cause != nil:
		return cause
	default:
		return nil
	}
}

// claimReplaced reports whether the connection a caller captured has been
// replaced. It is staleClaimLocked under the lock, for a caller that reads it
// as a decision of its own rather than as part of a client critical section.
func (c *Client) claimReplaced(epoch uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.staleClaimLocked(epoch)
}

func (c *Client) reconnectSample() float64 {
	if c.reconnectRandom != nil {
		return c.reconnectRandom()
	}
	return rand.Float64() //nolint:gosec // jitter needs a fast non-cryptographic sample
}

// abandonRunners hands every runner to the attempt that is replacing the
// connection and gives back the deliveries they hold unsettled. A failed
// Release is logged and the abandon continues: the connection is being
// replaced because it may be broken, so its teardown calls can fail for the
// same reason, and every other step that retires that connection is already
// logged and continued. Aborting instead would strand the runners already
// cancelled on a client that stays healthy and leave the rest un-abandoned. A
// consumer left open by its failed Release is kept on the client with the
// connection it was opened on, and the swap retries that release before it
// closes that connection.
func (c *Client) abandonRunners(ctx context.Context) {
	c.mu.Lock()
	runners := make([]*Runner, 0, len(c.runners))
	for runner := range c.runners {
		runners = append(runners, runner)
	}
	c.mu.Unlock()
	for _, runner := range runners {
		if err := runner.abandonForReconnect(ctx); err != nil {
			lastResortClientLogger(c).Warn("brokerkit subscription release failed during reconnect", "subscription", runner.subscription.Name, "error", err)
		}
	}
}

// ensureSubscriptionTopologiesOn replays every subscription topology on conn
// before swap so in-flight handlers route retry/DLQ copies properly.
const topologyReplayConcurrency = 4

func (c *Client) ensureSubscriptionTopologiesOn(ctx context.Context, conn driver.Conn, effective driver.Capabilities) error {
	c.mu.Lock()
	runners := make([]*Runner, 0, len(c.runners))
	for runner := range c.runners {
		runners = append(runners, runner)
	}
	source := c.source
	c.mu.Unlock()
	if len(runners) == 0 {
		return nil
	}
	admin := conn.Admin()
	if admin == nil {
		return errors.New("brokerkit: consumer topology requires driver admin")
	}
	policy := c.topologyPolicy()
	replayCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	slots := make(chan struct{}, topologyReplayConcurrency)
	var (
		mu      sync.Mutex
		failed  error
		running sync.WaitGroup
	)
	stopped := func() bool {
		mu.Lock()
		defer mu.Unlock()
		return failed != nil
	}
	for _, runner := range runners {
		// The slot is taken before the stop is read, so a replay that has been
		// granted capacity never starts after the attempt gave up.
		slots <- struct{}{}
		if stopped() {
			<-slots
			break
		}
		running.Go(func() {
			defer func() { <-slots }()
			spec := subscriptionTopologySpecs(effective, source, runner.subscription)
			spec.Policy = policy
			if _, err := admin.EnsureTopology(replayCtx, spec); err != nil {
				if kind, classified := driver.Classify(err); classified && kind != driver.KindTransient {
					lastResortClientLogger(c).Warn("brokerkit subscription topology replay refused during reconnect", "subscription", runner.subscription.Name, "error", err)
					return
				}
				mu.Lock()
				if failed == nil {
					failed = fmt.Errorf("brokerkit: ensure subscription %s topology: %w", runner.subscription.Name, err)
				}
				mu.Unlock()
				cancel()
			}
		})
	}
	running.Wait()
	mu.Lock()
	defer mu.Unlock()
	return failed
}

// retiredConnection stays owned until teardown succeeds. Guarded by c.mu.
type retiredConnection struct {
	epoch    uint64
	producer driver.Producer
	conn     driver.Conn
	attempt  *retirementAttempt
	err      error
	retries  int
	retryAt  time.Time
}

// retirementAttempt broadcasts actual driver completion so timed-out callers
// can rejoin the same attempt. Guarded by c.mu.
type retirementAttempt struct {
	done      chan struct{}
	err       error
	cancel    context.CancelFunc
	accounted bool
}

// retirementWakeLocked sends a non-blocking wake to retirementRetryLoop. Caller holds c.mu.
func (c *Client) retirementWakeLocked() {
	if c.retirementWake == nil {
		c.retirementWake = make(chan struct{}, 1)
	}
	select {
	case c.retirementWake <- struct{}{}:
	default:
	}
}

// retirementRetryLoop retries failed retirements while the client is Ready,
// including in the failed connection state. It exits when supervisorCtx cancels
// at the start of Close, handing ownership to closeRetirements.
func (c *Client) retirementRetryLoop() {
	defer close(c.retirementLoopDone)
	ctx := c.supervisorCtx
	for {
		if ctx.Err() != nil {
			return
		}
		c.reapRetirements()
		c.mu.Lock()
		if c.lifecycleLocked() != lifecycle.Ready {
			c.mu.Unlock()
			return
		}
		if c.retirementWake == nil {
			c.retirementWake = make(chan struct{}, 1)
		}
		wake := c.retirementWake
		now := c.options.clock.Now()
		var wait time.Duration
		scheduled := false
		for _, entry := range c.retirements {
			if entry.attempt != nil || entry.retryAt.IsZero() {
				continue
			}
			if !now.Before(entry.retryAt) {
				entry.retries++
				entry.retryAt = time.Time{}
				c.startRetirementLocked(context.WithoutCancel(ctx), entry)
				continue
			}
			if d := entry.retryAt.Sub(now); !scheduled || d < wait {
				wait, scheduled = d, true
			}
		}
		c.mu.Unlock()

		if !scheduled {
			select {
			case <-wake:
			case <-ctx.Done():
				return
			}
			continue
		}
		timer := c.options.clock.Timer(wait)
		select {
		case <-timer.C:
		case <-wake:
		case <-ctx.Done():
			timer.Stop()
			return
		}
		timer.Stop()
	}
}

// closeOrRetain owns one teardown of a connection or producer the client gave
// up on and, when it fails, leaves the entry for the retry loop.
func (c *Client) closeOrRetain(ctx context.Context, retired *retiredConnection) {
	c.mu.Lock()
	c.retirements = append(c.retirements, retired)
	c.retirementWakeLocked()
	c.mu.Unlock()
	c.startRetirement(context.WithoutCancel(ctx), retired)
	if err, _ := c.joinRetirement(context.WithoutCancel(ctx), retired); err != nil {
		lastResortClientLogger(c).Warn("brokerkit retired teardown failed", "epoch", retired.epoch, "error", err)
	}
}

func (c *Client) retireConnection(ctx context.Context, producer driver.Producer, oldConn driver.Conn, oldEpoch uint64) {
	c.reapRetirements()
	c.mu.Lock()
	if !c.staleClaimLocked(oldEpoch) {
		c.mu.Unlock()
		return
	}
	retired := &retiredConnection{epoch: oldEpoch, producer: producer, conn: oldConn}
	c.retirements = append(c.retirements, retired)
	c.retirementWakeLocked()
	c.mu.Unlock()
	c.startRetirement(context.WithoutCancel(ctx), retired)
	// The replacement is installed but publishes stay refused until reconnect
	// returns. Bound the whole attempt so a dead old broker cannot keep the
	// healthy replacement unavailable; its unfinished teardown remains owned.
	err, _ := c.joinRetirement(context.WithoutCancel(ctx), retired)
	if err != nil {
		lastResortClientLogger(c).Warn("brokerkit retired teardown failed", "epoch", oldEpoch, "error", err)
	}
}

func (c *Client) startRetirement(ctx context.Context, retired *retiredConnection) {
	c.mu.Lock()
	c.startRetirementLocked(ctx, retired)
	c.mu.Unlock()
}

func (c *Client) startRetirementLocked(ctx context.Context, retired *retiredConnection) {
	if retired.attempt != nil || !slices.Contains(c.retirements, retired) {
		return
	}
	closeCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	attempt := &retirementAttempt{done: make(chan struct{}), cancel: cancel}
	retired.attempt = attempt
	go func() {
		err := c.teardownRetirement(closeCtx, retired)
		cancel()
		c.mu.Lock()
		attempt.err = err
		close(attempt.done)
		c.retirementWakeLocked()
		c.mu.Unlock()
	}()
}

func (c *Client) teardownRetirement(ctx context.Context, retired *retiredConnection) error {
	c.mu.Lock()
	producer, conn := retired.producer, retired.conn
	c.mu.Unlock()

	if producer != nil {
		if err := producer.Close(ctx); err != nil {
			return err
		}
		c.mu.Lock()
		retired.producer = nil
		c.mu.Unlock()
	}
	if conn == nil {
		return nil
	}
	if retired.epoch != 0 {
		// A discarded producer can finish its bounded wait while raw Close
		// remains at the driver. If a reconnect swaps its parent in between,
		// the old parent's teardown must join that producer before Conn.Close.
		c.mu.Lock()
		discarded := make([]*retiredConnection, 0)
		for _, entry := range c.retirements {
			if entry != retired && entry.epoch == retired.epoch && entry.conn == nil {
				discarded = append(discarded, entry)
			}
		}
		c.mu.Unlock()
		for _, entry := range discarded {
			c.mu.Lock()
			unstarted := entry.attempt == nil && entry.err == nil && entry.producer != nil
			c.mu.Unlock()
			if unstarted {
				c.startRetirement(ctx, entry)
			}
			if err, _ := c.joinRetirement(ctx, entry); err != nil {
				return err
			}
		}
		if err := c.retireKeptConsumers(ctx, retired.epoch); err != nil {
			return err
		}
	}
	if err := conn.Close(ctx); err != nil {
		return err
	}
	c.mu.Lock()
	retired.conn = nil
	c.mu.Unlock()
	return nil
}

func (c *Client) completeRetirement(retired *retiredConnection, attempt *retirementAttempt) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	// A publisher and reaper may both observe this completion. If Close has
	// acknowledged its failure and installed a retry before the older reader
	// arrives here, that reader must not clear the newer running attempt.
	if retired.attempt == attempt {
		retired.attempt = nil
		retired.err = attempt.err
		if attempt.err == nil {
			retired.retryAt = time.Time{}
			c.retirements = slices.DeleteFunc(c.retirements, func(entry *retiredConnection) bool {
				return entry == retired
			})
		} else if !attempt.accounted {
			// Record the failure once per attempt. A second reader of the same
			// attempt must not schedule another retry, or the count of
			// completed attempts would grow without an attempt.
			attempt.accounted = true
			retired.retryAt = c.options.clock.Now().Add(retirementBackoff(retired.retries, c.config.Lifecycle.CloseTimeout))
			// Wake the loop where the retry is scheduled. The attempt's own
			// goroutine also wakes, but only after it closes done; a watcher
			// that acknowledges the failure in between can leave the loop
			// blocked on a view that predates this retry.
			c.retirementWakeLocked()
		}
	}
	return attempt.err
}

func (c *Client) joinRetirement(ctx context.Context, retired *retiredConnection) (error, bool) {
	c.mu.Lock()
	attempt := retired.attempt
	lastErr := retired.err
	c.mu.Unlock()
	if attempt == nil {
		return lastErr, true
	}
	// The timeout cancels the driver's detached context, but cannot declare
	// its raw call finished. Close may arrive after this wait expires and
	// before the driver returns; it must join done instead of starting again.
	err := runWithClockTimeout(ctx, c.options.clock, c.config.Lifecycle.CloseTimeout, "retired teardown", func(waitCtx context.Context) error {
		select {
		case <-attempt.done:
			return nil
		case <-waitCtx.Done():
			return waitCtx.Err()
		}
	})
	attempt.cancel()
	select {
	case <-attempt.done:
		return c.completeRetirement(retired, attempt), true
	default:
		return err, false
	}
}

// reapRetirements only acknowledges actual completion. A publisher may remove
// its completed producer while the supervisor is walking the registry, so use
// a pointer snapshot rather than indices that shift after that removal.
func (c *Client) reapRetirements() {
	c.mu.Lock()
	retirements := slices.Clone(c.retirements)
	c.mu.Unlock()
	for _, retired := range retirements {
		c.mu.Lock()
		attempt := retired.attempt
		c.mu.Unlock()
		if attempt == nil {
			continue
		}
		select {
		case <-attempt.done:
			if err := c.completeRetirement(retired, attempt); err != nil {
				lastResortClientLogger(c).Warn("brokerkit retired teardown failed", "epoch", retired.epoch, "error", err)
			}
		default:
		}
	}
}

func (c *Client) closeRetirements(ctx context.Context) error {
	for {
		c.mu.Lock()
		if len(c.retirements) == 0 {
			c.mu.Unlock()
			return nil
		}
		retired := c.retirements[0]
		pending := retired.attempt != nil
		c.mu.Unlock()
		// The supervisor has exited, so it can no longer read this attempt's
		// result. A timeout leaves the same attempt for the next Close; a
		// returned error permits one new attempt, never an unbounded loop.
		if pending {
			err, resolved := c.joinRetirement(ctx, retired)
			if !resolved {
				return err
			}
			if err == nil {
				continue
			}
		}
		c.startRetirement(context.WithoutCancel(ctx), retired)
		err, _ := c.joinRetirement(ctx, retired)
		if err != nil {
			return err
		}
	}
}

// abandonForReconnect marks the runner Reconnecting, notifies its owner,
// cancels the generation, and joins or runs the consumer release.
func (r *Runner) abandonForReconnect(ctx context.Context) error {
	r.mu.Lock()
	if r.lifecycle != nil && r.lifecycle.State() == lifecycle.Failed {
		r.mu.Unlock()
		return releaseRunnerConsumer(r, ctx)
	}
	if r.lifecycle != nil && r.lifecycle.State() == lifecycle.Ready {
		_ = r.lifecycle.Transition(lifecycle.Reconnecting)
	}
	// The owner is told before the generation is cancelled and before the
	// consumer is released: the generation ends because of this call, so the
	// record has to exist by the time its owner reads it. The owner reads its
	// events and never blocks on a broker call, so this report cannot be
	// waiting on an attempt the supervisor has not started yet.
	events, done := r.events, r.done
	cancel := r.cancel
	r.mu.Unlock()
	if events != nil {
		select {
		case events <- runnerEvent{kind: runnerEventAbandon}:
		case <-done:
		}
	}
	if cancel != nil {
		cancel()
	}
	return releaseRunnerConsumer(r, ctx)
}

func (c *Client) reconnectingError(op string) error {
	return &driver.Error{Driver: c.options.driver.Name(), Op: op, K: driver.KindTransient, Err: errClientReconnecting}
}

func (c *Client) isReconnecting() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn == connReconnecting
}

func (r *Runner) transitionToReconnecting() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lifecycle != nil && r.lifecycle.State() == lifecycle.Ready {
		_ = r.lifecycle.Transition(lifecycle.Reconnecting)
	}
}

// drainAfterRun waits for in-flight deliveries within DrainTimeout and stops
// or releases the consumer within CloseTimeout. On wait timeout, release runs
// on a detached context so redelivery still occurs.
func (r *Runner) drainAfterRun(runCtx context.Context) error {
	shutdownCtx := runnerSettlementContext(r, runCtx)
	machine := r.lifecycle
	if machine != nil {
		switch machine.State() {
		case lifecycle.Ready, lifecycle.Reconnecting:
			if err := machine.Transition(lifecycle.Draining); err != nil {
				return err
			}
		case lifecycle.Draining, lifecycle.Failed:
		default:
			return fmt.Errorf("brokerkit: runner cannot drain from lifecycle state %s", machine.State())
		}
	}
	phaseClock := r.client.options.clock
	drainTimeout := r.client.config.Lifecycle.DrainTimeout
	if waitErr := runWithClockTimeout(shutdownCtx, phaseClock, drainTimeout, "drain", r.inflight.WaitZero); waitErr != nil {
		releaseErr := stopRunnerConsumer(r, context.WithoutCancel(shutdownCtx))
		if machine != nil {
			if err := machine.Transition(lifecycle.Aborted); err != nil {
				return errors.Join(waitErr, releaseErr, err)
			}
		}
		return errors.Join(waitErr, releaseErr)
	}
	if releaseErr := stopRunnerConsumer(r, shutdownCtx); releaseErr != nil {
		if machine != nil {
			if err := machine.Transition(lifecycle.Aborted); err != nil {
				return errors.Join(releaseErr, err)
			}
		}
		return releaseErr
	}
	if machine == nil || machine.State() == lifecycle.Failed {
		return nil
	}
	return machine.Transition(lifecycle.Closed)
}
