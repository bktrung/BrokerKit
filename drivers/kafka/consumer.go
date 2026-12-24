package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

type partitionKey struct {
	destination string
	partition   int32
}

// consumer delivers at most one unsettled record per partition; settlers holds it. unsettled
// counts the admission slots in use per destination and admitted is their sum. A requeued record
// keeps the slot of the delivery it repeats, and requeued counts those records, so whatever
// drops one must release its slot.
//
// pending holds records franz-go has already handed over and will not offer again. Every event
// that can make a refused head admissible must hand it off or wake the poll loop.
type consumer struct {
	conn             *conn
	client           *kgo.Client
	cfg              driver.ConsumerConfig
	group            string
	instanceID       string
	staticMembership bool
	synthesizedGroup bool
	destinations     []string
	budgets          map[string]int
	messages         chan driver.InboundMessage
	errors           chan error
	errorsMu         sync.Mutex
	errorsClosed     bool
	pollCtx          context.Context
	cancelPoll       context.CancelFunc
	pollDone         chan struct{}
	stopDone         chan struct{}
	userPaused       map[string]bool
	unsettled        map[string]int
	admitted         int
	// partitionPauses is the only source of partition fetch pauses. Read-ahead and head-hold
	// share one set so that releasing one reason cannot reopen a partition still held for the
	// other.
	partitionPauses         map[partitionKey]partitionPauseSet
	pending                 map[partitionKey][]*kgo.Record
	heldUntil               map[partitionKey]time.Time
	flushKeys               []partitionKey
	lastAdmitted            partitionKey
	settlers                map[partitionKey]*settler // the one unsettled delivery each partition may have
	trackers                map[partitionKey]*ackTracker
	owned                   map[partitionKey]bool
	warned                  map[string]bool
	requeued                map[partitionKey]int
	settlerCh               chan struct{}
	rebalanceDrainTimeout   time.Duration
	clock                   clock.Clock
	headTimer               clock.Timer
	headTimerSet            bool
	headTimerDue            time.Time
	headTimerChanged        chan struct{}
	committer               offsetCommitter
	commitFn                commitSender
	beforeRequeueCompletion func() // test seam; must not wait on c.mu while held
	backlogMu               sync.Mutex
	backlogProbeToken       chan struct{}
	backlogClient           *kgo.Client
	backlogPartitions       map[string][]int32
	// Lock order: assignmentMu -> deliveryMu -> c.mu.
	//
	// assignmentMu keeps Release and the rebalance callbacks from interleaving partition by
	// partition. deliveryMu covers admission through the send on messages, so teardown cannot
	// close the channel under a sender.
	assignmentMu      sync.Mutex
	deliveryMu        sync.Mutex
	mu                sync.Mutex
	draining          bool
	stopped           bool
	pollCancel        context.CancelFunc
	pollWakePending   bool
	leaveRequested    atomic.Bool
	leaveCtx          context.Context // never cancelled: the leave outlives the poll loop and its callers
	leaveFn           func(context.Context) error
	leaveStatic       func(ctx context.Context, group, instanceID string) error
	leaveDynamic      func(ctx context.Context) error
	leaveErr          error // written before leaveDone closes
	leaveDone         chan struct{}
	forwarderStopC    chan struct{}
	forwarderStopOnce sync.Once
}

var (
	errExclusiveConsumer = errors.New("exclusive consumer conflict")

	_ driver.Consumer = (*consumer)(nil)
	_ driver.Settler  = (*settler)(nil)
)

func newConsumer(ctx context.Context, connection *conn, cfg driver.ConsumerConfig) (*consumer, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("consumer", driver.KindTransient, err)
	}
	if err := connection.admissionError("consumer"); err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, len(cfg.Destinations))
	for _, destination := range cfg.Destinations {
		if _, exists := seen[destination]; exists {
			return nil, classify("consumer", driver.KindFatal, fmt.Errorf("duplicate destination %q", destination))
		}
		seen[destination] = struct{}{}
	}

	group := cfg.Group
	synthesized := false
	if group == "" {
		var err error
		if group, err = newConsumerGroup(); err != nil {
			return nil, classify("consumer", driver.KindFatal, err)
		}
		synthesized = true
	}
	parsedOpts, err := connection.effectiveOptions()
	if err != nil {
		return nil, classify("consumer", driver.KindFatal, err)
	}
	drainTimeout := connection.rebalanceDrainTimeout
	if drainTimeout == 0 {
		drainTimeout = defaultKafkaRebalanceDrainTimeout
	}
	// The revoke wait holds the whole group's rebalance open. Refuse a wait that does not fit
	// the group timeouts here, not as a lost assignment on the first rebalance.
	if err := validateDrainTimeout(parsedOpts, drainTimeout); err != nil {
		return nil, classify("consumer", driver.KindFatal, err)
	}

	pollCtx, cancelPoll := context.WithCancel(context.Background())
	c := &consumer{
		conn:                  connection,
		cfg:                   cfg,
		group:                 group,
		instanceID:            connection.instanceID,
		staticMembership:      parsedOpts.staticMembership,
		synthesizedGroup:      synthesized,
		destinations:          append([]string(nil), cfg.Destinations...),
		budgets:               make(map[string]int, len(cfg.Destinations)),
		messages:              make(chan driver.InboundMessage, totalPrefetch(cfg)),
		errors:                make(chan error, 8),
		pollCtx:               pollCtx,
		cancelPoll:            cancelPoll,
		pollDone:              make(chan struct{}),
		stopDone:              make(chan struct{}),
		leaveCtx:              context.Background(),
		leaveDone:             make(chan struct{}),
		forwarderStopC:        make(chan struct{}),
		userPaused:            make(map[string]bool, len(cfg.Destinations)),
		unsettled:             make(map[string]int, len(cfg.Destinations)),
		partitionPauses:       make(map[partitionKey]partitionPauseSet),
		pending:               make(map[partitionKey][]*kgo.Record),
		heldUntil:             make(map[partitionKey]time.Time),
		settlers:              make(map[partitionKey]*settler),
		trackers:              make(map[partitionKey]*ackTracker),
		owned:                 make(map[partitionKey]bool),
		warned:                make(map[string]bool),
		settlerCh:             make(chan struct{}, 1),
		rebalanceDrainTimeout: drainTimeout,
		requeued:              make(map[partitionKey]int),
		clock:                 clock.NewReal(),
		headTimerChanged:      make(chan struct{}, 1),
		backlogProbeToken:     make(chan struct{}, 1),
	}
	c.leaveFn = c.leaveGroup
	c.commitFn = c.sendCommits
	for index, destination := range cfg.Destinations {
		c.budgets[destination] = cfg.DestinationPrefetch(index)
	}

	opts := buildConsumerClientOpts(connection, parsedOpts, cfg, group, c)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		cancelPoll()
		return nil, classify("consumer", driver.KindFatal, err)
	}
	// kgo.NewClient already started the group goroutines, and onPartitionsAssigned reads
	// c.client under this lock.
	c.mu.Lock()
	c.client = client
	c.mu.Unlock()
	reserved := false
	defer func() {
		if !reserved {
			cancelPoll()
			client.Close()
		}
	}()
	c.leaveStatic = func(ctx context.Context, group, instanceID string) error {
		// Stop this member's group loop first, then remove the member by instance ID.
		// LeaveGroupContext is the only call that stops the loop without closing the client, and
		// for a static member it normally sends no LeaveGroup request, so the admin call does
		// the removal. In the other order the loop can re-join with the same instance ID and
		// hold the partitions while nothing polls them.
		//
		// If the stop fails, do not send the admin leave anyway, for the same reason. The broker
		// then expires the member on its session timeout, and the caller sees the error.
		if err := client.LeaveGroupContext(ctx); err != nil {
			return err
		}
		responses, err := kadm.NewClient(connection.client).LeaveGroup(ctx, kadm.LeaveGroup(group).InstanceIDs(instanceID))
		if err != nil {
			return err
		}
		return responses.Error()
	}
	c.leaveDynamic = func(ctx context.Context) error {
		return c.client.LeaveGroupContext(ctx)
	}
	if err := connection.reserveConsumer(c); err != nil {
		if errors.Is(err, errConnClosing) {
			return nil, classify("consumer", driver.KindTransient, err)
		}
		return nil, classify("consumer", driver.KindFatal, err)
	}
	reserved = true
	go c.headHoldLoop()
	//nolint:contextcheck // consumer-owned cancellation context
	go c.poll(pollCtx)
	return c, nil
}

// Messages returns the channel of delivered messages. Closes when Stop or Release completes.
func (c *consumer) Messages() <-chan driver.InboundMessage { return c.messages }

// Errors returns asynchronous consumer errors. Closes when Stop or Release completes.
func (c *consumer) Errors() <-chan error { return c.errors }

// Pause pauses delivery from the listed topics (or all subscribed topics when empty).
func (c *consumer) Pause(destinations ...string) error {
	return c.setUserPaused(destinations, true)
}

// Resume resumes delivery from the listed topics (or all subscribed topics when empty).
func (c *consumer) Resume(destinations ...string) error {
	return c.setUserPaused(destinations, false)
}

func (c *consumer) setUserPaused(destinations []string, paused bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped {
		return classify("consumer", driver.KindFatal, errors.New("consumer stopped"))
	}
	if c.draining {
		return classify("consumer", driver.KindFatal, errors.New("consumer draining"))
	}
	if len(destinations) == 0 {
		destinations = c.destinations
	}
	for _, destination := range destinations {
		if _, ok := c.budgets[destination]; !ok {
			return classify("consumer", driver.KindNotFound, driver.ErrDestinationMissing)
		}
	}
	for _, destination := range destinations {
		if paused {
			c.userPaused[destination] = true
			c.client.PauseFetchTopics(destination)
		} else {
			delete(c.userPaused, destination)
			c.client.ResumeFetchTopics(destination)
			c.wakePollLocked()
		}
	}
	if !paused {
		c.wakePollLocked()
	}
	return nil
}

// Lag returns the lag per subscribed topic, summed over all partitions. It is the whole group's
// lag, not only this member's share.
func (c *consumer) Lag(ctx context.Context) (map[string]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("lag", driver.KindTransient, err)
	}
	if !c.effectiveCapabilities().LagQueryable {
		return nil, classify("lag", driver.KindFatal, driver.ErrUnsupported)
	}
	snapshot, err := c.readKafkaOffsetSnapshot(ctx, "lag")
	if err != nil {
		return nil, err
	}
	lag, _, err := snapshot.lagAndProbes("lag")
	if err != nil {
		return nil, err
	}
	return lag, nil
}

func classifyKafkaOffsetError(operation string, err error) error {
	kind := kafkaErrorKind(err)
	if kind == driver.KindNotFound {
		err = errors.Join(driver.ErrDestinationMissing, err)
	}
	return classify(operation, kind, err)
}

func listKafkaOffsets(ctx context.Context, clk clock.Clock, list func(context.Context) (kadm.ListedOffsets, error)) (kadm.ListedOffsets, error) {
	return listKafkaOffsetsWithTimeout(ctx, clk, 10*time.Second, list)
}

func listKafkaOffsetsWithTimeout(ctx context.Context, clk clock.Clock, maxWait time.Duration, list func(context.Context) (kadm.ListedOffsets, error)) (kadm.ListedOffsets, error) {
	retryCtx, cancel := context.WithTimeout(ctx, maxWait)
	defer cancel()
	for {
		offsets, err := list(retryCtx)
		if err == nil {
			err = offsets.Error()
		}
		if err == nil || (!errors.Is(err, kerr.UnknownTopicOrPartition) && !errors.Is(err, kerr.UnknownTopicID)) {
			return offsets, err
		}
		timer := clk.Timer(50 * time.Millisecond)
		select {
		case <-retryCtx.Done():
			timer.Stop()
			if ctx.Err() != nil {
				return offsets, ctx.Err()
			}
			return offsets, err
		case <-timer.C:
		}
	}
}

var _ driver.Pauser = (*consumer)(nil)

func (c *consumer) effectiveCapabilities() driver.Capabilities {
	if c.cfg.Effective == nil {
		return c.conn.caps
	}
	return *c.cfg.Effective
}

func (c *conn) reserveConsumer(csm *consumer) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing || c.closed {
		return errConnClosing
	}
	if c.consumers == nil {
		c.consumers = make(map[*consumer]struct{})
	}
	// The conflict check and the insert share one critical section. Otherwise two constructors
	// could both read the registry before either adds its exclusive claim.
	for active := range c.consumers {
		if csm.cfg.Ordering != driver.OrderingKey && active.cfg.Ordering != driver.OrderingKey {
			continue
		}
		if csm.cfg.Group != "" && active.cfg.Group != "" && csm.cfg.Group != active.cfg.Group {
			continue
		}
		for _, destination := range csm.destinations {
			if slices.Contains(active.destinations, destination) {
				return fmt.Errorf("%w on destination %q", errExclusiveConsumer, destination)
			}
		}
	}
	c.consumers[csm] = struct{}{}
	return nil
}

func (c *conn) removeConsumer(csm *consumer) {
	c.mu.Lock()
	delete(c.consumers, csm)
	c.mu.Unlock()
}

func (c *consumer) sendError(err error) {
	if err == nil {
		return
	}
	kind, classified := driver.Classify(err)
	c.errorsMu.Lock()
	defer c.errorsMu.Unlock()
	if c.errorsClosed {
		return
	}
	if classified && (kind == driver.KindFatal || kind == driver.KindNotFound || kind == driver.KindTooLarge || kind == driver.KindPermission) {
		select {
		case c.errors <- err:
			return
		default:
		}
		// Evict the oldest error to make room, unless it is fatal and the new one is not: the
		// core fails the subscription only on a fatal error, so a lesser one must not push it
		// out.
		select {
		case evicted := <-c.errors:
			if evictedKind, ok := driver.Classify(evicted); ok && evictedKind == driver.KindFatal && kind != driver.KindFatal {
				err = evicted
			}
		default:
		}
	}
	select {
	case c.errors <- err:
	default:
	}
}
