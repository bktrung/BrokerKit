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
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

type partitionKey struct {
	destination string
	partition   int32
}

// consumer hands out records of the partitions it owns, within the ordering and the budgets.
//
// A delivery holds one slot from its hand-out until it is settled or lost. unsettled counts slots per
// destination and admitted is their sum. A requeue gives the slot back, and the record takes a new one
// when it is handed out again. Every event that can make a record admissible ends in an admission call:
// a fetch, a settlement, a stored position, the end of a hold, and a resume by the user.
type consumer struct {
	conn                  *conn
	client                *kgo.Client
	cfg                   driver.ConsumerConfig
	group                 string
	instanceID            string
	staticMembership      bool
	synthesizedGroup      bool
	destinations          []string
	budgets               map[string]int
	rules                 windowRules
	messages              chan driver.InboundMessage
	errors                chan error
	errorsMu              sync.Mutex
	errorsClosed          bool
	pollCtx               context.Context
	cancelPoll            context.CancelFunc
	pollDone              chan struct{}
	stopDone              chan struct{}
	settlerCh             chan struct{}
	rebalanceDrainTimeout time.Duration
	clock                 clock.Clock
	commitFn              commitSender
	committer             offsetCommitter
	stopRecommit          context.CancelFunc
	backlogMu             sync.Mutex
	backlogProbeToken     chan struct{}
	backlogClient         *kgo.Client
	backlogPartitions     map[string][]int32

	mu               sync.Mutex // guards the fields below, and every ownership
	owned            map[partitionKey]*ownership
	order            []partitionKey       // the keys of owned, sorted
	cursor           int                  // the last of destinations that got a turn
	leftover         map[partitionKey]int // started deliveries whose ownership is closed
	unsettled        map[string]int
	admitted         int
	refused          bool            // the total budget may have refused a record since the last full admission pass
	refusedTopics    map[string]bool // the same for a topic's budget
	topicCursor      map[string]int  // the last partition of each topic that got a turn
	userPaused       map[string]bool
	warned           map[string]bool
	mustReport       []error // errors nothing repeats, waiting for room in errors
	headTimer        clock.Timer
	headTimerSet     bool
	headTimerDue     time.Time
	headTimerChanged chan struct{}
	draining         bool
	stopped          bool
	callbacks        int   // revoke and lost callbacks in progress
	stopErr          error // finished work that a drain could not store

	leaveRequested atomic.Bool
	leaveCtx       context.Context // never cancelled: the leave outlives the poll loop and its callers
	leaveFn        func(context.Context) error
	leaveStatic    func(ctx context.Context, group, instanceID string) error
	leaveDynamic   func(ctx context.Context) error
	leaveErr       error // written before leaveDone closes
	leaveDone      chan struct{}
}

var (
	errExclusiveConsumer = errors.New("exclusive consumer conflict")

	_ driver.Consumer = (*consumer)(nil)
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
	recommitCtx, stopRecommit := context.WithCancel(context.Background())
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
		userPaused:            make(map[string]bool, len(cfg.Destinations)),
		unsettled:             make(map[string]int, len(cfg.Destinations)),
		refusedTopics:         make(map[string]bool, len(cfg.Destinations)),
		topicCursor:           make(map[string]int, len(cfg.Destinations)),
		owned:                 make(map[partitionKey]*ownership),
		leftover:              make(map[partitionKey]int),
		committer:             offsetCommitter{turn: make(chan struct{}, 1)},
		stopRecommit:          stopRecommit,
		warned:                make(map[string]bool),
		settlerCh:             make(chan struct{}, 1),
		rebalanceDrainTimeout: drainTimeout,
		clock:                 clock.NewReal(),
		headTimerChanged:      make(chan struct{}, 1),
		backlogProbeToken:     make(chan struct{}, 1),
	}
	c.leaveFn = c.leaveGroup
	c.commitFn = c.sendCommits
	c.rules = windowRules{ordering: cfg.Ordering, span: parsedOpts.maxUncommittedSpan, now: c.currentTime, due: c.dueTime}
	for index, destination := range cfg.Destinations {
		c.budgets[destination] = cfg.DestinationPrefetch(index)
	}

	opts := buildConsumerClientOpts(connection, parsedOpts, cfg, group, c)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		cancelPoll()
		stopRecommit()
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
			stopRecommit()
			client.Close()
		}
	}()
	c.leaveStatic = func(ctx context.Context, group, instanceID string) error {
		// Stop this member's group loop first, then remove the member. LeaveGroupContext is the
		// only call that stops the loop without closing the client, and for a static member it
		// normally sends no LeaveGroup request. In the other order the loop can re-join with the
		// same instance ID and hold the partitions while nothing polls them.
		//
		// If the stop fails, do not send the leave anyway, for the same reason. The broker
		// then expires the member on its session timeout, and the caller sees the error.
		if err := client.LeaveGroupContext(ctx); err != nil {
			return err
		}
		// Read the member ID only now: a join that finished meanwhile would have changed it.
		memberID, _ := client.GroupMetadata()
		return leaveStaticMember(ctx, connection.client, group, instanceID, memberID)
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
	go c.recommitLoop(recommitCtx) //nolint:contextcheck // ends with the leave, not with the caller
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
		}
	}
	if !paused {
		c.admitAllLocked()
		for _, o := range c.owned {
			c.syncPauseLocked(o)
		}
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

// leaveStaticMember removes one member. It names the member ID as well as the instance ID: with the
// instance ID alone the broker removes whoever holds it now, which may be a new instance that has
// already taken over.
func leaveStaticMember(ctx context.Context, client *kgo.Client, group, instanceID, memberID string) error {
	if memberID == "" {
		return nil // it never joined
	}
	request := kmsg.NewPtrLeaveGroupRequest()
	request.Group = group
	member := kmsg.NewLeaveGroupRequestMember()
	member.MemberID, member.InstanceID = memberID, &instanceID
	request.Members = append(request.Members, member)
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return err
	}
	err = kerr.ErrorForCode(response.ErrorCode)
	for _, left := range response.Members {
		err = errors.Join(err, kerr.ErrorForCode(left.ErrorCode))
	}
	if errors.Is(err, kerr.FencedInstanceID) {
		return nil // another client has taken over the instance ID
	}
	return err
}

// reportLocked sends an error that nothing repeats. If the buffer is full, recommitLoop offers it
// again.
func (c *consumer) reportLocked(err error) {
	c.mustReport = append(c.mustReport, err)
	c.offerReportsLocked()
}

func (c *consumer) offerReportsLocked() {
	c.mustReport = slices.DeleteFunc(c.mustReport, c.sendError)
}

// sendError reports whether err was accepted. It is also true when nobody can receive it any more.
func (c *consumer) sendError(err error) bool {
	if err == nil {
		return true
	}
	kind, classified := driver.Classify(err)
	c.errorsMu.Lock()
	defer c.errorsMu.Unlock()
	if c.errorsClosed {
		return true
	}
	if classified && (kind == driver.KindFatal || kind == driver.KindNotFound || kind == driver.KindTooLarge || kind == driver.KindPermission) {
		select {
		case c.errors <- err:
			return true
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
		return true
	default:
		return false
	}
}
