package kafka

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	kafkarules "github.com/bktrung/brokerkit/internal/kafka"
)

type pauseReason string

const (
	pauseReasonPrefetch   pauseReason = "prefetch-full"
	pauseReasonUserPaused pauseReason = "user-paused"
)

type pauseReasonSet map[pauseReason]struct{}

func (s pauseReasonSet) add(reason pauseReason) bool {
	if _, exists := s[reason]; exists {
		return false
	}
	s[reason] = struct{}{}
	return len(s) == 1
}

func (s pauseReasonSet) remove(reason pauseReason) bool {
	if _, exists := s[reason]; !exists {
		return false
	}
	delete(s, reason)
	return len(s) == 0
}

func (s pauseReasonSet) empty() bool          { return len(s) == 0 }
func (s pauseReasonSet) blocksDelivery() bool { return len(s) > 0 }

func (s pauseReasonSet) permitsRedelivery() bool {
	for reason := range s {
		if reason != pauseReasonPrefetch {
			return false
		}
	}
	return true
}

type partitionKey struct {
	destination string
	partition   int32
}

type leaveRequest struct {
	group      string
	instanceID string
	static     bool
}

type leaveFunc func(context.Context, leaveRequest) error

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
	pauseReasons     map[string]pauseReasonSet
	unsettled        map[string]int
	admitted         int
	outstanding      map[partitionKey]int
	// partitionPauses unifies read-ahead and head-hold pauses per partition.
	partitionPauses map[partitionKey]partitionPauseSet
	pending         map[partitionKey][]*kgo.Record
	heldUntil       map[partitionKey]time.Time
	// dirty and partialScan narrow poll-loop wakes to the partition affected.
	dirty                 map[partitionKey]struct{}
	partialScan           bool
	flushKeys             []partitionKey
	visitedKeys           []partitionKey
	visitedSet            map[partitionKey]struct{}
	visitedAll            bool
	lastAdmitted          partitionKey
	settlers              map[*settler]struct{}
	trackers              map[partitionKey]*ackTracker
	owned                 map[partitionKey]bool
	warned                map[string]bool
	requeued              map[partitionKey]int
	settlerCh             chan struct{}
	rebalanceDrainTimeout time.Duration
	laneFaultDestination  string
	clock                 clock.Clock
	headTimer             clock.Timer
	headTimerSet          bool
	headTimerDue          time.Time
	headTimerChanged      chan struct{}
	// offsetSem serializes CommitOffsetsSync (forbidden concurrently by franz-go).
	offsetSem               chan struct{}
	committer               offsetCommitter
	commitFn                commitSender
	beforeRequeueCompletion func() // test seam; must not wait on c.mu while held
	backlogMu               sync.Mutex
	backlogProbeToken       chan struct{}
	backlogClient           *kgo.Client
	backlogPartitions       map[string][]int32
	// Lock order: assignmentMu -> deliveryMu -> c.mu.
	assignmentMu      sync.Mutex
	deliveryMu        sync.Mutex
	leaveMu           sync.Mutex
	mu                sync.Mutex
	draining          bool
	stopped           bool
	pollCancel        context.CancelFunc
	pollWakePending   bool
	leaveRequested    bool
	leaveErr          error
	leaveCtx          context.Context
	leaveCancel       context.CancelFunc
	leaveFn           leaveFunc
	leaveStatic       func(ctx context.Context, group, instanceID string) error
	leaveDynamic      func(ctx context.Context) error
	leaveClosed       bool
	leaveStarted      bool
	leaveRequestC     chan struct{}
	leaveStopC        chan struct{}
	leaveFinished     chan struct{}
	leaveFinishOnce   sync.Once
	leaveLoopDone     chan struct{}
	forwarderStopC    chan struct{}
	forwarderStopOnce sync.Once
}

type settler struct {
	owner        *consumer
	record       *kgo.Record
	tracker      *ackTracker // guarded by owner.mu
	slotReleased bool
	key          partitionKey
	mu           sync.Mutex
	settled      bool
}

func (s *settler) completeRevocation() {
	s.owner.mu.Lock()
	_, retained := s.owner.settlers[s]
	s.owner.mu.Unlock()
	if retained {
		s.owner.completeSettlement(s, false)
	}
}

func (s *settler) commitRecord(ctx context.Context, tracker, admitted *ackTracker) error {
	commit := func(commitPoint int64) error {
		return s.owner.commitOffset(ctx, s.key, tracker, commitPoint)
	}
	if tracker == admitted {
		return tracker.AckOwn(s.record.Offset, commit)
	}
	return tracker.Ack(s.record.Offset, commit)
}

// Ack acknowledges this delivery and commits the offset after its record.
func (s *settler) Ack(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("ack", driver.KindTransient, err)
	}
	// Run handOff after s.mu unlocks; handOff takes deliveryMu.
	handOff := false
	defer func() {
		if handOff {
			s.owner.handOff(s.key)
		}
	}()
	s.mu.Lock()
	defer s.mu.Unlock()

	s.owner.mu.Lock()
	if s.settled {
		s.owner.mu.Unlock()
		return classify("ack", driver.KindFatal, driver.ErrAlreadySettled)
	}
	tracker := s.owner.settlementTrackerLocked(s)
	admitted := s.tracker
	s.owner.mu.Unlock()
	if tracker == nil {
		s.completeRevocation()
		return classify("ack", driver.KindFatal, ErrRevoked)
	}
	if err := s.commitRecord(ctx, tracker, admitted); err != nil {
		if errors.Is(err, ErrRevoked) {
			s.completeRevocation()
		}
		return classifySettlement("ack", err)
	}
	handOff = !s.owner.completeSettlement(s, false)
	return nil
}

// Nack either commits and discards a record or requeues it at the head of its
// partition queue. CountAsFailure is a no-op for classic Kafka groups.
func (s *settler) Nack(ctx context.Context, options driver.NackOptions) error {
	if err := ctx.Err(); err != nil {
		return classify("nack", driver.KindTransient, err)
	}
	handOff := false
	defer func() {
		if handOff {
			s.owner.handOff(s.key)
		}
	}()
	s.mu.Lock()
	defer s.mu.Unlock()

	s.owner.mu.Lock()
	if s.settled {
		s.owner.mu.Unlock()
		return classify("nack", driver.KindFatal, driver.ErrAlreadySettled)
	}
	tracker := s.owner.settlementTrackerLocked(s)
	admitted := s.tracker
	draining := s.owner.draining
	s.owner.mu.Unlock()
	if tracker == nil {
		if options.Requeue {
			s.completeRevocation()
			return nil
		}
		s.completeRevocation()
		return classify("nack", driver.KindFatal, ErrRevoked)
	}

	if options.Requeue {
		s.owner.mu.Lock()
		// Keep requeue and completeSettlementLocked atomic under owner.mu so a
		// concurrent revoke sees the predecessor already completed.
		if s.owner.owned[s.key] && s.owner.trackers[s.key] == s.tracker && tracker == s.tracker && !draining {
			s.owner.requeueLocked(s)
		}
		if s.owner.beforeRequeueCompletion != nil {
			s.owner.beforeRequeueCompletion()
		}
		contended, shouldLeave := s.owner.completeSettlementLocked(s, !draining)
		s.owner.mu.Unlock()
		if shouldLeave {
			s.owner.requestLeave()
		}
		handOff = !contended
		return nil
	}

	if err := s.commitRecord(ctx, tracker, admitted); err != nil {
		if errors.Is(err, ErrRevoked) {
			s.completeRevocation()
		}
		return classifySettlement("nack", err)
	}
	s.owner.conn.log().Warn(
		"discarding Kafka record",
		"topic", s.record.Topic,
		"partition", s.record.Partition,
		"offset", s.record.Offset,
	)
	handOff = !s.owner.completeSettlement(s, false)
	return nil
}

// settlementTrackerLocked returns the tracker s may commit through, or nil
// once the partition has been reassigned under a new ownership. Caller holds c.mu.
func (c *consumer) settlementTrackerLocked(s *settler) *ackTracker {
	if s.tracker == nil {
		return nil
	}
	if c.trackers[s.key] == s.tracker || !c.owned[s.key] {
		return s.tracker
	}
	return nil
}

func classifySettlement(operation string, err error) error {
	switch {
	case errors.Is(err, ErrRevoked):
		return classify(operation, driver.KindFatal, ErrRevoked)
	case errors.Is(err, errAckTrackerAlreadySettled):
		return classify(operation, driver.KindFatal, driver.ErrAlreadySettled)
	default:
		return classify(operation, kafkaErrorKind(err), err)
	}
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
		leaveCtx:              context.Background(),
		pollDone:              make(chan struct{}),
		stopDone:              make(chan struct{}),
		leaveRequestC:         make(chan struct{}, 1),
		leaveStopC:            make(chan struct{}),
		leaveFinished:         make(chan struct{}),
		leaveLoopDone:         make(chan struct{}),
		forwarderStopC:        make(chan struct{}),
		pauseReasons:          make(map[string]pauseReasonSet, len(cfg.Destinations)),
		unsettled:             make(map[string]int, len(cfg.Destinations)),
		outstanding:           make(map[partitionKey]int),
		partitionPauses:       make(map[partitionKey]partitionPauseSet),
		pending:               make(map[partitionKey][]*kgo.Record),
		heldUntil:             make(map[partitionKey]time.Time),
		settlers:              make(map[*settler]struct{}),
		trackers:              make(map[partitionKey]*ackTracker),
		owned:                 make(map[partitionKey]bool),
		warned:                make(map[string]bool),
		settlerCh:             make(chan struct{}, 1),
		rebalanceDrainTimeout: drainTimeout,
		requeued:              make(map[partitionKey]int),
		clock:                 clock.NewReal(),
		headTimerChanged:      make(chan struct{}, 1),
		offsetSem:             make(chan struct{}, 1),
		backlogProbeToken:     make(chan struct{}, 1),
	}
	c.leaveFn = c.leaveGroup
	for index, destination := range cfg.Destinations {
		c.budgets[destination] = cfg.DestinationPrefetch(index)
	}

	opts := buildConsumerClientOpts(connection, parsedOpts, cfg, group, c)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		cancelPoll()
		return nil, classify("consumer", driver.KindFatal, err)
	}
	// kgo.NewClient starts group goroutines immediately; publish client under c.mu.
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
		// Stop the group loop before issuing admin LeaveGroup so it cannot re-join.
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

func consumerClientOpts(connection *conn, cfg driver.ConsumerConfig, group string, c *consumer) ([]kgo.Opt, error) {
	parsedOpts, err := connection.effectiveOptions()
	if err != nil {
		return nil, err
	}
	return buildConsumerClientOpts(connection, parsedOpts, cfg, group, c), nil
}

func buildConsumerClientOpts(connection *conn, parsedOpts parsedOptions, cfg driver.ConsumerConfig, group string, c *consumer) []kgo.Opt {
	balancer := parsedOpts.balancer
	if balancer == nil {
		balancer = kgo.CooperativeStickyBalancer()
	}
	opts := append([]kgo.Opt(nil), connection.clientOpts...)
	opts = append(opts,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(cfg.Destinations...),
		kgo.DisableAutoCommit(),
		consumerStartOffset(cfg.StartAt),
		kgo.Balancers(balancer),
		kgo.FetchMaxWait(parsedOpts.fetchMaxWait),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(func(ctx context.Context, cl *kgo.Client, partitions map[string][]int32) {
			c.onPartitionsAssigned(ctx, cl, partitions)
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, cl *kgo.Client, partitions map[string][]int32) {
			c.onPartitionsRevoked(ctx, cl, partitions)
		}),
		kgo.OnPartitionsLost(func(ctx context.Context, cl *kgo.Client, partitions map[string][]int32) {
			c.onPartitionsLost(ctx, cl, partitions)
		}),
	)
	if parsedOpts.staticMembership && connection.instanceID != "" {
		opts = append(opts, kgo.InstanceID(connection.instanceID))
	}
	return opts
}

const (
	defaultKafkaFetchMaxWait                = 50 * time.Millisecond
	maxKafkaFetchMaxWait                    = time.Duration(math.MaxInt32) * time.Millisecond
	defaultKafkaFetchMaxBytes         int32 = 50 << 20
	defaultKafkaSessionTimeout              = 45 * time.Second
	defaultKafkaRebalanceTimeout            = 60 * time.Second
	defaultKafkaRebalanceDrainTimeout       = 25 * time.Second
	fetchMaxWaitOption                      = "kafka.fetchMaxWait"
)

func resolveFetchMaxBytes(options map[string]string) (int32, error) {
	value, ok := options["kafka.fetchMaxBytes"]
	if !ok {
		return defaultKafkaFetchMaxBytes, nil
	}
	bytes, err := strconv.ParseInt(value, 10, 32)
	if err != nil || bytes <= 0 {
		return 0, fmt.Errorf("kafka: invalid kafka.fetchMaxBytes %q; must be an integer between 1 and %d", value, math.MaxInt32)
	}
	return int32(bytes), nil
}

func resolveFetchMaxWait(options map[string]string) (time.Duration, error) {
	value, ok := options[fetchMaxWaitOption]
	if !ok {
		return defaultKafkaFetchMaxWait, nil
	}
	wait, err := time.ParseDuration(value)
	if err != nil || wait < time.Millisecond || wait > maxKafkaFetchMaxWait || wait%time.Millisecond != 0 {
		return 0, fmt.Errorf(
			"kafka: invalid %s %q; must be a whole-millisecond duration from 1ms to %s",
			fetchMaxWaitOption, value, maxKafkaFetchMaxWait,
		)
	}
	return wait, nil
}

func resolveSessionTimeout(options map[string]string) (time.Duration, error) {
	value, ok := options["kafka.sessionTimeout"]
	if !ok {
		return defaultKafkaSessionTimeout, nil
	}
	timeout, err := time.ParseDuration(value)
	if err != nil || timeout <= 0 {
		return 0, fmt.Errorf("kafka: invalid kafka.sessionTimeout %q; must be a positive duration", value)
	}
	return timeout, nil
}

func validateDrainTimeout(opts parsedOptions, drainTimeout time.Duration) error {
	if kafkarules.ExceedsKafkaDrainBound(drainTimeout, opts.sessionTimeout) {
		return fmt.Errorf(
			"kafka: revoke wait bound %s exceeds 0.6 x kafka.sessionTimeout %s (kafka.rebalanceTimeout=%s)",
			drainTimeout, opts.sessionTimeout, opts.rebalanceTimeout,
		)
	}
	if kafkarules.ExceedsKafkaDrainBound(drainTimeout, opts.rebalanceTimeout) {
		return fmt.Errorf(
			"kafka: revoke wait bound %s exceeds 0.6 x kafka.rebalanceTimeout %s (kafka.sessionTimeout=%s)",
			drainTimeout, opts.rebalanceTimeout, opts.sessionTimeout,
		)
	}
	return nil
}

func validateKafkaDrainTimeout(options map[string]string, drainTimeout time.Duration) error {
	sessionTimeout, err := resolveSessionTimeout(options)
	if err != nil {
		return err
	}
	rebalanceTimeout, err := resolveRebalanceTimeoutOption(options)
	if err != nil {
		return err
	}
	return validateDrainTimeout(parsedOptions{sessionTimeout: sessionTimeout, rebalanceTimeout: rebalanceTimeout}, drainTimeout)
}

func resolveRebalanceTimeout(options map[string]string, drainTimeout time.Duration) (time.Duration, error) {
	timeout, err := resolveRebalanceTimeoutOption(options)
	if err != nil {
		return 0, err
	}
	if drainTimeout > 0 && timeout <= drainTimeout {
		return 0, fmt.Errorf(
			"kafka: kafka.rebalanceTimeout %s must be above the revoke wait bound %s; a rebalance callback that outlives the timeout loses the assignment",
			timeout, drainTimeout,
		)
	}
	return timeout, nil
}

func resolveRebalanceTimeoutOption(options map[string]string) (time.Duration, error) {
	value, ok := options["kafka.rebalanceTimeout"]
	if !ok {
		return defaultKafkaRebalanceTimeout, nil
	}
	timeout, err := time.ParseDuration(value)
	if err != nil || timeout <= 0 {
		return 0, fmt.Errorf("kafka: invalid kafka.rebalanceTimeout %q; must be a positive duration", value)
	}
	return timeout, nil
}

func newConsumerGroup() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("kafka: generate consumer group id: %w", err)
	}
	return "brokerkit-kafka-consumer-" + hex.EncodeToString(raw[:]), nil
}

func consumerStartOffset(start driver.StartPosition) kgo.ConsumerOpt {
	if start == driver.StartLatest {
		return kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd())
	}
	return kgo.ConsumeResetOffset(kgo.NewOffset().AtStart())
}

func totalPrefetch(cfg driver.ConsumerConfig) int {
	total := 0
	for index := range cfg.Destinations {
		total += cfg.DestinationPrefetch(index)
	}
	if cfg.Prefetch > 0 && total > cfg.Prefetch {
		total = cfg.Prefetch
	}
	return max(total, 1)
}

// Messages returns the channel of delivered messages. Closes when Stop or Release completes.
func (c *consumer) Messages() <-chan driver.InboundMessage { return c.messages }

// Errors returns asynchronous consumer errors. Closes when Stop or Release completes.
func (c *consumer) Errors() <-chan error { return c.errors }

func (c *consumer) requestLeaveLocked() {
	if c.leaveClosed {
		return
	}
	if !c.leaveStarted {
		timeout := c.rebalanceDrainTimeout
		if timeout <= 0 {
			timeout = defaultKafkaRebalanceDrainTimeout
		}
		c.leaveCtx, c.leaveCancel = context.WithTimeout(context.Background(), timeout)
		c.leaveStarted = true
		go c.leaveLoop()
	}
	select {
	case c.leaveRequestC <- struct{}{}:
	default:
	}
}

func (c *consumer) requestLeave() {
	c.leaveMu.Lock()
	c.requestLeaveLocked()
	c.leaveMu.Unlock()
}

func (c *consumer) waitForLeave(ctx context.Context) (finished bool, leaveErr error) {
	c.leaveMu.Lock()
	c.mu.Lock()
	if c.leaveClosed {
		c.mu.Unlock()
		c.leaveMu.Unlock()
		return true, nil
	}
	c.leaveRequested = true
	c.requestLeaveLocked()
	c.mu.Unlock()
	c.leaveMu.Unlock()
	select {
	case <-c.leaveFinished:
	case <-ctx.Done():
		// Prefer a completed leave over a simultaneous ctx cancellation.
		select {
		case <-c.leaveFinished:
		default:
			return false, ctx.Err()
		}
	}
	c.mu.Lock()
	leaveErr = c.leaveErr
	c.mu.Unlock()
	return true, leaveErr
}

func (c *consumer) finishLeave(err error) {
	c.mu.Lock()
	c.leaveErr = err
	c.mu.Unlock()
	c.leaveFinishOnce.Do(func() { close(c.leaveFinished) })
	if err != nil {
		c.sendError(classify("consumer.leave", kafkaErrorKind(err), err))
	}
}

func (c *consumer) leaveGroup(ctx context.Context, request leaveRequest) error {
	var err error
	if request.static && request.instanceID != "" {
		err = c.leaveStatic(ctx, request.group, request.instanceID)
	} else {
		err = c.leaveDynamic(ctx)
	}
	if errors.Is(err, kerr.UnknownMemberID) {
		return nil
	}
	return err
}

func (c *consumer) leaveLoop() {
	defer func() {
		if c.leaveCancel != nil {
			c.leaveCancel()
		}
		close(c.leaveLoopDone)
	}()
	select {
	case <-c.leaveRequestC:
		c.finishLeave(c.leaveFn(c.leaveCtx, leaveRequest{
			group:      c.group,
			instanceID: c.instanceID,
			static:     c.staticMembership,
		}))
	case <-c.leaveStopC:
		c.finishLeave(nil)
	}
}

func (c *consumer) claimPollWake(cancel context.CancelFunc) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pollWakePending {
		c.pollWakePending = false
		return true
	}
	c.pollCancel = cancel
	return false
}

func (c *consumer) releasePollWake() {
	c.mu.Lock()
	c.pollCancel = nil
	c.mu.Unlock()
}

func (c *consumer) wakePollLocked() {
	c.partialScan = false
	c.interruptPollLocked()
}

func (c *consumer) wakePartitionLocked(key partitionKey) {
	c.markDirtyLocked(key)
	c.interruptPollLocked()
}

func (c *consumer) markDirtyLocked(key partitionKey) {
	if c.dirty == nil {
		c.dirty = make(map[partitionKey]struct{})
	}
	c.dirty[key] = struct{}{}
}

func (c *consumer) interruptPollLocked() {
	c.pollWakePending = true
	if c.pollCancel != nil {
		c.pollCancel()
	}
}

func (c *consumer) poll(ctx context.Context) {
	defer close(c.pollDone)
	defer c.client.AllowRebalance()
	for {
		if !c.flushPending() {
			return
		}
		c.syncReadAheadAfterFlush()

		fetchCtx, cancelFetch := context.WithCancel(ctx)
		if c.claimPollWake(cancelFetch) {
			cancelFetch()
			continue
		}
		fetches := c.client.PollRecords(fetchCtx, 0)
		woken := fetchCtx.Err() != nil && ctx.Err() == nil
		cancelFetch()
		c.releasePollWake()
		if !woken {
			// A broker response resets to a full pass so nothing stalls indefinitely.
			c.mu.Lock()
			c.partialScan = false
			c.mu.Unlock()
		}
		if ctx.Err() != nil || fetches.IsClientClosed() {
			c.client.AllowRebalance()
			return
		}
		if !c.handleFetches(fetches, woken) {
			return
		}
	}
}

func (c *consumer) handleFetches(fetches kgo.Fetches, bounded bool) bool {
	c.mu.Lock()
	if c.pending == nil {
		c.pending = make(map[partitionKey][]*kgo.Record)
	}
	// Append under c.mu so owed offsets are visible before any ackTracker initializes.
	fetches.EachRecord(func(record *kgo.Record) {
		key := partitionKey{destination: record.Topic, partition: record.Partition}
		c.pending[key] = append(c.pending[key], record)
		c.markDirtyLocked(key)
	})
	c.mu.Unlock()
	defer c.client.AllowRebalance()

	for _, fetchErr := range fetches.Errors() {
		if bounded && (errors.Is(fetchErr.Err, context.DeadlineExceeded) || errors.Is(fetchErr.Err, context.Canceled)) {
			continue
		}
		kind := kafkaErrorKind(fetchErr.Err)
		if kind != driver.KindTransient {
			kind = driver.KindFatal
		}
		c.sendError(classify("consumer", kind, fmt.Errorf("kafka fetch %s[%d]: %w", fetchErr.Topic, fetchErr.Partition, fetchErr.Err)))
		if kind == driver.KindFatal {
			return false
		}
	}
	return true
}

func (c *consumer) flushPending() bool {
	c.visitedKeys = c.visitedKeys[:0]
	c.visitedAll = false
	visitedSetReady := false
	defer func() {
		if visitedSetReady {
			clear(c.visitedSet)
		}
	}()
	for {
		c.mu.Lock()
		keys := c.flushKeys[:0]
		full := !c.partialScan
		if full {
			for key := range c.pending {
				keys = append(keys, key)
			}
			// Round-robin from after lastAdmitted so contended slots stay fair.
			slices.SortFunc(keys, comparePartitionKeys)
			start, found := slices.BinarySearchFunc(keys, c.lastAdmitted, comparePartitionKeys)
			if found {
				start++
			}
			slices.Reverse(keys[:start])
			slices.Reverse(keys[start:])
			slices.Reverse(keys)
		} else {
			for key := range c.dirty {
				if _, queued := c.pending[key]; queued {
					keys = append(keys, key)
				}
			}
		}
		clear(c.dirty)
		c.partialScan = true
		c.flushKeys = keys
		c.mu.Unlock()
		if full {
			c.visitedAll = true
		} else if !c.visitedAll && len(keys) > 0 {
			visitedSetReady = c.recordVisitedKeys(keys, visitedSetReady)
		}
		if len(keys) == 0 {
			break
		}
		progress := false
		for _, key := range keys {
			outcome := c.deliverHead(key)
			if outcome == headStopped {
				return false
			}
			if outcome == headHeld {
				continue
			}
			if !full {
				c.mu.Lock()
				c.markDirtyLocked(key)
				c.mu.Unlock()
			}
			progress = true
		}
		if !progress {
			break
		}
		if full {
			c.mu.Lock()
			c.partialScan = false
			c.mu.Unlock()
		}
	}
	return true
}

func (c *consumer) recordVisitedKeys(keys []partitionKey, setReady bool) bool {
	if len(c.visitedKeys) == 0 {
		c.visitedKeys = append(c.visitedKeys, keys...)
		return setReady
	}
	if !setReady {
		if c.visitedSet == nil {
			c.visitedSet = make(map[partitionKey]struct{}, len(c.visitedKeys)+len(keys))
		} else {
			clear(c.visitedSet)
		}
		for _, key := range c.visitedKeys {
			c.visitedSet[key] = struct{}{}
		}
		setReady = true
	}
	for _, key := range keys {
		if _, seen := c.visitedSet[key]; !seen {
			c.visitedSet[key] = struct{}{}
			c.visitedKeys = append(c.visitedKeys, key)
		}
	}
	return setReady
}

func comparePartitionKeys(a, b partitionKey) int {
	if order := strings.Compare(a.destination, b.destination); order != 0 {
		return order
	}
	return cmp.Compare(a.partition, b.partition)
}

func (c *consumer) isRecordStaleLocked(record *kgo.Record) bool {
	return !c.owned[partitionKey{destination: record.Topic, partition: record.Partition}]
}

func (c *consumer) releaseSlotsLocked(destination string, slots int) (contended bool) {
	charged := c.unsettled[destination]
	slots = min(slots, charged)
	budget := c.budgets[destination]
	if slots > 0 {
		c.unsettled[destination] = charged - slots
		wasFull := c.cfg.Prefetch > 0 && c.admitted >= c.cfg.Prefetch
		c.admitted -= slots
		contended = (wasFull && c.admitted < c.cfg.Prefetch) || (budget > 0 && charged >= budget && charged-slots < budget)
		if contended {
			c.wakePollLocked()
		}
	}
	if budget > 0 && charged-slots < budget && c.client != nil {
		c.setPauseReasonLocked(destination, pauseReasonPrefetch, false)
	}
	return contended
}

func (c *consumer) chargeDeliveryLocked(key partitionKey) {
	if c.outstanding == nil {
		c.outstanding = make(map[partitionKey]int)
	}
	c.outstanding[key]++
}

func (c *consumer) releasePartitionLocked(key partitionKey, slots int) {
	charged := c.outstanding[key]
	slots = min(slots, charged)
	if slots == 0 {
		return
	}
	if remaining := charged - slots; remaining == 0 {
		delete(c.outstanding, key)
		c.markDirtyLocked(key)
	} else {
		c.outstanding[key] = remaining
	}
}

type headOutcome uint8

const (
	headHeld headOutcome = iota
	headSkipped
	headDelivered
	headStopped
)

// deliverHead runs admission, queue pop, charge, and channel send under
// deliveryMu so poll loop and handOff preserve per-partition order and never
// race channel close.
func (c *consumer) deliverHead(key partitionKey) headOutcome {
	c.deliveryMu.Lock()
	defer c.deliveryMu.Unlock()
	c.mu.Lock()
	if c.stopped || c.draining {
		c.mu.Unlock()
		return headStopped
	}
	records := c.pending[key]
	if len(records) == 0 {
		delete(c.pending, key)
		c.mu.Unlock()
		return headHeld
	}
	record := records[0]
	if c.isRecordStaleLocked(record) {
		delete(c.pending, key)
		c.clearHeadHoldLocked(key)
		c.mu.Unlock()
		return headHeld
	}
	if !c.admissionLocked(record) {
		c.mu.Unlock()
		return headHeld
	}
	if len(records) == 1 {
		delete(c.pending, key)
	} else {
		records[0] = nil
		c.pending[key] = records[1:]
	}
	budget := max(c.budgets[record.Topic], 1)
	tracker := c.trackerForLocked(record)
	reused := c.requeued[key] > 0
	if !reused && tracker.CommitPoint() > record.Offset {
		c.mu.Unlock()
		return headSkipped
	}
	if reused {
		c.requeued[key]--
		if c.requeued[key] == 0 {
			delete(c.requeued, key)
		}
	}
	// Retain the fetched record for requeue; inboundMessage deep-copies for the caller.
	s := &settler{owner: c, record: record, tracker: tracker, key: key}
	c.settlers[s] = struct{}{}
	if !reused {
		c.unsettled[record.Topic]++
		c.admitted++
		c.chargeDeliveryLocked(key)
		c.lastAdmitted = key
	}
	if c.unsettled[record.Topic] >= budget {
		c.setPauseReasonLocked(record.Topic, pauseReasonPrefetch, true)
	}
	message := inboundMessage(record, s, c.currentTime())
	c.mu.Unlock()
	select {
	case <-c.forwarderStopC:
		c.abortSettler(s)
		return headStopped
	case c.messages <- message:
		return headDelivered
	}
}

// handOff emits key's next record directly from the settling goroutine.
// Callers skip handOff when releaseSlotsLocked reported contention so the poll
// loop arbitrates fairly across waiting partitions.
func (c *consumer) handOff(key partitionKey) {
	outcome := c.deliverHead(key)
	for outcome == headSkipped {
		outcome = c.deliverHead(key)
	}
	if outcome == headStopped {
		return
	}
	c.mu.Lock()
	c.syncReadAheadPauseLocked(key)
	c.mu.Unlock()
}

func (c *consumer) stopForwarders() {
	c.forwarderStopOnce.Do(func() { close(c.forwarderStopC) })
}

func (c *consumer) abortSettler(s *settler) {
	c.mu.Lock()
	delete(c.settlers, s)
	c.releaseSlotsLocked(s.record.Topic, 1)
	c.releasePartitionLocked(s.key, 1)
	c.signalSettlerDoneLocked()
	shouldLeave := c.draining && len(c.settlers) == 0 && !c.leaveRequested
	if shouldLeave {
		c.leaveRequested = true
	}
	c.mu.Unlock()
	if shouldLeave {
		c.requestLeave()
	}
}

func (c *consumer) detachAllTrackersLocked() []*ackTracker {
	trackers := make([]*ackTracker, 0, len(c.trackers))
	for key, tracker := range c.trackers {
		trackers = append(trackers, tracker)
		delete(c.trackers, key)
	}
	clear(c.settlers)
	c.signalSettlerDoneLocked()
	clear(c.requeued)
	clear(c.unsettled)
	c.admitted = 0
	clear(c.outstanding)
	clear(c.partitionPauses)
	clear(c.pending)
	clear(c.heldUntil)
	c.syncHeadTimerLocked()
	clear(c.owned)
	return trackers
}

func (c *consumer) trackerForLocked(record *kgo.Record) *ackTracker {
	key := partitionKey{destination: record.Topic, partition: record.Partition}
	if tracker := c.trackers[key]; tracker != nil {
		return tracker
	}
	if c.trackers == nil {
		c.trackers = make(map[partitionKey]*ackTracker)
	}
	tracker := newAckTracker(c.trackerBaseLocked(key, record.Offset))
	c.trackers[key] = tracker
	return tracker
}

func (c *consumer) trackerBaseLocked(key partitionKey, base int64) int64 {
	for _, pending := range c.pending[key] {
		if pending.Offset < base {
			base = pending.Offset
		}
	}
	return base
}

func (c *consumer) completeSettlement(s *settler, preserveUnsettled bool) (contended bool) {
	c.mu.Lock()
	contended, shouldLeave := c.completeSettlementLocked(s, preserveUnsettled)
	c.mu.Unlock()
	if shouldLeave {
		c.requestLeave()
	}
	return contended
}

func (c *consumer) completeSettlementLocked(s *settler, preserveUnsettled bool) (contended, shouldLeave bool) {
	if preserveUnsettled && (s.tracker == nil || c.trackers[s.key] != s.tracker) {
		preserveUnsettled = false
	}
	s.settled = true
	c.clearHeadHoldLocked(s.key)
	_, exists := c.settlers[s]
	delete(c.settlers, s)
	if !preserveUnsettled && !s.slotReleased {
		contended = c.releaseSlotsLocked(s.record.Topic, 1)
		c.releasePartitionLocked(s.key, 1)
		s.slotReleased = true
	}
	if !exists {
		c.signalSettlerDoneLocked()
		return contended, false
	}
	if budget := c.budgets[s.record.Topic]; budget > 0 && c.unsettled[s.record.Topic] < budget {
		c.setPauseReasonLocked(s.record.Topic, pauseReasonPrefetch, false)
	}
	c.signalSettlerDoneLocked()
	shouldLeave = c.draining && len(c.settlers) == 0 && !c.leaveRequested
	if shouldLeave {
		c.leaveRequested = true
	}
	return contended, shouldLeave
}

func (c *consumer) requeueLocked(s *settler) {
	c.requeued[s.key]++
	if c.pending == nil {
		c.pending = make(map[partitionKey][]*kgo.Record)
	}
	c.pending[s.key] = append([]*kgo.Record{s.record}, c.pending[s.key]...)
	c.markDirtyLocked(s.key)
}

func (c *consumer) commitOffset(ctx context.Context, key partitionKey, tracker *ackTracker, commitPoint int64) error {
	var send commitBatchSender
	if c.commitFn != nil {
		send = wrapCommitSender(c.commitFn)
	} else {
		send = c.sendCommitsFiltered
	}
	return c.committer.commitWithTracker(ctx, key, tracker, commitPoint, send)
}

func (c *consumer) sendCommits(ctx context.Context, points map[partitionKey]int64) map[partitionKey]error {
	return c.sendCommitsFiltered(ctx, points, nil)
}

func (c *consumer) sendCommitsFiltered(ctx context.Context, points map[partitionKey]int64, filter func() map[partitionKey]int64) map[partitionKey]error {
	results := make(map[partitionKey]error, len(points))
	fail := func(err error) map[partitionKey]error {
		for key := range points {
			results[key] = err
		}
		return results
	}
	c.mu.Lock()
	client := c.client
	if c.offsetSem == nil {
		c.offsetSem = make(chan struct{}, 1)
	}
	sem := c.offsetSem
	c.mu.Unlock()
	if client == nil {
		return fail(classify("consumer", driver.KindFatal, errors.New("consumer has no client")))
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	select {
	case sem <- struct{}{}:
	case <-ctx.Done():
		return fail(ctx.Err())
	}
	defer func() { <-sem }()
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	if filter != nil {
		points = filter()
		if len(points) == 0 {
			return results
		}
	}
	offsets := make(map[string]map[int32]kgo.EpochOffset, 1)
	for key, point := range points {
		if offsets[key.destination] == nil {
			offsets[key.destination] = make(map[int32]kgo.EpochOffset)
		}
		offsets[key.destination][key.partition] = kgo.EpochOffset{Epoch: -1, Offset: point}
	}
	client.CommitOffsetsSync(ctx, offsets, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, response *kmsg.OffsetCommitResponse, err error) {
		if err != nil {
			fail(err)
			return
		}
		fail(errCommitResponseMissing)
		if response == nil {
			return
		}
		for _, topic := range response.Topics {
			for _, partition := range topic.Partitions {
				key := partitionKey{destination: topic.Topic, partition: partition.Partition}
				if _, sent := points[key]; sent {
					results[key] = kerr.ErrorForCode(partition.ErrorCode)
				}
			}
		}
	})
	return results
}

var errCommitResponseMissing = errors.New("kafka: offset commit response omitted the partition")

func formatKafkaRef(topic string, partition int32, offset int64) string {
	var buf [64]byte
	b := append(buf[:0], topic...)
	b = append(b, '/')
	b = strconv.AppendInt(b, int64(partition), 10)
	b = append(b, '/')
	b = strconv.AppendInt(b, offset, 10)
	return string(b)
}

func kafkaEnqueueFields(timestamp time.Time, timestampType int8) (time.Time, driver.EnqueueSource) {
	if timestamp.IsZero() {
		return time.Time{}, driver.EnqueueSourceUnknown
	}
	switch timestampType {
	case 0:
		return timestamp, driver.EnqueueSourceProducer
	case 1:
		return timestamp, driver.EnqueueSourceBroker
	default:
		return time.Time{}, driver.EnqueueSourceUnknown
	}
}

func inboundMessage(record *kgo.Record, s *settler, receivedAt time.Time) driver.InboundMessage {
	headers := make([]driver.Header, 0, len(record.Headers))
	for _, header := range record.Headers {
		headers = append(headers, driver.Header{Key: header.Key, Value: append([]byte(nil), header.Value...)})
	}
	enqueuedAt, enqueuedAtSource := kafkaEnqueueFields(record.Timestamp, record.Attrs.TimestampType())
	return driver.InboundMessage{
		Destination:      record.Topic,
		Key:              append([]byte(nil), record.Key...),
		Headers:          headers,
		Body:             append([]byte(nil), record.Value...),
		DeliveryCount:    -1,
		ReceivedAt:       receivedAt,
		EnqueuedAt:       enqueuedAt,
		EnqueuedAtSource: enqueuedAtSource,
		Ref: driver.BrokerRef{
			Partition: record.Partition,
			Offset:    record.Offset,
			Raw:       formatKafkaRef(record.Topic, record.Partition, record.Offset),
		},
		Settle: s,
	}
}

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
		laneFaulted := !paused && c.laneFaultDestination == destination
		if laneFaulted {
			c.laneFaultDestination = ""
		}
		c.setPauseReasonLocked(destination, pauseReasonUserPaused, paused)
		if laneFaulted && c.pauseReasons[destination].empty() && !c.draining && !c.stopped && c.client != nil {
			c.client.ResumeFetchTopics(destination)
		}
	}
	return nil
}

func (c *consumer) setPauseReasonLocked(destination string, reason pauseReason, add bool) {
	reasons := c.pauseReasons[destination]
	if !add {
		if _, exists := reasons[reason]; !exists {
			return
		}
		if reasons.remove(reason) {
			delete(c.pauseReasons, destination)
			if !c.draining && !c.stopped {
				if c.client != nil {
					c.client.ResumeFetchTopics(destination)
				}
				c.markDestinationPendingDirtyLocked(destination)
				c.wakePollLocked()
			}
		} else if reasons.permitsRedelivery() && !c.draining && !c.stopped {
			c.markDestinationPendingDirtyLocked(destination)
			c.wakePollLocked()
		}
		return
	}
	if reasons == nil {
		reasons = make(pauseReasonSet)
		c.pauseReasons[destination] = reasons
	}
	if !reasons.add(reason) {
		return
	}
	if c.client != nil {
		c.client.PauseFetchTopics(destination)
	}
}

func (c *consumer) markDestinationPendingDirtyLocked(destination string) {
	for key := range c.pending {
		if key.destination == destination {
			c.markDirtyLocked(key)
		}
	}
}

// beginDrain stops forwarders, marks the consumer draining under deliveryMu+mu,
// cancels polling, pauses topics, and waits for the poll loop to exit.
func (c *consumer) beginDrain(ctx context.Context, operation string) (alreadyStopped bool, err error) {
	c.stopForwarders()
	// Stop blocked handOff sends before locking deliveryMu so draining cannot
	// return while a sender still races Messages vs forwarderStopC.
	c.deliveryMu.Lock()
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		c.deliveryMu.Unlock()
		return true, nil
	}
	if !c.draining {
		c.draining = true
		c.cancelPoll()
		c.client.PauseFetchTopics(c.destinations...)
	}
	pollDone := c.pollDone
	c.mu.Unlock()
	c.deliveryMu.Unlock()
	return false, c.waitPoll(ctx, operation, pollDone)
}

func (c *consumer) waitStopDone(ctx context.Context, operation string) (bool, error) {
	c.mu.Lock()
	if !c.stopped {
		c.mu.Unlock()
		return false, nil
	}
	stopDone := c.stopDone
	c.mu.Unlock()
	select {
	case <-stopDone:
		return true, nil
	case <-ctx.Done():
		return true, shutdownContextError(operation, ctx.Err())
	}
}

func (c *consumer) completeShutdown(ctx context.Context, operation string, leaveErr error) error {
	c.mu.Lock()
	if c.stopped {
		stopDone := c.stopDone
		c.mu.Unlock()
		select {
		case <-stopDone:
			return nil
		case <-ctx.Done():
			return shutdownContextError(operation, ctx.Err())
		}
	}
	c.stopped = true
	c.mu.Unlock()

	c.closeTeardown(ctx)
	if leaveErr != nil {
		if operation == "stop" {
			return stopContextError(leaveErr)
		}
		return classify(operation, kafkaErrorKind(leaveErr), leaveErr)
	}
	return nil
}

func shutdownContextError(operation string, err error) error {
	if operation == "stop" {
		return stopContextError(err)
	}
	return classify(operation, driver.KindTransient, err)
}

// Drain stops fetching new messages while keeping outstanding messages settleable.
func (c *consumer) Drain(ctx context.Context) error {
	_, err := c.drain(ctx)
	return err
}

func (c *consumer) drain(ctx context.Context) (leaveFinished bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, classify("drain", driver.KindTransient, err)
	}
	alreadyStopped, err := c.beginDrain(ctx, "drain")
	if alreadyStopped || err != nil {
		return false, err
	}
	c.mu.Lock()
	leaveNow := len(c.settlers) == 0 && !c.leaveRequested
	c.mu.Unlock()
	if leaveNow {
		finished, leaveErr := c.waitForLeave(ctx)
		if leaveErr != nil {
			return finished, classify("drain", kafkaErrorKind(leaveErr), leaveErr)
		}
		return finished, nil
	}
	return false, nil
}

func (c *consumer) waitPoll(ctx context.Context, operation string, pollDone <-chan struct{}) error {
	select {
	case <-pollDone:
		return nil
	case <-ctx.Done():
		return classify(operation, driver.KindTransient, ctx.Err())
	}
}

// Stop drains the consumer and closes its channels after every delivered message settles.
func (c *consumer) Stop(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return stopContextError(err)
	}
	drainFinished, drainErr := c.drain(ctx)
	if drainErr != nil && !drainFinished {
		if errors.Is(drainErr, context.DeadlineExceeded) && !errors.Is(drainErr, driver.ErrDrainTimeout) {
			return classify("stop", driver.KindTransient, fmt.Errorf("%w: %w", driver.ErrDrainTimeout, drainErr))
		}
		return drainErr
	}
	if done, err := c.waitStopDone(ctx, "stop"); done {
		return err
	}
	c.mu.Lock()
	if count := len(c.settlers); count != 0 {
		c.mu.Unlock()
		return classify("stop", driver.KindFatal, fmt.Errorf("%w: %d outstanding messages", driver.ErrResourcesOutstanding, count))
	}
	c.mu.Unlock()

	leaveFinished, leaveErr := c.waitForLeave(ctx)
	if !leaveFinished {
		return stopContextError(leaveErr)
	}
	return c.completeShutdown(ctx, "stop", leaveErr)
}

func (c *consumer) closeTeardown(ctx context.Context) {
	if c.client != nil {
		c.client.AllowRebalance()
	}
	c.leaveMu.Lock()
	leaveStarted := false
	if !c.leaveClosed {
		c.leaveClosed = true
		leaveStarted = c.leaveStarted
		if leaveStarted {
			if c.leaveCancel != nil {
				c.leaveCancel()
			}
			close(c.leaveStopC)
		}
	}
	c.leaveMu.Unlock()
	if leaveStarted {
		select {
		case <-c.leaveLoopDone:
		case <-ctx.Done():
			if c.client != nil {
				c.client.Close()
			}
		}
	}
	if c.client != nil {
		c.client.Close()
	}
	c.closeBacklogClient()
	c.conn.removeConsumer(c)
	if c.synthesizedGroup {
		if err := c.deleteGroup(ctx); err != nil {
			c.sendError(err)
		}
	}
	c.errorsMu.Lock()
	if !c.errorsClosed {
		c.errorsClosed = true
		close(c.errors)
	}
	c.errorsMu.Unlock()
	c.deliveryMu.Lock()
	close(c.messages)
	c.deliveryMu.Unlock()
	close(c.stopDone)
}

func stopContextError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return classify("stop", driver.KindTransient, fmt.Errorf("%w: %w", driver.ErrDrainTimeout, err))
	}
	return classify("stop", driver.KindTransient, err)
}

func (c *consumer) deleteGroup(ctx context.Context) error {
	response, err := kadm.NewClient(c.conn.client).DeleteGroup(ctx, c.group)
	if err != nil {
		if errors.Is(err, kerr.GroupIDNotFound) {
			return nil
		}
		return classify("consumer.delete_group", kafkaErrorKind(err), err)
	}
	if response.Err != nil && !errors.Is(response.Err, kerr.GroupIDNotFound) {
		return classify("consumer.delete_group", kafkaErrorKind(response.Err), response.Err)
	}
	return nil
}

// Release abandons unsettled deliveries without committing their offsets and closes the consumer.
func (c *consumer) Release(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("release", driver.KindTransient, err)
	}
	alreadyStopped, err := c.beginDrain(ctx, "release")
	if alreadyStopped {
		_, waitErr := c.waitStopDone(ctx, "release")
		return waitErr
	}
	if err != nil {
		return err
	}
	c.assignmentMu.Lock()
	c.mu.Lock()
	trackers := c.detachAllTrackersLocked()
	c.mu.Unlock()
	c.assignmentMu.Unlock()
	for _, tracker := range trackers {
		tracker.Drop()
	}

	leaveFinished, leaveErr := c.waitForLeave(ctx)
	if !leaveFinished {
		return classify("release", kafkaErrorKind(leaveErr), leaveErr)
	}
	return c.completeShutdown(ctx, "release", leaveErr)
}

// Lag returns total group lag per subscribed topic.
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
	for active := range c.consumers {
		if !csm.cfg.Exclusive && !active.cfg.Exclusive {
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
		// Evict the oldest error unless it is fatal and the new one is not.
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

func (c *consumer) sendRebalanceError(event string, partitions map[string][]int32) {
	if len(partitions) == 0 {
		return
	}
	c.mu.Lock()
	intentionalClose := c.draining || c.stopped
	c.mu.Unlock()
	if intentionalClose {
		return
	}
	c.sendError(classify("consumer", driver.KindNotification, fmt.Errorf("kafka partitions %s: %v", event, partitions)))
}

func (c *consumer) signalSettlerDoneLocked() {
	if c.settlerCh != nil {
		select {
		case c.settlerCh <- struct{}{}:
		default:
		}
	}
}

func (c *consumer) waitForSettlers(keys map[partitionKey]struct{}, timeout time.Duration) {
	timer := c.clock.Timer(timeout)
	defer timer.Stop()
	for {
		c.mu.Lock()
		has := c.hasSettlersForLocked(keys)
		c.mu.Unlock()
		if !has {
			return
		}
		select {
		case <-c.settlerCh:
		case <-timer.C:
			return
		}
	}
}

func (c *consumer) hasSettlersForLocked(keys map[partitionKey]struct{}) bool {
	for s := range c.settlers {
		if _, ok := keys[s.key]; ok {
			return true
		}
	}
	return false
}

type revokedAssignment struct {
	key     partitionKey
	tracker *ackTracker
}

func (c *consumer) dropTracker(destination string, partition int32) *ackTracker {
	c.deliveryMu.Lock()
	defer c.deliveryMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	key := partitionKey{destination: destination, partition: partition}
	delete(c.owned, key)
	tracker := c.trackers[key]
	delete(c.trackers, key)
	delete(c.pending, key)
	delete(c.heldUntil, key)
	delete(c.partitionPauses, key)
	queuedRequeues := c.requeued[key]
	delete(c.requeued, key)
	c.syncHeadTimerLocked()
	if queuedRequeues > 0 {
		c.releaseSlotsLocked(destination, queuedRequeues)
		c.releasePartitionLocked(key, queuedRequeues)
	}
	buffered := c.discardBufferedLocked(key)
	for _, s := range buffered {
		delete(c.settlers, s)
		c.releaseSlotsLocked(destination, 1)
		c.releasePartitionLocked(key, 1)
	}
	if len(buffered) > 0 {
		c.signalSettlerDoneLocked()
	}
	return tracker
}

func (c *consumer) discardBufferedLocked(key partitionKey) []*settler {
	buffered := make([]*settler, 0, 1)
	var kept []driver.InboundMessage
drain:
	for {
		select {
		case message, ok := <-c.messages:
			if !ok {
				break drain
			}
			if s, ok := message.Settle.(*settler); ok && s.key == key {
				buffered = append(buffered, s)
				continue
			}
			kept = append(kept, message)
		default:
			break drain
		}
	}
	for _, message := range kept {
		c.messages <- message
	}
	return buffered
}

func (c *consumer) unown(partitions map[string][]int32) []revokedAssignment {
	revoked := make([]revokedAssignment, 0, len(partitions))
	for topic, partitionList := range partitions {
		for _, partition := range partitionList {
			key := partitionKey{destination: topic, partition: partition}
			revoked = append(revoked, revokedAssignment{key: key, tracker: c.dropTracker(topic, partition)})
		}
	}
	return revoked
}

func (c *consumer) revokeTrackers(revoked []revokedAssignment) {
	for _, assignment := range revoked {
		if assignment.tracker != nil {
			assignment.tracker.Drop()
		}
	}
}

var errRevokeCommitBound = errors.New("kafka: revoke commit bound expired")

func (c *consumer) commitSettledPrefix(ctx context.Context, revoked []revokedAssignment) {
	points := make(map[partitionKey]int64, len(revoked))
	for _, assignment := range revoked {
		if assignment.tracker != nil {
			points[assignment.key] = assignment.tracker.CommitPoint()
		}
	}
	if len(points) == 0 {
		return
	}
	bound := c.commitBound()
	if bound <= 0 {
		c.reportRevokeCommitExpired(points, bound)
		return
	}
	send := c.commitFn
	if send == nil {
		send = c.sendCommits
	}
	commitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	timer := c.clock.Timer(bound)
	defer timer.Stop()
	done := make(chan map[partitionKey]error, 1)
	go func() { done <- send(commitCtx, points) }()
	select {
	case results := <-done:
		for key := range points {
			if err := results[key]; err != nil {
				c.sendError(classify("consumer.revoke", kafkaErrorKind(err), err))
			}
		}
	case <-timer.C:
		cancel()
		c.reportRevokeCommitExpired(points, bound)
	}
}

func (c *consumer) reportRevokeCommitExpired(points map[partitionKey]int64, bound time.Duration) {
	err := classify("consumer.revoke", driver.KindTransient, fmt.Errorf("%w after %s", errRevokeCommitBound, bound))
	for range points {
		c.sendError(err)
	}
}

func (c *consumer) settleBound() time.Duration {
	if c.rebalanceDrainTimeout > 0 {
		return c.rebalanceDrainTimeout
	}
	return defaultKafkaRebalanceDrainTimeout
}

// commitBound is one third of settleBound so wait+commit stays inside 80% of the group timeout.
func (c *consumer) commitBound() time.Duration { return c.settleBound() / 3 }

type partitionWarning struct {
	destination string
	held        int
	budget      int
}

func (c *consumer) assignmentWarningsLocked(assigned map[string][]int32) []partitionWarning {
	if c.warned == nil {
		c.warned = make(map[string]bool)
	}
	var warnings []partitionWarning
	for destination := range assigned {
		if c.warned[destination] || c.cfg.Delays[destination] > 0 {
			continue
		}
		budget := c.budgets[destination]
		if budget <= 0 {
			continue
		}
		held := c.ownedPartitionsLocked(destination)
		if held >= budget {
			continue
		}
		c.warned[destination] = true
		warnings = append(warnings, partitionWarning{destination: destination, held: held, budget: budget})
	}
	return warnings
}

func (c *consumer) ownedPartitionsLocked(destination string) int {
	held := 0
	for key := range c.owned {
		if key.destination == destination {
			held++
		}
	}
	return held
}

func (c *consumer) logPartitionWarnings(warnings []partitionWarning) {
	if c.conn == nil {
		return
	}
	for _, warning := range warnings {
		lever := "destination partition count"
		if opts, err := c.conn.effectiveOptions(); err == nil && opts.maxExpectedInstances > 0 {
			lever = "broker.kafka.maxExpectedInstances"
		}
		c.conn.log().Warn(
			"Kafka consumer holds fewer partitions than the subscription's slot budget; raising the destination's partition count gives this member more of them and re-maps the keys published to it",
			"destination", warning.destination,
			"assigned_partitions", warning.held,
			"budget", warning.budget,
			"lever", lever,
		)
	}
}

func (c *consumer) onPartitionsAssigned(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
	if len(partitions) == 0 {
		return
	}
	c.assignmentMu.Lock()
	c.mu.Lock()
	if c.owned == nil {
		c.owned = make(map[partitionKey]bool)
	}
	for topic, partitionList := range partitions {
		for _, partition := range partitionList {
			key := partitionKey{destination: topic, partition: partition}
			c.owned[key] = true
			delete(c.heldUntil, key)
			delete(c.partitionPauses, key)
			c.resumePartitionIfFreeLocked(key)
		}
	}
	warnings := c.assignmentWarningsLocked(partitions)
	c.syncHeadTimerLocked()
	c.partialScan = false
	c.mu.Unlock()
	c.assignmentMu.Unlock()
	c.logPartitionWarnings(warnings)
	c.sendRebalanceError("assigned", partitions)
}

func (c *consumer) detachPartitions(partitions map[string][]int32) (revoked []revokedAssignment, draining, requestLeave bool) {
	c.assignmentMu.Lock()
	c.mu.Lock()
	for topic, partitionList := range partitions {
		for _, partition := range partitionList {
			c.setPartitionPauseReasonLocked(partitionKey{destination: topic, partition: partition}, partitionPauseHeadHold, true)
		}
	}
	c.mu.Unlock()
	revoked = c.unown(partitions)
	c.mu.Lock()
	c.partialScan = false
	draining = c.draining
	requestLeave = draining && len(c.settlers) == 0 && !c.leaveRequested
	if requestLeave {
		c.leaveRequested = true
	}
	c.mu.Unlock()
	c.assignmentMu.Unlock()
	return revoked, draining, requestLeave
}

func (c *consumer) onPartitionsRevoked(ctx context.Context, _ *kgo.Client, partitions map[string][]int32) {
	if len(partitions) == 0 {
		return
	}
	revoked, draining, requestLeave := c.detachPartitions(partitions)
	c.sendRebalanceError("revoked", partitions)
	keys := make(map[partitionKey]struct{}, len(revoked))
	for _, assignment := range revoked {
		keys[assignment.key] = struct{}{}
	}
	c.waitForSettlers(keys, c.settleBound())
	c.revokeTrackers(revoked)
	c.commitSettledPrefix(ctx, revoked)
	if draining {
		c.mu.Lock()
		if !requestLeave && c.draining && len(c.settlers) == 0 && !c.leaveRequested {
			c.leaveRequested = true
			requestLeave = true
		}
		c.mu.Unlock()
		if requestLeave {
			c.requestLeave()
		}
	}
}

func (c *consumer) onPartitionsLost(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
	if len(partitions) == 0 {
		return
	}
	revoked, _, requestLeave := c.detachPartitions(partitions)
	c.revokeTrackers(revoked)
	if requestLeave {
		c.requestLeave()
	}
	c.sendRebalanceError("lost", partitions)
}
