package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

// consumerOptValues returns a franz-go option as the consumers of a connection get it.
func consumerOptValues(t *testing.T, connection *conn, option any) []any {
	t.Helper()
	connection.clientOpts = []kgo.Opt{noDialKafkaOption()}
	opts, err := consumerClientOpts(connection, driver.ConsumerConfig{Destinations: []string{testTopic}}, "group", nil)
	require.NoError(t, err)
	client, err := kgo.NewClient(opts...)
	require.NoError(t, err)
	defer client.Close()
	return client.OptValues(option)
}

func TestConsumerFetchMaxWaitOption(t *testing.T) {
	require.Equal(t, []any{50 * time.Millisecond}, consumerOptValues(t, &conn{}, kgo.FetchMaxWait))
	override := &conn{driverOptions: map[string]string{fetchMaxWaitOption: "125ms"}}
	require.Equal(t, []any{125 * time.Millisecond}, consumerOptValues(t, override, kgo.FetchMaxWait))

	for _, value := range []string{"not-a-duration", "1ns", "1.5ms", (maxKafkaFetchMaxWait + time.Millisecond).String()} {
		t.Run("refuses "+value, func(t *testing.T) {
			_, err := (Driver{}).Open(context.Background(), driver.Config{
				Endpoints: []string{"localhost:1"}, ConnectTimeout: time.Second, DriverOptions: map[string]string{fetchMaxWaitOption: value},
			})
			for _, want := range []string{fetchMaxWaitOption, "1ms", maxKafkaFetchMaxWait.String()} {
				assertFatalOpenError(t, err, want)
			}
		})
	}
}

func TestInboundMessageEnqueueFields(t *testing.T) {
	receivedAt := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	storedAt := receivedAt.Add(-time.Hour)
	for name, tc := range map[string]struct {
		record *kgo.Record
		at     time.Time
		source driver.EnqueueSource
	}{
		"producer":     {kafkaTestRecord(t, "orders", 0, 1, storedAt, 0, false), storedAt, driver.EnqueueSourceProducer},
		"broker":       {kafkaTestRecord(t, "orders", 0, 1, storedAt, 1, false), storedAt, driver.EnqueueSourceBroker},
		"zero":         {&kgo.Record{Topic: "orders", Offset: 1}, time.Time{}, driver.EnqueueSourceUnknown},
		"unknown type": {kafkaTestRecord(t, "orders", 0, 1, storedAt, -1, false), time.Time{}, driver.EnqueueSourceUnknown},
	} {
		message := inboundMessage(tc.record, nil, receivedAt)
		require.True(t, message.EnqueuedAt.Equal(tc.at), "%s: enqueued at %v", name, message.EnqueuedAt)
		require.Equal(t, tc.source, message.EnqueuedAtSource, name)
		require.Equal(t, receivedAt, message.ReceivedAt, name)
	}
}

func waitForKafkaConsumerState(t *testing.T, c *consumer, description string, check func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !check() {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s: %v", description, ctx.Err())
		case <-ticker.C:
		}
	}
}

func TestConsumerStaticMembershipOptionInspection(t *testing.T) {
	static := &conn{staticMembership: true, instanceID: "worker-1"}
	require.Equal(t, []any{"worker-1", true}, consumerOptValues(t, static, kgo.InstanceID))
	for name, dynamic := range map[string]*conn{
		"disabled": {instanceID: "worker-1"},
		"empty id": {staticMembership: true},
	} {
		require.NotContains(t, consumerOptValues(t, dynamic, kgo.InstanceID), true, name)
	}
}

func TestConsumerRefusesRebalanceTimeoutBelowRevokeBound(t *testing.T) {
	const bound = 25 * time.Second
	for _, tc := range []struct {
		options map[string]string
		bound   time.Duration
		want    time.Duration
		refusal []string
	}{
		{nil, bound, defaultKafkaRebalanceTimeout, nil},
		{map[string]string{"kafka.rebalanceTimeout": "60s"}, bound, time.Minute, nil},
		{map[string]string{"kafka.rebalanceTimeout": "1s"}, 0, time.Second, nil},
		{map[string]string{"kafka.rebalanceTimeout": "10s"}, bound, 0, []string{"kafka.rebalanceTimeout", "10s", "25s"}},
		{map[string]string{"kafka.rebalanceTimeout": "soon"}, bound, 0, []string{"kafka.rebalanceTimeout", "soon"}},
	} {
		got, err := resolveRebalanceTimeout(tc.options, tc.bound)
		if tc.refusal == nil {
			require.NoError(t, err, "%v", tc.options)
		}
		for _, want := range tc.refusal {
			require.ErrorContains(t, err, want, "%v", tc.options)
		}
		require.Equal(t, tc.want, got, "%v", tc.options)
	}
}

// Only a fatal error fails the subscription, so nothing less may push it out of a full buffer.
func TestConsumerErrorChannelPriority(t *testing.T) {
	notify := func(c *consumer) { c.sendRebalanceError("assigned", map[string][]int32{testTopic: {0}}) }
	for name, send := range map[string]func(*consumer){
		"severe":       func(c *consumer) { c.sendError(classify("consumer", driver.KindNotFound, errors.New("missing"))) },
		"notification": notify,
	} {
		t.Run(name, func(t *testing.T) {
			w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
			w.sendError(classify("consumer", driver.KindFatal, errors.New("fatal")))
			for i := 1; i < cap(w.errors); i++ {
				w.sendError(classify("consumer", driver.KindTransient, fmt.Errorf("transient %d", i)))
			}
			send(w.consumer)
			kinds := make(map[driver.Kind]int)
			for range cap(w.errors) {
				kind, _ := driver.Classify(<-w.errors)
				kinds[kind]++
			}
			require.Equal(t, map[driver.Kind]int{driver.KindFatal: 1, driver.KindTransient: cap(w.errors) - 1}, kinds)
			notify(w.consumer)
			require.Len(t, w.errors, 1)
			requireKind(t, driver.KindNotification, <-w.errors)
		})
	}
}

func TestFormatKafkaRef(t *testing.T) {
	require.Equal(t, "orders/3/42", formatKafkaRef("orders", 3, 42))
	long := strings.Repeat("a", 80)
	require.Equal(t, long+"/12/9876543210", formatKafkaRef(long, 12, 9876543210))
}

func TestReserveConsumerExclusiveScopedByGroup(t *testing.T) {
	const exclusive, shared = driver.OrderingKey, driver.OrderingNone
	claim := func(group string, ordering driver.Ordering, destinations ...string) *consumer {
		return &consumer{cfg: driver.ConsumerConfig{Group: group, Ordering: ordering}, destinations: destinations}
	}
	for name, tc := range map[string]struct {
		active, next *consumer
		refused      bool
	}{
		"same group":                      {claim("g1", exclusive, "a"), claim("g1", exclusive, "a"), true},
		"exclusive joins shared":          {claim("g1", shared, "a"), claim("g1", exclusive, "a"), true},
		"shared joins exclusive":          {claim("g1", exclusive, "a"), claim("g1", shared, "a"), true},
		"one of two destinations":         {claim("g1", exclusive, "a", "b"), claim("g1", exclusive, "b", "c"), true},
		"no group joins a named one":      {claim("g1", exclusive, "a"), claim("", exclusive, "a"), true},
		"a named group joins one without": {claim("", exclusive, "a"), claim("g1", exclusive, "a"), true},
		"both shared":                     {claim("g1", shared, "a"), claim("g1", shared, "a"), false},
		"other destination":               {claim("g1", exclusive, "a"), claim("g1", exclusive, "b"), false},
		"other group":                     {claim("g1", exclusive, "a"), claim("g2", exclusive, "a"), false},
		"other group, shared":             {claim("g1", exclusive, "a"), claim("g2", shared, "a"), false},
	} {
		t.Run(name, func(t *testing.T) {
			connection := &conn{}
			require.NoError(t, connection.reserveConsumer(tc.active))
			err := connection.reserveConsumer(tc.next)
			if tc.refused {
				require.ErrorIs(t, err, errExclusiveConsumer)
				require.Len(t, connection.consumers, 1)
				return
			}
			require.NoError(t, err)
			require.Len(t, connection.consumers, 2)
		})
	}
}

func TestFetchErrors(t *testing.T) {
	for name, tc := range map[string]struct {
		err          error
		kind         driver.Kind
		keepsPolling bool
	}{
		"fenced by another instance": {kerr.FencedInstanceID, driver.KindFatal, false},
		// A consumer that starts below a truncation point gets this error too, so it must not make the
		// core replace the consumer: the next one would get it again.
		"data loss": {&kgo.ErrDataLoss{Topic: testTopic, ConsumedTo: 9, ResetTo: 5}, driver.KindNotification, true},
	} {
		t.Run(name, func(t *testing.T) {
			w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
			require.Equal(t, tc.keepsPolling, w.handleFetches(kafkaTestFetchError(testTopic, 0, tc.err)))
			reported := w.reported()
			require.Len(t, reported, 1)
			requireKind(t, tc.kind, reported[0])
			require.ErrorIs(t, reported[0], tc.err)
		})
	}
}

func TestLeaveGroup(t *testing.T) {
	for name, tc := range map[string]struct {
		static     bool
		instanceID string
		want       string
	}{
		"static instance":      {true, "worker-1", "static test-group/worker-1"},
		"static without an id": {true, "", "dynamic"},
		"dynamic member":       {false, "worker-1", "dynamic"},
	} {
		for _, leaveErr := range []error{errors.New("leave failed"), kerr.UnknownMemberID} {
			t.Run(name+"/"+leaveErr.Error(), func(t *testing.T) {
				w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
				w.staticMembership, w.instanceID = tc.static, tc.instanceID
				var leaves []string
				w.leaveStatic = func(_ context.Context, group, id string) error {
					leaves = append(leaves, "static "+group+"/"+id)
					return leaveErr
				}
				w.leaveDynamic = func(context.Context) error { leaves = append(leaves, "dynamic"); return leaveErr }
				w.leaveFn = w.leaveGroup
				err := w.Release(context.Background())
				require.Equal(t, []string{tc.want}, leaves)
				require.Empty(t, w.conn.consumers)
				if errors.Is(leaveErr, kerr.UnknownMemberID) {
					require.NoError(t, err, "the member is already gone, which is what a leave wants")
					require.Empty(t, w.reported())
					return
				}
				require.ErrorIs(t, err, leaveErr)
				require.ErrorIs(t, errors.Join(w.reported()...), leaveErr)
			})
		}
	}
}

func TestDrainDoesNotWaitForALeaveAlreadyRequested(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
		release := make(chan struct{})
		w.leaveFn = func(context.Context) error { <-release; return errors.New("leave failed") }
		w.requestLeave()
		within(t, 0, func() { require.NoError(t, w.Drain(context.Background())) })
		close(release)
		<-w.leaveDone
	})
}

func TestMaxUncommittedSpanOption(t *testing.T) {
	require.Equal(t, defaultKafkaMaxUncommittedSpan, defaultParsedOptions().maxUncommittedSpan)
	for value, want := range map[string]int64{"1": 1, "50": 50, "1000000": 1_000_000} {
		got, err := resolveMaxUncommittedSpan(map[string]string{maxUncommittedSpanOption: value})
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	for _, value := range []string{"0", "-1", "many", "1.5", "1000001"} {
		t.Run("refuses "+value, func(t *testing.T) {
			_, err := (Driver{}).Open(context.Background(), driver.Config{Endpoints: []string{"localhost:1"}, DriverOptions: map[string]string{maxUncommittedSpanOption: value}})
			assertFatalOpenError(t, err, maxUncommittedSpanOption)
		})
	}
}

// The leader epoch lets the next consumer notice that the log was truncated below the position.
func TestSendCommitsCarriesTheLeaderEpoch(t *testing.T) {
	versions := kversion.FromString("2.4.0")
	versions.SetMaxKeyVersion(18, -1) // ApiVersions off, so the client uses these limits as they are
	versions.SetMaxKeyVersion(3, 4)
	versions.SetMaxKeyVersion(10, 1) // FindCoordinator
	versions.SetMaxKeyVersion(8, 7)  // OffsetCommit
	sent := make(chan []kmsg.OffsetCommitRequestTopicPartition, 1)
	client := newWireKafkaClient(t, "commits:9092", versions, func(uint16, int16) bool { return false },
		func(key uint16, version int16, payload []byte) ([]byte, bool) {
			switch key {
			case 3:
				resp := kmsg.NewPtrMetadataResponse()
				resp.Version, resp.ControllerID = version, 1
				resp.Brokers = []kmsg.MetadataResponseBroker{{NodeID: 1, Host: "commits", Port: 9092}}
				return resp.AppendTo(nil), true
			case 10:
				resp := kmsg.NewPtrFindCoordinatorResponse()
				resp.Version, resp.NodeID, resp.Host, resp.Port = version, 1, "commits", 9092
				return resp.AppendTo(nil), true
			case 8:
				req := kmsg.NewPtrOffsetCommitRequest()
				req.SetVersion(version)
				if err := req.ReadFrom(payload); err != nil {
					return nil, false
				}
				sent <- req.Topics[0].Partitions
				resp := kmsg.NewPtrOffsetCommitResponse()
				resp.Version = version
				resp.Topics = []kmsg.OffsetCommitResponseTopic{{Topic: testTopic, Partitions: []kmsg.OffsetCommitResponseTopicPartition{{Partition: 0}}}}
				return resp.AppendTo(nil), true
			}
			return nil, false
		}, kgo.ConsumerGroup("g"))
	c := &consumer{client: client}
	results := c.sendCommits(t.Context(), commitPoints{testPartition(0): {42, 7}, testPartition(1): {1, 7}})
	require.NoError(t, results[testPartition(0)])
	require.ErrorIs(t, results[testPartition(1)], errCommitResponseMissing)
	for _, partition := range <-sent {
		require.EqualValues(t, map[int32]int64{0: 42, 1: 1}[partition.Partition], partition.Offset)
		require.EqualValues(t, 7, partition.LeaderEpoch)
	}
}

const testTopic = "topic"

func testPartition(partition int32) partitionKey {
	return partitionKey{destination: testTopic, partition: partition}
}

type (
	commitPoints = map[partitionKey]commitPoint
	commitErrors = map[partitionKey]error
)

// commitLog stands in for the broker's side of an offset commit. It accepts everything unless answer
// is set. request counts from 1.
type commitLog struct {
	mu     sync.Mutex
	rounds []commitPoints
	answer func(ctx context.Context, request int, points commitPoints) commitErrors
}

func (l *commitLog) send(ctx context.Context, points commitPoints) commitErrors {
	l.mu.Lock()
	l.rounds = append(l.rounds, maps.Clone(points))
	request, answer := len(l.rounds), l.answer
	l.mu.Unlock()
	if answer == nil {
		return nil
	}
	return answer(ctx, request, points)
}

func (l *commitLog) respond(answer func(ctx context.Context, request int, points commitPoints) commitErrors) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.answer = answer
}

// offsets returns every offset sent for a partition, in order.
func (l *commitLog) offsets(key partitionKey) (sent []int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, round := range l.rounds {
		if point, ok := round[key]; ok {
			sent = append(sent, point.offset)
		}
	}
	return sent
}

func (l *commitLog) requests() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.rounds)
}

// testWindow is a consumer without a poll loop. Its client never dials, and the test plays the part
// of the group: it assigns, fetches and revokes.
type testWindow struct {
	*consumer
	t   *testing.T
	log *commitLog
}

func newTestWindow(t *testing.T, cfg driver.ConsumerConfig) *testWindow {
	t.Helper()
	if len(cfg.Destinations) == 0 {
		cfg.Destinations = []string{testTopic}
	}
	client, err := kgo.NewClient(kgo.SeedBrokers("localhost:1"), noDialKafkaOption())
	require.NoError(t, err)
	t.Cleanup(client.Close)
	pollDone := make(chan struct{})
	close(pollDone)
	log := &commitLog{}
	c := &consumer{
		conn: &conn{consumers: make(map[*consumer]struct{}), logger: slog.New(slog.DiscardHandler)}, client: client, cfg: cfg, group: "test-group",
		destinations: cfg.Destinations, budgets: make(map[string]int),
		messages: make(chan driver.InboundMessage, totalPrefetch(cfg)), errors: make(chan error, 8),
		pollCtx: context.Background(), cancelPoll: func() {}, pollDone: pollDone, stopDone: make(chan struct{}),
		settlerCh: make(chan struct{}, 1), rebalanceDrainTimeout: defaultKafkaRebalanceDrainTimeout,
		clock: clock.NewReal(), commitFn: log.send,
		committer: offsetCommitter{turn: make(chan struct{}, 1)}, stopRecommit: func() {},
		owned: make(map[partitionKey]*ownership), leftover: make(map[partitionKey]int),
		unsettled: make(map[string]int), refusedTopics: make(map[string]bool), topicCursor: make(map[string]int), userPaused: make(map[string]bool), warned: make(map[string]bool),
		headTimerChanged: make(chan struct{}, 1), leaveCtx: context.Background(), leaveDone: make(chan struct{}),
	}
	c.rules = windowRules{ordering: cfg.Ordering, span: defaultKafkaMaxUncommittedSpan, now: c.currentTime, due: c.dueTime}
	for i, destination := range cfg.Destinations {
		c.budgets[destination] = cfg.DestinationPrefetch(i)
	}
	c.conn.consumers[c] = struct{}{}
	w := &testWindow{consumer: c, t: t, log: log}
	// franz-go revokes everything it holds while it leaves the group.
	c.leaveFn = func(ctx context.Context) error {
		if held := w.assigned(); len(held) > 0 {
			c.onPartitionsRevoked(ctx, nil, held)
		}
		return nil
	}
	return w
}

// storedPosition returns where a crash would return to, and whether that is everything finished.
func (w *testWindow) storedPosition(key partitionKey) (offset int64, all bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.owned[key].committed, !w.owned[key].unconfirmed()
}

func (w *testWindow) assigned() map[string][]int32 {
	w.mu.Lock()
	defer w.mu.Unlock()
	held := make(map[string][]int32)
	for key := range w.owned {
		held[key.destination] = append(held[key.destination], key.partition)
	}
	return held
}

func (w *testWindow) assign(partitions ...int32) {
	w.onPartitionsAssigned(context.Background(), nil, map[string][]int32{w.destinations[0]: partitions})
}

func (w *testWindow) revoke(partitions ...int32) {
	w.onPartitionsRevoked(context.Background(), nil, map[string][]int32{w.destinations[0]: partitions})
}

func (w *testWindow) lose(partitions ...int32) {
	w.onPartitionsLost(context.Background(), nil, map[string][]int32{w.destinations[0]: partitions})
}

// fetch delivers records from a poll. Each has its own key, and the leader epoch 7.
func (w *testWindow) fetch(key partitionKey, offsets ...int64) {
	w.t.Helper()
	records := make([]*kgo.Record, len(offsets))
	for i, offset := range offsets {
		records[i] = testRecord(key, offset)
	}
	require.True(w.t, w.handleFetches(kafkaTestFetches(key.destination, key.partition, records...)))
}

func testRecord(key partitionKey, offset int64) *kgo.Record {
	return &kgo.Record{
		Topic: key.destination, Partition: key.partition, Offset: offset, LeaderEpoch: 7,
		Key: fmt.Append(nil, "key-", offset), Value: []byte("value"),
	}
}

func offsetRange(first, end int64) (offsets []int64) {
	for offset := first; offset < end; offset++ {
		offsets = append(offsets, offset)
	}
	return offsets
}

// received returns everything waiting in the message channel. Admission runs inside the call that
// allows it, so there is nothing to wait for.
func (w *testWindow) received() (messages []driver.InboundMessage) {
	for {
		select {
		case message, ok := <-w.messages:
			if !ok {
				return messages
			}
			messages = append(messages, message)
		default:
			return messages
		}
	}
}

// started receives like a worker: it claims every delivery.
func (w *testWindow) started() []driver.InboundMessage {
	w.t.Helper()
	messages := w.received()
	for _, message := range messages {
		require.NoError(w.t, message.Settle.(driver.Starter).Start())
	}
	return messages
}

func refOffsets(messages []driver.InboundMessage) []int64 {
	offsets := make([]int64, len(messages))
	for i, message := range messages {
		offsets[i] = message.Ref.Offset
	}
	return offsets
}

func ack(message driver.InboundMessage) error { return message.Settle.Ack(context.Background()) }

func requeue(message driver.InboundMessage) error {
	return message.Settle.Nack(context.Background(), driver.NackOptions{Requeue: true})
}

// inBackground runs a call that may block and returns its result later.
func inBackground(call func() error) <-chan error {
	result := make(chan error, 1)
	go func() { result <- call() }()
	return result
}

func requireBlocked(t *testing.T, result <-chan error) {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-result:
		t.Fatalf("returned %v, want it to wait", err)
	default:
	}
}

// reported returns the errors sent so far, without the ones that only announce a rebalance.
func (w *testWindow) reported() (reported []error) {
	for {
		select {
		case err, ok := <-w.errors:
			if !ok {
				return reported
			}
			if !strings.Contains(err.Error(), "kafka partitions ") {
				reported = append(reported, err)
			}
		default:
			return reported
		}
	}
}

func requireKind(t *testing.T, want driver.Kind, err error) {
	t.Helper()
	kind, ok := driver.Classify(err)
	require.True(t, ok, "%v is not classified", err)
	require.Equal(t, want, kind, "%v", err)
}

// charged checks the three counts of outstanding deliveries against each other.
func (w *testWindow) charged(want int) {
	w.t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	total := 0
	for _, count := range w.unsettled {
		total += count
	}
	require.Equal(w.t, want, total, "slots per destination")
	require.Equal(w.t, want, w.admitted, "slots in all")
}

func (w *testWindow) fetchPaused(key partitionKey) bool {
	return slices.Contains(w.client.PauseFetchPartitions(nil)[key.destination], key.partition)
}

// timed runs a test on a fake clock, which moves only while every goroutine waits.
func timed(t *testing.T, name string, test func(t *testing.T)) {
	t.Helper()
	t.Run(name, func(t *testing.T) { synctest.Test(t, test) })
}

func (w *testWindow) runRecommitLoop() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.recommitLoop(ctx)
	}()
	w.stopRecommit = cancel
	w.t.Cleanup(func() {
		cancel()
		<-done
	})
}

func within(t *testing.T, limit time.Duration, call func()) {
	t.Helper()
	start := time.Now()
	call()
	require.LessOrEqual(t, time.Since(start), limit)
}
