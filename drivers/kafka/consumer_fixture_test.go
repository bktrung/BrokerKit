package kafka

import (
	"context"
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
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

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
	require.True(w.t, w.handleFetches(kafkaTestFetches(w.t, key.destination, key.partition, 0, records...)))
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
