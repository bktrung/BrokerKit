//go:build integration

package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

// The sizes below keep each test in the state it is about.
//
// portCorpus at portHold per delivery outlasts a join, so the holder still has records on every
// partition when the second member arrives.
//
// portTurnaroundShare is also the read-ahead limit. A small one would let the queue run empty,
// and the test would then time a fetch. portTurnaroundBound is far below the 50ms fetch wait,
// which is what a settlement that failed to hand over the next record would cost.
//
// portCooperativeJitter is scheduling allowance for wall-clock measurements.
const (
	portPartitions        = 6
	portDrainTimeout      = time.Second
	portAssignmentMargin  = 8 * time.Second
	portHold              = 150 * time.Millisecond
	portSettleQuietWindow = 10 * time.Second
	portCorpus            = 360
	portJoinSettlements   = 5
	portMinAbandoned      = 3
	portOrderCorpus       = 50
	portOwnDueCorpus      = 3
	portOrderDelay        = 500 * time.Millisecond
	portOrderLateBound    = 100 * time.Millisecond
	portTurnaroundCorpus  = 500
	portTurnaroundShare   = 64
	portTurnaroundBound   = 10 * time.Millisecond
	portAssignmentTimeout = 45 * time.Second
	portDeliveryTimeout   = 15 * time.Second
	portSettleTimeout     = 45 * time.Second
	portCloseTimeout      = 15 * time.Second
	portCooperativeWork   = 150 * time.Millisecond
	portCooperativeJitter = 100 * time.Millisecond
	portWarningPartitions = 3
	portShortBudget       = 4
	portWarningQuiet      = 2 * time.Second
)

var portKeyProbe struct {
	mu     sync.Mutex
	probed bool
	keys   []string
	err    error
}

func portKeysByPartition(t *testing.T) []string {
	t.Helper()
	portKeyProbe.mu.Lock()
	defer portKeyProbe.mu.Unlock()
	if !portKeyProbe.probed {
		// Set before the probe, because Fatalf ends the goroutine inside it. Later tests then
		// report the failure instead of repeating a slow probe.
		portKeyProbe.probed = true
		portKeyProbe.keys, portKeyProbe.err = discoverPartitionKeys(t)
	}
	if portKeyProbe.err != nil || len(portKeyProbe.keys) < portPartitions {
		t.Fatalf("partition key probe = %d keys, err=%v (want %d)", len(portKeyProbe.keys), portKeyProbe.err, portPartitions)
	}
	return portKeyProbe.keys
}

// discoverPartitionKeys finds one key per partition by publishing candidates and reading where
// they land, so the tests do not depend on how the producer hashes a key.
func discoverPartitionKeys(t *testing.T) ([]string, error) {
	f := newPortFixture(t, "key-probe", portPartitions, nil)
	sub := f.subscribe(t, f.conn, f.consumerCfg(40))
	byPart := make(map[int32]string, f.partitions)
	for round := range 4 {
		keys := make([]string, 40)
		for i := range keys {
			keys[i] = fmt.Sprintf("port-probe-key-%d-%d", round, i)
		}
		f.publish(t, keys, keys)
		timer := f.clock.Timer(portDeliveryTimeout)
	drain:
		for len(byPart) < f.partitions {
			select {
			case msg, ok := <-sub.Messages():
				if !ok {
					timer.Stop()
					return nil, errors.New("probe consumer closed")
				}
				if _, seen := byPart[msg.Ref.Partition]; !seen {
					byPart[msg.Ref.Partition] = string(msg.Key)
				}
				if err := msg.Settle.Ack(f.ctx); err != nil {
					timer.Stop()
					return nil, err
				}
			case <-timer.C:
				break drain
			}
		}
		timer.Stop()
		if len(byPart) == f.partitions {
			break
		}
	}
	keys := make([]string, f.partitions)
	for p := range f.partitions {
		k, ok := byPart[int32(p)]
		if !ok {
			return nil, fmt.Errorf("missing key for partition %d", p)
		}
		keys[p] = k
	}
	return keys, nil
}

func portWait[T any](t *testing.T, clk clock.Clock, ch <-chan T, timeout time.Duration, what string) T {
	t.Helper()
	timer := clk.Timer(timeout)
	defer timer.Stop()
	select {
	case v := <-ch:
		return v
	case <-timer.C:
		var zero T
		t.Fatalf("%s: timeout after %s", what, timeout)
		return zero
	}
}

type portFixture struct {
	ctx        context.Context
	clock      clock.Clock
	conn       driver.Conn
	producer   driver.Producer
	admin      *kadm.Client
	topic      string
	partitions int
	group      string
}

func openPortConn(t *testing.T, ctx context.Context, logger *slog.Logger) driver.Conn {
	t.Helper()
	c, err := (Driver{}).Open(ctx, driver.Config{
		Endpoints: []string{kafkaEndpoint}, ClientID: "brokerkit-kafka-port-safety",
		RebalanceDrainTimeout: portDrainTimeout, Logger: logger,
	})
	if err != nil {
		t.Fatalf("Open(%s): %v", kafkaEndpoint, err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), portCloseTimeout)
		defer cancel()
		if err := c.Close(closeCtx); err != nil {
			t.Errorf("Close connection: %v", err)
		}
	})
	return c
}

func newPortFixture(t *testing.T, label string, partitions int, logger *slog.Logger) *portFixture {
	t.Helper()
	ctx, _, admin := openKafkaAdminTest(t)
	topic, group := kafkaTestTopic(t, "port-"+label), kafkaTestTopic(t, "port-"+label+"-grp")
	cleanupKafkaTopics(t, admin, topic)
	cleanupKafkaGroups(t, admin, group)
	connection := openPortConn(t, ctx, logger)
	producer := openTestProducer(t, ctx, connection.(*conn), connection.Capabilities())
	if _, err := connection.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: topic, Partitions: partitions, Durable: true}},
		Policy:       driver.TopologyDeclare, Effective: connection.Capabilities(),
	}); err != nil {
		t.Fatalf("EnsureTopology(%q, %d): %v", topic, partitions, err)
	}
	waitKafkaTopicVisible(t, ctx, admin, topic)
	return &portFixture{
		ctx: ctx, clock: clock.NewReal(), conn: connection, producer: producer,
		admin: admin, topic: topic, partitions: partitions, group: group,
	}
}

// consumerCfg starts at the earliest record. Starting at the latest would race the group's first
// fetch against the publish and could skip records.
func (f *portFixture) consumerCfg(prefetch int) driver.ConsumerConfig {
	return driver.ConsumerConfig{
		Group: f.group, Destinations: []string{f.topic}, Prefetch: prefetch,
		StartAt: driver.StartEarliest, Effective: new(f.conn.Capabilities()),
		Ordering: driver.OrderingPartition,
	}
}

func (f *portFixture) subscribe(t *testing.T, c driver.Conn, cfg driver.ConsumerConfig) *portSubscriber {
	t.Helper()
	sub, err := c.Consumer(f.ctx, cfg)
	if err != nil {
		t.Fatalf("Consumer(%q): %v", cfg.Group, err)
	}
	ps := &portSubscriber{Consumer: sub, notes: watchRebalanceNotes(f.clock, sub)}
	t.Cleanup(func() {
		ps.notes.stop()
		relCtx, cancel := context.WithTimeout(context.Background(), portCloseTimeout)
		defer cancel()
		if err := sub.Release(relCtx); err != nil {
			t.Errorf("Release consumer: %v", err)
		}
	})
	return ps
}

func (f *portFixture) publish(t *testing.T, seqs, keys []string) {
	t.Helper()
	msgs := make([]driver.OutboundMessage, len(seqs))
	for i, s := range seqs {
		msgs[i] = driver.OutboundMessage{Destination: f.topic, Body: []byte(s)}
		if keys != nil {
			msgs[i].Key = []byte(keys[i])
		}
	}
	if err := f.producer.Publish(f.ctx, msgs...); err != nil {
		t.Fatalf("Publish(%d): %v", len(msgs), err)
	}
}

func portSequences(n int) []string {
	out := make([]string, n)
	for i := range n {
		out[i] = fmt.Sprintf("seq-%d", i)
	}
	return out
}

func portKeyedSequences(seqs, keys []string) []string {
	out := make([]string, len(seqs))
	for i := range seqs {
		out[i] = keys[i%len(keys)]
	}
	return out
}

// portLedger counts deliveries and settlements separately. Delivery is at least once, so a
// record may be delivered again, but every record must settle.
type portLedger struct {
	clock    clock.Clock
	mu       sync.Mutex
	recv     map[string]int
	settled  map[string]time.Time
	revoked  map[string]bool
	failed   []string
	progress chan struct{}
}

func newPortLedger(clk clock.Clock) *portLedger {
	return &portLedger{clock: clk, recv: map[string]int{}, settled: map[string]time.Time{}, revoked: map[string]bool{}, progress: make(chan struct{}, 1)}
}

func (l *portLedger) received(seq string) { l.mu.Lock(); l.recv[seq]++; l.mu.Unlock() }

func (l *portLedger) acknowledge(ctx context.Context, msg driver.InboundMessage) {
	seq := string(msg.Body)
	sCtx, cancel := context.WithTimeout(ctx, portSettleTimeout)
	defer cancel()
	err := msg.Settle.Ack(sCtx)
	l.mu.Lock()
	switch {
	case err == nil:
		if _, ok := l.settled[seq]; !ok {
			l.settled[seq] = l.clock.Now()
		}
		select {
		case l.progress <- struct{}{}:
		default:
		}
	case errors.Is(err, ErrRevoked):
		l.revoked[seq] = true
	default:
		l.failed = append(l.failed, fmt.Sprintf("settle %s: %v", seq, err))
	}
	l.mu.Unlock()
}

func (l *portLedger) countReceived(s string) int { l.mu.Lock(); defer l.mu.Unlock(); return l.recv[s] }

func (l *portLedger) settledCount() int { l.mu.Lock(); defer l.mu.Unlock(); return len(l.settled) }

func (l *portLedger) firstSettlement(s string) (time.Time, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	at, ok := l.settled[s]
	return at, ok
}

func (l *portLedger) unsettled(seqs []string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, s := range seqs {
		if _, ok := l.settled[s]; !ok {
			out = append(out, s)
		}
	}
	return out
}

func (l *portLedger) revokedSequences() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, 0, len(l.revoked))
	for s := range l.revoked {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func (l *portLedger) assertClean(t *testing.T, seqs []string) {
	t.Helper()
	l.mu.Lock()
	failed := l.failed
	l.mu.Unlock()
	if len(failed) > 0 {
		t.Fatalf("settlement failures: %v", failed)
	}
	if lost := l.unsettled(seqs); len(lost) > 0 {
		t.Fatalf("lost %d/%d messages: %v (revoked=%d)", len(lost), len(seqs), lost, len(l.revokedSequences()))
	}
}

func (l *portLedger) await(t *testing.T, count int, seqs []string, quietWindow, bound time.Duration, what string) {
	t.Helper()
	deadline := l.clock.Timer(bound)
	defer deadline.Stop()
	var quiet clock.Timer
	var quietC <-chan time.Time
	if quietWindow > 0 {
		quiet = l.clock.Timer(quietWindow)
		defer quiet.Stop()
		quietC = quiet.C
	}
	for l.settledCount() < count {
		select {
		case <-l.progress:
			if quietWindow > 0 {
				quiet.Stop()
				quiet = l.clock.Timer(quietWindow)
				quietC = quiet.C
			}
		case <-quietC:
			return
		case <-deadline.C:
			t.Fatalf("%s: %d/%d settled within %s (unsettled=%v)", what, l.settledCount(), count, bound, l.unsettled(seqs))
		}
	}
}

type portNotes struct {
	clock     clock.Clock
	stopC     chan struct{}
	done      chan struct{}
	once      sync.Once
	mu        sync.Mutex
	failed    []error
	givenUp   []error
	revokedAt chan time.Time
	assigns   chan time.Time
}

func watchRebalanceNotes(clk clock.Clock, c driver.Consumer) *portNotes {
	n := &portNotes{clock: clk, stopC: make(chan struct{}), done: make(chan struct{}), revokedAt: make(chan time.Time, 1), assigns: make(chan time.Time, 1)}
	go func() {
		defer close(n.done)
		for {
			select {
			case <-n.stopC:
				return
			case err, ok := <-c.Errors():
				if !ok {
					return
				}
				if kind, ok := driver.Classify(err); ok && kind == driver.KindNotification {
					switch text := err.Error(); {
					case strings.Contains(text, "partitions assigned"):
						select {
						case n.assigns <- n.clock.Now():
						default:
						}
					case strings.Contains(text, "partitions revoked"), strings.Contains(text, "partitions lost"):
						at := n.clock.Now()
						n.mu.Lock()
						n.givenUp = append(n.givenUp, err)
						n.mu.Unlock()
						select {
						case n.revokedAt <- at:
						default:
						}
					}
					continue
				}
				n.mu.Lock()
				n.failed = append(n.failed, err)
				n.mu.Unlock()
			}
		}
	}()
	return n
}

func (n *portNotes) stop() { n.once.Do(func() { close(n.stopC) }); <-n.done }

func (n *portNotes) assertNoFatal(t *testing.T) {
	t.Helper()
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, err := range n.failed {
		if k, ok := driver.Classify(err); ok && k != driver.KindTransient && k != driver.KindNotification {
			t.Fatalf("unexpected non-transient consumer error: %v", err)
		}
	}
}

func (n *portNotes) revokedPartitions() map[int32]bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	given := map[int32]bool{}
	for _, err := range n.givenUp {
		for text := err.Error(); ; {
			// The text reads map[topic:[0 1]]. Match ":[" so digits in the topic name are not
			// taken for partitions.
			idx := strings.Index(text, ":[")
			if idx < 0 {
				break
			}
			body, rest, ok := strings.Cut(text[idx+2:], "]")
			if !ok {
				break
			}
			for f := range strings.FieldsSeq(body) {
				if p, convErr := strconv.ParseInt(f, 10, 32); convErr == nil {
					given[int32(p)] = true
				}
			}
			text = rest
		}
	}
	return given
}

type portSubscriber struct {
	driver.Consumer
	notes *portNotes
}

func (s *portSubscriber) pump(handle func(driver.InboundMessage)) func() {
	stopC, done := make(chan struct{}), make(chan struct{})
	var once sync.Once
	go func() {
		defer close(done)
		for {
			select {
			case <-stopC:
				return
			case msg, ok := <-s.Messages():
				if !ok {
					return
				}
				handle(msg)
			}
		}
	}()
	return func() { once.Do(func() { close(stopC) }); <-done }
}

func (s *portSubscriber) awaitMsg(t *testing.T, clk clock.Clock, what string) driver.InboundMessage {
	t.Helper()
	msg := portWait(t, clk, s.Messages(), portDeliveryTimeout, what)
	if msg.Settle == nil {
		t.Fatalf("%s: Messages closed", what)
	}
	return msg
}

type portPace struct {
	mu   sync.Mutex
	hold time.Duration
}

func (p *portPace) wait(ctx context.Context, clk clock.Clock) error {
	p.mu.Lock()
	h := p.hold
	p.mu.Unlock()
	if h <= 0 {
		return ctx.Err()
	}
	return clk.Sleep(ctx, h)
}

func (p *portPace) close() { p.mu.Lock(); p.hold = 0; p.mu.Unlock() }

type portLogCapture struct {
	mu      sync.Mutex
	records []portLogRecord
	notify  chan struct{}
}

type portLogRecord struct {
	level   slog.Level
	message string
	attrs   map[string]string
}

func newPortLogCapture() *portLogCapture                           { return &portLogCapture{notify: make(chan struct{}, 1)} }
func (c *portLogCapture) Enabled(context.Context, slog.Level) bool { return true }
func (c *portLogCapture) WithAttrs([]slog.Attr) slog.Handler       { return c }
func (c *portLogCapture) WithGroup(string) slog.Handler            { return c }
func (c *portLogCapture) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]string, r.NumAttrs())
	r.Attrs(func(a slog.Attr) bool { attrs[a.Key] = a.Value.String(); return true })
	c.mu.Lock()
	c.records = append(c.records, portLogRecord{level: r.Level, message: r.Message, attrs: attrs})
	c.mu.Unlock()
	select {
	case c.notify <- struct{}{}:
	default:
	}
	return nil
}

func (c *portLogCapture) warnings() []portLogRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []portLogRecord
	for _, r := range c.records {
		if r.level >= slog.LevelWarn {
			out = append(out, r)
		}
	}
	return out
}

// A second member joins in the middle of the corpus, then leaves with deliveries it never
// settled. Every record must settle at least once, and the abandoned ones only after the leave,
// which shows that they were delivered again.
func TestPortAtLeastOnceAcrossJoinAndLeave(t *testing.T) {
	t.Parallel()
	f := newPortFixture(t, "at-least-once", portPartitions, nil)
	clk, ctx, seqs, ledger := f.clock, f.ctx, portSequences(portCorpus), newPortLedger(f.clock)
	holder := f.subscribe(t, f.conn, f.consumerCfg(portPartitions))
	portWait(t, clk, holder.notes.assigns, portAssignmentTimeout, "holder assign")

	pace := &portPace{hold: portHold}
	f.publish(t, seqs, portKeyedSequences(seqs, portKeysByPartition(t)))
	stopSettler := holder.pump(func(msg driver.InboundMessage) {
		ledger.received(string(msg.Body))
		if pace.wait(ctx, clk) == nil {
			ledger.acknowledge(ctx, msg)
		}
	})
	defer stopSettler()
	ledger.await(t, portJoinSettlements, seqs, 0, portSettleTimeout, "holder pre-join")

	type holding struct {
		seq string
		msg driver.InboundMessage
	}
	var heldMu sync.Mutex
	var held []holding
	heldCh := make(chan struct{}, 1)
	joiner := f.subscribe(t, f.conn, f.consumerCfg(portCorpus))
	stopTaker := joiner.pump(func(msg driver.InboundMessage) {
		ledger.received(string(msg.Body))
		heldMu.Lock()
		held = append(held, holding{seq: string(msg.Body), msg: msg})
		heldMu.Unlock()
		select {
		case heldCh <- struct{}{}:
		default:
		}
	})
	defer stopTaker()
	awaitHeld := func(n int) {
		timer := clk.Timer(portAssignmentTimeout)
		defer timer.Stop()
		for {
			heldMu.Lock()
			got := len(held)
			heldMu.Unlock()
			if got >= n {
				return
			}
			select {
			case <-heldCh:
			case <-timer.C:
				t.Fatalf("joiner held %d/%d", got, n)
			}
		}
	}
	portWait(t, clk, joiner.notes.assigns, portAssignmentTimeout, "joiner assign")
	settledHere := map[string]bool{}
	for i := range portJoinSettlements {
		awaitHeld(i + 1)
		heldMu.Lock()
		h := held[i]
		heldMu.Unlock()
		ledger.acknowledge(ctx, h.msg)
		settledHere[h.seq] = true
	}
	awaitHeld(portJoinSettlements + portMinAbandoned)
	stopTaker()

	heldMu.Lock()
	snap := append([]holding(nil), held...)
	heldMu.Unlock()
	seen := map[string]bool{}
	var abandoned []holding
	for _, h := range snap {
		if !settledHere[h.seq] && !seen[h.seq] {
			seen[h.seq] = true
			abandoned = append(abandoned, h)
		}
	}
	if len(abandoned) < portMinAbandoned {
		t.Fatalf("abandoned = %d, want >= %d", len(abandoned), portMinAbandoned)
	}
	leftAt := clk.Now()
	if err := joiner.Release(ctx); err != nil {
		t.Fatalf("Release joiner: %v", err)
	}
	pace.close()
	ledger.await(t, len(seqs), seqs, portSettleQuietWindow, portSettleTimeout, "corpus post-leave")
	stopSettler()
	ledger.assertClean(t, seqs)
	for _, h := range abandoned {
		if at, ok := ledger.firstSettlement(h.seq); !ok || !at.After(leftAt) {
			t.Fatalf("abandoned %s settled at %v (ok=%t), want after %v", h.seq, at, ok, leftAt)
		}
	}
	holder.notes.assertNoFatal(t)
	joiner.notes.assertNoFatal(t)
}

// A handler that never settles must not block a rebalance for longer than the drain bound. The
// records it held must not be committed. The new owner gets them, and the old owner's late
// settlements are refused.
func TestPortHeldDeliveryDoesNotHoldRevoke(t *testing.T) {
	t.Parallel()
	f := newPortFixture(t, "held-revoke", portPartitions, nil)
	clk, ctx, seqs, ledger := f.clock, f.ctx, portSequences(f.partitions), newPortLedger(f.clock)
	holder := f.subscribe(t, f.conn, f.consumerCfg(f.partitions))
	portWait(t, clk, holder.notes.assigns, portAssignmentTimeout, "holder assign")
	f.publish(t, seqs, portKeysByPartition(t))

	held := make([]driver.InboundMessage, len(seqs))
	for i := range seqs {
		held[i] = holder.awaitMsg(t, clk, "holder delivery")
		if err := held[i].Settle.(driver.Starter).Start(); err != nil { // a revoke waits only for a started one
			t.Fatalf("Start: %v", err)
		}
		ledger.received(string(held[i].Body))
	}
	if got := kafkaDistinctPartitions(held); got != f.partitions {
		t.Fatalf("holder partitions = %d, want %d", got, f.partitions)
	}
	joiner := f.subscribe(t, f.conn, f.consumerCfg(f.partitions))
	assigned := portWait(t, clk, joiner.notes.assigns, portDrainTimeout+portAssignmentMargin, "joiner within drain+margin")

	cCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	offsets, err := f.admin.FetchOffsetsForTopics(cCtx, f.group, f.topic)
	cancel()
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		t.Fatalf("FetchOffsetsForTopics: %v", err)
	}
	for _, msg := range held {
		if resp, ok := offsets.Lookup(f.topic, msg.Ref.Partition); ok && resp.At > msg.Ref.Offset {
			t.Fatalf("p%d committed %d past held %d", msg.Ref.Partition, resp.At, msg.Ref.Offset)
		}
	}
	firstCh := make(chan time.Time, 1)
	stopPump := joiner.pump(func(msg driver.InboundMessage) {
		select {
		case firstCh <- clk.Now():
		default:
		}
		ledger.received(string(msg.Body))
		ledger.acknowledge(ctx, msg)
	})
	defer stopPump()
	portWait(t, clk, firstCh, portDeliveryTimeout, "joiner transferred delivery")
	for _, msg := range held {
		ledger.acknowledge(ctx, msg)
	}
	ledger.await(t, len(seqs), seqs, 0, portSettleTimeout, "all held settled")
	stopPump()
	ledger.assertClean(t, seqs)
	refused := ledger.revokedSequences()
	if len(refused) == 0 {
		t.Fatal("revoke refused zero settlements")
	}
	for _, seq := range refused {
		if ledger.countReceived(seq) < 2 {
			t.Fatalf("%s delivered < 2 times", seq)
		}
		if at, ok := ledger.firstSettlement(seq); !ok || !at.After(assigned) {
			t.Fatalf("%s settled at %v (ok=%t), want after %v", seq, at, ok, assigned)
		}
	}
	holder.notes.assertNoFatal(t)
	joiner.notes.assertNoFatal(t)
}

func TestPortPartitionOrderAndDueTimes(t *testing.T) {
	// One partition is the point here. Every record has the same delay, so due times never
	// decrease along the partition, and its head is always due first.
	t.Run("deferred head order", func(t *testing.T) {
		f := newPortFixture(t, "partition-order", 1, nil)
		clk, ctx, seqs, ledger := f.clock, f.ctx, portSequences(portOrderCorpus), newPortLedger(f.clock)
		cfg := f.consumerCfg(portOrderCorpus)
		cfg.Delays = map[string]time.Duration{f.topic: portOrderDelay}
		pubBefore := clk.Now()
		f.publish(t, seqs, nil)
		pubAfter := clk.Now()
		sub := f.subscribe(t, f.conn, cfg)
		portWait(t, clk, sub.notes.assigns, portAssignmentTimeout, "consumer assign")
		earliest, floor := pubBefore.Add(portOrderDelay), pubAfter.Add(portOrderDelay)
		var releasedAt time.Time
		for i, seq := range seqs {
			msg := sub.awaitMsg(t, clk, fmt.Sprintf("delivery %d", i))
			if msg.Ref.Partition != 0 || msg.Ref.Offset != int64(i) || msg.ReceivedAt.Before(earliest) {
				t.Fatalf("delivery %d = p%d o%d at %s (earliest %s)", i, msg.Ref.Partition, msg.Ref.Offset, msg.ReceivedAt, earliest)
			}
			// A partition delivers one record at a time. A record is late only when measured
			// from its own due time or from the settlement before it, whichever is later.
			latest := floor.Add(portOrderLateBound)
			if i > 0 && releasedAt.After(floor) {
				latest = releasedAt.Add(portOrderLateBound)
			}
			if msg.ReceivedAt.After(latest) {
				t.Fatalf("%s late: %s > %s", seq, msg.ReceivedAt, latest)
			}
			ledger.received(seq)
			ledger.acknowledge(ctx, msg)
			releasedAt = clk.Now()
		}
		ledger.assertClean(t, seqs)
		sub.notes.assertNoFatal(t)
	})
	// The case above bounds every record by the window of one burst. Here each record is bounded
	// by its own publish call, which catches one that is early but still inside a burst's
	// window.
	t.Run("each record own due time", func(t *testing.T) {
		f := newPortFixture(t, "own-due", 1, nil)
		clk, ctx, seqs, ledger := f.clock, f.ctx, portSequences(portOwnDueCorpus), newPortLedger(f.clock)
		cfg := f.consumerCfg(portOwnDueCorpus)
		cfg.Delays = map[string]time.Duration{f.topic: portOrderDelay}
		before, after := make([]time.Time, len(seqs)), make([]time.Time, len(seqs))
		for i, seq := range seqs {
			before[i] = clk.Now()
			f.publish(t, []string{seq}, nil)
			after[i] = clk.Now()
		}
		sub := f.subscribe(t, f.conn, cfg)
		portWait(t, clk, sub.notes.assigns, portAssignmentTimeout, "consumer assign")
		for i, seq := range seqs {
			msg := sub.awaitMsg(t, clk, fmt.Sprintf("delivery %d", i))
			if msg.Ref.Partition != 0 || msg.Ref.Offset != int64(i) ||
				msg.ReceivedAt.Before(before[i].Add(portOrderDelay)) ||
				msg.ReceivedAt.After(after[i].Add(portOrderDelay+portOrderLateBound)) {
				t.Fatalf("%s out of window: %s", seq, msg.ReceivedAt)
			}
			ledger.received(seq)
			ledger.acknowledge(ctx, msg)
		}
		ledger.assertClean(t, seqs)
		sub.notes.assertNoFatal(t)
	})
}

// All records share a key and so a partition. The gap between two deliveries is then the time
// from a settlement to the next record, not a record another partition had ready.
func TestPortTurnaroundAfterSettle(t *testing.T) {
	f := newPortFixture(t, "turnaround", portPartitions, nil)
	clk, ctx, seqs, ledger := f.clock, f.ctx, portSequences(portTurnaroundCorpus), newPortLedger(f.clock)
	keys := make([]string, portTurnaroundCorpus)
	for i := range keys {
		keys[i] = "port-turnaround-key"
	}
	f.publish(t, seqs, keys)
	sub := f.subscribe(t, f.conn, f.consumerCfg(portTurnaroundShare))
	portWait(t, clk, sub.notes.assigns, portAssignmentTimeout, "consumer assign")

	samples := make([]time.Duration, 0, portTurnaroundCorpus-1)
	var part int32 = -1
	var settled time.Time
	for i := range portTurnaroundCorpus {
		msg := sub.awaitMsg(t, clk, fmt.Sprintf("delivery %d", i))
		arrived := clk.Now()
		if i == 0 {
			part = msg.Ref.Partition
		} else if msg.Ref.Partition != part {
			t.Fatalf("delivery %d partition %d != %d", i, msg.Ref.Partition, part)
		}
		if !settled.IsZero() {
			samples = append(samples, arrived.Sub(settled))
		}
		ledger.received(string(msg.Body))
		ledger.acknowledge(ctx, msg)
		settled = clk.Now()
	}
	slices.Sort(samples)
	p99 := samples[min(max((len(samples)*99+99)/100-1, 0), len(samples)-1)]
	if p99 > portTurnaroundBound {
		t.Fatalf("turnaround p99 = %s, want <= %s", p99, portTurnaroundBound)
	}
	if err := sub.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if err := sub.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	sub.notes.assertNoFatal(t)
}

func TestPortCooperativeKeepsRetainedPartitionsDelivering(t *testing.T) {
	t.Parallel()
	f := newPortFixture(t, "cooperative-kept", portPartitions, nil)
	clk, ctx, seqs, ledger := f.clock, f.ctx, portSequences(portCorpus), newPortLedger(f.clock)
	f.publish(t, seqs, portKeyedSequences(seqs, portKeysByPartition(t)))

	var traceMu sync.Mutex
	byPart := map[int32][]time.Time{}
	traceCh := make(chan struct{}, 1)
	awaitTrace := func(want int, count func() int, what string) {
		timer := clk.Timer(portAssignmentTimeout)
		defer timer.Stop()
		for {
			traceMu.Lock()
			got := count()
			traceMu.Unlock()
			if got >= want {
				return
			}
			select {
			case <-traceCh:
			case <-timer.C:
				t.Fatalf("%s: %d/%d partitions", what, got, want)
			}
		}
	}

	holder := f.subscribe(t, f.conn, f.consumerCfg(f.partitions))
	portWait(t, clk, holder.notes.assigns, portAssignmentTimeout, "holder assign")
	pace := &portPace{hold: portCooperativeWork}
	var handlers sync.WaitGroup
	stopSettler := holder.pump(func(msg driver.InboundMessage) {
		ledger.received(string(msg.Body))
		traceMu.Lock()
		byPart[msg.Ref.Partition] = append(byPart[msg.Ref.Partition], clk.Now())
		traceMu.Unlock()
		select {
		case traceCh <- struct{}{}:
		default:
		}
		// Handle deliveries concurrently, as the SDK does. One at a time would space a
		// partition's deliveries by the work of all the partitions.
		handlers.Go(func() {
			if pace.wait(ctx, clk) == nil {
				ledger.acknowledge(ctx, msg)
			}
		})
	})
	defer stopSettler()
	awaitTrace(f.partitions, func() int {
		n := 0
		for _, ts := range byPart {
			if len(ts) >= 2 {
				n++
			}
		}
		return n
	}, "warmup")

	joiningAt := clk.Now()
	joiner := f.subscribe(t, f.conn, f.consumerCfg(f.partitions))
	joinerFirst := make(chan time.Time, 1)
	stopJoiner := joiner.pump(func(msg driver.InboundMessage) {
		select {
		case joinerFirst <- clk.Now():
		default:
		}
		ledger.received(string(msg.Body))
		ledger.acknowledge(ctx, msg)
	})
	defer stopJoiner()
	boundary := portWait(t, clk, joiner.notes.assigns, portAssignmentTimeout, "joiner assign")
	revBoundary := portWait(t, clk, holder.notes.revokedAt, portAssignmentTimeout, "holder revoke")
	awaitTrace(f.partitions/2, func() int {
		n := 0
		for _, ts := range byPart {
			if len(ts) > 0 && !ts[len(ts)-1].Before(revBoundary) {
				n++
			}
		}
		return n
	}, "post-revoke")
	portWait(t, clk, joinerFirst, portDeliveryTimeout, "joiner first delivery")
	pace.close()
	ledger.await(t, len(seqs), seqs, portSettleQuietWindow, portSettleTimeout, "corpus post-join")
	stopSettler()
	handlers.Wait()
	ledger.assertClean(t, seqs)

	// Only partitions the holder kept count. An eager rebalance would revoke all of them, so
	// none would be left to measure and the test would fail below.
	givenUp := holder.notes.revokedPartitions()
	if len(givenUp) == 0 {
		t.Fatal("holder revoked no partitions")
	}
	var worst time.Duration
	kept := 0
	traceMu.Lock()
	for p, ts := range byPart {
		if givenUp[p] {
			continue
		}
		var before, after time.Time
		for _, at := range ts {
			if at.Before(revBoundary) {
				before = at
			} else if after.IsZero() {
				after = at
			}
		}
		if !before.IsZero() && !after.IsZero() {
			kept++
			worst = max(worst, after.Sub(before))
		}
	}
	traceMu.Unlock()
	if kept == 0 {
		t.Fatal("no retained partitions delivered across rebalance")
	}
	// A commit that arrives while the group is rebalancing waits for that round, and the next
	// delivery waits for the commit. A cooperative join takes two rounds, so allow half of it. A
	// member that stopped its kept partitions for the whole join would still exceed this.
	if bound := portCooperativeWork + boundary.Sub(joiningAt)/2 + portCooperativeJitter; worst > bound {
		t.Fatalf("kept partition gap %s > bound %s", worst, bound)
	}
	holder.notes.assertNoFatal(t)
	joiner.notes.assertNoFatal(t)
}

func TestPortUnderpartitionedSubscriptionWarnings(t *testing.T) {
	t.Parallel()
	// The warning describes the subscription, not one assignment. A deployment whose members
	// come and go would otherwise log it on every rebalance.
	t.Run("warns once across rebalance", func(t *testing.T) {
		logs := newPortLogCapture()
		f := newPortFixture(t, "warn-short", portWarningPartitions, slog.New(logs))
		sub := f.subscribe(t, f.conn, f.consumerCfg(portShortBudget))
		portWait(t, f.clock, sub.notes.assigns, portAssignmentTimeout, "consumer assign")
		timer := f.clock.Timer(portAssignmentTimeout)
		for len(logs.warnings()) < 1 {
			select {
			case <-logs.notify:
			case <-timer.C:
				t.Fatal("expected underpartitioned warning")
			}
		}
		timer.Stop()
		w := logs.warnings()[0]
		if w.attrs["destination"] != f.topic || w.attrs["assigned_partitions"] != fmt.Sprint(portWarningPartitions) ||
			w.attrs["budget"] != fmt.Sprint(portShortBudget) || w.attrs["lever"] == "" ||
			!strings.Contains(strings.ToLower(w.message), "partition count") || !strings.Contains(strings.ToLower(w.message), "re-map") {
			t.Fatalf("unexpected warning: %+v", w)
		}
		// The peer is short of partitions too, so it gets its own logger. Its warning must not
		// be counted.
		peer := f.subscribe(t, openPortConn(t, f.ctx, slog.New(newPortLogCapture())), f.consumerCfg(portShortBudget))
		portWait(t, f.clock, peer.notes.assigns, portAssignmentTimeout, "peer assign")
		if err := peer.Release(f.ctx); err != nil {
			t.Fatalf("Release peer: %v", err)
		}
		portWait(t, f.clock, sub.notes.assigns, portAssignmentTimeout, "consumer reassign")
		q := f.clock.Timer(portWarningQuiet)
		defer q.Stop()
		select {
		case <-logs.notify:
		case <-q.C:
		}
		if len(logs.warnings()) != 1 {
			t.Fatalf("warned %d times, want 1", len(logs.warnings()))
		}
		sub.notes.assertNoFatal(t)
		peer.notes.assertNoFatal(t)
	})
}

type rebalanceNotificationMessage struct {
	ID string `json:"id"`
}

func kafkaPublicTestConfig() brokerkit.Config {
	return brokerkit.Config{
		Env:     "test",
		Service: "kafka-rebalance-notification",
		Broker: brokerkit.BrokerConfig{
			Driver: "kafka", Endpoints: []string{kafkaEndpoint},
			ConnectTimeout: 10 * time.Second, DefaultPrefetch: 1,
		},
		Topology: brokerkit.TopologyConfig{Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}},
		Codec:    brokerkit.CodecConfig{Default: "json", MaxHeaderBytes: brokerkit.CoreMaxHeaderBytes, MaxBodyBytes: 1 << 20},
		Lifecycle: brokerkit.LifecycleConfig{
			DrainTimeout: 10 * time.Second, HandlerGrace: time.Second,
			CloseTimeout: time.Second, RebalanceDrainTimeout: time.Second,
		},
	}
}

type recordingKafkaDriver struct{ created chan *consumer }

func (*recordingKafkaDriver) Name() string                     { return "kafka" }
func (recordingKafkaDriver) Capabilities() driver.Capabilities { return (Driver{}).Capabilities() }

func (d *recordingKafkaDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	opened, err := (Driver{}).Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &recordingKafkaConn{Conn: opened, created: d.created}, nil
}

type recordingKafkaConn struct {
	driver.Conn
	created chan *consumer
}

func (c *recordingKafkaConn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	val, err := c.Conn.Consumer(ctx, cfg)
	if err == nil {
		if cv, ok := val.(*consumer); ok {
			select {
			case c.created <- cv:
			default:
			}
		}
	}
	return val, err
}

func waitRunnerStop(t *testing.T, runDone <-chan error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	select {
	case err := <-runDone:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("Runner.Run: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Runner.Run did not stop")
	}
}

func TestPublicRunnerConsumesKafkaMessagesAfterAssignmentNotification(t *testing.T) {
	t.Parallel()
	requireBroker(t)
	adminCtx, _, admin := openKafkaAdminTest(t)
	topic := kafkaTestTopic(t, "public-runner")
	group := kafkaTestTopic(t, "public-runner-group")
	cleanupKafkaTopics(t, admin,
		fmt.Sprintf("brokerkit.test.%s.medium", topic),
		fmt.Sprintf("brokerkit.test.%s.dlq.%s", topic, group),
		fmt.Sprintf("brokerkit.test.unknown.dlq.%s", group),
	)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, adminCtx, fmt.Sprintf("brokerkit.test.%s.medium", topic), 1)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	client, err := brokerkit.New(ctx, kafkaPublicTestConfig(),
		brokerkit.WithDriver(Driver{}), brokerkit.WithTopology(brokerkit.TopologyDeclare), brokerkit.WithPublishTopics(topic),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = client.Close(context.Background())
		}
	})

	const (
		eventType = "kafka.rebalance.notification.v1"
		published = 5
	)
	var (
		arrivals atomic.Int64
		mu       sync.Mutex
		received = make(map[string]int, published)
		done     = make(chan struct{})
		once     sync.Once
	)
	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name: group, Topics: []string{topic}, Concurrency: 1, Prefetch: 1,
		Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}, Retry: brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: 5 * time.Second,
		Handlers: map[string]brokerkit.Handler{
			eventType: brokerkit.HandlerFunc(func(_ context.Context, ev *brokerkit.Event) error {
				var msg rebalanceNotificationMessage
				if err := ev.Decode(&msg); err != nil {
					return brokerkit.Terminal(err)
				}
				mu.Lock()
				received[ev.ID()]++
				mu.Unlock()
				if arrivals.Add(1) == published {
					once.Do(func() { close(done) })
				}
				return nil
			}),
		},
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()

	want := make(map[string]struct{}, published)
	for i := range published {
		msg := rebalanceNotificationMessage{ID: fmt.Sprintf("message-%d", i)}
		id, err := client.Publisher().Publish(ctx, eventType, msg, brokerkit.WithTopic(topic), brokerkit.WithIdempotencyKey(msg.ID))
		if err != nil {
			t.Fatalf("Publish(%q): %v", msg.ID, err)
		}
		want[id] = struct{}{}
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("received %d/%d: %v", arrivals.Load(), published, ctx.Err())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(received) != len(want) {
		t.Fatalf("received = %#v, want %#v", received, want)
	}
	for id := range want {
		if received[id] != 1 {
			t.Fatalf("id %q count = %d, want 1", id, received[id])
		}
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true
	waitRunnerStop(t, runDone)
}

func TestPublicRunnerReconnectsAfterTransientConsumerError(t *testing.T) {
	t.Parallel()
	requireBroker(t)
	adminCtx, _, admin := openKafkaAdminTest(t)
	topic, group := kafkaTestTopic(t, "public-reconnect"), kafkaTestTopic(t, "public-reconnect-group")
	physical := fmt.Sprintf("brokerkit.test.%s.medium", topic)
	cleanupKafkaTopics(t, admin, physical)
	cleanupKafkaGroups(t, admin, group)
	createKafkaTopic(t, admin, adminCtx, physical, 1)

	drv := &recordingKafkaDriver{created: make(chan *consumer, 8)}
	client, err := brokerkit.New(context.Background(), kafkaPublicTestConfig(),
		brokerkit.WithDriver(drv), brokerkit.WithTopology(brokerkit.TopologyNone),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	closed := false
	runCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		if !closed {
			_ = client.Close(context.Background())
		}
	})
	runner, err := client.Subscribe(runCtx, brokerkit.Subscription{
		Name: group, Topics: []string{topic}, Concurrency: 1, Prefetch: 1,
		Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}, Retry: brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: 5 * time.Second,
		Handlers: map[string]brokerkit.Handler{
			"kafka.rebalance.notification.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error { return nil }),
		},
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(runCtx) }()

	awaitConsumer := func(label string) *consumer {
		t.Helper()
		ctx, c := context.WithTimeout(context.Background(), 15*time.Second)
		defer c()
		select {
		case cv := <-drv.created:
			waitForKafkaConsumerState(t, cv, label, func() bool {
				cv.mu.Lock()
				defer cv.mu.Unlock()
				return len(cv.owned) > 0
			})
			return cv
		case <-ctx.Done():
			t.Fatalf("consumer not created for %s: %v", label, ctx.Err())
			return nil
		}
	}
	first := awaitConsumer("initial assignment")
	select {
	case err := <-runDone:
		t.Fatalf("Runner.Run stopped on assignment notification: %v", err)
	case <-time.After(time.Second):
	}
	first.sendError(classify("consumer", driver.KindTransient, errors.New("injected transient consumer failure")))
	if second := awaitConsumer("reconnected assignment"); second == first {
		t.Fatal("transient consumer error reused original consumer")
	}
	cancel()
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true
	waitRunnerStop(t, runDone)
}

const windowHotKey = "hot"

// windowLedger is the test's own account of what was published and what was finished.
type windowLedger struct {
	mu        sync.Mutex
	published map[int32]map[int64]bool // offset to whether a handler finished it
	total     int
	finished  int
	running   map[string]map[string]int // handlers per unit of order and member
	released  map[string]bool           // members whose handlers may outlive their partitions
	overlaps  []string
	handled   map[string]int // finished handler calls per member
}

func (l *windowLedger) publish(partition int32, offset int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.published[partition] == nil {
		l.published[partition] = make(map[int64]bool)
	}
	if _, known := l.published[partition][offset]; !known { // a handler can be faster than the producer's callback
		l.published[partition][offset] = false
	}
	l.total++
}

func (l *windowLedger) begin(member, unit string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if unit == "" || l.released[member] {
		return
	}
	others := 0
	for name, count := range l.running[unit] {
		if !l.released[name] {
			others += count
		}
	}
	if others > 0 {
		l.overlaps = append(l.overlaps, unit)
	}
	if l.running[unit] == nil {
		l.running[unit] = make(map[string]int)
	}
	l.running[unit][member]++
}

// release says that member gives its partitions back without waiting for its handlers. The next owner
// may then run beside them.
func (l *windowLedger) release(member string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.released[member] = true
}

func (l *windowLedger) end(member, unit string, ref driver.BrokerRef) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.running[unit][member] > 0 {
		l.running[unit][member]--
	}
	l.handled[member]++
	if l.published[ref.Partition] == nil {
		l.published[ref.Partition] = make(map[int64]bool)
	}
	if !l.published[ref.Partition][ref.Offset] {
		l.published[ref.Partition][ref.Offset] = true
		l.finished++
	}
}

func (l *windowLedger) counts(member string) (total, finished, handled int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.total, l.finished, l.handled[member]
}

// checkCommits fails when a stored position lies above a record nobody finished. A crash would then
// lose that record. Read the positions before the ledger: a handler finishes before its commit.
func (l *windowLedger) checkCommits(t *testing.T, ctx context.Context, admin *kadm.Client, group, topic string) map[int32]int64 {
	t.Helper()
	offsets, err := admin.FetchOffsets(ctx, group)
	if err != nil {
		t.Fatalf("FetchOffsets: %v", err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	committed := make(map[int32]int64)
	offsets.Each(func(o kadm.OffsetResponse) {
		if o.Topic != topic || o.Err != nil {
			return
		}
		committed[o.Partition] = o.At
		for offset, finished := range l.published[o.Partition] {
			if offset < o.At && !finished {
				t.Errorf("partition %d: stored position %d is above the unfinished offset %d", o.Partition, o.At, offset)
			}
		}
	})
	return committed
}

// windowMember is one instance: a connection, a consumer and its workers.
type windowMember struct {
	name     string
	conn     *conn
	consumer driver.Consumer
	workers  sync.WaitGroup
}

func joinWindow(t *testing.T, ctx context.Context, l *windowLedger, name string, cfg driver.ConsumerConfig) *windowMember {
	t.Helper()
	opened, err := (Driver{}).Open(ctx, driver.Config{
		Endpoints: []string{kafkaEndpoint}, ClientID: name, RebalanceDrainTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	m := &windowMember{name: name, conn: opened.(*conn)}
	t.Cleanup(func() { _ = m.conn.Close(context.WithoutCancel(ctx)) })
	m.consumer = openTestConsumer(t, ctx, m.conn, cfg)
	t.Cleanup(func() { // a no-op after a clean end; otherwise it lets the workers finish
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_ = m.consumer.Release(ctx)
		if !m.waitForWorkers(ctx) {
			t.Errorf("%s: the workers did not finish", name)
		}
	})
	for range 32 {
		m.workers.Go(func() {
			for message := range m.consumer.Messages() {
				if message.Settle.(driver.Starter).Start() != nil {
					continue // the partition moved
				}
				unit := ""
				switch cfg.Ordering {
				case driver.OrderingKey:
					unit = string(message.Key)
				case driver.OrderingPartition:
					unit = fmt.Sprint(message.Ref.Partition)
				}
				l.begin(name, unit)
				work := 5 * time.Millisecond
				if cfg.Ordering != driver.OrderingPartition && message.Ref.Offset%100 == 0 {
					work = 300 * time.Millisecond // later records finish first, so the stored position has to wait
				}
				time.Sleep(work)
				l.end(name, unit, message.Ref)
				if err := message.Settle.Ack(ctx); err != nil && ctx.Err() == nil && !errors.Is(err, driver.ErrDeliveryLost) {
					t.Errorf("%s: Ack(%s): %v", name, message.Ref.Raw, err)
				}
			}
		})
	}
	return m
}

func (m *windowMember) waitForWorkers(ctx context.Context) bool {
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.workers.Wait()
	}()
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}

// stop asks again while handlers still run, because Stop refuses until every delivery is settled.
func (m *windowMember) stop(ctx context.Context) error {
	for {
		err := m.consumer.Stop(ctx)
		if !errors.Is(err, driver.ErrResourcesOutstanding) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (m *windowMember) end(t *testing.T, ctx context.Context, end func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := end(ctx); err != nil {
		t.Fatalf("%s: end: %v", m.name, err)
	}
	if !m.waitForWorkers(ctx) {
		t.Fatalf("%s: the workers did not finish", m.name)
	}
	if err := m.conn.Close(ctx); err != nil {
		t.Fatalf("%s: close: %v", m.name, err)
	}
}

// TestWindowSurvivesRebalances has a third consumer come and go while records arrive. Nothing may be
// lost, and no stored position may pass a record that nobody finished.
func TestWindowSurvivesRebalances(t *testing.T) {
	t.Parallel()
	const (
		partitions = 8
		records    = 4_000
		rounds     = 5
		batch      = 40
	)
	for name, ordering := range map[string]driver.Ordering{
		"unordered": driver.OrderingNone, "ordered by key": driver.OrderingKey, "ordered by partition": driver.OrderingPartition,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, base, admin, topic, group := setupConsumerTopic(t, "window", partitions)
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
			defer cancel()
			l := &windowLedger{published: map[int32]map[int64]bool{}, running: map[string]map[string]int{}, released: map[string]bool{}, handled: map[string]int{}}
			cfg := driver.ConsumerConfig{
				Group: group, Destinations: []string{topic}, Prefetch: 64,
				PerDestination: map[string]int{topic: 64}, Ordering: ordering,
			}

			joinsDone, published := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(published)
				joining := true
				for sent := 0; (joining || sent < records) && ctx.Err() == nil; sent += batch {
					for i := range batch {
						key := fmt.Sprintf("key-%d", (sent+i)%997)
						if i%20 == 0 {
							key = windowHotKey
						}
						base.client.Produce(ctx, &kgo.Record{Topic: topic, Key: []byte(key), Value: []byte("value")}, func(r *kgo.Record, err error) {
							if err != nil {
								if ctx.Err() != nil {
									return
								}
								t.Errorf("produce: %v", err)
								return
							}
							l.publish(r.Partition, r.Offset)
						})
					}
					select {
					case <-joinsDone:
						joining = false
					case <-time.After(batch * time.Second / 800):
					}
				}
				if err := base.client.Flush(ctx); err != nil && ctx.Err() == nil {
					t.Errorf("flush: %v", err)
				}
			}()
			defer func() {
				cancel()
				<-published
			}()

			permanent := []*windowMember{joinWindow(t, ctx, l, "first", cfg), joinWindow(t, ctx, l, "second", cfg)}
			await := func(what string, holds func() bool) {
				t.Helper()
				for !holds() {
					select {
					case <-ctx.Done():
						total, finished, _ := l.counts("")
						t.Fatalf("no %s: %d of %d records finished", what, finished, total)
					case <-time.After(20 * time.Millisecond):
					}
				}
			}
			for round := range rounds {
				guest := joinWindow(t, ctx, l, fmt.Sprintf("guest-%d", round), cfg)
				await("work for the third consumer", func() bool { _, _, handled := l.counts(guest.name); return handled >= 20 })
				if round%2 == 0 {
					guest.end(t, ctx, guest.stop)
				} else {
					l.release(guest.name)
					guest.end(t, ctx, guest.consumer.Release) // with deliveries unfinished
				}
				l.checkCommits(t, ctx, admin, group, topic)
			}
			close(joinsDone)
			<-published
			await("end of the corpus", func() bool { total, finished, _ := l.counts(""); return finished == total })
			for _, m := range permanent {
				m.end(t, ctx, m.stop)
			}

			committed := l.checkCommits(t, ctx, admin, group, topic)
			ends, err := admin.ListEndOffsets(ctx, topic)
			if err != nil {
				t.Fatal(err)
			}
			ends.Each(func(o kadm.ListedOffset) {
				if committed[o.Partition] != o.Offset {
					t.Errorf("partition %d: stored position %d, want the end %d", o.Partition, committed[o.Partition], o.Offset)
				}
			})
			if total, _, _ := l.counts(""); total < records {
				t.Errorf("published %d records, want at least %d", total, records)
			}
			if len(l.overlaps) > 0 {
				t.Errorf("%d handlers ran beside another one for the same unit of order, first %q", len(l.overlaps), l.overlaps[0])
			}

			late := openTestConsumer(t, ctx, base, cfg)
			for assigned := false; !assigned; {
				select {
				case err := <-late.Errors():
					assigned = strings.Contains(err.Error(), "kafka partitions assigned")
				case <-ctx.Done():
					t.Fatal("the last consumer got no partitions")
				}
			}
			expectNoKafkaMessage(t, late, 2*time.Second)
		})
	}
}
