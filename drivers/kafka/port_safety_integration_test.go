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
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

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
	portQuietWindow       = 2 * time.Second
	portSettleQuietWindow = 10 * time.Second
	portCorpus            = 360
	portJoinSettlements   = 5
	portMinAbandoned      = 3
	portOrderCorpus       = 50
	portOwnDueCorpus      = 3
	portOrderDelay        = 500 * time.Millisecond
	portOrderLateBound    = 100 * time.Millisecond
	portShare             = 3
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
	ctx, adminConn, admin := openKafkaAdminTest(t)
	_ = adminConn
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

func (s *portSubscriber) collect(t *testing.T, clk clock.Clock, window time.Duration) (driver.InboundMessage, bool) {
	t.Helper()
	timer := clk.Timer(window)
	defer timer.Stop()
	select {
	case msg, ok := <-s.Messages():
		if !ok {
			t.Fatal("Messages closed while collecting")
		}
		return msg, true
	case <-timer.C:
		return driver.InboundMessage{}, false
	}
}

func (s *portSubscriber) awaitMsg(t *testing.T, clk clock.Clock, what string) driver.InboundMessage {
	t.Helper()
	msg, ok := s.collect(t, clk, portDeliveryTimeout)
	if !ok {
		t.Fatalf("%s: no delivery within %s", what, portDeliveryTimeout)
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

// Every partition has a record ready, so a share that was ignored would deliver more, and one
// that could not be reached would deliver fewer.
func TestPortPrefetchShareHolds(t *testing.T) {
	f := newPortFixture(t, "prefetch-share", portPartitions, nil)
	clk, ctx, keys := f.clock, f.ctx, portKeysByPartition(t)
	f.publish(t, portSequences(len(keys)), keys)
	cfg := f.consumerCfg(portShare)
	cfg.PerDestination = map[string]int{f.topic: portShare}
	sub := f.subscribe(t, f.conn, cfg)
	portWait(t, clk, sub.notes.assigns, portAssignmentTimeout, "consumer assign")

	ledger := newPortLedger(clk)
	held := make([]driver.InboundMessage, 0, portShare)
	var taken []string
	for len(held) < portShare {
		msg, ok := sub.collect(t, clk, portDeliveryTimeout)
		if !ok {
			break
		}
		ledger.received(string(msg.Body))
		taken = append(taken, string(msg.Body))
		held = append(held, msg)
	}
	if len(held) != portShare {
		t.Fatalf("took %d under share %d", len(held), portShare)
	}
	if extra, ok := sub.collect(t, clk, portQuietWindow); ok {
		t.Fatalf("extra delivery %s while share held", extra.Body)
	}
	ledger.acknowledge(ctx, held[0])
	next := sub.awaitMsg(t, clk, "refill after ack")
	if ledger.countReceived(string(next.Body)) > 0 {
		t.Fatalf("refill redelivered %s", next.Body)
	}
	ledger.received(string(next.Body))
	taken = append(taken, string(next.Body))
	if extra, ok := sub.collect(t, clk, portQuietWindow); ok {
		t.Fatalf("second extra delivery %s", extra.Body)
	}
	if err := sub.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	for _, msg := range append([]driver.InboundMessage{next}, held[1:]...) {
		ledger.acknowledge(ctx, msg)
	}
	if err := sub.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	ledger.assertClean(t, taken)
	sub.notes.assertNoFatal(t)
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
	t.Run("does not warn when budget met", func(t *testing.T) {
		logs := newPortLogCapture()
		f := newPortFixture(t, "warn-exact", portWarningPartitions, slog.New(logs))
		sub := f.subscribe(t, f.conn, f.consumerCfg(portWarningPartitions))
		portWait(t, f.clock, sub.notes.assigns, portAssignmentTimeout, "consumer assign")
		q := f.clock.Timer(portWarningQuiet)
		defer q.Stop()
		select {
		case <-logs.notify:
		case <-q.C:
		}
		if ws := logs.warnings(); len(ws) != 0 {
			t.Fatalf("unexpected warnings: %v", ws)
		}
		sub.notes.assertNoFatal(t)
	})
}
