package brokerkit_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"

	//nolint:depguard // wrapper delegates to the in-memory driver for external ordering tests.
	"github.com/bktrung/brokerkit/drivers/inmem"
)

const (
	// These waits are on channels the wrapper closes, so a timeout means the core broke the order
	// and not that the test was slow.
	recordingWaitTimeout   = 10 * time.Second
	recordingRetryInterval = time.Millisecond
)

type recordingEventKind string

const (
	eventPublished        recordingEventKind = "publish returned"
	eventSettled          recordingEventKind = "settle returned"
	eventNacked           recordingEventKind = "nack returned"
	eventProducerCreated  recordingEventKind = "producer created"
	eventConsumerCreated  recordingEventKind = "consumer created"
	eventConsumerDrained  recordingEventKind = "consumer drain returned"
	eventConsumerStopped  recordingEventKind = "consumer stop returned"
	eventConsumerReleased recordingEventKind = "consumer release returned"
	eventProducerClosed   recordingEventKind = "producer close returned"
	eventConnClosed       recordingEventKind = "conn close returned"
	eventHandlerFailed    recordingEventKind = "handler failed"
	eventHandlerHandled   recordingEventKind = "handler handled"
)

// recordingEvent is matched by destination and key, never by position. A driver may deliver a
// message before its Publish returns, so an original's record can land after its copy's.
type recordingEvent struct {
	seq         int
	kind        recordingEventKind
	detail      string
	destination string
	key         string
}

type waitKey struct {
	kind  recordingEventKind
	index int
}

type recordingLog struct {
	mu      sync.Mutex
	next    int
	counts  map[recordingEventKind]int
	events  []recordingEvent
	waiters map[waitKey][]chan struct{}
}

func newRecordingLog() *recordingLog {
	return &recordingLog{counts: make(map[recordingEventKind]int), waiters: make(map[waitKey][]chan struct{})}
}

func (l *recordingLog) record(kind recordingEventKind, detail string) {
	l.append(recordingEvent{kind: kind, detail: detail})
}

func (l *recordingLog) recordMessage(kind recordingEventKind, destination, key string, err error) {
	l.append(recordingEvent{kind: kind, detail: resultDetail(destination+" key="+key, err), destination: destination, key: key})
}

func (l *recordingLog) append(event recordingEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.next++
	event.seq = l.next
	l.counts[event.kind]++
	l.events = append(l.events, event)
	key := waitKey{kind: event.kind, index: l.counts[event.kind]}
	for _, w := range l.waiters[key] {
		close(w)
	}
	delete(l.waiters, key)
}

func (l *recordingLog) observed(kind recordingEventKind) <-chan struct{} {
	return l.observedNth(kind, 1)
}

func (l *recordingLog) observedNth(kind recordingEventKind, index int) <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	w := make(chan struct{})
	if l.counts[kind] >= index {
		close(w)
		return w
	}
	key := waitKey{kind: kind, index: index}
	l.waiters[key] = append(l.waiters[key], w)
	return w
}

func (l *recordingLog) snapshot() []recordingEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

func (l *recordingLog) entries(kind recordingEventKind) []recordingEvent {
	var out []recordingEvent
	for _, e := range l.snapshot() {
		if e.kind == kind {
			out = append(out, e)
		}
	}
	return out
}

func (l *recordingLog) describe() string {
	var b strings.Builder
	for _, e := range l.snapshot() {
		fmt.Fprintf(&b, "\n\t%d: %s", e.seq, e.kind)
		if e.detail != "" {
			fmt.Fprintf(&b, " (%s)", e.detail)
		}
	}
	return b.String()
}

// publishHold sits between the driver call returning and the wrapper returning. The core still
// counts the publish in flight, and cancelling the caller cannot turn it into a failure.
type publishHold struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (h *publishHold) letGo() { h.once.Do(func() { close(h.release) }) }
func (h *publishHold) await() { close(h.started); <-h.release }

// callGate is taken by the first call of its kind.
type callGate struct {
	mu   sync.Mutex
	next map[recordingEventKind]*publishHold
}

func newCallGate() *callGate { return &callGate{next: make(map[recordingEventKind]*publishHold)} }
func (g *callGate) holdNext(kinds ...recordingEventKind) *publishHold {
	g.mu.Lock()
	defer g.mu.Unlock()
	h := &publishHold{started: make(chan struct{}), release: make(chan struct{})}
	for _, k := range kinds {
		g.next[k] = h
	}
	return h
}

func (g *callGate) begin(kind recordingEventKind) *publishHold {
	g.mu.Lock()
	defer g.mu.Unlock()
	h := g.next[kind]
	delete(g.next, kind)
	return h
}

// publishGate holds a publish by its one-based call index, so no clock or arrival order matters.
type publishGate struct {
	mu              sync.Mutex
	calls           int
	inFlight        int
	holds           map[int]*publishHold
	closeCalls      int
	inFlightAtClose int
}

func newPublishGate() *publishGate { return &publishGate{holds: make(map[int]*publishHold)} }
func (g *publishGate) hold(call int) *publishHold {
	g.mu.Lock()
	defer g.mu.Unlock()
	h := &publishHold{started: make(chan struct{}), release: make(chan struct{})}
	g.holds[call] = h
	return h
}

func (g *publishGate) begin() *publishHold {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls++
	g.inFlight++
	h := g.holds[g.calls]
	delete(g.holds, g.calls)
	return h
}

func (g *publishGate) finish() { g.mu.Lock(); g.inFlight--; g.mu.Unlock() }
func (g *publishGate) producerCloseSnapshot() (inFlight, calls int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closeCalls++
	if g.closeCalls == 1 {
		g.inFlightAtClose = g.inFlight
	}
	return g.inFlightAtClose, g.closeCalls
}

type recordingDriver struct {
	inner           inmem.Driver
	log             *recordingLog
	gate            *publishGate
	calls           *callGate
	injected        chan error
	consumerCreated chan struct{}
}

func (d *recordingDriver) Name() string                      { return d.inner.Name() }
func (d *recordingDriver) Capabilities() driver.Capabilities { return d.inner.Capabilities() }
func (d *recordingDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	conn, err := d.inner.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &recordingConn{inner: conn, log: d.log, gate: d.gate, calls: d.calls, injected: d.injected, consumerCreated: d.consumerCreated}, nil
}

type recordingConn struct {
	inner           driver.Conn
	log             *recordingLog
	gate            *publishGate
	calls           *callGate
	injected        chan error
	consumerCreated chan struct{}
	created         sync.Once
}

func (c *recordingConn) Capabilities() driver.Capabilities { return c.inner.Capabilities() }
func (c *recordingConn) BrokerInfo() driver.BrokerInfo     { return c.inner.BrokerInfo() }
func (c *recordingConn) Admin() driver.Admin               { return c.inner.Admin() }
func (c *recordingConn) Ping(ctx context.Context) error    { return c.inner.Ping(ctx) }
func (c *recordingConn) Producer(ctx context.Context, cfg driver.ProducerConfig) (driver.Producer, error) {
	p, err := c.inner.Producer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	c.log.record(eventProducerCreated, "")
	return &recordingProducer{inner: p, log: c.log, gate: c.gate}, nil
}

func (c *recordingConn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	hold := c.calls.begin(eventConsumerCreated)
	con, err := c.inner.Consumer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if hold != nil {
		hold.await()
	}
	c.log.record(eventConsumerCreated, "")
	c.created.Do(func() { close(c.consumerCreated) })
	return &recordingConsumer{
		inner:    con,
		log:      c.log,
		calls:    c.calls,
		errs:     relayConsumerErrors(con.Errors(), c.injected),
		messages: recordingMessages(con, c.log, c.calls),
	}, nil
}

func (c *recordingConn) Close(ctx context.Context) error {
	err := c.inner.Close(ctx)
	c.log.record(eventConnClosed, resultDetail("", err))
	return err
}

type recordingProducer struct {
	inner driver.Producer
	log   *recordingLog
	gate  *publishGate
}

func (p *recordingProducer) Publish(ctx context.Context, msgs ...driver.OutboundMessage) error {
	hold := p.gate.begin()
	err := p.inner.Publish(ctx, msgs...)
	if hold != nil {
		hold.await()
	}
	if len(msgs) == 1 {
		p.log.recordMessage(eventPublished, msgs[0].Destination, string(msgs[0].Key), err)
	} else {
		details := make([]string, len(msgs))
		for i, m := range msgs {
			details[i] = m.Destination + " key=" + string(m.Key)
		}
		p.log.record(eventPublished, resultDetail(strings.Join(details, ","), err))
	}
	p.gate.finish()
	return err
}

func (p *recordingProducer) Close(ctx context.Context) error {
	p.gate.producerCloseSnapshot()
	err := p.inner.Close(ctx)
	p.log.record(eventProducerClosed, resultDetail("", err))
	return err
}

type recordingConsumer struct {
	inner    driver.Consumer
	log      *recordingLog
	calls    *callGate
	errs     <-chan error
	messages <-chan driver.InboundMessage
}

func (c *recordingConsumer) Messages() <-chan driver.InboundMessage { return c.messages }
func (c *recordingConsumer) Errors() <-chan error                   { return c.errs }
func (c *recordingConsumer) Pause(dest ...string) error {
	pauser, ok := c.inner.(driver.Pauser)
	if !ok {
		return driver.ErrUnsupported
	}
	return pauser.Pause(dest...)
}

func (c *recordingConsumer) Resume(dest ...string) error {
	pauser, ok := c.inner.(driver.Pauser)
	if !ok {
		return driver.ErrUnsupported
	}
	return pauser.Resume(dest...)
}

func (c *recordingConsumer) Lag(ctx context.Context) (map[string]int64, error) {
	return c.inner.Lag(ctx)
}

func (c *recordingConsumer) Drain(ctx context.Context) error {
	err := c.inner.Drain(ctx)
	c.log.record(eventConsumerDrained, resultDetail("", err))
	return err
}

func (c *recordingConsumer) Stop(ctx context.Context) error {
	err := c.inner.Stop(ctx)
	if h := c.calls.begin(eventConsumerStopped); h != nil {
		h.await()
	}
	c.log.record(eventConsumerStopped, resultDetail("", err))
	return err
}

func (c *recordingConsumer) Release(ctx context.Context) error {
	err := c.inner.Release(ctx)
	if h := c.calls.begin(eventConsumerReleased); h != nil {
		h.await()
	}
	c.log.record(eventConsumerReleased, resultDetail("", err))
	return err
}

// recordingSettler exists because the core settles the message and not the consumer, so an ack is
// visible only here.
type recordingSettler struct {
	inner       driver.Settler
	log         *recordingLog
	calls       *callGate
	destination string
	key         string
}

// Start passes the claim on, because the core finds it by type assertion.
func (s *recordingSettler) Start() error {
	if starter, ok := s.inner.(driver.Starter); ok {
		return starter.Start()
	}
	return nil
}

func (s *recordingSettler) Ack(ctx context.Context) error {
	err := s.inner.Ack(ctx)
	if h := s.calls.begin(eventSettled); h != nil {
		h.await()
	}
	s.log.recordMessage(eventSettled, s.destination, s.key, err)
	return err
}

func (s *recordingSettler) Nack(ctx context.Context, opt driver.NackOptions) error {
	err := s.inner.Nack(ctx, opt)
	if h := s.calls.begin(eventNacked); h != nil {
		h.await()
	}
	s.log.recordMessage(eventNacked, s.destination, s.key, err)
	return err
}

// recordingMessages relays deliveries through one extra hop. A delivery can sit in that hop while
// the core's drain sees an empty channel. It is then never settled and Stop refuses, so keep
// deliveries off the consumer while the client is closing.
func recordingMessages(inner driver.Consumer, log *recordingLog, calls *callGate) <-chan driver.InboundMessage {
	ch := make(chan driver.InboundMessage)
	go func() {
		defer close(ch)
		for m := range inner.Messages() {
			m.Settle = &recordingSettler{inner: m.Settle, log: log, calls: calls, destination: m.Destination, key: string(m.Key)}
			ch <- m
		}
	}()
	return ch
}

// relayConsumerErrors also carries injected errors, which reach runner paths no public API exposes.
func relayConsumerErrors(inner, injected <-chan error) <-chan error {
	errs := make(chan error)
	go func() {
		defer close(errs)
		for {
			select {
			case err, ok := <-inner:
				if !ok {
					return
				}
				errs <- err
			case err, ok := <-injected:
				if !ok {
					return
				}
				errs <- err
			}
		}
	}()
	return errs
}

func resultDetail(detail string, err error) string {
	if err == nil {
		return detail
	}
	if detail == "" {
		return err.Error()
	}
	return detail + ": " + err.Error()
}

type recordingFixture struct {
	client          *brokerkit.Client
	log             *recordingLog
	gate            *publishGate
	calls           *callGate
	injected        chan error
	consumerCreated <-chan struct{}
}

func newRecordingFixture(t *testing.T, opts ...brokerkit.Option) *recordingFixture {
	t.Helper()
	log, gate, calls := newRecordingLog(), newPublishGate(), newCallGate()
	injected, created := make(chan error, 4), make(chan struct{})
	d := &recordingDriver{inner: inmem.New(), log: log, gate: gate, calls: calls, injected: injected, consumerCreated: created}
	client, err := brokerkit.New(context.Background(), recordingClientConfig(), append([]brokerkit.Option{
		brokerkit.WithDriver(d), brokerkit.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	}, opts...)...)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return &recordingFixture{client: client, log: log, gate: gate, calls: calls, injected: injected, consumerCreated: created}
}

func (f *recordingFixture) injectError(err error) { f.injected <- err }

func recordingClientConfig() brokerkit.Config {
	return brokerkit.Config{
		Env: "test", Service: "orders", InstanceID: "recording-order-tests",
		Broker:    brokerkit.BrokerConfig{Driver: "inmem", ConnectTimeout: 5 * time.Second, DefaultPrefetch: 8},
		Topology:  brokerkit.TopologyConfig{Policy: brokerkit.TopologyDeclare, Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}},
		Codec:     brokerkit.CodecConfig{Default: "json", MaxHeaderBytes: brokerkit.CoreMaxHeaderBytes, MaxBodyBytes: 1 << 20},
		Lifecycle: brokerkit.LifecycleConfig{DrainTimeout: 10 * time.Second, HandlerGrace: time.Second, CloseTimeout: 5 * time.Second},
	}
}

func recordingSubscription(retry brokerkit.RetryConfig, handler brokerkit.Handler) brokerkit.Subscription {
	return brokerkit.Subscription{
		Name: "orders", Topics: []string{"orders.created"}, Concurrency: 1, Prefetch: 4,
		Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}, Retry: retry, HandlerTimeout: 2 * time.Second,
		Handlers: map[string]brokerkit.Handler{"orders.created.v1": handler},
	}
}

// startRecordingRunner returns once the consumer is open. Topology is declared before that, so a
// publish made after it returns cannot miss a destination.
func startRecordingRunner(t *testing.T, f *recordingFixture, sub brokerkit.Subscription) <-chan error {
	t.Helper()
	runner, err := f.client.Subscribe(context.Background(), sub)
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- runner.Run(context.Background()) }()
	waitForChannel(t, f.log, f.consumerCreated, "the runner never opened its consumer")
	return done
}

func waitForChannel(t *testing.T, log *recordingLog, signal <-chan struct{}, what string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), recordingWaitTimeout)
	defer cancel()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s; log:%s", what, log.describe())
	}
}

// waitForChannelWithout reports a forbidden event where it happens. If both are already logged the
// select may pick either, and the caller's later order check still fails.
func waitForChannelWithout(t *testing.T, log *recordingLog, signal <-chan struct{}, forbidden recordingEventKind, what string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), recordingWaitTimeout)
	defer cancel()
	select {
	case <-log.observed(forbidden):
		t.Fatalf("%s; log:%s", what, log.describe())
	case <-signal:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s; log:%s", what, log.describe())
	}
}

// requireNoEventWithin is valid only while the thing that would legitimately cause the event is
// still held. The window bounds detection and is not synchronization.
func requireNoEventWithin(t *testing.T, log *recordingLog, kind recordingEventKind, window time.Duration, what string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), window)
	defer cancel()
	select {
	case <-log.observed(kind):
		t.Fatalf("%s; log:%s", what, log.describe())
	case <-ctx.Done():
	}
}

func waitForResult(t *testing.T, log *recordingLog, done <-chan error, what string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), recordingWaitTimeout)
	defer cancel()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s; log:%s", what, log.describe())
		return nil
	}
}

func requirePending(t *testing.T, log *recordingLog, done <-chan error, what string) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("%s returned while held: err = %v; log:%s", what, err, log.describe())
	default:
	}
}

func requireEntry(t *testing.T, log *recordingLog, kind recordingEventKind, index int, what string) recordingEvent {
	t.Helper()
	entries := log.entries(kind)
	if len(entries) <= index {
		t.Fatalf("%s: want >= %d %q, got %d; log:%s", what, index+1, kind, len(entries), log.describe())
	}
	return entries[index]
}

// requireSuccessorPublish finds a copy, which keeps the original's key and changes the destination.
func requireSuccessorPublish(t *testing.T, log *recordingLog, delivery recordingEvent, what string) recordingEvent {
	t.Helper()
	var found []recordingEvent
	for _, e := range log.entries(eventPublished) {
		if e.key == delivery.key && e.destination != delivery.destination {
			found = append(found, e)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%s: want 1 successor publish of %q, got %d; log:%s", what, delivery.key, len(found), log.describe())
	}
	return found[0]
}

func requirePublishOfKey(t *testing.T, log *recordingLog, key, what string) recordingEvent {
	t.Helper()
	var found []recordingEvent
	for _, e := range log.entries(eventPublished) {
		if e.key == key {
			found = append(found, e)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%s: want 1 publish of %q, got %d; log:%s", what, key, len(found), log.describe())
	}
	return found[0]
}

func requireSameMessage(t *testing.T, log *recordingLog, settled, published recordingEvent, what string) {
	t.Helper()
	if settled.key != published.key || settled.destination != published.destination {
		t.Fatalf("%s: settled %s, want %s; log:%s", what, settled.detail, published.detail, log.describe())
	}
}

func requireOrdered(t *testing.T, log *recordingLog, what string, events ...recordingEvent) {
	t.Helper()
	for i := 1; i < len(events); i++ {
		if events[i].seq <= events[i-1].seq {
			t.Fatalf("%s: %s (seq %d) must follow %s (seq %d); log:%s", what, events[i].kind, events[i].seq, events[i-1].kind, events[i-1].seq, log.describe())
		}
	}
}
