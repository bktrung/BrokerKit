package brokerkit

import (
	"context"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

var (
	_ driver.Driver   = (*stubDriver)(nil)
	_ driver.Conn     = (*stubConn)(nil)
	_ driver.Producer = (*stubProducer)(nil)
	_ driver.Consumer = (*stubConsumer)(nil)
	_ driver.Admin    = (*stubAdmin)(nil)
	_ driver.Settler  = (*stubDelivery)(nil)
	_ Observer        = (*stubObserver)(nil)
)

type stubDriver struct {
	name   string
	caps   driver.Capabilities
	conn   *stubConn
	onOpen func(ctx context.Context, cfg driver.Config) (driver.Conn, error)

	mu        sync.Mutex
	openCalls []driver.Config
}

func (d *stubDriver) Name() string {
	if d.name == "" {
		return "stub"
	}
	return d.name
}

func (d *stubDriver) Capabilities() driver.Capabilities {
	return d.caps
}

func (d *stubDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	d.mu.Lock()
	d.openCalls = append(d.openCalls, cfg)
	conn := d.conn
	d.mu.Unlock()

	if d.onOpen != nil {
		return d.onOpen(ctx, cfg)
	}
	if conn != nil {
		return conn, nil
	}
	return &stubConn{caps: d.caps}, nil
}

func (d *stubDriver) opens() []driver.Config {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.openCalls)
}

type stubConn struct {
	caps       driver.Capabilities
	info       driver.BrokerInfo
	producer   *stubProducer
	consumer   *stubConsumer
	admin      *stubAdmin
	onProducer func(ctx context.Context, cfg driver.ProducerConfig) (driver.Producer, error)
	onConsume  func(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error)
	onPing     func(ctx context.Context) error
	onClose    func(ctx context.Context) error

	mu            sync.Mutex
	producerCalls []driver.ProducerConfig
	consumerCalls []driver.ConsumerConfig
	closeCalls    int
}

func (c *stubConn) Capabilities() driver.Capabilities {
	return c.caps
}

func (c *stubConn) BrokerInfo() driver.BrokerInfo { return c.info }

func (c *stubConn) Producer(ctx context.Context, cfg driver.ProducerConfig) (driver.Producer, error) {
	c.mu.Lock()
	c.producerCalls = append(c.producerCalls, cfg)
	p := c.producer
	c.mu.Unlock()

	if c.onProducer != nil {
		return c.onProducer(ctx, cfg)
	}
	if p != nil {
		return p, nil
	}
	return &stubProducer{}, nil
}

func (c *stubConn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	c.mu.Lock()
	c.consumerCalls = append(c.consumerCalls, cfg)
	consumer := c.consumer
	c.mu.Unlock()

	if c.onConsume != nil {
		return c.onConsume(ctx, cfg)
	}
	if consumer != nil {
		return consumer, nil
	}
	return newStubConsumer(), nil
}

func (c *stubConn) Admin() driver.Admin {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.admin != nil {
		return c.admin
	}
	c.admin = &stubAdmin{}
	return c.admin
}

func (c *stubConn) Ping(ctx context.Context) error {
	if c.onPing != nil {
		return c.onPing(ctx)
	}
	return nil
}

func (c *stubConn) Close(ctx context.Context) error {
	c.mu.Lock()
	c.closeCalls++
	c.mu.Unlock()

	if c.onClose != nil {
		return c.onClose(ctx)
	}
	return nil
}

func (c *stubConn) producers() []driver.ProducerConfig {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.producerCalls)
}

func (c *stubConn) consumers() []driver.ConsumerConfig {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.consumerCalls)
}

func (c *stubConn) closes() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeCalls
}

type stubProducer struct {
	onPublish func(ctx context.Context, msgs ...driver.OutboundMessage) error
	onClose   func(ctx context.Context) error

	mu           sync.Mutex
	publishCalls [][]driver.OutboundMessage
	closeCalls   int
}

func (p *stubProducer) Publish(ctx context.Context, msgs ...driver.OutboundMessage) error {
	p.mu.Lock()
	p.publishCalls = append(p.publishCalls, slices.Clone(msgs))
	p.mu.Unlock()

	if p.onPublish != nil {
		return p.onPublish(ctx, msgs...)
	}
	return nil
}

func (p *stubProducer) Close(ctx context.Context) error {
	p.mu.Lock()
	p.closeCalls++
	p.mu.Unlock()

	if p.onClose != nil {
		return p.onClose(ctx)
	}
	return nil
}

func (p *stubProducer) published() [][]driver.OutboundMessage {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([][]driver.OutboundMessage, len(p.publishCalls))
	for i, batch := range p.publishCalls {
		out[i] = slices.Clone(batch)
	}
	return out
}

func (p *stubProducer) closes() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closeCalls
}

type stubConsumer struct {
	messages  chan driver.InboundMessage
	errors    chan error
	onRelease func(ctx context.Context) error
	onLag     func(ctx context.Context) (map[string]int64, error)

	mu        sync.Mutex
	closeOnce sync.Once
	stopCalls int
	lagCalls  int
}

func newStubConsumer() *stubConsumer {
	return &stubConsumer{messages: make(chan driver.InboundMessage, 16), errors: make(chan error, 8)}
}

func (c *stubConsumer) Messages() <-chan driver.InboundMessage { return c.messages }
func (c *stubConsumer) Errors() <-chan error                   { return c.errors }
func (*stubConsumer) Pause(...string) error                    { return nil }
func (*stubConsumer) Resume(...string) error                   { return nil }
func (*stubConsumer) Drain(context.Context) error              { return nil }
func (c *stubConsumer) closeMessages()                         { c.closeOnce.Do(func() { close(c.messages) }) }

func (c *stubConsumer) Stop(context.Context) error {
	c.mu.Lock()
	c.stopCalls++
	c.mu.Unlock()
	c.closeMessages()
	return nil
}

func (c *stubConsumer) Release(ctx context.Context) error {
	if c.onRelease != nil {
		if err := c.onRelease(ctx); err != nil {
			return err
		}
	}
	c.closeMessages()
	return nil
}

func (c *stubConsumer) Lag(ctx context.Context) (map[string]int64, error) {
	c.mu.Lock()
	c.lagCalls++
	c.mu.Unlock()

	if c.onLag != nil {
		return c.onLag(ctx)
	}
	return map[string]int64{}, nil
}

func (c *stubConsumer) stops() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stopCalls
}

func (c *stubConsumer) lags() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lagCalls
}

type stubAdmin struct {
	onEnsureTopology func(ctx context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error)

	mu          sync.Mutex
	ensureCalls []driver.TopologySpec
}

func (a *stubAdmin) EnsureTopology(ctx context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	a.mu.Lock()
	a.ensureCalls = append(a.ensureCalls, spec)
	a.mu.Unlock()

	if a.onEnsureTopology != nil {
		return a.onEnsureTopology(ctx, spec)
	}
	return driver.TopologyDiff{}, nil
}

func (*stubAdmin) DescribeTopology(context.Context, []string) (driver.TopologyState, error) {
	return driver.TopologyState{}, nil
}

type stubDelivery struct {
	onAck  func(ctx context.Context) error
	onNack func(ctx context.Context, opt driver.NackOptions) error

	mu        sync.Mutex
	ackCalls  int
	nackCalls []driver.NackOptions
}

func (s *stubDelivery) Ack(ctx context.Context) error {
	s.mu.Lock()
	s.ackCalls++
	s.mu.Unlock()

	if s.onAck != nil {
		return s.onAck(ctx)
	}
	return nil
}

func (s *stubDelivery) Nack(ctx context.Context, opt driver.NackOptions) error {
	s.mu.Lock()
	s.nackCalls = append(s.nackCalls, opt)
	s.mu.Unlock()

	if s.onNack != nil {
		return s.onNack(ctx, opt)
	}
	return nil
}

func (s *stubDelivery) acks() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ackCalls
}

func (s *stubDelivery) nacks() []driver.NackOptions {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.nackCalls)
}

// stubObserver records Observer events behind a mutex and signals waiters
// through a broadcast channel instead of polling.
type stubObserver struct {
	mu         sync.Mutex
	notify     chan struct{}
	nextHandle uint64
	starts     []StartEvent
	finishes   []FinishEvent
	points     []PointEvent
	order      []string
	onStart    func(ctx context.Context, event StartEvent, token Token) context.Context
	onFinish   func(token Token, event FinishEvent)
	onRecord   func(event PointEvent)
}

func (o *stubObserver) notifyLocked() {
	if o.notify != nil {
		close(o.notify)
		o.notify = nil
	}
}

func (o *stubObserver) Start(ctx context.Context, event StartEvent) (context.Context, Token) {
	o.mu.Lock()
	o.nextHandle++
	token := Token{Kind: event.Kind, Start: event.At, Handle: o.nextHandle}
	o.starts = append(o.starts, event)
	o.order = append(o.order, "start "+string(event.Kind))
	hook := o.onStart
	o.notifyLocked()
	o.mu.Unlock()
	if hook != nil {
		ctx = hook(ctx, event, token)
	}
	return ctx, token
}

func (o *stubObserver) Finish(token Token, event FinishEvent) {
	event.Results = slices.Clone(event.Results)
	o.mu.Lock()
	o.finishes = append(o.finishes, event)
	o.order = append(o.order, "finish "+string(event.Kind))
	hook := o.onFinish
	o.notifyLocked()
	o.mu.Unlock()
	if hook != nil {
		hook(token, event)
	}
}

func (o *stubObserver) Record(event PointEvent) {
	o.mu.Lock()
	o.points = append(o.points, event)
	o.order = append(o.order, "record "+string(event.Kind))
	hook := o.onRecord
	o.notifyLocked()
	o.mu.Unlock()
	if hook != nil {
		hook(event)
	}
}

func (o *stubObserver) snapshot() ([]StartEvent, []FinishEvent, []PointEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.starts), slices.Clone(o.finishes), slices.Clone(o.points)
}

func (o *stubObserver) startsOf(kind ObserverKind) []StartEvent {
	starts, _, _ := o.snapshot()
	return slices.DeleteFunc(starts, func(event StartEvent) bool { return event.Kind != kind })
}

func (o *stubObserver) finishesOf(kind ObserverKind) []FinishEvent {
	_, finishes, _ := o.snapshot()
	return slices.DeleteFunc(finishes, func(event FinishEvent) bool { return event.Kind != kind })
}

func (o *stubObserver) pointsOf(kind ObserverKind) []PointEvent {
	_, _, points := o.snapshot()
	return slices.DeleteFunc(points, func(event PointEvent) bool { return event.Kind != kind })
}

func (o *stubObserver) orders() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.order)
}

type tracingStubObserver struct {
	stubObserver
	traceParent string
	traceState  string
	onInject    func(context.Context) (string, string)
}

func (o *tracingStubObserver) InjectTrace(ctx context.Context) (string, string) {
	if o.onInject != nil {
		return o.onInject(ctx)
	}
	return o.traceParent, o.traceState
}

func (o *stubObserver) waitFor(
	t *testing.T,
	timeout time.Duration,
	predicate func(starts []StartEvent, finishes []FinishEvent, points []PointEvent) bool,
) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		o.mu.Lock()
		if o.notify == nil {
			o.notify = make(chan struct{})
		}
		ch := o.notify
		starts, finishes, points := slices.Clone(o.starts), slices.Clone(o.finishes), slices.Clone(o.points)
		o.mu.Unlock()
		if predicate(starts, finishes, points) {
			return
		}

		select {
		case <-ch:
		case <-timer.C:
			t.Fatalf("observer predicate not satisfied within %s", timeout)
		}
	}
}

func waitUntil(t *testing.T, timeout time.Duration, check func() bool) {
	t.Helper()
	if check() {
		return
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-timer.C:
			t.Fatalf("condition not satisfied within %s", timeout)
		case <-ticker.C:
			if check() {
				return
			}
		}
	}
}

func waitCh[T any](t *testing.T, ch <-chan T, timeout time.Duration, what string) T {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case v := <-ch:
		return v
	case <-timer.C:
		var zero T
		t.Fatalf("timed out after %s waiting for %s", timeout, what)
		return zero
	}
}

func waitSignal(t *testing.T, ch <-chan struct{}, timeout time.Duration, what string) {
	t.Helper()
	waitCh(t, ch, timeout, what)
}

func requireNoSignal(t *testing.T, ch <-chan struct{}, window time.Duration, what string) {
	t.Helper()
	timer := time.NewTimer(window)
	defer timer.Stop()
	select {
	case <-ch:
		t.Fatalf("unexpected signal within %s: %s", window, what)
	case <-timer.C:
	}
}

// moduleGoroutineIDs returns the stack of every live goroutine that runs non-test code of this
// module, by goroutine ID.
func moduleGoroutineIDs() map[string]string {
	const modulePath = "github.com/bktrung/brokerkit"
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	stacks := make(map[string]string)
	for stack := range strings.SplitSeq(string(buf), "\n\n") {
		lines := strings.Split(stack, "\n")
		for i := 1; i+1 < len(lines) && !strings.HasPrefix(lines[i], "created by "); i++ {
			source := strings.TrimSpace(lines[i+1])
			if strings.Contains(lines[i], modulePath) && strings.Contains(source, ".go:") && !strings.Contains(source, "_test.go:") {
				stacks[strings.Fields(lines[0])[1]] = stack // the first line is "goroutine 12 [running]:"
				break
			}
		}
	}
	return stacks
}

func assertNoNewModuleGoroutines(t *testing.T, before map[string]string, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		var leaked []string
		for id, stack := range moduleGoroutineIDs() {
			if _, existed := before[id]; !existed {
				leaked = append(leaked, stack)
			}
		}
		if len(leaked) == 0 {
			return
		}
		select {
		case <-timer.C:
			t.Fatalf("new module-owned goroutines still running after %s:\n%s", timeout, strings.Join(leaked, "\n\n"))
		case <-ticker.C:
		}
	}
}

func headerSlice(headers map[string]string) []driver.Header {
	return headerListOf(headers).driverHeaders()
}

func headerBytes(headers map[string]string) int { return headerListOf(headers).size }

// setPlanLanes publishes a plan holding only the given destinations.
func setPlanLanes(r *Runner, lanes map[string]runnerLane) {
	plan := &consumePlan{byDestination: map[string]runnerLane{}, headerMaxBytes: CoreMaxHeaderBytes}
	for destination, lane := range lanes {
		lane.destination, lane.id = destination, schedulerLaneID(lane.topic, lane.priority, lane.tier)
		plan.byDestination[destination] = lane
	}
	plan.lanes = newConsumePlan(r, r.client.effective, r.client.source).lanes
	r.plan.Store(plan)
}

// acceptDelivery registers message as in flight, the way the fetch loop does.
func acceptDelivery(r *Runner, message driver.InboundMessage) delivery {
	r.inflight.Add()
	return delivery{message: message}
}
