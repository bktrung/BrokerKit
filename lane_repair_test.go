package brokerkit

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

type laneRepairDriver struct {
	mu                                               sync.Mutex
	opens                                            int
	connections                                      []*laneRepairConn
	created                                          chan *laneRepairConsumer
	failNext                                         bool
	blockNext                                        bool
	blockStarted                                     chan struct{}
	blockRelease                                     chan struct{}
	publishedConn                                    *laneRepairConn
	pending                                          map[string][]*laneRepairConsumer
	publishCalls                                     int
	firstPublishStarted, firstPublishRelease         chan struct{}
	successorPublishStarted, successorPublishRelease chan struct{}
	drainStarted, drainRelease                       chan struct{}
	// releaseGate holds every Release the driver serves, whichever consumer it
	// belongs to, so a test can land a concurrent teardown while the repair
	// owns the one it started.
	releaseGate *laneRepairReleaseGate
}

// laneRepairReleaseGate holds a driver's releases open until a test lets them
// go. One gate serves every consumer the driver opened, because a repair and
// the replacement it opens signal the same wait.
type laneRepairReleaseGate struct {
	started chan struct{}
	held    chan struct{}
	once    sync.Once
}

func newLaneRepairReleaseGate() *laneRepairReleaseGate {
	return &laneRepairReleaseGate{started: make(chan struct{}), held: make(chan struct{})}
}

// enter reports the first release that reached the driver and waits until the
// test releases the gate.
func (g *laneRepairReleaseGate) enter() {
	g.once.Do(func() { close(g.started) })
	<-g.held
}

func (d *laneRepairDriver) Name() string { return "lane-repair-test" }

func (*laneRepairDriver) Capabilities() driver.Capabilities {
	return driver.Capabilities{PerMessageAck: true, NativeDeliveryCount: true}
}

func (d *laneRepairDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.opens++
	conn := &laneRepairConn{driver: d, admin: &reconnectTestAdmin{}}
	d.connections = append(d.connections, conn)
	return conn, nil
}

func (d *laneRepairDriver) openCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.opens
}

func (d *laneRepairDriver) failNextConsumer() {
	d.mu.Lock()
	d.failNext = true
	d.mu.Unlock()
}

func (d *laneRepairDriver) blockNextConsumer() (<-chan struct{}, func()) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.blockNext = true
	d.blockStarted = make(chan struct{})
	d.blockRelease = make(chan struct{})
	release := d.blockRelease
	var once sync.Once
	return d.blockStarted, func() { once.Do(func() { close(release) }) }
}

func (d *laneRepairDriver) setPublishedConn(conn *laneRepairConn) {
	d.mu.Lock()
	d.publishedConn = conn
	d.mu.Unlock()
}

type laneRepairConn struct {
	driver   *laneRepairDriver
	admin    driver.Admin
	producer atomic.Int32
}

func (c *laneRepairConn) Capabilities() driver.Capabilities { return c.driver.Capabilities() }
func (*laneRepairConn) BrokerInfo() driver.BrokerInfo {
	return driver.BrokerInfo{Kind: "lane-repair-test", Version: "1"}
}

func (c *laneRepairConn) Producer(context.Context, driver.ProducerConfig) (driver.Producer, error) {
	c.producer.Add(1)
	return &laneRepairProducer{conn: c}, nil
}

func (c *laneRepairConn) Consumer(_ context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	c.driver.mu.Lock()
	if c.driver.failNext {
		c.driver.failNext = false
		c.driver.mu.Unlock()
		return nil, &driver.Error{Driver: c.driver.Name(), Op: "consumer", K: driver.KindTransient, Err: errors.New("replacement consumer failed")}
	}
	if c.driver.blockNext {
		c.driver.blockNext = false
		started := c.driver.blockStarted
		release := c.driver.blockRelease
		c.driver.mu.Unlock()
		close(started)
		<-release
	} else {
		c.driver.mu.Unlock()
	}
	consumer := &laneRepairConsumer{
		group:        cfg.Group,
		conn:         c,
		messages:     make(chan driver.InboundMessage, 8),
		errors:       make(chan error, 8),
		drainStarted: c.driver.drainStarted,
		drainRelease: c.driver.drainRelease,
		releaseGate:  c.driver.releaseGate,
	}
	c.driver.created <- consumer
	return consumer, nil
}

func (c *laneRepairConn) Admin() driver.Admin       { return c.admin }
func (*laneRepairConn) Ping(context.Context) error  { return nil }
func (*laneRepairConn) Close(context.Context) error { return nil }

type laneRepairProducer struct {
	conn *laneRepairConn
}

func (p *laneRepairProducer) Publish(context.Context, ...driver.OutboundMessage) error {
	p.conn.driver.setPublishedConn(p.conn)
	d := p.conn.driver
	d.mu.Lock()
	d.publishCalls++
	call := d.publishCalls
	firstStarted := d.firstPublishStarted
	firstRelease := d.firstPublishRelease
	successorStarted := d.successorPublishStarted
	successorRelease := d.successorPublishRelease
	d.mu.Unlock()
	if call == 1 && firstStarted != nil {
		close(firstStarted)
		<-firstRelease
	}
	if call == 2 && successorStarted != nil {
		close(successorStarted)
		<-successorRelease
	}
	return nil
}

func (p *laneRepairProducer) Close(context.Context) error {
	p.conn.producer.Add(-1)
	return nil
}

type laneRepairConsumer struct {
	group        string
	conn         *laneRepairConn
	messages     chan driver.InboundMessage
	errors       chan error
	drainStarted chan struct{}
	drainRelease chan struct{}
	released     atomic.Bool
	once         sync.Once
	// stopCalls and releaseCalls count the teardown the driver was asked for,
	// and releaseGate holds a release inside the driver the way drainStarted
	// and drainRelease hold the consumer's drain.
	stopCalls    atomic.Int32
	releaseCalls atomic.Int32
	releaseGate  *laneRepairReleaseGate
}

func (c *laneRepairConsumer) Messages() <-chan driver.InboundMessage { return c.messages }
func (c *laneRepairConsumer) Errors() <-chan error                   { return c.errors }
func (*laneRepairConsumer) Pause(...string) error                    { return nil }
func (*laneRepairConsumer) Resume(...string) error                   { return nil }
func (c *laneRepairConsumer) Drain(ctx context.Context) error {
	if c.drainStarted == nil {
		return nil
	}
	close(c.drainStarted)
	select {
	case <-c.drainRelease:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *laneRepairConsumer) Stop(context.Context) error {
	c.stopCalls.Add(1)
	c.close()
	return nil
}

func (c *laneRepairConsumer) Release(context.Context) error {
	c.releaseCalls.Add(1)
	if c.releaseGate != nil {
		c.releaseGate.enter()
	}
	c.released.Store(true)
	c.close()
	return nil
}

func (*laneRepairConsumer) Lag(context.Context) (map[string]int64, error) {
	return nil, driver.ErrUnsupported
}

func (c *laneRepairConsumer) close() {
	c.once.Do(func() {
		close(c.messages)
		close(c.errors)
	})
}

func (c *laneRepairConsumer) sendError(err error)                { c.errors <- err }
func (c *laneRepairConsumer) send(message driver.InboundMessage) { c.messages <- message }

func waitLaneConsumer(t *testing.T, d *laneRepairDriver, group string) *laneRepairConsumer {
	t.Helper()
	d.mu.Lock()
	if pending := d.pending[group]; len(pending) > 0 {
		consumer := pending[0]
		d.pending[group] = pending[1:]
		d.mu.Unlock()
		return consumer
	}
	d.mu.Unlock()
	realClock := clock.NewReal()
	deadline := realClock.Timer(2 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case consumer := <-d.created:
			if consumer.group == group {
				return consumer
			}
			d.mu.Lock()
			if d.pending == nil {
				d.pending = make(map[string][]*laneRepairConsumer)
			}
			d.pending[consumer.group] = append(d.pending[consumer.group], consumer)
			d.mu.Unlock()
		case <-deadline.C:
			t.Fatalf("timed out waiting for consumer %q", group)
		}
	}
}

func laneRepairMessage(t *testing.T, id, eventType string) driver.InboundMessage {
	t.Helper()
	envelope := Envelope{
		SpecVersion: "1.0",
		ID:          id,
		Source:      "/test/orders",
		Type:        eventType,
		Priority:    PriorityMedium,
	}
	headers, err := envelope.EncodeHeaders(CoreMaxHeaderBytes)
	if err != nil {
		t.Fatal(err)
	}
	return driver.InboundMessage{
		Destination: "brokerkit.test." + eventType + ".medium",
		Headers:     headerSlice(headers),
		Settle:      &reconnectTestSettler{},
	}
}

func startLaneRunner(t *testing.T, client *Client, sub Subscription) (*Runner, <-chan error) {
	t.Helper()
	runner, err := client.Subscribe(context.Background(), sub)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		timer := clock.NewReal().Timer(2 * time.Second)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			t.Errorf("runner %q did not stop", sub.Name)
		}
	})
	return runner, done
}

func laneRepairSubscription(name string, handled *atomic.Int32) Subscription {
	eventType := name + ".created"
	return Subscription{
		Name:           name,
		Topics:         []string{eventType},
		Concurrency:    1,
		Prefetch:       12,
		HandlerTimeout: time.Second,
		Handlers: map[string]Handler{
			eventType: HandlerFunc(func(context.Context, *Event) error {
				handled.Add(1)
				return nil
			}),
		},
	}
}

func newLaneRepairClient(t *testing.T, d *laneRepairDriver) *Client {
	t.Helper()
	client, err := New(context.Background(), testClientConfig(t), WithDriver(d))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
}

func waitAtomicCount(t *testing.T, count *atomic.Int32, want int32) {
	t.Helper()
	realClock := clock.NewReal()
	deadline := realClock.Timer(2 * time.Second)
	defer deadline.Stop()
	ticker := realClock.Ticker(time.Millisecond)
	defer ticker.Stop()
	for {
		if count.Load() >= want {
			return
		}
		select {
		case <-deadline.C:
			t.Fatalf("handled = %d, want at least %d", count.Load(), want)
		case <-ticker.C:
		}
	}
}

func transientLaneError(d *laneRepairDriver) error {
	return &driver.Error{Driver: d.Name(), Op: "consumer", K: driver.KindTransient, Err: errors.New("lane closed")}
}

func TestCloseDrainsRunnerBeforeWaitingForPublishIdle(t *testing.T) {
	d := &laneRepairDriver{
		created:                 make(chan *laneRepairConsumer, 8),
		firstPublishStarted:     make(chan struct{}),
		firstPublishRelease:     make(chan struct{}),
		successorPublishStarted: make(chan struct{}),
		successorPublishRelease: make(chan struct{}),
		drainStarted:            make(chan struct{}),
		drainRelease:            make(chan struct{}),
	}
	client := newLaneRepairClient(t, d)
	client.config.Lifecycle.DrainTimeout = 2 * time.Second

	subscription := laneRepairSubscription("orders", new(atomic.Int32))
	subscription.Retry = RetryConfig{
		MaxAttempts:     3,
		InitialInterval: time.Second,
		Tiers:           []time.Duration{time.Second},
	}
	subscription.Handlers["orders.created"] = HandlerFunc(func(context.Context, *Event) error {
		return errors.New("retry during drain")
	})
	runner, err := client.Subscribe(context.Background(), subscription)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(runCtx) }()
	var runFinished atomic.Bool

	var releaseFirst, releaseSuccessor, releaseDrain sync.Once
	release := func() {
		releaseDrain.Do(func() { close(d.drainRelease) })
		releaseSuccessor.Do(func() { close(d.successorPublishRelease) })
		releaseFirst.Do(func() { close(d.firstPublishRelease) })
	}
	t.Cleanup(func() {
		release()
		cancel()
		timer := clock.NewReal().Timer(2 * time.Second)
		defer timer.Stop()
		if runFinished.Load() {
			return
		}
		select {
		case <-runDone:
			runFinished.Store(true)
		case <-timer.C:
			t.Errorf("runner did not stop during cleanup")
		}
	})
	consumer := waitLaneConsumer(t, d, "orders")
	waitReconnectCondition(t, func() bool { return runner.lifecycle.State() == lifecycle.Ready })

	publishDone := make(chan error, 1)
	go func() {
		_, publishErr := client.Publisher().Publish(context.Background(), "orders.created", "in-flight")
		publishDone <- publishErr
	}()
	waitTimer := clock.NewReal().Timer(2 * time.Second)
	select {
	case <-d.firstPublishStarted:
	case <-waitTimer.C:
		waitTimer.Stop()
		t.Fatal("initial publish did not start")
	}
	waitTimer.Stop()

	client.mu.Lock()
	idle := client.publishIdle
	client.mu.Unlock()
	if idle == nil {
		t.Fatal("publish idle channel was not created for the in-flight publish")
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close(context.Background()) }()
	waitTimer = clock.NewReal().Timer(2 * time.Second)
	select {
	case <-d.drainStarted:
	case <-waitTimer.C:
		waitTimer.Stop()
		t.Fatal("Close did not drain the runner before waiting for publish idle")
	}
	waitTimer.Stop()

	consumer.send(laneRepairMessage(t, "drain-retry", "orders.created"))
	releaseDrain.Do(func() { close(d.drainRelease) })
	waitTimer = clock.NewReal().Timer(2 * time.Second)
	select {
	case <-d.successorPublishStarted:
	case <-waitTimer.C:
		waitTimer.Stop()
		t.Fatal("runner did not publish its successor during drain")
	}
	waitTimer.Stop()
	select {
	case <-idle:
		t.Fatal("publish idle closed before the runner successor publish was accounted for")
	default:
	}

	releaseSuccessor.Do(func() { close(d.successorPublishRelease) })
	releaseFirst.Do(func() { close(d.firstPublishRelease) })
	if err := <-publishDone; err != nil {
		t.Fatalf("in-flight Publish() = %v", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("Close() = %v", err)
	}
	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("runner.Run() = %v", err)
	}
	runFinished.Store(true)
}

func TestSourceFailureTakesPrecedenceOverConsumerReport(t *testing.T) {
	release := make(chan struct{})
	consumer := &ownerPanicMessagesConsumer{ownerProbeConsumer: newOwnerProbeConsumer(), release: release}
	recorder := newErrorHandlerRecorder()
	client, err := New(context.Background(), testClientConfig(t),
		WithDriver(&ownerProbeDriver{conn: &ownerProbeConn{consumer: consumer, producer: &dispatchProducer{}}}),
		withClock(clock.NewFake(time.Unix(0, 0))), WithErrorHandler(recorder.handle))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner, err := client.Subscribe(context.Background(), ownerProbeSubscription())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var runErr error
	go func() {
		runErr = runner.Run(ctx)
		close(done)
	}()
	var unblock sync.Once
	t.Cleanup(func() {
		unblock.Do(func() { close(release) })
		cancel()
		select {
		case <-done:
		case <-clock.NewReal().Timer(2 * time.Second).C:
			t.Error("runner did not stop")
		}
	})
	waitOwnerReady(t, runner)
	report := &driver.Error{Driver: "owner-probe", Op: "consumer", K: driver.KindNotFound, Err: errors.New("destination missing")}
	consumer.errors <- report
	recorder.waitForCall(t, time.Second)
	unblock.Do(func() { close(release) })
	select {
	case <-done:
	case <-clock.NewReal().Timer(2 * time.Second).C:
		t.Fatal("source panic did not stop the runner")
	}
	if runErr == nil || !strings.Contains(runErr.Error(), "owner test: messages channel is not available") || errors.Is(runErr, report) {
		t.Fatalf("Run() = %v, want the source panic rather than the consumer report", runErr)
	}
	if healthErr := client.Health(context.Background()); !errors.Is(healthErr, runErr) || errors.Is(healthErr, report) {
		t.Fatalf("Health() = %v, want source failure %v without consumer report", healthErr, runErr)
	}
}

func TestConsumerReportBelongsToGeneration(t *testing.T) {
	for _, kind := range []driver.Kind{driver.KindNotFound, driver.KindTooLarge, driver.KindPermission} {
		for _, ending := range []string{"live", "repaired-drain", "repaired-close"} {
			t.Run(kind.String()+"/"+ending, func(t *testing.T) {
				repaired := ending != "live"
				d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 8)}
				recorder := newErrorHandlerRecorder()
				client, err := New(context.Background(), testClientConfig(t), WithDriver(d),
					withClock(clock.NewFake(time.Unix(940, 0))), WithErrorHandler(recorder.handle))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = client.Close(context.Background()) })
				var handled atomic.Int32
				runner, _ := startLaneRunner(t, client, laneRepairSubscription("orders", &handled))
				consumer := waitLaneConsumer(t, d, "orders")
				report := &driver.Error{Driver: d.Name(), Op: "consumer", K: kind, Err: errors.New("consumer report")}
				consumer.sendError(report)
				recorder.waitForCall(t, time.Second)
				recorder.mu.Lock()
				received := recorder.calls[0].err
				recorder.mu.Unlock()
				if !errors.Is(received, report) {
					t.Fatalf("error handler received %v, want original %v", received, report)
				}
				if repaired {
					consumer.sendError(transientLaneError(d))
					replacement := waitLaneConsumer(t, d, "orders")
					replacement.send(laneRepairMessage(t, "after-repair", "orders.created"))
					waitAtomicCount(t, &handled, 1)
				}
				if ending == "repaired-close" {
					if err := client.Close(context.Background()); err != nil {
						t.Errorf("Close() after repair = %v", err)
					}
				}
				if err := runner.Drain(context.Background()); (repaired && err != nil) || (!repaired && !errors.Is(err, report)) {
					t.Errorf("Drain() = %v, repaired = %t", err, repaired)
				}
				if err := client.Close(context.Background()); err != nil {
					t.Errorf("Close() = %v", err)
				}
			})
		}
	}
}

func TestRunnerRepairsConsumerWithoutReplacingConnection(t *testing.T) {
	defaultOutput := captureProcessDefault(t)
	d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 16)}
	client := newLaneRepairClient(t, d)
	var ordersHandled, billingHandled atomic.Int32
	orders, _ := startLaneRunner(t, client, laneRepairSubscription("orders", &ordersHandled))
	billing, _ := startLaneRunner(t, client, laneRepairSubscription("billing", &billingHandled))
	firstOrders := waitLaneConsumer(t, d, "orders")
	firstBilling := waitLaneConsumer(t, d, "billing")
	waitReconnectCondition(t, func() bool {
		return orders.lifecycle.State() == lifecycle.Ready && billing.lifecycle.State() == lifecycle.Ready
	})

	firstOrders.sendError(transientLaneError(d))
	repairedOrders := waitLaneConsumer(t, d, "orders")
	waitReconnectCondition(t, func() bool {
		return orders.lifecycle.State() == lifecycle.Ready && billing.lifecycle.State() == lifecycle.Ready
	})
	if d.openCount() != 1 {
		t.Fatalf("driver Open count = %d, want 1 during lane repair", d.openCount())
	}
	if !firstOrders.released.Load() {
		t.Fatal("old consumer was not released before replacement")
	}
	if repairedOrders == firstOrders {
		t.Fatal("lane repair reused the failed consumer")
	}
	repairedOrders.send(laneRepairMessage(t, "orders-after-repair", "orders.created"))
	firstBilling.send(laneRepairMessage(t, "billing-during-repair", "billing.created"))
	waitAtomicCount(t, &ordersHandled, 1)
	waitAtomicCount(t, &billingHandled, 1)
	if _, err := client.Publisher().Publish(context.Background(), "orders.created", map[string]string{"id": "published-during-repair"}); err != nil {
		t.Fatalf("Publish during lane repair = %v", err)
	}
	d.mu.Lock()
	publishedConn := d.publishedConn
	connections := append([]*laneRepairConn(nil), d.connections...)
	d.mu.Unlock()
	if !strings.Contains(defaultOutput.String(), "brokerkit consumer repaired") {
		t.Fatal("successful repair was not logged")
	}
	if publishedConn != connections[0] {
		t.Fatal("publish did not use the original connection")
	}
}

func TestRunnerKeepsAdmissionDuringConsumerRepair(t *testing.T) {
	d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 16)}
	client := newLaneRepairClient(t, d)
	var handled atomic.Int32
	runner, _ := startLaneRunner(t, client, laneRepairSubscription("orders", &handled))
	first := waitLaneConsumer(t, d, "orders")
	waitReconnectCondition(t, func() bool { return runner.lifecycle.State() == lifecycle.Ready })
	started, release := d.blockNextConsumer()
	defer release()
	first.sendError(transientLaneError(d))
	timer := clock.NewReal().Timer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-started:
	case <-timer.C:
		t.Fatal("replacement consumer did not block")
	}
	if runner.lifecycle.State() != lifecycle.Ready {
		t.Fatalf("runner lifecycle = %s during consumer repair, want Ready", runner.lifecycle.State())
	}
	if client.isReconnecting() {
		t.Fatal("client entered reconnecting state during consumer repair")
	}
	if _, err := client.Publisher().Publish(context.Background(), "orders.created", map[string]string{"id": "published-during-blocked-repair"}); err != nil {
		t.Fatalf("Publish during blocked consumer repair = %v", err)
	}
	release()
	repaired := waitLaneConsumer(t, d, "orders")
	if repaired == first {
		t.Fatal("repair reused the failed consumer")
	}
	waitReconnectCondition(t, func() bool { return runner.lifecycle.State() == lifecycle.Ready })
}

func TestRunnerEscalatesWhenConsumerRepairCannotOpen(t *testing.T) {
	d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 16)}
	client := newLaneRepairClient(t, d)
	var handled atomic.Int32
	runner, _ := startLaneRunner(t, client, laneRepairSubscription("orders", &handled))
	first := waitLaneConsumer(t, d, "orders")
	waitReconnectCondition(t, func() bool { return runner.lifecycle.State() == lifecycle.Ready })
	d.failNextConsumer()
	first.sendError(transientLaneError(d))
	second := waitLaneConsumer(t, d, "orders")
	if second == nil {
		t.Fatal("replacement consumer was not created after connection reconnect")
	}
	waitReconnectCondition(t, func() bool { return d.openCount() >= 2 })
	if d.openCount() < 2 {
		t.Fatalf("driver Open count = %d, want at least 2", d.openCount())
	}
}

func TestRunnerRebuildsTwiceBeforeEscalating(t *testing.T) {
	d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 16)}
	client := newLaneRepairClient(t, d)
	var handled atomic.Int32
	runner, _ := startLaneRunner(t, client, laneRepairSubscription("orders", &handled))
	first := waitLaneConsumer(t, d, "orders")
	waitReconnectCondition(t, func() bool { return runner.lifecycle.State() == lifecycle.Ready })
	first.sendError(transientLaneError(d))
	second := waitLaneConsumer(t, d, "orders")
	second.sendError(transientLaneError(d))
	third := waitLaneConsumer(t, d, "orders")
	if third == second {
		t.Fatal("second repair reused the consumer")
	}
	if d.openCount() != 1 {
		t.Fatalf("driver Open count = %d, want 1 after two consumer rebuilds", d.openCount())
	}
	waitReconnectCondition(t, func() bool { return runner.lifecycle.State() == lifecycle.Ready })
}

func TestRunnerEscalatesAfterThreeConsumerErrors(t *testing.T) {
	d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 16)}
	client := newLaneRepairClient(t, d)
	var handled atomic.Int32
	runner, _ := startLaneRunner(t, client, laneRepairSubscription("orders", &handled))
	first := waitLaneConsumer(t, d, "orders")
	waitReconnectCondition(t, func() bool { return runner.lifecycle.State() == lifecycle.Ready })
	first.sendError(transientLaneError(d))
	second := waitLaneConsumer(t, d, "orders")
	second.sendError(transientLaneError(d))
	third := waitLaneConsumer(t, d, "orders")
	third.sendError(transientLaneError(d))
	waitReconnectCondition(t, func() bool { return d.openCount() >= 2 })
	if d.openCount() < 2 {
		t.Fatalf("driver Open count = %d, want at least 2 after three consumer errors", d.openCount())
	}
}

func TestRunnerUsefulDeliveryRestoresTwoCycleRepairBudget(t *testing.T) {
	d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 16)}
	client := newLaneRepairClient(t, d)
	var handled atomic.Int32
	runner, _ := startLaneRunner(t, client, laneRepairSubscription("orders", &handled))
	first := waitLaneConsumer(t, d, "orders")
	waitReconnectCondition(t, func() bool { return runner.lifecycle.State() == lifecycle.Ready })
	first.sendError(transientLaneError(d))
	second := waitLaneConsumer(t, d, "orders")
	second.sendError(transientLaneError(d))
	third := waitLaneConsumer(t, d, "orders")
	third.send(laneRepairMessage(t, "useful", "orders.created"))
	waitAtomicCount(t, &handled, 1)
	third.sendError(transientLaneError(d))
	fourth := waitLaneConsumer(t, d, "orders")
	fourth.sendError(transientLaneError(d))
	fifth := waitLaneConsumer(t, d, "orders")
	if d.openCount() != 1 {
		t.Fatalf("driver Open count = %d, want 1 after useful delivery restored the repair budget", d.openCount())
	}
	fifth.sendError(transientLaneError(d))
	waitReconnectCondition(t, func() bool { return d.openCount() >= 2 })
}

// TestRunnerDrainJoinsTheRepairReleaseInsteadOfStoppingTheReleasedConsumer pins
// the local-repair overlap: a lane repair that is already releasing the failed
// generation's consumer owns the teardown, so the terminal drain joins it
// rather than stopping a consumer the repair is handing back. The driver sees
// the repair's one Release and no Stop at all, and the drain reports the
// repair's result.
func TestRunnerDrainJoinsTheRepairReleaseInsteadOfStoppingTheReleasedConsumer(t *testing.T) {
	d := &laneRepairDriver{
		created:     make(chan *laneRepairConsumer, 16),
		releaseGate: newLaneRepairReleaseGate(),
	}
	client := newLaneRepairClient(t, d)
	var handled atomic.Int32
	runner, _ := startLaneRunner(t, client, laneRepairSubscription("orders", &handled))
	// Registered after the client's cleanup so LIFO opens the gate before the
	// close, whose kept-consumer retry would otherwise block inside it.
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(d.releaseGate.held) }) })
	failed := waitLaneConsumer(t, d, "orders")
	waitReconnectCondition(t, func() bool { return runner.lifecycle.State() == lifecycle.Ready })

	// The repair branch releases the failed generation's consumer. Hold that
	// release inside the driver, so the drain arrives while the repair owns the
	// consumer's teardown.
	failed.sendError(transientLaneError(d))
	waitForSignal(t, d.releaseGate.started, "releaseStarted")
	if got := failed.releaseCalls.Load(); got != 1 {
		t.Fatalf("Release() calls before the drain = %d, want the repair's one", got)
	}

	drained := make(chan error, 1)
	go func() { drained <- runner.Drain(context.Background()) }()
	// The owner installs the settlement window while handling Drain, before it
	// launches teardown. Waiting for it forces the drain to be handled while
	// the repair still owns the release; releasing the gate first would let the
	// repair continue into a new generation, whose open would then keep the
	// terminal drain from starting at all.
	waitReconnectCondition(t, func() bool {
		runner.mu.Lock()
		defer runner.mu.Unlock()
		return runner.settleCtx != nil
	})
	select {
	case err := <-drained:
		t.Fatalf("Drain() = %v while the repair still owned the teardown", err)
	default:
	}
	release.Do(func() { close(d.releaseGate.held) })
	if err := <-drained; err != nil {
		t.Fatalf("Drain() = %v, want the repair's result", err)
	}
	if got := failed.stopCalls.Load(); got != 0 {
		t.Fatalf("Stop() calls on the released consumer = %d, want none", got)
	}
	if got := failed.releaseCalls.Load(); got != 1 {
		t.Fatalf("Release() calls = %d, want the repair's one", got)
	}
	waitReconnectCondition(t, func() bool { return runner.lifecycle.State() == lifecycle.Closed })
	if got := d.openCount(); got != 1 {
		t.Fatalf("driver Open count = %d, want the repair to keep its connection", got)
	}
}
