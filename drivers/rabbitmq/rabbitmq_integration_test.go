//go:build integration

package rabbitmq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/driver/conformance"
)

func openIntegrationConn(t *testing.T, ctx context.Context, opts map[string]string) driver.Conn {
	t.Helper()
	requireBroker(t)
	c, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{defaultEndpoint}, DriverOptions: opts})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_ = c.Close(cleanupCtx)
	})
	return c
}

func openRawChannelWithCleanup(t *testing.T, queues []string, exchanges ...string) *amqp.Channel {
	t.Helper()
	ch := rabbitRawChannel(t)
	drop := func() {
		for _, q := range queues {
			_, _ = ch.QueueDelete(q, false, false, false)
		}
		for _, ex := range exchanges {
			_ = ch.ExchangeDelete(ex, false, false)
		}
	}
	drop()
	t.Cleanup(drop)
	return ch
}

func mustEnsureTopology(t *testing.T, ctx context.Context, c driver.Conn, spec driver.TopologySpec) driver.TopologyDiff {
	t.Helper()
	diff, err := c.Admin().EnsureTopology(ctx, spec)
	if err != nil {
		t.Fatalf("EnsureTopology: %v", err)
	}
	return diff
}

func mustManagement(t *testing.T) *managementClient {
	t.Helper()
	m, err := newManagementClient(defaultEndpoint, driver.Config{})
	if err != nil {
		t.Fatalf("newManagementClient: %v", err)
	}
	return m
}

func mustPublishOne(t *testing.T, ctx context.Context, ch *amqp.Channel, queue, body string) {
	t.Helper()
	if err := ch.PublishWithContext(ctx, "", queue, false, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent, Body: []byte(body),
	}); err != nil {
		t.Fatalf("Publish(%q): %v", queue, err)
	}
}

func declareQuorumQueue(t *testing.T, ch *amqp.Channel, queue string) {
	t.Helper()
	if _, err := ch.QueueDeclare(queue, true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err != nil {
		t.Fatalf("QueueDeclare(%q): %v", queue, err)
	}
}

func mustReceiveAMQP(t *testing.T, ctx context.Context, deliveries <-chan amqp.Delivery) amqp.Delivery {
	t.Helper()
	select {
	case d := <-deliveries:
		return d
	case <-ctx.Done():
		t.Fatalf("timed out receiving AMQP delivery: %v", ctx.Err())
		return amqp.Delivery{}
	}
}

func mustReceiveMsg(t *testing.T, ctx context.Context, cs driver.Consumer) driver.InboundMessage {
	t.Helper()
	select {
	case msg := <-cs.Messages():
		return msg
	case <-ctx.Done():
		t.Fatalf("timed out receiving consumer message: %v", ctx.Err())
		return driver.InboundMessage{}
	}
}

type liveSpec struct {
	name string
	// topics are suffixes, because the full names must be unique to the run. The default is one topic, "a".
	topics    []string
	configure func(*brokerkit.Config, *brokerkit.Subscription)
	options   []brokerkit.Option
}

// liveClient is a core client on the fixture broker with one running subscription, whose handlers
// count what they handle.
type liveClient struct {
	*brokerkit.Client
	cfg     brokerkit.Config
	capture *captureRabbitDriver
	topics  []string
	handled map[string]*atomic.Int32
	runDone <-chan error
}

func startLiveClient(t *testing.T, spec liveSpec) *liveClient {
	t.Helper()
	requireBroker(t)
	seq := rabbitReconnectSequence.Add(1)
	prefix := fmt.Sprintf("%s.live.%d.%d.", spec.name, os.Getpid(), seq)
	if spec.topics == nil {
		spec.topics = []string{"a"}
	}
	live := &liveClient{capture: &captureRabbitDriver{base: Driver{}}, handled: map[string]*atomic.Int32{}}
	live.cfg = brokerkit.Config{
		Env: "test", Service: spec.name, InstanceID: fmt.Sprint(seq),
		Broker: brokerkit.BrokerConfig{
			Driver: "rabbitmq", Endpoints: []string{defaultEndpoint},
			ConnectTimeout: 5 * time.Second, MaxReconnectAttempts: 3, DefaultPrefetch: 1,
		},
		Topology: brokerkit.TopologyConfig{Policy: brokerkit.TopologyDeclare},
		Lifecycle: brokerkit.LifecycleConfig{
			DrainTimeout: 5 * time.Second, HandlerGrace: 500 * time.Millisecond, CloseTimeout: 5 * time.Second,
		},
	}
	sub := brokerkit.Subscription{
		Name: spec.name + "-live", Prefetch: 12, HandlerTimeout: 2 * time.Second,
		Handlers: map[string]brokerkit.Handler{},
	}
	for _, suffix := range spec.topics {
		sub.Topics = append(sub.Topics, prefix+suffix)
	}
	if spec.configure != nil {
		spec.configure(&live.cfg, &sub)
	}
	live.topics = sub.Topics
	for _, topic := range live.topics {
		handled := &atomic.Int32{}
		live.handled[topic] = handled
		sub.Handlers[topic] = brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error { handled.Add(1); return nil })
	}
	client, err := brokerkit.New(context.Background(), live.cfg, append([]brokerkit.Option{
		brokerkit.WithDriver(live.capture),
		brokerkit.WithLogger(slog.New(slog.DiscardHandler)),
	}, spec.options...)...)
	if err != nil {
		t.Fatal(err)
	}
	live.Client = client
	t.Cleanup(func() {
		_ = client.Close(context.Background())
		cleanupRabbitTestQueues(t, live.capture, "brokerkit.test."+prefix, "brokerkit.test.unknown.dlq."+sub.Name)
	})
	runner, err := client.Subscribe(context.Background(), sub)
	if err != nil {
		t.Fatal(err)
	}
	live.runDone = async(func() error { return runner.Run(context.Background()) })
	return live
}

// publish sends one event and waits until the topic's handler has handled total events.
func (l *liveClient) publish(t *testing.T, topic string, total int32) {
	t.Helper()
	if _, err := l.Publisher().Publish(context.Background(), topic, map[string]string{"source": "live"}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, fmt.Sprintf("event %d of %q to be handled", total, topic), func() bool { return l.handled[topic].Load() == total })
}

func (l *liveClient) stop(t *testing.T) {
	t.Helper()
	if err := l.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := await(t, l.runDone, "Run to return after Close"); err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

func (l *liveClient) requireOneConnection(t *testing.T) {
	t.Helper()
	if opened := len(l.capture.connections()); opened != 1 {
		t.Fatalf("Open count = %d, want 1", opened)
	}
}

func TestDriverOpenPingClose(t *testing.T) {
	t.Parallel()
	ctx := within(t, 15*time.Second)
	for _, tc := range []struct {
		name       string
		options    map[string]string
		wantNative bool
	}{
		{"default quorum", nil, true},
		{"classic", map[string]string{"rabbitmq.queueType": "classic"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := openIntegrationConn(t, ctx, tc.options)
			if got := c.BrokerInfo().Kind; got != "rabbitmq" {
				t.Fatalf("BrokerInfo().Kind = %q, want rabbitmq", got)
			}
			if caps := c.Capabilities(); caps.NativeDeliveryCount != tc.wantNative || caps.NativeDLQ != tc.wantNative {
				t.Fatalf("capabilities = %+v, want native=%t", caps, tc.wantNative)
			}
			if err := c.Ping(ctx); err != nil {
				t.Fatalf("Ping: %v", err)
			}
			for _, call := range []string{"first", "second"} {
				if err := c.Close(ctx); err != nil {
					t.Fatalf("%s Close: %v", call, err)
				}
			}
		})
	}
}

type expiredDeadlineContext struct {
	context.Context
	deadline time.Time
}

func (c expiredDeadlineContext) Deadline() (time.Time, bool) { return c.deadline, true }

func TestCloseTimeoutRemainsRetryable(t *testing.T) {
	t.Parallel()
	c := openIntegrationConn(t, within(t, 15*time.Second), nil)
	if err := c.Close(expiredDeadlineContext{Context: context.Background(), deadline: time.Unix(0, 0)}); err == nil {
		t.Fatal("Close() = nil, want timeout")
	}
	if c.(*conn).closed {
		t.Fatal("connection marked closed after failed Close")
	}
	if err := c.Close(context.Background()); err != nil && !errors.Is(err, amqp.ErrClosed) {
		t.Fatalf("retry Close: %v", err)
	}
}

var rabbitReconnectSequence atomic.Uint64

type captureRabbitDriver struct {
	mu        sync.Mutex
	opened    []driver.Conn
	base      Driver
	attempts  atomic.Int32
	failOpens atomic.Int64
}

func (d *captureRabbitDriver) Name() string                      { return d.base.Name() }
func (d *captureRabbitDriver) Capabilities() driver.Capabilities { return d.base.Capabilities() }
func (d *captureRabbitDriver) failNextOpens(count int)           { d.failOpens.Store(int64(count)) }
func (d *captureRabbitDriver) openAttempts() int                 { return int(d.attempts.Load()) }

func (d *captureRabbitDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	d.attempts.Add(1)
	for {
		rem := d.failOpens.Load()
		if rem <= 0 {
			break
		}
		if d.failOpens.CompareAndSwap(rem, rem-1) {
			return nil, classify("open", driver.KindTransient, errors.New("test injected open failure"))
		}
	}
	c, err := d.base.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.opened = append(d.opened, c)
	d.mu.Unlock()
	return c, nil
}

func (d *captureRabbitDriver) connections() []driver.Conn {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]driver.Conn(nil), d.opened...)
}

func activeRabbitConsumer(c *conn) *consumer {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for item := range c.active {
		return item
	}
	return nil
}

func waitRabbitConsumerReplacement(t *testing.T, capture *captureRabbitDriver, before *consumer) {
	t.Helper()
	waitUntil(t, "a replacement consumer", func() bool {
		for _, opened := range capture.connections() {
			c := opened.(*conn)
			c.mu.RLock()
			for item := range c.active {
				if item != before {
					c.mu.RUnlock()
					return true
				}
			}
			c.mu.RUnlock()
		}
		return false
	})
}

// waitRabbitConnConsumer waits until the newest connection is the one at index and has a consumer.
func waitRabbitConnConsumer(t *testing.T, capture *captureRabbitDriver, index int) (*conn, *consumer) {
	t.Helper()
	var c *conn
	var active *consumer
	waitUntil(t, fmt.Sprintf("a consumer on connection %d", index), func() bool {
		conns := capture.connections()
		if len(conns) != index+1 {
			return false
		}
		c = conns[index].(*conn)
		active = activeRabbitConsumer(c)
		return active != nil
	})
	return c, active
}

// closeRabbitConnection makes the broker close the connection. The management API lists a new
// connection only after a delay, so this waits for it to appear.
func closeRabbitConnection(t *testing.T, c *conn, clientID string) {
	t.Helper()
	ctx := within(t, giveUp)
	localPort := c.amqp.LocalAddr().(*net.TCPAddr).Port
	for {
		listed, err := managementGet[[]map[string]any](ctx, c.management, c.management.baseURL+"/api/connections", "connections")
		if err != nil {
			t.Fatalf("list connections: %v", err)
		}
		for _, item := range listed {
			properties, _ := item["client_properties"].(map[string]any)
			peerPort, _ := item["peer_port"].(float64)
			if item["user_provided_name"] == clientID || properties["connection_name"] == clientID || int(peerPort) == localPort {
				managementRequest(t, c.management, http.MethodDelete, "/api/connections/"+url.PathEscape(item["name"].(string)), "")
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("RabbitMQ connection %q did not appear", clientID)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func cleanupRabbitTestQueues(t *testing.T, capture *captureRabbitDriver, prefixes ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conns := capture.connections()
	if len(conns) == 0 {
		return
	}
	management := conns[0].(*conn).management
	queues, err := management.listQueues(ctx)
	if err != nil {
		t.Errorf("list live-test queues: %v", err)
		return
	}
	for _, q := range queues {
		if slices.ContainsFunc(prefixes, func(prefix string) bool { return strings.HasPrefix(q.Name, prefix) }) {
			if _, err := management.deleteQueue(ctx, q.Name); err != nil {
				t.Errorf("delete live-test queue %q: %v", q.Name, err)
			}
		}
	}
}

// rabbitManagementPort derives the port as the driver does. A test that puts the AMQP port behind a
// proxy must pass it to the driver.
func rabbitManagementPort(t *testing.T) int {
	t.Helper()
	parsed, err := url.Parse(defaultEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(parsed.Port())
	if err != nil {
		t.Fatalf("%s must carry explicit port, got %q", rabbitMQEndpointEnv, parsed.Port())
	}
	return port + 10000
}

// rabbitProxy relays connections to the fixture broker.
type rabbitProxy struct {
	listener net.Listener
	mu       sync.Mutex
	pairs    [][2]net.Conn
}

// newRabbitProxy refuses the first connections the way rejected credentials look to the client.
func newRabbitProxy(t *testing.T, refusals int) *rabbitProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &rabbitProxy{listener: ln}
	t.Cleanup(p.stop)
	go func() {
		for {
			cli, err := p.listener.Accept()
			if err != nil {
				return
			}
			if refusals > 0 {
				refusals--
				go func() {
					_, _ = readStartOk(cli)
					_ = cli.Close()
				}()
				continue
			}
			up, err := net.Dial("tcp", brokerAddress(defaultEndpoint))
			if err != nil {
				_ = cli.Close()
				continue
			}
			p.mu.Lock()
			p.pairs = append(p.pairs, [2]net.Conn{cli, up})
			p.mu.Unlock()
			go func() { _, _ = io.Copy(up, cli) }()
			go func() { _, _ = io.Copy(cli, up) }()
		}
	}()
	return p
}

func (p *rabbitProxy) endpoint(t *testing.T) string {
	t.Helper()
	parsed, err := url.Parse(defaultEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	parsed.Host = p.listener.Addr().String()
	return parsed.String()
}

// reset drops every connection with an RST, because SO_LINGER is zero. A plain Close would send a
// FIN, which reads as a clean shutdown. The listener stays open so the driver can reconnect.
func (p *rabbitProxy) reset() {
	p.mu.Lock()
	pairs := append([][2]net.Conn(nil), p.pairs...)
	p.mu.Unlock()
	for _, pair := range pairs {
		for _, s := range pair {
			if tcp, ok := s.(*net.TCPConn); ok {
				_ = tcp.SetLinger(0)
			}
			_ = s.Close()
		}
	}
}

func (p *rabbitProxy) stop() {
	_ = p.listener.Close()
	p.mu.Lock()
	pairs := append([][2]net.Conn(nil), p.pairs...)
	p.mu.Unlock()
	for _, pair := range pairs {
		_ = pair[0].Close()
		_ = pair[1].Close()
	}
}

func TestRabbitMQCoreRepairsAfterSyntheticTransientFault(t *testing.T) {
	t.Parallel()
	live := startLiveClient(t, liveSpec{name: "reconnect"})
	c, before := waitRabbitConnConsumer(t, live.capture, 0)
	injectFault(t, c, conformance.FaultConnectionDrop)
	waitRabbitConsumerReplacement(t, live.capture, before)
	live.requireOneConnection(t)
	live.publish(t, live.topics[0], 1)
	live.stop(t)
}

func injectFault(t *testing.T, c *conn, fault conformance.FaultKind) {
	t.Helper()
	inject, err := rabbitFaultInjector(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := inject(context.Background(), fault); err != nil {
		t.Fatal(err)
	}
}

func TestRabbitMQCoreReconnectsAfterRealConnectionDeath(t *testing.T) {
	t.Parallel()
	live := startLiveClient(t, liveSpec{name: "connection-death"})
	c, _ := waitRabbitConnConsumer(t, live.capture, 0)
	live.publish(t, live.topics[0], 1)
	closeRabbitConnection(t, c, live.cfg.InstanceID)
	_, _ = waitRabbitConnConsumer(t, live.capture, 1)
	live.publish(t, live.topics[0], 2)
	live.stop(t)
}

// A reset socket reaches the driver as a client-side close. The management API closes in the other
// tests arrive as a server frame and take the other path.
func TestRabbitMQCoreReconnectsAfterSocketReset(t *testing.T) {
	t.Parallel()
	requireBroker(t)
	proxy := newRabbitProxy(t, 0)
	errs := make(chan error, 8)
	live := startLiveClient(t, liveSpec{
		name: "socket-reset",
		configure: func(cfg *brokerkit.Config, _ *brokerkit.Subscription) {
			cfg.Broker.Endpoints = []string{proxy.endpoint(t)}
			cfg.Broker.DriverOptions = map[string]string{managementPortOption: strconv.Itoa(rabbitManagementPort(t))}
		},
		options: []brokerkit.Option{brokerkit.WithErrorHandler(func(_ context.Context, _ *brokerkit.Event, err error) {
			select {
			case errs <- err:
			default:
			}
		})},
	})
	_, _ = waitRabbitConnConsumer(t, live.capture, 0)
	live.publish(t, live.topics[0], 1)
	proxy.reset()
	// A fatal error would end the runner, and the wait below would then only report a timeout.
	resetErr := await(t, errs, "a consumer error after the socket reset")
	if kind, ok := driver.Classify(resetErr); !ok || kind != driver.KindTransient {
		t.Fatalf("reset error = %v (kind=%v, ok=%t), want transient", resetErr, kind, ok)
	}
	_, _ = waitRabbitConnConsumer(t, live.capture, 1)
	live.publish(t, live.topics[0], 2)
	live.stop(t)
	// The attempt count also catches a reconnect that shutdown cancelled before its dial finished.
	if opened, attempts := len(live.capture.connections()), live.capture.openAttempts(); opened != 2 || attempts != 2 {
		t.Fatalf("connections=%d attempts=%d, want 2, 2", opened, attempts)
	}
}

func TestRabbitMQCoreReconnectBudgetAfterRealConnectionDeath(t *testing.T) {
	t.Parallel()
	const budget = 2
	live := startLiveClient(t, liveSpec{name: "connection-budget", configure: func(cfg *brokerkit.Config, _ *brokerkit.Subscription) {
		cfg.Broker.MaxReconnectAttempts = budget
	}})
	c, _ := waitRabbitConnConsumer(t, live.capture, 0)
	live.publish(t, live.topics[0], 1)
	live.capture.failNextOpens(budget)
	closeRabbitConnection(t, c, live.cfg.InstanceID)
	runErr := await(t, live.runDone, "Run to return after the reconnect budget is spent")
	if kind, ok := driver.Classify(runErr); !ok || kind != driver.KindFatal || live.capture.openAttempts() != budget+1 {
		t.Fatalf("Run()=%v attempts=%d, want fatal after %d attempts", runErr, live.capture.openAttempts(), budget+1)
	}
	live.requireOneConnection(t)
}

// The injector closes the lane whose destination sorts first, so the events go to the topic after it.
func TestRabbitMQCoreRebuildsAfterLaneChannelClosure(t *testing.T) {
	t.Parallel()
	live := startLiveClient(t, liveSpec{
		name: "lane-close", topics: []string{"a", "b"},
		configure: func(cfg *brokerkit.Config, sub *brokerkit.Subscription) {
			cfg.Broker.DefaultPrefetch, sub.Prefetch = 4, 2
			cfg.Topology.Priorities = []brokerkit.Priority{brokerkit.PriorityMedium}
			sub.Priorities, sub.Retry = cfg.Topology.Priorities, brokerkit.RetryConfig{MaxAttempts: 1}
		},
	})
	c, before := waitRabbitConnConsumer(t, live.capture, 0)
	if len(before.lanes) < 2 {
		t.Fatalf("consumer has %d lanes, want one per topic", len(before.lanes))
	}
	sibling := live.topics[1]
	live.publish(t, sibling, 1)
	injectFault(t, c, conformance.FaultLaneChannelClose)
	waitRabbitConsumerReplacement(t, live.capture, before)
	live.requireOneConnection(t)
	live.publish(t, sibling, 2)
	live.stop(t)
}

// Unlike the synthetic connection drop of the conformance suite, which settles the delivery, a lost
// socket makes the next Ack or Nack return a transient error, and the broker delivers the message
// again.
func TestRabbitMQPostRealDropSettlementIsTransient(t *testing.T) {
	t.Parallel()
	requireBroker(t)
	for _, settle := range []struct {
		name string
		call func(context.Context, driver.Settler) error
	}{
		{"ack", func(ctx context.Context, s driver.Settler) error { return s.Ack(ctx) }},
		{"nack", func(ctx context.Context, s driver.Settler) error {
			return s.Nack(ctx, driver.NackOptions{Requeue: true})
		}},
	} {
		t.Run(settle.name, func(t *testing.T) {
			ctx := within(t, 20*time.Second)
			queue := fmt.Sprintf("rabbitmq-post-drop-settle-%s-%d-%d", settle.name, os.Getpid(), rabbitReconnectSequence.Add(1))
			_ = openRawChannelWithCleanup(t, []string{queue})
			proxy := newRabbitProxy(t, 0)
			c, err := (Driver{}).Open(ctx, driver.Config{
				Endpoints:     []string{proxy.endpoint(t)},
				ClientID:      queue,
				DriverOptions: map[string]string{managementPortOption: strconv.Itoa(rabbitManagementPort(t))},
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = c.Close(context.Background()) })
			mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: queue, Durable: true}}})
			if err := openTestProducer(t, ctx, c).Publish(ctx, driver.OutboundMessage{Destination: queue, Body: []byte("drop-me")}); err != nil {
				t.Fatalf("Publish: %v", err)
			}
			cs := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
			msg := mustReceiveMsg(t, ctx, cs)
			proxy.reset()
			waitUntil(t, "the driver to see the lost socket", c.(*conn).amqp.IsClosed)
			settleErr := settle.call(ctx, msg.Settle)
			if kind, ok := driver.Classify(settleErr); !ok || kind != driver.KindTransient || errors.Is(settleErr, driver.ErrAlreadySettled) {
				t.Fatalf("%s after the reset = %v (kind=%v, ok=%t), want transient and not already settled", settle.name, settleErr, kind, ok)
			}
			_ = cs.Release(context.Background())

			// The broker takes the message back by itself, so nobody has to ask for it again.
			again := openIntegrationConn(t, ctx, nil)
			next := openTestConsumer(t, ctx, again, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
			redelivered := mustReceiveMsg(t, ctx, next)
			if string(redelivered.Body) != "drop-me" {
				t.Fatalf("redelivered %q, want the message whose %s failed", redelivered.Body, settle.name)
			}
			if err := redelivered.Settle.Ack(ctx); err != nil {
				t.Fatalf("Ack after the drop: %v", err)
			}
		})
	}
}

// These tests raise a real memory alarm in the fixture container. None of them is parallel, because
// the alarm is node-wide and blocks every publisher on the broker.
//
// alarmWatermark is a share of memory no running node can stay under. blockedBatchMessages times
// blockedMessageSize is 16 MiB, more than the socket buffers on both sides hold. alarmGuardDelay
// lifts the alarm if a call is not bounded by its deadline: without it, a channel close that the
// blocked broker never answers would outlast the package timeout and hide which call was stuck.
const (
	alarmContainerEnv    = "BROKERKIT_RABBITMQ_CONTAINER"
	containerCLIEnv      = "BROKERKIT_CONTAINER_CLI"
	alarmWatermark       = "0.0000001"
	publishDeadline      = time.Second
	publishBound         = 3 * time.Second
	blockedBatchMessages = 256
	blockedMessageSize   = 64 << 10
	alarmGuardDelay      = 30 * time.Second
	unreportedDeadline   = 500 * time.Millisecond
	unreportedBound      = 2500 * time.Millisecond
)

// requireAlarmContainer fails and does not skip, so a run that cannot raise the alarm never reports
// success.
func requireAlarmContainer(t *testing.T) string {
	t.Helper()
	container := os.Getenv(alarmContainerEnv)
	if container == "" {
		t.Fatalf("%s is empty: make test-rabbitmq passes its id", alarmContainerEnv)
	}
	return container
}

func containerCLI() string {
	if cli := strings.TrimSpace(os.Getenv(containerCLIEnv)); cli != "" {
		return cli
	}
	if _, err := exec.LookPath("kiri"); err == nil {
		return "kiri"
	}
	return "docker"
}

func rabbitmqctl(container string, args ...string) (string, error) {
	cli := containerCLI()
	cmd := exec.Command(cli, append([]string{"exec", container, "rabbitmqctl"}, args...)...) //nolint:gosec // fixture container id and literal args
	output, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%s exec rabbitmqctl %s: %w: %s", cli, strings.Join(args, " "), err, bytes.TrimSpace(output))
	}
	return strings.TrimSpace(string(output)), nil
}

// raiseMemoryAlarm returns the call that lifts the alarm and puts back the watermark it replaced. Open
// every producer and consumer first: cleanups run in reverse order, and the blocked broker cannot
// answer the round trip that closes one until the alarm is lifted.
func raiseMemoryAlarm(t *testing.T, container string) func() {
	t.Helper()
	status, err := readRabbitMQStatus(container)
	if err != nil {
		t.Fatal(err)
	}
	original := strconv.FormatFloat(*status.MemoryWatermark.Relative, 'f', -1, 64)
	// A killed run can leave the alarm value behind. Restoring that would block every later test.
	if original == alarmWatermark {
		if original, err = configuredMemoryWatermark(container); err != nil || original == alarmWatermark {
			t.Fatalf("configured watermark = %q err=%v", original, err)
		}
	}
	restore := sync.OnceFunc(func() {
		if _, err := rabbitmqctl(container, "set_vm_memory_high_watermark", original); err != nil {
			t.Errorf("restoring vm_memory_high_watermark %s: %v", original, err)
		}
	})
	// Register the restore first, so an alarm raised by a command that then reported an error is
	// still lifted.
	t.Cleanup(restore)
	if _, err := rabbitmqctl(container, "set_vm_memory_high_watermark", alarmWatermark); err != nil {
		t.Fatalf("raising memory alarm: %v", err)
	}
	guard := time.AfterFunc(alarmGuardDelay, restore)
	t.Cleanup(func() { guard.Stop() })
	return restore
}

func openBlockedDestination(t *testing.T, dest string) {
	t.Helper()
	declareQuorumQueue(t, openRawChannelWithCleanup(t, []string{dest}), dest)
}

// raiseBlockedConnection publishes to trigger the notification: the broker tells a connection that
// it is blocked only when that connection publishes under the alarm. The publish is a raw one so
// that no code under test takes part in the setup.
func raiseBlockedConnection(t *testing.T, ctx context.Context, publicConn driver.Conn, dest string) {
	t.Helper()
	rc := publicConn.(*conn)
	events := rc.amqp.NotifyBlocked(make(chan amqp.Blocking, 1))
	ch, err := rc.amqp.Channel()
	if err != nil {
		t.Fatalf("raw channel: %v", err)
	}
	if err := ch.PublishWithContext(ctx, "", dest, false, false, amqp.Publishing{Body: []byte("trigger block")}); err != nil {
		t.Fatalf("trigger publish: %v", err)
	}
	if ev := await(t, events, "the broker to report the publishing block"); !ev.Active {
		t.Fatalf("unexpected unblock event: %+v", ev)
	}
	// The driver's listener got the event first, but its goroutine may not have recorded it yet.
	waitUntil(t, "the driver to record the publishing block", func() bool { return rc.blocked.Load() != nil })
}

// blockedMessage sets an id because a batch without ids is published one message at a time and
// would never fill a socket buffer.
func blockedMessage(dest, id string) driver.OutboundMessage {
	return driver.OutboundMessage{Destination: dest, Headers: []driver.Header{{Key: "id", Value: []byte(id)}}, Body: []byte("blocked")}
}

func blockedBatch(dest string) []driver.OutboundMessage {
	body := bytes.Repeat([]byte("b"), blockedMessageSize)
	msgs := make([]driver.OutboundMessage, blockedBatchMessages)
	for i := range msgs {
		msgs[i] = blockedMessage(dest, fmt.Sprintf("blocked-%d", i))
		msgs[i].Body = body
	}
	return msgs
}

func publishUnderDeadline(ctx context.Context, p driver.Producer, deadline time.Duration, msgs ...driver.OutboundMessage) (time.Duration, error) {
	pCtx, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()
	start := time.Now()
	err := p.Publish(pCtx, msgs...)
	return time.Since(start), err
}

// assertBlockedByDeadline requires the deadline as the cause. Otherwise an unrelated transient
// failure that returns early would pass.
func assertBlockedByDeadline(t *testing.T, op string, err error) {
	t.Helper()
	if kind, ok := driver.Classify(err); err == nil || !ok || kind != driver.KindTransient || !strings.Contains(err.Error(), "blocked") || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%s = %v, want transient deadline+blocked error", op, err)
	}
}

func TestPingReportsBrokerPublishingBlock(t *testing.T) {
	container := requireAlarmContainer(t)
	const dest = "rabbitmq-driver-blocked-health"
	ctx := within(t, 90*time.Second)
	openBlockedDestination(t, dest)
	c := openIntegrationConn(t, ctx, nil)
	restore := raiseMemoryAlarm(t, container)

	// The broker has not told this connection about the alarm yet, so this result is not asserted.
	_ = c.Ping(ctx)
	raiseBlockedConnection(t, ctx, c, dest)
	if err := c.Ping(ctx); err == nil || !strings.Contains(err.Error(), "blocked") {
		t.Fatalf("Ping under block = %v", err)
	} else if kind, ok := driver.Classify(err); !ok || kind != driver.KindTransient {
		t.Fatalf("Ping under block kind = (%v, %t), want transient", kind, ok)
	}
	restore()
	if err := c.(*conn).awaitUnblocked(within(t, giveUp)); err != nil {
		t.Fatalf("awaitUnblocked: %v", err)
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("Ping after alarm cleared: %v", err)
	}
}

func TestPublishDeadlineBoundsBlockedPublish(t *testing.T) {
	container := requireAlarmContainer(t)
	const dest = "rabbitmq-driver-blocked-deadline"
	ctx := within(t, 120*time.Second)
	openBlockedDestination(t, dest)
	c := openIntegrationConn(t, ctx, nil)
	cases := []struct {
		name string
		msgs []driver.OutboundMessage
	}{
		{"batch larger than socket buffers", blockedBatch(dest)},
		{"single small message", []driver.OutboundMessage{blockedMessage(dest, "blocked-small")}},
	}
	producers := make([]driver.Producer, len(cases))
	for i := range cases {
		producers[i] = openTestProducer(t, ctx, c)
	}
	_ = raiseMemoryAlarm(t, container)
	raiseBlockedConnection(t, ctx, c, dest)
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			elapsed, err := publishUnderDeadline(ctx, producers[i], publishDeadline, tc.msgs...)
			if kind, ok := driver.Classify(err); elapsed > publishBound || err == nil || !ok || kind != driver.KindTransient || !strings.Contains(err.Error(), "blocked") {
				t.Fatalf("Publish(%s) elapsed=%s err=%v", tc.name, elapsed, err)
			}
		})
	}
}

// The first publish and the batch start on connections the broker has not told about the alarm, so
// no gate stops them and only the caller's deadline can end them. The first publish makes the
// broker report the block on its connection, and the two cases after it must name that block. The
// batch needs a connection of its own: on the first one the gate would stop it before its first
// write.
func TestPublishDeadlineBoundsPublishIntoUnreportedBlock(t *testing.T) {
	container := requireAlarmContainer(t)
	const firstDest, batchDest = "rabbitmq-driver-blocked-unreported", "rabbitmq-driver-blocked-midwindow"
	ctx := within(t, 180*time.Second)
	openBlockedDestination(t, firstDest)
	openBlockedDestination(t, batchDest)
	firstConn := openIntegrationConn(t, ctx, nil)
	firstProducer := openTestProducer(t, ctx, firstConn)
	spareProducer := openTestProducer(t, ctx, firstConn)
	batchConn := openIntegrationConn(t, ctx, nil)
	batchProducer := openTestProducer(t, ctx, batchConn)

	_ = raiseMemoryAlarm(t, container)

	t.Run("first publish ends on deadline", func(t *testing.T) {
		elapsed, err := publishUnderDeadline(ctx, firstProducer, unreportedDeadline, blockedMessage(firstDest, "unreported-first"))
		// Do not require the block to be named: the broker had not reported it when this publish began.
		if kind, ok := driver.Classify(err); elapsed > unreportedBound || err == nil || !ok || kind != driver.KindTransient || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("first Publish elapsed=%s err=%v", elapsed, err)
		}
	})
	t.Run("producer after alarm reports block", func(t *testing.T) {
		pCtx, pCancel := context.WithTimeout(ctx, unreportedDeadline)
		defer pCancel()
		start := time.Now()
		_, err := firstConn.Producer(pCtx, driver.ProducerConfig{})
		if elapsed := time.Since(start); elapsed > unreportedBound {
			t.Fatalf("Producer elapsed=%s err=%v", elapsed, err)
		}
		assertBlockedByDeadline(t, "Producer", err)
	})
	t.Run("spare producer reports block", func(t *testing.T) {
		elapsed, err := publishUnderDeadline(ctx, spareProducer, unreportedDeadline, blockedMessage(firstDest, "unreported-spare"))
		if elapsed > unreportedBound {
			t.Fatalf("spare Publish elapsed=%s err=%v", elapsed, err)
		}
		assertBlockedByDeadline(t, "Publish", err)
	})
	t.Run("batch ends on deadline", func(t *testing.T) {
		elapsed, err := publishUnderDeadline(ctx, batchProducer, publishDeadline, blockedBatch(batchDest)...)
		if elapsed > publishBound {
			t.Fatalf("batch Publish elapsed=%s err=%v", elapsed, err)
		}
		assertBlockedByDeadline(t, "Publish of batch", err)
	})
}

func TestSettlementEndsAtDeadlineWhileTheSocketIsStuck(t *testing.T) {
	container := requireAlarmContainer(t)
	const dest = "rabbitmq-driver-blocked-settle"
	const deliveries = 4
	ctx := within(t, 180*time.Second)
	openBlockedDestination(t, dest)
	c := openIntegrationConn(t, ctx, nil)
	producer := openTestProducer(t, ctx, c)
	for i := range deliveries {
		if err := producer.Publish(ctx, blockedMessage(dest, fmt.Sprintf("settle-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	cs, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{dest}, Prefetch: deliveries})
	if err != nil {
		t.Fatal(err)
	}
	// Registered before the alarm is raised, so it runs after the alarm is lifted: the blocked broker
	// never answers the channel close.
	t.Cleanup(func() {
		releaseCtx, cancelRelease := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancelRelease()
		_ = cs.Release(releaseCtx)
	})
	var messages []driver.InboundMessage
	for range deliveries {
		messages = append(messages, mustReceiveMsg(t, ctx, cs))
	}

	restore := raiseMemoryAlarm(t, container)
	// Fill the socket: the broker stops reading a connection that publishes under an alarm.
	raw, err := c.(*conn).amqp.Channel()
	if err != nil {
		t.Fatal(err)
	}
	filled := make(chan struct{})
	go func() {
		defer close(filled)
		body := make([]byte, blockedMessageSize)
		for range 4 * blockedBatchMessages {
			if err := raw.PublishWithContext(ctx, "", "rabbitmq-driver-blocked-nowhere", false, false, amqp.Publishing{Body: body}); err != nil {
				return
			}
		}
	}()
	select {
	case <-filled:
		t.Fatal("the broker kept reading under the alarm")
	case <-time.After(time.Second):
	}

	// Only an ack that reaches its deadline proves that the socket is stuck: the path to the broker can
	// take some more bytes after a quiet period, and an ack written then succeeds.
	unacked := deliveries
	for stuck := false; !stuck; {
		if unacked == 0 {
			t.Fatal("every ack was written under the alarm")
		}
		settleCtx, cancelSettle := context.WithTimeout(ctx, unreportedDeadline)
		start := time.Now()
		err := messages[deliveries-unacked].Settle.Ack(settleCtx)
		elapsed := time.Since(start)
		cancelSettle()
		stuck = errors.Is(err, context.DeadlineExceeded)
		if elapsed > unreportedBound || (err != nil && !stuck) {
			t.Fatalf("Ack elapsed=%s err=%v, want it to end at its deadline", elapsed, err)
		}
		if !stuck {
			t.Logf("Ack elapsed=%s was still written", elapsed)
		}
		unacked--
	}
	restore()
	<-filled
	waitUntil(t, "the acks written after the alarm to settle", func() bool {
		rc := cs.(*consumer)
		rc.mu.Lock()
		defer rc.mu.Unlock()
		return len(rc.settlers) == unacked
	})
}

type rabbitMQStatus struct {
	MemoryWatermark struct {
		Relative *float64 `json:"relative"`
	} `json:"vm_memory_high_watermark_setting"`
}

func TestMain(m *testing.M) {
	if container := os.Getenv(alarmContainerEnv); container != "" {
		healed, err := healDirtyAlarm(container)
		if err != nil {
			_, _ = os.Stderr.WriteString("RabbitMQ fixture heal failed: " + err.Error() + "\n")
			os.Exit(1)
		}
		if healed {
			_, _ = os.Stderr.WriteString("RabbitMQ fixture heal: cleared memory alarm left by a previous killed run\n")
		}
	}
	os.Exit(m.Run())
}

func readRabbitMQStatus(container string) (rabbitMQStatus, error) {
	output, err := rabbitmqctl(container, "status", "--formatter", "json")
	if err != nil {
		return rabbitMQStatus{}, err
	}
	var status rabbitMQStatus
	if err := json.Unmarshal([]byte(output), &status); err != nil {
		return rabbitMQStatus{}, fmt.Errorf("decode RabbitMQ status: %w", err)
	}
	if status.MemoryWatermark.Relative == nil {
		return rabbitMQStatus{}, fmt.Errorf("RabbitMQ status has no relative memory watermark")
	}
	return status, nil
}

func configuredMemoryWatermark(container string) (string, error) {
	output, err := rabbitmqctl(container, "eval", "application:get_env(rabbit, vm_memory_high_watermark).")
	if err != nil {
		return "", err
	}
	value := strings.TrimSpace(output)
	if !strings.HasPrefix(value, "{ok,") || !strings.HasSuffix(value, "}") {
		return "", fmt.Errorf("unexpected RabbitMQ memory watermark setting %q", value)
	}
	value = strings.TrimSuffix(strings.TrimPrefix(value, "{ok,"), "}")
	if _, err := strconv.ParseFloat(value, 64); err != nil {
		return "", fmt.Errorf("parse RabbitMQ memory watermark setting %q: %w", value, err)
	}
	return value, nil
}

func healDirtyAlarm(container string) (bool, error) {
	status, err := readRabbitMQStatus(container)
	if err != nil {
		return false, err
	}
	alarmValue, err := strconv.ParseFloat(alarmWatermark, 64)
	if err != nil {
		return false, fmt.Errorf("parse RabbitMQ alarm watermark %q: %w", alarmWatermark, err)
	}
	if *status.MemoryWatermark.Relative != alarmValue {
		return false, nil
	}
	configured, err := configuredMemoryWatermark(container)
	if err != nil {
		return false, err
	}
	configuredValue, err := strconv.ParseFloat(configured, 64)
	if err != nil {
		return false, err
	}
	if configuredValue == alarmValue {
		return false, fmt.Errorf("configured RabbitMQ memory watermark is the alarm watermark")
	}
	_, err = rabbitmqctl(container, "set_vm_memory_high_watermark", configured)
	return err == nil, err
}
