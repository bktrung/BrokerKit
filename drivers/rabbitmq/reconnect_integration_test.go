//go:build integration

package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/driver/conformance"
)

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

func waitRabbit(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !cond() {
		select {
		case <-deadline.C:
			t.Fatal("RabbitMQ reconnect condition timed out")
		case <-ticker.C:
		}
	}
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
	waitRabbit(t, func() bool {
		for _, opened := range capture.connections() {
			if c, ok := opened.(*conn); ok {
				c.mu.RLock()
				for item := range c.active {
					if item != before {
						c.mu.RUnlock()
						return true
					}
				}
				c.mu.RUnlock()
			}
		}
		return false
	})
}

func waitRabbitConnConsumer(t *testing.T, capture *captureRabbitDriver, index int) *conn {
	t.Helper()
	waitRabbit(t, func() bool {
		conns := capture.connections()
		if len(conns) != index+1 {
			return false
		}
		c, ok := conns[index].(*conn)
		return ok && activeRabbitConsumer(c) != nil
	})
	return capture.connections()[index].(*conn)
}

func closeRabbitConnection(ctx context.Context, c *conn, clientID string) error {
	localPort := -1
	if local := c.amqp.LocalAddr(); local != nil {
		if _, port, err := net.SplitHostPort(local.String()); err == nil {
			localPort, _ = strconv.Atoi(port)
		}
	}
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.management.baseURL+"/api/connections", nil)
		if err != nil {
			return err
		}
		req.SetBasicAuth(c.management.username, c.management.password)
		resp, err := c.management.client.Do(req)
		if err != nil {
			return err
		}
		var conns []map[string]any
		decodeErr := json.NewDecoder(resp.Body).Decode(&conns)
		_ = resp.Body.Close()
		if decodeErr != nil {
			return decodeErr
		}
		if resp.StatusCode >= 300 {
			return fmt.Errorf("management API GET connections: %s", resp.Status)
		}
		for _, item := range conns {
			name, _ := item["name"].(string)
			provided, _ := item["user_provided_name"].(string)
			if provided == "" {
				if props, ok := item["client_properties"].(map[string]any); ok {
					provided, _ = props["connection_name"].(string)
				}
			}
			peerPort, _ := item["peer_port"].(float64)
			if provided != clientID && int(peerPort) != localPort {
				continue
			}
			del, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.management.baseURL+"/api/connections/"+url.PathEscape(name), nil)
			if err != nil {
				return err
			}
			del.SetBasicAuth(c.management.username, c.management.password)
			resp, err := c.management.client.Do(del)
			if err != nil {
				return err
			}
			_ = resp.Body.Close()
			if resp.StatusCode >= 300 {
				return fmt.Errorf("management API DELETE connection %q: %s", name, resp.Status)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return fmt.Errorf("RabbitMQ connection %q did not appear", clientID)
		case <-ticker.C:
		}
	}
}

func cleanupRabbitTestQueues(t *testing.T, capture *captureRabbitDriver, prefixes ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	seen := make(map[string]struct{})
	for _, opened := range capture.connections() {
		c, ok := opened.(*conn)
		if !ok || c.management == nil {
			continue
		}
		queues, err := c.management.listQueues(ctx)
		if err != nil {
			t.Errorf("list live-test queues: %v", err)
			continue
		}
		for _, q := range queues {
			if _, dup := seen[q.Name]; dup {
				continue
			}
			for _, prefix := range prefixes {
				if strings.HasPrefix(q.Name, prefix) {
					seen[q.Name] = struct{}{}
					if _, err := c.management.deleteQueue(ctx, q.Name); err != nil {
						t.Errorf("delete live-test queue %q: %v", q.Name, err)
					}
					break
				}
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

type rabbitResetProxy struct {
	listener net.Listener
	target   string
	mu       sync.Mutex
	pairs    [][2]net.Conn
}

func newRabbitResetProxy(t *testing.T, target string) *rabbitResetProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &rabbitResetProxy{listener: ln, target: target}
	t.Cleanup(p.stop)
	go func() {
		for {
			cli, err := p.listener.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", p.target)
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

func (p *rabbitResetProxy) endpoint(t *testing.T) string {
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
func (p *rabbitResetProxy) reset() {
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

func (p *rabbitResetProxy) stop() {
	_ = p.listener.Close()
	p.mu.Lock()
	pairs := append([][2]net.Conn(nil), p.pairs...)
	p.mu.Unlock()
	for _, pair := range pairs {
		_ = pair[0].Close()
		_ = pair[1].Close()
	}
}

func subscribeSimple(t *testing.T, client *brokerkit.Client, name string, topics []string, prefetch int, handled *atomic.Int32, handleTopic string) <-chan error {
	t.Helper()
	handlers := make(map[string]brokerkit.Handler, len(topics))
	for _, topic := range topics {
		if topic == handleTopic {
			handlers[topic] = brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error { handled.Add(1); return nil })
		} else {
			handlers[topic] = brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error { return nil })
		}
	}
	runner, err := client.Subscribe(context.Background(), brokerkit.Subscription{
		Name: name, Topics: topics, Prefetch: prefetch, HandlerTimeout: 2 * time.Second, Handlers: handlers,
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- runner.Run(context.Background()) }()
	return done
}

func TestRabbitMQCoreRepairsAfterSyntheticTransientFault(t *testing.T) {
	requireBroker(t)
	seq := rabbitReconnectSequence.Add(1)
	topic := fmt.Sprintf("reconnect.live.%d.%d", os.Getpid(), seq)
	cfg := newRabbitBrokerConfig("reconnect", fmt.Sprint(seq), defaultEndpoint, 3, 1, nil)
	capture := &captureRabbitDriver{base: Driver{}}
	client := newRabbitClient(t, cfg, capture, []string{"brokerkit.test." + topic, "brokerkit.test.unknown.dlq.reconnect-live"})
	var handled atomic.Int32
	runDone := subscribeSimple(t, client, "reconnect-live", []string{topic}, 12, &handled, topic)
	c := waitRabbitConnConsumer(t, capture, 0)
	before := activeRabbitConsumer(c)
	inj, err := rabbitFaultInjector(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := inj(context.Background(), conformance.FaultConnectionDrop); err != nil {
		t.Fatal(err)
	}
	waitRabbitConsumerReplacement(t, capture, before)
	if len(capture.connections()) != 1 {
		t.Fatalf("Open count = %d, want 1", len(capture.connections()))
	}
	if _, err := client.Publisher().Publish(context.Background(), topic, map[string]string{"source": "reconnect"}); err != nil {
		t.Fatal(err)
	}
	waitRabbit(t, func() bool { return handled.Load() == 1 })
	if err := client.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := <-runDone; err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

func TestRabbitMQCoreReconnectsAfterRealConnectionDeath(t *testing.T) {
	requireBroker(t)
	seq := rabbitReconnectSequence.Add(1)
	topic := fmt.Sprintf("connection-death.live.%d.%d", os.Getpid(), seq)
	cfg := newRabbitBrokerConfig("connection-death", fmt.Sprint(seq), defaultEndpoint, 3, 1, nil)
	capture := &captureRabbitDriver{base: Driver{}}
	client := newRabbitClient(t, cfg, capture, []string{"brokerkit.test." + topic, "brokerkit.test.unknown.dlq.connection-death"})
	var handled atomic.Int32
	runDone := subscribeSimple(t, client, "connection-death-live", []string{topic}, 12, &handled, topic)
	c := waitRabbitConnConsumer(t, capture, 0)
	if _, err := client.Publisher().Publish(context.Background(), topic, map[string]string{"phase": "before"}); err != nil {
		t.Fatal(err)
	}
	waitRabbit(t, func() bool { return handled.Load() == 1 })
	if err := closeRabbitConnection(context.Background(), c, cfg.InstanceID); err != nil {
		t.Fatal(err)
	}
	_ = waitRabbitConnConsumer(t, capture, 1)
	if _, err := client.Publisher().Publish(context.Background(), topic, map[string]string{"phase": "after"}); err != nil {
		t.Fatal(err)
	}
	waitRabbit(t, func() bool { return handled.Load() == 2 })
	if err := client.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := <-runDone; err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

// A reset socket reaches the driver as a client-side close. The management API closes in the tests
// above arrive as a server frame and take the other path.
func TestRabbitMQCoreReconnectsAfterSocketReset(t *testing.T) {
	requireBroker(t)
	seq := rabbitReconnectSequence.Add(1)
	topic := fmt.Sprintf("socket-reset.live.%d.%d", os.Getpid(), seq)
	proxy := newRabbitResetProxy(t, brokerAddress(defaultEndpoint))
	cfg := newRabbitBrokerConfig("socket-reset", fmt.Sprint(seq), proxy.endpoint(t), 3, 1, map[string]string{
		"rabbitmq.managementPort": strconv.Itoa(rabbitManagementPort(t)),
	})
	capture := &captureRabbitDriver{base: Driver{}}
	errs := make(chan error, 8)
	client := newRabbitClient(t, cfg, capture, []string{"brokerkit.test." + topic, "brokerkit.test.unknown.dlq.socket-reset-live"},
		brokerkit.WithErrorHandler(func(_ context.Context, _ *brokerkit.Event, err error) {
			select {
			case errs <- err:
			default:
			}
		}))
	var handled atomic.Int32
	runDone := subscribeSimple(t, client, "socket-reset-live", []string{topic}, 12, &handled, topic)
	_ = waitRabbitConnConsumer(t, capture, 0)
	if _, err := client.Publisher().Publish(context.Background(), topic, map[string]string{"phase": "before"}); err != nil {
		t.Fatal(err)
	}
	waitRabbit(t, func() bool { return handled.Load() == 1 })
	proxy.reset()
	select {
	// A fatal error would end the runner, and the wait below would then only report a timeout.
	case resetErr := <-errs:
		if kind, ok := driver.Classify(resetErr); !ok || kind != driver.KindTransient {
			t.Fatalf("reset error = %v (kind=%v, ok=%t), want transient", resetErr, kind, ok)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("no consumer error after socket reset")
	}
	_ = waitRabbitConnConsumer(t, capture, 1)
	if _, err := client.Publisher().Publish(context.Background(), topic, map[string]string{"phase": "after"}); err != nil {
		t.Fatal(err)
	}
	waitRabbit(t, func() bool { return handled.Load() == 2 })
	if err := client.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run() = %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run() did not return after Close")
	}
	// The attempt count also catches a reconnect that shutdown cancelled before its dial finished.
	if len(capture.connections()) != 2 || capture.openAttempts() != 2 {
		t.Fatalf("connections=%d attempts=%d, want 2, 2", len(capture.connections()), capture.openAttempts())
	}
}

func TestRabbitMQCoreReconnectBudgetAfterRealConnectionDeath(t *testing.T) {
	requireBroker(t)
	seq := rabbitReconnectSequence.Add(1)
	topic := fmt.Sprintf("connection-budget.live.%d.%d", os.Getpid(), seq)
	cfg := newRabbitBrokerConfig("connection-budget", fmt.Sprint(seq), defaultEndpoint, 2, 1, nil)
	capture := &captureRabbitDriver{base: Driver{}}
	client := newRabbitClient(t, cfg, capture, []string{"brokerkit.test." + topic, "brokerkit.test.unknown.dlq.connection-budget"})
	var handled atomic.Int32
	runDone := subscribeSimple(t, client, "connection-budget-live", []string{topic}, 12, &handled, topic)
	c := waitRabbitConnConsumer(t, capture, 0)
	if _, err := client.Publisher().Publish(context.Background(), topic, map[string]string{"phase": "before"}); err != nil {
		t.Fatal(err)
	}
	waitRabbit(t, func() bool { return handled.Load() == 1 })
	capture.failNextOpens(cfg.Broker.MaxReconnectAttempts)
	if err := closeRabbitConnection(context.Background(), c, cfg.InstanceID); err != nil {
		t.Fatal(err)
	}
	var runErr error
	select {
	case runErr = <-runDone:
	case <-time.After(15 * time.Second):
		t.Fatal("runner did not exit after reconnect budget exhaustion")
	}
	if kind, ok := driver.Classify(runErr); runErr == nil || !ok || kind != driver.KindFatal || capture.openAttempts() != 3 || len(capture.connections()) != 1 {
		t.Fatalf("Run()=%v attempts=%d conns=%d", runErr, capture.openAttempts(), len(capture.connections()))
	}
}

func TestRabbitMQCoreRebuildsAfterLaneChannelClosure(t *testing.T) {
	requireBroker(t)
	seq := rabbitReconnectSequence.Add(1)
	topicA := fmt.Sprintf("lane-close.live.%d.%d.a", os.Getpid(), seq)
	topicB := fmt.Sprintf("lane-close.live.%d.%d.b", os.Getpid(), seq)
	cfg := newRabbitBrokerConfig("lane-close", fmt.Sprint(seq), defaultEndpoint, 3, 4, nil)
	cfg.Topology.Priorities = []brokerkit.Priority{brokerkit.PriorityMedium}
	capture := &captureRabbitDriver{base: Driver{}}
	client := newRabbitClient(t, cfg, capture, []string{fmt.Sprintf("brokerkit.test.lane-close.live.%d.%d.", os.Getpid(), seq), "brokerkit.test.unknown.dlq.lane-close-live"})
	var handledB atomic.Int32
	runner, err := client.Subscribe(context.Background(), brokerkit.Subscription{
		Name: "lane-close-live", Topics: []string{topicA, topicB},
		Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}, Retry: brokerkit.RetryConfig{MaxAttempts: 1},
		Prefetch: 2, HandlerTimeout: 2 * time.Second,
		Handlers: map[string]brokerkit.Handler{
			topicA: brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error { return nil }),
			topicB: brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error { handledB.Add(1); return nil }),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(context.Background()) }()
	waitRabbit(t, func() bool {
		conns := capture.connections()
		if len(conns) != 1 {
			return false
		}
		c, ok := conns[0].(*conn)
		if !ok {
			return false
		}
		c.mu.RLock()
		defer c.mu.RUnlock()
		for item := range c.active {
			if len(item.lanes) >= 2 {
				return true
			}
		}
		return false
	})
	c := capture.connections()[0].(*conn)
	before := activeRabbitConsumer(c)
	if _, err := client.Publisher().Publish(context.Background(), topicB, map[string]string{"phase": "before"}); err != nil {
		t.Fatal(err)
	}
	waitRabbit(t, func() bool { return handledB.Load() == 1 })
	inj, err := rabbitFaultInjector(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := inj(context.Background(), conformance.FaultLaneChannelClose); err != nil {
		t.Fatal(err)
	}
	waitRabbitConsumerReplacement(t, capture, before)
	if len(capture.connections()) != 1 {
		t.Fatalf("Open count = %d, want 1", len(capture.connections()))
	}
	if _, err := client.Publisher().Publish(context.Background(), topicB, map[string]string{"phase": "after"}); err != nil {
		t.Fatal(err)
	}
	waitRabbit(t, func() bool { return handledB.Load() == 2 })
	if err := client.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := <-runDone; err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

// TestRabbitMQPostRealDropSettlementIsTransient documents the real AMQP
// post-connection-drop settlement contract: unlike the
// synthetic FaultConnectionDrop injector (which triggers ErrAlreadySettled /
// KindFatal), calling Ack or Nack on a delivery after the underlying TCP socket
// drops returns a classified KindTransient error, and the broker delivers the
// message again.
func TestRabbitMQPostRealDropSettlementIsTransient(t *testing.T) {
	requireBroker(t)
	for _, settle := range []struct {
		name string
		call func(context.Context, driver.Settler) error
	}{
		{name: "ack", call: func(ctx context.Context, s driver.Settler) error { return s.Ack(ctx) }},
		{name: "nack", call: func(ctx context.Context, s driver.Settler) error {
			return s.Nack(ctx, driver.NackOptions{Requeue: true})
		}},
	} {
		t.Run(settle.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			seq := rabbitReconnectSequence.Add(1)
			queue := fmt.Sprintf("rabbitmq-post-drop-settle-%s-%d-%d", settle.name, os.Getpid(), seq)
			proxy := newRabbitResetProxy(t, brokerAddress(defaultEndpoint))
			raw, err := (Driver{}).Open(ctx, driver.Config{
				Endpoints:     []string{proxy.endpoint(t)},
				ClientID:      queue,
				DriverOptions: map[string]string{managementPortOption: strconv.Itoa(rabbitManagementPort(t))},
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			c := raw.(*conn)
			_ = openRawChannelWithCleanup(t, []string{queue})
			if _, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{
				Destinations: []driver.DestinationSpec{{Name: queue, Durable: true}},
			}); err != nil {
				_ = c.Close(context.Background())
				t.Fatalf("EnsureTopology: %v", err)
			}
			p, err := c.Producer(ctx, driver.ProducerConfig{})
			if err != nil {
				_ = c.Close(context.Background())
				t.Fatalf("Producer: %v", err)
			}
			if err := p.Publish(ctx, driver.OutboundMessage{Destination: queue, Body: []byte("drop-me")}); err != nil {
				_ = p.Close(context.Background())
				_ = c.Close(context.Background())
				t.Fatalf("Publish: %v", err)
			}
			cs, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
			if err != nil {
				_ = p.Close(context.Background())
				_ = c.Close(context.Background())
				t.Fatalf("Consumer: %v", err)
			}
			msg := mustReceiveMsg(t, ctx, cs)
			proxy.reset()
			waitRabbit(t, func() bool { return c.amqp.IsClosed() })
			settleErr := settle.call(ctx, msg.Settle)
			if settleErr == nil {
				t.Fatalf("%s after real TCP reset returned nil, want KindTransient", settle.name)
			}
			if kind, ok := driver.Classify(settleErr); !ok || kind != driver.KindTransient {
				t.Fatalf("%s error = %v (kind=%v, ok=%t), want (KindTransient, true)", settle.name, settleErr, kind, ok)
			}
			if errors.Is(settleErr, driver.ErrAlreadySettled) {
				t.Fatalf("%s error = %v, must not masquerade as ErrAlreadySettled after real drop", settle.name, settleErr)
			}
			_ = cs.Release(context.Background())
			_ = p.Close(context.Background())
			_ = c.Close(context.Background())

			// The broker takes the message back by itself, so nobody has to ask for it again.
			again, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{defaultEndpoint}, ClientID: queue + "-again"})
			if err != nil {
				t.Fatalf("Open after the drop: %v", err)
			}
			defer func() { _ = again.Close(context.Background()) }()
			next, err := again.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
			if err != nil {
				t.Fatalf("Consumer after the drop: %v", err)
			}
			redelivered := mustReceiveMsg(t, ctx, next)
			if string(redelivered.Body) != "drop-me" {
				t.Fatalf("redelivered %q, want the message whose %s failed", redelivered.Body, settle.name)
			}
			if err := redelivered.Settle.Ack(ctx); err != nil {
				t.Fatalf("Ack after the drop: %v", err)
			}
			_ = next.Stop(ctx)
		})
	}
}
