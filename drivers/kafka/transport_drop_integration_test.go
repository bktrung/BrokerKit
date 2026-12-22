//go:build integration

package kafka

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

// kafkaResetProxy is a local TCP proxy in front of kafkaEndpoint modeled on
// RabbitMQ's rabbitResetProxy (drivers/rabbitmq/reconnect_integration_test.go).
// It can send TCP RSTs (reset) or silently drop/stall forwarding (setBlackhole)
// to test real transport failures without synthetic fault injection.
//
// Note: Kafka clients switch from the seed endpoint to the broker's advertised
// address after Metadata; initial dial, metadata fetch, and seed-bound ops
// always traverse this proxy.
type kafkaResetProxy struct {
	listener  net.Listener
	target    string
	blackhole atomic.Bool
	mu        sync.Mutex
	pairs     [][2]net.Conn
}

func newKafkaResetProxy(t *testing.T, target string) *kafkaResetProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &kafkaResetProxy{listener: ln, target: target}
	t.Cleanup(p.stop)
	go func() {
		for {
			cli, err := p.listener.Accept()
			if err != nil {
				return
			}
			if p.blackhole.Load() {
				// Keep the socket open without forwarding so client timeouts fire.
				p.mu.Lock()
				p.pairs = append(p.pairs, [2]net.Conn{cli, nil})
				p.mu.Unlock()
				continue
			}
			up, err := net.Dial("tcp", p.target)
			if err != nil {
				_ = cli.Close()
				continue
			}
			p.mu.Lock()
			p.pairs = append(p.pairs, [2]net.Conn{cli, up})
			p.mu.Unlock()
			go func() { p.relay(up, cli) }()
			go func() { p.relay(cli, up) }()
		}
	}()
	return p
}

func (p *kafkaResetProxy) relay(dst, src net.Conn) {
	buf := make([]byte, 32*1024)
	for {
		n, err := src.Read(buf)
		if n > 0 && !p.blackhole.Load() {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				return
			}
			return
		}
	}
}

func (p *kafkaResetProxy) addr() string {
	return p.listener.Addr().String()
}

func (p *kafkaResetProxy) setBlackhole(on bool) {
	p.blackhole.Store(on)
}

func (p *kafkaResetProxy) reset() {
	p.mu.Lock()
	pairs := append([][2]net.Conn(nil), p.pairs...)
	p.pairs = nil
	p.mu.Unlock()
	for _, pair := range pairs {
		for _, s := range pair {
			if s == nil {
				continue
			}
			if tcp, ok := s.(*net.TCPConn); ok {
				_ = tcp.SetLinger(0)
			}
			_ = s.Close()
		}
	}
}

func (p *kafkaResetProxy) stop() {
	_ = p.listener.Close()
	p.reset()
}

func TestKafkaTransportDropBlackholeFailsOpenBoundedAndClassified(t *testing.T) {
	requireBroker(t)
	proxy := newKafkaResetProxy(t, kafkaEndpoint)
	proxy.setBlackhole(true)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	opened, err := (Driver{}).Open(ctx, driver.Config{
		Endpoints:      []string{proxy.addr()},
		ClientID:       "brokerkit-kafka-blackhole-open",
		ConnectTimeout: 500 * time.Millisecond,
	})
	if opened != nil {
		_ = opened.Close(context.Background())
		t.Fatal("Open succeeded through blackholed TCP proxy")
	}
	if err == nil {
		t.Fatal("Open error = nil through blackholed TCP proxy")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Open took %s through blackholed proxy, want bounded shutdown", elapsed)
	}
	kind, ok := driver.Classify(err)
	if !ok || kind != driver.KindTransient {
		t.Fatalf("Open error = %v (kind=%v, ok=%t), want (KindTransient, true)", err, kind, ok)
	}
}

func TestKafkaTransportDropResetRecoversPublishConsumeCommitAndShutsDown(t *testing.T) {
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	raw, err := kgo.NewClient(kgo.SeedBrokers(kafkaEndpoint))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(raw.Close)
	admin := kadm.NewClient(raw)

	topic := kafkaTestTopic(t, "transport-drop-reset")
	group := "brokerkit-kafka-transport-drop-" + topic
	cleanupKafkaTopics(t, admin, topic)
	createKafkaTopic(t, admin, ctx, topic, 1)

	proxy := newKafkaResetProxy(t, kafkaEndpoint)
	opened, err := (Driver{}).Open(ctx, driver.Config{
		Endpoints:             []string{proxy.addr()},
		ClientID:              "brokerkit-kafka-transport-drop",
		RebalanceDrainTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("Open via proxy: %v", err)
	}
	t.Cleanup(func() { _ = opened.Close(context.Background()) })

	c := opened.(*conn)
	caps := c.Capabilities()
	producer, err := c.Producer(ctx, driver.ProducerConfig{Effective: &caps})
	if err != nil {
		t.Fatalf("Producer: %v", err)
	}
	consumer, err := c.Consumer(ctx, driver.ConsumerConfig{
		Group:        group,
		Destinations: []string{topic},
		Prefetch:     1,
		StartAt:      driver.StartEarliest,
		Effective:    &caps,
	})
	if err != nil {
		_ = producer.Close(context.Background())
		t.Fatalf("Consumer: %v", err)
	}

	// Phase 1: publish, consume, and commit before TCP reset.
	if err := producer.Publish(ctx, driver.OutboundMessage{Destination: topic, Body: []byte("before-reset")}); err != nil {
		t.Fatalf("Publish(before): %v", err)
	}
	before := receiveKafkaMsg(t, ctx, consumer)
	if string(before.Body) != "before-reset" {
		t.Fatalf("before body = %q, want before-reset", before.Body)
	}
	if err := before.Settle.Ack(ctx); err != nil {
		t.Fatalf("Ack(before): %v", err)
	}

	// Sever active proxied sockets with TCP RST.
	proxy.reset()

	// Phase 2: publish, consume, and commit recover after TCP reset.
	if err := producer.Publish(ctx, driver.OutboundMessage{Destination: topic, Body: []byte("after-reset")}); err != nil {
		t.Fatalf("Publish(after): %v", err)
	}
	after := receiveKafkaMsg(t, ctx, consumer)
	if string(after.Body) != "after-reset" {
		t.Fatalf("after body = %q, want after-reset", after.Body)
	}
	if err := after.Settle.Ack(ctx); err != nil {
		t.Fatalf("Ack(after): %v", err)
	}

	// Phase 3: bounded clean shutdown with no hung goroutines or leaked settlements.
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopCancel()
	if err := consumer.Stop(stopCtx); err != nil {
		t.Fatalf("consumer.Stop: %v", err)
	}
	if err := producer.Close(stopCtx); err != nil {
		t.Fatalf("producer.Close: %v", err)
	}
	if err := opened.Close(stopCtx); err != nil {
		t.Fatalf("conn.Close: %v", err)
	}
}

func TestKafkaTransportDropBlackholeDuringActiveConnectionBoundsClose(t *testing.T) {
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	proxy := newKafkaResetProxy(t, kafkaEndpoint)
	opened, err := (Driver{}).Open(ctx, driver.Config{
		Endpoints:      []string{proxy.addr()},
		ClientID:       "brokerkit-kafka-blackhole-close",
		ConnectTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open via proxy: %v", err)
	}

	proxy.setBlackhole(true)
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer closeCancel()
	if err := opened.Close(closeCtx); err != nil {
		t.Fatalf("Close with blackholed proxy: %v", err)
	}
}

func receiveKafkaMsg(t *testing.T, ctx context.Context, consumer driver.Consumer) driver.InboundMessage {
	t.Helper()
	select {
	case msg, ok := <-consumer.Messages():
		if !ok {
			t.Fatal("consumer Messages channel closed unexpectedly")
		}
		return msg
	case <-ctx.Done():
		t.Fatalf("timed out waiting for Kafka message: %v", ctx.Err())
		return driver.InboundMessage{}
	}
}
