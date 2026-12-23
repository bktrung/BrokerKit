//go:build integration

package rabbitmq

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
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

func newRabbitBrokerConfig(service, instanceID, endpoint string, maxReconnect, prefetch int, opts map[string]string) brokerkit.Config {
	return brokerkit.Config{
		Env:        "test",
		Service:    service,
		InstanceID: instanceID,
		Broker: brokerkit.BrokerConfig{
			Driver:               "rabbitmq",
			Endpoints:            []string{endpoint},
			ConnectTimeout:       5 * time.Second,
			MaxReconnectAttempts: maxReconnect,
			DefaultPrefetch:      prefetch,
			DriverOptions:        opts,
		},
		Topology: brokerkit.TopologyConfig{Policy: brokerkit.TopologyDeclare},
		Lifecycle: brokerkit.LifecycleConfig{
			DrainTimeout: 5 * time.Second,
			HandlerGrace: 500 * time.Millisecond,
			CloseTimeout: 5 * time.Second,
		},
	}
}

func newRabbitClient(t *testing.T, cfg brokerkit.Config, capture *captureRabbitDriver, cleanupPrefixes []string, extra ...brokerkit.Option) *brokerkit.Client {
	t.Helper()
	opts := append([]brokerkit.Option{
		brokerkit.WithDriver(capture),
		brokerkit.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	}, extra...)
	client, err := brokerkit.New(context.Background(), cfg, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = client.Close(context.Background())
		if len(cleanupPrefixes) > 0 {
			cleanupRabbitTestQueues(t, capture, cleanupPrefixes...)
		}
	})
	return client
}

func TestConnectionCapabilitiesFollowQueueType(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, tc := range []struct {
		name    string
		options map[string]string
		want    bool
	}{
		{"default quorum", nil, true},
		{"classic", map[string]string{"rabbitmq.queueType": "classic"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := openIntegrationConn(t, ctx, tc.options)
			if caps := c.Capabilities(); caps.NativeDeliveryCount != tc.want || caps.NativeDLQ != tc.want {
				t.Fatalf("capabilities = %+v, want native=%t", caps, tc.want)
			}
		})
	}
}

func TestOpenAllowsPlaintextLoopback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = openIntegrationConn(t, ctx, nil)
}

func TestDriverOpenPingClose(t *testing.T) {
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{defaultEndpoint}, ConnectTimeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got := c.BrokerInfo().Kind; got != "rabbitmq" {
		t.Fatalf("BrokerInfo().Kind = %q, want rabbitmq", got)
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if err := c.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := c.Close(ctx); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

type expiredDeadlineContext struct {
	context.Context
	deadline time.Time
}

func (c expiredDeadlineContext) Deadline() (time.Time, bool) { return c.deadline, true }

func TestCloseTimeoutRemainsRetryable(t *testing.T) {
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	publicConn, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{defaultEndpoint}})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := publicConn.Close(expiredDeadlineContext{Context: context.Background(), deadline: time.Unix(0, 0)}); err == nil {
		t.Fatal("Close() = nil, want timeout")
	}
	if publicConn.(*conn).closed {
		t.Fatal("connection marked closed after failed Close")
	}
	if err := publicConn.Close(context.Background()); err != nil && !errors.Is(err, amqp.ErrClosed) {
		t.Fatalf("retry Close: %v", err)
	}
}
