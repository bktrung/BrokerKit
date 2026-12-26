package rabbitmq

import (
	"context"
	"net"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"
)

const (
	// Local fixture credentials are intentional and never used for production endpoints.
	defaultRabbitMQEndpoint = "amqp://guest:guest@localhost:5672/" //nolint:gosec // test fixture endpoint
	rabbitMQEndpointEnv     = "BROKERKIT_RABBITMQ_ENDPOINT"
)

var defaultEndpoint = resolveRabbitMQEndpoint()

func resolveRabbitMQEndpoint() string {
	if endpoint := os.Getenv(rabbitMQEndpointEnv); endpoint != "" {
		return endpoint
	}
	return defaultRabbitMQEndpoint
}

func brokerAddress(endpoint string) string {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Hostname() == "" {
		return ""
	}
	port := parsed.Port()
	if port == "" {
		port = "5672"
		if parsed.Scheme == "amqps" {
			port = "5671"
		}
	}
	return net.JoinHostPort(parsed.Hostname(), port)
}

var brokerProbe struct {
	once   sync.Once
	reason string
}

// requireBroker probes the RabbitMQ fixture once per package and fails the calling test when it is
// unreachable. It never skips, so a missing fixture cannot look like a pass.
func requireBroker(t *testing.T) {
	t.Helper()
	brokerProbe.once.Do(func() {
		conn, err := net.DialTimeout("tcp", brokerAddress(defaultEndpoint), 2*time.Second)
		if err != nil {
			brokerProbe.reason = err.Error()
			return
		}
		_ = conn.Close()
	})
	if brokerProbe.reason != "" {
		t.Fatalf("RabbitMQ fixture unreachable (%s); start it with `make broker-up`", brokerProbe.reason)
	}
}

// giveUp only ends a test whose event never comes, so it is long enough for a busy machine. A deadline
// that a test expects to pass is short and written where it is used.
const giveUp = 15 * time.Second

// await returns the next value of ch. A closed channel counts, so it also waits for a signal.
func await[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(giveUp):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// within returns a context that ends after limit, or with the test.
func within(t *testing.T, limit time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	t.Cleanup(cancel)
	return ctx
}

// waitUntil polls for a state that has no channel to wait on.
func waitUntil(t *testing.T, what string, ready func() bool) {
	t.Helper()
	timeout := time.After(giveUp)
	for !ready() {
		select {
		case <-timeout:
			t.Fatalf("timed out waiting for %s", what)
		case <-time.After(time.Millisecond):
		}
	}
}

// async runs call on its own goroutine and hands over its result.
func async[T any](call func() T) <-chan T {
	result := make(chan T, 1)
	go func() { result <- call() }()
	return result
}

// requirePending fails when a call that must still be waiting has already returned.
func requirePending(t *testing.T, name string, result <-chan error) {
	t.Helper()
	select {
	case err := <-result:
		t.Fatalf("%s returned %v too early", name, err)
	default:
	}
}
