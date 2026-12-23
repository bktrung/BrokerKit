package rabbitmq

import (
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
