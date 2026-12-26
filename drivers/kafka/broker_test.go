package kafka

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/bktrung/brokerkit/driver"
)

const (
	defaultKafkaEndpoint = "localhost:19092"
	kafkaEndpointEnv     = "BROKERKIT_KAFKA_ENDPOINT"
)

var kafkaEndpoint = resolveKafkaEndpoint()

func resolveKafkaEndpoint() string {
	if endpoint := os.Getenv(kafkaEndpointEnv); endpoint != "" {
		return endpoint
	}
	return defaultKafkaEndpoint
}

var brokerProbe struct {
	once   sync.Once
	reason string
}

// requireBroker probes the Kafka fixture once per package and fails the calling
// test when it is unreachable. There is no skip branch: a test that needs this
// fixture lives in an _integration_test.go file, so the only honest outcomes for
// it are a pass and a failure that names the missing fixture. The probe runs once
// per package, so one dial decides the whole suite.
func requireBroker(t *testing.T) {
	t.Helper()
	brokerProbe.once.Do(func() {
		conn, err := net.DialTimeout("tcp", kafkaEndpoint, 2*time.Second)
		if err != nil {
			brokerProbe.reason = err.Error()
			return
		}
		_ = conn.Close()
	})
	if brokerProbe.reason != "" {
		t.Fatalf("Kafka fixture unreachable (%s); start it with `make kafka-up`", brokerProbe.reason)
	}
}

// assertFatalOpenError checks the shape of an Open refusal: a classified fatal
// error, tagged with the open operation, carrying the expected text. It lives in
// this file rather than beside the tests that use it because kafka_test.go needs it
// and kafka_test.go is not an integration file, so a definition in an integration
// file would leave the broker-free build unable to compile.
func assertFatalOpenError(t *testing.T, err error, wantText string) {
	t.Helper()
	if err == nil {
		t.Fatal("Open() error = nil, want classified fatal error")
	}
	if !strings.Contains(err.Error(), wantText) {
		t.Fatalf("Open() error = %v, want text %q", err, wantText)
	}
	var classified *driver.Error
	if !errors.As(err, &classified) {
		t.Fatalf("Open() error = %T, want *driver.Error", err)
	}
	if classified.Op != "open" {
		t.Errorf("Open() error Op = %q, want open", classified.Op)
	}
	if classified.Kind() != driver.KindFatal {
		t.Errorf("Open() error Kind = %v, want fatal", classified.Kind())
	}
}

// noDialKafkaOption returns the option a test hands to kgo.NewClient when it
// builds a client to inspect its resolved options or to drive a teardown path
// whose network calls are stubbed out. franz-go dials a seed broker from a
// background metadata fetch, so a client built from a compiled-in seed reaches
// whatever another lane happens to be running on the default port, from a test
// that never needs a broker. Every such site shares this one option so the
// decision cannot be right at three call sites and wrong at a fourth.
func noDialKafkaOption() kgo.Opt {
	return kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("test client never dials")
	})
}

// newWireKafkaClient builds a franz-go client backed by an in-process net.Pipe
// server. handle receives the API key, version, and request body (past the
// request header, plus one tagged-fields byte when flexible is true) and
// returns the serialized response body (or nil to leave the request unanswered).
func newWireKafkaClient(
	t *testing.T,
	seed string,
	versions *kversion.Versions,
	flexible func(key uint16, version int16) bool,
	handle func(key uint16, version int16, payload []byte) ([]byte, bool),
	extra ...kgo.Opt,
) *kgo.Client {
	t.Helper()
	var (
		mu      sync.Mutex
		pipes   []net.Conn
		closed  bool
		workers sync.WaitGroup
	)
	client, err := kgo.NewClient(append(extra,
		kgo.SeedBrokers(seed),
		kgo.MaxVersions(versions),
		kgo.RequestRetries(0),
		kgo.Dialer(func(_ context.Context, _, _ string) (net.Conn, error) {
			mu.Lock()
			defer mu.Unlock()
			if closed {
				return nil, net.ErrClosed
			}
			front, back := net.Pipe()
			pipes = append(pipes, front, back)
			workers.Go(func() {
				defer back.Close()
				for {
					var size [4]byte
					if _, err := io.ReadFull(back, size[:]); err != nil {
						return
					}
					n := binary.BigEndian.Uint32(size[:])
					if n < 10 || n > 1<<20 {
						t.Errorf("invalid wire fixture request size %d", n)
						return
					}
					frame := make([]byte, n)
					if _, err := io.ReadFull(back, frame); err != nil {
						return
					}
					key := binary.BigEndian.Uint16(frame)
					version := int16(binary.BigEndian.Uint16(frame[2:])) //nolint:gosec // pinned test API version
					offset := 10
					if clientIDLen := binary.BigEndian.Uint16(frame[8:]); clientIDLen != 0xffff {
						offset += int(clientIDLen)
					}
					isFlex := flexible != nil && flexible(key, version)
					if isFlex {
						offset++
					}
					if offset > len(frame) {
						t.Error("truncated wire fixture request header")
						return
					}
					body, ok := handle(key, version, frame[offset:])
					if !ok {
						return
					}
					if body == nil {
						continue
					}
					hdrLen := 4
					if isFlex {
						hdrLen = 5
					}
					reply := make([]byte, 4+hdrLen+len(body))
					binary.BigEndian.PutUint32(reply[:4], uint32(hdrLen+len(body))) //nolint:gosec // bounded fixture frame
					copy(reply[4:8], frame[4:8])
					copy(reply[4+hdrLen:], body)
					if _, err := back.Write(reply); err != nil {
						return
					}
				}
			})
			return front, nil
		}),
	)...)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() {
		mu.Lock()
		closed = true
		for _, p := range pipes {
			_ = p.Close()
		}
		mu.Unlock()
		client.Close()
		workers.Wait()
	})
	return client
}
