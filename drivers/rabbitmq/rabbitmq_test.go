package rabbitmq

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/driver/conformance"
)

func TestDetachedWorkAfterShutdownRunsInline(t *testing.T) {
	for _, name := range []string{"channel close", "publish watcher", "confirmation release"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := &conn{}
				if err := c.waitDetached(context.Background()); err != nil {
					t.Fatal(err)
				}
				release, returned, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
				// Lets the inline work finish, so the goroutines below can exit.
				defer close(release)
				go func() {
					switch name {
					case "channel close":
						c.startChannelCloseWithFinish(func() error { <-release; return nil }, func(error) { close(finished) })
					case "publish watcher":
						returns := make(chan amqp.Return)
						go func() { <-release; close(returns) }()
						w := startPublishWatcher(c, returns, nil)
						go func() { <-w.done; close(finished) }()
					case "confirmation release":
						w := &publishWatcher{done: make(chan struct{})}
						close(w.done)
						(&publishChannel{watcher: w}).releaseWhenResolved(c, nil, []publishConfirmation{&fakeConfirmation{done: release}})
						close(finished)
					}
					close(returned)
				}()
				synctest.Wait()
				select {
				case <-returned:
					t.Fatal("late detached work returned before completing inline")
				default:
				}
				t.Cleanup(func() { <-returned; <-finished })
			})
		})
	}
}

func TestDriverOptions(t *testing.T) {
	for option, tc := range map[string]struct {
		resolve  func(map[string]string) (any, error)
		unset    any
		accepted map[string]any
		refused  []string
		errText  string // the option's name, unless the error lists the allowed values
	}{
		"rabbitmq.queueType": {
			resolve:  func(o map[string]string) (any, error) { return configuredQueueKind(o) },
			unset:    queueKindQuorum,
			accepted: map[string]any{"quorum": queueKindQuorum, "classic": queueKindClassic, " CLASSIC ": queueKindClassic},
			refused:  []string{"stream"},
			errText:  "quorum, classic",
		},
		"rabbitmq.brokerPrefetch": {
			resolve:  func(o map[string]string) (any, error) { return resolveBrokerPrefetch(o) },
			unset:    0,
			accepted: map[string]any{"64": 64, "65535": 65535},
			refused:  []string{"many", "0", "-1", "65536"},
		},
		"rabbitmq.trustBrokerTimestamp": {
			resolve:  func(o map[string]string) (any, error) { return resolveTrustBrokerTimestamp(o) },
			unset:    false,
			accepted: map[string]any{"true": true, " FALSE ": false, "": false},
			refused:  []string{"yes-please"},
		},
		"rabbitmq.consumerTimeout": {
			resolve:  func(o map[string]string) (any, error) { return resolveConsumerTimeout(o) },
			unset:    time.Duration(0),
			accepted: map[string]any{"90s": 90 * time.Second},
			refused:  []string{"500us", "0s", "-1s", "garbage"},
		},
	} {
		t.Run(option, func(t *testing.T) {
			if got, err := tc.resolve(nil); err != nil || got != tc.unset {
				t.Errorf("unset = (%v, %v), want %v", got, err, tc.unset)
			}
			for value, want := range tc.accepted {
				if got, err := tc.resolve(map[string]string{option: value}); err != nil || got != want {
					t.Errorf("%q = (%v, %v), want %v", value, got, err, want)
				}
			}
			for _, value := range tc.refused {
				if _, err := tc.resolve(map[string]string{option: value}); err == nil || !strings.Contains(err.Error(), cmp.Or(tc.errText, option)) {
					t.Errorf("%q: error = %v, want one naming %q", value, err, cmp.Or(tc.errText, option))
				}
			}
		})
	}
}

func TestBrokerPrefetchMustCoverTheCoreWindow(t *testing.T) {
	cfg := driver.ConsumerConfig{Destinations: []string{"orders", "orders.retry"}, Prefetch: 10}
	if err := validateBrokerPrefetch(cfg, 4); err == nil || !strings.Contains(err.Error(), "core window 5") {
		t.Fatalf("validateBrokerPrefetch(4) = %v, want core window 5", err)
	}
	for _, prefetch := range []int{5, 6} {
		if err := validateBrokerPrefetch(cfg, prefetch); err != nil {
			t.Fatalf("validateBrokerPrefetch(%d) = %v", prefetch, err)
		}
	}
	cfg.PerDestination = map[string]int{"orders": 7, "orders.retry": 3}
	for configured, want := range map[int]int{0: 7, 64: 64} {
		if got := effectivePrefetch(cfg, "orders", 0, configured); got != want {
			t.Fatalf("effectivePrefetch(%d) = %d, want %d", configured, got, want)
		}
	}
}

func TestQueueKindCapabilities(t *testing.T) {
	quorum := capabilitiesForQueueKind(queueKindQuorum)
	if !quorum.NativeDeliveryCount || !quorum.NativeDLQ {
		t.Fatalf("quorum caps = %+v, want native delivery count and DLQ", quorum)
	}
	classic := capabilitiesForQueueKind(queueKindClassic)
	if classic.NativeDeliveryCount || classic.NativeDLQ {
		t.Fatalf("classic caps = %+v, want no native delivery count or DLQ", classic)
	}
}

func TestQuorumQueueKindReportsDurabilityUpgrade(t *testing.T) {
	if declared, _, _ := queueFlags(false, queueKindQuorum); !declared {
		t.Fatal("queueFlags(non-durable, quorum) is not durable")
	}
	var logged bytes.Buffer
	c := &conn{queueKind: queueKindQuorum, logger: slog.New(slog.NewTextHandler(&logged, nil))}
	c.reportDurabilityUpgrade("orders")
	c.reportDurabilityUpgrade("orders")
	c.reportDurabilityUpgrade("payments")
	lines := strings.Split(strings.TrimSpace(logged.String()), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], "orders") || !strings.Contains(lines[1], "payments") {
		t.Fatalf("durability upgrade log = %q, want one entry each for orders and payments", logged.String())
	}
}

// requireNoDial fails if Open reached ln. Connections are accepted in the order they arrived, so the
// first one is the test's own unless Open dialed before.
func requireNoDial(t *testing.T, ln net.Listener) {
	t.Helper()
	own, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer own.Close()
	_ = ln.(*net.TCPListener).SetDeadline(time.Now().Add(giveUp))
	first, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if first.RemoteAddr().String() != own.LocalAddr().String() {
		t.Error("Open dialed before refusing")
	}
}

// Bad configuration is the caller's mistake, so it is fatal even while the broker is unreachable.
// Reported after a failed dial it would look like an outage. Nor may credentials reach the network or
// the error text.
func TestOpenRefusesBadConfigurationBeforeDialing(t *testing.T) {
	const credentials = "redaction-user:redaction-secret@"
	vhost := map[string]string{"rabbitmq.vhost": "orders"}
	for _, tc := range []struct {
		name string
		cfg  func(addr string) driver.Config
		want []string
	}{
		{"no endpoints", func(string) driver.Config { return driver.Config{} }, []string{errMissingEndpoints.Error()}},
		{"endpoint without a host", func(string) driver.Config {
			return driver.Config{Endpoints: []string{"amqp:///orders"}}
		}, []string{"without a host is unsupported", "amqp://localhost/orders"}},
		{"plaintext to a remote host", func(addr string) driver.Config {
			_, port, _ := net.SplitHostPort(addr)
			return driver.Config{Endpoints: []string{"amqp://" + credentials + "0.0.0.0:" + port + "/"}}
		}, []string{"amqps://"}},
		{"another vhost than configured", func(addr string) driver.Config {
			return driver.Config{Endpoints: []string{"amqp://" + credentials + addr + "/billing"}, DriverOptions: vhost}
		}, []string{"orders", "billing"}},
		{"another vhost on a later endpoint", func(addr string) driver.Config {
			return driver.Config{Endpoints: []string{"amqp://" + addr + "/orders", "amqp://" + credentials + addr + "/billing"}, DriverOptions: vhost}
		}, []string{"orders", "billing"}},
		{"unsupported SASL mechanism", func(addr string) driver.Config {
			return driver.Config{Endpoints: []string{"amqp://" + addr + "/"}, SASL: &driver.SASLConfig{Mechanism: "scram-sha-256"}}
		}, []string{"PLAIN, AMQPLAIN, EXTERNAL"}},
		{"SASL username without a mechanism", func(addr string) driver.Config {
			return driver.Config{Endpoints: []string{"amqp://" + addr + "/"}, SASL: &driver.SASLConfig{Username: "redaction-user"}}
		}, []string{"mechanism"}},
		{"SASL password without a mechanism", func(addr string) driver.Config {
			return driver.Config{Endpoints: []string{"amqp://" + addr + "/"}, SASL: &driver.SASLConfig{Password: "redaction-secret"}}
		}, []string{"mechanism"}},
		{"SASL identity without a mechanism", func(addr string) driver.Config {
			return driver.Config{Endpoints: []string{"amqp://" + addr + "/"}, SASL: &driver.SASLConfig{Username: "redaction-user", Password: "redaction-secret"}}
		}, []string{"mechanism"}},
		{"unreadable CA file", func(addr string) driver.Config {
			return driver.Config{Endpoints: []string{"amqps://" + addr + "/"}, TLS: &driver.TLSConfig{Enabled: true, CAFile: "testdata/missing-ca.pem"}}
		}, []string{"missing-ca.pem"}},
		{"bad consumer timeout", func(addr string) driver.Config {
			return driver.Config{Endpoints: []string{"amqp://" + addr + "/"}, DriverOptions: map[string]string{consumerTimeoutOption: "soon"}}
		}, []string{consumerTimeoutOption}},
		{"bad management port", func(addr string) driver.Config {
			return driver.Config{Endpoints: []string{"amqp://" + addr + "/"}, DriverOptions: map[string]string{managementPortOption: "70000"}}
		}, []string{managementPortOption}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			cfg := tc.cfg(ln.Addr().String())
			cfg.ConnectTimeout = giveUp
			c, err := Driver{}.Open(t.Context(), cfg)
			requireNoDial(t, ln)
			refusal, ok := errors.AsType[*driver.Error](err)
			if c != nil || !ok || refusal.Driver != "rabbitmq" || refusal.Op != "open" || refusal.K != driver.KindFatal {
				t.Fatalf("Open() = %v, want a fatal rabbitmq/open error", err)
			}
			text := err.Error()
			for _, want := range tc.want {
				if !strings.Contains(text, want) {
					t.Errorf("Open() = %q, want it to name %q", text, want)
				}
				text = strings.ReplaceAll(text, want, "")
			}
			for _, secret := range []string{"redaction-user", "redaction-secret", "amqp://"} {
				if strings.Contains(text, secret) {
					t.Errorf("Open() disclosed %q", secret)
				}
			}
		})
	}
}

// The dial is the proof. 0.0.0.0 reaches this machine but does not count as loopback.
func TestOpenAllowsAmqpsEndpoint(t *testing.T) {
	for name, tlsConfig := range map[string]*driver.TLSConfig{"without TLS block": nil, "with TLS block": {Enabled: true}} {
		t.Run(name, func(t *testing.T) {
			dialed := make(chan struct{}, 1)
			addr, _ := listenPeer(t, func(sock net.Conn) {
				_ = sock.Close()
				select {
				case dialed <- struct{}{}:
				default:
				}
			})
			_, port, _ := net.SplitHostPort(addr)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			opened := async(func() error {
				_, err := Driver{}.Open(ctx, driver.Config{Endpoints: []string{"amqps://0.0.0.0:" + port + "/"}, TLS: tlsConfig})
				return err
			})
			select {
			case <-dialed:
			case err := <-opened:
				t.Fatalf("Open() = %v before dialing the amqps endpoint", err)
			}
			cancel()
			if err := await(t, opened, "Open"); err == nil {
				t.Error("Open() succeeded without a broker")
			}
		})
	}
}

func TestInsecureTLSEndpointGate(t *testing.T) {
	for _, tc := range []struct {
		name      string
		endpoints []string
		reject    bool
	}{
		{"empty", []string{}, true},
		{"remote", []string{"amqps://prod.example.com:5671"}, true},
		{"mixed", []string{"amqp://localhost:5672", "amqps://prod.example.com:5671"}, true},
		{"localhost substring", []string{"amqps://evil-localhost.attacker.com:5671"}, true},
		{"loopback IP substring", []string{"amqps://127.0.0.1.attacker.com:5671"}, true},
		{"loopback hostname", []string{"amqp://localhost:5672"}, false},
		{"loopback IPv4", []string{"amqp://127.0.0.1:5672"}, false},
		{"loopback IPv6", []string{"amqp://[::1]:5672"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := makeAMQPConfig(driver.Config{
				Endpoints: tc.endpoints,
				TLS:       &driver.TLSConfig{Enabled: true, InsecureSkipVerify: true},
			})
			if tc.reject && (err == nil || !strings.Contains(err.Error(), "insecure TLS is only allowed for a test endpoint")) {
				t.Fatalf("makeAMQPConfig() = %v, want insecure TLS rejection", err)
			}
			if !tc.reject && err != nil {
				t.Fatalf("makeAMQPConfig() = %v, want nil", err)
			}
		})
	}
}

func TestClassifyAMQPTransportLoss(t *testing.T) {
	for _, tc := range []struct {
		name        string
		err         error
		fallback    driver.Kind
		want        driver.Kind
		wantMissing bool
	}{
		{"client frame error", &amqp.Error{Code: 501, Reason: "connection reset by peer"}, driver.KindFatal, driver.KindTransient, false},
		{"client channel closed", amqp.ErrClosed, driver.KindFatal, driver.KindTransient, false},
		{"client channel closed not-found fallback", amqp.ErrClosed, driver.KindNotFound, driver.KindTransient, false},
		{"wrapped client channel closed", fmt.Errorf("publish: %w", amqp.ErrClosed), driver.KindFatal, driver.KindTransient, false},
		{"client syntax error", amqp.ErrSyntax, driver.KindFatal, driver.KindTransient, false},
		{"client command invalid", amqp.ErrCommandInvalid, driver.KindFatal, driver.KindTransient, false},
		{"server frame error", &amqp.Error{Code: 501, Reason: "frame could not be parsed", Server: true}, driver.KindTransient, driver.KindFatal, false},
		{"server channel error", &amqp.Error{Code: 504, Reason: "channel error", Server: true}, driver.KindTransient, driver.KindFatal, false},
		{"server connection forced", &amqp.Error{Code: 320, Reason: "CONNECTION_FORCED", Server: true}, driver.KindTransient, driver.KindTransient, false},
		{"destination missing", &amqp.Error{Code: 404, Reason: "NOT_FOUND"}, driver.KindTransient, driver.KindNotFound, true},
		{"client credentials refusal", amqp.ErrCredentials, driver.KindTransient, driver.KindPermission, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := classifyAMQP("consume", tc.fallback, tc.err)
			if kind, ok := driver.Classify(err); !ok || kind != tc.want {
				t.Fatalf("Classify(%v) = %v, %t, want %v", err, kind, ok, tc.want)
			}
			if got := errors.Is(err, driver.ErrDestinationMissing); got != tc.wantMissing {
				t.Fatalf("ErrDestinationMissing = %t, want %t", got, tc.wantMissing)
			}
		})
	}
}

// Every row carries the missing-exchange reason because closeBlame needs it. The others ignore it.
func TestAMQPErrorCodeClassifiers(t *testing.T) {
	const reason = "NOT_FOUND - no exchange 'events' in vhost '/'"
	for _, tc := range []struct {
		code            int
		wrapped         bool
		precondition    bool
		notFound        bool
		permission      bool
		missingExchange bool
	}{
		{403, false, false, false, true, false},
		{403, true, false, false, true, false},
		{404, false, false, true, false, true},
		{404, true, false, true, false, true},
		{406, false, true, false, false, false},
		{406, true, true, false, false, false},
		{500, false, false, false, false, false},
		{500, true, false, false, false, false},
	} {
		var err error = &amqp.Error{Code: tc.code, Reason: reason}
		if tc.wrapped {
			err = fmt.Errorf("publish: %w", err)
		}
		if isPreconditionFailed(err) != tc.precondition || isNotFound(err) != tc.notFound || isPermission(err) != tc.permission {
			t.Errorf("code=%d wrapped=%t mismatch", tc.code, tc.wrapped)
		}
		if _, got := closeBlame(err); got != tc.missingExchange {
			t.Errorf("code=%d wrapped=%t closeBlame=%t, want %t", tc.code, tc.wrapped, got, tc.missingExchange)
		}
	}
}

func TestClassifyPublishClose(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		limit  int
		want   driver.Kind
		reason string
	}{
		{"configured limit", &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - message size 16777217 is larger than configured max size 16777216"}, 16777216, driver.KindTooLarge, "message size 16777217 is larger than configured max size 16777216"},
		{"built-in limit", &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - message size 536870913 is larger than max size 536870912"}, 536870912, driver.KindTooLarge, ""},
		{"without limit", &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - message size 16777217 is larger than max size"}, 0, driver.KindTransient, ""},
		{"zero limit", &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - message size 16 is larger than configured max size 0"}, 0, driver.KindTransient, ""},
		{"negative limit", &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - message size 16 is larger than configured max size -5"}, 0, driver.KindTransient, ""},
		{"size text under another code", &amqp.Error{Code: 500, Server: true, Reason: "INTERNAL_ERROR - message size 16777217 is larger than configured max size 16777216"}, 0, driver.KindTransient, ""},
		{"other precondition", &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - invalid expiration 'tomorrow'"}, 0, driver.KindTransient, ""},
		{"not found", &amqp.Error{Code: 404, Server: true, Reason: "NOT_FOUND - no exchange 'orders' in vhost '/'"}, 0, driver.KindNotFound, "no exchange 'orders'"},
		{"access refused", &amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - access to exchange 'orders' in vhost '/' refused"}, 0, driver.KindPermission, "access to exchange 'orders'"},
		{"client closed", amqp.ErrClosed, 0, driver.KindTransient, ""},
		{"connection forced", &amqp.Error{Code: 320, Server: true, Reason: "CONNECTION_FORCED - broker forced connection closure with reason 'shutdown'"}, 0, driver.KindTransient, ""},
		{"frame error", &amqp.Error{Code: 501, Server: true, Reason: "FRAME_ERROR - type 2, all octets = <<>>: {frame_too_large,200027,131064}"}, 0, driver.KindTransient, "frame_too_large,200027,131064"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if limit, refused := sizeRefusalLimit(tc.err); limit != tc.limit || refused != (tc.limit != 0) {
				t.Errorf("sizeRefusalLimit() = (%d, %t), want limit %d", limit, refused, tc.limit)
			}
			err := classifyPublishClose(tc.err)
			if kind, ok := driver.Classify(err); !ok || kind != tc.want || !strings.Contains(err.Error(), tc.reason) ||
				errors.Is(err, driver.ErrDestinationMissing) != (tc.want == driver.KindNotFound) {
				t.Errorf("classifyPublishClose() = %v (kind=%v, ok=%t), want %v (%q)", err, kind, ok, tc.want, tc.reason)
			}
			if _, named := closeBlame(err); named && tc.want == driver.KindTransient {
				t.Error("closeBlame() blames a message for a transient close")
			}
		})
	}
}

// "neighbour unconfirmed" is the race a quorum queue produces: the close overtakes the confirmation
// of a good message in front of the refused one.
func TestCloseBlame(t *testing.T) {
	const limit = 1 << 10
	sizeClose := classifyPublishClose(&amqp.Error{Code: 406, Server: true, Reason: fmt.Sprintf("PRECONDITION_FAILED - message size %d is larger than configured max size %d", limit+1, limit)})
	missingClose := func(ex string) error {
		return classifyPublishClose(&amqp.Error{Code: 404, Server: true, Reason: "NOT_FOUND - no exchange '" + ex + "' in vhost '/'"})
	}
	refusedExClose := func(ex string) error {
		return classifyPublishClose(&amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - access to exchange '" + ex + "' in vhost '/' refused for user 'app'"})
	}
	refusedQClose := func(q string) error {
		return classifyPublishClose(&amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - access to queue '" + q + "' in vhost '/' refused for user 'app'"})
	}
	body := func(n int) outboundMessage {
		return outboundMessage{routingKey: "queue", publishing: amqp.Publishing{Body: make([]byte, n)}}
	}
	to := func(ex string) outboundMessage { return outboundMessage{exchange: ex} }
	toQ := func(q string) outboundMessage { return outboundMessage{routingKey: q} }
	for _, tc := range []struct {
		name  string
		close error
		msgs  []outboundMessage
		want  []bool
		named bool
	}{
		{"size: neighbour unconfirmed", sizeClose, []outboundMessage{body(limit / 2), body(limit + 1)}, []bool{false, true}, true},
		{"size: two oversized", sizeClose, []outboundMessage{body(limit + 1), body(limit / 2), body(limit + 1)}, []bool{true, false, true}, true},
		{"size: exact limit", sizeClose, []outboundMessage{body(limit)}, []bool{false}, true},
		{"missing exchange", missingClose("orders"), []outboundMessage{to("orders"), to("orders.v2"), to("order"), to("")}, []bool{true, false, false, false}, true},
		{"missing exchange with quotes", missingClose("it's 'quoted'"), []outboundMessage{to("it's 'quoted'"), to("it")}, []bool{true, false}, true},
		{"refused exchange", refusedExClose("orders"), []outboundMessage{to("orders"), to("orders.v2"), toQ("orders")}, []bool{true, false, false}, true},
		{"refused queue", refusedQClose("orders.q"), []outboundMessage{toQ("orders.q"), toQ("orders.q2"), to("orders.q")}, []bool{true, false, false}, true},
		{"unnamed 403", classifyPublishClose(&amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - denied"}), []outboundMessage{to("orders")}, nil, false},
		{"unnamed close", classifyPublishClose(&amqp.Error{Code: 320, Server: true, Reason: "CONNECTION_FORCED - broker forced connection closure"}), []outboundMessage{to("orders")}, nil, false},
		{"no reason", classify("publish", driver.KindTransient, amqp.ErrClosed), []outboundMessage{body(limit + 1)}, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blamed, named := closeBlame(tc.close)
			if named != tc.named {
				t.Fatalf("closeBlame() named = %t, want %t", named, tc.named)
			}
			for i, msg := range tc.msgs {
				if named && blamed(msg) != tc.want[i] {
					t.Fatalf("msg %d blamed = %t, want %t", i, !tc.want[i], tc.want[i])
				}
			}
		})
	}
}

func stubOpenRetryWait(t *testing.T, wait func(context.Context) error) {
	original := openRetryWait
	openRetryWait = wait
	t.Cleanup(func() { openRetryWait = original })
}

// One refused pass could be a dropped handshake, which the client reports with the same error, so
// Open must see the refusal on every pass of its budget. The count is a literal so that a changed
// budget fails here.
func TestOpenGivesUpOnlyAfterTheRefusalRepeats(t *testing.T) {
	for _, tc := range []struct {
		name, vhostReason string // without a reason, the peer refuses the credentials
		want              driver.Kind
	}{
		{"credentials refused", "", driver.KindPermission},
		{"missing vhost", "NOT_ALLOWED - vhost missing not found", driver.KindPermission},
		{"vhost access refused", "NOT_ALLOWED - access to vhost 'missing' refused for user 'guest'", driver.KindPermission},
		{"connection limit", "NOT_ALLOWED - access to vhost 'missing' refused for user 'guest': connection limit (0) is reached", driver.KindTransient},
	} {
		t.Run(tc.name, func(t *testing.T) {
			waits := 0
			stubOpenRetryWait(t, func(context.Context) error {
				// Twice the refusal budget, so a limit wrongly treated as a refusal ends Open before this.
				if waits++; waits > 40 {
					return context.DeadlineExceeded
				}
				return nil
			})
			endpoint, dials := refusingEndpoint(t, tc.vhostReason)
			_, err := Driver{}.Open(t.Context(), driver.Config{Endpoints: []string{endpoint}, ConnectTimeout: giveUp})
			if kind, _ := driver.Classify(err); kind != tc.want {
				t.Fatalf("Open() = %v (kind %v), want %v", err, kind, tc.want)
			}
			requireRefusal(t, err, tc.vhostReason)
			if timedOut := errors.Is(err, context.DeadlineExceeded); timedOut != (tc.want == driver.KindTransient) {
				t.Fatalf("Open() = %v, waited for its deadline: %t", err, timedOut)
			}
			if got := dials(); tc.want == driver.KindPermission && got != 20 {
				t.Fatalf("Open dialed %d time(s), want 20", got)
			}
			for _, secret := range []string{"guest:guest", "amqp://"} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("Open() disclosed its endpoint: %v", err)
				}
			}
		})
	}
}

func requireRefusal(t *testing.T, err error, vhostReason string) {
	t.Helper()
	if vhostReason == "" {
		if !errors.Is(err, amqp.ErrCredentials) {
			t.Fatalf("Open() = %v, want the credentials refusal", err)
		}
		return
	}
	if amqpErr, ok := errors.AsType[*amqp.Error](err); !ok || amqpErr.Code != amqp.NotAllowed || amqpErr.Reason != vhostReason {
		t.Fatalf("Open() = %v, want 530 %q", err, vhostReason)
	}
}

// The error must name both what ended Open and the refusal that no retry repairs.
func TestOpenJoinsAndPreservesRefusalOnTimeout(t *testing.T) {
	const denied = "NOT_ALLOWED - access to vhost 'missing' refused for user 'guest'"
	for _, tc := range []struct {
		name, vhostReason string
		unreachable       bool // a second endpoint that may still come back
		ended             error
		want              driver.Kind
	}{
		{"credentials refused", "", false, context.DeadlineExceeded, driver.KindPermission},
		{"vhost refused", denied, false, context.DeadlineExceeded, driver.KindPermission},
		{"another endpoint unreachable", "", true, context.DeadlineExceeded, driver.KindTransient},
		{"cancelled by the caller", "", false, context.Canceled, driver.KindTransient},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stubOpenRetryWait(t, func(context.Context) error { return tc.ended })
			endpoint, _ := refusingEndpoint(t, tc.vhostReason)
			endpoints := []string{endpoint}
			if tc.unreachable {
				endpoints = append(endpoints, unreachableLoopbackEndpoint(t))
			}
			_, err := Driver{}.Open(t.Context(), driver.Config{Endpoints: endpoints, ConnectTimeout: giveUp})
			if kind, _ := driver.Classify(err); kind != tc.want || !errors.Is(err, tc.ended) {
				t.Fatalf("Open() = %v (kind %v), want %v and %v", err, kind, tc.want, tc.ended)
			}
			requireRefusal(t, err, tc.vhostReason)
		})
	}
}

// A high AMQP port has no derived management port. That must not hide the dial
// result, or stop Open from trying the other endpoints.
func TestOpenDialsAnEndpointWithoutADerivedManagementPort(t *testing.T) {
	_, err := Driver{}.Open(t.Context(), driver.Config{
		Endpoints:      []string{"amqp://guest:guest@127.0.0.1:65535/"},
		ConnectTimeout: 100 * time.Millisecond,
	})
	assertTransient(t, err, context.DeadlineExceeded)
}

// amqp091 writes the dialed host into an empty ServerName. Open shares one TLS config across its
// endpoints, so a dial that changed it would check later endpoints against the first one's name.
func TestDialLeavesTheSharedTLSConfigUntouched(t *testing.T) {
	addr, _ := listenPeer(t, func(sock net.Conn) { _ = sock.Close() })
	shared := &tls.Config{MinVersion: tls.VersionTLS12}
	if _, err := dial(t.Context(), "amqps://"+addr+"/", amqp.Config{TLSClientConfig: shared}, giveUp); err == nil {
		t.Fatal("dial() error = nil, want failed handshake")
	}
	if shared.ServerName != "" {
		t.Fatalf("shared TLS ServerName = %q, want empty", shared.ServerName)
	}
}

func waitForDialGoroutines(t *testing.T) {
	t.Helper()
	waitUntil(t, "the dial goroutines to end", func() bool {
		buf := make([]byte, 1<<20)
		return !strings.Contains(string(buf[:runtime.Stack(buf, true)]), "rabbitmq.dial.func")
	})
}

// The peer accepts the connection and never answers. Leaving the dial must close its socket and leave
// no goroutine, also when the socket fails later, which the cleanup checks.
func TestSilentDialCancelAndTimeout(t *testing.T) {
	for _, scheme := range []string{"amqp", "amqps"} {
		for _, cancelled := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/cancelled=%t", scheme, cancelled), func(t *testing.T) {
				accepted := make(chan net.Conn, 1)
				addr, _ := listenPeer(t, func(sock net.Conn) { accepted <- sock })
				timeout := giveUp
				if !cancelled {
					timeout = 200 * time.Millisecond
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				dialed := async(func() error {
					_, err := dial(ctx, scheme+"://guest:guest@"+addr+"/", amqp.Config{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}}, timeout)
					return err
				})
				server := await(t, accepted, "the dial to reach the listener")
				t.Cleanup(func() { _ = server.Close(); waitForDialGoroutines(t) })
				want := context.DeadlineExceeded
				if cancelled {
					cancel()
					want = context.Canceled
				}
				if err := await(t, dialed, "dial"); !errors.Is(err, want) {
					t.Fatalf("dial() = %v, want %v", err, want)
				}
				// Read past the AMQP header or TLS ClientHello to see whether the client has closed.
				_ = server.SetReadDeadline(time.Now().Add(giveUp))
				_, err := io.Copy(io.Discard, server)
				if netErr, ok := errors.AsType[net.Error](err); ok && netErr.Timeout() {
					t.Fatal("the socket remained open after dial returned")
				}
				waitForDialGoroutines(t)
			})
		}
	}
}

type amqpFrame struct {
	channel uint16
	class   uint16
	method  uint16
	payload []byte
}

func readAMQPFrame(socket net.Conn) (amqpFrame, error) {
	var header [7]byte
	if _, err := io.ReadFull(socket, header[:]); err != nil {
		return amqpFrame{}, err
	}
	length := binary.BigEndian.Uint32(header[3:])
	if header[0] != 1 || length < 4 || length > 131072 {
		return amqpFrame{}, errors.New("unexpected AMQP method frame")
	}
	payload := make([]byte, int(length)+1)
	if _, err := io.ReadFull(socket, payload); err != nil {
		return amqpFrame{}, err
	}
	if payload[len(payload)-1] != 0xce {
		return amqpFrame{}, errors.New("invalid AMQP frame terminator")
	}
	return amqpFrame{
		channel: binary.BigEndian.Uint16(header[1:3]),
		class:   binary.BigEndian.Uint16(payload[:2]),
		method:  binary.BigEndian.Uint16(payload[2:4]),
		payload: payload[:length],
	}, nil
}

func writeAMQPMethod(socket net.Conn, channel, class, method uint16, body []byte) error {
	payload := binary.BigEndian.AppendUint16(nil, class)
	payload = binary.BigEndian.AppendUint16(payload, method)
	payload = append(payload, body...)
	if len(payload) > 131072 {
		return errors.New("AMQP reply exceeds negotiated frame size")
	}
	frame := binary.BigEndian.AppendUint16([]byte{1}, channel)
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(payload))) //nolint:gosec // bounded above
	frame = append(frame, payload...)
	_, err := socket.Write(append(frame, 0xce))
	return err
}

// readStartOk plays the broker's side until the client has sent its credentials.
func readStartOk(sock net.Conn) (amqpFrame, error) {
	if _, err := io.ReadFull(sock, make([]byte, 8)); err != nil {
		return amqpFrame{}, err
	}
	const mechanisms, locale = "PLAIN AMQPLAIN EXTERNAL", "en_US"
	start := []byte{0, 9, 0, 0, 0, 0} // version 0-9 and no server properties
	start = append(binary.BigEndian.AppendUint32(start, uint32(len(mechanisms))), mechanisms...)
	start = append(binary.BigEndian.AppendUint32(start, uint32(len(locale))), locale...)
	if err := writeAMQPMethod(sock, 0, 10, 10, start); err != nil {
		return amqpFrame{}, err
	}
	return readAMQPFrame(sock)
}

// readConnectionOpen plays the broker's side until the client has asked for its vhost.
func readConnectionOpen(sock net.Conn) error {
	if _, err := readStartOk(sock); err != nil {
		return err
	}
	// connection.tune: 64 channels, 128 KiB frames, no heartbeat.
	tune := binary.BigEndian.AppendUint32([]byte{0, 64}, 131072)
	if err := writeAMQPMethod(sock, 0, 10, 30, append(tune, 0, 0)); err != nil {
		return err
	}
	for range 2 { // tune-ok, then connection.open
		if _, err := readAMQPFrame(sock); err != nil {
			return err
		}
	}
	return nil
}

func listenPeer(t *testing.T, onAccept func(net.Conn)) (addr string, dials func() int) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	var accepted atomic.Int64
	go func() {
		for {
			sock, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			go onAccept(sock)
		}
	}()
	return ln.Addr().String(), func() int { return int(accepted.Load()) }
}

// unreachableLoopbackEndpoint returns a port that was just released, so a dial to it fails at once
// with a transient error.
func unreachableLoopbackEndpoint(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return "amqp://guest:guest@" + addr + "/"
}

// refusingEndpoint drops the socket after connection.start-ok, which the client reports as
// ErrCredentials. With a vhostReason it accepts the credentials and answers connection.open with the
// 530 connection.close RabbitMQ sends for a vhost it will not open.
func refusingEndpoint(t *testing.T, vhostReason string) (endpoint string, dials func() int) {
	t.Helper()
	addr, dials := listenPeer(t, func(sock net.Conn) {
		defer sock.Close()
		_ = sock.SetDeadline(time.Now().Add(giveUp))
		if vhostReason == "" {
			_, _ = readStartOk(sock)
			return
		}
		if readConnectionOpen(sock) != nil {
			return
		}
		// Reply code, reply text, then connection.open (10, 40) as the failed method.
		closing := binary.BigEndian.AppendUint16(nil, amqp.NotAllowed)
		closing = append(append(closing, byte(len(vhostReason))), vhostReason...) //nolint:gosec // short test literals
		_ = writeAMQPMethod(sock, 0, 10, 50, append(closing, 0, 10, 0, 40))
		_, _ = readAMQPFrame(sock)
	})
	return "amqp://guest:guest@" + addr + "/missing", dials
}

// assertOpenSASL reads connection.start-ok from the socket Open really dials, and stops there so
// that it does not have to imitate a broker any further.
func assertOpenSASL(t *testing.T, settings *driver.SASLConfig) {
	t.Helper()
	startOk := make(chan amqpFrame, 1)
	addr, _ := listenPeer(t, func(sock net.Conn) {
		defer sock.Close()
		_ = sock.SetDeadline(time.Now().Add(giveUp))
		if frame, err := readStartOk(sock); err == nil {
			select {
			case startOk <- frame:
			default:
			}
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	opened := async(func() error {
		_, err := Driver{}.Open(ctx, driver.Config{Endpoints: []string{"amqp://uri-user:uri-secret@" + addr + "/"}, SASL: settings, ConnectTimeout: giveUp})
		return err
	})
	payload := await(t, startOk, "connection.start-ok").payload
	cancel()
	if err := await(t, opened, "Open"); err == nil {
		t.Error("Open() succeeded without a broker")
	}
	// start-ok holds class and method, the client-properties table, the mechanism as a short string,
	// the response as a long string, and the locale.
	rest := payload[8+binary.BigEndian.Uint32(payload[4:8]):]
	mechanism, rest := string(rest[1:1+rest[0]]), rest[1+rest[0]:]
	response := string(rest[4 : 4+binary.BigEndian.Uint32(rest)])

	var responses []string
	switch strings.ToLower(settings.Mechanism) {
	case "plain":
		responses = []string{(&amqp.PlainAuth{Username: settings.Username, Password: settings.Password}).Response()}
	case "external":
		responses = []string{(&amqp.ExternalAuth{}).Response()}
	case "amqplain":
		// A field table, whose order varies because the client ranges over a map.
		field := func(key, value string) string {
			encoded := append(append([]byte{byte(len(key))}, key...), 'S')                              //nolint:gosec // short test literals
			return string(append(binary.BigEndian.AppendUint32(encoded, uint32(len(value))), value...)) //nolint:gosec // short test literals
		}
		login, password := field("LOGIN", settings.Username), field("PASSWORD", settings.Password)
		responses = []string{login + password, password + login}
	}
	if mechanism != strings.ToUpper(settings.Mechanism) || !slices.Contains(responses, response) {
		t.Error("Open's AMQP authentication does not match the configured SASL identity")
	}
}

func rabbitFaultInjector(raw driver.Conn) (conformance.FaultInjector, error) {
	conn, ok := raw.(*conn)
	if !ok {
		return nil, errors.New("RabbitMQ fault injector received a different connection")
	}
	return func(ctx context.Context, kind conformance.FaultKind) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		switch kind {
		case conformance.FaultPublishFailure:
			conn.publishFault.Store(int32(driver.KindTransient) + 1)
			return nil
		case conformance.FaultFatalPublish:
			conn.publishFault.Store(int32(driver.KindFatal) + 1)
			return nil
		case conformance.FaultCloseFailure:
			conn.closeFault.Store(true)
			return nil
		case conformance.FaultLaneChannelClose:
			return rabbitCloseLane(ctx, conn)
		case conformance.FaultConnectionDrop:
			return rabbitRequeueActive(ctx, conn, kind)
		case conformance.FaultDeliveryFailure:
			return rabbitRequeueActive(ctx, conn, kind)
		default:
			return fmt.Errorf("unsupported conformance fault %q", kind)
		}
	}, nil
}

// rabbitCloseLane makes the broker close one lane's channel of a consumer that has several, by acking
// a delivery tag that does not exist.
func rabbitCloseLane(ctx context.Context, conn *conn) error {
	var open []*lane
	conn.mu.RLock()
	for item := range conn.active {
		if len(item.lanes) < 2 {
			continue
		}
		for _, lane := range item.lanes {
			if !lane.channel.IsClosed() {
				open = append(open, lane)
			}
		}
	}
	conn.mu.RUnlock()
	if len(open) == 0 {
		return errors.New("lane channel close has no live consumer lane")
	}
	victim := slices.MinFunc(open, func(a, b *lane) int {
		return cmp.Or(cmp.Compare(a.destination, b.destination), cmp.Compare(a.tag, b.tag))
	})
	if err := victim.channel.Ack(0, false); err != nil && !errors.Is(err, amqp.ErrClosed) {
		return fmt.Errorf("close lane %q: %w", victim.destination, err)
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for !victim.channel.IsClosed() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	return nil
}

func rabbitRequeueActive(ctx context.Context, conn *conn, kind conformance.FaultKind) error {
	conn.mu.RLock()
	consumers := make([]*consumer, 0, len(conn.active))
	for item := range conn.active {
		consumers = append(consumers, item)
	}
	conn.mu.RUnlock()

	for _, item := range consumers {
		item.mu.Lock()
		settlers := make([]*settler, 0, len(item.settlers))
		for settler := range item.settlers {
			settlers = append(settlers, settler)
		}
		item.mu.Unlock()
		for _, settler := range settlers {
			if err := settler.Nack(ctx, driver.NackOptions{Requeue: true}); err != nil && !errors.Is(err, driver.ErrAlreadySettled) {
				return err
			}
		}
		item.sendError(classify("consumer", driver.KindTransient, fmt.Errorf("injected %s fault", kind)))
	}
	return nil
}
