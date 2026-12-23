package rabbitmq

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/util"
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

func TestConfiguredQueueKind(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options map[string]string
		want    queueKind
		ok      bool
	}{
		{"default", nil, queueKindQuorum, true},
		{"quorum", map[string]string{"rabbitmq.queueType": "quorum"}, queueKindQuorum, true},
		{"classic", map[string]string{"rabbitmq.queueType": "classic"}, queueKindClassic, true},
		{"case and spaces", map[string]string{"rabbitmq.queueType": " CLASSIC "}, queueKindClassic, true},
		{"unsupported", map[string]string{"rabbitmq.queueType": "stream"}, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := configuredQueueKind(tc.options)
			if tc.ok {
				if err != nil || got != tc.want {
					t.Fatalf("configuredQueueKind() = %q, %v, want %q", got, err, tc.want)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "quorum, classic") {
				t.Fatalf("configuredQueueKind() error = %v, want supported queue list", err)
			}
		})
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

func TestOpenConfigurationValidation(t *testing.T) {
	t.Run("rejects SCRAM", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{defaultEndpoint}, SASL: &driver.SASLConfig{Mechanism: "scram-sha-256"}})
		if kind, ok := driver.Classify(err); err == nil || !strings.Contains(err.Error(), "PLAIN, AMQPLAIN, EXTERNAL") || !ok || kind != driver.KindFatal {
			t.Fatalf("Open(SCRAM) = %v (kind=%v, ok=%t), want fatal mechanism list", err, kind, ok)
		}
	})
	t.Run("rejects empty endpoints", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, err := (Driver{}).Open(ctx, driver.Config{})
		if kind, ok := driver.Classify(err); !errors.Is(err, errMissingEndpoints) || !ok || kind != driver.KindFatal {
			t.Fatalf("Open(empty) = %v (kind=%v, ok=%t), want fatal errMissingEndpoints", err, kind, ok)
		}
	})
	t.Run("rejects hostless endpoint", func(t *testing.T) {
		err := validateEndpoint("amqp:///orders")
		if err == nil || !strings.Contains(err.Error(), "without a host is unsupported") || !strings.Contains(err.Error(), "amqp://localhost/orders") {
			t.Fatalf("validateEndpoint() = %v", err)
		}
	})
	t.Run("connect timeout does not clamp", func(t *testing.T) {
		for _, tc := range []struct{ in, want time.Duration }{
			{0, defaultConnectTimeout},
			{-time.Second, defaultConnectTimeout},
			{5 * time.Second, 5 * time.Second},
			{45 * time.Second, 45 * time.Second},
			{2 * time.Minute, 2 * time.Minute},
		} {
			if got := resolveConnectTimeout(tc.in); got != tc.want {
				t.Errorf("resolveConnectTimeout(%s) = %s, want %s", tc.in, got, tc.want)
			}
		}
	})
}

func TestOpenRefusesPlaintextRemoteBeforeDialing(t *testing.T) {
	ln, accepted := listenerForOpenAttempt(t)
	endpoint := fmt.Sprintf("amqp://0.0.0.0:%d/", ln.Addr().(*net.TCPAddr).Port)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{endpoint}, ConnectTimeout: time.Second})
	if err == nil || receivedOpenAttempt(accepted) || !strings.Contains(err.Error(), "amqps://") {
		t.Fatalf("Open(plaintext remote) = %v, want refusal before dialing", err)
	}
}

func TestOpenAllowsAmqpsEndpoint(t *testing.T) {
	for _, tc := range []struct {
		name string
		tls  *driver.TLSConfig
	}{
		{"without TLS block", nil},
		{"with TLS block", &driver.TLSConfig{Enabled: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ln, accepted := listenerForOpenAttempt(t)
			endpoint := fmt.Sprintf("amqps://0.0.0.0:%d/", ln.Addr().(*net.TCPAddr).Port)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			opened := make(chan struct{})
			go func() {
				defer close(opened)
				_, _ = (Driver{}).Open(ctx, driver.Config{Endpoints: []string{endpoint}, TLS: tc.tls})
			}()
			select {
			case <-accepted:
			case <-opened:
				if !receivedOpenAttempt(accepted) {
					t.Fatal("Open() refused the amqps endpoint before dialing")
				}
			}
			// The dial is the proof. Stop the handshake retries.
			cancel()
			<-opened
		})
	}
}

func listenerForOpenAttempt(t *testing.T) (net.Listener, <-chan struct{}) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	accepted := make(chan struct{}, 1)
	go func() {
		sock, err := ln.Accept()
		if err != nil {
			return
		}
		accepted <- struct{}{}
		_ = sock.Close()
	}()
	return ln, accepted
}

func receivedOpenAttempt(accepted <-chan struct{}) bool {
	select {
	case <-accepted:
		return true
	case <-time.After(100 * time.Millisecond):
		return false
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

func TestSizeRefusalLimit(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		wantLimit int
		want      bool
	}{
		{"configured limit", &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - message size 16777217 is larger than configured max size 16777216"}, 16777216, true},
		{"built-in limit", &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - message size 536870913 is larger than max size 536870912"}, 536870912, true},
		{"other precondition", &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - invalid expiration 'tomorrow'"}, 0, false},
		{"without limit", &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - message size 16777217 is larger than max size"}, 0, false},
		{"zero limit", &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - message size 16 is larger than configured max size 0"}, 0, false},
		{"negative limit", &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - message size 16 is larger than configured max size -5"}, 0, false},
		{"wrong code", &amqp.Error{Code: 500, Server: true, Reason: "INTERNAL_ERROR - message size 16777217 is larger than configured max size 16777216"}, 0, false},
		{"client closed", amqp.ErrClosed, 0, false},
		{"connection forced", &amqp.Error{Code: 320, Server: true, Reason: "CONNECTION_FORCED - broker forced connection closure with reason 'shutdown'"}, 0, false},
		{"frame error", &amqp.Error{Code: 501, Server: true, Reason: "FRAME_ERROR - type 2, all octets = <<>>: {frame_too_large,200027,131064}"}, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limit, refused := sizeRefusalLimit(tc.err)
			if refused != tc.want || limit != tc.wantLimit {
				t.Fatalf("sizeRefusalLimit() = (%d, %t), want (%d, %t)", limit, refused, tc.wantLimit, tc.want)
			}
			if !tc.want {
				classified := classifyPublishClose(tc.err)
				if kind, ok := driver.Classify(classified); !ok || kind != driver.KindTransient {
					t.Fatalf("classifyPublishClose() = %v (kind=%v, ok=%t), want transient", classified, kind, ok)
				}
				if _, named := closeBlame(classified); named {
					t.Fatalf("closeBlame() named = true, want false")
				}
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

func TestOpenTimeoutErrorPreservesPermissionRefusal(t *testing.T) {
	vhostDenied := &amqp.Error{Code: amqp.NotAllowed, Server: true, Reason: "NOT_ALLOWED - access to vhost 'missing' refused for user 'guest'"}
	vhostLimit := &amqp.Error{Code: amqp.NotAllowed, Server: true, Reason: "NOT_ALLOWED - access to vhost 'missing' refused for user 'guest': connection limit (0) is reached"}
	for _, tc := range []struct {
		name              string
		ctxErr, ref, last error
		passes            int
		want              driver.Kind
	}{
		{"403 refusal", context.DeadlineExceeded, amqp.ErrCredentials, amqp.ErrCredentials, 1, driver.KindPermission},
		{"530 vhost refusal", context.DeadlineExceeded, vhostDenied, vhostDenied, 3, driver.KindPermission},
		{"530 connection limit", context.DeadlineExceeded, vhostLimit, vhostLimit, 3, driver.KindTransient},
		{"mixed pass", context.DeadlineExceeded, amqp.ErrCredentials, errors.New("connection refused"), 0, driver.KindTransient},
		{"caller cancel", context.Canceled, amqp.ErrCredentials, amqp.ErrCredentials, 2, driver.KindTransient},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := openTimeoutError(tc.ctxErr, tc.ref, tc.last, tc.passes)
			if kind, ok := driver.Classify(err); !ok || kind != tc.want || !errors.Is(err, tc.ctxErr) || (tc.ref != nil && !errors.Is(err, tc.ref)) {
				t.Fatalf("openTimeoutError() = %v (kind=%v, ok=%t), want %v", err, kind, ok, tc.want)
			}
		})
	}
}

func TestClassifyPublishClose(t *testing.T) {
	for _, tc := range []struct {
		name       string
		err        error
		want       driver.Kind
		wantReason string
	}{
		{"size refusal", &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - message size 16777217 is larger than configured max size 16777216"}, driver.KindTooLarge, "message size 16777217 is larger than configured max size 16777216"},
		{"other precondition", &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - invalid expiration 'tomorrow'"}, driver.KindTransient, ""},
		{"not found", &amqp.Error{Code: 404, Server: true, Reason: "NOT_FOUND - no exchange 'orders' in vhost '/'"}, driver.KindNotFound, "no exchange 'orders'"},
		{"access refused", &amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - access to exchange 'orders' in vhost '/' refused"}, driver.KindPermission, "access to exchange 'orders'"},
		{"client closed", amqp.ErrClosed, driver.KindTransient, ""},
		{"connection forced", &amqp.Error{Code: 320, Server: true, Reason: "CONNECTION_FORCED - broker forced connection closure with reason 'shutdown'"}, driver.KindTransient, ""},
		{"frame error", &amqp.Error{Code: 501, Server: true, Reason: "FRAME_ERROR - type 2, all octets = <<>>: {frame_too_large,200027,131064}"}, driver.KindTransient, "frame_too_large,200027,131064"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := classifyPublishClose(tc.err)
			if kind, ok := driver.Classify(err); !ok || kind != tc.want || (tc.wantReason != "" && !strings.Contains(err.Error(), tc.wantReason)) {
				t.Fatalf("classifyPublishClose() = %v (kind=%v, ok=%t), want %v (%q)", err, kind, ok, tc.want, tc.wantReason)
			}
			if tc.want == driver.KindNotFound && !errors.Is(err, driver.ErrDestinationMissing) {
				t.Fatalf("classifyPublishClose(404) = %v, want ErrDestinationMissing", err)
			}
		})
	}
}

func TestOpenRejectsMismatchedVhostAndSASLWithoutMechanism(t *testing.T) {
	assertFatal := func(t *testing.T, c driver.Conn, err error, accepted <-chan struct{}) {
		t.Helper()
		var classified *driver.Error
		if c != nil || !errors.As(err, &classified) || classified.Driver != "rabbitmq" || classified.Op != "open" || classified.K != driver.KindFatal {
			t.Fatalf("Open() did not return fatal rabbitmq/open error: %v", err)
		}
		if receivedOpenAttempt(accepted) {
			t.Error("Open dialed before refusing")
		}
		for _, secret := range []string{"redaction-user", "redaction-secret", "amqp://"} {
			if strings.Contains(err.Error(), secret) {
				t.Error("Open refusal disclosed credentials")
			}
		}
	}
	for _, later := range []bool{false, true} {
		t.Run(fmt.Sprintf("vhost/later=%t", later), func(t *testing.T) {
			ln, accepted := listenerForOpenAttempt(t)
			endpoints := []string{"amqp://redaction-user:redaction-secret@" + ln.Addr().String() + "/billing"}
			if later {
				endpoints = append([]string{"amqp://" + ln.Addr().String() + "/orders"}, endpoints...)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			c, err := (Driver{}).Open(ctx, driver.Config{
				Endpoints: endpoints, ConnectTimeout: 200 * time.Millisecond,
				DriverOptions: map[string]string{"rabbitmq.vhost": "orders"},
			})
			assertFatal(t, c, err, accepted)
			if !strings.Contains(err.Error(), "orders") || !strings.Contains(err.Error(), "billing") {
				t.Errorf("vhost refusal missing names: %v", err)
			}
		})
	}
	for _, settings := range []driver.SASLConfig{
		{Username: "redaction-user"},
		{Password: "redaction-secret"},
		{Username: "redaction-user", Password: "redaction-secret"},
	} {
		ln, accepted := listenerForOpenAttempt(t)
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		c, err := (Driver{}).Open(ctx, driver.Config{
			Endpoints: []string{"amqp://" + ln.Addr().String() + "/"},
			SASL:      &settings, ConnectTimeout: 200 * time.Millisecond,
		})
		cancel()
		assertFatal(t, c, err, accepted)
		if !strings.Contains(err.Error(), "mechanism") {
			t.Error("credential refusal does not ask for a mechanism")
		}
	}
}

// assertOpenSASL reads connection.start-ok from the socket Open really dials, and stops there so
// that it does not have to imitate a broker any further.
func assertOpenSASL(t *testing.T, settings *driver.SASLConfig) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	dl, _ := ctx.Deadline()
	_ = ln.(*net.TCPListener).SetDeadline(dl)
	result := make(chan error, 1)
	go func() {
		_, openErr := (Driver{}).Open(ctx, driver.Config{
			Endpoints: []string{"amqp://uri-user:uri-secret@" + ln.Addr().String() + "/"},
			SASL:      settings, ConnectTimeout: time.Second,
		})
		result <- openErr
	}()
	sock, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer sock.Close()
	_ = sock.SetDeadline(dl)
	if _, err := io.ReadFull(sock, make([]byte, 8)); err != nil {
		t.Fatal(err)
	}
	if _, err := sock.Write(connectionStartFrame()); err != nil {
		t.Fatal(err)
	}
	frame, err := readAMQPFrame(sock)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	<-result
	// start-ok holds class and method, the client-properties table, the mechanism as a short string,
	// the response as a long string, and the locale.
	offset := 8 + int(binary.BigEndian.Uint32(frame.payload[4:8]))
	mechLen := int(frame.payload[offset])
	mechanism := string(frame.payload[offset+1 : offset+1+mechLen])
	offset += 1 + mechLen
	respLen := int(binary.BigEndian.Uint32(frame.payload[offset : offset+4]))
	response := string(frame.payload[offset+4 : offset+4+respLen])
	var expected amqp.Authentication
	switch strings.ToLower(settings.Mechanism) {
	case "plain":
		expected = &amqp.PlainAuth{Username: settings.Username, Password: settings.Password}
	case "amqplain":
		// AMQPLAIN is a field table, and map iteration makes its byte order vary.
		fields := bytes.NewReader([]byte(response))
		id := make(map[string]string, 2)
		for fields.Len() > 0 {
			klen, err := fields.ReadByte()
			if err != nil {
				t.Fatal("invalid AMQPLAIN key")
			}
			key := make([]byte, klen)
			if _, err := io.ReadFull(fields, key); err != nil {
				t.Fatal("invalid AMQPLAIN key")
			}
			if ft, err := fields.ReadByte(); err != nil || ft != 'S' {
				t.Fatal("AMQPLAIN credential is not a long string")
			}
			var vlen uint32
			if err := binary.Read(fields, binary.BigEndian, &vlen); err != nil || int64(vlen) > int64(fields.Len()) {
				t.Fatal("invalid AMQPLAIN value length")
			}
			val := make([]byte, vlen)
			if _, err := io.ReadFull(fields, val); err != nil {
				t.Fatal("invalid AMQPLAIN value")
			}
			id[string(key)] = string(val)
		}
		if mechanism != "AMQPLAIN" || len(id) != 2 || id["LOGIN"] != settings.Username || id["PASSWORD"] != settings.Password {
			t.Error("Open AMQPLAIN authentication does not match configured identity")
		}
		return
	case "external":
		expected = &amqp.ExternalAuth{}
	}
	if mechanism != expected.Mechanism() || response != expected.Response() {
		t.Error("Open AMQP authentication does not match configured SASL identity")
	}
}

func TestBrokerPrefetch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options map[string]string
		want    int
		ok      bool
	}{
		{"unset", nil, 0, true},
		{"positive", map[string]string{brokerPrefetchOption: "64"}, 64, true},
		{"maximum", map[string]string{brokerPrefetchOption: "65535"}, 65535, true},
		{"non-integer", map[string]string{brokerPrefetchOption: "many"}, 0, false},
		{"zero", map[string]string{brokerPrefetchOption: "0"}, 0, false},
		{"negative", map[string]string{brokerPrefetchOption: "-1"}, 0, false},
		{"above maximum", map[string]string{brokerPrefetchOption: "65536"}, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveBrokerPrefetch(tc.options)
			if tc.ok && (err != nil || got != tc.want) {
				t.Fatalf("resolveBrokerPrefetch() = (%d, %v), want (%d, nil)", got, err, tc.want)
			}
			if !tc.ok && (err == nil || !strings.Contains(err.Error(), brokerPrefetchOption)) {
				t.Fatalf("resolveBrokerPrefetch() error = %v, want key name", err)
			}
		})
	}
	validateCfg := driver.ConsumerConfig{
		Destinations: []string{"orders", "orders.retry"},
		Prefetch:     10,
	}
	if err := validateBrokerPrefetch(validateCfg, 4); err == nil || !strings.Contains(err.Error(), "core window 5") {
		t.Fatalf("validateBrokerPrefetch(4) = %v, want core window 5", err)
	}
	if err := validateBrokerPrefetch(validateCfg, 5); err != nil {
		t.Fatalf("validateBrokerPrefetch(5) = %v", err)
	}
	if err := validateBrokerPrefetch(validateCfg, 6); err != nil {
		t.Fatalf("validateBrokerPrefetch(6) = %v", err)
	}
	cfg := driver.ConsumerConfig{
		Destinations:   []string{"orders", "orders.retry"},
		Prefetch:       10,
		PerDestination: map[string]int{"orders": 7, "orders.retry": 3},
	}
	if got := effectivePrefetch(cfg, "orders", 0, 0); got != 7 {
		t.Fatalf("effectivePrefetch(unset) = %d, want 7", got)
	}
	if got := effectivePrefetch(cfg, "orders", 0, 64); got != 64 {
		t.Fatalf("effectivePrefetch(set) = %d, want 64", got)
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
	for _, serverName := range []string{"broker.alias.example", ""} {
		cfg, err := util.BuildTLSConfig(&driver.TLSConfig{ServerName: serverName}, "rabbitmq")
		if err != nil || cfg.ServerName != serverName {
			t.Fatalf("BuildTLSConfig(%q) = (%v, %v)", serverName, cfg, err)
		}
	}
}
