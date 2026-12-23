package rabbitmq

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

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

// connectionStartFrame is the frame the client waits for before it sends its credentials.
func connectionStartFrame() []byte {
	const mechanisms, locale = "PLAIN AMQPLAIN EXTERNAL", "en_US"
	payload := []byte{0, 10, 0, 10, 0, 9, 0, 0, 0, 0}
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(mechanisms)))
	payload = append(payload, mechanisms...)
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(locale)))
	payload = append(payload, locale...)
	frame := binary.BigEndian.AppendUint32([]byte{1, 0, 0}, uint32(len(payload))) //nolint:gosec // fixed short frame
	return append(append(frame, payload...), 0xce)
}

// dialGoroutines counts goroutines still running a closure of dial.
func dialGoroutines() int {
	buf := make([]byte, 1<<20)
	return strings.Count(string(buf[:runtime.Stack(buf, true)]), "rabbitmq.dial.func")
}

func waitForDialGoroutines(t *testing.T) {
	t.Helper()
	wait := clock.NewReal().Timer(2 * time.Second)
	defer wait.Stop()
	poll := clock.NewReal().Ticker(5 * time.Millisecond)
	defer poll.Stop()
	for dialGoroutines() > 0 {
		select {
		case <-wait.C:
			t.Fatalf("%d dial goroutine(s) still running", dialGoroutines())
		case <-poll.C:
		}
	}
}

func listenPeer(t *testing.T, onAccept func(net.Conn)) (string, func() int) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var dials atomic.Int64
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			sock, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			dials.Add(1)
			go onAccept(sock)
		}
	}()
	return ln.Addr().String(), func() int { return int(dials.Load()) }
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

// refuseAfterStartOk drops the socket after connection.start-ok. amqp091 reports that as
// ErrCredentials, the same error rejected credentials produce.
func refuseAfterStartOk(sock net.Conn) {
	defer sock.Close()
	_ = sock.SetDeadline(clock.NewReal().Now().Add(time.Second))
	if _, err := io.ReadFull(sock, make([]byte, 8)); err != nil {
		return
	}
	if _, err := sock.Write(connectionStartFrame()); err != nil {
		return
	}
	_, _ = readAMQPFrame(sock)
}

func credentialRefusingEndpoint(t *testing.T) (string, func() int) {
	t.Helper()
	addr, dials := listenPeer(t, refuseAfterStartOk)
	return "amqp://guest:guest@" + addr + "/", dials
}

// vhostRefusingEndpoint accepts the credentials and answers connection.open with the
// connection.close RabbitMQ sends for a vhost it will not open: a 530 with reason.
func vhostRefusingEndpoint(t *testing.T, reason string) (string, func() int) {
	t.Helper()
	addr, dials := listenPeer(t, func(sock net.Conn) {
		defer sock.Close()
		_ = sock.SetDeadline(clock.NewReal().Now().Add(time.Second))
		if _, err := io.ReadFull(sock, make([]byte, 8)); err != nil {
			return
		}
		if _, err := sock.Write(connectionStartFrame()); err != nil {
			return
		}
		if _, err := readAMQPFrame(sock); err != nil {
			return
		}
		// connection.tune: channel-max 0, frame-max 131072, heartbeat 0.
		tune := binary.BigEndian.AppendUint32([]byte{0, 0}, 131072)
		if writeAMQPMethod(sock, 0, 10, 30, append(tune, 0, 0)) != nil {
			return
		}
		// tune-ok, then connection.open.
		for range 2 {
			if _, err := readAMQPFrame(sock); err != nil {
				return
			}
		}
		// connection.close: reply code, reply text, then connection.open (10, 40) as the failed method.
		closing := binary.BigEndian.AppendUint16(nil, amqp.NotAllowed)
		closing = append(append(closing, byte(len(reason))), reason...) //nolint:gosec // short test literals
		_ = writeAMQPMethod(sock, 0, 10, 50, append(closing, 0, 10, 0, 40))
		_, _ = readAMQPFrame(sock)
	})
	return "amqp://guest:guest@" + addr + "/missing", dials
}

func startSilentDial(t *testing.T, scheme string, timeout time.Duration) (net.Conn, context.CancelFunc, <-chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan net.Conn, 1)
	go func() {
		if sock, err := ln.Accept(); err == nil {
			accepted <- sock
		}
		close(accepted)
	}()
	ctx, cancel := context.WithCancel(context.Background())
	dialed := make(chan error, 1)
	go func() {
		defer close(dialed)
		conn, dialErr := dial(ctx, scheme+"://guest:guest@"+ln.Addr().String()+"/",
			amqp.Config{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}}, timeout)
		if conn != nil {
			_ = conn.CloseDeadline(clock.NewReal().Now().Add(time.Second))
		}
		dialed <- dialErr
	}()
	var server net.Conn
	t.Cleanup(func() {
		_ = ln.Close()
		cancel()
		if server != nil {
			_ = server.Close()
		}
		for conn := range accepted {
			_ = conn.Close()
		}
		wait := clock.NewReal().Timer(2 * time.Second)
		defer wait.Stop()
		select {
		case <-dialed:
		case <-wait.C:
			t.Error("dial did not exit during test cleanup")
		}
		waitForDialGoroutines(t)
	})
	wait := clock.NewReal().Timer(2 * time.Second)
	defer wait.Stop()
	select {
	case server = <-accepted:
		if server == nil {
			t.Fatal("listener closed before accepting the dial")
		}
	case <-wait.C:
		t.Fatal("the dial never reached the silent listener")
	}
	return server, cancel, dialed
}

func assertSilentDialClosed(t *testing.T, server net.Conn) {
	t.Helper()
	_ = server.SetReadDeadline(clock.NewReal().Now().Add(500 * time.Millisecond))
	// Read past the AMQP header or TLS ClientHello to see whether the peer has closed.
	_, err := io.Copy(io.Discard, server)
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatal("silent peer socket remained open after dial returned")
	}
	waitForDialGoroutines(t)
}

func TestCanceledDialThatFailsLaterLeavesNoGoroutine(t *testing.T) {
	server, cancel, dialed := startSilentDial(t, "amqp", 5*time.Second)
	cancel()
	if err := <-dialed; err == nil {
		t.Fatal("dial() error = nil, want cancellation")
	}
	// The dial has already returned; now its socket fails as well.
	_ = server.Close()
	waitForDialGoroutines(t)
}

func TestOpenRefusesUnreadableTLSMaterialAsFatal(t *testing.T) {
	cfg := driver.Config{
		Endpoints:      []string{"amqps://127.0.0.1:1/"},
		ConnectTimeout: 2 * time.Second,
		TLS:            &driver.TLSConfig{Enabled: true, CAFile: t.TempDir() + "/missing-ca.pem"},
	}
	_, err := Driver{}.Open(context.Background(), cfg)
	if kind, ok := driver.Classify(err); !ok || kind != driver.KindFatal {
		t.Fatalf("Open() error = %v (kind %v, ok %v), want fatal", err, kind, ok)
	}
}

// amqp091 writes the dialed host into an empty ServerName. Open shares one TLS config across its
// endpoints, so a dial that changed it would check later endpoints against the first one's name.
func TestDialLeavesTheSharedTLSConfigUntouched(t *testing.T) {
	addr, _ := listenPeer(t, func(sock net.Conn) { _ = sock.Close() })
	shared := &tls.Config{MinVersion: tls.VersionTLS12}
	if _, err := dial(context.Background(), "amqps://"+addr+"/", amqp.Config{TLSClientConfig: shared}, time.Second); err == nil {
		t.Fatal("dial() error = nil, want failed handshake")
	}
	if shared.ServerName != "" {
		t.Fatalf("shared TLS ServerName = %q, want empty", shared.ServerName)
	}
}

func TestSilentDialCancelAndTimeout(t *testing.T) {
	for _, scheme := range []string{"amqp", "amqps"} {
		t.Run("cancel/"+scheme, func(t *testing.T) {
			server, cancel, dialed := startSilentDial(t, scheme, 5*time.Second)
			cancel()
			wait := clock.NewReal().Timer(time.Second)
			defer wait.Stop()
			select {
			case err := <-dialed:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("dial() = %v, want context.Canceled", err)
				}
			case <-wait.C:
				t.Fatal("dial did not return after cancel")
			}
			assertSilentDialClosed(t, server)
		})
		t.Run("timeout/"+scheme, func(t *testing.T) {
			server, _, dialed := startSilentDial(t, scheme, 200*time.Millisecond)
			wait := clock.NewReal().Timer(time.Second)
			defer wait.Stop()
			select {
			case err := <-dialed:
				if err == nil {
					t.Fatal("dial() = nil, want timeout")
				}
			case <-wait.C:
				t.Fatal("dial did not return within 1s for 200ms timeout")
			}
			assertSilentDialClosed(t, server)
		})
	}
}

// One refused pass could be a dropped handshake, which the client reports with the same error, so
// Open must see the refusal on every pass of its budget. The count is a literal so that a changed
// budget fails here.
func TestOpenGivesUpOnlyAfterTheRefusalRepeats(t *testing.T) {
	retryWait := openRetryWait
	openRetryWait = func(context.Context) error { return nil }
	t.Cleanup(func() { openRetryWait = retryWait })
	endpoint, dials := credentialRefusingEndpoint(t)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	_, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{endpoint}})
	if kind, ok := driver.Classify(err); !ok || kind != driver.KindPermission || !errors.Is(err, amqp.ErrCredentials) {
		t.Fatalf("Open() = %v (kind %v, ok %t), want permission ErrCredentials", err, kind, ok)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("Open() waited for deadline instead of giving up on refusal")
	}
	if got := dials(); got != 20 {
		t.Fatalf("Open dialed %d time(s), want 20", got)
	}
	for _, secret := range []string{"guest:guest", "amqp://"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("Open() refusal disclosed endpoint: %v", err)
		}
	}
}

func TestOpenClassifiesAVhostRefusal(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		want         driver.Kind
	}{
		{"missing vhost", "NOT_ALLOWED - vhost missing not found", driver.KindPermission},
		{"access refused", "NOT_ALLOWED - access to vhost 'missing' refused for user 'guest'", driver.KindPermission},
		{"connection limit", "NOT_ALLOWED - access to vhost 'missing' refused for user 'guest': connection limit (0) is reached", driver.KindTransient},
	} {
		t.Run(tc.name, func(t *testing.T) {
			retryWait := openRetryWait
			waits := 0
			openRetryWait = func(ctx context.Context) error {
				waits++
				// Twice the refusal budget runs back to back, so a limit wrongly treated as a refusal
				// would end Open there. After that, wait out the timeout instead of redialing in a loop.
				if waits <= 40 {
					return nil
				}
				<-ctx.Done()
				return ctx.Err()
			}
			t.Cleanup(func() { openRetryWait = retryWait })
			endpoint, dials := vhostRefusingEndpoint(t, tc.reason)
			_, err := (Driver{}).Open(context.Background(), driver.Config{
				Endpoints: []string{endpoint}, ConnectTimeout: 500 * time.Millisecond,
			})
			if kind, _ := driver.Classify(err); kind != tc.want {
				t.Fatalf("Open() = %v (kind %v), want %v", err, kind, tc.want)
			}
			amqpErr, ok := errors.AsType[*amqp.Error](err)
			if !ok || amqpErr.Code != amqp.NotAllowed || amqpErr.Reason != tc.reason {
				t.Fatalf("Open() = %v, want 530 %q", err, tc.reason)
			}
			if tc.want == driver.KindTransient {
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("Open() = %v, want deadline exceeded", err)
				}
				return
			}
			if errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("Open() waited for connect timeout instead of giving up")
			}
			if got := dials(); got != 20 {
				t.Fatalf("Open dialed %d time(s), want 20", got)
			}
		})
	}
}

// The error must name both the timeout that ended Open and the refusal that no retry repairs.
func TestOpenJoinsAndPreservesRefusalOnTimeout(t *testing.T) {
	t.Run("mixed endpoints stay transient", func(t *testing.T) {
		retryWait := openRetryWait
		openRetryWait = func(context.Context) error { return context.DeadlineExceeded }
		t.Cleanup(func() { openRetryWait = retryWait })
		refusing, _ := credentialRefusingEndpoint(t)
		_, err := (Driver{}).Open(context.Background(), driver.Config{
			Endpoints: []string{refusing, unreachableLoopbackEndpoint(t)}, ConnectTimeout: 300 * time.Millisecond,
		})
		if kind, _ := driver.Classify(err); kind != driver.KindTransient || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, amqp.ErrCredentials) {
			t.Fatalf("Open() = %v (kind %v), want transient timeout+credentials", err, kind)
		}
	})
	t.Run("uniform refusal stays permission", func(t *testing.T) {
		retryWait := openRetryWait
		openRetryWait = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		t.Cleanup(func() { openRetryWait = retryWait })
		refusing, _ := credentialRefusingEndpoint(t)
		_, err := (Driver{}).Open(context.Background(), driver.Config{
			Endpoints: []string{refusing}, ConnectTimeout: 150 * time.Millisecond,
		})
		if kind, _ := driver.Classify(err); kind != driver.KindPermission || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, amqp.ErrCredentials) {
			t.Fatalf("Open() = %v (kind %v), want permission timeout+credentials", err, kind)
		}
	})
}

// Bad options are the caller's mistake, so they are fatal even while the broker
// is unreachable; reported after a failed dial they look like an outage.
func TestOpenRefusesInvalidOptionsBeforeDialing(t *testing.T) {
	for option, value := range map[string]string{
		consumerTimeoutOption: "soon",
		managementPortOption:  "70000",
	} {
		t.Run(option, func(t *testing.T) {
			_, err := Driver{}.Open(context.Background(), driver.Config{
				Endpoints:      []string{"amqp://guest:guest@127.0.0.1:1/"},
				ConnectTimeout: 100 * time.Millisecond,
				DriverOptions:  map[string]string{option: value},
			})
			if kind, _ := driver.Classify(err); kind != driver.KindFatal || !strings.Contains(err.Error(), option) {
				t.Fatalf("Open error = %v, want a fatal error naming %s", err, option)
			}
		})
	}
}

// A high AMQP port has no derived management port. That must not hide the dial
// result, or stop Open from trying the other endpoints.
func TestOpenDialsAnEndpointWithoutADerivedManagementPort(t *testing.T) {
	_, err := Driver{}.Open(context.Background(), driver.Config{
		Endpoints:      []string{"amqp://guest:guest@127.0.0.1:65535/"},
		ConnectTimeout: 100 * time.Millisecond,
	})
	if kind, ok := driver.Classify(err); !ok || kind != driver.KindTransient {
		t.Fatalf("Open error = %v, want the transient dial failure", err)
	}
}
