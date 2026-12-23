package rabbitmq

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

// newManagementClient builds the management client that a connection to endpoint would use.
func newManagementClient(endpoint string, cfg driver.Config) (*managementClient, error) {
	resolved, err := resolveEndpoint(endpoint, cfg)
	if err != nil {
		return nil, err
	}
	return managementClientForEndpoint(resolved, cfg)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func jsonResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Status:     http.StatusText(status),
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func TestManagementQueueHeadEnqueuedAt(t *testing.T) {
	want := time.Unix(1_724_123_456, 0)
	got, src := managementQueue{HeadMessageTimestamp: want.Unix()}.headEnqueuedAt()
	if !got.Equal(want) || src != driver.EnqueueSourceProducer {
		t.Fatalf("headEnqueuedAt() = (%s, %q), want (%s, producer)", got, src, want)
	}
	got, src = (managementQueue{}).headEnqueuedAt()
	if !got.IsZero() || src != driver.EnqueueSourceUnknown {
		t.Fatalf("empty headEnqueuedAt() = (%s, %q), want (zero, unknown)", got, src)
	}
}

func TestManagementTransportToleratesAReplacedDefaultTransport(t *testing.T) {
	original := http.DefaultTransport
	http.DefaultTransport = roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, http.ErrNotSupported })
	t.Cleanup(func() { http.DefaultTransport = original })
	tlsCfg := &tls.Config{ServerName: "broker.internal", MinVersion: tls.VersionTLS12}
	tr := managementTransport(tlsCfg)
	if tr.TLSClientConfig != tlsCfg || tr.Proxy == nil {
		t.Fatalf("managementTransport() = (tls=%v, proxyNil=%t)", tr.TLSClientConfig, tr.Proxy == nil)
	}
}

func TestManagementClientListsAndDeletesExchanges(t *testing.T) {
	const username, password, exchange = "management-user", "management-password", "orders/fanout"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if u, p, ok := r.BasicAuth(); !ok || u != username || p != password {
			t.Errorf("BasicAuth() = (%q, %q, %t)", u, p, ok)
		}
		switch {
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/exchanges/%2F":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]managementExchange{{Name: exchange}})
		case r.Method == http.MethodDelete && r.URL.EscapedPath() == "/api/exchanges/%2F/orders%2Ffanout":
			if got := r.URL.Query().Get("if-unused"); got != "true" {
				t.Errorf("if-unused = %q, want true", got)
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	c := &managementClient{baseURL: server.URL, username: username, password: password, vhost: "/", client: *server.Client()}
	exchanges, err := c.listExchanges(t.Context())
	if err != nil || len(exchanges) != 1 || exchanges[0].Name != exchange {
		t.Fatalf("listExchanges() = (%+v, %v)", exchanges, err)
	}
	if deleted, err := c.deleteExchange(t.Context(), exchange); err != nil || !deleted {
		t.Fatalf("deleteExchange() = (%t, %v)", deleted, err)
	}
}

func TestManagementClientDeleteExchangeTreatsNotFoundAsAbsent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			t.Errorf("method = %s, want DELETE", r.Method)
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	c := &managementClient{baseURL: server.URL, vhost: "/", client: *server.Client()}
	if deleted, err := c.deleteExchange(t.Context(), "missing"); err != nil || deleted {
		t.Fatalf("deleteExchange(missing) = (%t, %v), want (false, nil)", deleted, err)
	}
}

func TestManagementClientHasExplicitTimeout(t *testing.T) {
	for _, tc := range []struct {
		name                             string
		connectTimeout, wantDial, wantCe time.Duration
	}{
		{"short connect", 7 * time.Second, 7 * time.Second, defaultManagementTimeout},
		{"long connect", 45 * time.Second, 45 * time.Second, 45 * time.Second},
		{"zero connect", 0, defaultConnectTimeout, defaultManagementTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := newManagementClient(defaultEndpoint, driver.Config{ConnectTimeout: tc.connectTimeout})
			if err != nil {
				t.Fatal(err)
			}
			tr, ok := c.client.Transport.(*http.Transport)
			if !ok || c.client.Timeout != 0 || tr.TLSHandshakeTimeout != tc.wantDial || tr.DialContext == nil || c.requestTimeout != tc.wantCe {
				t.Fatalf("client timeout/transport mismatch: timeout=%s reqTimeout=%s tr=%#v", c.client.Timeout, c.requestTimeout, c.client.Transport)
			}
		})
	}
}

func TestManagementDoRespectsCallerDeadlineAndFallbackCeiling(t *testing.T) {
	t.Run("caller deadline preserved", func(t *testing.T) {
		want := time.Now().Add(2 * time.Minute)
		var got time.Time
		var has bool
		m := &managementClient{
			baseURL: "http://localhost:15672", requestTimeout: 50 * time.Millisecond,
			client: http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				got, has = req.Context().Deadline()
				return jsonResponse(http.StatusOK, "ok"), nil
			})},
		}
		ctx, cancel := context.WithDeadline(t.Context(), want)
		defer cancel()
		resp, err := m.do(ctx, http.MethodGet, m.queuesPath())
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if !has || !got.Equal(want) {
			t.Fatalf("deadline = (%v, %t), want (%v, true)", got, has, want)
		}
	})
	t.Run("fallback ceiling cancels on body close", func(t *testing.T) {
		var reqCtx context.Context
		m := &managementClient{
			baseURL: "http://localhost:15672", requestTimeout: 5 * time.Second,
			client: http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				reqCtx = req.Context()
				return jsonResponse(http.StatusOK, "ok"), nil
			})},
		}
		resp, err := m.do(context.Background(), http.MethodGet, m.queuesPath())
		if err != nil {
			t.Fatal(err)
		}
		if _, has := reqCtx.Deadline(); !has || reqCtx.Err() != nil {
			t.Fatalf("request context before close: hasDeadline=%t err=%v", has, reqCtx.Err())
		}
		_ = resp.Body.Close()
		if !errors.Is(reqCtx.Err(), context.Canceled) {
			t.Fatalf("request context after close = %v, want context.Canceled", reqCtx.Err())
		}
	})
}

func TestManagementClientPort(t *testing.T) {
	for _, tc := range []struct{ name, endpoint, port, want string }{
		{"derived standard", "amqp://localhost:5672/", "", "http://localhost:15672"},
		{"derived alternate", "amqp://localhost:25672/", "", "http://localhost:35672"},
		{"derived out of range", "amqp://localhost:55536/", "", ""},
		{"configured", "amqp://localhost:5673/", "18080", "http://localhost:18080"},
		{"configured amqps", "amqps://broker.example:5671/", "18080", "https://broker.example:18080"},
		{"configured invalid", "amqp://localhost:5672/", "not-a-port", ""},
		{"configured zero", "amqp://localhost:5672/", "0", ""},
		{"configured out of range", "amqp://localhost:5672/", "65536", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := driver.Config{}
			if tc.port != "" {
				cfg.DriverOptions = map[string]string{managementPortOption: tc.port}
			}
			c, err := newManagementClient(tc.endpoint, cfg)
			if tc.want == "" {
				if err == nil || c != nil {
					t.Fatalf("newManagementClient(%q) = (%v, %v), want error", tc.endpoint, c, err)
				}
				return
			}
			if err != nil || c.baseURL != tc.want {
				t.Fatalf("newManagementClient(%q) = (%v, %v), want %q", tc.endpoint, c, err, tc.want)
			}
		})
	}
}

// The expected vhosts are written out, so an upgrade that changes how the AMQP library parses an
// endpoint fails here and names the spelling that moved. The management client must always address
// the vhost the AMQP connection itself uses.
func TestManagementClientVhostDerivationAndValidation(t *testing.T) {
	cases := []struct {
		name, endpoint, want, wantErr string
		options                       map[string]string
	}{
		{"trailing slash", "amqp://localhost:5672/", "/", "", nil},
		{"named vhost", "amqp://localhost:5672/orders", "orders", "", nil},
		{"encoded leading slash", "amqp://localhost:5672/%2Forders", "/orders", "", nil},
		{"empty path", "amqp://localhost:5672", "/", "", nil},
		{"encoded inner slash", "amqps://localhost:5671/orders%2Fsub", "orders/sub", "", nil},
		{"configured mismatch", "amqp://localhost:5672/orders", "", `"configured-vhost" does not match endpoint vhost "orders"`, map[string]string{"rabbitmq.vhost": "configured-vhost"}},
		{"configured match", "amqp://localhost:5672/orders", "orders", "", map[string]string{"rabbitmq.vhost": "orders"}},
		{"authority-less", "amqp:///orders", "", "without a host is unsupported", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := newManagementClient(tc.endpoint, driver.Config{DriverOptions: tc.options})
			if tc.wantErr != "" {
				if err == nil || c != nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("newManagementClient(%q) = (%v, %v), want %q", tc.endpoint, c, err, tc.wantErr)
				}
				return
			}
			if err != nil || c.vhost != tc.want {
				t.Fatalf("newManagementClient(%q) = (%v, %v), want vhost %q", tc.endpoint, c, err, tc.want)
			}
			parsed, err := amqp.ParseURI(tc.endpoint)
			if err != nil || c.vhost != parsed.Vhost {
				t.Fatalf("management vhost %q != AMQP vhost %q (err=%v)", c.vhost, parsed.Vhost, err)
			}
		})
	}
	for _, bad := range []struct{ name, endpoint string }{
		{"invalid syntax", "://invalid"},
		// net/url accepts this one and the AMQP parser does not.
		{"whitespace rejected by AMQP parser", "amqp://fake-user:fake-pass@localhost:5672/order s"},
		{"missing host", "amqp://fake-user:fake-pass@"},
		{"opaque", "amqp:fake-user:fake-pass@"},
		{"parse failure", "amqp://fake-user:fake-pass@%zz"},
	} {
		t.Run(bad.name, func(t *testing.T) {
			c, err := newManagementClient(bad.endpoint, driver.Config{})
			if err == nil || c != nil || !strings.Contains(err.Error(), "invalid management endpoint") {
				t.Fatalf("newManagementClient(%q) = (%v, %v)", bad.endpoint, c, err)
			}
			if strings.Contains(err.Error(), "fake-user") || strings.Contains(err.Error(), "fake-pass") {
				t.Fatalf("error disclosed credentials: %v", err)
			}
		})
	}
	for _, tc := range []struct {
		endpoint string
		cfg      driver.Config
		reject   bool
	}{
		{"amqp://broker.example:5672/", driver.Config{}, true},
		{"amqp://broker.example:5672/", driver.Config{TLS: &driver.TLSConfig{Enabled: true}}, true},
		{"amqp://fake-user:fake-pass@evil-localhost.example.com:5672/", driver.Config{}, true},
		{"amqp://fake-user:fake-pass@127.0.0.1.example.com:5672/", driver.Config{}, true},
		{"amqp://localhost:5672/", driver.Config{}, false},
		{"amqp://127.0.0.1:5672/", driver.Config{}, false},
	} {
		c, err := newManagementClient(tc.endpoint, tc.cfg)
		if tc.reject {
			if err == nil || c != nil || !strings.Contains(err.Error(), "plaintext") || !strings.Contains(err.Error(), "amqps://") || strings.Contains(err.Error(), "fake-user") {
				t.Fatalf("newManagementClient(%q) = (%v, %v), want plaintext refusal", tc.endpoint, c, err)
			}
		} else if err != nil || c == nil {
			t.Fatalf("newManagementClient(%q) = (%v, %v), want success", tc.endpoint, c, err)
		}
	}
	t.Run("endpoint validity independent of configured vhost", func(t *testing.T) {
		for _, tc := range []struct {
			endpoint string
			accepted bool
		}{
			{"amqp://localhost:5672/orders", true},
			{"amqp://localhost:5672/order s", false},
			{"amqp:///orders", false},
		} {
			for _, configured := range []bool{false, true} {
				var opts map[string]string
				if configured {
					opts = map[string]string{"rabbitmq.vhost": "orders"}
				}
				_, err := newManagementClient(tc.endpoint, driver.Config{DriverOptions: opts})
				if (err == nil) != tc.accepted {
					t.Fatalf("newManagementClient(%q, configured=%t) err=%v, want accepted=%t", tc.endpoint, configured, err, tc.accepted)
				}
			}
		}
	})
}

func TestManagementClientTLSAndCredentials(t *testing.T) {
	c, err := newManagementClient("amqps://url-user:url-pass@broker.example:5671/from-url", driver.Config{
		ConnectTimeout: 7 * time.Second,
		DriverOptions:  map[string]string{"rabbitmq.vhost": "from-url"},
		TLS:            &driver.TLSConfig{Enabled: true, InsecureSkipVerify: true, ServerName: "broker.alias.example"},
		SASL:           &driver.SASLConfig{Mechanism: "plain", Username: "configured-user", Password: "configured-pass"},
	})
	if err != nil {
		t.Fatal(err)
	}
	tr, ok := c.client.Transport.(*http.Transport)
	if c.baseURL != "https://broker.example:15671" || c.vhost != "from-url" || c.username != "configured-user" || c.password != "configured-pass" || !ok || tr.TLSClientConfig == nil || !tr.TLSClientConfig.InsecureSkipVerify || tr.TLSClientConfig.ServerName != "broker.alias.example" {
		t.Fatalf("unexpected management client config: %+v", c)
	}
}

// An unreachable management API is a likely reason for a first deployment to fail, and this message
// is all the operator gets. The endpoint is built from a URL with credentials, which must not leak.
func TestManagementUnavailableNamesPurposeEndpointAndAction(t *testing.T) {
	cause := errors.New("management endpoint is unreachable")
	for _, cfg := range []driver.Config{{}, {DriverOptions: map[string]string{managementPortOption: "18080"}}} {
		c, err := newManagementClient("amqp://fake-user:fake-pass@localhost:5672/", cfg)
		if err != nil {
			t.Fatal(err)
		}
		adm := &admin{conn: &conn{management: c}}
		for _, purpose := range []string{"binding verification", `argument drift verification for destination "orders"`, `argument drift verification for parking destination "orders.park"`} {
			failure := adm.managementUnavailable(purpose, cause)
			msg := failure.Error()
			for _, want := range []string{purpose, c.baseURL, "RabbitMQ management plugin", managementPortOption} {
				if !strings.Contains(msg, want) {
					t.Fatalf("message %q missing %q", msg, want)
				}
			}
			if !errors.Is(failure, cause) || strings.Contains(msg, "fake-user") || strings.Contains(msg, "fake-pass") {
				t.Fatalf("bad managementUnavailable error: %v", failure)
			}
		}
	}
}

type managementResponseBody struct {
	io.Reader
	read   int
	closed bool
}

func (b *managementResponseBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	b.read += n
	return n, err
}

func (b *managementResponseBody) Close() error { b.closed = true; return nil }

func requireManagementStatus(t *testing.T, err error, status int, method, resource string) {
	t.Helper()
	var httpErr *managementHTTPError
	if !errors.As(err, &httpErr) || httpErr.statusCode != status || httpErr.method != method || httpErr.resource != resource {
		t.Fatalf("HTTP error = %v, want %d %s %s", err, status, method, resource)
	}
}

func TestManagementHTTPErrorPreservesStatus(t *testing.T) {
	for _, call := range []struct {
		resource, method string
		fn               func(*managementClient) error
	}{
		{"queues", http.MethodGet, func(m *managementClient) error { _, err := m.listQueues(t.Context()); return err }},
		{"exchanges", http.MethodGet, func(m *managementClient) error { _, err := m.listExchanges(t.Context()); return err }},
		{"bindings", http.MethodGet, func(m *managementClient) error { _, err := m.listBindings(t.Context()); return err }},
		{`queue "orders/slash"`, http.MethodGet, func(m *managementClient) error { _, err := m.getQueue(t.Context(), "orders/slash"); return err }},
		{`exchange "orders/slash"`, http.MethodDelete, func(m *managementClient) error { _, err := m.deleteExchange(t.Context(), "orders/slash"); return err }},
	} {
		for _, status := range []int{401, 403, 503} {
			for _, bodyText := range []string{" denied\n", " " + strings.Repeat("x", 5000)} {
				body := &managementResponseBody{Reader: strings.NewReader(bodyText)}
				m := &managementClient{baseURL: "http://localhost", vhost: "/", client: http.Client{
					Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
						return &http.Response{StatusCode: status, Status: fmt.Sprintf("%d %s", status, http.StatusText(status)), Body: body, Header: make(http.Header)}, nil
					}),
				}}
				err := call.fn(m)
				if !body.closed || body.read > 4096 {
					t.Fatalf("body closed=%t read=%d", body.closed, body.read)
				}
				want := fmt.Sprintf("management API %s %s: %d %s: %s", call.method, call.resource, status, http.StatusText(status), strings.TrimSpace(bodyText[:min(len(bodyText), 4096)]))
				if err == nil || err.Error() != want {
					t.Fatalf("error = %v, want %q", err, want)
				}
				requireManagementStatus(t, classify("prune", driver.KindTransient, (&admin{conn: &conn{management: m}}).managementUnavailable("inspection", err)), status, call.method, call.resource)
			}
		}
	}
	body := &managementResponseBody{Reader: strings.NewReader("missing")}
	m := &managementClient{baseURL: "http://localhost", client: http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusNotFound, Status: "404 Not Found", Body: body, Header: make(http.Header)}, nil
	})}}
	_, err := m.getQueue(t.Context(), "missing")
	if !body.closed {
		t.Fatal("getQueue 404 body was not closed")
	}
	requireManagementStatus(t, err, http.StatusNotFound, http.MethodGet, `queue "missing"`)
}

func TestPruneManagementAuthorizationErrors(t *testing.T) {
	for _, stage := range []string{"queues", "exchanges", "bindings", "delete"} {
		for _, status := range []int{401, 403, 503} {
			t.Run(fmt.Sprintf("%s/%d", stage, status), func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					resource := strings.Split(r.URL.Path, "/")[2]
					if (stage == resource && r.Method == http.MethodGet) || (stage == "delete" && r.Method == http.MethodDelete) {
						w.WriteHeader(status)
						_, _ = io.WriteString(w, "denied\n")
						return
					}
					if resource == "exchanges" {
						_, _ = io.WriteString(w, `[{"name":"orders-exchange"}]`)
					} else {
						_, _ = io.WriteString(w, `[]`)
					}
				}))
				defer server.Close()
				adm := &admin{conn: &conn{amqp: &amqp.Connection{}, management: &managementClient{baseURL: server.URL, vhost: "/", client: *server.Client()}}}
				_, err := adm.Prune(t.Context(), []string{"orders-exchange"})
				want := driver.KindPermission
				if status == 503 {
					want = driver.KindTransient
				}
				var portErr *driver.Error
				if kind, ok := driver.Classify(err); !ok || kind != want || !errors.As(err, &portErr) || portErr.Driver != "rabbitmq" || portErr.Op != "prune" {
					t.Fatalf("Prune = %v, want %v rabbitmq/prune", err, want)
				}
				resource, method := stage, http.MethodGet
				if stage == "delete" {
					resource, method = `exchange "orders-exchange"`, http.MethodDelete
				}
				requireManagementStatus(t, err, status, method, resource)
			})
		}
	}
}

func TestTopologyManagementAuthorizationErrors(t *testing.T) {
	for _, policy := range []driver.TopologyPolicy{driver.TopologyDeclare, driver.TopologyVerify} {
		for _, status := range []int{401, 403, 503} {
			t.Run(fmt.Sprintf("%v/%d", policy, status), func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(status)
					_, _ = io.WriteString(w, "denied\n")
				}))
				defer server.Close()
				adm := &admin{conn: &conn{management: &managementClient{baseURL: server.URL, vhost: "/", client: *server.Client()}, deferred: make(map[string]time.Duration)}}
				_, err := adm.ensureTopology(context.Background(), driver.TopologySpec{Policy: policy, Bindings: []driver.BindingSpec{{Source: "source", Destination: "destination"}}})
				want := driver.KindPermission
				if status == 503 {
					want = driver.KindTransient
				}
				if kind, ok := driver.Classify(err); !ok || kind != want {
					t.Fatalf("topology = %v, want %v", err, want)
				}
				requireManagementStatus(t, err, status, http.MethodGet, "bindings")
			})
		}
	}
}

func TestManagementClientUsesDefaultURIIdentity(t *testing.T) {
	for _, settings := range []*driver.SASLConfig{nil, {}} {
		assertManagementLogin(t, "amqp://localhost:5672/", settings, "guest", "guest")
	}
}

func TestManagementClientUsesURIIdentityWithoutPassword(t *testing.T) {
	assertManagementLogin(t, "amqp://orders-user@localhost:5672/", nil, "orders-user", "guest")
}

func TestManagementClientUsesSelectedSASLIdentity(t *testing.T) {
	for _, tc := range []struct {
		name               string
		settings           driver.SASLConfig
		username, password string
	}{
		{"PLAIN", driver.SASLConfig{Mechanism: "PLAIN", Username: "sasl-user", Password: "sasl-secret"}, "sasl-user", "sasl-secret"},
		{"AMQPLAIN", driver.SASLConfig{Mechanism: "AMQPLAIN", Username: "sasl-user", Password: "sasl-secret"}, "sasl-user", "sasl-secret"},
		{"EXTERNAL", driver.SASLConfig{Mechanism: "EXTERNAL", Username: "ignored-user", Password: "ignored-secret"}, "uri-user", "uri-secret"},
		{"empty PLAIN identity", driver.SASLConfig{Mechanism: "plain"}, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertManagementLogin(t, "amqp://uri-user:uri-secret@localhost:5672/", &tc.settings, tc.username, tc.password)
			assertOpenSASL(t, &tc.settings)
		})
	}
}

func assertManagementLogin(t *testing.T, endpoint string, settings *driver.SASLConfig, username, password string) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if u, p, ok := r.BasicAuth(); !ok || u != username || p != password {
			t.Error("management BasicAuth mismatch")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "[]")
	}))
	defer server.Close()
	port := server.URL[strings.LastIndex(server.URL, ":")+1:]
	c, err := newManagementClient(endpoint, driver.Config{SASL: settings, DriverOptions: map[string]string{managementPortOption: port}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.listQueues(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestScanOrphansKeepsAParkingQueueInsideItsScope(t *testing.T) {
	for _, tc := range []struct {
		name  string
		scope []string
		want  []driver.OrphanedDestination
	}{
		{"parent out of scope", []string{"orders.old.park"}, []driver.OrphanedDestination{{Name: "orders.old.park", Messages: 3}}},
		{"parent in scope", []string{"orders.old"}, []driver.OrphanedDestination{{Name: "orders.old", Messages: 5}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.EscapedPath() != "/api/queues/%2F" {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode([]managementQueue{
					{Name: "orders.old", Messages: 2, MessagesReady: 2},
					{Name: "orders.old.park", Messages: 3, MessagesReady: 3},
				})
			}))
			defer server.Close()
			adm := &admin{conn: &conn{management: &managementClient{baseURL: server.URL, vhost: "/", client: *server.Client()}}}
			var diff driver.TopologyDiff
			adm.scanOrphans(t.Context(), driver.TopologySpec{Scope: tc.scope}, &diff)
			if diff.OrphanScanError != "" || len(diff.Orphaned) != len(tc.want) || diff.Orphaned[0] != tc.want[0] {
				t.Fatalf("diff = %+v, want %+v", diff, tc.want)
			}
		})
	}
}

func TestEnsureTopologyDefersRecordingUntilSuccess(t *testing.T) {
	spec := driver.TopologySpec{Policy: driver.TopologyDeclare, Destinations: []driver.DestinationSpec{{Name: "orders", Durable: true, Delay: 30 * time.Second}}}
	t.Run("verify unchanged", func(t *testing.T) {
		c := &conn{
			queueKind: queueKindQuorum, deferred: map[string]time.Duration{"orders": 5 * time.Second},
			management: &managementClient{baseURL: "http://localhost:15672", vhost: "/", client: http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return jsonResponse(http.StatusOK, `{"name":"orders","arguments":{"x-queue-type":"quorum"}}`), nil
			})}},
		}
		adm := &admin{conn: c, queueExistsHook: func(context.Context, string, bool, amqp.Table) (bool, error) { return true, nil }}
		verify := spec
		verify.Policy = driver.TopologyVerify
		if _, err := adm.ensureTopology(t.Context(), verify); err != nil || c.deferred["orders"] != 5*time.Second {
			t.Fatalf("verify err=%v deferred=%s", err, c.deferred["orders"])
		}
	})
	t.Run("declare failure unchanged", func(t *testing.T) {
		c := &conn{queueKind: queueKindQuorum, deferred: map[string]time.Duration{"orders": 5 * time.Second}}
		adm := &admin{
			conn:            c,
			queueExistsHook: func(context.Context, string, bool, amqp.Table) (bool, error) { return false, nil },
			declareQueueHook: func(context.Context, string, bool, amqp.Table) error {
				return classify("ensure_topology", driver.KindTransient, errors.New("declare failed"))
			},
		}
		if _, err := adm.ensureTopology(t.Context(), spec); err == nil || c.deferred["orders"] != 5*time.Second {
			t.Fatalf("declare failure err=%v deferred=%s", err, c.deferred["orders"])
		}
	})
	t.Run("bind failure unchanged", func(t *testing.T) {
		c := &conn{
			queueKind: queueKindQuorum, deferred: map[string]time.Duration{"orders": 5 * time.Second},
			management: &managementClient{baseURL: "http://localhost:15672", vhost: "/", client: http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return jsonResponse(http.StatusOK, `[]`), nil
			})}},
		}
		adm := &admin{
			conn:               c,
			exchangeExistsHook: func(context.Context, driver.ExchangeSpec) (bool, error) { return true, nil },
			queueExistsHook:    func(context.Context, string, bool, amqp.Table) (bool, error) { return true, nil },
			bindQueueHook: func(context.Context, driver.BindingSpec) error {
				return classify("ensure_topology", driver.KindTransient, errors.New("bind failed"))
			},
		}
		withBind := spec
		withBind.Exchanges = []driver.ExchangeSpec{{Name: "orders.ex", Kind: "fanout", Durable: true}}
		withBind.Bindings = []driver.BindingSpec{{Source: "orders.ex", Destination: "orders"}}
		if _, err := adm.ensureTopology(t.Context(), withBind); err == nil || c.deferred["orders"] != 5*time.Second {
			t.Fatalf("bind failure err=%v deferred=%s", err, c.deferred["orders"])
		}
	})
	t.Run("declare success updates", func(t *testing.T) {
		c := &conn{queueKind: queueKindQuorum, deferred: map[string]time.Duration{"orders": 5 * time.Second}}
		adm := &admin{conn: c, queueExistsHook: func(context.Context, string, bool, amqp.Table) (bool, error) { return true, nil }}
		if _, err := adm.ensureTopology(t.Context(), spec); err != nil || c.deferred["orders"] != 30*time.Second {
			t.Fatalf("declare success err=%v deferred=%s", err, c.deferred["orders"])
		}
	})
}

func TestVerifyTopologyDeduplicatesExchangesAndDestinations(t *testing.T) {
	mgmtCalls, exchangeCalls, queueCalls := make(map[string]int), make(map[string]int), make(map[string]int)
	c := &conn{
		queueKind: queueKindQuorum, deferred: make(map[string]time.Duration),
		management: &managementClient{baseURL: "http://localhost:15672", vhost: "/", client: http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			mgmtCalls[req.URL.EscapedPath()]++
			if strings.HasPrefix(req.URL.EscapedPath(), "/api/bindings/") {
				return jsonResponse(http.StatusOK, `[{"source":"orders.ex","destination":"orders","destination_type":"queue","routing_key":""}]`), nil
			}
			return jsonResponse(http.StatusOK, `{"name":"orders","arguments":{"x-queue-type":"classic"}}`), nil
		})}},
	}
	adm := &admin{
		conn: c,
		exchangeExistsHook: func(_ context.Context, spec driver.ExchangeSpec) (bool, error) {
			exchangeCalls[spec.Name]++
			return true, nil
		},
		queueExistsHook: func(_ context.Context, name string, _ bool, _ amqp.Table) (bool, error) {
			queueCalls[name]++
			return true, nil
		},
	}
	diff, err := adm.verifyTopology(t.Context(), driver.TopologySpec{
		Policy:       driver.TopologyVerify,
		Exchanges:    []driver.ExchangeSpec{{Name: "orders.ex", Kind: "fanout", Durable: true}, {Name: "orders.ex", Kind: "invalid-ignored-duplicate", Durable: true}},
		Destinations: []driver.DestinationSpec{{Name: "orders", Durable: true, Delay: 5 * time.Second}, {Name: "orders", Durable: true, Delay: 5 * time.Second}},
		Bindings:     []driver.BindingSpec{{Source: "orders.ex", Destination: "orders"}, {Source: "orders.ex", Destination: "orders"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if exchangeCalls["orders.ex"] != 1 || queueCalls["orders"] != 1 || queueCalls["orders.park"] != 1 || mgmtCalls["/api/queues/%2F/orders"] != 1 || mgmtCalls["/api/queues/%2F/orders.park"] != 1 {
		t.Fatalf("duplicate calls: ex=%v q=%v mgmt=%v", exchangeCalls, queueCalls, mgmtCalls)
	}
	if len(diff.ExistingExchanges) != 1 || len(diff.ExistingDestinations) != 2 || len(diff.ExistingBindings) != 1 {
		t.Fatalf("unexpected diff: %+v", diff)
	}
	seen := make(map[string]bool)
	for _, d := range diff.Drifted {
		key := d.Name + ":" + d.Argument
		if seen[key] {
			t.Fatalf("duplicate drift %q in %+v", key, diff.Drifted)
		}
		seen[key] = true
	}
}

func TestPruneExchangeIfUnusedAndIncomingE2EAndRefresh(t *testing.T) {
	t.Run("incoming e2e binding refused", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.EscapedPath() {
			case "/api/queues/%2F":
				_, _ = io.WriteString(w, `[]`)
			case "/api/exchanges/%2F":
				_, _ = io.WriteString(w, `[{"name":"src.ex"},{"name":"dst.ex"}]`)
			case "/api/bindings/%2F":
				_, _ = io.WriteString(w, `[{"source":"src.ex","destination":"dst.ex","destination_type":"exchange","routing_key":""}]`)
			case "/api/exchanges/%2F/dst.ex":
				t.Errorf("unexpected DELETE on bound exchange %s", r.URL.String())
				w.WriteHeader(http.StatusNoContent)
			default:
				http.NotFound(w, r)
			}
		}))
		defer server.Close()
		adm := &admin{conn: &conn{amqp: &amqp.Connection{}, management: &managementClient{baseURL: server.URL, vhost: "/", client: *server.Client()}}}
		res, err := adm.Prune(t.Context(), []string{"dst.ex"})
		want := `exchange "dst.ex" has incoming binding from exchange "src.ex"`
		if err != nil || len(res) != 1 || res[0].Deleted || res[0].Reason != want {
			t.Fatalf("Prune = (%+v, %v), want reason %q", res, err, want)
		}
	})

	t.Run("HTTP 400 if-unused race returns non-deleted result", func(t *testing.T) {
		var sawIfUnused bool
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/queues/%2F":
				_, _ = io.WriteString(w, `[]`)
			case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/exchanges/%2F":
				_, _ = io.WriteString(w, `[{"name":"race.ex"}]`)
			case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/bindings/%2F":
				_, _ = io.WriteString(w, `[]`)
			case r.Method == http.MethodDelete && r.URL.EscapedPath() == "/api/exchanges/%2F/race.ex":
				sawIfUnused = r.URL.Query().Get("if-unused") == "true"
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":"bad_request","reason":"in use"}`)
			default:
				http.NotFound(w, r)
			}
		}))
		defer server.Close()
		adm := &admin{conn: &conn{amqp: &amqp.Connection{}, management: &managementClient{baseURL: server.URL, vhost: "/", client: *server.Client()}}}
		res, err := adm.Prune(t.Context(), []string{"race.ex"})
		if err != nil || !sawIfUnused || len(res) != 1 || res[0].Deleted || res[0].Reason != "exchange is in use" {
			t.Fatalf("Prune = (%+v, %v) sawIfUnused=%t, want reason %q", res, err, sawIfUnused, "exchange is in use")
		}
	})

	t.Run("refreshes bindings per exchange", func(t *testing.T) {
		bindingCalls := 0
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/queues/%2F":
				_, _ = io.WriteString(w, `[]`)
			case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/exchanges/%2F":
				_, _ = io.WriteString(w, `[{"name":"ex1"},{"name":"ex2"}]`)
			case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/bindings/%2F":
				bindingCalls++
				if bindingCalls == 1 {
					_, _ = io.WriteString(w, `[{"source":"ex2","destination":"q","destination_type":"queue","routing_key":""}]`)
					return
				}
				_, _ = io.WriteString(w, `[]`)
			case r.Method == http.MethodDelete && r.URL.Query().Get("if-unused") == "true":
				w.WriteHeader(http.StatusNoContent)
			default:
				http.NotFound(w, r)
			}
		}))
		defer server.Close()
		adm := &admin{conn: &conn{amqp: &amqp.Connection{}, management: &managementClient{baseURL: server.URL, vhost: "/", client: *server.Client()}}}
		res, err := adm.Prune(t.Context(), []string{"ex1", "ex2"})
		if err != nil || bindingCalls != 2 || len(res) != 2 || !res[0].Deleted || !res[1].Deleted {
			t.Fatalf("Prune = (%+v, %v) bindingCalls=%d, want 2 calls and both deleted", res, err, bindingCalls)
		}
	})
}

func TestSingleActiveConsumerQueueArgumentsAndTracking(t *testing.T) {
	args := queueArguments(driver.DestinationSpec{Name: "orders", SingleActiveConsumer: true}, queueKindQuorum, 0)
	if args["x-single-active-consumer"] != true {
		t.Fatalf("queueArguments = %v, want x-single-active-consumer=true", args)
	}
	nonSAC := queueArguments(driver.DestinationSpec{Name: "orders", SingleActiveConsumer: false}, queueKindQuorum, 0)
	if _, present := nonSAC["x-single-active-consumer"]; present {
		t.Fatalf("queueArguments(non-SAC) = %v, want x-single-active-consumer omitted", nonSAC)
	}

	t.Run("TopologyVerify records SAC when present and clears when drifted", func(t *testing.T) {
		present := true
		c := &conn{
			queueKind: queueKindQuorum,
			deferred:  make(map[string]time.Duration),
			management: &managementClient{baseURL: "http://localhost:15672", vhost: "/", client: http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				if present {
					return jsonResponse(http.StatusOK, `{"name":"orders","arguments":{"x-queue-type":"quorum","x-single-active-consumer":true}}`), nil
				}
				return jsonResponse(http.StatusOK, `{"name":"orders","arguments":{"x-queue-type":"quorum"}}`), nil
			})}},
		}
		adm := &admin{conn: c, queueExistsHook: func(context.Context, string, bool, amqp.Table) (bool, error) { return true, nil }}
		spec := driver.TopologySpec{
			Policy:       driver.TopologyVerify,
			Destinations: []driver.DestinationSpec{{Name: "orders", Durable: true, SingleActiveConsumer: true}},
		}
		diff, err := adm.verifyTopology(t.Context(), spec)
		if err != nil || len(diff.Drifted) != 0 || !c.isSingleActiveConsumer("orders") {
			t.Fatalf("verify present: diff=%+v err=%v sac=%t", diff, err, c.isSingleActiveConsumer("orders"))
		}
		present = false
		diff, err = adm.verifyTopology(t.Context(), spec)
		if err != nil || len(diff.Drifted) != 1 || diff.Drifted[0].Argument != "x-single-active-consumer" || c.isSingleActiveConsumer("orders") {
			t.Fatalf("verify drifted: diff=%+v err=%v sac=%t", diff, err, c.isSingleActiveConsumer("orders"))
		}
	})

	t.Run("TopologyDeclare records SAC on create and checks existing queue", func(t *testing.T) {
		c := &conn{
			queueKind: queueKindQuorum,
			deferred:  make(map[string]time.Duration),
			management: &managementClient{baseURL: "http://localhost:15672", vhost: "/", client: http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return jsonResponse(http.StatusOK, `{"name":"existing","arguments":{"x-queue-type":"quorum"}}`), nil
			})}},
		}
		adm := &admin{
			conn: c,
			queueExistsHook: func(_ context.Context, name string, _ bool, _ amqp.Table) (bool, error) {
				return name == "existing", nil
			},
			declareQueueHook: func(context.Context, string, bool, amqp.Table) error { return nil },
		}
		spec := driver.TopologySpec{
			Policy: driver.TopologyDeclare,
			Destinations: []driver.DestinationSpec{
				{Name: "fresh", Durable: true, SingleActiveConsumer: true},
				{Name: "existing", Durable: true, SingleActiveConsumer: true},
			},
		}
		if _, err := adm.ensureTopology(t.Context(), spec); err != nil {
			t.Fatal(err)
		}
		if !c.isSingleActiveConsumer("fresh") {
			t.Fatal("fresh SAC queue should be recorded as single-active")
		}
		if c.isSingleActiveConsumer("existing") {
			t.Fatal("existing non-SAC queue should not be recorded as single-active")
		}
	})

	t.Run("TopologyNone keeps isSingleActiveConsumer false for safe exclusive fallback", func(t *testing.T) {
		c := &conn{
			queueKind:    queueKindQuorum,
			deferred:     make(map[string]time.Duration),
			singleActive: map[string]struct{}{"previously-sac": {}},
		}
		adm := &admin{conn: c}
		spec := driver.TopologySpec{
			Policy: driver.TopologyNone,
			Destinations: []driver.DestinationSpec{
				{Name: "previously-sac", Durable: true, SingleActiveConsumer: true},
				{Name: "unverified", Durable: true, SingleActiveConsumer: true},
			},
		}
		if _, err := adm.ensureTopology(t.Context(), spec); err != nil {
			t.Fatal(err)
		}
		if c.isSingleActiveConsumer("previously-sac") || c.isSingleActiveConsumer("unverified") {
			t.Fatalf("TopologyNone must not mark destinations as single-active: previously-sac=%t unverified=%t",
				c.isSingleActiveConsumer("previously-sac"), c.isSingleActiveConsumer("unverified"))
		}
	})
}

func TestPruneDeletesNothingAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	a := &admin{conn: &conn{queueKind: queueKindClassic}, pruneBeforeDeleteHook: func(string) { cancel() }}
	// A delete on this unconnected channel would panic.
	ch := &adminChannel{admin: a, channel: &amqp.Channel{}}
	if _, err := a.deleteQueue(ctx, ch, map[string]struct{}{"orders": {}}, "orders", false); !errors.Is(err, context.Canceled) {
		t.Fatalf("deleteQueue = %v, want context.Canceled", err)
	}
}
