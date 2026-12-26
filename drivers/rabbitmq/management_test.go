package rabbitmq

import (
	"context"
	"crypto/tls"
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

// fakeManagement is a client of vhost "/" whose requests handler answers in memory.
func fakeManagement(handler http.HandlerFunc) *managementClient {
	return &managementClient{baseURL: "http://localhost:15672", vhost: "/", client: http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			handler(w, r)
			return w.Result(), nil
		}),
	}}
}

// managementReplies answers "METHOD path" below /api with a body, and anything else with 404.
func managementReplies(bodies map[string]string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, known := bodies[r.Method+" "+strings.TrimPrefix(r.URL.EscapedPath(), "/api")]
		if !known {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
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
	replies := managementReplies(map[string]string{
		"GET /exchanges/%2F":                    `[{"name":"orders/fanout"}]`,
		"DELETE /exchanges/%2F/orders%2Ffanout": "",
	})
	c := fakeManagement(func(w http.ResponseWriter, r *http.Request) {
		if u, p, ok := r.BasicAuth(); !ok || u != "management-user" || p != "management-password" {
			t.Errorf("BasicAuth() = (%q, %q, %t)", u, p, ok)
		}
		if got := r.URL.Query().Get("if-unused"); r.Method == http.MethodDelete && got != "true" {
			t.Errorf("if-unused = %q, want true", got)
		}
		replies(w, r)
	})
	c.username, c.password = "management-user", "management-password"
	exchanges, err := c.listExchanges(t.Context())
	if err != nil || len(exchanges) != 1 || exchanges[0].Name != "orders/fanout" {
		t.Fatalf("listExchanges() = (%+v, %v)", exchanges, err)
	}
	for exchange, want := range map[string]bool{"orders/fanout": true, "missing": false} {
		if deleted, err := c.deleteExchange(t.Context(), exchange); err != nil || deleted != want {
			t.Fatalf("deleteExchange(%q) = (%t, %v), want (%t, nil)", exchange, deleted, err, want)
		}
	}
}

func TestManagementClientHasExplicitTimeout(t *testing.T) {
	for _, tc := range []struct {
		name                                  string
		connectTimeout, wantDial, wantRequest time.Duration
	}{
		{"short connect", 7 * time.Second, 7 * time.Second, defaultManagementTimeout},
		{"long connect", 45 * time.Second, 45 * time.Second, 45 * time.Second},
		{"zero connect", 0, defaultConnectTimeout, defaultManagementTimeout},
		{"negative connect", -time.Second, defaultConnectTimeout, defaultManagementTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := newManagementClient("amqp://localhost:5672/", driver.Config{ConnectTimeout: tc.connectTimeout})
			if err != nil {
				t.Fatal(err)
			}
			tr, ok := c.client.Transport.(*http.Transport)
			if !ok || c.client.Timeout != 0 || tr.TLSHandshakeTimeout != tc.wantDial || tr.DialContext == nil || c.requestTimeout != tc.wantRequest {
				t.Fatalf("client timeout/transport mismatch: timeout=%s reqTimeout=%s tr=%#v", c.client.Timeout, c.requestTimeout, c.client.Transport)
			}
		})
	}
}

func TestManagementDoRespectsCallerDeadlineAndFallbackCeiling(t *testing.T) {
	var request context.Context
	m := fakeManagement(func(_ http.ResponseWriter, r *http.Request) { request = r.Context() })
	m.requestTimeout = giveUp

	want := time.Now().Add(2 * time.Minute)
	ctx, cancel := context.WithDeadline(t.Context(), want)
	defer cancel()
	resp, err := m.do(ctx, http.MethodGet, m.queuesPath())
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if got, has := request.Deadline(); !has || !got.Equal(want) {
		t.Fatalf("deadline = (%v, %t), want the caller's %v", got, has, want)
	}

	resp, err = m.do(t.Context(), http.MethodGet, m.queuesPath())
	if err != nil {
		t.Fatal(err)
	}
	if _, has := request.Deadline(); !has || request.Err() != nil {
		t.Fatalf("request context before close: hasDeadline=%t err=%v", has, request.Err())
	}
	_ = resp.Body.Close()
	if !errors.Is(request.Err(), context.Canceled) {
		t.Fatalf("request context after close = %v, want context.Canceled", request.Err())
	}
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
// the vhost the AMQP connection itself uses, and a refusal must not repeat the endpoint's credentials.
func TestManagementClientVhostDerivationAndValidation(t *testing.T) {
	const (
		plaintext = "plaintext connection to non-loopback host requires an amqps:// endpoint"
		invalid   = "invalid management endpoint"
		hostless  = "without a host is unsupported"
	)
	withTLS := &driver.TLSConfig{Enabled: true}
	for _, tc := range []struct {
		name, endpoint, configured string
		tls                        *driver.TLSConfig
		want, refusal              string
	}{
		{"trailing slash", "amqp://localhost:5672/", "", nil, "/", ""},
		{"empty path", "amqp://localhost:5672", "", nil, "/", ""},
		{"loopback address", "amqp://127.0.0.1:5672/", "", nil, "/", ""},
		{"named vhost", "amqp://localhost:5672/orders", "", nil, "orders", ""},
		{"encoded leading slash", "amqp://localhost:5672/%2Forders", "", nil, "/orders", ""},
		{"encoded inner slash", "amqps://localhost:5671/orders%2Fsub", "", nil, "orders/sub", ""},
		{"configured match", "amqp://localhost:5672/orders", "orders", nil, "orders", ""},

		{"configured mismatch", "amqp://localhost:5672/orders", "configured-vhost", nil, "", `"configured-vhost" does not match endpoint vhost "orders"`},
		{"authority-less", "amqp:///orders", "", nil, "", hostless},
		{"authority-less, configured vhost", "amqp:///orders", "orders", nil, "", hostless},
		{"invalid syntax", "://invalid", "", nil, "", invalid},
		// net/url accepts this one and the AMQP parser does not.
		{"space in vhost", "amqp://fake-user:fake-pass@localhost:5672/order s", "", nil, "", invalid},
		{"space in vhost, configured vhost", "amqp://fake-user:fake-pass@localhost:5672/order s", "orders", nil, "", invalid},
		{"missing host", "amqp://fake-user:fake-pass@", "", nil, "", invalid},
		{"opaque", "amqp:fake-user:fake-pass@", "", nil, "", invalid},
		{"parse failure", "amqp://fake-user:fake-pass@%zz", "", nil, "", invalid},
		{"plaintext remote", "amqp://broker.example:5672/", "", nil, "", plaintext},
		{"plaintext remote with a TLS block", "amqp://broker.example:5672/", "", withTLS, "", plaintext},
		{"plaintext to a localhost lookalike", "amqp://fake-user:fake-pass@evil-localhost.example.com:5672/", "", nil, "", plaintext},
		{"plaintext to a loopback lookalike", "amqp://fake-user:fake-pass@127.0.0.1.example.com:5672/", "", nil, "", plaintext},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := newManagementClient(tc.endpoint, driver.Config{TLS: tc.tls, DriverOptions: map[string]string{"rabbitmq.vhost": tc.configured}})
			if tc.refusal != "" {
				if err == nil || c != nil || !strings.Contains(err.Error(), tc.refusal) {
					t.Fatalf("newManagementClient() = (%v, %v), want %q", c, err, tc.refusal)
				}
				if strings.Contains(err.Error(), "fake-user") || strings.Contains(err.Error(), "fake-pass") {
					t.Fatalf("error disclosed credentials: %v", err)
				}
				return
			}
			if err != nil || c.vhost != tc.want {
				t.Fatalf("newManagementClient() = (%v, %v), want vhost %q", c, err, tc.want)
			}
			if parsed, err := amqp.ParseURI(tc.endpoint); err != nil || c.vhost != parsed.Vhost {
				t.Fatalf("management vhost %q != AMQP vhost %q (err=%v)", c.vhost, parsed.Vhost, err)
			}
		})
	}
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

// The management API and the AMQP connection must log in as the same user. EXTERNAL has no password
// to give the management API, so that one keeps the endpoint's user.
func TestManagementAndAMQPIdentity(t *testing.T) {
	const withUser = "amqp://uri-user:uri-secret@localhost:5672/" //nolint:gosec // test fixture endpoint
	for _, tc := range []struct {
		name, endpoint     string
		sasl               *driver.SASLConfig
		username, password string
	}{
		{"default", "amqp://localhost:5672/", nil, "guest", "guest"},
		{"empty SASL block", "amqp://localhost:5672/", &driver.SASLConfig{}, "guest", "guest"},
		{"endpoint without a password", "amqp://orders-user@localhost:5672/", nil, "orders-user", "guest"},
		{"PLAIN", withUser, &driver.SASLConfig{Mechanism: "PLAIN", Username: "sasl-user", Password: "sasl-secret"}, "sasl-user", "sasl-secret"},
		{"AMQPLAIN", withUser, &driver.SASLConfig{Mechanism: "AMQPLAIN", Username: "sasl-user", Password: "sasl-secret"}, "sasl-user", "sasl-secret"},
		{"EXTERNAL", withUser, &driver.SASLConfig{Mechanism: "EXTERNAL", Username: "ignored-user", Password: "ignored-secret"}, "uri-user", "uri-secret"},
		{"empty PLAIN identity", withUser, &driver.SASLConfig{Mechanism: "plain"}, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if u, p, ok := r.BasicAuth(); !ok || u != tc.username || p != tc.password {
					t.Error("management BasicAuth mismatch")
				}
				_, _ = io.WriteString(w, "[]")
			}))
			defer server.Close()
			port := server.URL[strings.LastIndex(server.URL, ":")+1:]
			c, err := newManagementClient(tc.endpoint, driver.Config{SASL: tc.sasl, DriverOptions: map[string]string{managementPortOption: port}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.listQueues(t.Context()); err != nil {
				t.Fatal(err)
			}
			if tc.sasl != nil && tc.sasl.Mechanism != "" {
				assertOpenSASL(t, tc.sasl)
			}
		})
	}
}

// An unreachable management API is a likely reason for a first deployment to fail, and this message
// is all the operator gets. The endpoint is built from a URL with credentials, which must not leak.
func TestManagementUnavailableNamesPurposeEndpointAndAction(t *testing.T) {
	const purpose = `argument drift verification for destination "orders"`
	cause := errors.New("management endpoint is unreachable")
	for _, port := range []string{"15672", "18080"} {
		c, err := newManagementClient("amqp://fake-user:fake-pass@localhost:5672/", driver.Config{DriverOptions: map[string]string{managementPortOption: port}})
		if err != nil {
			t.Fatal(err)
		}
		failure := (&admin{conn: &conn{management: c}}).managementUnavailable(purpose, cause)
		for _, want := range []string{purpose, "http://localhost:" + port, "RabbitMQ management plugin", managementPortOption} {
			if !strings.Contains(failure.Error(), want) {
				t.Errorf("message %q missing %q", failure, want)
			}
		}
		if !errors.Is(failure, cause) || strings.Contains(failure.Error(), "fake-user") || strings.Contains(failure.Error(), "fake-pass") {
			t.Fatalf("bad managementUnavailable error: %v", failure)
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
	respond := func(status int, body *managementResponseBody) *managementClient {
		return &managementClient{baseURL: "http://localhost", vhost: "/", client: http.Client{
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: status, Status: fmt.Sprintf("%d %s", status, http.StatusText(status)), Body: body, Header: make(http.Header)}, nil
			}),
		}}
	}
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
				m := respond(status, body)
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
	_, err := respond(http.StatusNotFound, body).getQueue(t.Context(), "missing")
	if !body.closed {
		t.Fatal("getQueue 404 body was not closed")
	}
	requireManagementStatus(t, err, http.StatusNotFound, http.MethodGet, `queue "missing"`)
}

func TestManagementAuthorizationErrorsReachTheCaller(t *testing.T) {
	prune := func(a *admin) error { _, err := a.Prune(t.Context(), []string{"orders-exchange"}); return err }
	ensure := func(policy driver.TopologyPolicy) func(*admin) error {
		return func(a *admin) error {
			_, err := a.EnsureTopology(t.Context(), driver.TopologySpec{Policy: policy, Bindings: []driver.BindingSpec{{Source: "source", Destination: "destination"}}})
			return err
		}
	}
	replies := managementReplies(map[string]string{
		"GET /queues/%2F": `[]`, "GET /exchanges/%2F": `[{"name":"orders-exchange"}]`, "GET /bindings/%2F": `[]`,
	})
	for _, call := range []struct {
		name, op, method, path, resource string
		run                              func(*admin) error
	}{
		{"prune lists queues", "prune", http.MethodGet, "/queues/%2F", "queues", prune},
		{"prune lists exchanges", "prune", http.MethodGet, "/exchanges/%2F", "exchanges", prune},
		{"prune lists bindings", "prune", http.MethodGet, "/bindings/%2F", "bindings", prune},
		{"prune deletes", "prune", http.MethodDelete, "/exchanges/%2F/orders-exchange", `exchange "orders-exchange"`, prune},
		{"declare topology", "ensure_topology", http.MethodGet, "/bindings/%2F", "bindings", ensure(driver.TopologyDeclare)},
		{"verify topology", "ensure_topology", http.MethodGet, "/bindings/%2F", "bindings", ensure(driver.TopologyVerify)},
	} {
		for status, want := range map[int]driver.Kind{401: driver.KindPermission, 403: driver.KindPermission, 503: driver.KindTransient} {
			t.Run(fmt.Sprintf("%s/%d", call.name, status), func(t *testing.T) {
				management := fakeManagement(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == call.method && r.URL.EscapedPath() == "/api"+call.path {
						http.Error(w, "denied", status)
						return
					}
					replies(w, r)
				})
				err := call.run(&admin{conn: &conn{amqp: &amqp.Connection{}, management: management, deferred: make(map[string]time.Duration)}})
				if refusal, ok := errors.AsType[*driver.Error](err); !ok || refusal.K != want || refusal.Driver != "rabbitmq" || refusal.Op != call.op {
					t.Fatalf("error = %v, want %v rabbitmq/%s", err, want, call.op)
				}
				requireManagementStatus(t, err, status, call.method, call.resource)
			})
		}
	}
}

func TestScanOrphansKeepsAParkingQueueInsideItsScope(t *testing.T) {
	a := &admin{conn: &conn{management: fakeManagement(managementReplies(map[string]string{
		"GET /queues/%2F": `[{"name":"orders.old","messages":2,"messages_ready":2},{"name":"orders.old.park","messages":3,"messages_ready":3}]`,
	}))}}
	for scope, want := range map[string]driver.OrphanedDestination{
		"orders.old.park": {Name: "orders.old.park", Messages: 3}, // its parent is out of scope
		"orders.old":      {Name: "orders.old", Messages: 5},
	} {
		var diff driver.TopologyDiff
		a.scanOrphans(t.Context(), driver.TopologySpec{Scope: []string{scope}}, &diff)
		if diff.OrphanScanError != "" || len(diff.Orphaned) != 1 || diff.Orphaned[0] != want {
			t.Errorf("scope %q: diff = %+v, want %+v", scope, diff, want)
		}
	}
}

func queueExists(exists bool) func(context.Context, string, bool, amqp.Table) (bool, error) {
	return func(context.Context, string, bool, amqp.Table) (bool, error) { return exists, nil }
}

// The recorded delay routes messages, so it may change only when the broker's topology has.
func TestEnsureTopologyDefersRecordingUntilSuccess(t *testing.T) {
	const before, after = 5 * time.Second, 30 * time.Second
	refused := classify("ensure_topology", driver.KindTransient, errors.New("refused"))
	for _, tc := range []struct {
		name                string
		policy              driver.TopologyPolicy
		exists              bool
		declareErr, bindErr error
		want                time.Duration
	}{
		{"verify", driver.TopologyVerify, true, nil, nil, before},
		{"declare fails", driver.TopologyDeclare, false, refused, nil, before},
		{"bind fails", driver.TopologyDeclare, true, nil, refused, before},
		{"declare succeeds", driver.TopologyDeclare, true, nil, nil, after},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bindings := `[]`
			if tc.policy == driver.TopologyVerify {
				bindings = `[{"source":"orders.ex","destination":"orders","destination_type":"queue","routing_key":""}]`
			}
			c := &conn{
				queueKind: queueKindQuorum, deferred: map[string]time.Duration{"orders": before},
				management: fakeManagement(managementReplies(map[string]string{
					"GET /queues/%2F/orders":      `{"name":"orders","arguments":{"x-queue-type":"quorum"}}`,
					"GET /queues/%2F/orders.park": `{"name":"orders.park","arguments":{"x-queue-type":"quorum"}}`,
					"GET /bindings/%2F":           bindings,
				})),
			}
			a := &admin{
				conn:               c,
				exchangeExistsHook: func(context.Context, driver.ExchangeSpec) (bool, error) { return true, nil },
				queueExistsHook:    queueExists(tc.exists),
				declareQueueHook:   func(context.Context, string, bool, amqp.Table) error { return tc.declareErr },
				bindQueueHook:      func(context.Context, driver.BindingSpec) error { return tc.bindErr },
			}
			_, err := a.ensureTopology(t.Context(), driver.TopologySpec{
				Policy:       tc.policy,
				Destinations: []driver.DestinationSpec{{Name: "orders", Durable: true, Delay: after}},
				Exchanges:    []driver.ExchangeSpec{{Name: "orders.ex", Kind: "fanout", Durable: true}},
				Bindings:     []driver.BindingSpec{{Source: "orders.ex", Destination: "orders"}},
			})
			failing := tc.declareErr != nil || tc.bindErr != nil
			if (err != nil) != failing || failing && !errors.Is(err, refused) || c.deferred["orders"] != tc.want {
				t.Fatalf("ensureTopology() = %v, recorded delay %s, want %s", err, c.deferred["orders"], tc.want)
			}
		})
	}
}

func TestVerifyTopologyDeduplicatesExchangesAndDestinations(t *testing.T) {
	calls := make(map[string]int)
	replies := managementReplies(map[string]string{
		"GET /bindings/%2F":           `[{"source":"orders.ex","destination":"orders","destination_type":"queue","routing_key":""}]`,
		"GET /queues/%2F/orders":      `{"name":"orders","arguments":{"x-queue-type":"classic"}}`,
		"GET /queues/%2F/orders.park": `{"name":"orders.park","arguments":{"x-queue-type":"classic"}}`,
	})
	a := &admin{
		conn: &conn{
			queueKind: queueKindQuorum, deferred: make(map[string]time.Duration),
			management: fakeManagement(func(w http.ResponseWriter, r *http.Request) {
				calls[r.URL.EscapedPath()]++
				replies(w, r)
			}),
		},
		exchangeExistsHook: func(_ context.Context, spec driver.ExchangeSpec) (bool, error) {
			calls["exchange "+spec.Name]++
			return true, nil
		},
		queueExistsHook: func(_ context.Context, name string, _ bool, _ amqp.Table) (bool, error) {
			calls["queue "+name]++
			return true, nil
		},
	}
	diff, err := a.verifyTopology(t.Context(), driver.TopologySpec{
		Policy:       driver.TopologyVerify,
		Exchanges:    []driver.ExchangeSpec{{Name: "orders.ex", Kind: "fanout", Durable: true}, {Name: "orders.ex", Kind: "invalid-ignored-duplicate", Durable: true}},
		Destinations: []driver.DestinationSpec{{Name: "orders", Durable: true, Delay: 5 * time.Second}, {Name: "orders", Durable: true, Delay: 5 * time.Second}},
		Bindings:     []driver.BindingSpec{{Source: "orders.ex", Destination: "orders"}, {Source: "orders.ex", Destination: "orders"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, lookup := range []string{"exchange orders.ex", "queue orders", "queue orders.park", "/api/queues/%2F/orders", "/api/queues/%2F/orders.park"} {
		if calls[lookup] != 1 {
			t.Errorf("%s looked up %d times, want once", lookup, calls[lookup])
		}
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

func TestPruneExchanges(t *testing.T) {
	pruner := func(handler http.HandlerFunc) *admin {
		return &admin{conn: &conn{amqp: &amqp.Connection{}, management: fakeManagement(handler)}}
	}
	t.Run("one with an incoming binding is refused", func(t *testing.T) {
		replies := managementReplies(map[string]string{
			"GET /queues/%2F":    `[]`,
			"GET /exchanges/%2F": `[{"name":"src.ex"},{"name":"dst.ex"}]`,
			"GET /bindings/%2F":  `[{"source":"src.ex","destination":"dst.ex","destination_type":"exchange","routing_key":""}]`,
		})
		a := pruner(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodDelete {
				t.Errorf("unexpected DELETE of a bound exchange: %s", r.URL)
			}
			replies(w, r)
		})
		res, err := a.Prune(t.Context(), []string{"dst.ex"})
		const want = `exchange "dst.ex" has incoming binding from exchange "src.ex"`
		if err != nil || len(res) != 1 || res[0].Deleted || res[0].Reason != want {
			t.Fatalf("Prune = (%+v, %v), want reason %q", res, err, want)
		}
	})
	t.Run("one bound since the check is refused by the broker", func(t *testing.T) {
		replies := managementReplies(map[string]string{"GET /queues/%2F": `[]`, "GET /exchanges/%2F": `[{"name":"race.ex"}]`, "GET /bindings/%2F": `[]`})
		a := pruner(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodDelete && r.URL.EscapedPath() == "/api/exchanges/%2F/race.ex" && r.URL.Query().Get("if-unused") == "true" {
				http.Error(w, `{"error":"bad_request","reason":"in use"}`, http.StatusBadRequest)
				return
			}
			replies(w, r)
		})
		res, err := a.Prune(t.Context(), []string{"race.ex"})
		if err != nil || len(res) != 1 || res[0].Deleted || res[0].Reason != "exchange is in use" {
			t.Fatalf("Prune = (%+v, %v), want reason %q", res, err, "exchange is in use")
		}
	})
	t.Run("bindings are read again for each exchange", func(t *testing.T) {
		replies := managementReplies(map[string]string{
			"GET /queues/%2F": `[]`, "GET /exchanges/%2F": `[{"name":"ex1"},{"name":"ex2"}]`, "GET /bindings/%2F": `[]`,
			"DELETE /exchanges/%2F/ex1": "", "DELETE /exchanges/%2F/ex2": "",
		})
		bindingCalls := 0
		a := pruner(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.EscapedPath() == "/api/bindings/%2F" {
				if bindingCalls++; bindingCalls == 1 {
					_, _ = io.WriteString(w, `[{"source":"ex2","destination":"q","destination_type":"queue","routing_key":""}]`)
					return
				}
			}
			replies(w, r)
		})
		res, err := a.Prune(t.Context(), []string{"ex1", "ex2"})
		if err != nil || bindingCalls != 2 || len(res) != 2 || !res[0].Deleted || !res[1].Deleted {
			t.Fatalf("Prune = (%+v, %v) bindingCalls=%d, want 2 calls and both deleted", res, err, bindingCalls)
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

// The driver consumes without the exclusive flag only where it knows the queue has a single active
// consumer, so a queue may be recorded as one only on evidence from the broker.
func TestSingleActiveConsumerTracking(t *testing.T) {
	for _, single := range []bool{true, false} {
		args := queueArguments(driver.DestinationSpec{Name: "orders", SingleActiveConsumer: single}, queueKindQuorum, 0)
		if value, present := args["x-single-active-consumer"]; present != single || single && value != true {
			t.Fatalf("queueArguments(single active = %t) = %v", single, args)
		}
	}
	const (
		withFlag    = `{"arguments":{"x-queue-type":"quorum","x-single-active-consumer":true}}`
		withoutFlag = `{"arguments":{"x-queue-type":"quorum"}}`
	)
	newAdmin := func(queue *string) *admin {
		return &admin{
			conn: &conn{
				queueKind: queueKindQuorum, deferred: make(map[string]time.Duration),
				management: fakeManagement(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, *queue) }),
			},
			queueExistsHook:  func(_ context.Context, name string, _ bool, _ amqp.Table) (bool, error) { return name != "fresh", nil },
			declareQueueHook: func(context.Context, string, bool, amqp.Table) error { return nil },
		}
	}
	spec := func(policy driver.TopologyPolicy, names ...string) driver.TopologySpec {
		s := driver.TopologySpec{Policy: policy}
		for _, name := range names {
			s.Destinations = append(s.Destinations, driver.DestinationSpec{Name: name, Durable: true, SingleActiveConsumer: true})
		}
		return s
	}
	t.Run("verify follows the queue's argument", func(t *testing.T) {
		queue := withFlag
		a := newAdmin(&queue)
		diff, err := a.verifyTopology(t.Context(), spec(driver.TopologyVerify, "orders"))
		if err != nil || len(diff.Drifted) != 0 || !a.conn.isSingleActiveConsumer("orders") {
			t.Fatalf("with the argument: diff=%+v err=%v recorded=%t", diff, err, a.conn.isSingleActiveConsumer("orders"))
		}
		queue = withoutFlag
		diff, err = a.verifyTopology(t.Context(), spec(driver.TopologyVerify, "orders"))
		if err != nil || len(diff.Drifted) != 1 || diff.Drifted[0].Argument != "x-single-active-consumer" || a.conn.isSingleActiveConsumer("orders") {
			t.Fatalf("without the argument: diff=%+v err=%v recorded=%t", diff, err, a.conn.isSingleActiveConsumer("orders"))
		}
	})
	t.Run("declare trusts a queue it created and checks an existing one", func(t *testing.T) {
		queue := withoutFlag
		a := newAdmin(&queue)
		if _, err := a.ensureTopology(t.Context(), spec(driver.TopologyDeclare, "fresh", "existing")); err != nil {
			t.Fatal(err)
		}
		if !a.conn.isSingleActiveConsumer("fresh") || a.conn.isSingleActiveConsumer("existing") {
			t.Fatalf("recorded %v, want only the fresh queue", a.conn.singleActive)
		}
	})
	t.Run("none records nothing", func(t *testing.T) {
		a := newAdmin(nil)
		a.conn.singleActive = map[string]struct{}{"recorded before": {}}
		if _, err := a.ensureTopology(t.Context(), spec(driver.TopologyNone, "recorded before", "unverified")); err != nil {
			t.Fatal(err)
		}
		if a.conn.isSingleActiveConsumer("recorded before") || a.conn.isSingleActiveConsumer("unverified") {
			t.Fatalf("recorded %v, want none", a.conn.singleActive)
		}
	})
}
