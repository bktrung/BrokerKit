package brokerkit

import (
	"context"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
)

var documentedOptionKey = regexp.MustCompile(`^broker\.(kafka|rabbitmq)\.([A-Za-z]+)$`)

// acceptedOptionKeys reads the keys from the switch that decides them, so a key counts as accepted
// even when no other file spells it.
func acceptedOptionKeys(t *testing.T, function string) []string {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "broker_config.go", nil, 0)
	require.NoError(t, err)
	var keys []string
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != function {
			continue
		}
		ast.Inspect(fn, func(node ast.Node) bool {
			clause, ok := node.(*ast.CaseClause)
			if !ok {
				return true
			}
			for _, expr := range clause.List {
				lit, ok := expr.(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				key, err := strconv.Unquote(lit.Value)
				require.NoError(t, err)
				keys = append(keys, key)
			}
			return true
		})
	}
	require.NotEmpty(t, keys, "%s names no key cases", function)
	return keys
}

func documentedOptionKeys(t *testing.T, page string) map[string][]string {
	t.Helper()
	content, err := os.ReadFile(page) //nolint:gosec // repository docs path from test table
	require.NoError(t, err)
	documented := make(map[string][]string)
	seen := make(map[string]bool)
	for line := range strings.SplitSeq(string(content), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "|") {
			continue
		}
		cell, _, _ := strings.Cut(line[1:], "|")
		cell = strings.TrimSpace(strings.ReplaceAll(cell, "`", ""))
		match := documentedOptionKey.FindStringSubmatch(cell)
		if match == nil || seen[cell] {
			continue
		}
		seen[cell] = true
		documented[match[1]] = append(documented[match[1]], match[2])
	}
	return documented
}

// TestDriverOptionsDocumented compares in both directions. A documented key the driver refuses
// fails at startup, and an accepted key the page omits can be found only by guessing.
func TestDriverOptionsDocumented(t *testing.T) {
	for _, d := range []struct{ name, function, page string }{
		{"kafka", "validKafkaOption", "docs/drivers/kafka.md"},
		{"rabbitmq", "validRabbitMQOption", "docs/drivers/rabbitmq.md"},
	} {
		t.Run(d.name, func(t *testing.T) {
			documented := documentedOptionKeys(t, d.page)
			accepted := acceptedOptionKeys(t, d.function)
			for _, k := range accepted {
				require.True(t, slices.Contains(documented[d.name], k), "broker.%s.%s absent from %s", d.name, k, d.page)
			}
			for _, k := range documented[d.name] {
				require.True(t, slices.Contains(accepted, k), "broker.%s.%s refused by %s", d.name, k, d.function)
			}
		})
	}
}

// TestUnknownAndRemovedDriverOptionsFailToLoad pins that a key no resolver reads fails the load.
// Accepting it would silently ignore a setting the operator believes is on.
func TestUnknownAndRemovedDriverOptionsFailToLoad(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ driver, endpoint, key, val string }{
		{"rabbitmq", "amqp://broker:5672/", "maxLength", "1000"},
		{"rabbitmq", "amqp://broker:5672/", "deliveryLimitMargin", "2"},
		{"rabbitmq", "amqp://broker:5672/", "deadLetterStrategy", "reject"},
		{"rabbitmq", "amqp://broker:5672/", "useNativeDelay", "true"},
		{"rabbitmq", "amqp://broker:5672/", "publisherConfirmTimeout", "5s"},
		{"rabbitmq", "amqp://broker:5672/", "quorumInitialGroupSize", "3"},
		{"kafka", "localhost:19092", "linger", "5ms"},
		{"kafka", "localhost:19092", "partitions", "6"},
		{"kafka", "localhost:19092", "maxAckGap", "10000"},
	} {
		t.Run(tc.driver+"_"+tc.key, func(t *testing.T) {
			t.Parallel()
			path := writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: "+tc.driver+"\n    endpoints: ["+tc.endpoint+"]\n    "+tc.driver+":\n      "+tc.key+": "+tc.val+"\n")
			_, err := LoadConfig(path)
			require.ErrorContains(t, err, "brokerkit: unknown broker."+tc.driver+"."+tc.key)
		})
	}
	t.Run("live_rabbitmq_and_kafka_and_tls_servername_load", func(t *testing.T) {
		t.Parallel()
		_, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: rabbitmq\n    endpoints: [amqp://broker:5672/]\n    rabbitmq:\n      vhost: /orders\n      queueType: quorum\n      consumerTimeout: 90s\n      trustBrokerTimestamp: true\n      brokerPrefetch: 64\n      managementPort: 15672\n"))
		require.NoError(t, err)
		cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: kafka\n    endpoints: [kafka://broker:9092]\n    tls:\n      serverName: broker.alias.example\n    kafka:\n      fetchMaxWait: 200ms\n"))
		require.NoError(t, err)
		require.Equal(t, "200ms", cfg.Broker.DriverOptions["kafka.fetchMaxWait"])
		require.Equal(t, "broker.alias.example", cfg.Broker.TLS.ServerName)
	})
}

// TestNewDriverOptionsValidation covers a Config built in Go, which skips LoadConfig. New must
// refuse unread keys too, or a misspelled key opens cleanly with the driver's default. A key
// carries its driver's name, so another broker's key, an unscoped key and any key on inmem are read
// by nobody.
func TestNewDriverOptionsValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, driver string
		endpoints    []string
		opts         map[string]string
		wantErr      string
	}{
		{"unknown_kafka_key", "kafka", []string{"localhost:19092"}, map[string]string{"kafka.maxExpectedInstancesX": "1"}, "brokerkit: unknown broker.kafka.maxExpectedInstancesX"},
		{"other_broker_key", "kafka", []string{"localhost:19092"}, map[string]string{"rabbitmq.brokerPrefetch": "1"}, "brokerkit: unknown broker.rabbitmq.brokerPrefetch"},
		{"unscoped_key", "kafka", []string{"localhost:19092"}, map[string]string{"queueType": "1"}, "brokerkit: unknown broker.queueType"},
		{"inmem_option", "inmem", nil, map[string]string{"inmem.maxQueueDepth": "1"}, "brokerkit: unknown broker.inmem.maxQueueDepth"},
		{"valid_kafka_keys", "kafka", []string{"localhost:19092"}, map[string]string{"kafka.compression": "lz4", "kafka.maxExpectedInstances": "6"}, ""},
		{"valid_rabbitmq_prefetch", "rabbitmq", []string{"amqp://localhost:5672/"}, map[string]string{"rabbitmq.brokerPrefetch": "64"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := Config{Env: "test", Service: "orders", Broker: BrokerConfig{Driver: tc.driver, Endpoints: tc.endpoints, DriverOptions: tc.opts}}
			client, err := New(context.Background(), cfg, WithDriver(&testDriver{name: tc.driver, conn: &testConn{}}))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, client.Close(context.Background()))
		})
	}
}

type stubExtDriver struct {
	name           string
	opened         bool
	gotOptions     map[string]string
	mu             sync.Mutex
	gotProducerCfg *driver.ProducerConfig
	gotConsumerCfg *driver.ConsumerConfig
}

var _ driver.Driver = (*stubExtDriver)(nil)

func (d *stubExtDriver) Name() string { return d.name }

func (d *stubExtDriver) Capabilities() driver.Capabilities {
	// Strict() clears NativeDeliveryCount and LagQueryable, yielding all-zero.
	return driver.Capabilities{NativeDeliveryCount: true, LagQueryable: true}
}

func (d *stubExtDriver) Open(_ context.Context, cfg driver.Config) (driver.Conn, error) {
	d.gotOptions = cfg.DriverOptions
	for k := range cfg.DriverOptions {
		if k != "custom.region" {
			return nil, fmt.Errorf("custom driver: unknown option %q", k)
		}
	}
	d.opened = true
	return &stubExtConn{drv: d}, nil
}

type stubExtConn struct {
	driver.Conn
	drv *stubExtDriver
}

func (c *stubExtConn) Capabilities() driver.Capabilities { return c.drv.Capabilities() }
func (c *stubExtConn) BrokerInfo() driver.BrokerInfo     { return driver.BrokerInfo{Kind: c.drv.name} }
func (c *stubExtConn) Admin() driver.Admin               { return &topologyRecordingAdmin{} }
func (c *stubExtConn) Ping(context.Context) error        { return nil }
func (c *stubExtConn) Close(context.Context) error       { return nil }

func (c *stubExtConn) Producer(_ context.Context, cfg driver.ProducerConfig) (driver.Producer, error) {
	cp := cfg
	c.drv.mu.Lock()
	c.drv.gotProducerCfg = &cp
	c.drv.mu.Unlock()
	return &stubExtProducer{}, nil
}

func (c *stubExtConn) Consumer(_ context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	cp := cfg
	c.drv.mu.Lock()
	c.drv.gotConsumerCfg = &cp
	c.drv.mu.Unlock()
	return &stubExtConsumer{msgs: make(chan driver.InboundMessage), errs: make(chan error)}, nil
}

type stubExtProducer struct{}

func (*stubExtProducer) Publish(context.Context, ...driver.OutboundMessage) error { return nil }
func (*stubExtProducer) Close(context.Context) error                              { return nil }

// stubExtConsumer intentionally does NOT implement driver.Pauser.
type stubExtConsumer struct {
	msgs chan driver.InboundMessage
	errs chan error
}

func (c *stubExtConsumer) Messages() <-chan driver.InboundMessage { return c.msgs }
func (c *stubExtConsumer) Errors() <-chan error                   { return c.errs }
func (c *stubExtConsumer) Drain(context.Context) error            { return nil }
func (c *stubExtConsumer) Stop(context.Context) error             { close(c.msgs); return nil }
func (c *stubExtConsumer) Release(context.Context) error          { return nil }
func (c *stubExtConsumer) Lag(context.Context) (map[string]int64, error) {
	return nil, driver.ErrUnsupported
}

func TestCustomFourthDriverExtensionTrace(t *testing.T) {
	t.Parallel()
	require.NotImplements(t, (*driver.Pauser)(nil), &stubExtConsumer{})

	// Without WithDriver, LoadConfig still rejects unknown driver names.
	_, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: custom\n"))
	require.ErrorContains(t, err, `broker.driver "custom" is unsupported`)

	// A custom driver refuses option names it does not know in Open.
	badDrv := &stubExtDriver{name: "custom"}
	badCfg := Config{
		Env:     "test",
		Service: "orders",
		Broker: BrokerConfig{
			Driver:        "custom",
			DriverOptions: map[string]string{"custom.bogus": "x"},
		},
		Codec:     CodecConfig{Default: "json", MaxHeaderBytes: CoreMaxHeaderBytes, MaxBodyBytes: 4096},
		Lifecycle: LifecycleConfig{DrainTimeout: time.Second},
	}
	_, err = New(context.Background(), badCfg, WithDriver(badDrv))
	require.ErrorContains(t, err, `unknown option "custom.bogus"`)
	require.False(t, badDrv.opened)

	// The core refuses a key outside the driver's namespace without calling Open.
	badDrv = &stubExtDriver{name: "custom"}
	badCfg.Broker.DriverOptions = map[string]string{"kafka.balancer": "x"}
	_, err = New(context.Background(), badCfg, WithDriver(badDrv))
	require.ErrorContains(t, err, "unknown broker.kafka.balancer")
	require.Nil(t, badDrv.gotOptions)

	// Valid custom driver + options + WithStrictPortability works with zero core allowlist edits.
	drv := &stubExtDriver{name: "custom"}
	cfg := Config{
		Env:     "test",
		Service: "orders",
		Broker: BrokerConfig{
			Driver:        "custom",
			DriverOptions: map[string]string{"custom.region": "us-east-1"},
		},
		Topology:  TopologyConfig{Policy: TopologyDeclare, Priorities: []Priority{PriorityMedium}},
		Codec:     CodecConfig{Default: "json", MaxHeaderBytes: CoreMaxHeaderBytes, MaxBodyBytes: 4096},
		Lifecycle: LifecycleConfig{DrainTimeout: 5 * time.Second, HandlerGrace: time.Second, CloseTimeout: time.Second},
	}
	client, err := New(context.Background(), cfg, WithDriver(drv), WithStrictPortability())
	require.NoError(t, err)
	require.True(t, drv.opened)
	require.Equal(t, map[string]string{"custom.region": "us-east-1"}, drv.gotOptions)
	require.Equal(t, driver.Capabilities{}, client.effective)

	runner, err := client.Subscribe(context.Background(), Subscription{
		Name:           "custom-worker",
		Topics:         []string{"orders.created"},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []Priority{PriorityMedium},
		Retry:          RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Second,
		Handlers:       map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error { return nil })},
	})
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(runCtx) }()
	require.Eventually(t, func() bool {
		drv.mu.Lock()
		defer drv.mu.Unlock()
		return drv.gotConsumerCfg != nil
	}, 5*time.Second, 10*time.Millisecond)
	cancel()
	require.NoError(t, <-done)
	drv.mu.Lock()
	gotConsumer := drv.gotConsumerCfg
	drv.mu.Unlock()
	require.NotNil(t, gotConsumer.Effective)
	require.Equal(t, driver.Capabilities{}, *gotConsumer.Effective)
	require.NoError(t, client.Close(context.Background()))
}

// A misspelled security key must fail the load: ignoring it would connect
// without TLS or without credentials while the file says otherwise.
func TestLoadConfigChecksNestedBrokerKeys(t *testing.T) {
	for name, tc := range map[string]struct {
		broker  string
		wantErr string
		wantTLS bool
	}{
		"misspelled tls key":         {broker: "tls: {enable: true}", wantErr: `broker.tls: brokerkit: unknown key "enable"`},
		"misspelled skip verify key": {broker: "tls: {enabled: true, insecureSkipVerfy: true}", wantErr: `unknown key "insecureSkipVerfy"`},
		"misspelled sasl key":        {broker: "sasl: {mechansim: plain}", wantErr: `broker.sasl: brokerkit: unknown key "mechansim"`},
		"misspelled key via alias":   {broker: "kafka: &shared {enable: \"true\"}\n    tls: *shared", wantErr: `unknown key "enable"`},
		"every tls key":              {broker: "tls: {enabled: true, caFile: a, certFile: b, keyFile: c, serverName: d, insecureSkipVerify: false}", wantTLS: true},
		"empty blocks":               {broker: "tls:\n    sasl:"},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			document := "brokerkit:\n  env: dev\n  service: orders\n  broker:\n    driver: kafka\n    endpoints: [\"localhost:9092\"]\n    " + tc.broker + "\n"
			require.NoError(t, os.WriteFile(path, []byte(document), 0o600))
			cfg, err := LoadConfig(path)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantTLS, cfg.Broker.TLS.Enabled)
		})
	}
}

func TestLoadConfigResolvesAliasedEnums(t *testing.T) {
	path := writeConfig(t, "brokerkit:\n  env: dev\n  service: orders\n  broker: {driver: kafka, endpoints: [\"localhost:9092\"]}\n"+
		"  subscriptions:\n    a: {topics: [a], mode: &mode orderedByKey}\n    b: {topics: [b], mode: *mode}\n")
	cfg, err := LoadConfig(path)
	require.NoError(t, err)
	require.Equal(t, OrderedByKey, cfg.Subscriptions["b"].Mode)
}
