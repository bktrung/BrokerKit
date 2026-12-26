package brokerkit

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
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
	for name, keys := range map[string][]string{
		"rabbitmq": {"maxLength", "deliveryLimitMargin", "deadLetterStrategy", "useNativeDelay", "publisherConfirmTimeout", "quorumInitialGroupSize"},
		"kafka":    {"linger", "partitions", "maxAckGap"},
	} {
		for _, key := range keys {
			_, err := loadTestConfig(t, "{driver: "+name+", endpoints: [\"b:1\"], "+name+": {"+key+": 1}}", "")
			require.ErrorContains(t, err, "brokerkit: unknown broker."+name+"."+key)
		}
	}
	cfg, err := loadTestConfig(t, "{driver: rabbitmq, endpoints: [\"amqp://b\"], rabbitmq: {vhost: /orders, queueType: quorum, consumerTimeout: 90s, trustBrokerTimestamp: true, brokerPrefetch: 64, managementPort: 15672}}", "")
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		"rabbitmq.vhost": "/orders", "rabbitmq.queueType": "quorum", "rabbitmq.consumerTimeout": "90s",
		"rabbitmq.trustBrokerTimestamp": "true", "rabbitmq.brokerPrefetch": "64", "rabbitmq.managementPort": "15672",
	}, cfg.Broker.DriverOptions)
}

// TestNewDriverOptionsValidation covers a Config built in Go, which skips LoadConfig. New must
// refuse unread keys too, or a misspelled key opens cleanly with the driver's default. A key
// carries its driver's name, so another broker's key, an unscoped key and any key on inmem are read
// by nobody.
func TestNewDriverOptionsValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		driver, key, value string
		valid              bool
	}{
		{"kafka", "kafka.maxExpectedInstancesX", "1", false},
		{"kafka", "rabbitmq.brokerPrefetch", "1", false},
		{"kafka", "queueType", "1", false},
		{"inmem", "inmem.maxQueueDepth", "1", false},
		{"custom", "kafka.balancer", "x", false},
		{"kafka", "kafka.compression", "lz4", true},
		{"kafka", "kafka.maxExpectedInstances", "6", true},
		{"rabbitmq", "rabbitmq.brokerPrefetch", "64", true},
		{"custom", "custom.region", "us-east-1", true}, // the driver checks its own key names in Open
	} {
		d := &stubDriver{name: tc.driver}
		options := map[string]string{tc.key: tc.value}
		cfg := Config{Env: "test", Service: "orders", Broker: BrokerConfig{Driver: tc.driver, Endpoints: []string{"b:1"}, DriverOptions: options}}
		client, err := New(context.Background(), cfg, WithDriver(d))
		if !tc.valid {
			require.ErrorContains(t, err, "brokerkit: unknown broker."+tc.key)
			require.Empty(t, d.opens(), tc.key)
			continue
		}
		require.NoError(t, err, tc.key)
		require.Equal(t, options, d.opens()[0].DriverOptions)
		require.NoError(t, client.Close(context.Background()))
	}
}

// TestCustomDriverNeedsNoCoreChange runs a driver the core has never heard of, whose consumer lacks
// the optional Pauser, with every optional capability turned off by WithStrictPortability.
func TestCustomDriverNeedsNoCoreChange(t *testing.T) {
	t.Parallel()
	_, err := loadTestConfig(t, "{driver: custom}", "")
	require.ErrorContains(t, err, `broker.driver "custom" is unsupported`, "LoadConfig has no driver to match the name")

	consumer := struct{ driver.Consumer }{newStubConsumer()}
	require.NotImplements(t, (*driver.Pauser)(nil), consumer)
	opened := make(chan struct{})
	conn := &stubConn{
		caps: driver.Capabilities{NativeDeliveryCount: true, LagQueryable: true},
		onConsume: func(context.Context, driver.ConsumerConfig) (driver.Consumer, error) {
			close(opened)
			return consumer, nil
		},
	}
	cfg := Config{Env: "test", Service: "orders", Broker: BrokerConfig{Driver: "custom"}}
	client, err := New(context.Background(), cfg, WithDriver(&stubDriver{name: "custom", conn: conn}), WithStrictPortability())
	require.NoError(t, err)
	require.Equal(t, driver.Capabilities{}, client.effective)
	runner, err := client.Subscribe(context.Background(), Subscription{
		Name: "custom-worker", Topics: []string{"orders.created"},
		Handlers: map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error { return nil })},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	waitSignal(t, opened, 5*time.Second, "consumer open")
	cancel()
	require.NoError(t, waitCh(t, done, 5*time.Second, "Run"))
	require.Equal(t, &driver.Capabilities{}, conn.consumers()[0].Effective)
	require.NoError(t, client.Close(context.Background()))
}

// A misspelled security key must fail the load: ignoring it would connect
// without TLS or without credentials while the file says otherwise.
func TestLoadConfigChecksNestedBrokerKeys(t *testing.T) {
	for name, tc := range map[string]struct {
		broker  string
		wantErr string
		wantTLS driver.TLSConfig
	}{
		"misspelled tls key":         {broker: "tls: {enable: true}", wantErr: `broker.tls: brokerkit: unknown key "enable"`},
		"misspelled skip verify key": {broker: "tls: {enabled: true, insecureSkipVerfy: true}", wantErr: `unknown key "insecureSkipVerfy"`},
		"misspelled sasl key":        {broker: "sasl: {mechansim: plain}", wantErr: `broker.sasl: brokerkit: unknown key "mechansim"`},
		"misspelled key via alias":   {broker: "kafka: &shared {enable: \"true\"}\n    tls: *shared", wantErr: `unknown key "enable"`},
		"every tls key":              {broker: "tls: {enabled: true, caFile: a, certFile: b, keyFile: c, serverName: d, insecureSkipVerify: true}", wantTLS: driver.TLSConfig{Enabled: true, CAFile: "a", CertFile: "b", KeyFile: "c", ServerName: "d", InsecureSkipVerify: true}},
		"empty blocks":               {broker: "tls:\n    sasl:"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := loadTestConfig(t, "\n    driver: kafka\n    endpoints: [\"localhost:9092\"]\n    "+tc.broker, "")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantTLS, cfg.Broker.TLS)
		})
	}
}

func TestLoadConfigResolvesAliasedEnums(t *testing.T) {
	cfg, err := loadTestConfig(t, "{driver: inmem}", "subscriptions:\n    a: {topics: [a], mode: &mode orderedByKey}\n    b: {topics: [b], mode: *mode}")
	require.NoError(t, err)
	require.Equal(t, OrderedByKey, cfg.Subscriptions["b"].Mode)
}
