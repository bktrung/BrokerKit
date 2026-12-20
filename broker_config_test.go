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

	"github.com/stretchr/testify/require"
)

var documentedOptionKey = regexp.MustCompile(`^broker\.(kafka|rabbitmq)\.([A-Za-z]+)$`)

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
