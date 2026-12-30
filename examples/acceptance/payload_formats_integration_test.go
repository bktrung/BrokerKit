//go:build integration

package acceptance_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/drivers/kafka"
	"github.com/bktrung/brokerkit/drivers/rabbitmq"
)

func TestPayloadFormatsOnBrokers(t *testing.T) {
	for _, spec := range []flipSpec{
		{name: "kafka", endpoint: kafkaAcceptanceEndpoint(), driver: kafka.Driver{}},
		{name: "rabbitmq", endpoint: flipEnv("BROKERKIT_RABBITMQ_ENDPOINT", "amqp://guest:guest@localhost:5672/"), driver: rabbitmq.Driver{}},
	} {
		t.Run(spec.name, func(t *testing.T) {
			suffix := filepath.Base(filepath.Dir(t.TempDir()))
			topic, subscription := "acceptance.payloads."+suffix, "acceptance-payloads-"+suffix
			cfg := kafkaAcceptanceConfig(spec.endpoint, "acceptance-payloads")
			cfg.Broker.Driver = spec.name

			conn, ctx, cancel := openFlipConn(t, t.Context(), spec, "brokerkit-payloads-dlq", flipStepTimeout)
			defer cancel()
			topology := flipTopologyFor(conn.Capabilities(), cfg.Env, topic, subscription)
			t.Cleanup(func() {
				purgeFlipDestinations(t, spec, topology.destinations)
				if conn.Capabilities().Fanout == driver.FanoutAtPublish {
					prunePayloadEntryPoints(t, spec, topology.entryPoints)
				}
			})
			// Cleanups run last in, first out: the reader closes before the purge.
			var consumer driver.Consumer
			t.Cleanup(func() {
				closeCtx, closeCancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer closeCancel()
				if consumer != nil {
					if err := consumer.Release(closeCtx); err != nil {
						t.Logf("release the dead-letter reader: %v", err)
					}
				}
				if err := conn.Close(closeCtx); err != nil {
					t.Logf("close the dead-letter connection: %v", err)
				}
			})
			runPayloadFormats(t, spec.driver, cfg, topic, subscription)

			// The callback reports the delivery that failed. Read the stored copy too.
			dlq := fmt.Sprintf("brokerkit.%s.%s.dlq.%s", cfg.Env, topic, subscription)
			var err error
			consumer, err = conn.Consumer(ctx, driver.ConsumerConfig{
				Group: subscription + "-dlq-reader", Destinations: []string{dlq}, Prefetch: 4, StartAt: driver.StartEarliest,
			})
			require.NoError(t, err)
			want := make(map[string]payloadCase)
			for _, tc := range payloadCases() {
				want[tc.eventType] = tc
			}
			for len(want) > 0 {
				select {
				case message := <-consumer.Messages():
					headers := make(map[string]string, len(message.Headers))
					for _, header := range message.Headers {
						headers[header.Key] = string(header.Value)
					}
					tc, ok := want[headers["type"]]
					require.True(t, ok, "unexpected or repeated dead letter %q", headers["type"])
					delete(want, tc.eventType)
					require.Equal(t, tc.contentType, headers["datacontenttype"], tc.eventType)
					require.Equal(t, string(tc.body), string(message.Body), tc.eventType)
					if spec.name == "kafka" {
						require.NotNil(t, message.Body, tc.eventType)
					}
					require.NoError(t, message.Settle.Ack(ctx))
				case <-time.After(30 * time.Second):
					t.Fatalf("dead letters not stored: %d missing", len(want))
				}
			}
			require.NoError(t, consumer.Drain(ctx))
			require.NoError(t, consumer.Stop(ctx))
		})
	}
}

// prunePayloadEntryPoints deletes the exchanges a run declared. They hold no
// messages, so purgeFlipDestinations skips them.
func prunePayloadEntryPoints(t *testing.T, spec flipSpec, entryPoints []string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), flipStepTimeout)
	defer cancel()
	conn, err := spec.driver.Open(ctx, driver.Config{Endpoints: []string{spec.endpoint}, ClientID: "brokerkit-payloads-cleanup", ConnectTimeout: 10 * time.Second})
	if err != nil {
		t.Logf("cleanup %s: open: %v", spec.name, err)
		return
	}
	defer func() { _ = conn.Close(ctx) }()
	if maintenance, ok := conn.Admin().(driver.Maintenance); ok {
		results, err := maintenance.Prune(ctx, entryPoints)
		if err != nil {
			t.Logf("cleanup %s: prune entry points: %v", spec.name, err)
		}
		for _, result := range results {
			// The run declares only the medium priority, so the others never existed.
			if !result.Deleted && result.Reason != "destination does not exist" {
				t.Logf("cleanup %s: kept %s: %s", spec.name, result.Name, result.Reason)
			}
		}
	}
}
