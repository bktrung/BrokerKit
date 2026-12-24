package kafkastress

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/drivers/kafka"
)

// TestClientReplacesAProducerThatFailedForGood refuses one producer ID request with an error the Kafka
// client never retries. Every later publish through that client fails, although the broker is healthy,
// so BrokerKit has to replace it.
func TestClientReplacesAProducerThatFailedForGood(t *testing.T) {
	b := newBroker(t, newLedger(scopeRecord, drainBound), 1, false, "brokerkit.test.orders.medium")
	b.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.InitProducerID}, Err: kerr.UnknownServerError, Count: 1})
	log := &syncLog{}
	client, err := brokerkit.New(context.Background(), brokerkit.Config{
		Env: "test", Service: "billing", InstanceID: "publisher",
		Broker:   brokerkit.BrokerConfig{Driver: "kafka", Endpoints: b.ListenAddrs(), ConnectTimeout: 5 * time.Second},
		Topology: brokerkit.TopologyConfig{Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}},
		Codec:    brokerkit.CodecConfig{Default: "json"},
	}, brokerkit.WithDriver(kafka.Driver{}), brokerkit.WithTopology(brokerkit.TopologyNone),
		brokerkit.WithLogger(slog.New(slog.NewTextHandler(log, nil))))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close(context.Background()) }()
	publish := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, err := client.Publisher().Publish(ctx, "orders.v1", "body", brokerkit.WithTopic("orders"), brokerkit.WithKey("same"))
		return err
	}
	if err := publish(); err == nil {
		t.Fatal("the first publish succeeded, so the producer ID request was not refused")
	}
	deadline := time.Now().Add(15 * time.Second)
	for err = publish(); err != nil; err = publish() {
		if time.Now().After(deadline) {
			t.Fatalf("the client never published again: %v; health: %v", err, client.Health(context.Background()))
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !strings.Contains(log.String(), "reconnect started") {
		t.Fatal("publishing recovered without a reconnect")
	}
}
