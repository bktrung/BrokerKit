package kafkastress

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/drivers/kafka"
)

type syncLog struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *syncLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *syncLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

// TestCancelledPublishLeavesOthersAlone cancels one publish while another caller's message for the
// same partition is on its way to a slow broker. The client library fails both, so the driver has to
// send the other one again.
func TestCancelledPublishLeavesOthersAlone(t *testing.T) {
	t.Parallel()
	b := newBroker(t, newLedger(scopeRecord, drainBound), 1, false, "brokerkit.test.orders.medium")
	b.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		b.KeepControl()
		b.SleepControl(func() { time.Sleep(500 * time.Millisecond) })
		return nil, nil, false
	})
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
	publish := func(ctx context.Context) <-chan error {
		result := make(chan error, 1)
		go func() {
			_, err := client.Publisher().Publish(ctx, "orders.v1", "body", brokerkit.WithTopic("orders"), brokerkit.WithKey("same"))
			result <- err
		}()
		return result
	}
	if err := <-publish(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancelled := publish(ctx)
	time.Sleep(100 * time.Millisecond) // on its way
	other := publish(context.Background())
	time.Sleep(100 * time.Millisecond)
	cancel()
	if err := <-cancelled; !errors.Is(err, context.Canceled) {
		t.Errorf("the cancelled publish returned %v", err)
	}
	if err := <-other; err != nil {
		t.Errorf("the other publish returned %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	if strings.Contains(log.String(), "reconnect") {
		t.Errorf("the client reconnected:\n%s", log)
	}
}
