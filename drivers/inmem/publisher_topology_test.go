package inmem

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestPublisherOnlyClientReachesSeparateSubscriber(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := publisherTopologyTestConfig()
	shared := NewShared()
	publisher, err := brokerkit.New(ctx, cfg, brokerkit.WithDriver(shared), brokerkit.WithPublishTopics("orders.created"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = publisher.Close(context.Background()) })

	subscriber, err := brokerkit.New(ctx, cfg, brokerkit.WithDriver(shared), brokerkit.WithTopology(brokerkit.TopologyNone))
	require.NoError(t, err)
	t.Cleanup(func() { _ = subscriber.Close(context.Background()) })

	handled := make(chan struct{})
	var handledOnce sync.Once
	runner, err := subscriber.Subscribe(ctx, brokerkit.Subscription{
		Name:        "orders-worker",
		Topics:      []string{"orders.created"},
		Concurrency: 1,
		Prefetch:    1,
		Priorities:  []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:       brokerkit.RetryConfig{MaxAttempts: 1},
		Handlers: map[string]brokerkit.Handler{
			"orders.created.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				handledOnce.Do(func() { close(handled) })
				return nil
			}),
		},
	})
	require.NoError(t, err)

	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()

	_, err = publisher.Publisher().Publish(ctx, "orders.created.v1", map[string]string{"id": "o1"})
	require.NoError(t, err)
	timer := clock.NewReal().Timer(2 * time.Second)
	select {
	case <-handled:
	case <-timer.C:
		t.Fatal("separate subscriber did not receive publisher-only message")
	}

	require.NoError(t, publisher.Close(context.Background()))
	require.NoError(t, subscriber.Health(context.Background()))
	cancel()
	timer = clock.NewReal().Timer(2 * time.Second)
	select {
	case <-runDone:
	case <-timer.C:
		t.Fatal("subscriber runner did not stop")
	}
}

func publisherTopologyTestConfig() brokerkit.Config {
	return brokerkit.Config{
		Env:        "test",
		Service:    "orders",
		InstanceID: "publisher-topology-test",
		Broker: brokerkit.BrokerConfig{
			Driver:          "inmem",
			ConnectTimeout:  30 * time.Second,
			DefaultPrefetch: 64,
		},
		Topology: brokerkit.TopologyConfig{
			AutoCreate:    true,
			VerifyOnStart: true,
			Priorities:    []brokerkit.Priority{brokerkit.PriorityMedium},
		},
		Codec: brokerkit.CodecConfig{
			Default:        "json",
			MaxHeaderBytes: brokerkit.CoreMaxHeaderBytes,
			MaxBodyBytes:   1 << 20,
		},
		Lifecycle: brokerkit.LifecycleConfig{
			DrainTimeout:          time.Minute,
			HandlerGrace:          5 * time.Second,
			CloseTimeout:          10 * time.Second,
			RebalanceDrainTimeout: 25 * time.Second,
		},
		Subscriptions: map[string]brokerkit.SubscriptionConfig{},
	}
}
