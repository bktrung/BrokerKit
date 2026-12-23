package brokerkit

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
)

func TestPublishTopicsOptionRejectsEmptyAndDuplicate(t *testing.T) {
	for name, option := range map[string]Option{
		"empty":      WithPublishTopics("orders.created", ""),
		"duplicate":  WithPublishTopics("orders.created", "orders.created"),
		"whitespace": WithPublishTopics(" "),
	} {
		t.Run(name, func(t *testing.T) {
			var options clientOptions
			err := option(&options)
			require.ErrorContains(t, err, "WithPublishTopics")
			if name == "whitespace" {
				require.EqualError(t, err, "brokerkit: WithPublishTopics topic must not be empty or whitespace-only")
			}
		})
	}
	var options clientOptions
	require.NoError(t, WithPublishTopics("orders.created")(&options))
	require.Error(t, WithPublishTopics("orders.created")(&options))
	options = clientOptions{}
	require.NoError(t, WithPublishTopics("orders.created.v1")(&options))
	require.Error(t, WithPublishTopics("orders.created")(&options))
}

func TestVersionedPublishTopicAndWhitelist(t *testing.T) {
	t.Run("uses_canonical_entry_point", func(t *testing.T) {
		producer := &recordingProducer{}
		admin := &topologyRecordingAdmin{}
		conn := &topologyTestConn{testConn: &testConn{caps: driver.Capabilities{MaxHeaderBytes: CoreMaxHeaderBytes}}, admin: admin, producer: producer}
		cfg := testClientConfig(t)
		cfg.Topology.Priorities = []Priority{PriorityMedium}
		client, err := New(context.Background(), cfg, WithDriver(&topologyTestDriver{conn: conn}), WithPublishTopics("orders.created.v1"))
		require.NoError(t, err)
		defer func() { require.NoError(t, client.Close(context.Background())) }()
		require.Len(t, admin.specs, 1)
		require.Equal(t, []string{"brokerkit.test.orders.created.medium"}, destinationNames(admin.specs[0].Destinations))
		_, err = client.Publisher().Publish(context.Background(), "orders.created.v1", map[string]string{"id": "o1"})
		require.NoError(t, err)
		producer.mu.Lock()
		require.Len(t, producer.messages, 1)
		require.Equal(t, "brokerkit.test.orders.created.medium", producer.messages[0].Destination)
		producer.mu.Unlock()
	})
	t.Run("rejects_unlisted_topic", func(t *testing.T) {
		producer := &recordingProducer{}
		conn := &topologyTestConn{testConn: &testConn{caps: driver.Capabilities{MaxHeaderBytes: CoreMaxHeaderBytes}}, admin: &topologyRecordingAdmin{}, producer: producer}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&topologyTestDriver{conn: conn}), WithPublishTopics("orders.created"))
		require.NoError(t, err)
		defer func() { require.NoError(t, client.Close(context.Background())) }()
		_, err = client.Publisher().Publish(context.Background(), "payments.created.v1", map[string]string{"id": "p1"})
		require.ErrorContains(t, err, "payments.created")
		require.ErrorContains(t, err, "WithPublishTopics")
		producer.mu.Lock()
		require.Empty(t, producer.messages)
		producer.mu.Unlock()
	})
	t.Run("with_topic_matches_derived_whitelist", func(t *testing.T) {
		conn := &topologyTestConn{testConn: &testConn{caps: driver.Capabilities{MaxHeaderBytes: CoreMaxHeaderBytes}}, admin: &topologyRecordingAdmin{}, producer: &recordingProducer{}}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&topologyTestDriver{conn: conn}), WithPublishTopics("orders.created.v1"))
		require.NoError(t, err)
		defer func() { require.NoError(t, client.Close(context.Background())) }()
		_, err = client.Publisher().Publish(context.Background(), "orders.created.v1", map[string]string{"id": "o1"}, WithTopic("orders.created.v1"))
		require.NoError(t, err)
	})
}

func TestPublisherTopologyHasOnlyEntryPoints(t *testing.T) {
	wantNames := []string{"brokerkit.test.orders.created.high", "brokerkit.test.orders.created.medium"}
	for name, caps := range map[string]driver.Capabilities{
		"publish": {Fanout: driver.FanoutAtPublish, MaxHeaderBytes: CoreMaxHeaderBytes},
		"consume": {Fanout: driver.FanoutAtConsume, MaxHeaderBytes: CoreMaxHeaderBytes},
	} {
		t.Run(name, func(t *testing.T) {
			admin := &topologyRecordingAdmin{}
			conn := &topologyTestConn{testConn: &testConn{caps: caps}, admin: admin}
			cfg := testClientConfig(t)
			cfg.Topology.Priorities = []Priority{PriorityHigh, PriorityMedium}
			client, err := New(context.Background(), cfg, WithDriver(&topologyTestDriver{conn: conn}), WithPublishTopics("orders.created"))
			require.NoError(t, err)
			require.NoError(t, client.Close(context.Background()))
			require.Len(t, admin.specs, 1)
			spec := admin.specs[0]
			require.Equal(t, TopologyDeclare, spec.Policy)
			require.Empty(t, spec.Bindings)
			require.Empty(t, spec.Scope)
			if caps.Fanout == driver.FanoutAtPublish {
				require.Equal(t, wantNames, exchangeNames(spec.Exchanges))
				require.Empty(t, spec.Destinations)
				for _, ex := range spec.Exchanges {
					require.Equal(t, "fanout", ex.Kind)
					require.True(t, ex.Durable)
				}
			} else {
				require.Empty(t, spec.Exchanges)
				require.Equal(t, wantNames, destinationNames(spec.Destinations))
				for _, d := range spec.Destinations {
					require.Equal(t, driver.DestMain, d.Kind)
					require.True(t, d.Durable)
				}
			}
		})
	}
}

func TestSubscriberTopologyPolicyControlsAdminCalls(t *testing.T) {
	for name, policy := range map[string]TopologyPolicy{"declare": TopologyDeclare, "none": TopologyNone} {
		t.Run(name, func(t *testing.T) {
			admin := &topologyRecordingAdmin{}
			conn := &topologyTestConn{testConn: &testConn{caps: driver.Capabilities{MaxHeaderBytes: CoreMaxHeaderBytes}}, admin: admin, consumer: newDispatchConsumer()}
			client, err := New(context.Background(), testClientConfig(t), WithDriver(&topologyTestDriver{conn: conn}), WithTopology(policy))
			require.NoError(t, err)
			runner := &Runner{client: client, subscription: Subscription{Name: "orders-worker", Topics: []string{"orders.created"}, Prefetch: 1, Priorities: []Priority{PriorityMedium}, Retry: RetryConfig{MaxAttempts: 1}}}
			_, err = openRunnerConsumerForTest(runner, context.Background())
			require.NoError(t, err)
			require.NoError(t, client.Close(context.Background()))
			// TopologyNone calls the admin too. The driver does no broker work under it, but the
			// spec is how it learns a retry tier's delay.
			require.Len(t, admin.specs, 1)
			require.Equal(t, policy, admin.specs[0].Policy)
		})
	}
}

func TestTopologyArgumentDriftWarns(t *testing.T) {
	diff := driver.TopologyDiff{Drifted: []driver.ArgumentDrift{{Name: "brokerkit.test.orders.created.medium", Argument: "x-delivery-limit", Want: "5", Got: "3"}}}
	t.Run("publisher", func(t *testing.T) {
		var logs logSink
		conn := &topologyTestConn{testConn: &testConn{caps: driver.Capabilities{MaxHeaderBytes: CoreMaxHeaderBytes}}, admin: &topologyRecordingAdmin{diff: diff}, producer: &recordingProducer{}}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&topologyTestDriver{conn: conn}), WithPublishTopics("orders.created"), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, client.Close(context.Background())) })
		for _, want := range []string{"brokerkit topology argument drift", "destination=brokerkit.test.orders.created.medium", "argument=x-delivery-limit", "want=5", "got=3"} {
			require.Contains(t, logs.String(), want)
		}
	})
	t.Run("subscriber", func(t *testing.T) {
		var logs logSink
		conn := &topologyTestConn{testConn: &testConn{caps: driver.Capabilities{MaxHeaderBytes: CoreMaxHeaderBytes}}, admin: &topologyRecordingAdmin{diff: diff}, consumer: newDispatchConsumer()}
		client, err := New(context.Background(), testClientConfig(t), WithDriver(&topologyTestDriver{conn: conn}), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, client.Close(context.Background())) })
		sub := topologyTestSubscription()
		sub.Prefetch = 1
		consumer, err := openRunnerConsumerForTest(&Runner{client: client, subscription: sub}, context.Background())
		require.NoError(t, err)
		require.NoError(t, consumer.Stop(context.Background()))
		for _, want := range []string{"brokerkit topology argument drift", "destination=brokerkit.test.orders.created.medium", "argument=x-delivery-limit", "want=5", "got=3"} {
			require.Contains(t, logs.String(), want)
		}
	})
}

func TestExplicitVersionedTopicMatchesDeclaredDestinations(t *testing.T) {
	const topic = "orders.created.v1"
	producer := &recordingProducer{}
	client := newPublishClient(t, producer)
	_, err := client.Publisher().Publish(context.Background(), topic, map[string]string{"id": "o1"}, WithTopic(topic))
	require.NoError(t, err)
	require.Len(t, producer.messages, 1)
	dest := producer.messages[0].Destination
	require.Contains(t, destinationNames(publisherTopologySpec(client.effective, client.source, []string{topicFor(topic)}, []Priority{PriorityMedium}).Destinations), dest)
	sub := Subscription{Name: "orders-worker", Topics: []string{topic}, Priorities: []Priority{PriorityMedium}, Retry: RetryConfig{MaxAttempts: 1}}
	require.Contains(t, destinationNames(subscriptionTopologySpecs(client.effective, client.source, sub).Destinations), dest)
}

type topologyTestDriver struct{ conn *topologyTestConn }

func (*topologyTestDriver) Name() string                        { return "topology-test" }
func (d *topologyTestDriver) Capabilities() driver.Capabilities { return d.conn.caps }
func (d *topologyTestDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	return d.conn, nil
}

type topologyTestConn struct {
	*testConn
	admin          driver.Admin
	producer       driver.Producer
	consumer       driver.Consumer
	consumerOpened chan struct{}
}

func (c *topologyTestConn) Admin() driver.Admin { return c.admin }
func (c *topologyTestConn) Producer(context.Context, driver.ProducerConfig) (driver.Producer, error) {
	if c.producer == nil {
		return nil, errors.New("test producer is not configured")
	}
	return c.producer, nil
}

func (c *topologyTestConn) Consumer(context.Context, driver.ConsumerConfig) (driver.Consumer, error) {
	if c.consumerOpened != nil {
		select {
		case c.consumerOpened <- struct{}{}:
		default:
		}
	}
	if c.consumer == nil {
		return nil, errors.New("test consumer is not configured")
	}
	return c.consumer, nil
}

type topologyRecordingAdmin struct {
	mu     sync.Mutex
	specs  []driver.TopologySpec
	called chan struct{}
	diff   driver.TopologyDiff
}

func (a *topologyRecordingAdmin) EnsureTopology(_ context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.specs = append(a.specs, spec)
	if a.called != nil {
		select {
		case a.called <- struct{}{}:
		default:
		}
	}
	return a.diff, nil
}

func (*topologyRecordingAdmin) DescribeTopology(context.Context, []string) (driver.TopologyState, error) {
	return driver.TopologyState{}, driver.ErrUnsupported
}

func (*topologyRecordingAdmin) Purge(context.Context, string) (int64, error) {
	return 0, driver.ErrUnsupported
}

func (*topologyRecordingAdmin) Prune(context.Context, []string) ([]driver.PruneResult, error) {
	return nil, driver.ErrUnsupported
}

func (a *topologyRecordingAdmin) snapshot() []driver.TopologySpec {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]driver.TopologySpec(nil), a.specs...)
}
