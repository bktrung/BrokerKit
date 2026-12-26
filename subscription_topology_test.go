package brokerkit

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
)

func destinationNames(destinations []driver.DestinationSpec) []string {
	var names []string
	for _, destination := range destinations {
		names = append(names, destination.Name)
	}
	return names
}

// TestSubscriptionTopologySpecs writes out what is declared for one subscription. Every list is in
// the order the core declares it, and nothing else is declared: in particular no Scope, because an
// orphan scan costs broker calls and the core reads no result.
func TestSubscriptionTopologySpecs(t *testing.T) {
	const topic = "brokerkit.prod.order.created."
	for _, tc := range []struct {
		name   string
		caps   driver.Capabilities
		mode   Mode
		mains  []string // for high and medium priority
		fanout bool
	}{
		{"consume", driver.Capabilities{Fanout: driver.FanoutAtConsume}, Unordered, []string{topic + "high", topic + "medium"}, false},
		{"consume with native DLQ", driver.Capabilities{Fanout: driver.FanoutAtConsume, NativeDLQ: true}, OrderedByKey, []string{topic + "high", topic + "medium"}, false},
		{"publish", driver.Capabilities{Fanout: driver.FanoutAtPublish}, OrderedByKey, []string{topic + "order-worker.high", topic + "order-worker.medium"}, true},
		{"publish with native DLQ", driver.Capabilities{Fanout: driver.FanoutAtPublish, NativeDLQ: true}, Unordered, []string{topic + "order-worker.high", topic + "order-worker.medium"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sub := Subscription{
				Name: "order-worker", Topics: []string{"order.created"}, Mode: tc.mode,
				Priorities: []Priority{PriorityHigh, PriorityMedium},
				Retry:      RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second, 5 * time.Second}},
			}
			// The backstop receives what the broker dead-lettered on its own delivery counter. A
			// broker that cannot do that must not be asked for the queue: it would never fill.
			var route *driver.Route
			limit := 0
			if tc.caps.NativeDLQ {
				route, limit = &driver.Route{Key: topic + "dlq.order-worker.backstop"}, 8
			}
			consumed := func(name string, kind driver.DestKind, delay time.Duration) driver.DestinationSpec {
				return driver.DestinationSpec{Name: name, Kind: kind, Durable: true, Delay: delay, DeadLetter: route, DeliveryLimit: limit, SingleActiveConsumer: tc.mode == OrderedByKey}
			}
			lanes := []driver.DestinationSpec{
				consumed(tc.mains[0], driver.DestMain, 0),
				consumed(tc.mains[1], driver.DestMain, 0),
				consumed(topic+"order-worker.high.retry.1", driver.DestRetry, time.Second),
				consumed(topic+"order-worker.high.retry.2", driver.DestRetry, 5*time.Second),
				consumed(topic+"order-worker.medium.retry.1", driver.DestRetry, time.Second),
				consumed(topic+"order-worker.medium.retry.2", driver.DestRetry, 5*time.Second),
			}
			var planned []string
			for destination := range newConsumePlan(&Runner{client: &Client{}, subscription: sub}, tc.caps, "/prod/orders").byDestination {
				planned = append(planned, destination)
			}
			require.ElementsMatch(t, destinationNames(lanes), planned, "consumed destinations")

			want := append(lanes,
				driver.DestinationSpec{Name: topic + "dlq.order-worker", Kind: driver.DestDLQ, Durable: true},
				driver.DestinationSpec{Name: "brokerkit.prod.unknown.dlq.order-worker", Kind: driver.DestDLQ, Durable: true})
			if tc.caps.NativeDLQ {
				want = append(want, driver.DestinationSpec{Name: topic + "dlq.order-worker.backstop", Kind: driver.DestBackstopDLQ, Durable: true})
			}
			spec := subscriptionTopologySpecs(tc.caps, "/prod/orders", sub)
			require.ElementsMatch(t, want, spec.Destinations)
			require.IsIncreasing(t, destinationNames(spec.Destinations))

			wantSpec := driver.TopologySpec{Effective: tc.caps, Destinations: spec.Destinations}
			if tc.fanout {
				wantSpec.Exchanges = []driver.ExchangeSpec{{Name: topic + "high", Kind: "fanout", Durable: true}, {Name: topic + "medium", Kind: "fanout", Durable: true}}
				wantSpec.Bindings = []driver.BindingSpec{{Source: topic + "high", Destination: tc.mains[0]}, {Source: topic + "medium", Destination: tc.mains[1]}}
			}
			require.Equal(t, wantSpec, spec)
		})
	}
}

// newTopologyClient returns a client on conn. Its config declares topology for the high and medium
// priorities.
func newTopologyClient(t *testing.T, conn *stubConn, policy TopologyPolicy, opts ...Option) *Client {
	t.Helper()
	cfg := testClientConfig(t)
	cfg.Topology = TopologyConfig{Policy: policy, Priorities: []Priority{PriorityHigh, PriorityMedium}}
	conn.caps.MaxHeaderBytes = CoreMaxHeaderBytes
	conn.Admin() // creates the admin the test reads its calls from
	client, err := New(context.Background(), cfg, append([]Option{WithDriver(&stubDriver{conn: conn})}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close(context.Background())) })
	return client
}

func openTopologyTestConsumer(t *testing.T, client *Client) {
	t.Helper()
	runner := &Runner{client: client, subscription: Subscription{Name: "orders-worker", Topics: []string{"orders.created"}, Prefetch: 1, Priorities: []Priority{PriorityMedium}, Retry: RetryConfig{MaxAttempts: 1}}}
	consumer, err := openRunnerConsumerForTest(runner, context.Background())
	require.NoError(t, err)
	require.NoError(t, consumer.Stop(context.Background()))
}

func TestTopologyPolicyReachesTheDriver(t *testing.T) {
	for _, tc := range []struct {
		name          string
		configured    TopologyPolicy
		opts          []Option
		want          TopologyPolicy
		publisherCall int
	}{
		{"declare", TopologyDeclare, nil, TopologyDeclare, 1},
		{"verify", TopologyVerify, nil, TopologyVerify, 1},
		// A consumer calls the admin under every policy. Under none the driver does no broker work,
		// but the spec is how it learns a retry tier's delay. A publisher has no use for that.
		{"none", TopologyNone, nil, TopologyNone, 0},
		{"option wins", TopologyDeclare, []Option{WithTopology(TopologyNone)}, TopologyNone, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := &stubConn{}
			client := newTopologyClient(t, conn, tc.configured, append(tc.opts, WithPublishTopics("orders.created"))...)
			require.Equal(t, tc.want, client.config.Topology.Policy)
			require.Len(t, conn.admin.ensureCalls, tc.publisherCall)
			openTopologyTestConsumer(t, client)
			require.Len(t, conn.admin.ensureCalls, tc.publisherCall+1)
			for _, spec := range conn.admin.ensureCalls {
				require.Equal(t, tc.want, spec.Policy)
			}
		})
	}
}

func TestProductionChecksTheEffectiveTopologyPolicy(t *testing.T) {
	cfg := testClientConfig(t)
	cfg.Env = "prod"
	cfg.Topology.Policy = TopologyVerify
	_, err := New(context.Background(), cfg, WithDriver(&stubDriver{}), WithTopology(TopologyDeclare))
	require.ErrorContains(t, err, "topology.policy must not be declare in prod")

	cfg.Topology.Policy = TopologyDeclare
	client, err := New(context.Background(), cfg, WithDriver(&stubDriver{}), WithTopology(TopologyVerify))
	require.NoError(t, err)
	require.Equal(t, TopologyVerify, client.config.Topology.Policy)
	require.NoError(t, client.Close(context.Background()))
}

func TestConsumerTopologyErrorsWithoutAdmin(t *testing.T) {
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}, consumer: newDispatchConsumer()}}))
	require.NoError(t, err)
	defer func() { _ = client.Close(context.Background()) }()
	runner := &Runner{client: client, subscription: Subscription{Name: "orders", Topics: []string{"orders.created"}, Prefetch: 1, Priorities: []Priority{PriorityMedium}, Retry: RetryConfig{MaxAttempts: 1}}}
	_, err = openRunnerConsumerForTest(runner, context.Background())
	require.ErrorContains(t, err, "requires driver admin")
}

func TestTopologyPolicyYAML(t *testing.T) {
	t.Parallel()
	load := func(topology string) (Config, error) {
		return LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  topology:\n    "+topology+"\n"))
	}
	for name, want := range map[string]TopologyPolicy{"declare": TopologyDeclare, "verify": TopologyVerify, "none": TopologyNone} {
		cfg, err := load("policy: " + name)
		require.NoError(t, err, name)
		require.Equal(t, want, cfg.Topology.Policy, name)
	}
	_, err := load("policy: bogus")
	require.ErrorContains(t, err, `unsupported topology policy "bogus"`)
	_, err = load("autoCreate: true")
	require.ErrorContains(t, err, `unknown key "autoCreate"`)
	_, err = LoadConfig(writeConfig(t, "brokerkit:\n  env: prod\n  service: orders\n  broker:\n    driver: kafka\n    endpoints: [localhost:19092]\n  topology:\n    policy: declare\n"))
	require.ErrorContains(t, err, "topology.policy must not be declare in prod")
}

func TestPublishTopicsOptionRejectsEmptyAndDuplicate(t *testing.T) {
	const emptyErr = "brokerkit: WithPublishTopics topic must not be empty or whitespace-only"
	require.EqualError(t, WithPublishTopics("orders.created", "")(&clientOptions{}), emptyErr)
	require.EqualError(t, WithPublishTopics(" ")(&clientOptions{}), emptyErr)
	require.ErrorContains(t, WithPublishTopics("orders.created", "orders.created")(&clientOptions{}), "WithPublishTopics")
	// Two versions of one event share a topic, also over two options.
	for _, first := range []string{"orders.created", "orders.created.v1"} {
		var options clientOptions
		require.NoError(t, WithPublishTopics(first)(&options))
		require.Error(t, WithPublishTopics("orders.created")(&options), "after %s", first)
	}
}

// TestVersionedTopicUsesDeclaredDestinations pins that the topic list, a publish, and both
// topology specs strip an event version the same way. Otherwise a publish goes to a destination
// nobody declared.
func TestVersionedTopicUsesDeclaredDestinations(t *testing.T) {
	const topic, destination = "orders.created.v1", "brokerkit.test.orders.created.medium"
	conn := &stubConn{producer: &stubProducer{}}
	client := newTopologyClient(t, conn, TopologyDeclare, WithPublishTopics(topic))
	for _, opts := range [][]PublishOption{nil, {WithTopic(topic)}} {
		_, err := client.Publisher().Publish(context.Background(), topic, "payload", opts...)
		require.NoError(t, err)
	}
	_, err := client.Publisher().Publish(context.Background(), "payments.created.v1", "payload")
	require.ErrorContains(t, err, "payments.created")
	require.ErrorContains(t, err, "WithPublishTopics")

	published := conn.producer.published()
	require.Len(t, published, 2, "a topic outside the list must not reach the driver")
	for _, batch := range published {
		require.Equal(t, destination, batch[0].Destination)
	}
	require.Contains(t, destinationNames(conn.admin.ensureCalls[0].Destinations), destination)
	sub := Subscription{Name: "orders-worker", Topics: []string{topic}, Priorities: []Priority{PriorityMedium}, Retry: RetryConfig{MaxAttempts: 1}}
	require.Contains(t, destinationNames(subscriptionTopologySpecs(client.effective, client.source, sub).Destinations), destination)
}

func TestPublisherTopologyHasOnlyEntryPoints(t *testing.T) {
	const high, medium = "brokerkit.test.orders.created.high", "brokerkit.test.orders.created.medium"
	for _, mode := range []driver.FanoutMode{driver.FanoutAtPublish, driver.FanoutAtConsume} {
		conn := &stubConn{caps: driver.Capabilities{Fanout: mode}}
		client := newTopologyClient(t, conn, TopologyDeclare, WithPublishTopics("orders.created"))
		want := driver.TopologySpec{Policy: TopologyDeclare, Effective: client.effective}
		if mode == driver.FanoutAtPublish {
			want.Exchanges = []driver.ExchangeSpec{{Name: high, Kind: "fanout", Durable: true}, {Name: medium, Kind: "fanout", Durable: true}}
		} else {
			want.Destinations = []driver.DestinationSpec{{Name: high, Kind: driver.DestMain, Durable: true}, {Name: medium, Kind: driver.DestMain, Durable: true}}
		}
		require.Equal(t, []driver.TopologySpec{want}, conn.admin.ensureCalls, "fanout mode %v", mode)
	}
}

func TestTopologyArgumentDriftWarns(t *testing.T) {
	diff := driver.TopologyDiff{Drifted: []driver.ArgumentDrift{{Name: "brokerkit.test.orders.created.medium", Argument: "x-delivery-limit", Want: "5", Got: "3"}}}
	admin := &stubAdmin{onEnsureTopology: func(context.Context, driver.TopologySpec) (driver.TopologyDiff, error) { return diff, nil }}
	var logs logSink
	client := newTopologyClient(t, &stubConn{admin: admin}, TopologyDeclare, WithPublishTopics("orders.created"), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	const warning = `msg="brokerkit topology argument drift" destination=brokerkit.test.orders.created.medium argument=x-delivery-limit want=5 got=3`
	require.Equal(t, 1, strings.Count(logs.String(), warning), "publisher: %s", logs.String())
	openTopologyTestConsumer(t, client)
	require.Equal(t, 2, strings.Count(logs.String(), warning), "consumer: %s", logs.String())
}
