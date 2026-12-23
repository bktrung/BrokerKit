package brokerkit

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestTopologyPolicyDerivesFromOptionAndConfig(t *testing.T) {
	cases := []struct {
		name     string
		policy   TopologyPolicy
		option   TopologyPolicy
		supplied bool
		want     TopologyPolicy
	}{
		{"option wins", TopologyDeclare, TopologyNone, true, TopologyNone},
		{"declare", TopologyDeclare, TopologyDeclare, false, TopologyDeclare},
		{"verify", TopologyVerify, TopologyDeclare, false, TopologyVerify},
		{"none", TopologyNone, TopologyDeclare, false, TopologyNone},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			cfg := testClientConfig(t)
			cfg.Topology.Policy = test.policy
			testDriver := &topologyTestDriver{conn: &topologyTestConn{
				testConn: &testConn{caps: driver.Capabilities{MaxHeaderBytes: CoreMaxHeaderBytes}},
				admin:    &topologyRecordingAdmin{},
			}}
			opts := []Option{WithDriver(testDriver)}
			if test.supplied {
				opts = append(opts, WithTopology(test.option))
			}
			client, err := New(context.Background(), cfg, opts...)
			require.NoError(t, err)
			require.Equal(t, test.want, client.config.Topology.Policy)
			require.NoError(t, client.Close(context.Background()))
		})
	}
}

func TestProductionChecksTheEffectiveTopologyPolicy(t *testing.T) {
	cases := []struct {
		name    string
		policy  TopologyPolicy
		option  TopologyPolicy
		wantErr string
	}{
		{"option cannot select declare", TopologyVerify, TopologyDeclare, "topology.policy must not be declare in prod"},
		{"option replaces declare", TopologyDeclare, TopologyVerify, ""},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			cfg := testClientConfig(t)
			cfg.Env = "prod"
			cfg.Topology.Policy = test.policy
			conn := &topologyTestConn{
				testConn: &testConn{caps: driver.Capabilities{MaxHeaderBytes: CoreMaxHeaderBytes}},
				admin:    &topologyRecordingAdmin{},
			}
			client, err := New(context.Background(), cfg, WithDriver(&topologyTestDriver{conn: conn}), WithTopology(test.option))
			if test.wantErr != "" {
				require.ErrorContains(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.option, client.config.Topology.Policy)
			require.NoError(t, client.Close(context.Background()))
		})
	}
}

func TestPublisherTopologyPolicyUsesDerivedConfig(t *testing.T) {
	cases := []struct {
		name       string
		policy     TopologyPolicy
		wantSpecs  int
		wantPolicy TopologyPolicy
	}{
		{"none", TopologyNone, 0, TopologyNone},
		{"verify", TopologyVerify, 1, TopologyVerify},
		{"declare", TopologyDeclare, 1, TopologyDeclare},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			admin := &topologyRecordingAdmin{}
			conn := &topologyTestConn{
				testConn: &testConn{caps: driver.Capabilities{MaxHeaderBytes: CoreMaxHeaderBytes}},
				admin:    admin,
			}
			cfg := testClientConfig(t)
			cfg.Topology.Policy = test.policy
			client, err := New(context.Background(), cfg,
				WithDriver(&topologyTestDriver{conn: conn}),
				WithPublishTopics("orders.created"),
			)
			require.NoError(t, err)
			require.NoError(t, client.Close(context.Background()))

			specs := admin.snapshot()
			require.Len(t, specs, test.wantSpecs)
			if test.wantSpecs != 0 {
				require.Equal(t, test.wantPolicy, specs[0].Policy)
			}
		})
	}
}

func TestConsumerTopologyPolicyUsesDerivedConfig(t *testing.T) {
	cases := []struct {
		name       string
		policy     TopologyPolicy
		wantSpecs  int
		wantPolicy TopologyPolicy
	}{
		// The consumer path ensures topology under every policy. Under
		// TopologyNone the call still arrives: it does no broker work, but it
		// is how a retry tier's delay reaches the consumer, which the publisher
		// table above has no use for and where the row stays at 0.
		{"none", TopologyNone, 1, TopologyNone},
		{"verify", TopologyVerify, 1, TopologyVerify},
		{"declare", TopologyDeclare, 1, TopologyDeclare},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			admin := &topologyRecordingAdmin{called: make(chan struct{}, 1)}
			conn := &topologyTestConn{
				testConn:       &testConn{caps: driver.Capabilities{MaxHeaderBytes: CoreMaxHeaderBytes}},
				admin:          admin,
				consumer:       newDispatchConsumer(),
				consumerOpened: make(chan struct{}, 1),
			}
			cfg := testClientConfig(t)
			cfg.Topology.Policy = test.policy
			client, err := New(context.Background(), cfg, WithDriver(&topologyTestDriver{conn: conn}))
			require.NoError(t, err)
			runner, err := client.Subscribe(context.Background(), topologyTestSubscription())
			require.NoError(t, err)

			runCtx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- runner.Run(runCtx) }()
			if test.wantSpecs == 0 {
				select {
				case <-conn.consumerOpened:
				case <-clock.NewReal().Timer(time.Second).C:
					t.Fatal("consumer did not open")
				}
			} else {
				select {
				case <-admin.called:
				case <-clock.NewReal().Timer(time.Second).C:
					t.Fatal("topology was not ensured")
				}
			}
			cancel()
			require.NoError(t, <-done)
			require.NoError(t, client.Close(context.Background()))

			specs := admin.snapshot()
			require.Len(t, specs, test.wantSpecs)
			if test.wantSpecs != 0 {
				require.Equal(t, test.wantPolicy, specs[0].Policy)
			}
		})
	}
}

func TestConsumerTopologyErrorsWithoutAdmin(t *testing.T) {
	cfg := testClientConfig(t) // Policy = TopologyDeclare
	consumer := newDispatchConsumer()
	client, err := New(context.Background(), cfg,
		WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}, consumer: consumer}}))
	require.NoError(t, err)
	defer func() { _ = client.Close(context.Background()) }()

	runner := &Runner{
		client: client,
		subscription: Subscription{
			Name:       "orders",
			Topics:     []string{"orders.created"},
			Prefetch:   1,
			Priorities: []Priority{PriorityMedium},
			Retry:      RetryConfig{MaxAttempts: 1},
		},
	}
	_, err = openRunnerConsumerForTest(runner, context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "requires driver admin")
}

func topologyTestSubscription() Subscription {
	return Subscription{
		Name:           "orders-worker",
		Topics:         []string{"orders.created"},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []Priority{PriorityMedium},
		Retry:          RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Second,
	}
}

func TestTopologyPolicyYAMLDecodingAndProdGuard(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		policy string
		want   TopologyPolicy
	}{
		{"declare", "declare", TopologyDeclare},
		{"verify", "verify", TopologyVerify},
		{"none", "none", TopologyNone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  topology:\n    policy: "+tc.policy+"\n"))
			require.NoError(t, err)
			require.Equal(t, tc.want, cfg.Topology.Policy)
		})
	}
	_, err := LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  topology:\n    policy: bogus\n"))
	require.ErrorContains(t, err, `unsupported topology policy "bogus"`)

	_, err = LoadConfig(writeConfig(t, "brokerkit:\n  env: test\n  service: orders\n  broker:\n    driver: inmem\n  topology:\n    autoCreate: true\n"))
	require.ErrorContains(t, err, `unknown key "autoCreate"`)

	_, err = LoadConfig(writeConfig(t, "brokerkit:\n  env: prod\n  service: orders\n  broker:\n    driver: kafka\n    endpoints: [localhost:19092]\n  topology:\n    policy: declare\n"))
	require.ErrorContains(t, err, "topology.policy must not be declare in prod")
}
