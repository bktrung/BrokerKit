package brokerkit

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/codec"
	"github.com/bktrung/brokerkit/driver"
)

type registryTestCodec struct {
	name, contentType string
	decodeCalls       *atomic.Int32
	reject            bool
}

func (c *registryTestCodec) Name() string {
	if c.name == "" {
		return "test-alt"
	}
	return c.name
}

func (c *registryTestCodec) ContentType() string {
	if c.contentType == "" {
		return "application/test-alt"
	}
	return c.contentType
}
func (*registryTestCodec) Encode(value any) ([]byte, error) { return (codec.JSON{}).Encode(value) }
func (c *registryTestCodec) Decode(data []byte, value any) error {
	if c.decodeCalls != nil {
		c.decodeCalls.Add(1)
	}
	if c.reject {
		return errors.New("alternate codec was selected")
	}
	return (codec.JSON{}).Decode(data, value)
}

func newCodecSelectionRunner(t *testing.T, cfg Config, opts ...Option) (*Client, *Runner, *dispatchProducer) {
	t.Helper()
	producer := &dispatchProducer{}
	client, err := New(context.Background(), cfg, append([]Option{WithDriver(&dispatchDriver{conn: &dispatchConn{producer: producer}})}, opts...)...)
	require.NoError(t, err)
	return client, &Runner{
		client: client,
		subscription: Subscription{
			Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityMedium},
			Retry: RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}}, HandlerTimeout: time.Second,
		},
	}, producer
}

func codecSelectionMessage(t *testing.T, contentType string, body []byte, settler driver.Settler) driver.InboundMessage {
	t.Helper()
	headers, err := (Envelope{SpecVersion: "1.0", ID: "codec-event", Source: "/test/orders", Type: "orders.created.v1", DataContentType: contentType, Attempt: 1}).EncodeHeaders(CoreMaxHeaderBytes)
	require.NoError(t, err)
	return driver.InboundMessage{Destination: "brokerkit.test.orders.created.medium", Headers: headerSlice(headers), Body: body, Settle: settler}
}

func TestDispatchCodecSelection(t *testing.T) {
	for _, tc := range []struct {
		name        string
		contentType string
		body        string
		wantVal     string
		marker      *registryTestCodec
		setDefault  bool
		handBuilt   bool
		wantCalls   int32
	}{
		{name: "configured_default", contentType: "", body: `{"value":"default"}`, wantVal: "default", marker: &registryTestCodec{decodeCalls: new(atomic.Int32)}, setDefault: true, wantCalls: 1},
		{name: "hand_built_uses_json", contentType: "", body: `{"value":"default"}`, wantVal: "default", handBuilt: true},
		{name: "json_remains_registered", contentType: "application/json", body: `{"value":"json"}`, wantVal: "json", marker: &registryTestCodec{decodeCalls: new(atomic.Int32), reject: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testClientConfig(t)
			if tc.handBuilt {
				cfg = Config{Env: "test", Service: "orders", Broker: BrokerConfig{Driver: "inmem"}}
				cfg.Topology.Policy = TopologyDeclare
			}
			var opts []Option
			if tc.marker != nil {
				if tc.setDefault {
					cfg.Codec.Default = tc.marker.Name()
				}
				opts = append(opts, WithCodec(tc.marker))
			}
			client, runner, _ := newCodecSelectionRunner(t, cfg, opts...)
			defer func() { _ = client.Close(context.Background()) }()
			var got struct {
				Value string `json:"value"`
			}
			var decodeErr error
			runner.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(_ context.Context, ev *Event) error { decodeErr = ev.Decode(&got); return decodeErr })}
			require.True(t, dispatchMessage(runner, context.Background(), codecSelectionMessage(t, tc.contentType, []byte(tc.body), &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{}))
			require.NoError(t, decodeErr)
			require.Equal(t, tc.wantVal, got.Value)
			if tc.marker != nil {
				require.Equal(t, tc.wantCalls, tc.marker.decodeCalls.Load())
			}
		})
	}
}

func TestUnknownContentTypeDeadLettersBeforeHandler(t *testing.T) {
	client, runner, producer := newCodecSelectionRunner(t, testClientConfig(t))
	defer func() { _ = client.Close(context.Background()) }()
	handled := false
	runner.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(context.Context, *Event) error { handled = true; return nil })}
	settler := &dispatchSettler{}
	require.True(t, dispatchMessage(runner, context.Background(), codecSelectionMessage(t, "application/unknown", []byte(`{"value":"unknown"}`), settler), &Envelope{}, new(bool), &deliveryState{}))
	require.False(t, handled)
	require.True(t, settler.acked)
	require.Len(t, producer.messages, 1)
	require.Equal(t, ReasonDecode.String(), headerValue(producer.messages[0].Headers, "brokerkitdeathreason"))
}

func TestCodecRegistrationValidation(t *testing.T) {
	t.Run("unregistered_default_rejected_before_open", func(t *testing.T) {
		cfg := testClientConfig(t)
		cfg.Codec.Default = "protobuf"
		drv := &testDriver{}
		_, err := New(context.Background(), cfg, WithDriver(drv))
		require.ErrorContains(t, err, "protobuf")
		require.False(t, drv.opened)
	})
	t.Run("empty_with_codec_rejected", func(t *testing.T) {
		_, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}}}), WithCodec())
		require.EqualError(t, err, "brokerkit: WithCodec requires at least one codec")
	})
	t.Run("duplicate_content_type_rejected", func(t *testing.T) {
		_, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}}}), WithCodec(
			&registryTestCodec{name: "first", contentType: "application/json"},
			&registryTestCodec{name: "second", contentType: "application/json"},
		))
		require.ErrorContains(t, err, "application/json")
	})
	t.Run("first_publishes_all_read", func(t *testing.T) {
		first := &registryTestCodec{name: "first", contentType: "application/first"}
		second := &registryTestCodec{name: "second", contentType: "application/second", decodeCalls: new(atomic.Int32)}
		client, runner, producer := newCodecSelectionRunner(t, testClientConfig(t), WithCodec(first, second))
		defer func() { _ = client.Close(context.Background()) }()
		_, err := client.Publisher().Publish(context.Background(), "orders.created.v1", map[string]string{"value": "published"})
		require.NoError(t, err)
		require.Len(t, producer.messages, 1)
		require.Equal(t, first.ContentType(), headerValue(producer.messages[0].Headers, "datacontenttype"))
		var got struct {
			Value string `json:"value"`
		}
		var decodeErr error
		runner.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(_ context.Context, ev *Event) error { decodeErr = ev.Decode(&got); return decodeErr })}
		require.True(t, dispatchMessage(runner, context.Background(), codecSelectionMessage(t, second.ContentType(), []byte(`{"value":"second"}`), &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{}))
		require.NoError(t, decodeErr)
		require.Equal(t, "second", got.Value)
		require.Equal(t, int32(1), second.decodeCalls.Load())
	})
}
