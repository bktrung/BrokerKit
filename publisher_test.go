package brokerkit

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
)

func TestPublishEntryPoint(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		source   string
		priority Priority
		want     string
	}{
		{"slash nested medium", "/prod/svc", PriorityMedium, "brokerkit.prod.orders.created.medium"},
		{"slash nested high", "/prod/svc", PriorityHigh, "brokerkit.prod.orders.created.high"},
		{"slash nested low", "/prod/svc", PriorityLow, "brokerkit.prod.orders.created.low"},
		{"slash nested invalid", "/prod/svc", Priority(99), "brokerkit.prod.orders.created.invalid"},
		{"nested medium", "prod/svc", PriorityMedium, "brokerkit.prod.orders.created.medium"},
		{"nested high", "prod/svc", PriorityHigh, "brokerkit.prod.orders.created.high"},
		{"nested low", "prod/svc", PriorityLow, "brokerkit.prod.orders.created.low"},
		{"nested invalid", "prod/svc", Priority(99), "brokerkit.prod.orders.created.invalid"},
		{"slash environment medium", "/prod", PriorityMedium, "brokerkit.prod.orders.created.medium"},
		{"slash environment high", "/prod", PriorityHigh, "brokerkit.prod.orders.created.high"},
		{"slash environment low", "/prod", PriorityLow, "brokerkit.prod.orders.created.low"},
		{"slash environment invalid", "/prod", Priority(99), "brokerkit.prod.orders.created.invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, publishEntryPoint(tc.source, "orders.created", tc.priority))
		})
	}
}

func TestPublishEntryPointAllocations(t *testing.T) {
	allocs := testing.AllocsPerRun(100, func() { _ = publishEntryPoint("/prod/svc", "orders.created", PriorityHigh) })
	require.LessOrEqual(t, allocs, float64(1))
}

func TestPublishRejectsBodyExceedingCodecLimit(t *testing.T) {
	t.Parallel()
	producer := &recordingProducer{}
	client := newPublishClient(t, producer)
	client.config.Codec.MaxBodyBytes = 10
	_, err := client.Publisher().Publish(context.Background(), "orders.created", strings.Repeat("x", 100))
	require.ErrorContains(t, err, "codec.maxBodyBytes")
	producer.mu.Lock()
	defer producer.mu.Unlock()
	require.Empty(t, producer.messages)
}

// TestRetrySuccessorIgnoresCodecBodyLimit pins that the limit applies to caller publishes only. On
// a retry copy it would lose a message the broker already accepted.
func TestRetrySuccessorIgnoresCodecBodyLimit(t *testing.T) {
	producer := &dispatchProducer{}
	client, runner := newRetryBridgeRunner(t, producer, "orders.retry.created")
	defer func() { _ = client.Close(context.Background()) }()
	client.config.Codec.MaxBodyBytes = 4
	env := Envelope{SpecVersion: "1.0", ID: "oversized-retry", Source: "/test/orders", Type: "orders.retry.created.v1", Priority: PriorityHigh, Attempt: 1}
	headers, err := env.EncodeHeaders(CoreMaxHeaderBytes)
	require.NoError(t, err)
	body := []byte(`{"large":"payload-well-over-the-configured-limit"}`)
	msg := driver.InboundMessage{Destination: publishEntryPoint("/test/orders", topicFor(env.Type), env.Priority), Headers: headerSlice(headers), Body: body, Settle: &dispatchSettler{}}
	require.True(t, retryAndSettle(runner, context.Background(), msg, env, errors.New("temporary"), &deliveryState{}))
	require.Len(t, producer.messages, 1)
	require.Len(t, producer.messages[0].Body, len(body))
}

func TestPublishRejectsOversizedHeadersBeforeDriverPublish(t *testing.T) {
	producer := &stubProducer{}
	obs := &stubObserver{}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{conn: &stubConn{producer: producer}}), WithObserver(obs))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	_, err = client.Publisher().Publish(context.Background(), "orders.created", "payload", WithIdempotencyKey(strings.Repeat("x", CoreMaxHeaderBytes)))
	require.ErrorIs(t, err, ErrEnvelopeTooLarge)
	require.Empty(t, producer.published())
	built := obs.finishesOf(ObserverMessageBuilt)
	require.Len(t, built, 1)
	require.Equal(t, ObserverOutcomeError, built[0].Outcome)
	require.Equal(t, ErrorClassOther, built[0].ErrorClass)
}

func TestPublishPriorityReachesDriver(t *testing.T) {
	producer := &recordingProducer{}
	client := newPublishClient(t, producer)
	for _, tc := range []struct {
		name     string
		priority Priority
	}{
		{"high", PriorityHigh},
		{"medium", PriorityMedium},
		{"low", PriorityLow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload", WithPriority(tc.priority))
			require.NoError(t, err)
			producer.mu.Lock()
			msgs := append([]driver.OutboundMessage(nil), producer.messages...)
			producer.mu.Unlock()
			require.Len(t, msgs, 1)
			require.True(t, strings.HasSuffix(msgs[0].Destination, ".orders.created."+tc.name), msgs[0].Destination)
		})
	}
}

// blockingCodec holds a publish inside encoding: it is admitted and has not reached the driver.
type blockingCodec struct {
	encodeStarted     chan struct{}
	encodeStartedOnce chan struct{}
	encodeRelease     chan struct{}
}

func (blockingCodec) Name() string        { return "json" }
func (blockingCodec) ContentType() string { return "application/json" }
func (c blockingCodec) Encode(v any) ([]byte, error) {
	select {
	case <-c.encodeStartedOnce:
	default:
		close(c.encodeStartedOnce)
		close(c.encodeStarted)
	}
	<-c.encodeRelease
	return json.Marshal(v)
}
func (blockingCodec) Decode(data []byte, v any) error { return json.Unmarshal(data, v) }

// TestCloseWaitsForPublishStillEncoding pins that a publish counts as in flight from its admission.
// Otherwise Close sees an idle client and closes the connection under it.
func TestCloseWaitsForPublishStillEncoding(t *testing.T) {
	t.Parallel()
	producer := &stubProducer{}
	conn := &stubConn{producer: producer}
	cf := blockingCodec{encodeStarted: make(chan struct{}), encodeStartedOnce: make(chan struct{}), encodeRelease: make(chan struct{})}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{conn: conn}), WithCodec(cf))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	publishDone := make(chan error, 1)
	go func() {
		_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
		publishDone <- err
	}()
	waitSignal(t, cf.encodeStarted, time.Second, "encode start")
	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close(context.Background()) }()
	closeSignal := make(chan struct{})
	go func() {
		err := <-closeDone
		if err != nil {
			t.Errorf("Close() = %v", err)
		}
		close(closeSignal)
	}()
	requireNoSignal(t, closeSignal, 50*time.Millisecond, "Close returned while publish was still encoding")
	require.Equal(t, 0, conn.closes())
	close(cf.encodeRelease)
	require.NoError(t, waitCh(t, publishDone, time.Second, "publish"))
	waitSignal(t, closeSignal, time.Second, "close")
	require.Len(t, producer.published(), 1)
}
