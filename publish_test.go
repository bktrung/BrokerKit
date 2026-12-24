package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
	"github.com/bktrung/brokerkit/internal/wire"
)

func waitForFakeTimer(t *testing.T, fake *clock.Fake) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for fake.NumWaiters() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("shutdown timeout timer was not registered")
		}
		runtime.Gosched()
	}
}

func TestPublishIsSynchronousUntilDurable(t *testing.T) {
	t.Parallel()
	producer := &recordingProducer{publishStarted: make(chan struct{}), publishRelease: make(chan struct{})}
	client := newPublishClient(t, producer)
	done := make(chan struct{})
	var id string
	var err error
	go func() {
		id, err = client.Publisher().Publish(context.Background(), "orders.created.v2", map[string]string{"id": "42"})
		close(done)
	}()
	waitSignal(t, producer.publishStarted, time.Second, "publish did not start")
	requireNoSignal(t, done, 50*time.Millisecond, "Publish returned before durable acknowledgement")
	close(producer.publishRelease)
	waitSignal(t, done, time.Second, "Publish did not return after durable acknowledgement")
	require.NoError(t, err)
	require.NotEmpty(t, id)
	require.Zero(t, producer.closeCalls)
	require.NoError(t, client.Close(context.Background()))
	require.Equal(t, 1, producer.closeCalls)
}

func TestPublishReusesProducerUntilClientClose(t *testing.T) {
	t.Parallel()
	producer := &recordingProducer{}
	conn := &publishConn{producer: producer, info: driver.BrokerInfo{Kind: "test", Version: "1"}}
	client := newPublishClientWithConn(t, conn)
	_, err := client.Publisher().Publish(context.Background(), "orders.created", "one")
	require.NoError(t, err)
	_, err = client.Publisher().Publish(context.Background(), "orders.created", "two")
	require.NoError(t, err)
	require.Equal(t, 1, conn.producerCalls)
	require.Zero(t, producer.closeCalls)
	require.NoError(t, client.Close(context.Background()))
	require.Equal(t, 1, producer.closeCalls)
}

func TestCloseWaitsForInFlightPublish(t *testing.T) {
	t.Parallel()
	producer := &recordingProducer{publishStarted: make(chan struct{}), publishRelease: make(chan struct{})}
	client := newPublishClient(t, producer)
	publishDone := make(chan error, 1)
	go func() {
		_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
		publishDone <- err
	}()
	waitSignal(t, producer.publishStarted, time.Second, "publish did not start")
	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close(context.Background()) }()
	select {
	case err := <-closeDone:
		t.Fatalf("Close returned before in-flight Publish completed: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(producer.publishRelease)
	require.NoError(t, waitCh(t, publishDone, time.Second, "publish"))
	require.NoError(t, waitCh(t, closeDone, time.Second, "close"))
	require.Equal(t, 1, producer.closeCalls)
}

func TestPublishRejectedWhenClientIsClosing(t *testing.T) {
	t.Parallel()
	producer := &recordingProducer{}
	client := newPublishClient(t, producer)
	setClientLifecycle(client, lifecycle.Aborted)
	_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
	require.ErrorContains(t, err, "client is closed")
	require.Empty(t, producer.messages)
	setClientLifecycle(client, lifecycle.Ready)
}

func TestPublishAttemptDuringCloseIsRefused(t *testing.T) {
	t.Parallel()
	producer := &recordingProducer{closeStarted: make(chan struct{}), closeRelease: make(chan struct{})}
	client := newPublishClient(t, producer)
	var release sync.Once
	releaseClose := func() { release.Do(func() { close(producer.closeRelease) }) }
	t.Cleanup(releaseClose)
	_, err := client.Publisher().Publish(context.Background(), "orders.created", "first")
	require.NoError(t, err)

	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close(context.Background()) }()
	waitSignal(t, producer.closeStarted, time.Second, "producer close did not start")
	publishDone := make(chan error, 1)
	go func() {
		_, err := client.Publisher().Publish(context.Background(), "orders.created", "during-close")
		publishDone <- err
	}()
	require.ErrorContains(t, waitCh(t, publishDone, time.Second, "publish during close"), "client is closed")
	releaseClose()
	require.NoError(t, waitCh(t, closeDone, time.Second, "close"))
	require.Len(t, producer.messages, 1)
}

func TestCloseFailureDoesNotShadowSuccessfulPublish(t *testing.T) {
	t.Parallel()
	closeErr := errors.New("producer close failed")
	producer := &recordingProducer{closeErr: closeErr}
	conn := &publishConn{producer: producer, info: driver.BrokerInfo{Kind: "test", Version: "1"}}
	var logs logSink
	client := newPublishClientWithConn(t, conn, WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	id, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
	require.NoError(t, err)
	require.NotEmpty(t, id)
	require.ErrorIs(t, client.Close(context.Background()), closeErr)
	require.Contains(t, logs.String(), "brokerkit producer close failed")
	require.Equal(t, 1, conn.closeCalls)
	require.NoError(t, client.Close(context.Background()))
	require.Equal(t, 1, conn.closeCalls)
}

func TestPublishTopicDerivationAndEnvelope(t *testing.T) {
	t.Parallel()
	producer := &recordingProducer{}
	client := newPublishClient(t, producer)
	id, err := client.Publisher().Publish(
		context.Background(),
		"com.za.order.v2.created",
		map[string]string{"id": "42"},
		WithKey("ORD-42"),
		WithSubject("order-42"),
		WithCausedBy(&Event{envelope: Envelope{ID: "cause-1"}}),
	)
	require.NoError(t, err)
	require.NotEmpty(t, id)
	require.Equal(t, "brokerkit.test.com.za.order.v2.created.medium", producer.messages[0].Destination)
	require.Equal(t, "ORD-42", string(producer.messages[0].Key))
	header := messageHeaders(producer.messages[0])
	require.Equal(t, "ORD-42", header["brokerkitpartitionkey"])
	require.Equal(t, "cause-1", header["brokerkitcausationid"])
	require.Equal(t, "cause-1", header["brokerkitcorrelationid"])

	for _, tc := range []struct {
		opts []PublishOption
		want string
	}{
		{want: "brokerkit.test.orders.created.medium"},
		{opts: []PublishOption{WithTopic("explicit.topic")}, want: "brokerkit.test.explicit.topic.medium"},
	} {
		producer.messages = nil
		_, err := client.Publisher().Publish(context.Background(), "orders.created.v2", nil, tc.opts...)
		require.NoError(t, err)
		require.Equal(t, tc.want, producer.messages[0].Destination)
	}
}

func TestPublishMaxAttemptsOptionValidationAndEncoding(t *testing.T) {
	t.Parallel()
	for _, attempts := range []int{0, -1} {
		t.Run(fmt.Sprintf("rejects %d", attempts), func(t *testing.T) {
			producer := &recordingProducer{}
			client := newPublishClient(t, producer)
			_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload", WithMaxAttempts(attempts))
			require.Error(t, err)
			require.Empty(t, producer.messages)
		})
	}
	producer := &recordingProducer{}
	client := newPublishClient(t, producer)
	_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload", WithMaxAttempts(4))
	require.NoError(t, err)
	require.Equal(t, "4", messageHeaders(producer.messages[0])["brokerkitmaxattempts"])
}

func TestPublishDefaultKeyIsNotStampedAsPartitionKey(t *testing.T) {
	t.Parallel()
	producer := &recordingProducer{}
	client := newPublishClient(t, producer)
	_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload", WithSubject("order-42"))
	require.NoError(t, err)
	require.Equal(t, "order-42", string(producer.messages[0].Key))
	require.NotContains(t, messageHeaders(producer.messages[0]), "brokerkitpartitionkey")

	producer.messages = nil
	id, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
	require.NoError(t, err)
	require.Equal(t, id, string(producer.messages[0].Key))
	require.NotContains(t, messageHeaders(producer.messages[0]), "brokerkitpartitionkey")
}

func TestPublishBatchFailureSemantics(t *testing.T) {
	t.Parallel()
	msgs := []Message{
		{EventType: "orders.created", Payload: "one"},
		{EventType: "orders.created", Payload: "two"},
	}
	t.Run("partial_unclassified_warns_without_reconnect", func(t *testing.T) {
		var logs logSink
		producer := &recordingProducer{publishErr: &driver.PublishError{Failed: map[int]error{
			0: errors.New("untranslated one"),
			1: errors.New("untranslated two"),
		}}}
		client := newPublishClient(t, producer, WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
		result, err := client.Publisher().PublishBatch(context.Background(), msgs)
		require.NoError(t, err)
		require.Equal(t, []int{0, 1}, failedIndexes(result))
		quiescePublishClient(t, client)
		require.Equal(t, 2, strings.Count(logs.String(), "brokerkit unclassified publish error"))
		require.False(t, reconnectRequested(client, logs.String()))
	})
	t.Run("out_of_range_index_fails_batch", func(t *testing.T) {
		producer := &recordingProducer{publishErr: &driver.PublishError{Failed: map[int]error{5: errors.New("lost")}}}
		client := newPublishClient(t, producer)
		result, err := client.Publisher().PublishBatch(context.Background(), msgs)
		require.Error(t, err)
		for _, r := range result.Results {
			require.Error(t, r.Err)
			require.Empty(t, r.ID)
		}
		quiescePublishClient(t, client)
	})
	t.Run("transient_cause_reconnects_when_the_ping_fails", func(t *testing.T) {
		var logs logSink
		producer := &recordingProducer{publishErr: &driver.PublishError{Failed: map[int]error{
			0: &driver.Error{Driver: "test", Op: "publish", K: driver.KindTransient, Err: errors.New("broker reset")},
			1: errors.New("untranslated"),
		}}}
		conn := &publishConn{producer: producer, info: driver.BrokerInfo{Kind: "test", Version: "1"}, pingErr: errors.New("no answer")}
		client := newPublishClientWithConn(t, conn, WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
		_, err := client.Publisher().PublishBatch(context.Background(), msgs)
		require.NoError(t, err)
		quiescePublishClient(t, client)
		require.True(t, reconnectRequested(client, logs.String()))
	})
}

func TestSinglePublishFailureClassification(t *testing.T) {
	t.Parallel()
	transient := &driver.Error{Driver: "test", Op: "publish", K: driver.KindTransient, Err: errors.New("broker reset")}
	fatal := &driver.Error{Driver: "test", Op: "publish", K: driver.KindFatal, Err: errors.New("broker rejected")}
	prodTransient := &driver.Error{Driver: "test", Op: "producer", K: driver.KindTransient, Err: errors.New("channel closed")}
	prodUnclassified := errors.New("unclassified producer failure")

	for _, tc := range []struct {
		name      string
		pubErr    error
		prodErr   error
		pingErr   error
		withLog   bool
		wantErr   error
		reconnect bool
	}{
		{name: "nil_cause_reported_as_failed", pubErr: &driver.PublishError{Failed: map[int]error{0: nil}}, withLog: true},
		{name: "transient_and_ping_fail", pubErr: transient, pingErr: errors.New("no answer"), withLog: true, wantErr: transient, reconnect: true},
		{name: "transient_but_ping_answers", pubErr: transient, withLog: true, wantErr: transient},
		{name: "fatal_no_reconnect", pubErr: fatal, pingErr: errors.New("no answer"), withLog: true, wantErr: fatal},
		{name: "producer_transient_and_ping_fail", prodErr: prodTransient, pingErr: errors.New("no answer"), withLog: true, wantErr: prodTransient, reconnect: true},
		{name: "producer_unclassified_without_logger", prodErr: prodUnclassified, wantErr: prodUnclassified},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs logSink
			conn := &publishConn{producer: &recordingProducer{publishErr: tc.pubErr}, producerErr: tc.prodErr, pingErr: tc.pingErr, info: driver.BrokerInfo{Kind: "test", Version: "1"}}
			var opts []Option
			if tc.withLog {
				opts = append(opts, WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
			}
			client := newPublishClientWithConn(t, conn, opts...)
			_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
			require.Error(t, err)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			}
			quiescePublishClient(t, client)
			if tc.withLog {
				require.Equal(t, tc.reconnect, reconnectRequested(client, logs.String()))
			}
		})
	}
}

// A publish returns at its deadline, however long the ping that follows takes. Publishes that fail
// meanwhile start no ping of their own.
func TestTimedOutPublishDoesNotWaitForThePing(t *testing.T) {
	for _, answers := range []bool{true, false} {
		t.Run(fmt.Sprintf("answers=%t", answers), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logs logSink
				var pings atomic.Int32
				conn := &stubConn{
					onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) {
						return &stubProducer{onPublish: func(ctx context.Context, _ ...driver.OutboundMessage) error {
							<-ctx.Done()
							return &driver.Error{Driver: "inmem", Op: "publish", K: driver.KindTransient, Err: ctx.Err()}
						}}, nil
					},
					onPing: func(ctx context.Context) error {
						pings.Add(1)
						select {
						case <-time.After(3 * time.Second):
							if answers {
								return nil
							}
							return errors.New("no answer")
						case <-ctx.Done():
							return ctx.Err()
						}
					},
				}
				d := &stubDriver{name: "inmem", conn: conn}
				client, err := New(context.Background(), testClientConfig(t), WithDriver(d), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
				require.NoError(t, err)
				for range 3 {
					ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
					start := time.Now()
					_, err := client.Publisher().Publish(ctx, "orders.created", "payload")
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.Equal(t, 200*time.Millisecond, time.Since(start))
					cancel()
				}
				time.Sleep(3 * time.Second)
				require.EqualValues(t, 1, pings.Load())
				if answers { // the next failure asks again
					ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
					_, err := client.Publisher().Publish(ctx, "orders.created", "payload")
					cancel()
					require.ErrorIs(t, err, context.DeadlineExceeded)
					time.Sleep(3 * time.Second)
					require.EqualValues(t, 2, pings.Load())
				}
				quiescePublishClient(t, client)
				require.Equal(t, !answers, reconnectRequested(client, logs.String()))
			})
		})
	}
}

func TestPublishStampsTheProducerWithServiceEnvironmentAndInstance(t *testing.T) {
	t.Parallel()
	producer := &recordingProducer{}
	client := newPublishClient(t, producer)
	_, err := client.Publisher().Publish(context.Background(), "orders.created", "one")
	require.NoError(t, err)
	quiescePublishClient(t, client)
	producer.mu.Lock()
	defer producer.mu.Unlock()
	require.Equal(t, "orders/test/"+client.config.InstanceID, headerValue(producer.messages[0].Headers, wire.Producer))
}

func TestNewLogsNonNativeCapabilities(t *testing.T) {
	t.Parallel()
	var logs logSink
	require.NotNil(t, newPublishClient(t, &recordingProducer{}, WithLogger(slog.New(slog.NewTextHandler(&logs, nil)))))
	require.Contains(t, logs.String(), "brokerkit capability emulated")
	require.Contains(t, logs.String(), "brokerkit capability unavailable")
}

func TestInvokeHandlerMessageSkipsTopicLookupForPlainDelivery(t *testing.T) {
	client := newPublishClient(t, &recordingProducer{})
	runner := &Runner{client: client, subscription: Subscription{Name: "orders", HandlerTimeout: time.Second}}
	event := &Event{envelope: Envelope{Type: "orders.created", Priority: PriorityMedium}}
	done := make(chan handlerResult, 1)
	client.mu.Lock()
	go func() {
		done <- invokeHandlerMessage(runner, context.Background(), HandlerFunc(func(context.Context, *Event) error { return nil }), event, driver.InboundMessage{Destination: "missing.destination"})
	}()
	select {
	case result := <-done:
		client.mu.Unlock()
		require.False(t, result.stuck)
	case <-time.After(100 * time.Millisecond):
		client.mu.Unlock()
		<-done
		t.Fatal("plain delivery waited for the client lock during topic lookup")
	}
}

func TestTopicForOnlyStripsTrailingVersion(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ eventType, want string }{
		{"orders.created.v2", "orders.created"},
		{"orders.created", "orders.created"},
		{"com.za.order.v2.created", "com.za.order.v2.created"},
	} {
		require.Equal(t, tc.want, topicFor(tc.eventType))
	}
}

func newPublishClient(t *testing.T, producer *recordingProducer, opts ...Option) *Client {
	t.Helper()
	return newPublishClientWithConn(t, &publishConn{producer: producer, info: driver.BrokerInfo{Kind: "test", Version: "1"}}, opts...)
}

func newPublishClientWithConn(t *testing.T, conn *publishConn, opts ...Option) *Client {
	t.Helper()
	client, err := New(context.Background(), testClientConfig(t), append([]Option{WithDriver(&publishDriver{conn: conn})}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
}

// quiescePublishClient closes the client and joins its supervisor. Close cancels the supervisor
// without joining it, and the supervisor logs through this client's logger, so reading the log
// after Close alone would race.
func quiescePublishClient(t *testing.T, client *Client) {
	t.Helper()
	for client.pinging.Load() { // a failed publish may still find out whether to reconnect
		time.Sleep(time.Millisecond)
	}
	require.NoError(t, client.Close(context.Background()))
	<-client.supervisorDone
}

// reconnectRequested must be called after quiescePublishClient. A request the supervisor never took
// is still queued, and one it took is in the log, so the two checks cover both orders.
func reconnectRequested(client *Client, logs string) bool {
	select {
	case <-client.reconnectRequests:
		return true
	default:
	}
	return strings.Contains(logs, "brokerkit reconnect started")
}

func messageHeaders(message driver.OutboundMessage) map[string]string {
	result := make(map[string]string, len(message.Headers))
	for _, header := range message.Headers {
		result[header.Key] = string(header.Value)
	}
	return result
}

type publishDriver struct{ conn *publishConn }

func (*publishDriver) Name() string                        { return "test" }
func (d *publishDriver) Capabilities() driver.Capabilities { return d.conn.caps }
func (d *publishDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	return d.conn, nil
}

type publishConn struct {
	mu               sync.Mutex
	producer         driver.Producer
	producerErr      error
	pingErr          error
	caps             driver.Capabilities
	info             driver.BrokerInfo
	producerCalls    int
	closeCalls       int
	closeStarted     chan struct{}
	closeStartedOnce sync.Once
	closeRelease     chan struct{}
}

func (c *publishConn) Capabilities() driver.Capabilities { return c.caps }
func (c *publishConn) BrokerInfo() driver.BrokerInfo     { return c.info }
func (*publishConn) Consumer(context.Context, driver.ConsumerConfig) (driver.Consumer, error) {
	return nil, driver.ErrUnsupported
}
func (*publishConn) Admin() driver.Admin          { return nil }
func (c *publishConn) Ping(context.Context) error { return c.pingErr }

func (c *publishConn) Producer(context.Context, driver.ProducerConfig) (driver.Producer, error) {
	c.mu.Lock()
	c.producerCalls++
	producer, err := c.producer, c.producerErr
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return producer, nil
}

func (c *publishConn) Close(context.Context) error {
	c.mu.Lock()
	c.closeCalls++
	started, release := c.closeStarted, c.closeRelease
	if started != nil {
		c.closeStartedOnce.Do(func() { close(started) })
	}
	c.mu.Unlock()
	if release != nil {
		<-release
	}
	return nil
}

type recordingProducer struct {
	mu               sync.Mutex
	messages         []driver.OutboundMessage
	publishErr       error
	publishStarted   chan struct{}
	publishRelease   chan struct{}
	closeCalls       int
	closeErr         error
	closeStarted     chan struct{}
	closeStartedOnce sync.Once
	closeRelease     chan struct{}
}

func (p *recordingProducer) Publish(_ context.Context, messages ...driver.OutboundMessage) error {
	p.mu.Lock()
	p.messages = append([]driver.OutboundMessage(nil), messages...)
	if p.publishStarted != nil {
		close(p.publishStarted)
	}
	release, err := p.publishRelease, p.publishErr
	p.mu.Unlock()
	if release != nil {
		<-release
	}
	return err
}

func (p *recordingProducer) Close(context.Context) error {
	p.mu.Lock()
	p.closeCalls++
	started, release, err := p.closeStarted, p.closeRelease, p.closeErr
	if started != nil {
		p.closeStartedOnce.Do(func() { close(started) })
	}
	p.mu.Unlock()
	if release != nil {
		<-release
	}
	return err
}

func failedIndexes(result BatchResult) []int {
	failed := make([]int, 0)
	for i, message := range result.Results {
		if message.Err != nil {
			failed = append(failed, i)
		}
	}
	return failed
}
