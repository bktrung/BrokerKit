package brokerkit

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/codec"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/wire"
)

func TestPublishEntryPoint(t *testing.T) {
	for _, source := range []string{"/prod/svc", "prod/svc", "/prod"} {
		for priority, segment := range map[Priority]string{PriorityHigh: "high", PriorityMedium: "medium", PriorityLow: "low", 99: "invalid"} {
			require.Equal(t, "brokerkit.prod.orders.created."+segment, publishEntryPoint(source, "orders.created", priority), "source %s", source)
		}
	}
	// Every publish and every retry builds this name.
	allocs := testing.AllocsPerRun(100, func() { _ = publishEntryPoint("/prod/svc", "orders.created", PriorityHigh) })
	require.LessOrEqual(t, allocs, float64(1))
}

func TestPublishRefusesOversizedMessages(t *testing.T) {
	producer, obs := &stubProducer{}, &stubObserver{}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{conn: &stubConn{producer: producer}}), WithObserver(obs))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })

	_, err = client.Publisher().Publish(context.Background(), "orders.created", "payload", WithIdempotencyKey(strings.Repeat("x", CoreMaxHeaderBytes)))
	require.ErrorIs(t, err, ErrEnvelopeTooLarge)
	built := obs.finishesOf(ObserverMessageBuilt)
	require.Len(t, built, 1)
	require.Equal(t, ObserverOutcomeError, built[0].Outcome)
	require.Equal(t, ErrorClassOther, built[0].ErrorClass)

	client.config.Codec.MaxBodyBytes = 10
	_, err = client.Publisher().Publish(context.Background(), "orders.created", strings.Repeat("x", 100))
	require.ErrorContains(t, err, "codec.maxBodyBytes")
	require.Empty(t, producer.published())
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

// TestCloseWaitsForPublish pins that a publish counts as in flight from its admission until the
// broker confirms it. Otherwise Close sees an idle client and closes the connection under it.
func TestCloseWaitsForPublish(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"encoding", "waiting for the broker"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started, release := make(chan struct{}), make(chan struct{})
				producer := &stubProducer{}
				conn := &stubConn{producer: producer}
				var opts []Option
				if stage == "encoding" {
					opts = append(opts, WithCodec(blockingCodec{encodeStarted: started, encodeStartedOnce: make(chan struct{}), encodeRelease: release}))
				} else {
					producer.onPublish = func(context.Context, ...driver.OutboundMessage) error {
						close(started)
						<-release
						return nil
					}
				}
				client, err := New(context.Background(), testClientConfig(t), append(opts, WithDriver(&stubDriver{conn: conn}))...)
				require.NoError(t, err)

				published, closed := make(chan error, 1), make(chan error, 1)
				go func() {
					id, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
					if err == nil && id == "" {
						err = errors.New("publish returned no ID")
					}
					published <- err
				}()
				<-started
				go func() { closed <- client.Close(context.Background()) }()
				synctest.Wait()
				require.Empty(t, published, "Publish returned before the broker confirmed")
				require.Empty(t, closed, "Close returned during a publish")
				require.Zero(t, producer.closes())
				require.Zero(t, conn.closes())

				close(release)
				require.NoError(t, <-published)
				require.NoError(t, <-closed)
				require.Len(t, producer.published(), 1)
				require.Equal(t, 1, producer.closes())
				require.Equal(t, 1, conn.closes())
			})
		})
	}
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
	conn := &publishConn{producer: &recordingProducer{closeErr: closeErr}, info: driver.BrokerInfo{Kind: "test", Version: "1"}}
	var logs logSink
	rec := &bindingObserver{}
	client := newPublishClientWithConn(t, conn, WithObserver(rec), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	id, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
	require.NoError(t, err)
	require.NotEmpty(t, id)

	// The client is closed all the same: a second Close has nothing left to do or report.
	for _, want := range []error{closeErr, nil} {
		require.ErrorIs(t, client.Close(context.Background()), want)
		require.Equal(t, 1, conn.closeCalls)
		rec.requireState(t, false, 1, 1)
	}
	require.Contains(t, logs.String(), "brokerkit producer close failed")
}

func TestPublishDestinationKeyAndHeaders(t *testing.T) {
	t.Parallel()
	producer := &recordingProducer{}
	client := newPublishClient(t, producer)
	causedBy := WithCausedBy(&Event{envelope: Envelope{ID: "cause-1"}})
	for _, tc := range []struct {
		name, eventType string
		opts            []PublishOption
		destination     string
		key             string // empty means the event ID
		headers         map[string]string
	}{
		{"defaults", "orders.created", nil, "orders.created.medium", "", nil},
		{"trailing version is not part of the topic", "orders.created.v2", nil, "orders.created.medium", "", nil},
		{"version inside the name is", "com.za.order.v2.created", nil, "com.za.order.v2.created.medium", "", nil},
		{"topic", "orders.created.v2", []PublishOption{WithTopic("explicit.topic")}, "explicit.topic.medium", "", nil},
		{"high", "orders.created", []PublishOption{WithPriority(PriorityHigh)}, "orders.created.high", "", map[string]string{"brokerkitpriority": "high"}},
		{"low", "orders.created", []PublishOption{WithPriority(PriorityLow)}, "orders.created.low", "", map[string]string{"brokerkitpriority": "low"}},
		{"subject is the default key", "orders.created", []PublishOption{WithSubject("order-42")}, "orders.created.medium", "order-42", map[string]string{"subject": "order-42"}},
		{"key wins over subject", "orders.created", []PublishOption{WithKey("ORD-42"), WithSubject("order-42")}, "orders.created.medium", "ORD-42", map[string]string{"brokerkitpartitionkey": "ORD-42"}},
		{"cause", "orders.created", []PublishOption{causedBy}, "orders.created.medium", "", map[string]string{"brokerkitcausationid": "cause-1", "brokerkitcorrelationid": "cause-1"}},
		{"max attempts", "orders.created", []PublishOption{WithMaxAttempts(4)}, "orders.created.medium", "", map[string]string{"brokerkitmaxattempts": "4"}},
	} {
		id, err := client.Publisher().Publish(context.Background(), tc.eventType, "payload", tc.opts...)
		require.NoError(t, err, tc.name)
		require.NotEmpty(t, id, tc.name)
		message := producer.lastPublished(t)
		headers := messageHeaders(message)
		require.Equal(t, "brokerkit.test."+tc.destination, message.Destination, tc.name)
		require.Equal(t, cmp.Or(tc.key, id), string(message.Key), tc.name)
		require.Equal(t, "orders/test/"+client.config.InstanceID, headers["brokerkitproducer"], tc.name)
		for key, want := range tc.headers {
			require.Equal(t, want, headers[key], "%s: %s", tc.name, key)
		}
		if _, explicit := tc.headers["brokerkitpartitionkey"]; !explicit {
			require.NotContains(t, headers, "brokerkitpartitionkey", "%s: only a key the caller chose is stamped", tc.name)
		}
	}

	producer.messages = nil
	for _, attempts := range []int{0, -1} {
		_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload", WithMaxAttempts(attempts))
		require.Error(t, err, "max attempts %d", attempts)
	}
	require.Empty(t, producer.messages)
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
				synctest.Sleep(3 * time.Second)
				require.EqualValues(t, 1, pings.Load())
				if answers { // the next failure asks again
					ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
					_, err := client.Publisher().Publish(ctx, "orders.created", "payload")
					cancel()
					require.ErrorIs(t, err, context.DeadlineExceeded)
					synctest.Sleep(3 * time.Second)
					require.EqualValues(t, 2, pings.Load())
				}
				quiescePublishClient(t, client)
				require.Equal(t, !answers, reconnectRequested(client, logs.String()))
			})
		})
	}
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
	// A failed publish may still find out whether to reconnect.
	waitUntil(t, 5*time.Second, func() bool { return !client.pinging.Load() })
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

func (p *recordingProducer) lastPublished(t *testing.T) driver.OutboundMessage {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	require.Len(t, p.messages, 1, "messages in the last publish")
	return p.messages[0]
}

// TestOutboundCopiesKeepHeaderCapAndOrder follows one event through a publish, a retry copy and a
// dead-letter copy. Each delivery carries an extension that no longer fits, so every copy must
// apply the configured cap, which is lower than the driver's. The key lists are in slice order:
// the producer gets the slice as the broker does.
func TestOutboundCopiesKeepHeaderCapAndOrder(t *testing.T) {
	t.Parallel()
	const limit = 1024
	debug := strings.Repeat("x", 1000)
	producer := &recordingProducer{}
	cfg := testClientConfig(t)
	cfg.Codec.MaxHeaderBytes = limit
	client, err := New(context.Background(), cfg, WithDriver(&publishDriver{conn: &publishConn{producer: producer, caps: driver.Capabilities{MaxHeaderBytes: 4096}}}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	requireCopy := func(copyName string, want ...string) driver.OutboundMessage {
		t.Helper()
		message := producer.lastPublished(t)
		var keys []string
		for _, header := range message.Headers {
			keys = append(keys, header.Key)
		}
		require.Equal(t, want, keys, copyName)
		require.LessOrEqual(t, headerBytes(messageHeaders(message)), limit, copyName)
		return message
	}

	_, err = client.Publisher().Publish(context.Background(), "orders.created", "payload", WithKey("order-7"), WithHeader("x-debug", debug))
	require.NoError(t, err)
	message := requireCopy("publish",
		"brokerkitattempt", "brokerkitcorrelationid", "brokerkitidempotencykey", "brokerkitpartitionkey", "brokerkitpriority",
		"brokerkitproducer", "datacontenttype", "id", "source", "specversion", "time", "type")
	require.Equal(t, "order-7", messageHeaders(message)[wire.PartitionKey])

	handlerErr := errors.New("retry me")
	runner := &Runner{client: client, subscription: Subscription{
		Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityMedium},
		Retry: RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}}, HandlerTimeout: time.Second,
		Handlers: map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error { return handlerErr })},
	}}
	redeliver := func() {
		t.Helper()
		settler := &dispatchSettler{}
		inbound := driver.InboundMessage{
			Destination: message.Destination, Key: message.Key, Body: message.Body, Settle: settler,
			Headers: append(slices.Clone(message.Headers), driver.Header{Key: "x-debug", Value: []byte(debug)}),
		}
		require.True(t, dispatchMessage(runner, context.Background(), inbound, &Envelope{}, new(bool), &deliveryState{}))
		require.True(t, settler.acked)
		require.False(t, settler.nacked)
	}
	redeliver()
	requireCopy("retry",
		"brokerkitattempt", "brokerkitcorrelationid", "brokerkitduetime", "brokerkitidempotencykey", "brokerkitmaxattempts",
		"brokerkitoriginaldest", "brokerkitpartitionkey", "brokerkitpriority", "brokerkitproducer", "datacontenttype", "id",
		"source", "specversion", "time", "type")
	handlerErr = Terminal(handlerErr)
	redeliver()
	requireCopy("dead letter",
		"brokerkitattempt", "brokerkitcorrelationid", "brokerkitdeatherror", "brokerkitdeathreason", "brokerkitdeathtime",
		"brokerkitidempotencykey", "brokerkitoriginaldest", "brokerkitpartitionkey", "brokerkitpriority", "brokerkitproducer",
		"datacontenttype", "id", "source", "specversion", "time", "type")
}

func TestMalformedDeadLetterHeadersRespectCap(t *testing.T) {
	t.Parallel()
	const limit = 512
	sc := newContainment(t, limit)
	settler := &stubDelivery{}
	msg := terminalBodyMessage(t, nil, map[string]string{wire.SpecVersion: "1.0", "x-debug": strings.Repeat("x", 2000)}, []byte("malformed-payload"), settler)
	msg.Destination = containmentDeliveryDest()
	require.True(t, dispatchMessage(sc.runner, context.Background(), msg, &Envelope{}, new(bool), &deliveryState{}))
	waitUntil(t, containmentTimeout, func() bool { return settler.acks() == 1 })
	require.Empty(t, settler.nacks())

	sc.producer.mu.Lock()
	published := slices.Clone(sc.producer.messages)
	sc.producer.mu.Unlock()
	require.Len(t, published, 1)
	require.Equal(t, deadLetterDestination(sc.runner, containmentTopic), published[0].Destination)
	require.Equal(t, string(msg.Body), string(published[0].Body))
	headers := messageHeaders(published[0])
	require.NotContains(t, headers, "x-debug")
	require.LessOrEqual(t, headerBytes(headers), limit)
	require.Equal(t, ReasonDecode.String(), headers[wire.DeathReason])
	require.Equal(t, msg.Destination, headers[wire.OriginalDest])
	require.NotEmpty(t, headers[wire.DeathError])
	require.NotEmpty(t, headers[wire.DeathTime])
}

func TestUnencodableMalformedDeadLetterIsDroppedAndConsumptionContinues(t *testing.T) {
	t.Parallel()
	sc := newContainment(t, 512)
	settler := &stubDelivery{}
	msg := terminalBodyMessage(t, nil, map[string]string{wire.SpecVersion: "1.0", wire.PartitionKey: strings.Repeat("k", 2000)}, []byte("malformed-payload"), settler)
	msg.Destination = containmentDeliveryDest()
	select {
	case sc.consumer.messages <- msg:
	case <-time.After(containmentTimeout):
		t.Fatal("the running subscription did not take the malformed delivery")
	}
	_, reported := sc.waitReport(t)
	require.True(t, strings.HasPrefix(reported.Error(), "brokerkit: message dropped: event_id="), reported)
	require.ErrorIs(t, reported, ErrEnvelopeTooLarge)
	require.ErrorIs(t, reported, errSuccessorCopyUnencodable)
	waitUntil(t, containmentTimeout, func() bool { return settler.acks() == 1 })
	sc.producer.mu.Lock()
	require.Empty(t, sc.producer.messages)
	sc.producer.mu.Unlock()
	sc.requireContainmentContinues(t, "malformed-drop")
}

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

// dispatchedValue dispatches body to a handler and returns the value it decoded.
func dispatchedValue(t *testing.T, runner *Runner, contentType, body string) string {
	t.Helper()
	var got struct{ Value string }
	decodeErr := errors.New("handler did not run")
	runner.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(_ context.Context, ev *Event) error {
		decodeErr = ev.Decode(&got)
		return decodeErr
	})}
	require.True(t, dispatchMessage(runner, context.Background(), codecSelectionMessage(t, contentType, []byte(body), &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{}))
	require.NoError(t, decodeErr)
	return got.Value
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
			require.Equal(t, tc.wantVal, dispatchedValue(t, runner, tc.contentType, tc.body))
			if tc.marker != nil {
				require.Equal(t, tc.wantCalls, tc.marker.decodeCalls.Load())
			}
		})
	}
}

func TestCodecRegistrationValidation(t *testing.T) {
	json := func(name string) codec.Codec { return &registryTestCodec{name: name, contentType: "application/json"} }
	for _, tc := range []struct {
		name, defaultCodec, wantErr string
		opts                        []Option
	}{
		{"default is not registered", "protobuf", "protobuf", nil},
		{"no codec given", "", "brokerkit: WithCodec requires at least one codec", []Option{WithCodec()}},
		{"content type registered twice", "", "application/json", []Option{WithCodec(json("first"), json("second"))}},
	} {
		cfg := testClientConfig(t)
		cfg.Codec.Default = cmp.Or(tc.defaultCodec, cfg.Codec.Default)
		d := &stubDriver{}
		_, err := New(context.Background(), cfg, append(tc.opts, WithDriver(d))...)
		require.ErrorContains(t, err, tc.wantErr, tc.name)
		require.Empty(t, d.opens(), tc.name)
	}
}

func TestFirstCodecPublishesAndAllDecode(t *testing.T) {
	first := &registryTestCodec{name: "first", contentType: "application/first"}
	second := &registryTestCodec{name: "second", contentType: "application/second", decodeCalls: new(atomic.Int32)}
	client, runner, producer := newCodecSelectionRunner(t, testClientConfig(t), WithCodec(first, second))
	defer func() { _ = client.Close(context.Background()) }()
	_, err := client.Publisher().Publish(context.Background(), "orders.created.v1", map[string]string{"value": "published"})
	require.NoError(t, err)
	require.Len(t, producer.messages, 1)
	require.Equal(t, first.ContentType(), headerValue(producer.messages[0].Headers, "datacontenttype"))
	require.Equal(t, "second", dispatchedValue(t, runner, second.ContentType(), `{"value":"second"}`))
	require.Equal(t, int32(1), second.decodeCalls.Load())
}

func TestWithContentTypeSelectsTheCodecPerMessage(t *testing.T) {
	second := &registryTestCodec{name: "second", contentType: "application/second"}
	client, _, producer := newCodecSelectionRunner(t, testClientConfig(t), WithCodec(codec.JSON{}, second, codec.Bytes{MediaType: "application/avro"}))
	defer func() { _ = client.Close(context.Background()) }()
	value := map[string]string{"value": "published"}
	result, err := client.Publisher().PublishBatch(context.Background(), []Message{
		{EventType: "orders.created.v1", Payload: value},
		{EventType: "orders.created.v1", Payload: value, Opts: []PublishOption{WithContentType("application/second")}},
		{EventType: "orders.created.v1", Payload: []byte{0x00, 0xff}, Opts: []PublishOption{WithContentType("application/avro")}},
		{EventType: "orders.created.v1", Payload: value, Opts: []PublishOption{WithContentType("")}},
	})
	require.NoError(t, err)
	require.Len(t, producer.messages, 4)
	for i, want := range []string{"application/json", "application/second", "application/avro", "application/json"} {
		require.NoError(t, result.Results[i].Err)
		require.Equal(t, want, headerValue(producer.messages[i].Headers, "datacontenttype"))
	}
	require.Equal(t, []byte{0x00, 0xff}, producer.messages[2].Body)
}

func TestWithContentTypeRefusesTheBatchBeforeSending(t *testing.T) {
	for _, tc := range []struct {
		name, contentType, wantErr string
	}{
		{"not registered", "application/unknown", `brokerkit: message 1: WithContentType: no codec registered for "application/unknown"`},
		{"wrong payload type", "application/avro", "brokerkit: message 1: encode payload: bytes codec: cannot encode map[string]string, want []byte"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, _, producer := newCodecSelectionRunner(t, testClientConfig(t), WithCodec(codec.JSON{}, codec.Bytes{MediaType: "application/avro"}))
			defer func() { _ = client.Close(context.Background()) }()
			value := map[string]string{"value": "published"}
			_, err := client.Publisher().PublishBatch(context.Background(), []Message{
				{EventType: "orders.created.v1", Payload: value},
				{EventType: "orders.created.v1", Payload: value, Opts: []PublishOption{WithContentType(tc.contentType)}},
			})
			require.EqualError(t, err, tc.wantErr)
			require.Empty(t, producer.messages)
		})
	}
}

type nilBodyCodec struct{ codec.JSON }

func (nilBodyCodec) Encode(any) ([]byte, error) { return nil, nil }

func TestPublishNeverSendsANilBody(t *testing.T) {
	client, _, producer := newCodecSelectionRunner(t, testClientConfig(t), WithCodec(nilBodyCodec{}))
	defer func() { _ = client.Close(context.Background()) }()
	_, err := client.Publisher().Publish(context.Background(), "orders.created.v1", nil)
	require.NoError(t, err)
	require.Len(t, producer.messages, 1)
	require.NotNil(t, producer.messages[0].Body)
	require.Empty(t, producer.messages[0].Body)
}

// A subscription that does not handle an event needs no codec for it.
func TestUnhandledEventNeedsNoCodec(t *testing.T) {
	for _, tc := range []struct {
		name       string
		policy     UnmatchedPolicy
		wantReason string
	}{
		{"ignore", Ignore, ""},
		{"dead-letter", DeadLetter, ReasonUnmatched.String()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, runner, producer := newCodecSelectionRunner(t, testClientConfig(t))
			defer func() { _ = client.Close(context.Background()) }()
			runner.subscription.UnmatchedPolicy = tc.policy
			runner.subscription.Handlers = map[string]Handler{"orders.other.v1": HandlerFunc(func(context.Context, *Event) error { return nil })}
			settler := &dispatchSettler{}
			message := codecSelectionMessage(t, "application/unknown", []byte{0x01}, settler)
			require.True(t, dispatchMessage(runner, context.Background(), message, &Envelope{}, new(bool), &deliveryState{}))
			require.True(t, settler.acked)
			if tc.wantReason == "" {
				require.Empty(t, producer.messages)
				return
			}
			require.Len(t, producer.messages, 1)
			require.Equal(t, tc.wantReason, headerValue(producer.messages[0].Headers, wire.DeathReason))
		})
	}
}
