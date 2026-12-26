package brokerkit_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/drivers/inmem" //nolint:depguard // benchmark measures the in-memory driver through the public client.
	"github.com/bktrung/brokerkit/testkit"
)

const (
	published       = "start publish, start message_built, finish message_built, finish publish"
	received        = "record delivery_received"
	processed       = "start process, finish process"
	copied          = "start publish, finish publish"
	retryScheduled  = "record retry_scheduled"
	deadLetter      = "record dead_letter_decided, " + copied + ", record dead_letter_published"
	settled         = "start settle, finish settle"
	consumedAtOnce  = received + ", " + processed + ", " + settled
	retriedDelivery = received + ", " + processed + ", " + copied + ", " + retryScheduled + ", " + settled
)

// TestObserverContract drives each outcome of a delivery through the public API of the in-memory
// driver and compares every event an observer gets. Decode failure, poison without a route,
// reconnect and a partial batch failure cannot be produced from there, so the package-internal
// observer tests own them.
//
// Each outcome runs a second time with an observer that panics on every call. The published
// messages and the dead letters must be the same.
func TestObserverContract(t *testing.T) {
	succeed := func(context.Context, *brokerkit.Event) error { return nil }
	fail := func(context.Context, *brokerkit.Event) error { return errors.New("handler error") }
	failFirst := func(_ context.Context, event *brokerkit.Event) error {
		if event.Attempt() == 1 {
			return errors.New("retry")
		}
		return nil
	}
	for _, tc := range []struct {
		name        string
		maxAttempts int
		handler     brokerkit.HandlerFunc
		handles     string
		opts        []brokerkit.PublishOption
		want        string
	}{
		{name: "success", maxAttempts: 1, handler: succeed, want: consumedAtOnce},
		{name: "retry then success", maxAttempts: 2, handler: failFirst, want: retriedDelivery + ", " + consumedAtOnce},
		{name: "max attempts", maxAttempts: 2, handler: fail, want: retriedDelivery + ", " + received + ", " + processed + ", " + deadLetter + ", " + settled},
		{
			name: "handler panic", maxAttempts: 1, want: received + ", " + processed + ", " + deadLetter + ", " + settled,
			handler: func(context.Context, *brokerkit.Event) error { panic("handler panic") },
		},
		{name: "unmatched event type", maxAttempts: 1, handler: succeed, handles: "other.event", want: received + ", " + deadLetter + ", " + settled},
		{
			name: "expired message", maxAttempts: 1, handler: succeed, want: received + ", " + deadLetter + ", " + settled,
			opts: []brokerkit.PublishOption{brokerkit.WithExpiry(time.Unix(-1, 0))},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := func(t *testing.T, panics bool) (messages, dead []testkit.Captured) {
				synctest.Test(t, func(t *testing.T) {
					recorder := testkit.NewRecorder()
					var observer brokerkit.Observer = recorder
					if panics {
						observer = panickingObserver{recorder}
					}
					client := newObservedClient(t, observer)
					sub := orderSubscription(brokerkit.RetryConfig{MaxAttempts: tc.maxAttempts, Tiers: []time.Duration{time.Second}}, tc.handler)
					if tc.handles != "" {
						sub.Handlers = map[string]brokerkit.Handler{tc.handles: tc.handler}
						sub.UnmatchedPolicy = brokerkit.DeadLetter
					}
					startObservedRunner(t, client, sub)
					client.Deliver(t, "orders.created.v1", map[string]string{"id": "42"}, tc.opts...)
					synctest.Wait()
					client.Advance(time.Second) // makes a retry copy due
					synctest.Wait()
					requireObserverCalls(t, recorder.Calls(), tc.want)
					if !panics { // a Start that panics returns no token
						requirePairedTokens(t, recorder.Calls())
					}
					messages, dead = client.Published(), client.DLQ()
				})
				return messages, dead
			}
			messages, dead := run(t, false)
			panicMessages, panicDead := run(t, true)
			require.NotEmpty(t, messages)
			require.Equal(t, comparableCaptures(messages), comparableCaptures(panicMessages))
			require.Equal(t, comparableCaptures(dead), comparableCaptures(panicDead))
		})
	}
}

func TestObserverContractDrainWithDeliveryInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		recorder := testkit.NewRecorder()
		client := newObservedClient(t, recorder)
		release := make(chan struct{})
		runner := startObservedRunner(t, client, orderSubscription(brokerkit.RetryConfig{MaxAttempts: 1},
			func(context.Context, *brokerkit.Event) error { <-release; return nil }))
		client.Deliver(t, "orders.created.v1", "drained")
		synctest.Wait()
		drained := make(chan error, 1)
		go func() { drained <- runner.Drain(context.Background()) }()
		synctest.Wait()
		close(release)
		require.NoError(t, <-drained)
		requireObserverCalls(t, recorder.Calls(), received+", start process, start drain, finish process, "+settled+", finish drain")
		requirePairedTokens(t, recorder.Calls())
	})
}

// TestObserverIsCalledWithoutTheClientLock calls Health, which takes the client's lock, from inside
// the observer. A core that called an observer under that lock would deadlock on it.
func TestObserverIsCalledWithoutTheClientLock(t *testing.T) {
	probe := &lockProbeObserver{Recorder: testkit.NewRecorder()}
	client := newObservedClient(t, probe)
	probe.client = client.Client
	startObservedRunner(t, client, orderSubscription(brokerkit.RetryConfig{MaxAttempts: 1},
		func(context.Context, *brokerkit.Event) error { return nil }))
	client.Deliver(t, "orders.created.v1", "lock-probe")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, probe.Wait(ctx, func(calls []testkit.ObserverCall) bool {
		return slices.ContainsFunc(calls, func(call testkit.ObserverCall) bool {
			return call.Kind == brokerkit.ObserverSettle && call.Op == testkit.ObserverOpFinish
		})
	}))
	requireObserverCalls(t, probe.Calls(), consumedAtOnce)
	require.False(t, probe.blocked.Load(), "Health waited for a lock held around an observer call")
}

// TestObserverPublishValuesSurviveCanceledObservation pins that a context returned by the observer
// carries values, such as the trace, into the publish, but cannot cancel it.
func TestObserverPublishValuesSurviveCanceledObservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		observer := &canceledPublishObserver{Recorder: testkit.NewRecorder()}
		client := newObservedClient(t, observer)
		var payload string
		startObservedRunner(t, client, orderSubscription(brokerkit.RetryConfig{MaxAttempts: 1},
			func(_ context.Context, event *brokerkit.Event) error { return event.Decode(&payload) }))
		id, err := client.Publisher().Publish(t.Context(), "orders.created.v1", "observed-payload")
		require.NoError(t, err)
		synctest.Wait()
		require.Equal(t, "observed-payload", payload)
		requireObserverCalls(t, observer.Calls(), consumedAtOnce)
		messages := client.Published()
		require.Len(t, messages, 1)
		require.Equal(t, id, messages[0].Headers["id"])
		require.Equal(t, "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01", messages[0].Headers["traceparent"])
		require.Equal(t, "test=observer", messages[0].Headers["tracestate"])
	})
}

type publishTraceKey struct{}

type canceledPublishObserver struct{ *testkit.Recorder }

func (o *canceledPublishObserver) Start(ctx context.Context, event brokerkit.StartEvent) (context.Context, brokerkit.Token) {
	_, token := o.Recorder.Start(ctx, event)
	if event.Kind != brokerkit.ObserverPublish {
		return ctx, token
	}
	canceled, cancel := context.WithCancel(context.WithValue(ctx, publishTraceKey{}, "publish-span"))
	cancel()
	return canceled, token
}

func (o *canceledPublishObserver) InjectTrace(ctx context.Context) (string, string) {
	if ctx.Value(publishTraceKey{}) != "publish-span" {
		return "", ""
	}
	return "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01", "test=observer"
}

// panickingObserver records every call and then panics.
type panickingObserver struct{ recorder *testkit.Recorder }

func (o panickingObserver) Start(ctx context.Context, event brokerkit.StartEvent) (context.Context, brokerkit.Token) {
	o.recorder.Start(ctx, event)
	panic("observer start")
}

func (o panickingObserver) Finish(token brokerkit.Token, event brokerkit.FinishEvent) {
	o.recorder.Finish(token, event)
	panic("observer finish")
}

func (o panickingObserver) Record(event brokerkit.PointEvent) {
	o.recorder.Record(event)
	panic("observer record")
}

type lockProbeObserver struct {
	*testkit.Recorder
	client  *brokerkit.Client
	blocked atomic.Bool
}

func (o *lockProbeObserver) Start(ctx context.Context, event brokerkit.StartEvent) (context.Context, brokerkit.Token) {
	o.probe()
	return o.Recorder.Start(ctx, event)
}

func (o *lockProbeObserver) Finish(token brokerkit.Token, event brokerkit.FinishEvent) {
	o.probe()
	o.Recorder.Finish(token, event)
}

func (o *lockProbeObserver) Record(event brokerkit.PointEvent) {
	o.probe()
	o.Recorder.Record(event)
}

func (o *lockProbeObserver) probe() {
	if o.client == nil { // during New
		return
	}
	done := make(chan struct{})
	go func() { defer close(done); _ = o.client.Health(context.Background()) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		o.blocked.Store(true)
	}
}

func newObservedClient(t *testing.T, observer brokerkit.Observer) *testkit.Client {
	t.Helper()
	return testkit.NewClient(t, brokerkit.WithObserver(observer), brokerkit.WithBacklogPollInterval(-1))
}

func startObservedRunner(t *testing.T, client *testkit.Client, sub brokerkit.Subscription) *brokerkit.Runner {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	runner, err := client.Subscribe(ctx, sub)
	require.NoError(t, err)
	done := make(chan struct{})
	go func() { defer close(done); _ = runner.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return runner
}

// requireObserverCalls compares every call after driver_selected. The application's publish and the
// consumer run side by side, so their events are compared as two sequences.
func requireObserverCalls(t *testing.T, calls []testkit.ObserverCall, wantConsume string) {
	t.Helper()
	require.NotEmpty(t, calls)
	require.Equal(t, brokerkit.ObserverDriverSelected, calls[0].Kind)
	verbs := map[testkit.ObserverOp]string{
		testkit.ObserverOpStart: "start ", testkit.ObserverOpFinish: "finish ", testkit.ObserverOpRecord: "record ",
	}
	var publish, consume []string
	for _, call := range calls[1:] {
		label := verbs[call.Op] + string(call.Kind)
		// Only the publish of a retry or dead-letter copy finishes with a destination.
		ofApplication := call.Op == testkit.ObserverOpStart && call.Start.Route == brokerkit.PublishRoutePrimary ||
			call.Op == testkit.ObserverOpFinish && call.Finish.Destination == ""
		if call.Kind == brokerkit.ObserverMessageBuilt || call.Kind == brokerkit.ObserverPublish && ofApplication {
			publish = append(publish, label)
		} else {
			consume = append(consume, label)
		}
	}
	require.Equal(t, published, strings.Join(publish, ", "))
	require.Equal(t, wantConsume, strings.Join(consume, ", "))
}

// requirePairedTokens checks that every start has one finish that carries its token.
func requirePairedTokens(t *testing.T, calls []testkit.ObserverCall) {
	t.Helper()
	running, seen := map[brokerkit.Token]bool{}, map[brokerkit.Token]bool{}
	for _, call := range calls {
		switch call.Op {
		case testkit.ObserverOpStart:
			require.False(t, seen[call.Token], "%s token started twice", call.Kind)
			running[call.Token], seen[call.Token] = true, true
		case testkit.ObserverOpFinish:
			require.True(t, running[call.Token], "%s finished without a start, or twice", call.Kind)
			delete(running, call.Token)
		}
	}
	require.Empty(t, running, "starts without a finish")
}

// comparableCaptures drops what differs between two runs of the same scenario: the random IDs, and the
// stack trace that follows the first line of a panic's death error.
func comparableCaptures(captures []testkit.Captured) []testkit.Captured {
	for _, capture := range captures {
		maps.DeleteFunc(capture.Headers, func(key, _ string) bool {
			return slices.Contains([]string{"id", "brokerkitidempotencykey", "brokerkitcorrelationid"}, key)
		})
		if deathError, ok := capture.Headers["brokerkitdeatherror"]; ok {
			capture.Headers["brokerkitdeatherror"], _, _ = strings.Cut(deathError, "\n")
		}
	}
	return captures
}

// noopObserver measures the call sites with an observer installed but no work done.
type noopObserver struct{}

func (noopObserver) Start(ctx context.Context, _ brokerkit.StartEvent) (context.Context, brokerkit.Token) {
	return ctx, brokerkit.Token{}
}
func (noopObserver) Finish(brokerkit.Token, brokerkit.FinishEvent) {}
func (noopObserver) Record(brokerkit.PointEvent)                   {}

// countingObserver adds the least work a concurrent observer can do.
type countingObserver struct{ calls atomic.Int64 }

func (o *countingObserver) Start(ctx context.Context, _ brokerkit.StartEvent) (context.Context, brokerkit.Token) {
	o.calls.Add(1)
	return ctx, brokerkit.Token{}
}
func (o *countingObserver) Finish(brokerkit.Token, brokerkit.FinishEvent) { o.calls.Add(1) }
func (o *countingObserver) Record(brokerkit.PointEvent)                   { o.calls.Add(1) }

func benchmarkObservers(b *testing.B, run func(*testing.B, *brokerkit.Client)) {
	for _, tc := range []struct {
		name string
		opts []brokerkit.Option
	}{
		{"Nil", nil},
		{"NoOp", []brokerkit.Option{brokerkit.WithObserver(noopObserver{})}},
		{"Counting", []brokerkit.Option{brokerkit.WithObserver(&countingObserver{})}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			client := newOrdersClient(b, inmem.New(), append(tc.opts, brokerkit.WithBacklogPollInterval(-1))...)
			b.ReportAllocs()
			run(b, client)
		})
	}
}

func BenchmarkObserverConsume(b *testing.B) {
	for _, concurrency := range []int{1, 8} {
		b.Run(fmt.Sprintf("Concurrency/%d", concurrency), func(b *testing.B) {
			benchmarkObservers(b, func(b *testing.B, client *brokerkit.Client) {
				handled := make(chan struct{}, concurrency)
				sub := orderSubscription(brokerkit.RetryConfig{MaxAttempts: 1},
					func(context.Context, *brokerkit.Event) error { handled <- struct{}{}; return nil })
				sub.Mode, sub.Concurrency, sub.Prefetch = brokerkit.Unordered, concurrency, concurrency
				runner, err := client.Subscribe(b.Context(), sub)
				require.NoError(b, err)
				go func() { _ = runner.Run(b.Context()) }()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						if _, err := client.Publisher().Publish(b.Context(), "orders.created.v1", "payload"); err != nil {
							b.Error(err)
							return
						}
						<-handled
					}
				})
			})
		})
	}
}

func BenchmarkObserverPublish(b *testing.B) {
	for _, size := range []int{1, 100} {
		b.Run(fmt.Sprintf("Batch%d", size), func(b *testing.B) {
			benchmarkObservers(b, func(b *testing.B, client *brokerkit.Client) {
				messages := make([]brokerkit.Message, size)
				for i := range messages {
					messages[i] = brokerkit.Message{EventType: "orders.created.v1", Payload: "payload"}
				}
				for b.Loop() {
					if _, err := client.Publisher().PublishBatch(b.Context(), messages); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}
