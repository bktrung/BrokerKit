package brokerkit

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
	"github.com/bktrung/brokerkit/internal/sched"
)

func TestUnknownLaneDoesNotWedgeRun(t *testing.T) {
	consumer := newDispatchConsumer()
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{
		producer: &dispatchProducer{}, consumer: consumer, admin: &dispatchAdmin{},
	}}))
	require.NoError(t, err)
	client.config.Lifecycle.DrainTimeout = 10 * time.Millisecond
	defer func() { _ = client.Close(context.Background()) }()

	settled := make(chan struct{})
	runner := &Runner{client: client, subscription: pipelineTestSubscription(func(context.Context, *Event) error { return nil })}
	consumer.messages <- retryBridgeMessage(t, Envelope{
		SpecVersion: "1.0", ID: "evt-unknown-priority", Source: "/test/orders", Type: "orders.created", Priority: PriorityHigh, Attempt: 1,
	}, &dispatchSettler{onSettle: func() { close(settled) }})

	runDone := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { runDone <- runner.Run(ctx) }()
	select {
	case err := <-runDone:
		t.Fatalf("Run returned before unknown-lane message settled: %v", err)
	case <-settled:
		cancel()
	case <-time.After(time.Second):
		cancel()
		t.Fatal("unknown-lane message was not processed")
	}
	require.NoError(t, waitCh(t, runDone, time.Second, "runner.Run"))
}

func TestPipelineErrorCancelsTheGeneration(t *testing.T) {
	consumer := newDispatchConsumer()
	conn := &dispatchConn{producer: &dispatchProducer{}, consumer: consumer, admin: &dispatchAdmin{}}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: conn}))
	require.NoError(t, err)
	defer func() { _ = client.Close(context.Background()) }()

	runner := &Runner{client: client, subscription: Subscription{Name: "orders"}}
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(context.Background()) }()
	require.ErrorContains(t, waitCh(t, runDone, time.Second, "runner.Run"), "sched: at least one lane is required")
	conn.mu.Lock()
	genCtx := conn.generationCtx
	conn.mu.Unlock()
	require.NotNil(t, genCtx)
	require.Error(t, genCtx.Err())
	consumer.mu.Lock()
	drained := consumer.drained
	consumer.mu.Unlock()
	require.True(t, drained)
}

func TestUnknownLaneRoutesToTheFallbackLane(t *testing.T) {
	var output logSink
	client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created", WithLogger(slog.New(slog.NewTextHandler(&output, nil))))
	defer func() { _ = client.Close(context.Background()) }()
	runner.subscription.Concurrency = 1
	runner.subscription.Prefetch = 1
	runner.subscription.Handlers = map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error { return nil })}
	settler := &dispatchSettler{}
	msg := retryBridgeMessage(t, Envelope{SpecVersion: "1.0", ID: "evt-fallback-lane", Source: "/test/orders", Type: "orders.created", Priority: PriorityMedium, Attempt: 1}, settler)
	deliveries := make(chan delivery, 1)
	deliveries <- acceptDelivery(runner, msg)
	close(deliveries)

	done := make(chan error, 1)
	go func() {
		done <- runDispatchPipeline(runner, context.Background(), deliveries, runner.subscription.Prefetch)
	}()
	require.NoError(t, waitCh(t, done, time.Second, "runDispatchPipeline"))
	require.True(t, settler.acked)
	require.Equal(t, 1, strings.Count(output.String(), "brokerkit unknown delivery lane; routing to fallback lane"))
	require.Contains(t, output.String(), "lane=orders.created.medium.main")
}

// lostSettler belongs to a delivery that moved to another consumer.
type lostSettler struct{ dispatchSettler }

func (*lostSettler) Start() error { return driver.ErrDeliveryLost }

func TestLostDeliveryFreesItsWorkerLaneAndKey(t *testing.T) {
	observer := &stubObserver{}
	_, runner, _ := newSettlementOrderingRunner(t)
	runner.client.observer = observer
	runner.subscription.Mode, runner.subscription.Concurrency = OrderedByKey, 1
	runner.subscription.Fairness.PrefetchFactor = 1
	var handled []string
	runner.subscription.Handlers = map[string]Handler{"orders.created.v1": HandlerFunc(func(_ context.Context, event *Event) error {
		handled = append(handled, event.ID())
		return nil
	})}

	// More lost deliveries than the lane or the pipeline holds, all with the key of the last one.
	const lost = 20
	lostSettlers := make([]lostSettler, lost)
	kept := &dispatchSettler{}
	deliveries := make(chan delivery, lost+1)
	for i := range lostSettlers {
		message := retryBridgeMessage(t, settleEnv("lost"), &lostSettlers[i])
		message.Key = []byte("k")
		deliveries <- acceptDelivery(runner, message)
	}
	message := retryBridgeMessage(t, settleEnv("kept"), kept)
	message.Key = []byte("k")
	deliveries <- acceptDelivery(runner, message)
	close(deliveries)

	done := make(chan error, 1)
	go func() { done <- runDispatchPipeline(runner, context.Background(), deliveries, 1) }()
	require.NoError(t, waitCh(t, done, 5*time.Second, "runDispatchPipeline"))
	require.Equal(t, []string{"kept"}, handled)
	require.True(t, kept.acked)
	for i := range lostSettlers {
		require.False(t, lostSettlers[i].acked, "a lost delivery must not be settled")
	}
	require.Zero(t, runner.inflight.Len())
	points := observer.pointsOf(ObserverDeliveryLost)
	require.Len(t, points, lost)
	require.Equal(t, "lost", points[0].MessageID)
}

func TestLaneFullStillAppliesBackpressure(t *testing.T) {
	runner := &Runner{
		client: &Client{options: clientOptions{clock: clock.NewFake(time.Unix(0, 0))}},
		subscription: Subscription{
			Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh, PriorityMedium},
			Concurrency: 1, Fairness: FairnessConfig{PrefetchFactor: 1}, Retry: RetryConfig{MaxAttempts: 1},
		},
	}
	scheduler, err := newRunnerScheduler(runner)
	require.NoError(t, err)
	topic := topicFor(runner.subscription.Topics[0])
	lane := schedulerLaneID(topic, PriorityMedium, 0)
	fallback := schedulerLaneID(topic, PriorityHigh, 0)
	require.NotEqual(t, lane, fallback)
	capacity := 0
	for {
		err := scheduler.Enqueue(lane, sched.Item{Value: "delivery"})
		if errors.Is(err, sched.ErrLaneFull) {
			break
		}
		require.NoError(t, err)
		capacity++
	}
	require.Positive(t, capacity)
	item := &delivery{lane: lane}
	queued, err := enqueueLane(runner, scheduler, item)
	require.NoError(t, err)
	require.False(t, queued)
	require.Equal(t, lane, item.lane)
	require.Equal(t, capacity, scheduler.Depth(lane))
	require.Zero(t, scheduler.Depth(fallback))
}

func TestTruncateErrorBoundaries(t *testing.T) {
	for _, tc := range []struct{ name, value, want string }{
		{"backs_off_split_rune", strings.Repeat("a", deathErrorCap-2) + "\u754c" + "suffix", strings.Repeat("a", deathErrorCap-2)},
		{"exact_cap", strings.Repeat("a", deathErrorCap), strings.Repeat("a", deathErrorCap)},
		{"aligned_over_cap", strings.Repeat("a", deathErrorCap) + "\u754c", strings.Repeat("a", deathErrorCap)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := truncateError(errors.New(tc.value))
			require.True(t, utf8.ValidString(got))
			require.LessOrEqual(t, len(got), deathErrorCap)
			require.Equal(t, tc.want, got)
		})
	}
}

type levelRecorder struct {
	mu      sync.Mutex
	records []slog.Record
	waited  chan string
}

func newLevelRecorder() *levelRecorder                          { return &levelRecorder{waited: make(chan string, 32)} }
func (*levelRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (h *levelRecorder) WithAttrs([]slog.Attr) slog.Handler     { return h }
func (h *levelRecorder) WithGroup(string) slog.Handler          { return h }
func (h *levelRecorder) Handle(_ context.Context, record slog.Record) error {
	h.mu.Lock()
	h.records = append(h.records, record.Clone())
	h.mu.Unlock()
	h.waited <- record.Message
	return nil
}

func (h *levelRecorder) snapshot() []slog.Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]slog.Record(nil), h.records...)
}

// waitFor skips other messages, because client construction logs through the same handler.
func (h *levelRecorder) waitFor(t *testing.T, msg string) {
	t.Helper()
	deadline := time.After(time.Second)
	for {
		select {
		case got := <-h.waited:
			if got == msg {
				return
			}
		case <-deadline:
			t.Fatalf("no %q log record; records = %v", msg, h.snapshot())
		}
	}
}

func recordsWithMessage(records []slog.Record, msg string) []slog.Record {
	var out []slog.Record
	for _, r := range records {
		if r.Message == msg {
			out = append(out, r)
		}
	}
	return out
}

func TestFatalConsumerErrorQueuedBehindOthersFailsSubscription(t *testing.T) {
	queued := func(kind driver.Kind, text string) error {
		return &driver.Error{Driver: "inmem", Op: "consumer", K: kind, Err: errors.New(text)}
	}
	for name, cancelled := range map[string]bool{"after a recovery signal": false, "after cancellation": true} {
		t.Run(name, func(t *testing.T) {
			client, runner, consumer := newLoggerConsumerRunner(t, slog.New(newLevelRecorder()), nil)
			t.Cleanup(func() { _ = client.Close(context.Background()) })
			consumer.errs = make(chan error, 3)
			fatal := queued(driver.KindFatal, "frame error")
			consumer.errs <- queued(driver.KindTransient, "connection lost")
			consumer.errs <- queued(driver.KindNotification, "cancelled")
			consumer.errs <- fatal
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if cancelled {
				cancel()
			}
			require.NoError(t, consumeRunnerErrors(runner, ctx))
			client.mu.Lock()
			defer client.mu.Unlock()
			require.ErrorIs(t, client.failedSubscriptions["orders"].err, fatal)
		})
	}
}

func TestConsumerNotificationAndErrorLogLevels(t *testing.T) {
	t.Run("notification_logs_at_info", func(t *testing.T) {
		rec := newLevelRecorder()
		client, runner, consumer := newLoggerConsumerRunner(t, slog.New(rec), nil)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- consumeRunnerErrors(runner, ctx) }()
		consumer.errs <- &driver.Error{Driver: "inmem", Op: "consumer", K: driver.KindNotification, Err: errors.New("kafka partitions assigned")}
		rec.waitFor(t, "brokerkit consumer notification")
		cancel()
		require.NoError(t, waitCh(t, done, time.Second, "consumeRunnerErrors"))
		records := rec.snapshot()
		notes := recordsWithMessage(records, "brokerkit consumer notification")
		require.Len(t, notes, 1)
		require.Equal(t, slog.LevelInfo, notes[0].Level)
		for _, r := range records {
			require.Less(t, r.Level, slog.LevelError)
		}
	})
	for name, err := range map[string]error{
		"transient":    &driver.Error{Driver: "inmem", Op: "consumer", K: driver.KindTransient, Err: errors.New("connection lost")},
		"unclassified": errors.New("connection lost"),
	} {
		t.Run("error_"+name, func(t *testing.T) {
			rec := newLevelRecorder()
			client, runner, consumer := newLoggerConsumerRunner(t, slog.New(rec), nil)
			t.Cleanup(func() { _ = client.Close(context.Background()) })
			consumer.errs <- err
			require.NoError(t, consumeRunnerErrors(runner, context.Background()))
			records := rec.snapshot()
			failures := recordsWithMessage(records, "brokerkit consumer error")
			require.Len(t, failures, 1)
			require.Equal(t, slog.LevelError, failures[0].Level)
			require.Empty(t, recordsWithMessage(records, "brokerkit consumer notification"))
		})
	}
}

func pipelineTestSubscription(handler func(context.Context, *Event) error) Subscription {
	var handlers map[string]Handler
	if handler != nil {
		handlers = map[string]Handler{"orders.created": HandlerFunc(handler)}
	}
	return Subscription{
		Name: "orders", Topics: []string{"orders.created"}, Concurrency: 1, Prefetch: 1,
		Priorities: []Priority{PriorityMedium}, Retry: RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Second, Handlers: handlers,
	}
}

// TestFetchRunnerDrainsWhenCancelledDuringHandOver cancels while the fetch loop is blocked inside
// enqueueDelivery. Returning from there without the drain would leave handed-over messages
// unsettled and make Stop fail.
func TestFetchRunnerDrainsWhenCancelledDuringHandOver(t *testing.T) {
	_, runner, consumer := newSettlementOrderingRunner(t)
	settler := &scriptedNackSettler{}
	env := Envelope{SpecVersion: "1.0", ID: "refused-hand-over", Source: "/test/orders", Type: "orders.created", Attempt: 1}
	headers, err := env.EncodeHeaders(CoreMaxHeaderBytes)
	require.NoError(t, err)
	consumer.messages <- driver.InboundMessage{Destination: "brokerkit.test.orders.created.medium", Headers: headerSlice(headers), Body: []byte(`{}`), Settle: settler}

	// Never read, so the hand-over blocks.
	dispatchCh := make(chan delivery)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- fetchRunner(runner, ctx, dispatchCh) }()
	// The in-flight entry is added just before the blocked send. Cancelling earlier would test the
	// loop's own cancel case instead.
	waitUntil(t, time.Second, func() bool { return runner.inflight.Len() == 1 })
	cancel()
	require.NoError(t, waitCh(t, done, time.Second, "fetchRunner"))
	consumer.mu.Lock()
	drained := consumer.drained
	consumer.mu.Unlock()
	require.True(t, drained)
	nacks, acks, outstanding := settler.state()
	require.Equal(t, 1, nacks)
	require.Zero(t, acks)
	require.False(t, outstanding)
	require.Zero(t, runner.inflight.Len())
}

// TestRetryAndDeadLetterCopiesBothUnencodableDropOnce uses a header cap the original just fits. The
// retry copy adds a due time and the dead-letter copy adds death headers that are never shed, so
// neither fits. The message is dropped with one report and its original acked.
func TestRetryAndDeadLetterCopiesBothUnencodableDropOnce(t *testing.T) {
	recorder := newErrorHandlerRecorder()
	consumer := newDispatchConsumer()
	producer := &dispatchProducer{}
	client, runner := newErrorHandlerRunner(t, producer, consumer, recorder.handle)
	defer func() { _ = client.Close(context.Background()) }()

	settler := &stubDelivery{}
	env := Envelope{
		SpecVersion: "1.0", ID: "retry-copy-too-large", Source: "/test/orders",
		Type: "orders.created.v1", Priority: PriorityHigh, Attempt: 1, PartitionKey: strings.Repeat("k", 2000),
	}
	msg := retryBridgeMessage(t, env, settler)
	// Sized from the envelope, because a constant would drift with header names and the time
	// format. The search starts at 1 because a non-positive cap means the maximum.
	limit := sort.Search(CoreMaxHeaderBytes, func(n int) bool {
		_, err := env.EncodeHeaders(n + 1)
		return err == nil
	}) + 1
	retryCopy := env
	retryCopy.OriginalDest = msg.Destination
	retryCopy.Attempt = env.Attempt + 1
	retryCopy.MaxAttempts = effectiveMaxAttempts(env.MaxAttempts, runner.subscription.Retry.MaxAttempts)
	due := runner.client.options.clock.Now().UTC().Add(time.Second)
	retryCopy.DueTime = &due
	// Guards the premise: if the copy did encode, the call below would take the publish path.
	_, err := retryCopy.EncodeHeaders(limit)
	require.ErrorIs(t, err, ErrEnvelopeTooLarge)

	require.True(t, retryAndSettle(runner, context.Background(), msg, env, errors.New("temporary"), &deliveryState{headerMaxBytes: limit}))
	require.Equal(t, 1, settler.acks())
	require.Empty(t, settler.nacks())
	producer.mu.Lock()
	require.Empty(t, producer.messages)
	producer.mu.Unlock()
	consumer.mu.Lock()
	require.False(t, consumer.released)
	consumer.mu.Unlock()

	recorder.waitForCall(t, time.Second)
	require.Equal(t, 1, recorder.count())
	recorder.mu.Lock()
	call := recorder.calls[0]
	recorder.mu.Unlock()
	require.True(t, strings.HasPrefix(call.err.Error(), "brokerkit: message dropped: event_id="))
	_, isDriver := errors.AsType[*driver.Error](call.err)
	require.False(t, isDriver)
	require.ErrorIs(t, call.err, ErrEnvelopeTooLarge)
	require.NotNil(t, call.event)
	require.Equal(t, env.ID, call.event.ID())
	require.NoError(t, client.Health(context.Background()))
}

type leftoverRunnerFixture struct {
	client   *Client
	runner   *Runner
	driver   *laneRepairDriver
	clock    *recordingClock
	consumer *laneRepairConsumer
	done     chan error
}

func newLeftoverRunnerFixture(t *testing.T, sub Subscription) *leftoverRunnerFixture {
	t.Helper()
	recorded := &recordingClock{Fake: clock.NewFake(time.Unix(0, 0)), timerStarted: make(chan time.Duration, 128)}
	d := &laneRepairDriver{created: make(chan *laneRepairConsumer, 16)}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(d), withClock(recorded))
	require.NoError(t, err)
	runner, err := client.Subscribe(context.Background(), sub)
	if err != nil {
		_ = client.Close(context.Background())
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	fixture := &leftoverRunnerFixture{client: client, runner: runner, driver: d, clock: recorded, done: make(chan error, 1)}
	finished := make(chan struct{})
	go func() { fixture.done <- runner.Run(ctx); close(finished) }()
	t.Cleanup(func() {
		cancel()
		waitSignal(t, finished, time.Second, "Run did not finish during cleanup")
		_ = client.Close(context.Background())
	})
	fixture.consumer = waitLaneConsumer(t, d, sub.Name)
	return fixture
}

func waitLeftoverTimer(t *testing.T, recorded *recordingClock, duration time.Duration) {
	t.Helper()
	deadline := time.After(time.Second)
	for {
		select {
		case got := <-recorded.timerStarted:
			if got == duration {
				return
			}
		case <-deadline:
			t.Fatalf("timer %v was not registered", duration)
		}
	}
}

func abandonLeftoverHandler(t *testing.T, f *leftoverRunnerFixture) {
	t.Helper()
	phase := f.runner.subscription.HandlerTimeout * stuckPhaseMultiplier
	waitLeftoverTimer(t, f.clock, phase)
	f.clock.Advance(phase)
	waitLeftoverTimer(t, f.clock, phase)
	f.clock.Advance(phase)
}

func assertLeftoverFailure(t *testing.T, f *leftoverRunnerFixture) {
	t.Helper()
	err := waitCh(t, f.done, time.Second, "Run leftover failure")
	kind, classified := driver.Classify(err)
	require.True(t, classified)
	require.Equal(t, driver.KindFatal, kind)
	require.ErrorContains(t, err, f.runner.subscription.Name)
	require.ErrorContains(t, f.client.Health(context.Background()), f.runner.subscription.Name)
	select {
	case _, open := <-f.consumer.Messages():
		require.False(t, open)
	default:
		t.Fatal("failed consumer intake was not stopped")
	}
}

func leftoverMessage(t *testing.T, id string, settler driver.Settler) driver.InboundMessage {
	t.Helper()
	msg := laneRepairMessage(t, id, "orders.created")
	msg.Settle = settler
	return msg
}

func TestRunnerFailsAtLeftoverHandlerBudget(t *testing.T) {
	started, release := make(chan struct{}, 3), make(chan struct{})
	sub := pipelineTestSubscription(func(context.Context, *Event) error { started <- struct{}{}; <-release; return nil })
	sub.Concurrency, sub.Prefetch, sub.HandlerTimeout = 2, 2, 10*time.Millisecond
	f := newLeftoverRunnerFixture(t, sub)
	t.Cleanup(func() { close(release) })

	firstSettled := make(chan struct{})
	first := &dispatchSettler{onSettle: func() { close(firstSettled) }}
	f.consumer.send(leftoverMessage(t, "always-hangs", first))
	waitSignal(t, started, time.Second, "first hanging handler")
	abandonLeftoverHandler(t, f)
	waitSignal(t, firstSettled, time.Second, "first abandoned delivery requeue")
	first.mu.Lock()
	require.True(t, first.nacked && !first.acked)
	first.mu.Unlock()
	require.NoError(t, f.client.Health(context.Background()))

	f.consumer.send(leftoverMessage(t, "always-hangs", &dispatchSettler{}))
	waitSignal(t, started, time.Second, "redelivered hanging handler")
	abandonLeftoverHandler(t, f)
	assertLeftoverFailure(t, f)
	requireNoSignal(t, started, 0, "a third handler started after budget failure")

	shutdown := make(chan struct{})
	go func() {
		_ = f.runner.Drain(context.Background())
		_ = f.client.Close(context.Background())
		close(shutdown)
	}()
	waitSignal(t, shutdown, time.Second, "bounded Drain and Close with both handlers blocked")
}

func TestDiscardedCallbackSharesLeftoverBudget(t *testing.T) {
	for _, terminal := range []string{"discarded", "dead-letter"} {
		t.Run(terminal, func(t *testing.T) {
			handlerStarted := make(chan struct{}, 1)
			callbackStarted, callbackExpired := make(chan struct{}), make(chan struct{})
			callbackContexts := make(chan context.Context, 1)
			release := make(chan struct{})
			sub := pipelineTestSubscription(func(_ context.Context, ev *Event) error {
				if ev.ID() == "handler-leftover" {
					handlerStarted <- struct{}{}
					<-release
					return nil
				}
				if terminal == "dead-letter" {
					return Terminal(errors.New("dead-letter this delivery"))
				}
				return Drop(errors.New("discard this delivery"))
			})
			sub.Concurrency, sub.Prefetch, sub.HandlerTimeout = 2, 2, 10*time.Millisecond
			cb := func(ctx context.Context) {
				callbackContexts <- ctx
				close(callbackStarted)
				<-ctx.Done()
				close(callbackExpired)
				<-release
			}
			if terminal == "dead-letter" {
				sub.OnDeadLetter = func(ctx context.Context, _ DeadLettered) { cb(ctx) }
			} else {
				sub.OnDiscarded = func(ctx context.Context, _ Discarded) { cb(ctx) }
			}
			f := newLeftoverRunnerFixture(t, sub)
			t.Cleanup(func() { close(release) })
			requeued := make(chan struct{})
			f.consumer.send(leftoverMessage(t, "handler-leftover", &dispatchSettler{onSettle: func() { close(requeued) }}))
			waitSignal(t, handlerStarted, time.Second, "hanging handler")
			abandonLeftoverHandler(t, f)
			waitSignal(t, requeued, time.Second, "handler requeue")

			settled := make(chan struct{})
			publishedBeforeAck := make(chan bool, 1)
			settler := &dispatchSettler{onSettle: func() {
				f.driver.mu.Lock()
				publishedBeforeAck <- f.driver.publishCalls > 0
				f.driver.mu.Unlock()
				close(settled)
			}}
			f.consumer.send(leftoverMessage(t, "terminal-callback", settler))
			waitSignal(t, settled, time.Second, "terminal delivery Ack")
			settler.mu.Lock()
			require.True(t, settler.acked && !settler.nacked)
			settler.mu.Unlock()
			if got := <-publishedBeforeAck; terminal == "dead-letter" {
				require.True(t, got)
			}
			waitSignal(t, callbackStarted, time.Second, "terminal callback")
			waitLeftoverTimer(t, f.clock, time.Second)
			cbCtx := <-callbackContexts
			deadline, ok := cbCtx.Deadline()
			require.True(t, ok && deadline.Equal(f.clock.Now().Add(time.Second)))
			f.clock.Advance(time.Second - time.Nanosecond)
			requireNoSignal(t, callbackExpired, 0, "callback expired early")
			require.NoError(t, f.client.Health(context.Background()))
			f.clock.Advance(time.Nanosecond)
			waitSignal(t, callbackExpired, time.Second, "callback expiry")
			require.ErrorIs(t, cbCtx.Err(), context.DeadlineExceeded)
			assertLeftoverFailure(t, f)
		})
	}
}

func TestCallbackBurstStopsNewUserWorkAtThreshold(t *testing.T) {
	callbackStarted, callbackExpired, callbackReturned, handlerStarted := make(chan struct{}, 3), make(chan struct{}, 3), make(chan struct{}, 3), make(chan struct{}, 3)
	release := make(chan struct{})
	var releaseOnce sync.Once
	sub := pipelineTestSubscription(func(context.Context, *Event) error { handlerStarted <- struct{}{}; return Drop(errors.New("discard")) })
	sub.HandlerTimeout = 10 * time.Millisecond
	sub.OnDiscarded = func(ctx context.Context, _ Discarded) {
		callbackStarted <- struct{}{}
		select {
		case <-release:
			return
		case <-ctx.Done():
		}
		callbackExpired <- struct{}{}
		<-release
		callbackReturned <- struct{}{}
	}
	f := newLeftoverRunnerFixture(t, sub)
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	for _, id := range []string{"burst-a", "burst-b"} {
		settled := make(chan struct{})
		f.consumer.send(leftoverMessage(t, id, &dispatchSettler{onSettle: func() { close(settled) }}))
		waitSignal(t, settled, time.Second, "burst delivery Ack")
		waitSignal(t, handlerStarted, time.Second, "burst handler")
		waitSignal(t, callbackStarted, time.Second, "callback admission")
		waitLeftoverTimer(t, f.clock, time.Second)
	}
	f.clock.Advance(time.Second)
	waitSignal(t, callbackExpired, time.Second, "first callback expiry")
	waitSignal(t, callbackExpired, time.Second, "second callback expiry")
	assertLeftoverFailure(t, f)
	releaseOnce.Do(func() { close(release) })
	waitSignal(t, callbackReturned, time.Second, "first callback return")
	waitSignal(t, callbackReturned, time.Second, "second callback return")

	// Leftovers that return must not reopen admission, even on a live parent context.
	runnerNotifyDiscarded(f.runner, context.Background(), Discarded{})
	dispatchMessage(f.runner, context.Background(), leftoverMessage(t, "after-threshold", &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{})
	joined := make(chan struct{})
	go func() { f.runner.asyncGroup.Wait(); close(joined) }()
	waitSignal(t, joined, time.Second, "late user work completion")
	requireNoSignal(t, callbackStarted, 0, "callback resumed")
	requireNoSignal(t, handlerStarted, 0, "handler resumed")
	require.Error(t, f.client.Health(context.Background()))
}

func TestLeftoversSurviveConsumerGenerationRebuild(t *testing.T) {
	handlerStarted := make(chan struct{}, 1)
	callbackStarted, callbackExpired, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	sub := pipelineTestSubscription(func(_ context.Context, ev *Event) error {
		if ev.ID() == "old-generation-leftover" {
			handlerStarted <- struct{}{}
			<-release
			return nil
		}
		return Drop(errors.New("new generation callback"))
	})
	sub.Concurrency, sub.Prefetch, sub.HandlerTimeout = 2, 2, 10*time.Millisecond
	sub.OnDiscarded = func(ctx context.Context, _ Discarded) {
		close(callbackStarted)
		<-ctx.Done()
		close(callbackExpired)
		<-release
	}
	f := newLeftoverRunnerFixture(t, sub)
	t.Cleanup(func() { close(release) })
	requeued := make(chan struct{})
	f.consumer.send(leftoverMessage(t, "old-generation-leftover", &dispatchSettler{onSettle: func() { close(requeued) }}))
	waitSignal(t, handlerStarted, time.Second, "old generation handler")
	abandonLeftoverHandler(t, f)
	waitSignal(t, requeued, time.Second, "old generation requeue")
	f.consumer.sendError(transientLaneError(f.driver))
	replacement := waitLaneConsumer(t, f.driver, sub.Name)
	require.NotSame(t, f.consumer, replacement)
	require.True(t, f.consumer.released.Load())
	require.Equal(t, 1, f.driver.openCount())
	f.consumer = replacement
	settled := make(chan struct{})
	replacement.send(leftoverMessage(t, "new-generation-callback", &dispatchSettler{onSettle: func() { close(settled) }}))
	waitSignal(t, settled, time.Second, "new generation Ack")
	waitSignal(t, callbackStarted, time.Second, "new generation callback")
	waitLeftoverTimer(t, f.clock, time.Second)
	f.clock.Advance(time.Second)
	waitSignal(t, callbackExpired, time.Second, "new generation callback expiry")
	assertLeftoverFailure(t, f)
}

// TestCallbackCancelledByRepairIsNotCounted pins that only a callback still running at its own
// deadline is a leftover.
func TestCallbackCancelledByRepairIsNotCounted(t *testing.T) {
	callbackStarted, callbackCancelled, release := make(chan struct{}, 2), make(chan struct{}, 2), make(chan struct{})
	sub := pipelineTestSubscription(func(context.Context, *Event) error { return Drop(errors.New("discard")) })
	sub.HandlerTimeout = 10 * time.Millisecond
	sub.OnDiscarded = func(ctx context.Context, _ Discarded) {
		callbackStarted <- struct{}{}
		<-ctx.Done()
		callbackCancelled <- struct{}{}
		<-release
	}
	f := newLeftoverRunnerFixture(t, sub)
	t.Cleanup(func() { close(release) })
	settled := make(chan struct{})
	f.consumer.send(leftoverMessage(t, "cancelled-before-deadline", &dispatchSettler{onSettle: func() { close(settled) }}))
	waitSignal(t, settled, time.Second, "pre-repair Ack")
	waitSignal(t, callbackStarted, time.Second, "callback admission")
	f.consumer.sendError(transientLaneError(f.driver))
	replacement := waitLaneConsumer(t, f.driver, sub.Name)
	require.NotSame(t, f.consumer, replacement)
	require.True(t, f.consumer.released.Load())
	waitSignal(t, callbackCancelled, time.Second, "callback cancellation")
	f.consumer = replacement
	settled = make(chan struct{})
	replacement.send(leftoverMessage(t, "after-cancellation", &dispatchSettler{onSettle: func() { close(settled) }}))
	waitSignal(t, settled, time.Second, "post-repair Ack")
	select {
	case err := <-f.done:
		t.Fatalf("Run() = %v, want running after repair", err)
	default:
	}
	require.NoError(t, f.client.Health(context.Background()))
}

// TestCallbackOutlivingItsDeadlineAfterCancellationIsCounted pins that a callback is counted when
// its deadline passes and not when it is cancelled.
func TestCallbackOutlivingItsDeadlineAfterCancellationIsCounted(t *testing.T) {
	callbackStarted, release := make(chan struct{}, 2), make(chan struct{})
	sub := pipelineTestSubscription(func(context.Context, *Event) error { return Drop(errors.New("discard")) })
	sub.HandlerTimeout = 10 * time.Millisecond
	sub.OnDiscarded = func(context.Context, Discarded) { callbackStarted <- struct{}{}; <-release }
	f := newLeftoverRunnerFixture(t, sub)
	t.Cleanup(func() { close(release) })
	settled := make(chan struct{})
	f.consumer.send(leftoverMessage(t, "blocking-callback", &dispatchSettler{onSettle: func() { close(settled) }}))
	waitSignal(t, settled, time.Second, "blocking delivery Ack")
	waitSignal(t, callbackStarted, time.Second, "blocking callback admission")
	waitLeftoverTimer(t, f.clock, time.Second)
	f.consumer.sendError(transientLaneError(f.driver))
	replacement := waitLaneConsumer(t, f.driver, sub.Name)
	require.NotSame(t, f.consumer, replacement)
	f.consumer = replacement
	settled = make(chan struct{})
	replacement.send(leftoverMessage(t, "after-cancellation", &dispatchSettler{onSettle: func() { close(settled) }}))
	waitSignal(t, settled, time.Second, "post-repair Ack")
	require.NoError(t, f.client.Health(context.Background()))
	f.clock.Advance(time.Second)
	assertLeftoverFailure(t, f)
}

// blockingStopConsumer holds the end-of-run drain open while the test advances the clock.
type blockingStopConsumer struct {
	*laneRepairConsumer
	stopStarted chan struct{}
	stopRelease chan struct{}
	stopOnce    sync.Once
}

func (c *blockingStopConsumer) Stop(ctx context.Context) error {
	c.stopOnce.Do(func() { close(c.stopStarted) })
	select {
	case <-c.stopRelease:
	case <-ctx.Done():
	}
	return c.laneRepairConsumer.Stop(ctx)
}

// TestRunnerOwnDrainDoesNotCountCallbackAtItsDeadline covers the drain at the end of a run. That
// drain sets only the owner's flag, so the lifecycle state is the only sign the runner is ending.
func TestRunnerOwnDrainDoesNotCountCallbackAtItsDeadline(t *testing.T) {
	callbackStarted, release := make(chan struct{}, 2), make(chan struct{})
	sub := pipelineTestSubscription(func(context.Context, *Event) error { return Drop(errors.New("discard")) })
	sub.HandlerTimeout = 10 * time.Second
	sub.OnDiscarded = func(context.Context, Discarded) { callbackStarted <- struct{}{}; <-release }
	f := newLeftoverRunnerFixture(t, sub)
	t.Cleanup(func() { close(release) })
	settled := make(chan struct{})
	f.consumer.send(leftoverMessage(t, "callback-at-own-drain", &dispatchSettler{onSettle: func() { close(settled) }}))
	waitSignal(t, settled, time.Second, "delivery Ack")
	waitSignal(t, callbackStarted, time.Second, "callback admission")
	waitLeftoverTimer(t, f.clock, time.Second)

	blocking := &blockingStopConsumer{laneRepairConsumer: f.consumer, stopStarted: make(chan struct{}), stopRelease: make(chan struct{})}
	f.runner.mu.Lock()
	f.runner.consumer = blocking
	f.runner.mu.Unlock()
	releaseStop := sync.OnceFunc(func() { close(blocking.stopRelease) })
	t.Cleanup(releaseStop)
	f.consumer.close()
	waitSignal(t, blocking.stopStarted, time.Second, "own drain stopping consumer")
	waitUntil(t, time.Second, func() bool { return f.runner.lifecycle.State() == lifecycle.Draining })
	f.clock.Advance(time.Second)
	select {
	case err := <-f.done:
		t.Fatalf("Run() = %v, want held open by consumer stop", err)
	default:
	}
	releaseStop()
	require.NoError(t, waitCh(t, f.done, time.Second, "Run finish"))
	require.NoError(t, f.client.Health(context.Background()))
}

func TestSettlementMarksAttemptAfterCallReturns(t *testing.T) {
	for _, tc := range []struct {
		name      string
		operation settlementOperation
		settle    func(driver.InboundMessage, *deliveryState) bool
	}{
		{"Ack", settlementOperationAck, func(m driver.InboundMessage, s *deliveryState) bool {
			return ackDelivery(nil, context.Background(), m, s)
		}},
		{"Nack", settlementOperationNack, func(m driver.InboundMessage, s *deliveryState) bool {
			return nackDelivery(nil, context.Background(), m, driver.NackOptions{Requeue: true}, s) == nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := &deliveryState{}
			called := false
			check := func() { called = true; require.False(t, state.attempted) }
			settler := &stubDelivery{
				onAck:  func(context.Context) error { check(); return errors.New("ack unavailable") },
				onNack: func(context.Context, driver.NackOptions) error { check(); return errors.New("nack unavailable") },
			}
			require.False(t, tc.settle(driver.InboundMessage{Settle: settler}, state))
			require.True(t, called && state.attempted && !state.settled)
			require.Equal(t, tc.operation, state.operation)
		})
	}
}

func openRunnerConsumerForTest(runner *Runner, ctx context.Context) (driver.Consumer, error) {
	consumer, _, err := openRunnerConsumerWith(runner, ctx, ctx, runnerConsumerPrefetch(runner, runner.subscription.Prefetch, runner.currentPlan().lanes))
	return consumer, err
}

func TestOpenRunnerConsumerPropagatesOrdering(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode Mode
		want driver.Ordering
	}{
		{"ordered by key", OrderedByKey, driver.OrderingKey},
		{"ordered by partition", OrderedByPartition, driver.OrderingPartition},
		{"unordered", Unordered, driver.OrderingNone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := &stubConn{caps: driver.Capabilities{OrderedByKey: true, OrderedByPartition: true, ConsumerScaling: driver.ScalingFree}}
			client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{name: "ordering-recording", caps: conn.caps, conn: conn}), WithTopology(TopologyNone))
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close(context.Background()) })
			runner, err := client.Subscribe(context.Background(), Subscription{Name: "orders", Topics: []string{"orders.created"}, Mode: tc.mode, Concurrency: 2})
			require.NoError(t, err)
			consumer, err := openRunnerConsumerForTest(runner, context.Background())
			require.NoError(t, err)
			require.NoError(t, consumer.Stop(context.Background()))
			cfgs := conn.consumers()
			require.Len(t, cfgs, 1)
			require.Equal(t, tc.want, cfgs[0].Ordering)
		})
	}
}

func TestDriverOrdering(t *testing.T) {
	kafka := driver.Capabilities{OrderedByKey: true, OrderedByPartition: true, ConsumerScaling: driver.ScalingPartitionBound}
	rabbit := driver.Capabilities{OrderedByKey: true, ConsumerScaling: driver.ScalingFree}
	for _, tc := range []struct {
		name         string
		mode         Mode
		capabilities driver.Capabilities
		want         driver.Ordering
	}{
		{"partitioned unordered", Unordered, kafka, driver.OrderingPartition},
		{"partitioned by key", OrderedByKey, kafka, driver.OrderingPartition},
		{"partitioned by partition", OrderedByPartition, kafka, driver.OrderingPartition},
		{"queue unordered", Unordered, rabbit, driver.OrderingNone},
		{"queue by key", OrderedByKey, rabbit, driver.OrderingKey},
		{"queue by partition", OrderedByPartition, rabbit, driver.OrderingPartition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, driverOrdering(tc.mode, tc.capabilities))
		})
	}
}

func TestRunnerSchedulerPreservesRetryStormFairness(t *testing.T) {
	const window, tiers = 200, 5
	backlog := window + 1
	defaults := defaultSubscription()
	fairness := cloneFairness(defaults.Fairness)
	fairness.RetryWeightDivisor, fairness.DisableDeadlinePromotion = 0, true
	retry := cloneRetry(defaults.Retry)
	retry.Tiers = make([]time.Duration, tiers)
	sub := Subscription{Topics: []string{"orders.created"}, Concurrency: 5000, Priorities: append([]Priority(nil), defaults.Priorities...), Fairness: fairness, Retry: retry}
	scheduler, err := newRunnerScheduler(&Runner{client: &Client{options: clientOptions{clock: clock.NewFake(time.Unix(0, 0))}}, subscription: sub})
	require.NoError(t, err)
	freshIDs := map[string]struct{}{}
	var laneIDs []string
	for _, p := range sub.Priorities {
		mainID := schedulerLaneID(topicFor(sub.Topics[0]), p, 0)
		freshIDs[mainID] = struct{}{}
		laneIDs = append(laneIDs, mainID)
		for tier := 1; tier <= sub.Retry.tierCount(); tier++ {
			laneIDs = append(laneIDs, schedulerLaneID(topicFor(sub.Topics[0]), p, tier))
		}
	}
	for _, id := range laneIDs {
		for range backlog {
			require.NoError(t, scheduler.Enqueue(id, sched.Item{Value: id}))
		}
	}
	retrySeen, freshCount := map[string]int{}, 0
	for range window {
		item, _, ok := scheduler.Next()
		require.True(t, ok)
		id := item.Value.(string)
		if _, ok := freshIDs[id]; ok {
			freshCount++
		} else {
			retrySeen[id]++
		}
	}
	for _, id := range laneIDs {
		if _, fresh := freshIDs[id]; !fresh {
			require.Positive(t, retrySeen[id], id)
		}
	}
	freshW, totalW := 0, 0
	for _, p := range defaults.Priorities {
		w := defaults.Fairness.Weights[p]
		freshW += w
		totalW += w + max(w/2, 1)
	}
	require.Equal(t, window*freshW/totalW, freshCount)
}

func terminalBodyMessage(t *testing.T, env *Envelope, headers map[string]string, body []byte, settler driver.Settler) driver.InboundMessage {
	t.Helper()
	if env != nil {
		encoded, err := env.EncodeHeaders(CoreMaxHeaderBytes)
		require.NoError(t, err)
		headers = encoded
	}
	return driver.InboundMessage{Destination: "test/orders", Headers: headerSlice(headers), Body: body, Settle: settler}
}

func TestTerminalCallbackBodies(t *testing.T) {
	for _, tc := range []struct {
		name, topic string
		env         *Envelope
		headers     map[string]string
		body        []byte
		handler     HandlerFunc
		deadLetter  bool
	}{
		{"unmatched", "orders.unmatched", &Envelope{SpecVersion: "1.0", ID: "u", Source: "/test/orders", Type: "orders.unmatched.v1", Priority: PriorityHigh, Attempt: 1}, nil, []byte("unmatched-payload"), nil, false},
		{"dropped", "orders.dropped", &Envelope{SpecVersion: "1.0", ID: "d", Source: "/test/orders", Type: "orders.dropped.v1", Priority: PriorityHigh, Attempt: 1}, nil, []byte("dropped-payload"), func(context.Context, *Event) error { return Drop(errors.New("drop")) }, false},
		{"decode failure", "orders.decode", nil, map[string]string{"time": "bad"}, []byte("decode-payload"), nil, true},
		{"copied not aliased", "orders.runaway", &Envelope{SpecVersion: "1.0", ID: "r", Source: "/test/orders", Type: "orders.runaway.v1", Priority: PriorityHigh, Attempt: 15}, nil, []byte("original-payload"), nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, tc.topic)
			defer func() { _ = client.Close(context.Background()) }()
			if tc.handler != nil {
				runner.subscription.Handlers = map[string]Handler{tc.topic + ".v1": tc.handler}
			}
			var got []byte
			done := make(chan struct{})
			if tc.deadLetter {
				runner.subscription.OnDeadLetter = func(_ context.Context, d DeadLettered) { got = d.Body; close(done) }
			} else {
				runner.subscription.OnDiscarded = func(_ context.Context, d Discarded) { got = d.Body; close(done) }
			}
			want := append([]byte(nil), tc.body...)
			require.True(t, dispatchMessage(runner, context.Background(), terminalBodyMessage(t, tc.env, tc.headers, tc.body, &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{}))
			waitSignal(t, done, time.Second, tc.name+" callback")
			// A driver may recycle the buffer once the delivery is settled, so the callback must
			// hold a copy.
			for i := range tc.body {
				tc.body[i] = 'X'
			}
			require.Equal(t, string(want), string(got))
		})
	}
}

// TestDispatchSettlesHandlerAfterParentCancellationDuringDrain pins that a parent cancelled during
// a drain does not turn a running handler into a stuck delivery.
func TestDispatchSettlesHandlerAfterParentCancellationDuringDrain(t *testing.T) {
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	started, release, settled := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	releaseHandler := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseHandler)
	settler := &dispatchSettler{onSettle: func() { close(settled) }}
	runner := &Runner{
		client: client,
		subscription: Subscription{
			Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityMedium},
			Retry: RetryConfig{MaxAttempts: 1}, HandlerTimeout: time.Second,
			Handlers: map[string]Handler{"orders.created": HandlerFunc(func(context.Context, *Event) error { close(started); <-release; return nil })},
		},
	}
	env := Envelope{SpecVersion: "1.0", ID: "drain-parent-cancel", Source: "/test/orders", Type: "orders.created", Attempt: 1}
	headers, err := env.EncodeHeaders(CoreMaxHeaderBytes)
	require.NoError(t, err)
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan bool, 1)
	go func() {
		done <- dispatchMessage(runner, parent, driver.InboundMessage{Destination: "brokerkit.test.orders.created.medium", Headers: headerSlice(headers), Body: []byte(`{}`), Settle: settler}, &Envelope{}, new(bool), &deliveryState{})
	}()
	waitSignal(t, started, time.Second, "handler start")
	runner.mu.Lock()
	runner.draining = true
	runner.mu.Unlock()
	cancel()
	releaseHandler()
	require.True(t, waitCh(t, done, time.Second, "dispatch finish"))
	waitSignal(t, settled, time.Second, "settlement")
	settler.mu.Lock()
	require.True(t, settler.acked && !settler.nacked)
	settler.mu.Unlock()
}
