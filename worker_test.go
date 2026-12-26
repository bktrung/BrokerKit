package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
	"github.com/bktrung/brokerkit/internal/sched"
)

func TestPipelineErrorCancelsTheGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		var generation context.Context
		d.consumerOpenHook = func(ctx context.Context, _ string) error { generation = ctx; return nil }
		done, _ := goRun(t, &Runner{client: client, subscription: Subscription{Name: "orders"}})
		require.ErrorContains(t, <-done, "sched: at least one lane is required")
		require.Error(t, generation.Err())
		require.Equal(t, int32(1), (<-d.created).drainCalls.Load())
	})
}

func TestUnknownLaneRoutesToTheFallbackLane(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var output logSink
		d, client := newReconnectTest(t, 0, WithLogger(slog.New(slog.NewTextHandler(&output, nil))))
		var handled atomic.Int32
		runner := reconnectSub(t, client, "orders", func(context.Context, *Event) error { handled.Add(1); return nil },
			func(s *Subscription) { s.Priorities = []Priority{PriorityHigh} })
		consumer, done, cancel := startConsuming(t, d, runner)
		requireHandles(t, consumer, &handled) // a message of medium priority
		require.Equal(t, 1, strings.Count(output.String(), "brokerkit unknown delivery lane; routing to fallback lane"))
		require.Contains(t, output.String(), "lane=orders.created.medium.main")
		cancel()
		require.NoError(t, <-done)
	})
}

// lostSettler belongs to a delivery that moved to another consumer.
type lostSettler struct{ stubDelivery }

func (*lostSettler) Start() error { return driver.ErrDeliveryLost }

func TestLostDeliveryFreesItsWorkerLaneAndKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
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
		lost, kept := make([]lostSettler, 20), &stubDelivery{}
		deliveries := make(chan delivery, len(lost)+1)
		send := func(id string, settler driver.Settler) {
			message := retryBridgeMessage(t, settleEnv(id), settler)
			message.Key = []byte("k")
			deliveries <- acceptDelivery(runner, message)
		}
		for i := range lost {
			send("lost", &lost[i])
		}
		send("kept", kept)
		close(deliveries)
		require.NoError(t, runDispatchPipeline(runner, context.Background(), deliveries, 1))
		require.Equal(t, []string{"kept"}, handled)
		require.Equal(t, 1, kept.acks())
		for i := range lost {
			require.Zero(t, lost[i].acks()+len(lost[i].nacks()), "a lost delivery must not be settled")
		}
		require.Zero(t, runner.inflight.Len())
		points := observer.pointsOf(ObserverDeliveryLost)
		require.Len(t, points, len(lost))
		require.Equal(t, "lost", points[0].MessageID)
	})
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
}

func newLevelRecorder() *levelRecorder                          { return &levelRecorder{} }
func (*levelRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (h *levelRecorder) WithAttrs([]slog.Attr) slog.Handler     { return h }
func (h *levelRecorder) WithGroup(string) slog.Handler          { return h }
func (h *levelRecorder) Handle(_ context.Context, record slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, record.Clone())
	return nil
}

func (h *levelRecorder) snapshot() []slog.Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]slog.Record(nil), h.records...)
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
	const notification, failure = "brokerkit consumer notification", "brokerkit consumer error"
	for _, tc := range []struct {
		name       string
		err        error
		want, none string
		level      slog.Level
	}{
		{"notification", &driver.Error{Driver: "inmem", Op: "consumer", K: driver.KindNotification, Err: errors.New("partitions assigned")}, notification, failure, slog.LevelInfo},
		{"transient", &driver.Error{Driver: "inmem", Op: "consumer", K: driver.KindTransient, Err: errors.New("connection lost")}, failure, notification, slog.LevelError},
		{"unclassified", errors.New("connection lost"), failure, notification, slog.LevelError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rec := newLevelRecorder()
				client, runner, consumer := newLoggerConsumerRunner(t, slog.New(rec), nil)
				t.Cleanup(func() { _ = client.Close(context.Background()) })
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan error, 1)
				go func() { done <- consumeRunnerErrors(runner, ctx) }()
				consumer.errs <- tc.err
				synctest.Wait()
				cancel()
				require.NoError(t, <-done)
				records := rec.snapshot()
				logged := recordsWithMessage(records, tc.want)
				require.Len(t, logged, 1)
				require.Equal(t, tc.level, logged[0].Level)
				require.Empty(t, recordsWithMessage(records, tc.none))
				for _, r := range records {
					require.LessOrEqual(t, r.Level, tc.level)
				}
			})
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

// The cancellation comes while the fetch loop is blocked inside enqueueDelivery. Returning from there
// without the drain would leave handed-over messages unsettled and make Stop fail.
func TestFetchRunnerDrainsWhenCancelledDuringHandOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, runner, consumer := newSettlementOrderingRunner(t)
		settler := &stubDelivery{}
		consumer.messages <- ordersMessage(t, "refused-hand-over", settler)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- fetchRunner(runner, ctx, make(chan delivery)) }() // nothing takes the delivery
		synctest.Wait()
		require.Equal(t, 1, runner.inflight.Len())
		cancel()
		require.NoError(t, <-done)
		require.True(t, consumer.drained)
		require.Len(t, settler.nacks(), 1)
		require.Zero(t, settler.acks())
		require.Zero(t, runner.inflight.Len())
	})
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

// leftoverFixture is a consuming runner whose handlers or callbacks outlive their time. Such leftover
// work still occupies the runner, which fails once there is as much of it as Concurrency allows.
type leftoverFixture struct {
	driver   *reconnectTestDriver
	client   *Client
	runner   *Runner
	consumer *reconnectTestConsumer
	done     <-chan error
	timeout  time.Duration // of a handler
}

// A callback gets one second, the least it can have.
const leftoverCallbackTimeout = time.Second

func newLeftoverFixture(t *testing.T, concurrency int, handler HandlerFunc, modify ...func(*Subscription)) *leftoverFixture {
	t.Helper()
	d, client := newReconnectTest(t, 0)
	modify = append(modify, func(s *Subscription) { s.Concurrency, s.Prefetch = concurrency, concurrency })
	runner := reconnectSub(t, client, "orders", handler, modify...)
	consumer, done, _ := startConsuming(t, d, runner)
	return &leftoverFixture{driver: d, client: client, runner: runner, consumer: consumer, done: done, timeout: runner.subscription.HandlerTimeout}
}

func (f *leftoverFixture) send(t *testing.T, id string) *stubDelivery {
	t.Helper()
	settler := &stubDelivery{}
	f.consumer.send(ordersMessage(t, id, settler))
	synctest.Wait()
	return settler
}

// leaveHandler sends a message whose handler hangs, and waits until the runner gives it back.
func (f *leftoverFixture) leaveHandler(t *testing.T, id string) {
	t.Helper()
	settler := f.send(t, id)
	synctest.Sleep(stuckAbortMultiplier*f.timeout - time.Nanosecond)
	require.Empty(t, settler.nacks())
	synctest.Sleep(time.Nanosecond)
	require.Equal(t, []driver.NackOptions{{Requeue: true}}, settler.nacks())
	require.Zero(t, settler.acks())
}

func (f *leftoverFixture) requireRunning(t *testing.T) {
	t.Helper()
	require.Empty(t, f.done)
	require.NoError(t, f.client.Health(context.Background()))
}

func (f *leftoverFixture) requireFailed(t *testing.T) {
	t.Helper()
	require.Len(t, f.done, 1, "Run did not return")
	err := <-f.done
	requireFatal(t, err)
	require.ErrorContains(t, err, "subscription orders leftover goroutine budget exhausted")
	require.ErrorContains(t, f.client.Health(context.Background()), "subscription orders")
	require.True(t, f.consumer.closed.Load())
}

func TestRunnerFailsAtLeftoverHandlerBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hang, started := newHoldGate(t), 0
		f := newLeftoverFixture(t, 2, func(context.Context, *Event) error { started++; hang.pass(); return nil })
		f.leaveHandler(t, "always-hangs")
		f.requireRunning(t)
		f.leaveHandler(t, "always-hangs")
		f.requireFailed(t)
		require.Equal(t, 2, started)

		start := time.Now()
		_ = f.runner.Drain(context.Background())
		_ = f.client.Close(context.Background())
		require.Zero(t, time.Since(start), "Drain or Close waited for a leftover handler")
	})
}

func TestTerminalCallbackSharesLeftoverBudget(t *testing.T) {
	for _, deadLetter := range []bool{false, true} {
		name := "discarded"
		if deadLetter {
			name = "dead-letter"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				hang := newHoldGate(t)
				var callback context.Context
				hangCallback := func(ctx context.Context) { callback = ctx; hang.pass() }
				f := newLeftoverFixture(t, 2, func(_ context.Context, ev *Event) error {
					switch {
					case ev.ID() == "leftover":
						hang.pass()
						return nil
					case deadLetter:
						return Terminal(errors.New("dead-letter this delivery"))
					}
					return Drop(errors.New("discard this delivery"))
				}, func(s *Subscription) {
					s.OnDeadLetter = func(ctx context.Context, _ DeadLettered) { hangCallback(ctx) }
					s.OnDiscarded = func(ctx context.Context, _ Discarded) { hangCallback(ctx) }
				})
				f.leaveHandler(t, "leftover")

				var publishedBeforeAck int32
				settler := &stubDelivery{onAck: func(context.Context) error {
					publishedBeforeAck = f.driver.connAt(0).publishes.Load()
					return nil
				}}
				f.consumer.send(ordersMessage(t, "terminal", settler))
				synctest.Wait()
				require.Equal(t, 1, settler.acks())
				require.Empty(t, settler.nacks())
				require.Equal(t, deadLetter, publishedBeforeAck == 1)
				deadline, ok := callback.Deadline()
				require.True(t, ok)
				require.Equal(t, leftoverCallbackTimeout, time.Until(deadline))
				synctest.Sleep(leftoverCallbackTimeout - time.Nanosecond)
				require.NoError(t, callback.Err())
				f.requireRunning(t)
				synctest.Sleep(time.Nanosecond)
				require.ErrorIs(t, callback.Err(), context.DeadlineExceeded)
				f.requireFailed(t)
			})
		})
	}
}

func TestCallbackBurstStopsNewUserWorkAtThreshold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hang := newHoldGate(t)
		var handlers, callbacks, returned atomic.Int32
		f := newLeftoverFixture(t, 1, func(context.Context, *Event) error { handlers.Add(1); return Drop(errors.New("discard")) },
			func(s *Subscription) {
				s.OnDiscarded = func(context.Context, Discarded) { callbacks.Add(1); hang.pass(); returned.Add(1) }
			})
		for _, id := range []string{"a", "b"} {
			require.Equal(t, 1, f.send(t, id).acks())
		}
		require.Equal(t, int32(2), callbacks.Load())
		synctest.Sleep(leftoverCallbackTimeout)
		f.requireFailed(t)
		hang.open()
		synctest.Wait()
		require.Equal(t, int32(2), returned.Load())

		// Leftovers that return must not reopen admission, even on a live parent context.
		runnerNotifyDiscarded(f.runner, context.Background(), Discarded{})
		dispatchMessage(f.runner, context.Background(), ordersMessage(t, "after-threshold", &stubDelivery{}), &Envelope{}, new(bool), &deliveryState{})
		f.runner.asyncGroup.Wait()
		require.Equal(t, [2]int32{2, 2}, [2]int32{handlers.Load(), callbacks.Load()}, "[handlers, callbacks]")
		require.Error(t, f.client.Health(context.Background()))
	})
}

func TestLeftoversSurviveConsumerGenerationRebuild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hang := newHoldGate(t)
		f := newLeftoverFixture(t, 2, func(_ context.Context, ev *Event) error {
			if ev.ID() == "leftover" {
				hang.pass()
			}
			return Drop(errors.New("discard"))
		}, func(s *Subscription) { s.OnDiscarded = func(context.Context, Discarded) { hang.pass() } })
		f.leaveHandler(t, "leftover")
		f.repair(t)
		require.Equal(t, 1, f.send(t, "new-generation").acks())
		synctest.Sleep(leftoverCallbackTimeout - time.Nanosecond)
		f.requireRunning(t)
		synctest.Sleep(time.Nanosecond)
		f.requireFailed(t)
	})
}

func (f *leftoverFixture) repair(t *testing.T) {
	t.Helper()
	failed := f.consumer
	failed.sendError(consumerTransient(f.driver, "lane closed"))
	f.consumer = <-f.driver.created
	requireTeardowns(t, failed, 0, 1)
	require.Equal(t, 1, f.driver.OpenCount())
	synctest.Wait()
}

// A callback that a repair cancels is leftover only if it is still running when its deadline passes.
func TestCallbackCancelledByRepairCountsAtItsDeadline(t *testing.T) {
	for _, returns := range []bool{false, true} {
		t.Run(fmt.Sprintf("returns %v", returns), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				callback := newHoldGate(t)
				var callbackCtx context.Context
				f := newLeftoverFixture(t, 1, func(_ context.Context, ev *Event) error {
					if ev.ID() == "after" {
						return nil
					}
					return Drop(errors.New("discard"))
				}, func(s *Subscription) {
					s.OnDiscarded = func(ctx context.Context, _ Discarded) { callbackCtx = ctx; callback.pass() }
				})
				start := time.Now()
				require.Equal(t, 1, f.send(t, "cancelled").acks())
				f.repair(t)
				require.ErrorIs(t, callbackCtx.Err(), context.Canceled)
				require.Equal(t, 1, f.send(t, "after").acks())
				if returns {
					callback.open()
				}
				synctest.Sleep(time.Until(start.Add(leftoverCallbackTimeout)) - time.Nanosecond)
				f.requireRunning(t)
				synctest.Sleep(time.Nanosecond)
				if returns {
					f.requireRunning(t)
				} else {
					f.requireFailed(t)
				}
			})
		})
	}
}

// The drain at the end of a run sets only the owner's flag, so the lifecycle state is the only sign
// that the runner is ending.
func TestRunnerOwnDrainDoesNotCountCallbackAtItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hang, stop := newHoldGate(t), newHoldGate(t)
		f := newLeftoverFixture(t, 1, func(context.Context, *Event) error { return Drop(errors.New("discard")) },
			func(s *Subscription) { s.OnDiscarded = func(context.Context, Discarded) { hang.pass() } })
		f.client.config.Lifecycle.DrainTimeout, f.client.config.Lifecycle.CloseTimeout = time.Hour, time.Hour
		f.consumer.onStop = stop.hold
		require.Equal(t, 1, f.send(t, "callback-at-own-drain").acks())
		f.consumer.close()
		<-stop.entered
		require.Equal(t, lifecycle.Draining, runnerState(f.runner))
		synctest.Sleep(leftoverCallbackTimeout)
		f.requireRunning(t)
		stop.open()
		require.NoError(t, <-f.done)
		require.NoError(t, f.client.Health(context.Background()))
	})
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
			conn := &stubConn{caps: driver.Capabilities{OrderedByKey: true, OrderedByPartition: true, ConsumerScaling: driver.ScalingPartitionBound}}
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
			clk := clock.NewFake(time.Unix(100, 0))
			client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, tc.topic, withClock(clk))
			defer func() { _ = client.Close(context.Background()) }()
			if tc.handler != nil {
				runner.subscription.Handlers = map[string]Handler{tc.topic + ".v1": tc.handler}
			}
			var got []byte
			var deadline time.Time
			done := make(chan struct{})
			if tc.deadLetter {
				runner.subscription.OnDeadLetter = func(ctx context.Context, d DeadLettered) { got = d.Body; deadline, _ = ctx.Deadline(); close(done) }
			} else {
				runner.subscription.OnDiscarded = func(ctx context.Context, d Discarded) { got = d.Body; deadline, _ = ctx.Deadline(); close(done) }
			}
			want := append([]byte(nil), tc.body...)
			require.True(t, dispatchMessage(runner, context.Background(), terminalBodyMessage(t, tc.env, tc.headers, tc.body, &dispatchSettler{}), &Envelope{}, new(bool), &deliveryState{}))
			waitSignal(t, done, time.Second, tc.name+" callback")
			require.Equal(t, clk.Now().Add(terminalNotificationTimeout), deadline)
			// A driver may recycle the buffer once the delivery is settled, so the callback must
			// hold a copy.
			for i := range tc.body {
				tc.body[i] = 'X'
			}
			require.Equal(t, string(want), string(got))
		})
	}
}

// A generation is cancelled while its runner drains. The drain owns the running handler then, so its
// result still counts, and only a stuck handler has its message given back.
func TestDrainIgnoresParentCancellationUntilTheHandlerIsStuck(t *testing.T) {
	const timeout = 10 * time.Millisecond
	for _, tc := range []struct {
		name     string
		cancelAt time.Duration
		returns  bool
	}{
		{"handler returns after a cancellation in the first phase", 0, true},
		{"handler returns after a cancellation in the second phase", stuckPhaseMultiplier * timeout, true},
		{"handler is stuck after a cancellation in the first phase", 0, false},
		{"handler is stuck after a cancellation in the second phase", stuckPhaseMultiplier * timeout, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				handler, settler, producer := newHoldGate(t), &stubDelivery{}, &stubProducer{}
				client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{conn: &stubConn{producer: producer}}))
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close(context.Background()) })
				subscription := pipelineTestSubscription(func(context.Context, *Event) error { handler.pass(); return nil })
				subscription.HandlerTimeout = timeout
				runner := &Runner{client: client, subscription: subscription, settleCtx: context.Background()}
				parent, cancel := context.WithCancel(context.Background())
				defer cancel()
				done := make(chan struct{})
				go func() {
					processDelivery(runner, parent, acceptDelivery(runner, ordersMessage(t, "drained", settler)))
					close(done)
				}()
				synctest.Sleep(tc.cancelAt)
				runner.mu.Lock()
				runner.draining = true
				runner.mu.Unlock()
				cancel()
				synctest.Sleep(stuckAbortMultiplier*timeout - tc.cancelAt - time.Nanosecond)
				require.Zero(t, settler.acks()+len(settler.nacks()))
				if tc.returns {
					handler.open()
				}
				<-done
				if tc.returns {
					require.Equal(t, 1, settler.acks())
					require.Empty(t, settler.nacks())
				} else {
					require.Zero(t, settler.acks())
					require.Equal(t, []driver.NackOptions{{Requeue: true}}, settler.nacks())
				}
				require.Empty(t, producer.published())
			})
		})
	}
}

// panicTimerClock panics on one timer, which stands for a defect in the delivery path.
type panicTimerClock struct {
	clock.Clock
	panicNext atomic.Bool
}

func (c *panicTimerClock) Timer(d time.Duration) clock.Timer {
	if c.panicNext.CompareAndSwap(true, false) {
		panic("timer panic")
	}
	return c.Clock.Timer(d)
}

func TestProcessDeliveryRecoversDispatchPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, handler := &panicTimerClock{Clock: clock.NewReal()}, newHoldGate(t)
		observer, producer, settler := &stubObserver{}, &stubProducer{}, &stubDelivery{}
		client, err := New(context.Background(), testClientConfig(t),
			WithDriver(&stubDriver{conn: &stubConn{producer: producer}}), WithObserver(observer), withClock(clk))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		runner := &Runner{client: client, subscription: pipelineTestSubscription(func(context.Context, *Event) error { handler.pass(); return nil })}
		clk.panicNext.Store(true)
		processDelivery(runner, context.Background(), acceptDelivery(runner, ordersMessage(t, "panic-dispatch", settler)))

		require.Len(t, producer.published(), 1)
		copied := producer.published()[0][0]
		require.Equal(t, "brokerkit.test.orders.created.dlq.orders", copied.Destination)
		require.Equal(t, ReasonPanic.String(), headerValue(copied.Headers, "brokerkitdeathreason"))
		require.Equal(t, 1, settler.acks())
		require.Empty(t, settler.nacks())
		points := observer.pointsOf(ObserverDeadLetterPublished)
		require.Len(t, points, 1)
		require.Equal(t, ReasonPanic, points[0].Reason)
	})
}
