package brokerkit

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
)

var errRefusedCopy = errors.New("the topic does not accept writes")

// holdFixture runs a subscription whose copies are published by answer. Messages whose ID starts
// with "terminal" are dead-lettered, those with "retry" are retried, and the rest succeed.
type holdFixture struct {
	t        *testing.T
	client   *Client
	runner   *Runner
	driver   *stubDriver
	conn     *stubConn
	recorder *errorHandlerRecorder
	observer *stubObserver
	runDone  chan error
	gate     chan struct{} // a "gated" handler waits for it

	mu        sync.Mutex
	answer    func(ctx context.Context, id string) error
	consumers []*stubConsumer
	started   []string
	published []string
}

func newHoldFixture(t *testing.T, answer func(ctx context.Context, id string) error) *holdFixture {
	t.Helper()
	f := &holdFixture{
		t: t, answer: answer, recorder: newErrorHandlerRecorder(), observer: &stubObserver{},
		runDone: make(chan error, 1), gate: make(chan struct{}),
	}
	producer := &stubProducer{onPublish: func(ctx context.Context, messages ...driver.OutboundMessage) error {
		id := headerValue(messages[0].Headers, "id")
		f.mu.Lock()
		answer := f.answer
		f.mu.Unlock()
		if err := answer(ctx, id); err != nil {
			return err
		}
		f.mu.Lock()
		f.published = append(f.published, id)
		f.mu.Unlock()
		return nil
	}}
	f.conn = &stubConn{
		onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) { return producer, nil },
		onConsume: func(context.Context, driver.ConsumerConfig) (driver.Consumer, error) {
			consumer := newStubConsumer()
			f.mu.Lock()
			f.consumers = append(f.consumers, consumer)
			f.mu.Unlock()
			return consumer, nil
		},
	}
	f.driver = &stubDriver{name: "inmem", conn: f.conn}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(f.driver), WithErrorHandler(f.recorder.handle), WithObserver(f.observer))
	require.NoError(t, err)
	f.client = client
	f.runner, err = client.Subscribe(context.Background(), Subscription{
		Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}, Concurrency: 4,
		Retry: RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}}, HandlerTimeout: 30 * time.Second,
		Handlers: map[string]Handler{"orders.created.v1": HandlerFunc(func(_ context.Context, event *Event) error {
			f.mu.Lock()
			f.started = append(f.started, event.ID())
			f.mu.Unlock()
			if strings.Contains(event.ID(), "gated") {
				<-f.gate
			}
			switch {
			case strings.HasPrefix(event.ID(), "terminal"):
				return Terminal(errors.New("bad message"))
			case strings.HasPrefix(event.ID(), "retry"):
				return errors.New("temporary")
			}
			return nil
		})},
	})
	require.NoError(t, err)
	go func() { f.runDone <- f.runner.Run(context.Background()) }()
	synctest.Wait()
	t.Cleanup(func() {
		require.NoError(t, client.Close(context.Background()))
		<-client.supervisorDone
	})
	return f
}

func refuse(context.Context, string) error { return refusedAs(driver.KindTransient) }

func refusedAs(kind driver.Kind) error {
	return &driver.Error{Driver: "inmem", Op: "publish", K: kind, Err: errRefusedCopy}
}

func (f *holdFixture) setAnswer(answer func(ctx context.Context, id string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answer = answer
}

// deliver hands the current consumer one message and lets the subscription do all it can with it.
func (f *holdFixture) deliver(id string) *stubDelivery {
	f.t.Helper()
	settler := &stubDelivery{}
	f.mu.Lock()
	consumer := f.consumers[len(f.consumers)-1]
	f.mu.Unlock()
	consumer.messages <- retryBridgeMessage(f.t, successorTestEnvelope(id), settler)
	synctest.Wait()
	return settler
}

func (f *holdFixture) handlersStarted() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.started)
}

func (f *holdFixture) copies() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.published)
}

func (f *holdFixture) requireHolding(cause string) {
	f.t.Helper()
	err := f.client.Ready(context.Background())
	require.ErrorContains(f.t, err, "brokerkit: subscription orders waits to publish a retry or dead-letter copy: ")
	require.ErrorContains(f.t, err, cause)
	require.NoError(f.t, f.client.Health(context.Background()))
}

func (f *holdFixture) requireRunning() {
	f.t.Helper()
	require.NoError(f.t, f.client.Ready(context.Background()))
	require.NoError(f.t, f.client.Health(context.Background()))
	require.Empty(f.t, f.runDone)
}

func requireRequeuedOnce(t *testing.T, settler *stubDelivery) {
	t.Helper()
	require.Zero(t, settler.acks())
	require.Equal(t, []driver.NackOptions{{Requeue: true}}, settler.nacks())
}

func TestRefusedCopyHoldsTheSubscription(t *testing.T) {
	for _, id := range []string{"terminal", "retry"} {
		t.Run(id, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newHoldFixture(t, refuse)
				held := f.deliver(id)
				time.Sleep(time.Second)
				waiting := f.deliver("later")
				time.Sleep(10 * time.Minute)
				f.requireHolding(errRefusedCopy.Error())
				require.Empty(t, f.runDone)
				require.Equal(t, []string{id}, f.handlersStarted(), "no new message starts during a hold")
				require.Zero(t, held.acks())
				require.Empty(t, held.nacks())

				f.setAnswer(func(context.Context, string) error { return nil })
				time.Sleep(holdMaxWait)
				f.requireRunning()
				require.Equal(t, []string{id}, f.copies())
				require.Equal(t, 1, held.acks())
				require.Equal(t, 1, waiting.acks())
				require.Equal(t, 1, f.recorder.count(), "the error handler hears of a hold once")
				require.Equal(t, id, f.recorder.calls[0].event.ID())
				handoff, ok := errors.AsType[*successorHandoffError](f.recorder.calls[0].err)
				require.True(t, ok)
				require.ErrorIs(t, handoff, errRefusedCopy)
				wantFailed := 0
				if id == "terminal" {
					wantFailed = 1
				}
				require.Len(t, f.observer.pointsOf(ObserverDeadLetterFailed), wantFailed)
				require.Len(t, f.driver.opens(), 1, "the connection answers pings, so it stays")
			})
		})
	}
}

func TestReadyFailsWhileACopyWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newHoldFixture(t, refuse)
		f.requireRunning()
		f.deliver("terminal")
		time.Sleep(time.Second)
		f.requireHolding(errRefusedCopy.Error())
		f.setAnswer(func(context.Context, string) error { return nil })
		time.Sleep(holdMaxWait)
		f.requireRunning()
	})
}

func TestHangingCopyHoldsTheSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newHoldFixture(t, func(ctx context.Context, _ string) error {
			select {
			case <-time.After(time.Minute):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		held := f.deliver("terminal")
		time.Sleep(holdAfter - time.Millisecond)
		synctest.Wait()
		f.requireRunning()
		time.Sleep(time.Millisecond)
		synctest.Wait()
		f.requireHolding(errCopyStillPublishing.Error())
		require.Equal(t, 1, f.recorder.count())
		f.deliver("later")
		require.Equal(t, []string{"terminal"}, f.handlersStarted())
		time.Sleep(time.Minute)
		f.requireRunning()
		require.Equal(t, 1, held.acks())
		require.Equal(t, []string{"terminal", "later"}, f.handlersStarted())
	})
}

func TestHoldLastsUntilEveryCopyIsPublished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newHoldFixture(t, refuse)
		first, second := f.deliver("terminal-gated-1"), f.deliver("terminal-gated-2")
		close(f.gate)
		time.Sleep(time.Second)
		f.deliver("later")
		f.setAnswer(func(_ context.Context, id string) error {
			if id == "terminal-gated-1" {
				return nil
			}
			return refusedAs(driver.KindTransient)
		})
		time.Sleep(time.Minute)
		require.Equal(t, 1, first.acks())
		require.Zero(t, second.acks())
		f.requireHolding(errRefusedCopy.Error())
		require.Len(t, f.handlersStarted(), 2)
		f.setAnswer(func(context.Context, string) error { return nil })
		time.Sleep(holdMaxWait)
		f.requireRunning()
		require.Equal(t, 1, second.acks())
		require.Len(t, f.handlersStarted(), 3)
		require.Equal(t, 1, f.recorder.count())
	})
}

func TestDrainDuringAHoldRequeuesTheMessage(t *testing.T) {
	for name, answer := range map[string]func(context.Context, string) error{
		"refused": refuse,
		"hanging": func(ctx context.Context, _ string) error { <-ctx.Done(); return ctx.Err() },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newHoldFixture(t, answer)
				held := f.deliver("terminal")
				time.Sleep(time.Minute)
				start := time.Now()
				require.NoError(t, f.runner.Drain(context.Background()))
				require.Zero(t, time.Since(start))
				require.NoError(t, <-f.runDone)
				requireRequeuedOnce(t, held)
				require.NoError(t, f.runner.holds.waiting())
			})
		})
	}
}

func TestCopyThatFirstFailsDuringADrainRequeuesTheMessage(t *testing.T) {
	for name, answer := range map[string]func(context.Context, string) error{
		"refused": refuse,
		"hanging": func(ctx context.Context, _ string) error { <-ctx.Done(); return ctx.Err() },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newHoldFixture(t, answer)
				held := f.deliver("terminal-gated")
				drained := make(chan error, 1)
				go func() { drained <- f.runner.Drain(context.Background()) }()
				synctest.Wait()
				require.Empty(t, drained)
				start := time.Now()
				close(f.gate)
				require.NoError(t, <-drained)
				require.LessOrEqual(t, time.Since(start), holdAfter)
				require.NoError(t, <-f.runDone)
				requireRequeuedOnce(t, held)
				require.Len(t, f.driver.opens(), 1)
			})
		})
	}
}

// A drain gives a copy that is on its way the same 5 seconds as one that starts during the drain.
func TestDrainWaitsForACopyOnItsWay(t *testing.T) {
	for _, tc := range []struct {
		name   string
		needs  time.Duration
		stored bool
	}{{"healthy broker", 20 * time.Millisecond, true}, {"hanging broker", time.Hour, false}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newHoldFixture(t, func(ctx context.Context, _ string) error {
					select {
					case <-time.After(tc.needs):
						return nil
					case <-ctx.Done():
						return &driver.Error{Driver: "inmem", Op: "publish", K: driver.KindTransient, Err: ctx.Err()}
					}
				})
				sent := f.deliver("terminal")
				time.Sleep(10 * time.Millisecond)
				start := time.Now()
				require.NoError(t, f.runner.Drain(context.Background()))
				require.LessOrEqual(t, time.Since(start), holdAfter)
				require.NoError(t, <-f.runDone)
				if !tc.stored {
					requireRequeuedOnce(t, sent)
					return
				}
				require.Equal(t, 1, sent.acks())
				require.Empty(t, sent.nacks())
				require.Equal(t, []string{"terminal"}, f.copies())
				require.Empty(t, f.observer.pointsOf(ObserverDeadLetterFailed))
				require.Zero(t, f.recorder.count())
			})
		})
	}
}

func TestHeldCopyThatBecomesTooLargeIsDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newHoldFixture(t, refuse)
		held := f.deliver("terminal")
		time.Sleep(time.Second)
		f.setAnswer(func(context.Context, string) error { return refusedAs(driver.KindTooLarge) })
		time.Sleep(holdMaxWait)
		f.requireRunning()
		require.Equal(t, 1, held.acks())
		require.Equal(t, 2, f.recorder.count(), "one call for the hold and one for the drop")
		require.ErrorContains(t, f.recorder.calls[1].err, "brokerkit: message dropped")
		require.Len(t, f.observer.pointsOf(ObserverDeadLetterFailed), 1)
		require.Len(t, f.observer.pointsOf(ObserverPoisonRejected), 1)
	})
}

// A repair leaves a settlement window open that a drain does not cancel. A copy published on that
// window would fail when it expires.
func TestCopyAfterARepairOutlastsTheDrainTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newHoldFixture(t, refuse)
		first := f.deliver("terminal")
		time.Sleep(time.Minute)
		f.mu.Lock()
		broken := f.consumers[0]
		f.mu.Unlock()
		broken.errors <- &driver.Error{Driver: "inmem", Op: "consumer", K: driver.KindTransient, Err: errors.New("lane closed")}
		synctest.Wait()
		requireRequeuedOnce(t, first)
		f.requireRunning()
		require.Len(t, f.conn.consumers(), 2)

		publishFor := 2 * f.client.config.Lifecycle.DrainTimeout
		f.setAnswer(func(ctx context.Context, _ string) error {
			select {
			case <-time.After(publishFor):
				return nil
			case <-ctx.Done():
				return &driver.Error{Driver: "inmem", Op: "publish", K: driver.KindTransient, Err: ctx.Err()}
			}
		})
		second := f.deliver("terminal-again")
		time.Sleep(publishFor + time.Second)
		require.Equal(t, 1, second.acks())
		require.Equal(t, []string{"terminal-again"}, f.copies())
		f.requireRunning()
		require.Len(t, f.driver.opens(), 1, "no reconnect while the connection answers pings")
	})
}

func TestHoldEndsWhenPublishingPanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, runner := newRetryBridgeRunner(t, &dispatchProducer{}, "orders.created")
		defer func() { _ = client.Close(context.Background()) }()
		rounds := 0
		spec := successorPublishSpec{
			op: "retry", event: func() *Event { return nil }, neverPublishable: successorNeverPublishable,
			encode: func(context.Context) (*headerList, error) {
				if rounds++; rounds == 1 {
					return headerListOf(map[string]string{}), nil
				}
				panic("broken header")
			},
		}
		client.producerHandle = &retryBridgeFailingProducer{}
		require.Panics(t, func() {
			_ = publishSuccessorCopy(runner, t.Context(), driver.InboundMessage{}, &deliveryState{}, spec)
		})
		require.Equal(t, 2, rounds)
		require.NoError(t, runner.holds.waiting())
		require.Zero(t, runner.holds.count)
	})
}

// Only a poison message may be dropped because its dead-letter destination is missing, and only a copy
// that is too large counts as never publishable. Any other refusal has to wait, or a message is lost.
func TestCopyThatMayStillBePublishedIsNotDropped(t *testing.T) {
	for name, refusal := range map[string]error{
		"missing destination": &driver.Error{Driver: "inmem", Op: "publish", K: driver.KindNotFound, Err: driver.ErrDestinationMissing},
		"fatal refusal":       refusedAs(driver.KindFatal),
		"permission":          refusedAs(driver.KindPermission),
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newHoldFixture(t, func(context.Context, string) error { return refusal })
				held := f.deliver("terminal")
				time.Sleep(10 * time.Minute)
				f.requireHolding(refusal.Error())
				require.Zero(t, held.acks())
				require.Empty(t, f.observer.pointsOf(ObserverPoisonRejected))
				f.setAnswer(func(context.Context, string) error { return nil })
				time.Sleep(holdMaxWait)
				f.requireRunning()
				require.Equal(t, 1, held.acks())
			})
		})
	}
}

func TestHoldWaitsLongerAfterEveryAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts []time.Time
		f := newHoldFixture(t, func(context.Context, string) error {
			attempts = append(attempts, time.Now())
			return refusedAs(driver.KindTransient)
		})
		f.deliver("terminal")
		time.Sleep(3 * time.Minute)
		synctest.Wait()
		var waits []float64
		for i := range attempts[1:] {
			if wait := attempts[i+1].Sub(attempts[i]); wait >= holdFirstWait { // shorter waits are between the attempts of one round
				waits = append(waits, wait.Seconds())
			}
		}
		require.Equal(t, []float64{1, 2, 4, 8, 16, 30, 30, 30, 30}, waits)
	})
}

// The ping after a failed copy decides about the connection. A drain has no reason to wait for it.
func TestDrainDoesNotWaitForThePing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newHoldFixture(t, refuse)
		pinging := false
		f.conn.onPing = func(ctx context.Context) error {
			pinging = true
			<-ctx.Done()
			return ctx.Err()
		}
		held := f.deliver("terminal")
		time.Sleep(300 * time.Millisecond) // the first round has failed
		synctest.Wait()
		require.True(t, pinging)
		start := time.Now()
		require.NoError(t, f.runner.Drain(context.Background()))
		require.Less(t, time.Since(start), time.Second)
		requireRequeuedOnce(t, held)
	})
}
