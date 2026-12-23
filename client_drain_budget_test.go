package brokerkit

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

// newBudgetTestClient returns a client whose runner looks like one that wedged inside Run: it has
// started and its done channel never closes. The returned func releases it.
func newBudgetTestClient(t *testing.T) (*Client, *Runner, *clock.Fake, func()) {
	t.Helper()
	fake := clock.NewFake(time.Unix(0, 0))
	client, err := New(context.Background(), testClientConfig(t),
		WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}, consumer: newDispatchConsumer()}}),
		withClock(fake))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner := &Runner{
		client: client, subscription: Subscription{Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}},
		started: true, done: make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(runner.done) }) }
	t.Cleanup(release)
	return client, runner, fake, release
}

// TestZeroConsumerDrainTimeoutLeavesTheCallerContextAsTheOnlyBound pins that zero disables the
// bound. There is no hidden fallback, and the caller's context must still end the wait.
func TestZeroConsumerDrainTimeoutLeavesTheCallerContextAsTheOnlyBound(t *testing.T) {
	client, runner, fake, release := newBudgetTestClient(t)
	client.config.Lifecycle.ConsumerDrainTimeout = 0
	drained := make(chan error, 1)
	go func() { drained <- client.drainRunners(context.Background(), []*Runner{runner}) }()
	select {
	case err := <-drained:
		release()
		t.Fatalf("drainRunners returned %v with zero budget", err)
	case <-time.After(100 * time.Millisecond):
	}
	fake.Advance(24 * time.Hour)
	for range 50 {
		fake.Advance(time.Hour)
		select {
		case err := <-drained:
			release()
			t.Fatalf("zero ConsumerDrainTimeout fell back to a hidden bound: %v", err)
		default:
		}
		runtime.Gosched()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	cancelled := make(chan error, 1)
	go func() { cancelled <- client.drainRunners(ctx, []*Runner{runner}) }()
	require.ErrorIs(t, waitCh(t, cancelled, 2*time.Second, "drainRunners caller ctx"), context.DeadlineExceeded)
}

// TestCloseConsumerDrainBudgetIsThePublicContract covers the budget expiring against a wedged
// runner. Close names the phase and the deadline, admission stays shut, and no driver teardown has
// started. A retried Close finishes the same work once.
func TestCloseConsumerDrainBudgetIsThePublicContract(t *testing.T) {
	client, runner, fake, release := newBudgetTestClient(t)
	client.config.Lifecycle.ConsumerDrainTimeout = 5 * time.Second
	client.mu.Lock()
	client.runners[runner] = struct{}{}
	client.mu.Unlock()
	// The first publish creates the producer. Without it the close counts below would observe
	// nothing.
	_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
	require.NoError(t, err)
	producer := client.producerHandle.(*dispatchProducer)
	conn := client.current.conn.(*dispatchConn)

	closed := make(chan error, 1)
	go func() { closed <- client.Close(context.Background()) }()
	waitForFakeTimer(t, fake)
	concurrent := make(chan error, 1)
	go func() { concurrent <- client.Close(context.Background()) }()
	require.ErrorContains(t, waitCh(t, concurrent, 2*time.Second, "concurrent Close"), "client is closing")

	fake.Advance(5 * time.Second)
	err = waitCh(t, closed, 2*time.Second, "Close drain timeout")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "consumer drain")

	client.mu.Lock()
	life := client.lifecycleLocked()
	client.mu.Unlock()
	require.NotEqual(t, lifecycle.Draining, life)
	require.NotEqual(t, lifecycle.Closed, life)
	require.NotEqual(t, lifecycle.Ready, life)
	_, err = client.Subscribe(context.Background(), Subscription{Name: "late", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}})
	require.ErrorContains(t, err, "client is closing")
	_, err = client.Publisher().Publish(context.Background(), "orders.created", "payload")
	require.ErrorContains(t, err, "client is closed")
	require.ErrorContains(t, client.Health(context.Background()), "client is closing")
	require.Zero(t, producer.closeCount())
	require.Zero(t, conn.closeCount())

	release()
	retried := make(chan error, 1)
	go func() { retried <- client.Close(context.Background()) }()
	require.NoError(t, waitCh(t, retried, 2*time.Second, "retry Close"))
	require.Equal(t, 1, producer.closeCount())
	require.Equal(t, 1, conn.closeCount())
	client.mu.Lock()
	require.Equal(t, lifecycle.Closed, client.lifecycleLocked())
	client.mu.Unlock()
}

func TestDrainRunnersWaitsForEveryRunner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, first, _, releaseFirst := newBudgetTestClient(t)
		second := &Runner{
			client: client, subscription: Subscription{Name: "payments", Topics: []string{"payments.created"}, Priorities: []Priority{PriorityHigh}},
			started: true, done: make(chan struct{}),
		}
		var once sync.Once
		releaseSecond := func() { once.Do(func() { close(second.done) }) }
		t.Cleanup(releaseSecond)
		drained := make(chan error, 1)
		go func() { drained <- client.drainRunners(context.Background(), []*Runner{first, second}) }()
		releaseFirst()
		synctest.Wait()
		select {
		case err := <-drained:
			t.Fatalf("drainRunners returned %v while second runner was still draining", err)
		default:
		}
		releaseSecond()
		synctest.Wait()
		require.NoError(t, <-drained)
	})
}
