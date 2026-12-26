package brokerkit

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

func requireClosedOnce(t *testing.T, d *reconnectTestDriver, client *Client) {
	t.Helper()
	require.Equal(t, lifecycle.Closed, clientState(client))
	require.Equal(t, int32(1), d.connAt(0).producerCloses.Load())
	require.Equal(t, []int{0}, d.closes())
}

// A producer whose Close hangs may still use its connection, which has to wait. A second Close joins
// the one that hangs and does not start another.
func TestCloseJoinsAHungResourceClose(t *testing.T) {
	for _, tc := range []struct {
		name       string
		hang       func(*reconnectTestConn, *holdGate)
		connCloses []int // while the close hangs
	}{
		{"producer", func(c *reconnectTestConn, g *holdGate) { c.onProducerClose = g.hold }, nil},
		{"connection", func(c *reconnectTestConn, g *holdGate) { c.onClose = g.hold }, []int{0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, client := newReconnectTest(t, 0)
				publishSeed(t, client)
				conn, hung := d.connAt(0), newHoldGate(t)
				tc.hang(conn, hung)
				start := time.Now()
				first := make(chan error, 1)
				go func() { first <- client.Close(context.Background()) }()
				<-hung.entered
				require.ErrorContains(t, client.Health(context.Background()), "client is closing")
				require.ErrorContains(t, client.Close(context.Background()), "client is closing")
				require.Zero(t, time.Since(start), "Health and a concurrent Close do not wait")
				require.NotEqual(t, lifecycle.Closed, clientState(client))
				err := <-first
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.ErrorContains(t, err, "close phase")
				require.Equal(t, client.config.Lifecycle.CloseTimeout, time.Since(start))

				_, err = client.Publisher().Publish(context.Background(), "orders.created", "payload")
				require.ErrorContains(t, err, "client is closed")
				require.Equal(t, int32(1), conn.publishes.Load())
				retry := make(chan error, 1)
				go func() { retry <- client.Close(context.Background()) }()
				synctest.Wait()
				require.Empty(t, retry)
				require.Equal(t, int32(1), conn.producerCloses.Load())
				require.Equal(t, tc.connCloses, d.closes())
				hung.open()
				require.NoError(t, <-retry)
				requireClosedOnce(t, d, client)
			})
		})
	}
}

// The producer is gone once the connection fails to close. A late copy is refused then, and its
// original is delivered again.
func TestFailedConnectionCloseKeepsTheClientShut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		publishSeed(t, client)
		connErr := errors.New("conn close failed")
		d.connAt(0).onClose = func(context.Context) error { return connErr }
		for range 2 {
			err := client.Close(context.Background())
			require.True(t, err == connErr, "want the bare error, got %T(%v)", err, err) //nolint:errorlint // identity assertion
			require.Equal(t, lifecycle.Aborted, clientState(client))
			client.mu.Lock()
			require.True(t, client.producerTeardown)
			client.mu.Unlock()
			require.ErrorContains(t, publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created"}), "client is closed")
		}
		require.ErrorContains(t, client.requestReconnect(errors.New("connection lost"), 0), "client is closing")
		require.False(t, client.isReconnecting())
	})
}

func TestCloseSucceedsAfterARepairWhoseDrainFailed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		publishSeed(t, client)
		var handled atomic.Int32
		consumer, done, _ := startConsuming(t, d, namedRunner(t, client, "orders", &handled))
		consumer.onDrain = failTimes(1, errors.New("consumer drain failed"))
		consumer.sendError(consumerTransient(d, "lane closed"))
		requireHandles(t, <-d.created, &handled)
		require.Positive(t, consumer.drainCalls.Load())
		require.NoError(t, client.Close(context.Background()))
		require.NoError(t, <-done)
		requireClosedOnce(t, d, client)
	})
}

// parkRunner gives client a runner that looks like one wedged inside Run: it has started, and its
// done channel does not close before the returned func is called.
func parkRunner(t *testing.T, client *Client) (*Runner, func()) {
	t.Helper()
	runner := &Runner{
		client: client, subscription: Subscription{Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}},
		started: true, done: make(chan struct{}),
	}
	client.mu.Lock()
	client.runners[runner] = struct{}{}
	client.mu.Unlock()
	release := sync.OnceFunc(func() { close(runner.done) })
	t.Cleanup(release)
	return runner, release
}

// newBudgetTestClient returns a client on a fake clock with a runner that its last result releases.
func newBudgetTestClient(t *testing.T) (*Client, *Runner, *clock.Fake, func()) {
	t.Helper()
	fake := clock.NewFake(time.Unix(0, 0))
	client, err := New(context.Background(), testClientConfig(t),
		WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}, consumer: newDispatchConsumer()}}),
		withClock(fake))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner, release := parkRunner(t, client)
	return client, runner, fake, release
}

// Zero disables the bound, and the caller's context must still end the wait.
func TestZeroConsumerDrainTimeoutLeavesTheCallerContextAsTheOnlyBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, client := newReconnectTest(t, 0)
		client.config.Lifecycle.ConsumerDrainTimeout = 0
		runner, _ := parkRunner(t, client)
		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 24*time.Hour)
		defer cancel()
		require.ErrorIs(t, client.drainRunners(ctx, []*Runner{runner}), context.DeadlineExceeded)
		require.Equal(t, 24*time.Hour, time.Since(start))
	})
}

// The budget expires against a wedged runner. Close names the phase and the deadline, admission stays
// shut, and no resource is closed while the runner may use it. A later Close finishes the work once.
func TestCloseConsumerDrainBudgetIsThePublicContract(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		client.config.Lifecycle.ConsumerDrainTimeout = 5 * time.Second
		publishSeed(t, client)
		_, release := parkRunner(t, client)
		start := time.Now()
		closed := make(chan error, 1)
		go func() { closed <- client.Close(context.Background()) }()
		synctest.Wait()
		require.ErrorContains(t, client.Close(context.Background()), "client is closing")
		require.Zero(t, time.Since(start))
		err := <-closed
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "consumer drain")
		require.Equal(t, 5*time.Second, time.Since(start))

		require.Equal(t, lifecycle.Aborted, clientState(client))
		_, err = client.Subscribe(context.Background(), Subscription{Name: "late", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}})
		require.ErrorContains(t, err, "client is closing")
		_, err = client.Publisher().Publish(context.Background(), "orders.created", "payload")
		require.ErrorContains(t, err, "client is closed")
		require.ErrorContains(t, client.Health(context.Background()), "client is closing")
		require.Zero(t, d.connAt(0).producerCloses.Load())
		require.Empty(t, d.closes())
		release()
		require.NoError(t, client.Close(context.Background()))
		requireClosedOnce(t, d, client)
	})
}

func TestDrainRunnersWaitsForEveryRunner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, client := newReconnectTest(t, 0)
		first, releaseFirst := parkRunner(t, client)
		second, releaseSecond := parkRunner(t, client)
		drained := make(chan error, 1)
		go func() { drained <- client.drainRunners(context.Background(), []*Runner{first, second}) }()
		releaseFirst()
		synctest.Wait()
		require.Empty(t, drained)
		releaseSecond()
		require.NoError(t, <-drained)
	})
}

// A worker publishes a successor after Close began. Close must read the idle state when it waits: a
// value captured while nothing was publishing would make the wait a no-op.
func TestCloseDoesNotCloseProducerWhileSuccessorPublishInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, client := newReconnectTest(t, 0)
		publishSeed(t, client)
		conn, publish := d.connAt(0), newHoldGate(t)
		conn.onPublish = publish.hold
		_, release := parkRunner(t, client)
		closed, published := make(chan error, 1), make(chan error, 1)
		go func() { closed <- client.Close(context.Background()) }()
		synctest.Wait()
		require.Equal(t, lifecycle.Draining, clientState(client))
		go func() {
			published <- publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created", Body: []byte("{}")})
		}()
		<-publish.entered
		release()
		synctest.Wait()
		require.Empty(t, closed)
		require.Zero(t, conn.producerCloses.Load())
		publish.open()
		require.NoError(t, <-published)
		require.NoError(t, <-closed)
		requireClosedOnce(t, d, client)
	})
}

// Neither wait may report idle while a newer publish generation is live. The Close wait also bars
// admission in the critical section that observes zero, so no publish slips in before the teardown.
func TestPublishQuiescenceAndWaitSpansLateGenerations(t *testing.T) {
	for _, tc := range []struct {
		name    string
		wait    func(*Client) error
		barrier bool
	}{
		{"waitForPublishes", func(c *Client) error { return c.waitForPublishes(context.Background()) }, true},
		{"publishQuiescence", func(c *Client) error { return c.publishQuiescence(context.Background(), nil) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, client := newReconnectTest(t, 0)
				client.mu.Lock()
				beginPublish(client)
				idle := make(chan struct{})
				client.publishIdle = idle
				client.mu.Unlock()
				done := make(chan error, 1)
				go func() { done <- tc.wait(client) }()
				synctest.Wait()
				// The first generation ends and the next begins in one critical section, as with
				// back-to-back publishes. A waiter that trusts the channel it captured wakes here.
				client.mu.Lock()
				close(idle)
				client.publishIdle = make(chan struct{})
				client.mu.Unlock()
				synctest.Wait()
				require.Empty(t, done)
				endPublish(client)
				require.NoError(t, <-done)
				if tc.barrier {
					client.mu.Lock()
					require.True(t, client.producerTeardown)
					client.mu.Unlock()
					require.Error(t, publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created"}))
				}
			})
		})
	}
}

// lifecyclePath lists the transitions a Close takes to reach state. New leaves a client Ready. One in
// Draining has entered Close, one in Aborted gave up part way, and one in Closed has released
// everything.
func lifecyclePath(state lifecycle.State) []lifecycle.State {
	switch state {
	case lifecycle.Ready:
		return []lifecycle.State{lifecycle.Ready}
	case lifecycle.Draining:
		return []lifecycle.State{lifecycle.Ready, lifecycle.Draining}
	case lifecycle.Aborted:
		return []lifecycle.State{lifecycle.Ready, lifecycle.Draining, lifecycle.Aborted}
	case lifecycle.Closed:
		return []lifecycle.State{lifecycle.Ready, lifecycle.Draining, lifecycle.Closed}
	default:
		panic("lifecyclePath: the client has no path to " + state.String())
	}
}

// lifecycleIn returns a machine that reached state through lifecyclePath.
func lifecycleIn(state lifecycle.State) *lifecycle.Machine {
	machine := lifecycle.New()
	for _, next := range lifecyclePath(state) {
		if err := machine.Transition(next); err != nil {
			panic("lifecycleIn: " + err.Error())
		}
	}
	return machine
}

// setClientLifecycle puts a running client in a state whose transition the test cannot wait for.
func setClientLifecycle(c *Client, state lifecycle.State) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lifecycle = lifecycleIn(state)
}
