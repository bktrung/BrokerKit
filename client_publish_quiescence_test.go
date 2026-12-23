package brokerkit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

type flightCountingProducer struct {
	mu              sync.Mutex
	inFlight        int
	inFlightAtClose int
	publishStarted  chan struct{}
	publishRelease  chan struct{}
}

func (p *flightCountingProducer) Publish(context.Context, ...driver.OutboundMessage) error {
	p.mu.Lock()
	p.inFlight++
	started := p.publishStarted
	p.mu.Unlock()
	if started != nil {
		close(started)
	}
	<-p.publishRelease
	p.mu.Lock()
	p.inFlight--
	p.mu.Unlock()
	return nil
}

func (p *flightCountingProducer) Close(context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.inFlightAtClose = p.inFlight
	return nil
}

// parkedRunner holds Close in the runner drain. Admission is closed by then, and the publish-idle
// wait has not run.
func parkedRunner(t *testing.T, client *Client) *Runner {
	t.Helper()
	runner := &Runner{client: client, subscription: Subscription{Name: "orders"}, started: true, done: make(chan struct{})}
	client.mu.Lock()
	client.runners[runner] = struct{}{}
	client.mu.Unlock()
	t.Cleanup(func() {
		select {
		case <-runner.done:
		default:
			close(runner.done)
		}
	})
	return runner
}

func assertNotDone(t *testing.T, done <-chan error, what string) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("%s returned while it must stay pending: %v", what, err)
	case <-time.After(100 * time.Millisecond):
	}
}

// TestCloseDoesNotCloseProducerWhileSuccessorPublishInFlight covers a worker that publishes a
// successor after Close began. Close must read the idle state when it waits: a value captured while
// nothing was publishing would make the wait a no-op.
func TestCloseDoesNotCloseProducerWhileSuccessorPublishInFlight(t *testing.T) {
	producer := &flightCountingProducer{publishStarted: make(chan struct{}), publishRelease: make(chan struct{})}
	client := newPublishClientWithConn(t, &publishConn{producer: producer, info: driver.BrokerInfo{Kind: "test", Version: "1"}})
	client.producerHandle = producer
	runner := parkedRunner(t, client)

	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close(context.Background()) }()
	waitUntil(t, 2*time.Second, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.lifecycleLocked() == lifecycle.Draining
	})

	publishDone := make(chan error, 1)
	go func() {
		publishDone <- publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created", Body: []byte("{}")})
	}()
	waitSignal(t, producer.publishStarted, 2*time.Second, "successor publish admitted")
	assertNotDone(t, closeDone, "Close")
	close(runner.done)
	assertNotDone(t, closeDone, "Close")
	close(producer.publishRelease)
	require.NoError(t, waitCh(t, publishDone, time.Second, "successor publish"))
	require.NoError(t, waitCh(t, closeDone, time.Second, "Close"))
	producer.mu.Lock()
	require.Zero(t, producer.inFlightAtClose)
	producer.mu.Unlock()
}

// TestPublishQuiescenceAndWaitSpansLateGenerations pins that neither wait reports idle while a
// newer publish generation is live. The Close wait also bars admission in the same critical section
// that observes zero, so no publish slips in before the producer teardown.
func TestPublishQuiescenceAndWaitSpansLateGenerations(t *testing.T) {
	for _, tc := range []struct {
		name    string
		waitFn  func(*Client) error
		barrier bool
	}{
		{"waitForPublishes", func(c *Client) error { return c.waitForPublishes(context.Background()) }, true},
		{"publishQuiescence", func(c *Client) error { return c.publishQuiescence(context.Background(), nil) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newPublishClientWithConn(t, &publishConn{info: driver.BrokerInfo{Kind: "test", Version: "1"}})
			client.mu.Lock()
			beginPublish(client)
			idleA := make(chan struct{})
			client.publishIdle = idleA
			client.mu.Unlock()
			done := make(chan error, 1)
			go func() { done <- tc.waitFn(client) }()
			// Lets the waiter observe generation A first. This only strengthens detection: a
			// correct wait passes in either order.
			time.Sleep(5 * time.Millisecond)
			// End A and begin B in one critical section, as back-to-back publishes can. A waiter
			// that trusts one captured channel wakes here while B is live.
			client.mu.Lock()
			close(idleA)
			client.publishIdle = make(chan struct{})
			client.mu.Unlock()
			assertNotDone(t, done, tc.name)
			endPublish(client)
			require.NoError(t, waitCh(t, done, time.Second, tc.name))
			if tc.barrier {
				client.mu.Lock()
				require.True(t, client.producerTeardown)
				client.mu.Unlock()
				require.Error(t, publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created"}))
			}
		})
	}
}

// TestFailedCloseKeepsProducerTeardownBarrierSet pins that a failed Close leaves publishes refused.
// Once idle was observed the producer may be half torn down, so a late successor is refused and its
// original is redelivered. A retried Close must still be accepted.
func TestFailedCloseKeepsProducerTeardownBarrierSet(t *testing.T) {
	connErr := errors.New("conn close failed")
	conn := &failingCloseConn{publishConn{info: driver.BrokerInfo{Kind: "test", Version: "1"}}, connErr}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&failingCloseDriver{conn: conn}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	require.ErrorIs(t, client.Close(context.Background()), connErr)
	client.mu.Lock()
	barrier, life := client.producerTeardown, client.lifecycleLocked()
	client.mu.Unlock()
	require.True(t, barrier)
	require.Equal(t, lifecycle.Aborted, life)
	require.ErrorContains(t, publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created"}), "client is closed")
	require.ErrorIs(t, client.Close(context.Background()), connErr)
}
