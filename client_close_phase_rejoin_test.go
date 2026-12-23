package brokerkit

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

func TestClientCloseRejoinsTimedOutProducerClose(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	producer := &recordingProducer{closeStarted: make(chan struct{}), closeRelease: make(chan struct{})}
	client := newPublishClient(t, producer, withClock(fake))
	client.config.Lifecycle.CloseTimeout = 5 * time.Second
	_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
	require.NoError(t, err)
	var release sync.Once
	releaseClose := func() { release.Do(func() { close(producer.closeRelease) }) }
	t.Cleanup(releaseClose)

	firstDone := make(chan error, 1)
	go func() { firstDone <- client.Close(context.Background()) }()
	waitSignal(t, producer.closeStarted, time.Second, "producer close start")
	waitForFakeTimer(t, fake)
	fake.Advance(5 * time.Second)
	firstErr := <-firstDone
	require.ErrorIs(t, firstErr, context.DeadlineExceeded)
	require.ErrorContains(t, firstErr, "close phase")

	secondDone := make(chan error, 1)
	go func() { secondDone <- client.Close(context.Background()) }()
	require.False(t, waitForClosePhaseCalls(func() int {
		producer.mu.Lock()
		defer producer.mu.Unlock()
		return producer.closeCalls
	}, 2), "retry started a second producer Close")
	releaseClose()
	require.NoError(t, <-secondDone)
	producer.mu.Lock()
	require.Equal(t, 1, producer.closeCalls)
	producer.mu.Unlock()
}

func TestConcurrentCloseReportsInProgress(t *testing.T) {
	producer := &recordingProducer{closeStarted: make(chan struct{}), closeRelease: make(chan struct{})}
	client := newPublishClientWithConn(t, &publishConn{producer: producer, info: driver.BrokerInfo{Kind: "test", Version: "1"}})
	var release sync.Once
	releaseProducer := func() { release.Do(func() { close(producer.closeRelease) }) }
	t.Cleanup(releaseProducer)
	client.producerHandle = producer

	firstDone := make(chan error, 1)
	go func() { firstDone <- client.Close(context.Background()) }()
	waitSignal(t, producer.closeStarted, time.Second, "producer close start")
	require.Error(t, client.Close(context.Background()))
	client.mu.Lock()
	require.NotEqual(t, lifecycle.Closed, client.lifecycleLocked())
	client.mu.Unlock()
	releaseProducer()
	require.NoError(t, <-firstDone)
}

func TestClientCloseRejoinsTimedOutConnectionClose(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	conn := &firstCloseBlockingConn{Conn: &publishConn{info: driver.BrokerInfo{Kind: "test", Version: "1"}}, started: make(chan struct{}), release: make(chan struct{})}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&stubDriver{conn: nil, onOpen: func(context.Context, driver.Config) (driver.Conn, error) { return conn, nil }}), withClock(fake))
	require.NoError(t, err)
	client.config.Lifecycle.CloseTimeout = 5 * time.Second
	var release sync.Once
	releaseConn := func() { release.Do(func() { close(conn.release) }) }
	t.Cleanup(releaseConn)

	firstDone := make(chan error, 1)
	go func() { firstDone <- client.Close(context.Background()) }()
	waitSignal(t, conn.started, time.Second, "conn close start")
	waitForFakeTimer(t, fake)
	fake.Advance(5 * time.Second)
	firstErr := <-firstDone
	require.ErrorIs(t, firstErr, context.DeadlineExceeded)
	require.ErrorContains(t, firstErr, "close phase")

	secondDone := make(chan error, 1)
	go func() { secondDone <- client.Close(context.Background()) }()
	assertNotDone(t, secondDone, "second Close while first Conn.Close runs")
	releaseConn()
	require.NoError(t, waitCh(t, secondDone, time.Second, "retried Close"))
	conn.mu.Lock()
	require.Equal(t, 1, conn.closeCalls)
	conn.mu.Unlock()
}

func TestHealthReturnsPromptlyWhileCloseClosesTheProducer(t *testing.T) {
	producer := &recordingProducer{closeStarted: make(chan struct{}), closeRelease: make(chan struct{})}
	client := newPublishClient(t, producer, withClock(clock.NewFake(time.Unix(0, 0))))
	_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
	require.NoError(t, err)
	var release sync.Once
	releaseClose := func() { release.Do(func() { close(producer.closeRelease) }) }
	t.Cleanup(releaseClose)

	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close(context.Background()) }()
	waitSignal(t, producer.closeStarted, time.Second, "producer close start")
	healthDone := make(chan error, 1)
	go func() { healthDone <- client.Health(context.Background()) }()
	require.ErrorContains(t, waitCh(t, healthDone, 100*time.Millisecond, "Health during close"), "client is closing")
	releaseClose()
	require.NoError(t, <-closeDone)
}

func waitForClosePhaseCalls(read func() int, want int) bool {
	deadline := time.Now().Add(100 * time.Millisecond)
	for {
		if read() >= want {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
}

type firstCloseBlockingConn struct {
	driver.Conn
	mu         sync.Mutex
	closeCalls int
	started    chan struct{}
	release    chan struct{}
	once       sync.Once
}

func (c *firstCloseBlockingConn) Close(context.Context) error {
	c.mu.Lock()
	c.closeCalls++
	first := c.closeCalls == 1
	if first {
		c.once.Do(func() { close(c.started) })
	}
	c.mu.Unlock()
	if first {
		<-c.release
	}
	return nil
}
