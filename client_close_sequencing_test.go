package brokerkit

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestClientCloseDefersConnCloseUntilProducerCloseReturns(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	producer := &recordingProducer{closeStarted: make(chan struct{}), closeRelease: make(chan struct{})}
	conn := &publishConn{producer: producer, info: driver.BrokerInfo{Kind: "test", Version: "1"}, closeStarted: make(chan struct{})}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&publishDriver{conn: conn}), withClock(fake))
	require.NoError(t, err)
	client.config.Lifecycle.CloseTimeout = 5 * time.Second
	client.producerHandle = producer

	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close(context.Background()) }()
	waitSignal(t, producer.closeStarted, time.Second, "producer close start")
	waitForFakeTimer(t, fake)
	fake.Advance(5 * time.Second)
	firstErr := <-closeDone
	require.ErrorIs(t, firstErr, context.DeadlineExceeded)
	require.ErrorContains(t, firstErr, "close phase")
	requireNoSignal(t, conn.closeStarted, 100*time.Millisecond, "Conn.Close started before Producer.Close returned")

	close(producer.closeRelease)
	require.NoError(t, client.Close(context.Background()))
	conn.mu.Lock()
	require.Equal(t, 1, conn.closeCalls)
	conn.mu.Unlock()
	producer.mu.Lock()
	require.Equal(t, 1, producer.closeCalls)
	producer.mu.Unlock()
}

type failingCloseConn struct {
	publishConn
	closeErr error
}

func (c *failingCloseConn) Close(context.Context) error { return c.closeErr }

type failingCloseDriver struct{ conn driver.Conn }

func (*failingCloseDriver) Name() string                      { return "test" }
func (*failingCloseDriver) Capabilities() driver.Capabilities { return driver.Capabilities{} }
func (d *failingCloseDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	return d.conn, nil
}

func TestClientCloseReturnsBareConnCloseErrorWhenProducerCloseSucceeds(t *testing.T) {
	connErr := errors.New("conn close failed")
	conn := &failingCloseConn{publishConn{producer: &recordingProducer{}, info: driver.BrokerInfo{Kind: "test", Version: "1"}}, connErr}
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&failingCloseDriver{conn: conn}))
	require.NoError(t, err)
	_, err = client.Publisher().Publish(context.Background(), "orders.created", "payload")
	require.NoError(t, err)
	err = client.Close(context.Background())
	require.ErrorIs(t, err, connErr)
	require.True(t, err == connErr, "expected bare error identity, got %T(%v)", err, err) //nolint:errorlint // identity assertion
	var joined interface{ Unwrap() []error }
	require.False(t, errors.As(err, &joined))
}

func TestPublishRejectedAfterProducerCloseTimeout(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	producer := &recordingProducer{closeStarted: make(chan struct{}), closeRelease: make(chan struct{})}
	client := newPublishClient(t, producer, withClock(fake))
	client.config.Lifecycle.CloseTimeout = 5 * time.Second
	client.producerHandle = producer
	released := false
	release := func() {
		if !released {
			close(producer.closeRelease)
			released = true
		}
	}
	t.Cleanup(func() { release(); _ = client.Close(context.Background()) })
	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close(context.Background()) }()
	waitSignal(t, producer.closeStarted, time.Second, "producer close start")
	waitForFakeTimer(t, fake)
	fake.Advance(5 * time.Second)
	firstErr := <-closeDone
	require.ErrorIs(t, firstErr, context.DeadlineExceeded)
	require.ErrorContains(t, firstErr, "close phase")

	client.mu.Lock()
	require.Same(t, producer, client.producerHandle)
	require.NotNil(t, client.producerCloseWait)
	client.mu.Unlock()
	_, err := client.Publisher().Publish(context.Background(), "orders.created", "payload")
	require.ErrorContains(t, err, "client is closed")
	producer.mu.Lock()
	require.Empty(t, producer.messages)
	producer.mu.Unlock()
	release()
	require.NoError(t, client.Close(context.Background()))
}
