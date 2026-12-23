package inmem

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
)

type reconnectDriver struct {
	conn   *conn
	shared driver.Conn
	opens  int
}

type reconnectConn struct{ driver.Conn }

func (*reconnectDriver) Name() string                      { return "inmem" }
func (*reconnectDriver) Capabilities() driver.Capabilities { return testCaps() }
func (*reconnectConn) Close(context.Context) error         { return nil }

func (d *reconnectDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	d.opens++
	if d.shared != nil {
		return d.shared, nil
	}
	raw, err := (Driver{}).Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	d.conn = raw.(*conn)
	d.shared = &reconnectConn{Conn: raw}
	return d.shared, nil
}

func TestRunnerRedeliversAbandonedMessageAfterReconnect(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	d := &reconnectDriver{}
	newRunner := func(h func(context.Context, *brokerkit.Event) error) (*brokerkit.Client, *brokerkit.Runner, *conn) {
		client := newSettlementClient(t, d, 500*time.Millisecond, 499*time.Millisecond)
		runner, err := client.Subscribe(context.Background(), settlementSubscription(h))
		require.NoError(t, err)
		return client, runner, d.conn
	}

	client, first, c := newRunner(func(context.Context, *brokerkit.Event) error {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
		return nil
	})
	firstDone := runSettlementRunner(first)
	publishSettlementEvent(t, client, "reconnect")
	waitSettlementSignal(t, started, "first handler did not start")
	require.NoError(t, first.Drain(context.Background()))
	require.NoError(t, <-firstDone)
	close(release)
	require.NoError(t, client.Close(context.Background()))

	secondClient, second, secondConn := newRunner(func(context.Context, *brokerkit.Event) error {
		calls.Add(1)
		return nil
	})
	require.Same(t, c, secondConn)
	require.Equal(t, 2, d.opens)
	runSettlementRunner(second)
	waitSettlementCount(t, &calls, 2, "message was not redelivered after reconnect")
	waitInmemOutstandingZero(t, secondConn)
	require.NoError(t, secondClient.Close(context.Background()))
	require.NoError(t, c.Close(context.Background()))
}

func waitInmemOutstandingZero(t *testing.T, c *conn) {
	t.Helper()
	waitUntil(t, time.Second, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		for cs := range c.consumers {
			if cs.outstanding > 0 {
				return false
			}
		}
		return true
	}, "in-memory outstanding messages did not reach zero")
}
