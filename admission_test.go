package brokerkit

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

var admitTestExhaustion = &driver.Error{Driver: "admit-table", Op: "reconnect", K: driver.KindFatal, Err: errors.New("reconnect attempts exhausted")}

const (
	admitPubReconn  = "brokerkit/admit-table: publish: brokerkit: client is reconnecting (transient)"
	admitConsReconn = "brokerkit/admit-table: consume: brokerkit: client is reconnecting (transient)"
	admitClosed     = "brokerkit: client is closed"
	admitClosing    = "brokerkit: client is closing"
	admitNoConn     = "brokerkit: client is not connected"
	admitReconn     = "brokerkit: client is reconnecting"
)

var (
	admitKinds     = []workKind{workPublishEntry, workPublish, workSubscribe, workRun, workConsumerAdmission, workReconnect, workHealth}
	admitKindNames = []string{"publish-entry", "publish", "subscribe", "run", "consumer-admission", "reconnect", "health"}
)

// TestAdmitReproducesEachCallSitePredicate pins the answer each kind of work gets in every stored
// client state. An empty want admits. claim is the epoch the caller captured, zero if it holds
// none. A connected client is on epoch 1 here, so claim 2 stands for a connection that is not the
// current one.
func TestAdmitReproducesEachCallSitePredicate(t *testing.T) {
	t.Parallel()
	ex := admitTestExhaustion.Error()
	type row struct {
		name      string
		life      lifecycle.State
		conn      connState
		connected bool
		recErr    error
		tornDown  bool
		claim     uint64
		want      [7]string // publishEntry, publish, subscribe, run, consumerAdmission, reconnect, health
	}
	rows := []row{
		{"ready-live", lifecycle.Ready, connLive, true, nil, false, 0, [7]string{}},
		{"ready-live-current-claim", lifecycle.Ready, connLive, true, nil, false, 1, [7]string{}},
		{"ready-live-stale-claim", lifecycle.Ready, connLive, true, nil, false, 2, [7]string{"", admitPubReconn, "", "", admitConsReconn, "", ""}},
		// The retained reconnect error is read before the claim, so a publish reports the
		// exhaustion its caller can act on and not a swap that never happened.
		{"ready-live-failed-stale", lifecycle.Ready, connLive, true, admitTestExhaustion, false, 2, [7]string{ex, ex, "", "", admitConsReconn, ex, ex}},
		// A successor publish is still allowed during a drain, so here only the claim refuses it.
		{"draining-live-stale", lifecycle.Draining, connLive, true, nil, false, 2, [7]string{admitClosed, admitPubReconn, admitClosing, admitClosing, admitConsReconn, admitClosing, admitClosing}},
		// The torn-down producer is read before the claim, so a successor publish reports a closed
		// client and not a reconnect it could wait out.
		{"aborted-live-torn-stale", lifecycle.Aborted, connLive, true, nil, true, 2, [7]string{admitClosed, admitClosed, admitClosing, admitClosing, admitConsReconn, admitClosing, admitClosing}},
		{"closed-live-stale", lifecycle.Closed, connLive, true, nil, false, 2, [7]string{admitClosed, admitClosed, admitClosed, admitClosing, admitConsReconn, admitClosing, admitClosed}},
		{"ready-live-failed", lifecycle.Ready, connLive, true, admitTestExhaustion, false, 0, [7]string{ex, ex, "", "", "", ex, ex}},
		{"ready-live-reconnecting", lifecycle.Ready, connReconnecting, true, nil, false, 0, [7]string{admitPubReconn, admitPubReconn, "", "", admitConsReconn, "", admitReconn}},
		// The window in a failing attempt after the exhaustion error is recorded and before the
		// attempt ends.
		{"ready-live-reconn-failed", lifecycle.Ready, connReconnecting, true, admitTestExhaustion, false, 0, [7]string{ex, ex, "", "", admitConsReconn, ex, ex}},
		{"draining-live", lifecycle.Draining, connLive, true, nil, false, 0, [7]string{admitClosed, "", admitClosing, admitClosing, "", admitClosing, admitClosing}},
		{"draining-live-torn", lifecycle.Draining, connLive, true, nil, true, 0, [7]string{admitClosed, admitClosed, admitClosing, admitClosing, "", admitClosing, admitClosing}},
		{"draining-live-failed", lifecycle.Draining, connLive, true, admitTestExhaustion, false, 0, [7]string{admitClosed, ex, admitClosing, admitClosing, "", admitClosing, ex}},
		// A Close that failed part way. The producer may or may not be torn down by then, so both
		// forms have a row.
		{"aborted-live", lifecycle.Aborted, connLive, true, nil, false, 0, [7]string{admitClosed, "", admitClosing, admitClosing, "", admitClosing, admitClosing}},
		{"aborted-live-torn", lifecycle.Aborted, connLive, true, nil, true, 0, [7]string{admitClosed, admitClosed, admitClosing, admitClosing, "", admitClosing, admitClosing}},
		{"aborted-live-failed", lifecycle.Aborted, connLive, true, admitTestExhaustion, false, 0, [7]string{admitClosed, ex, admitClosing, admitClosing, "", admitClosing, ex}},
		{"closed-live", lifecycle.Closed, connLive, true, nil, false, 0, [7]string{admitClosed, admitClosed, admitClosed, admitClosing, "", admitClosing, admitClosed}},
		{"closed-live-torn", lifecycle.Closed, connLive, true, nil, true, 0, [7]string{admitClosed, admitClosed, admitClosed, admitClosing, "", admitClosing, admitClosed}},
		{"closed-live-failed", lifecycle.Closed, connLive, true, admitTestExhaustion, false, 0, [7]string{admitClosed, admitClosed, admitClosed, admitClosing, "", admitClosing, admitClosed}},
		// Built by hand: New never returns a client without a connection.
		{"no-connection", lifecycle.Ready, connLive, false, nil, false, 0, [7]string{admitClosed, admitClosed, admitClosed, admitClosing, "", "", admitNoConn}},
		{"no-connection-aborted", lifecycle.Aborted, connLive, false, nil, false, 0, [7]string{admitClosed, admitClosed, admitClosed, admitClosing, "", admitClosing, admitNoConn}},
	}
	drv := &stubDriver{name: "admit-table"}
	for _, r := range rows {
		for i, kind := range admitKinds {
			t.Run(r.name+"/"+admitKindNames[i], func(t *testing.T) {
				t.Parallel()
				c := &Client{
					options:          clientOptions{driver: drv},
					lifecycle:        lifecycleIn(r.life),
					conn:             r.conn,
					producerTeardown: r.tornDown,
					reconnectErr:     r.recErr,
				}
				if r.connected {
					c.current = currentConnection{conn: &stubConn{}, epoch: 1}
				}
				err := c.admit(kind, r.claim)
				got := ""
				if err != nil {
					got = err.Error()
				}
				require.Equal(t, r.want[i], got)
			})
		}
	}
}

func TestReconnectEpochAndWaiters(t *testing.T) {
	t.Run("swap moves epoch and releases waiter", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(600, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, recorded, 5)
		client.reconnectRandom = func() float64 { return 1 }
		d.setFailOpens(1)
		client.mu.Lock()
		epoch, parked := client.current.epoch, client.attempt.done
		client.conn = connReconnecting
		client.mu.Unlock()
		require.Equal(t, uint64(1), epoch)
		done := make(chan error, 1)
		go func() { done <- client.reconnectOnce(context.Background(), errors.New("transient")) }()
		advanceReconnect(t, recorded, 500*time.Millisecond, 1)
		advanceReconnect(t, recorded, time.Second, 2)
		// Read the epoch on the wake itself, before joining reconnectOnce. Joining first would
		// order the read after the swap and hide an epoch that moves only after the wake.
		waitSignal(t, parked, time.Second, "swap wake")
		client.mu.Lock()
		next := client.attempt
		swapped := client.current.epoch
		client.mu.Unlock()
		require.Equal(t, uint64(2), swapped)
		require.Empty(t, next.done)
		require.NoError(t, waitCh(t, done, time.Second, "reconnectOnce"))
		client.finishReconnect(nil)
		waitSignal(t, next.done, time.Second, "attempt end wake")
		require.NoError(t, next.err)
	})
	// A failed attempt still owes its waiters a wake. The epoch stays, so the waiter finds the
	// retained error instead of waiting for a connection that is not coming.
	t.Run("exhaustion wakes waiter with epoch unchanged", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(700, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, recorded, 1)
		client.reconnectRandom = func() float64 { return 1 }
		d.setFailOpens(1)
		client.mu.Lock()
		parked := client.attempt
		epoch := client.current.epoch
		client.mu.Unlock()
		require.NoError(t, client.requestReconnect(errors.New("transient"), epoch))
		advanceReconnect(t, recorded, 500*time.Millisecond, 1)
		waitSignal(t, parked.done, 2*time.Second, "exhaustion wake")
		client.mu.Lock()
		after, state, recErr := client.current.epoch, client.connStateLocked(), client.reconnectErr
		client.mu.Unlock()
		require.Equal(t, epoch, after)
		require.Equal(t, connFailed, state)
		require.ErrorIs(t, parked.err, recErr)
		k, ok := driver.Classify(parked.err)
		require.True(t, ok && k == driver.KindFatal)
	})
	// A waiter parked with no attempt in flight has no attempt end to wait for, so the supervisor
	// must wake it on the way out.
	t.Run("supervisor exit wakes idle waiter", func(t *testing.T) {
		client, cancel := newReconnectSupervisorTestClient()
		client.mu.Lock()
		parked := client.attempt
		epoch := client.current.epoch
		client.mu.Unlock()
		cancel()
		go client.reconnectSupervisor()
		waitSignal(t, parked.done, time.Second, "supervisor exit wake")
		waitSignal(t, client.supervisorDone, time.Second, "supervisorDone")
		client.mu.Lock()
		defer client.mu.Unlock()
		require.Equal(t, epoch, client.current.epoch)
		require.ErrorIs(t, parked.err, context.Canceled)
	})
}

func TestSubscribeAdmission(t *testing.T) {
	// Subscribe needs no live connection: the runner waits for one before it opens a consumer.
	t.Run("admitted while connection failed", func(t *testing.T) {
		recorded := &recordingClock{Fake: clock.NewFake(time.Unix(800, 0))}
		d := &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 8)}
		client := newReconnectTestClient(t, d, recorded, 1)
		client.reconnectRandom = func() float64 { return 1 }
		d.setFailOpens(1)
		client.mu.Lock()
		epoch := client.current.epoch
		client.mu.Unlock()
		require.NoError(t, client.requestReconnect(errors.New("transient"), epoch))
		advanceReconnect(t, recorded, 500*time.Millisecond, 1)
		waitReconnectCondition(t, func() bool { client.mu.Lock(); defer client.mu.Unlock(); return client.connStateLocked() == connFailed })
		r, err := client.Subscribe(context.Background(), Subscription{Name: "orders", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}, HandlerTimeout: 10 * time.Millisecond})
		require.NoError(t, err)
		require.NotNil(t, r)
	})
	// Close has already collected the runners it drains, so nothing would drain one created now.
	t.Run("refused while close is draining", func(t *testing.T) {
		client, runner, _, release := newBudgetTestClient(t)
		client.mu.Lock()
		client.runners[runner] = struct{}{}
		client.mu.Unlock()
		closeDone := make(chan error, 1)
		go func() { closeDone <- client.Close(context.Background()) }()
		waitUntil(t, 2*time.Second, func() bool {
			client.mu.Lock()
			defer client.mu.Unlock()
			return client.lifecycleLocked() == lifecycle.Draining
		})
		_, err := client.Subscribe(context.Background(), Subscription{Name: "late", Topics: []string{"orders.created"}, Priorities: []Priority{PriorityHigh}, HandlerTimeout: 10 * time.Millisecond})
		require.ErrorContains(t, err, "client is closing")
		release()
		require.NoError(t, waitCh(t, closeDone, 2*time.Second, "Close"))
	})
}
