package rabbitmq

import (
	"errors"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

var sizeRefusal = &amqp.Error{
	Code: 406, Server: true,
	Reason: "PRECONDITION_FAILED - message size 16777217 is larger than configured max size 16777216",
}

type watcherFixture struct {
	conn    *conn
	returns chan amqp.Return
	closes  chan *amqp.Error
	watcher *publishWatcher
}

func newWatcherFixture(t *testing.T) *watcherFixture {
	t.Helper()
	fx := &watcherFixture{conn: &conn{}, returns: make(chan amqp.Return, 16), closes: make(chan *amqp.Error, 1)}
	fx.watcher = startPublishWatcher(fx.conn, fx.returns, fx.closes)
	return fx
}

// shutDown follows the client's order on a channel shutdown: the close reason first, then the
// returns.
func (f *watcherFixture) shutDown(reason *amqp.Error) {
	if reason != nil {
		f.closes <- reason
	}
	close(f.closes)
	close(f.returns)
}

func mustRegister(t *testing.T, w *publishWatcher, ids ...string) {
	t.Helper()
	if busy, live := w.register(ids); !live || busy != nil {
		t.Fatalf("register(%q) = (busy=%v, live=%t)", ids, busy, live)
	}
}

// answerSettle has the state answer a settle directly, as if the request had won the watcher's
// select over events that are already buffered.
func answerSettle(returns chan amqp.Return, closes chan *amqp.Error, id string) watcherReply {
	state := watcherState{registered: map[string]*watcherRegistration{id: {}}, returns: returns, closes: closes}
	req := watcherRequest{op: watchSettle, ids: []string{id}, reply: make(chan watcherReply, 1)}
	state.answer(req)
	return <-req.reply
}

func TestPublishWatcherAnswersWithBufferedReturn(t *testing.T) {
	returns := make(chan amqp.Return, 1)
	returns <- amqp.Return{ReplyCode: 312, ReplyText: "NO_ROUTE", MessageId: "returned"}
	if reply := answerSettle(returns, make(chan *amqp.Error, 1), "returned"); reply.returned["returned"] == nil {
		t.Fatalf("settle missed buffered return: %+v", reply)
	}
}

func TestPublishWatcherFilesReturnUnderOwnID(t *testing.T) {
	fx := newWatcherFixture(t)
	defer fx.shutDown(nil)
	mustRegister(t, fx.watcher, "call-a-0", "call-a-1")
	mustRegister(t, fx.watcher, "call-b-0")
	fx.returns <- amqp.Return{ReplyCode: 312, ReplyText: "NO_ROUTE", MessageId: "call-a-1"}
	if reply := fx.watcher.settle([]string{"call-b-0"}); len(reply.returned) != 0 || reply.closed {
		t.Fatalf("call-b saw return: %+v", reply)
	}
	reply := fx.watcher.settle([]string{"call-a-0", "call-a-1"})
	failure := reply.returned["call-a-1"]
	if kind, ok := driver.Classify(failure); len(reply.returned) != 1 || !errors.Is(failure, driver.ErrDestinationMissing) || !ok || kind != driver.KindNotFound {
		t.Fatalf("call-a returned = %+v", reply.returned)
	}
}

// The refusal must reserve none of the ids, so a waiting call does not hold up others.
func TestPublishWatcherRefusesHeldID(t *testing.T) {
	fx := newWatcherFixture(t)
	defer fx.shutDown(nil)
	mustRegister(t, fx.watcher, "shared")
	busy, live := fx.watcher.register([]string{"fresh", "shared"})
	if !live || busy == nil {
		t.Fatalf("register held id = (busy=%v, live=%t)", busy, live)
	}
	mustRegister(t, fx.watcher, "fresh")
	select {
	case <-busy:
		t.Fatal("wait ended while id held")
	default:
	}
	fx.watcher.release([]string{"shared"})
	select {
	case <-busy:
	case <-time.After(5 * time.Second):
		t.Fatal("releasing id did not wake waiter")
	}
	mustRegister(t, fx.watcher, "shared")
}

// A settle can find the closed return stream and the buffered reason together. Stopping at the
// closed stream would report a refused message as a lost channel.
func TestPublishWatcherReportsClose(t *testing.T) {
	for _, tc := range []struct {
		name     string
		reason   *amqp.Error
		want     driver.Kind
		sentinel error
	}{
		{"size refusal", sizeRefusal, driver.KindTooLarge, nil},
		{"closed without reason", nil, driver.KindTransient, amqp.ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			returns, closes := make(chan amqp.Return), make(chan *amqp.Error, 1)
			if tc.reason != nil {
				closes <- tc.reason
			}
			close(closes)
			close(returns)
			reply := answerSettle(returns, closes, "undecided")
			if kind, ok := driver.Classify(reply.closeErr); !reply.closed || !ok || kind != tc.want ||
				(tc.sentinel != nil && !errors.Is(reply.closeErr, tc.sentinel)) ||
				(tc.reason != nil && !errors.Is(reply.closeErr, tc.reason)) {
				t.Fatalf("reply = %+v", reply)
			}
		})
	}
}

// The watcher must outlive the channel until its last call has settled, or that call could not ask
// for the returns filed under its ids.
func TestPublishWatcherClosedLifecycle(t *testing.T) {
	fx := newWatcherFixture(t)
	mustRegister(t, fx.watcher, "last")
	fx.returns <- amqp.Return{ReplyCode: 312, ReplyText: "NO_ROUTE", MessageId: "last"}
	fx.shutDown(nil)
	for range 50 {
		if busy, live := fx.watcher.register([]string{"late"}); live || busy != nil {
			t.Fatalf("register on closed channel = (busy=%v, live=%t)", busy, live)
		}
	}
	select {
	case <-fx.watcher.done:
		t.Fatal("watcher exited while id still held")
	case <-time.After(20 * time.Millisecond):
	}
	if reply := fx.watcher.settle([]string{"last"}); reply.returned["last"] == nil {
		t.Fatalf("settle after close = %+v", reply)
	}
	exited := make(chan struct{})
	go func() { fx.conn.detachWatch.Wait(); close(exited) }()
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		t.Fatal("watcher did not exit once last call settled")
	}
}

// The publish path relies on this. With recovery off, a channel shutdown resolves every pending
// confirmation and closes the return stream. With it on, the client keeps both open across a
// reconnect, and a call would wait for a confirmation that never comes. The core owns reconnection.
func TestAMQPConfigLeavesRecoveryOff(t *testing.T) {
	cfg, err := makeAMQPConfig(driver.Config{Endpoints: []string{defaultRabbitMQEndpoint}})
	if err != nil || cfg.Recovery != nil {
		t.Fatalf("makeAMQPConfig() = (recovery=%+v, err=%v)", cfg.Recovery, err)
	}
}
