package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/wire"
)

type fakeConfirmation struct {
	done  chan struct{}
	acked bool
}

func unresolved() *fakeConfirmation { return &fakeConfirmation{done: make(chan struct{})} }

func resolved(acked bool) *fakeConfirmation {
	c := &fakeConfirmation{done: make(chan struct{}), acked: acked}
	close(c.done)
	return c
}

func (f *fakeConfirmation) Done() <-chan struct{} { return f.done }
func (f *fakeConfirmation) Acked() bool           { return f.acked }

func (f *fakeConfirmation) WaitContext(ctx context.Context) (bool, error) {
	select {
	case <-f.done:
		return f.acked, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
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

func decideFixture(t *testing.T, msgs ...outboundMessage) (*producer, *publishChannel, *watcherFixture) {
	t.Helper()
	fx := newWatcherFixture(t)
	mustRegister(t, fx.watcher, messageIDs(msgs)...)
	return &producer{conn: fx.conn}, &publishChannel{watcher: fx.watcher}, fx
}

func segmentMessage(index int, id, exchange string, confirm publishConfirmation) outboundMessage {
	return outboundMessage{index: index, exchange: exchange, publishing: amqp.Publishing{MessageId: id}, confirm: confirm}
}

// The cancelled message is still in flight, so the broker can yet return it. If its id were free at
// once, a retry copy with the same id could register it and be failed by that return.
func TestDecideHoldsACancelledCallsIDsUntilResolved(t *testing.T) {
	inFlight := unresolved()
	msg := segmentMessage(0, "held", "", inFlight)
	p, ch, fx := decideFixture(t, msg)
	defer fx.shutDown(nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	failed := make(map[int]error)
	outcome := p.decide(ctx, ch, []outboundMessage{msg}, nil, writeResult{}, failed)
	if !errors.Is(outcome.err, context.Canceled) || !errors.Is(failed[0], context.Canceled) {
		t.Fatalf("decide = %v failed=%v", outcome.err, failed)
	}
	busy, live := ch.watcher.register([]string{"held"})
	if !live || busy == nil {
		t.Fatalf("register held id = (busy=%v, live=%t)", busy, live)
	}
	close(inFlight.done)
	await(t, busy, "the resolved confirmation to free the id")
	mustRegister(t, ch.watcher, "held")
}

func TestDecideCloseHandling(t *testing.T) {
	elsewhere := &amqp.Error{Code: 404, Server: true, Reason: "NOT_FOUND - no exchange 'elsewhere' in vhost '/'"}
	unnamed := &amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - denied"}
	message := func(index int, exchange string, confirm publishConfirmation) outboundMessage {
		return segmentMessage(index, fmt.Sprintf("mine-%d", index), exchange, confirm)
	}
	acked, lost := resolved(true), resolved(false)
	for _, tc := range []struct {
		name      string
		written   []outboundMessage
		unwritten []outboundMessage
		shared    bool // another call has a message on the channel
		reason    *amqp.Error
		republish []int
		failed    map[int]driver.Kind
	}{
		{
			name:    "republishes the tail of an unblamed segment",
			written: []outboundMessage{message(0, "", acked), message(1, "", lost)}, unwritten: []outboundMessage{message(2, "", nil)},
			reason: elsewhere, republish: []int{1, 2},
		},
		{
			name:    "fails the message a missing exchange blames",
			written: []outboundMessage{message(0, "missing", lost), message(1, "", lost)},
			reason:  &amqp.Error{Code: 404, Server: true, Reason: "NOT_FOUND - no exchange 'missing' in vhost '/'"},
			failed:  map[int]driver.Kind{0: driver.KindNotFound, 1: driver.KindTransient},
		},
		{
			name:    "fails the message a refused exchange blames",
			written: []outboundMessage{message(0, "denied", lost), message(1, "allowed", lost)},
			reason:  &amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - access to exchange 'denied' in vhost '/' refused for user 'app'"},
			failed:  map[int]driver.Kind{0: driver.KindPermission, 1: driver.KindTransient},
		},
		{
			// Republishing the lost message would put it behind one the call sent later.
			name:    "keeps order over republishing",
			written: []outboundMessage{message(0, "", lost), message(1, "", acked)},
			reason:  elsewhere, failed: map[int]driver.Kind{0: driver.KindTransient},
		},
		{
			name:    "ignores a close after everything was decided",
			written: []outboundMessage{message(0, "", acked)},
			reason:  &amqp.Error{Code: 320, Server: true, Reason: "CONNECTION_FORCED - broker forced connection closure"},
		},
		{
			name:    "republishes several messages after a 403 that names none",
			written: []outboundMessage{message(0, "a", lost), message(1, "b", lost)},
			reason:  unnamed, republish: []int{0, 1},
		},
		{
			name:    "republishes one message after a 403 that may be another call's",
			written: []outboundMessage{message(0, "a", lost)}, shared: true,
			reason: unnamed, republish: []int{0},
		},
		{
			name:    "fails the only message on the channel after a 403",
			written: []outboundMessage{message(0, "a", lost)},
			reason:  unnamed, failed: map[int]driver.Kind{0: driver.KindPermission},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, ch, fx := decideFixture(t, slices.Concat(tc.written, tc.unwritten)...)
			if tc.shared {
				mustRegister(t, fx.watcher, "another call's")
			}
			fx.shutDown(tc.reason)
			var result writeResult
			if len(tc.unwritten) != 0 {
				result.err = classify("publish", driver.KindTransient, amqp.ErrClosed)
			}
			errs := make(map[int]error)
			out := p.decide(t.Context(), ch, tc.written, tc.unwritten, result, errs)
			var republish []int
			for _, item := range out.republish {
				republish = append(republish, item.index)
			}
			failed := make(map[int]driver.Kind)
			for index, err := range errs {
				kind, ok := driver.Classify(err)
				if !ok {
					t.Errorf("message %d failed with an unclassified error: %v", index, err)
				}
				failed[index] = kind
			}
			if !slices.Equal(republish, tc.republish) || !maps.Equal(failed, tc.failed) || (out.err != nil) != (len(tc.failed) != 0) {
				t.Fatalf("republish=%v failed=%v err=%v, want republish=%v failed=%v", republish, errs, out.err, tc.republish, tc.failed)
			}
		})
	}
}

// The client marks a channel closed before it sends the notification. Deciding in that gap would see
// an open channel and fail the unwritten message instead of republishing it.
func TestDecideWaitsForTheCloseReasonAfterAFailedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		unwritten := segmentMessage(0, "unwritten", "", nil)
		p, ch, fx := decideFixture(t, unwritten)
		failed := make(map[int]error)
		decided := async(func() segmentOutcome {
			return p.decide(t.Context(), ch, nil, []outboundMessage{unwritten}, writeResult{err: classify("publish", driver.KindTransient, amqp.ErrClosed)}, failed)
		})
		synctest.Wait()
		early := len(decided) != 0
		fx.shutDown(&amqp.Error{Code: 404, Server: true, Reason: "NOT_FOUND - no exchange 'elsewhere' in vhost '/'"})
		if out := <-decided; early || out.err != nil || len(failed) != 0 || len(out.republish) != 1 {
			t.Fatalf("decide = %+v failed=%v, before the close reason: %t", out, failed, early)
		}
	})
}

func TestProducerCloseIsBoundedByItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &producer{conn: &conn{}}
		if !p.enter() {
			t.Fatal("an open producer refused a publish")
		}
		defer p.exit()
		start := time.Now()
		_ = p.Close(within(t, time.Second))
		if waited := time.Since(start); waited != time.Second {
			t.Fatalf("Close waited %s for the publish in flight, want until its deadline after 1s", waited)
		}
		if err := p.Publish(t.Context(), driver.OutboundMessage{Destination: "orders"}); !isTransient(err, amqp.ErrClosed) {
			t.Fatalf("Publish on a closed producer = %v, want a transient closed error", err)
		}
	})
}

// AMQP puts a one-byte length before a short string, so 255 bytes fit and 256 do not. The client
// finds out only after the method frame is on the wire and then shuts the whole connection down, so
// the refusal has to happen here. The error must not repeat the value.
func TestAmqpPublishingShortStringAndHeaderKeyLimits(t *testing.T) {
	const prefix = "cloudEvents:"
	atLimit := strings.Repeat("x", 255)
	key := atLimit[len(prefix):]
	message := func(key, value string) driver.OutboundMessage {
		return driver.OutboundMessage{Headers: []driver.Header{{Key: key, Value: []byte(value)}}}
	}
	for _, tc := range []struct {
		name         string
		fits, over   driver.OutboundMessage
		want, reason string
		value        func(amqp.Publishing) any
	}{
		{"CorrelationId", message(wire.CorrelationID, atLimit), message(wire.CorrelationID, atLimit+"x"), atLimit, "property CorrelationId is 256 bytes", func(p amqp.Publishing) any { return p.CorrelationId }},
		{"MessageId", message(wire.ID, atLimit), message(wire.ID, atLimit+"x"), atLimit, "property MessageId is 256 bytes", func(p amqp.Publishing) any { return p.MessageId }},
		{"Type", message(wire.Type, atLimit), message(wire.Type, atLimit+"x"), atLimit, "property Type is 256 bytes", func(p amqp.Publishing) any { return p.Type }},
		{"ContentType", message(wire.DataContentType, atLimit), message(wire.DataContentType, atLimit+"x"), atLimit, "property ContentType is 256 bytes", func(p amqp.Publishing) any { return p.ContentType }},
		{"header key", message(key, "value"), message(key+"x", "value"), "value", "header key is 256 bytes", func(p amqp.Publishing) any { return p.Headers[prefix+key] }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if publishing, err := amqpPublishing(tc.fits); err != nil || tc.value(publishing) != tc.want {
				t.Fatalf("255 bytes = (%v, %v)", tc.value(publishing), err)
			}
			// Every message of this call is refused, so it needs no connection and no channel.
			failed := make(map[int]error)
			if consumed, err := (&producer{}).publishSegment(t.Context(), []driver.OutboundMessage{tc.over, tc.over}, 0, failed); err != nil || consumed != 2 || len(failed) != 2 {
				t.Fatalf("publishSegment = (%d, %v) failed=%v, want both messages refused", consumed, err, failed)
			}
			for index, err := range failed {
				if kind, ok := driver.Classify(err); !ok || kind != driver.KindTooLarge || !strings.Contains(err.Error(), tc.reason) || strings.Contains(err.Error(), key) {
					t.Errorf("message %d = %v, want %q without the value", index, err, tc.reason)
				}
			}
		})
	}
}

// Another producer can send a time this SDK cannot read. The dead-letter copy of such a message carries
// the value on as text.
func TestAmqpPublishingKeepsAnUnreadableTime(t *testing.T) {
	inbound := amqpHeaders(amqp.Delivery{Headers: amqp.Table{"cloudEvents:time": time.Unix(1700000000, 0)}})
	for _, value := range []string{string(inbound[0].Value), "yesterday", ""} {
		pub, err := amqpPublishing(driver.OutboundMessage{Headers: []driver.Header{{Key: wire.Time, Value: []byte(value)}}})
		if err != nil || pub.Headers["cloudEvents:time"] != value || !pub.Timestamp.IsZero() {
			t.Errorf("time %q: err=%v header=%v timestamp=%v", value, err, pub.Headers["cloudEvents:time"], pub.Timestamp)
		}
	}
}

func TestPublishSegmentBatchAllocationGrowth(t *testing.T) {
	for _, tc := range []struct {
		name   string
		size   int
		unique bool
	}{
		{"id-less", 128, false},
		{"unique-ID", 3000, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			alloc := func(size int) uint64 {
				// A closed producer refuses the reservation only after the segment is encoded, so the
				// encoding can be measured without a channel.
				p := &producer{conn: &conn{}, closed: true}
				msgs := make([]driver.OutboundMessage, size)
				if tc.unique {
					for i := range msgs {
						msgs[i].Headers = []driver.Header{{Key: wire.ID, Value: fmt.Appendf(nil, "id-%d", i)}}
					}
				}
				failed := make(map[int]error, maxSegmentMessages)
				runtime.GC()
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				for base := 0; base < len(msgs); {
					clear(failed)
					consumed, err := p.publishSegment(context.Background(), msgs, base, failed)
					want := 1
					if tc.unique {
						want = min(size-base, maxSegmentMessages)
					}
					if consumed != want || !errors.Is(err, amqp.ErrClosed) {
						t.Fatalf("segment at %d = (%d, %v), want (%d, ErrClosed)", base, consumed, err, want)
					}
					base += consumed
				}
				runtime.ReadMemStats(&after)
				return after.TotalAlloc - before.TotalAlloc
			}
			small, large := alloc(tc.size), alloc(2*tc.size)
			if float64(large) >= 2.5*float64(small) || float64(large)/float64(2*tc.size) >= 2048 {
				t.Errorf("alloc small=%d large=%d (%.2fx, %.0f B/msg)", small, large, float64(large)/float64(small), float64(large)/float64(2*tc.size))
			}
		})
	}
}

func TestWriteReturnsAtTheDeadlineWhileTheSocketIsStuck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, stuck := segmentMessage(0, "first", "", nil), segmentMessage(1, "stuck", "", nil)
		p, ch, fx := decideFixture(t, first, stuck)
		defer fx.shutDown(nil)
		ch.writing = make(chan struct{}, 1)
		unstick, late := make(chan struct{}), unresolved()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		segment := []outboundMessage{first, stuck}
		start := time.Now()
		result := p.writeWith(ctx, ch, segment, func(item outboundMessage) (publishConfirmation, error) {
			if item.index == 0 {
				return resolved(true), nil
			}
			<-unstick
			return late, nil
		})
		if elapsed := time.Since(start); elapsed != time.Second || !result.abandoned || result.written != 1 || !errors.Is(result.err, context.DeadlineExceeded) {
			t.Fatalf("write = %+v after %s, want one written and abandoned at the deadline", result, elapsed)
		}
		failed := make(map[int]error)
		out := p.decide(ctx, ch, segment[:1], segment[1:], result, failed)
		if !errors.Is(out.err, context.DeadlineExceeded) || failed[0] != nil || !errors.Is(failed[1], context.DeadlineExceeded) {
			t.Fatalf("decide = %+v failed=%v, want only the stuck message failed", out, failed)
		}
		mustRegister(t, fx.watcher, "first")

		waiting, cancelWaiting := context.WithTimeout(t.Context(), time.Second)
		defer cancelWaiting()
		next := p.writeWith(waiting, ch, segment[:1], func(outboundMessage) (publishConfirmation, error) {
			t.Error("wrote while another write held the socket")
			return resolved(true), nil
		})
		if next.abandoned || next.written != 0 || !errors.Is(next.err, context.DeadlineExceeded) {
			t.Fatalf("second write = %+v, want it to stop waiting at its deadline", next)
		}

		close(unstick)
		synctest.Wait()
		if busy, _ := fx.watcher.register([]string{"stuck"}); busy == nil {
			t.Fatal("the late message's id was reusable before its confirm")
		}
		close(late.done)
		synctest.Wait()
		mustRegister(t, fx.watcher, "stuck")
		fx.watcher.release([]string{"first", "stuck"})
	})
}

func TestPublishingDoesNotShareTheCallersBody(t *testing.T) {
	body := []byte("before")
	publishing, err := amqpPublishing(driver.OutboundMessage{Body: body})
	if err != nil {
		t.Fatal(err)
	}
	copy(body, "after!")
	if string(publishing.Body) != "before" {
		t.Fatalf("Body = %q, an abandoned write would send the caller's later data", publishing.Body)
	}
}

// The loop reads parkArguments itself, so an argument added there must show up in the message.
// Durability is a declare flag and not in that table, so its wording is checked separately: a
// non-durable parking queue loses every parked message on a broker restart.
func TestParkingFailureRendersEveryDeclareArgument(t *testing.T) {
	const dest = "orders.deferred"
	cause := classify("publish", driver.KindNotFound, errors.Join(driver.ErrDestinationMissing, errors.New("rabbitmq: publish returned by broker: 312 NO_ROUTE")))
	parking := parkQueueName(dest)
	for _, kind := range []queueKind{queueKindQuorum, queueKindClassic} {
		t.Run(string(kind), func(t *testing.T) {
			err := parkingFailure(parking, kind, cause)
			msg := err.Error()
			for key, val := range parkArguments(dest, kind) {
				rendered := fmt.Sprint(val)
				if s, ok := val.(string); ok {
					rendered = strconv.Quote(s)
				}
				if !strings.Contains(msg, key+"="+rendered) {
					t.Fatalf("parking failure %q missing %s=%s", msg, key, rendered)
				}
			}
			for _, want := range []string{parking, "declares the queue durable", "TopologyDeclare", "TopologyVerify", "TopologyNone"} {
				if !strings.Contains(msg, want) {
					t.Fatalf("parking failure %q missing %q", msg, want)
				}
			}
			if !errors.Is(err, driver.ErrDestinationMissing) {
				t.Fatalf("parking failure dropped ErrDestinationMissing")
			}
		})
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
	await(t, busy, "the release to wake the waiting call")
	mustRegister(t, fx.watcher, "shared")
}

// A settle can find the closed return stream and the buffered reason together. Stopping at the
// closed stream would report a refused message as a lost channel.
func TestPublishWatcherReportsClose(t *testing.T) {
	sizeRefusal := &amqp.Error{Code: 406, Server: true, Reason: "PRECONDITION_FAILED - message size 16777217 is larger than configured max size 16777216"}
	for _, tc := range []struct {
		name   string
		reason *amqp.Error
		want   driver.Kind
		cause  error
	}{
		{"size refusal", sizeRefusal, driver.KindTooLarge, sizeRefusal},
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
			if kind, ok := driver.Classify(reply.closeErr); !reply.closed || !ok || kind != tc.want || !errors.Is(reply.closeErr, tc.cause) {
				t.Fatalf("reply = %+v", reply)
			}
		})
	}
}

// The watcher must outlive the channel until its last call has settled, or that call could not ask
// for the returns filed under its ids.
func TestPublishWatcherClosedLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newWatcherFixture(t)
		mustRegister(t, fx.watcher, "last")
		fx.returns <- amqp.Return{ReplyCode: 312, ReplyText: "NO_ROUTE", MessageId: "last"}
		fx.shutDown(nil)
		for range 50 {
			if busy, live := fx.watcher.register([]string{"late"}); live || busy != nil {
				t.Fatalf("register on closed channel = (busy=%v, live=%t)", busy, live)
			}
		}
		synctest.Wait()
		select {
		case <-fx.watcher.done:
			t.Fatal("watcher exited while id still held")
		default:
		}
		if reply := fx.watcher.settle([]string{"last"}); reply.returned["last"] == nil {
			t.Fatalf("settle after close = %+v", reply)
		}
		// synctest reports a deadlock if the watcher does not exit once its last call has settled.
		fx.conn.detachWatch.Wait()
	})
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
