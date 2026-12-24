package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"runtime"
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

func decideFixture(t *testing.T, msgs ...outboundMessage) (*producer, *publishChannel, *watcherFixture) {
	t.Helper()
	fx := newWatcherFixture(t)
	mustRegister(t, fx.watcher, messageIDs(msgs)...)
	return &producer{conn: fx.conn}, &publishChannel{watcher: fx.watcher}, fx
}

func segmentMessage(index int, id, exchange string, confirm publishConfirmation) outboundMessage {
	return outboundMessage{index: index, exchange: exchange, publishing: amqp.Publishing{MessageId: id}, confirm: confirm}
}

func isAMQPCode(err error, code int) bool {
	var amqpErr *amqp.Error
	return errors.As(err, &amqpErr) && amqpErr.Code == code
}

// The cancelled message is still in flight, so the broker can yet return it. If its id were free at
// once, a retry copy with the same id could register it and be failed by that return.
func TestDecideHoldsACancelledCallsIDsUntilResolved(t *testing.T) {
	inFlight := unresolved()
	msg := segmentMessage(0, "held", "", inFlight)
	p, ch, fx := decideFixture(t, msg)
	defer fx.shutDown(nil)
	ctx, cancel := context.WithCancel(context.Background())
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
	select {
	case <-busy:
	case <-time.After(5 * time.Second):
		t.Fatal("id stayed held after confirmation resolved")
	}
	mustRegister(t, ch.watcher, "held")
}

func TestDecideCloseHandling(t *testing.T) {
	t.Run("republishes unblamed segment", func(t *testing.T) {
		acked := segmentMessage(0, "acked", "", resolved(true))
		lost := segmentMessage(1, "lost", "", resolved(false))
		unwritten := segmentMessage(2, "unwritten", "", nil)
		p, ch, fx := decideFixture(t, acked, lost, unwritten)
		fx.shutDown(&amqp.Error{Code: 404, Server: true, Reason: "NOT_FOUND - no exchange 'elsewhere' in vhost '/'"})
		failed := make(map[int]error)
		out := p.decide(context.Background(), ch, []outboundMessage{acked, lost}, []outboundMessage{unwritten}, writeResult{err: classify("publish", driver.KindTransient, amqp.ErrClosed)}, failed)
		if out.err != nil || len(failed) != 0 || len(out.republish) != 2 || out.republish[0].index != 1 || out.republish[1].index != 2 {
			t.Fatalf("decide = %+v failed=%v", out, failed)
		}
	})
	t.Run("fails blamed segment", func(t *testing.T) {
		refused := segmentMessage(0, "refused", "missing", resolved(false))
		neighbour := segmentMessage(1, "neighbour", "", resolved(false))
		p, ch, fx := decideFixture(t, refused, neighbour)
		fx.shutDown(&amqp.Error{Code: 404, Server: true, Reason: "NOT_FOUND - no exchange 'missing' in vhost '/'"})
		failed := make(map[int]error)
		out := p.decide(context.Background(), ch, []outboundMessage{refused, neighbour}, nil, writeResult{}, failed)
		if len(out.republish) != 0 || out.err == nil || !isAMQPCode(failed[0], 404) || !errors.Is(failed[1], amqp.ErrClosed) {
			t.Fatalf("decide = %+v failed=%v", out, failed)
		}
	})
	// Republishing the lost message would put it behind one the call sent later.
	t.Run("keeps order over republishing", func(t *testing.T) {
		lost := segmentMessage(0, "lost", "", resolved(false))
		acked := segmentMessage(1, "acked", "", resolved(true))
		p, ch, fx := decideFixture(t, lost, acked)
		fx.shutDown(&amqp.Error{Code: 404, Server: true, Reason: "NOT_FOUND - no exchange 'elsewhere' in vhost '/'"})
		failed := make(map[int]error)
		out := p.decide(context.Background(), ch, []outboundMessage{lost, acked}, nil, writeResult{}, failed)
		if kind, ok := driver.Classify(failed[0]); len(out.republish) != 0 || !ok || kind != driver.KindTransient || failed[1] != nil {
			t.Fatalf("decide = %+v failed=%v", out, failed)
		}
	})
	// The client marks a channel closed before it sends the notification. Deciding in that gap would
	// see an open channel and fail the unwritten message instead of republishing it.
	t.Run("waits for close after failed write", func(t *testing.T) {
		unwritten := segmentMessage(0, "unwritten", "", nil)
		p, ch, fx := decideFixture(t, unwritten)
		decided := make(chan segmentOutcome, 1)
		failed := make(map[int]error)
		go func() {
			decided <- p.decide(context.Background(), ch, nil, []outboundMessage{unwritten}, writeResult{err: classify("publish", driver.KindTransient, amqp.ErrClosed)}, failed)
		}()
		select {
		case out := <-decided:
			t.Fatalf("decide returned %+v before close", out)
		case <-time.After(50 * time.Millisecond):
		}
		fx.shutDown(&amqp.Error{Code: 404, Server: true, Reason: "NOT_FOUND - no exchange 'elsewhere' in vhost '/'"})
		if out := <-decided; out.err != nil || len(failed) != 0 || len(out.republish) != 1 {
			t.Fatalf("decide = %+v failed=%v", out, failed)
		}
	})
	t.Run("ignores close after all decided", func(t *testing.T) {
		acked := segmentMessage(0, "acked", "", resolved(true))
		p, ch, fx := decideFixture(t, acked)
		fx.shutDown(&amqp.Error{Code: 320, Server: true, Reason: "CONNECTION_FORCED - broker forced connection closure"})
		failed := make(map[int]error)
		if out := p.decide(context.Background(), ch, []outboundMessage{acked}, nil, writeResult{}, failed); out.err != nil || len(out.republish) != 0 || len(failed) != 0 {
			t.Fatalf("decide = %+v failed=%v", out, failed)
		}
	})
	t.Run("isolates matched 403 exchange refusal", func(t *testing.T) {
		culprit := segmentMessage(0, "culprit", "denied", resolved(false))
		bystander := segmentMessage(1, "bystander", "allowed", resolved(false))
		p, ch, fx := decideFixture(t, culprit, bystander)
		fx.shutDown(&amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - access to exchange 'denied' in vhost '/' refused for user 'app'"})
		failed := make(map[int]error)
		out := p.decide(context.Background(), ch, []outboundMessage{culprit, bystander}, nil, writeResult{}, failed)
		if len(out.republish) != 0 {
			t.Fatalf("expected no republish when culprit present, got %+v", out)
		}
		if kind, ok := driver.Classify(failed[0]); !ok || kind != driver.KindPermission {
			t.Fatalf("culprit = %v (kind=%v), want KindPermission", failed[0], kind)
		}
		if kind, ok := driver.Classify(failed[1]); !ok || kind != driver.KindTransient {
			t.Fatalf("bystander = %v (kind=%v), want KindTransient", failed[1], kind)
		}
	})
	t.Run("republishes unmatched 403 on multi-message segment", func(t *testing.T) {
		first := segmentMessage(0, "first", "a", resolved(false))
		second := segmentMessage(1, "second", "b", resolved(false))
		p, ch, fx := decideFixture(t, first, second)
		fx.shutDown(&amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - denied"})
		failed := make(map[int]error)
		out := p.decide(context.Background(), ch, []outboundMessage{first, second}, nil, writeResult{}, failed)
		if out.err != nil || len(failed) != 0 || len(out.republish) != 2 {
			t.Fatalf("decide = %+v failed=%v, want republish of 2", out, failed)
		}
	})
	t.Run("republishes unmatched 403 on shared channel", func(t *testing.T) {
		mine := segmentMessage(0, "mine", "a", resolved(false))
		other := segmentMessage(1, "other", "b", resolved(false))
		p, ch, fx := decideFixture(t, mine)
		mustRegister(t, fx.watcher, other.publishing.MessageId)
		fx.shutDown(&amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - denied"})
		failed := make(map[int]error)
		out := p.decide(context.Background(), ch, []outboundMessage{mine}, nil, writeResult{}, failed)
		if out.err != nil || len(failed) != 0 || len(out.republish) != 1 {
			t.Fatalf("decide = %+v failed=%v, want republish of 1", out, failed)
		}
	})
	t.Run("unmatched 403 fails single unshared caller with KindPermission", func(t *testing.T) {
		sole := segmentMessage(0, "sole", "denied", resolved(false))
		p, ch, fx := decideFixture(t, sole)
		fx.shutDown(&amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - denied"})
		failed := make(map[int]error)
		out := p.decide(context.Background(), ch, []outboundMessage{sole}, nil, writeResult{}, failed)
		if len(out.republish) != 0 {
			t.Fatalf("unexpected republish: %+v", out)
		}
		if kind, ok := driver.Classify(failed[0]); !ok || kind != driver.KindPermission {
			t.Fatalf("sole = %v (kind=%v), want KindPermission", failed[0], kind)
		}
	})
}

func TestProducerCloseIsBoundedByItsContext(t *testing.T) {
	p := &producer{conn: &conn{}}
	if !p.enter() {
		t.Fatal("enter on open producer refused")
	}
	defer p.exit()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- p.Close(ctx) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited past context deadline")
	}
	if p.enter() {
		t.Fatal("enter on closed producer admitted publish")
	}
}

// AMQP puts a one-byte length before a short string, so 255 bytes fit and 256 do not. The client
// finds out only after the method frame is on the wire and then shuts the whole connection down, so
// the refusal has to happen here. The error must not repeat the value.
func TestAmqpPublishingShortStringAndHeaderKeyLimits(t *testing.T) {
	for _, prop := range []struct {
		name, key string
		value     func(amqp.Publishing) string
	}{
		{"CorrelationId", wire.CorrelationID, func(p amqp.Publishing) string { return p.CorrelationId }},
		{"MessageId", wire.ID, func(p amqp.Publishing) string { return p.MessageId }},
		{"Type", wire.Type, func(p amqp.Publishing) string { return p.Type }},
		{"ContentType", wire.DataContentType, func(p amqp.Publishing) string { return p.ContentType }},
	} {
		t.Run(prop.name, func(t *testing.T) {
			atLimit := strings.Repeat("x", 255)
			pub, err := amqpPublishing(driver.OutboundMessage{Headers: []driver.Header{{Key: prop.key, Value: []byte(atLimit)}}})
			if err != nil || prop.value(pub) != atLimit {
				t.Fatalf("255-byte %s failed: err=%v len=%d", prop.name, err, len(prop.value(pub)))
			}
			over := atLimit + "x"
			_, err = amqpPublishing(driver.OutboundMessage{Headers: []driver.Header{{Key: prop.key, Value: []byte(over)}}})
			if kind, ok := driver.Classify(err); err == nil || !ok || kind != driver.KindTooLarge || !strings.Contains(err.Error(), fmt.Sprintf("property %s is 256 bytes", prop.name)) || strings.Contains(err.Error(), over) {
				t.Fatalf("256-byte %s = %v", prop.name, err)
			}
		})
	}
	t.Run("header key limit", func(t *testing.T) {
		atLimit := strings.Repeat("x", 243)
		over := atLimit + "x"
		batch := []driver.OutboundMessage{
			{Headers: []driver.Header{{Key: atLimit, Value: []byte("before")}}},
			{Headers: []driver.Header{{Key: over, Value: []byte("refused")}}},
			{Headers: []driver.Header{{Key: atLimit, Value: []byte("after")}}},
		}
		for i, msg := range batch {
			pub, err := amqpPublishing(msg)
			if i != 1 {
				if err != nil || pub.Headers["cloudEvents:"+atLimit] != string(msg.Headers[0].Value) {
					t.Fatalf("msg %d err=%v", i, err)
				}
				continue
			}
			if kind, ok := driver.Classify(err); err == nil || !ok || kind != driver.KindTooLarge || !strings.Contains(err.Error(), "header key is 256 bytes") || strings.Contains(err.Error(), over) {
				t.Fatalf("oversized key err=%v", err)
			}
		}
		failed := make(map[int]error)
		// A refused segment must need no connection and no channel.
		if consumed, err := (&producer{}).publishSegment(context.Background(), batch[1:2], 0, failed); err != nil || consumed != 1 {
			t.Fatalf("publishSegment = (%d, %v)", consumed, err)
		}
		if kind, ok := driver.Classify(failed[0]); !ok || kind != driver.KindTooLarge {
			t.Fatalf("segment refusal = %v", failed[0])
		}
	})
	t.Run("only oversized message in batch refused", func(t *testing.T) {
		batch := []driver.OutboundMessage{
			{Destination: "orders", Headers: []driver.Header{{Key: wire.ID, Value: []byte("before")}}},
			{Destination: "orders", Headers: []driver.Header{{Key: wire.ID, Value: []byte("refused")}, {Key: wire.CorrelationID, Value: []byte(strings.Repeat("x", 256))}}},
			{Destination: "orders", Headers: []driver.Header{{Key: wire.ID, Value: []byte("after")}}},
		}
		for i, msg := range batch {
			_, err := amqpPublishing(msg)
			if i != 1 && err != nil {
				t.Fatalf("msg %d refused: %v", i, err)
			}
			if i == 1 {
				if kind, ok := driver.Classify(err); err == nil || !ok || kind != driver.KindTooLarge {
					t.Fatalf("msg 1 err=%v", err)
				}
			}
		}
	})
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
