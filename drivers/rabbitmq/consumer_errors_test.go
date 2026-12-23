package rabbitmq

import (
	"errors"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

func newTestErrorConsumer(t *testing.T) *consumer {
	t.Helper()
	c := &consumer{errors: newErrorBuffer(), stoppedC: make(chan struct{})}
	t.Cleanup(c.errors.close)
	return c
}

func drainErrorBuffer(t *testing.T, c *consumer) []error {
	t.Helper()
	c.errors.close()
	var got []error
	for {
		select {
		case err, ok := <-c.Errors():
			if !ok {
				return got
			}
			got = append(got, err)
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for error buffer to close")
		}
	}
}

func containsError(errs []error, target error) bool {
	for _, err := range errs {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

func TestErrorBufferKeepsArrivalOrder(t *testing.T) {
	c := newTestErrorConsumer(t)
	sent := []error{
		classify("consumer", driver.KindNotification, errors.New("cancelled")),
		classify("consumer", driver.KindTransient, errors.New("channel closed")),
		classify("consumer", driver.KindTooLarge, errors.New("too large")),
		classify("consumer", driver.KindFatal, errors.New("frame error")),
	}
	for _, err := range sent {
		c.sendError(err)
	}
	got := drainErrorBuffer(t, c)
	if len(got) != len(sent) {
		t.Fatalf("got %v, want %v", got, sent)
	}
	for i := range sent {
		if !errors.Is(got[i], sent[i]) {
			t.Fatalf("got %v, want %v", got, sent)
		}
	}
}

func TestReportsNeverCrowdOutRecoveryOrEndingErrors(t *testing.T) {
	for _, kind := range []driver.Kind{driver.KindFatal, driver.KindNotFound, driver.KindPermission} {
		t.Run(kind.String(), func(t *testing.T) {
			c := newTestErrorConsumer(t)
			flood := func(kind driver.Kind) {
				for range 2 * errorBufferSize {
					c.sendError(classify("consumer", kind, errors.New("flood")))
				}
			}
			recovery := classify("consumer", driver.KindTransient, errors.New("channel closed"))
			ending := classify("consumer", kind, errors.New("ending"))
			flood(driver.KindNotification)
			flood(driver.KindTooLarge)
			c.sendError(recovery)
			flood(driver.KindTransient)
			c.sendError(ending)
			got := drainErrorBuffer(t, c)
			if !containsError(got, recovery) || !containsError(got, ending) {
				t.Fatalf("got %v, want the recovery and ending errors kept", got)
			}
		})
	}
}

func TestErrorBufferConcurrentSendAndClose(t *testing.T) {
	c := newTestErrorConsumer(t)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 50 {
				c.sendError(classify("consumer", driver.KindNotification, errors.New("cancel")))
				c.sendError(classify("consumer", driver.KindNotFound, errors.New("missing")))
				c.sendError(classify("consumer", driver.KindTransient, errors.New("closed")))
			}
		})
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range c.Errors() {
		}
	}()
	wg.Wait()
	c.errors.close()
	c.errors.close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Errors channel did not close")
	}
}

func TestWatchCloseClassification(t *testing.T) {
	cases := []struct {
		name        string
		err         *amqp.Error
		closeOnly   bool
		ending      bool
		wantAny     bool
		wantKind    driver.Kind
		wantMissing bool
		wantClosed  bool
	}{
		{name: "404 transient with ErrDestinationMissing", err: &amqp.Error{Code: 404, Server: true, Reason: "NOT_FOUND - no queue"}, wantAny: true, wantKind: driver.KindTransient, wantMissing: true},
		{name: "403 transient", err: &amqp.Error{Code: 403, Server: true, Reason: "ACCESS_REFUSED - denied"}, wantAny: true, wantKind: driver.KindTransient},
		{name: "server 501 fatal", err: &amqp.Error{Code: 501, Server: true, Reason: "FRAME_ERROR"}, wantAny: true, wantKind: driver.KindFatal},
		{name: "server 504 fatal", err: &amqp.Error{Code: 504, Server: true, Reason: "CHANNEL_ERROR"}, wantAny: true, wantKind: driver.KindFatal},
		{name: "client 504 transient", err: &amqp.Error{Code: 504, Server: false, Reason: "channel closed"}, wantAny: true, wantKind: driver.KindTransient},
		{name: "unexpected clean close", closeOnly: true, wantAny: true, wantKind: driver.KindTransient, wantClosed: true},
		{name: "nil err while open", err: nil, wantAny: true, wantKind: driver.KindTransient, wantClosed: true},
		{name: "clean close while ending", closeOnly: true, ending: true, wantAny: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestErrorConsumer(t)
			if tc.ending {
				c.state = teardownDraining
			}
			closes := make(chan *amqp.Error, 1)
			if tc.closeOnly {
				close(closes)
			} else {
				closes <- tc.err
			}
			c.events.Add(1)
			c.watchClose(closes)
			select {
			case got := <-c.Errors():
				if !tc.wantAny {
					t.Fatalf("unexpected error emitted: %v", got)
				}
				if kind, ok := driver.Classify(got); !ok || kind != tc.wantKind {
					t.Fatalf("kind = (%v, %t), want %v (err=%v)", kind, ok, tc.wantKind, got)
				}
				if errors.Is(got, driver.ErrDestinationMissing) != tc.wantMissing {
					t.Fatalf("ErrDestinationMissing = %t, want %t (err=%v)", errors.Is(got, driver.ErrDestinationMissing), tc.wantMissing, got)
				}
				if tc.wantClosed && !errors.Is(got, amqp.ErrClosed) {
					t.Fatalf("err = %v, want amqp.ErrClosed", got)
				}
			default:
				if tc.wantAny {
					t.Fatal("expected error emitted, got none")
				}
			}
		})
	}
}
