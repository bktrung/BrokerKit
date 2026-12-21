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

func readNErrors(t *testing.T, c *consumer, n int) []error {
	t.Helper()
	got := make([]error, 0, n)
	for range n {
		select {
		case err, ok := <-c.Errors():
			if !ok {
				t.Fatalf("Errors closed early after %d of %d errors: %v", len(got), n, got)
			}
			got = append(got, err)
		case <-time.After(time.Second):
			t.Fatalf("timed out after %d of %d errors: %v", len(got), n, got)
		}
	}
	return got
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

func TestNotificationsNeverCrowdOutSevereOrRecoveryOrFatal(t *testing.T) {
	c := newTestErrorConsumer(t)
	// First notification occupies the single fast-path out slot.
	c.sendError(classify("consumer", driver.KindNotification, errors.New("initial cancel")))
	for range 16 {
		c.sendError(classify("consumer", driver.KindNotification, errors.New("broker cancelled")))
	}
	severe := classify("consumer", driver.KindNotFound, errors.New("re-establishing destination"))
	recovery := classify("consumer", driver.KindTransient, errors.New("channel closed"))
	fatal := classify("consumer", driver.KindFatal, errors.New("fatal frame error"))
	c.sendError(severe)
	c.sendError(recovery)
	c.sendError(fatal)

	// Drain via channel without closing first so relay delivers all tiers in priority order.
	var got []error
	for range 5 {
		select {
		case err := <-c.Errors():
			got = append(got, err)
		case <-time.After(time.Second):
			t.Fatalf("timed out after %d errors: %v", len(got), got)
		}
	}
	if !containsError(got, fatal) || !containsError(got, severe) || !containsError(got, recovery) {
		t.Fatalf("got %v, want fatal, severe, and recovery preserved", got)
	}
	// After the initial fast-path item, pending tiers arrive fatal -> severe -> recovery -> note.
	if !errors.Is(got[1], fatal) || !errors.Is(got[2], severe) || !errors.Is(got[3], recovery) {
		t.Fatalf("tier order = %v, want [initial, fatal, severe, recovery, note]", got)
	}
}

func TestLateTransientDroppedBehindQueuedRecoveryOrFatal(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind driver.Kind
	}{
		{name: "transient", kind: driver.KindTransient},
		{name: "fatal", kind: driver.KindFatal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestErrorConsumer(t)
			// Hold out full so queued tiers are exercised directly.
			notice := classify("consumer", driver.KindNotification, errors.New("cancel"))
			queued := classify("consumer", tc.kind, errors.New("queued signal"))
			late := classify("consumer", driver.KindTransient, errors.New("late transient"))
			c.sendError(notice)
			c.sendError(queued)
			c.sendError(late)

			got := append(readNErrors(t, c, 2), drainErrorBuffer(t, c)...)
			if containsError(got, late) {
				t.Fatalf("late transient displaced queued %s signal: %v", tc.name, got)
			}
			if !containsError(got, queued) {
				t.Fatalf("queued %s signal missing from %v", tc.name, got)
			}
		})
	}
}

func TestSevereErrorNeverDisplacesFatalOrSoleRecovery(t *testing.T) {
	t.Run("preserves fatal", func(t *testing.T) {
		c := newTestErrorConsumer(t)
		fatal := classify("consumer", driver.KindFatal, errors.New("fatal"))
		severe := classify("consumer", driver.KindNotFound, errors.New("missing"))
		c.sendError(fatal)
		c.sendError(severe)
		c.sendError(classify("consumer", driver.KindTransient, errors.New("late transient")))

		got := append(readNErrors(t, c, 2), drainErrorBuffer(t, c)...)
		if !errors.Is(got[0], fatal) || !containsError(got, severe) {
			t.Fatalf("got %v, want fatal first and severe preserved", got)
		}
		if len(got) != 2 {
			t.Fatalf("got %d errors (%v), want fatal and severe only", len(got), got)
		}
	})

	t.Run("preserves sole transient under severe and notification flood", func(t *testing.T) {
		c := newTestErrorConsumer(t)
		c.sendError(classify("consumer", driver.KindNotification, errors.New("occupy out")))
		sole := classify("consumer", driver.KindTransient, errors.New("channel closed"))
		c.sendError(sole)
		for range maxSevereErrors + 2 {
			c.sendError(classify("consumer", driver.KindPermission, errors.New("access refused")))
			c.sendError(classify("consumer", driver.KindNotification, errors.New("cancel")))
		}
		var got []error
		for range maxSevereErrors + 3 {
			select {
			case err := <-c.Errors():
				got = append(got, err)
			case <-time.After(time.Second):
				t.Fatalf("timed out after %d errors: %v", len(got), got)
			}
		}
		if !containsError(got, sole) {
			t.Fatalf("sole transient recovery signal lost: %v", got)
		}
	})

	t.Run("uncomparable error types do not panic", func(t *testing.T) {
		c := newTestErrorConsumer(t)
		e := func(s string) error {
			return classify("consumer", driver.KindNotFound, uncomparableErr{parts: []string{s}})
		}
		c.sendError(classify("consumer", driver.KindNotification, errors.New("occupy out")))
		c.sendError(e("a"))
		c.sendError(e("b"))
		_ = readNErrors(t, c, 3)
	})
}

type uncomparableErr struct{ parts []string }

func (e uncomparableErr) Error() string { return e.parts[0] }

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
