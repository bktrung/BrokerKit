package rabbitmq

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

type stuckAcknowledger struct {
	unstick chan error
	acks    int
	nacks   int
}

func (a *stuckAcknowledger) Ack(uint64, bool) error        { a.acks++; return <-a.unstick }
func (a *stuckAcknowledger) Nack(uint64, bool, bool) error { a.nacks++; return <-a.unstick }
func (a *stuckAcknowledger) Reject(uint64, bool) error     { return errors.New("unexpected reject") }

func TestSettlementCutOffByItsDeadline(t *testing.T) {
	newSettler := func() (*settler, *stuckAcknowledger) {
		ack := &stuckAcknowledger{unstick: make(chan error, 1)}
		c := &consumer{conn: &conn{}, settlers: make(map[*settler]struct{})}
		s := &settler{owner: c, lane: &lane{owner: c}, acknowledger: ack}
		c.settlers[s] = struct{}{}
		return s, ack
	}
	cutOff := func(t *testing.T, s *settler) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		err := s.Ack(ctx)
		if kind, _ := driver.Classify(err); time.Since(start) != time.Second || kind != driver.KindTransient || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Ack = %v after %s, want a transient deadline error after 1s", err, time.Since(start))
		}
		if len(s.owner.settlers) != 1 {
			t.Fatal("the delivery was released before its ack was written")
		}
	}

	t.Run("a retry joins the write", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s, ack := newSettler()
			cutOff(t, s)
			cutOff(t, s)
			if err := s.Nack(t.Context(), driver.NackOptions{Requeue: true}); !errors.Is(err, driver.ErrAlreadySettled) {
				t.Fatalf("Nack during the ack = %v, want ErrAlreadySettled", err)
			}
			ack.unstick <- nil
			synctest.Wait()
			if len(s.owner.settlers) != 0 {
				t.Fatal("the finished ack did not release the delivery")
			}
			if err := s.Ack(t.Context()); err != nil {
				t.Fatalf("retry = %v, want the write's success", err)
			}
			if err := s.Ack(t.Context()); !errors.Is(err, driver.ErrAlreadySettled) {
				t.Fatalf("Ack after a reported success = %v, want ErrAlreadySettled", err)
			}
			if ack.acks != 1 || ack.nacks != 0 {
				t.Fatalf("wrote %d acks and %d nacks, want one ack", ack.acks, ack.nacks)
			}
		})
	})

	t.Run("a failed write can be settled again", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s, ack := newSettler()
			cutOff(t, s)
			ack.unstick <- errors.New("connection lost")
			synctest.Wait()
			ack.unstick <- nil
			if err := s.Nack(t.Context(), driver.NackOptions{Requeue: true}); err != nil {
				t.Fatalf("Nack after the failed ack = %v", err)
			}
			if ack.nacks != 1 || len(s.owner.settlers) != 0 {
				t.Fatalf("nacks=%d outstanding=%d, want one nack and none outstanding", ack.nacks, len(s.owner.settlers))
			}
		})
	})
}
