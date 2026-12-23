package rabbitmq

import (
	"context"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

type settler struct {
	owner        *consumer
	lane         *lane
	acknowledger amqp.Acknowledger
	tag          uint64
	mu           sync.Mutex
	settled      bool             // guarded by mu
	write        *settlementWrite // guarded by mu; set until a caller has its outcome
	// generation is the lane generation that received the delivery. counted tells whether it still
	// holds a place in the prefetch windows; that ends when it settles or when the broker cancels
	// its consumer. Both are guarded by owner.mu.
	generation uint64
	counted    bool
}

var _ driver.Settler = (*settler)(nil)

// Ack acknowledges the delivery.
func (s *settler) Ack(ctx context.Context) error {
	return s.settle(ctx, settleAck)
}

// Nack negatively acknowledges the delivery. When Requeue is true, RabbitMQ can redeliver the message.
func (s *settler) Nack(ctx context.Context, options driver.NackOptions) error {
	if options.Requeue {
		return s.settle(ctx, settleRequeue)
	}
	return s.settle(ctx, settleDiscard)
}

type settlementOp uint8

const (
	settleAck settlementOp = iota
	settleDiscard
	settleRequeue
)

// settlementWrite is one ack or nack on its way to the broker. amqp091 takes no
// context for it, and it cannot be undone once written.
type settlementWrite struct {
	op        settlementOp
	done      chan struct{}
	err       error // set before done closes
	abandoned bool  // guarded by settler.mu
}

// settle returns when ctx ends even if the socket write is stuck. The write goes on,
// so the delivery stays settled: a retry of the same operation joins that write for
// its outcome, and any other one is refused.
func (s *settler) settle(ctx context.Context, op settlementOp) error {
	if err := ctx.Err(); err != nil {
		return classify("settle", driver.KindTransient, err)
	}
	s.mu.Lock()
	if write := s.write; write != nil && write.abandoned && write.op == op {
		write.abandoned = false
		s.mu.Unlock()
		return s.await(ctx, write)
	}
	if s.settled {
		s.mu.Unlock()
		return classify("settle", driver.KindFatal, driver.ErrAlreadySettled)
	}
	write := &settlementWrite{op: op, done: make(chan struct{})}
	s.settled, s.write = true, write
	s.mu.Unlock()

	work := func() { s.send(write) }
	if !s.owner.conn.startDetached(work) {
		work()
	}
	return s.await(ctx, write)
}

func (s *settler) send(write *settlementWrite) {
	var err error
	if write.op == settleAck {
		err = s.acknowledger.Ack(s.tag, false)
	} else {
		err = s.acknowledger.Nack(s.tag, false, write.op == settleRequeue)
	}
	if err == nil {
		s.owner.release(s)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		write.err = classifyAMQP("settle", driver.KindTransient, err)
		s.settled = false
		if write.abandoned {
			s.write = nil
		}
	}
	close(write.done)
}

func (s *settler) await(ctx context.Context, write *settlementWrite) error {
	select {
	case <-write.done:
	case <-ctx.Done():
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-write.done:
		if s.write == write {
			s.write = nil
		}
		return write.err
	default:
		write.abandoned = true
		return classify("settle", driver.KindTransient, s.owner.conn.deadlineError(ctx))
	}
}
