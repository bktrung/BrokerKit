package rabbitmq

import (
	"context"
	"sync/atomic"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

type settler struct {
	owner        *consumer
	lane         *lane
	acknowledger amqp.Acknowledger
	tag          uint64
	settled      atomic.Bool
	// generation and counted are guarded by owner.mu.
	generation uint64
	counted    bool
}

var _ driver.Settler = (*settler)(nil)

// Ack acknowledges the delivery.
func (s *settler) Ack(ctx context.Context) error {
	return s.settle(ctx, driver.NackOptions{}, false)
}

// Nack negatively acknowledges the delivery. When Requeue is true, RabbitMQ can redeliver the message.
func (s *settler) Nack(ctx context.Context, options driver.NackOptions) error {
	return s.settle(ctx, options, true)
}

// settle checks ctx once before the call because amqp091-go Ack/Nack take no context
// and cannot be undone once written; a post-call ctx check would misreport a settled delivery.
func (s *settler) settle(ctx context.Context, options driver.NackOptions, nack bool) error {
	if err := ctx.Err(); err != nil {
		return classify("settle", driver.KindTransient, err)
	}
	if !s.settled.CompareAndSwap(false, true) {
		return classify("settle", driver.KindFatal, driver.ErrAlreadySettled)
	}

	var err error
	if nack {
		err = s.acknowledger.Nack(s.tag, false, options.Requeue)
	} else {
		err = s.acknowledger.Ack(s.tag, false)
	}
	if err != nil {
		s.settled.Store(false)
		return classifyAMQP("settle", driver.KindTransient, err)
	}

	s.owner.release(s)
	return nil
}
