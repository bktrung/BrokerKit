package rabbitmq

import (
	"context"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

type settler struct {
	mu          sync.Mutex
	owner       *consumer
	destination string
	delivery    amqp.Delivery
	settling    bool
	settled     bool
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
	s.mu.Lock()
	if s.settled || s.settling {
		s.mu.Unlock()
		return classify("settle", driver.KindFatal, driver.ErrAlreadySettled)
	}
	s.settling = true
	s.mu.Unlock()

	var err error
	if nack {
		err = s.delivery.Nack(false, options.Requeue)
	} else {
		err = s.delivery.Ack(false)
	}
	if err != nil {
		s.mu.Lock()
		s.settling = false
		s.mu.Unlock()
		return classifyAMQP("settle", driver.KindTransient, err)
	}

	s.mu.Lock()
	s.settling = false
	s.settled = true
	s.mu.Unlock()
	s.owner.release(s)
	return nil
}
