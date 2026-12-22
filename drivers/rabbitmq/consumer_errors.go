package rabbitmq

import (
	"sync"

	"github.com/bktrung/brokerkit/driver"
)

const errorBufferSize = 8

// errorBuffer queues consumer errors in arrival order and never blocks a
// sender. The last slot is kept for an error that ends the subscription and the
// one before it for a recovery signal, so routine reports cannot crowd out
// either: a lost recovery signal would leave a dead lane running silently.
type errorBuffer struct {
	out chan error

	mu     sync.Mutex
	ending bool // an error that ends the subscription has been queued
	closed bool
}

func newErrorBuffer() *errorBuffer {
	return &errorBuffer{out: make(chan error, errorBufferSize)}
}

func (c *consumer) sendError(err error) {
	c.errors.send(err)
}

func (b *errorBuffer) send(err error) {
	if err == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.ending {
		return
	}
	limit := errorBufferSize - 2
	switch kind, _ := driver.Classify(err); kind {
	case driver.KindFatal, driver.KindNotFound, driver.KindPermission:
		b.ending, limit = true, errorBufferSize
	case driver.KindTransient: // includes unclassified errors
		limit = errorBufferSize - 1
	}
	if len(b.out) < limit {
		b.out <- err // cannot block: mu makes this the only sender
	}
}

func (b *errorBuffer) close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.closed = true
		close(b.out)
	}
}
