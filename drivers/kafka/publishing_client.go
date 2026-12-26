package kafka

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/internal/clock"
)

const (
	// replaceClientAfter is the least age of a publishing client before it is replaced, so a busy
	// publisher without permission does not open connections for every message.
	replaceClientAfter = time.Second

	// probeProducerTimeout bounds the check of a client whose last publish failed. A client that failed
	// for good answers from memory.
	probeProducerTimeout = time.Second
)

// publishingClient is a client that publishes go through. franz-go asks the broker once for a producer
// ID and keeps a fatal answer for the life of the client, so every later publish fails even after the
// cause is gone. The answer for a user that may not write to any topic is such a case. Only a new client
// helps then. Consumers have clients of their own, so replacing this one does not disturb them.
type publishingClient struct {
	*kgo.Client
	created time.Time
	users   sync.WaitGroup // Add only while the client is current, under publishing.mu
	failed  atomic.Bool    // a publish failed, and no check has shown yet that the client can still publish
}

type publishing struct {
	clock   clock.Clock
	mu      sync.Mutex
	current *publishingClient
	build   func() (*kgo.Client, error)
	shared  *kgo.Client // the connection's own client, which the connection closes
	closing sync.WaitGroup
}

func newPublishing(shared *kgo.Client, build func() (*kgo.Client, error)) *publishing {
	c := clock.NewReal()
	return &publishing{clock: c, shared: shared, build: build, current: &publishingClient{Client: shared, created: c.Now()}}
}

// acquire returns the client to publish with. The caller must call users.Done when it has finished.
func (p *publishing) acquire(ctx context.Context) *publishingClient {
	p.mu.Lock()
	client := p.current
	client.users.Add(1)
	p.mu.Unlock()
	if !client.failed.Load() || !client.failedForGood(ctx) {
		return client
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.current == client {
		if p.clock.Since(client.created) < replaceClientAfter {
			return client
		}
		// Build under the lock: the codec options share a slice that franz-go writes to.
		built, err := p.build()
		if err != nil {
			return client
		}
		p.current = &publishingClient{Client: built, created: p.clock.Now()}
		p.closeWhenUnused(client)
	}
	client.users.Done()
	p.current.users.Add(1)
	return p.current
}

// failedForGood reports whether the client can never publish again.
func (c *publishingClient) failedForGood(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, probeProducerTimeout)
	defer cancel()
	_, _, err := c.ProducerID(ctx)
	if err == nil {
		c.failed.Store(false)
		return false
	}
	return refusedForGood(err)
}

// refusedForGood reports whether franz-go gave up asking for a producer ID. It wraps the error of an
// attempt that it will repeat, and returns the bare error once it has given up. errors.As would not tell
// them apart.
func refusedForGood(err error) bool {
	refusal, ok := err.(*kerr.Error) //nolint:errorlint // see above
	return ok && !refusal.Retriable
}

// closeWhenUnused closes a replaced client in the background, because closing one can take a while.
func (p *publishing) closeWhenUnused(client *publishingClient) {
	if client.Client == p.shared {
		return
	}
	p.closing.Go(func() {
		client.users.Wait()
		client.Close()
	})
}

// close must run after every producer has closed.
func (p *publishing) close() {
	p.mu.Lock()
	p.closeWhenUnused(p.current)
	p.mu.Unlock()
	p.closing.Wait()
}
