package dispatch

import (
	"context"
	"errors"
	"sync"
	"unsafe"
)

// Work is one handler invocation. Run must include the complete settlement
// path when ordering is required.
type Work struct {
	// Key is retained for layout compatibility (MaxOrderedBufferEntries is
	// derived from Work's 32-byte size on 64-bit platforms). Pool does not
	// read Key; callers that require per-key ordering serialize equal keys
	// before calling Submit.
	Key []byte
	// Run is the invocation itself.
	Run func(context.Context)
}

// MaxOrderedBufferEntries is the largest total ordered buffer in Work entries.
// It is computed as 64 MiB / unsafe.Sizeof(Work{}), which is 67,108,864 / 32
// = 2,097,152 on 64-bit platforms.
const MaxOrderedBufferEntries = int((64 << 20) / unsafe.Sizeof(Work{}))

// Pool owns a fixed number of worker goroutines sharing a single bounded queue.
// Callers that require per-key ordering serialize equal keys before calling
// Submit.
type Pool struct {
	queueDepth int
	queue      chan Work
	ctx        context.Context
	cancel     context.CancelFunc
	workers    sync.WaitGroup
	mu         sync.Mutex
	closed     bool
	closing    chan struct{}
	// active counts Submit calls that have not returned, so Close waits for
	// them before stopping the workers.
	active int
	// outstanding counts accepted work that has not finished (queued plus
	// running), bounding Free against queueDepth.
	outstanding int
	idle        chan struct{}
	free        chan struct{}
}

// NewPool creates a worker pool with concurrency goroutines sharing a queue of
// depth queueSize (raised to concurrency when it is smaller).
//
//nolint:contextcheck // the pool context is deliberately derived from parent.
func NewPool(parent context.Context, concurrency, queueSize int) (*Pool, error) {
	if concurrency < 1 {
		return nil, errors.New("dispatch: concurrency must be positive")
	}
	if queueSize < concurrency {
		queueSize = concurrency
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	queue := make(chan Work, queueSize)
	p := &Pool{
		queueDepth: queueSize,
		queue:      queue,
		ctx:        ctx,
		cancel:     cancel,
		closing:    make(chan struct{}),
		idle:       make(chan struct{}),
		free:       make(chan struct{}, 1),
	}
	for range concurrency {
		p.start(queue)
	}
	return p, nil
}

// Free reports whether the pool can accept another item without blocking.
//
// It answers from the exact count of accepted work that has not finished:
// fewer unfinished items than the queue depth means the shared queue still has
// a free slot, and a caller that submits only while Free reports true never
// blocks in Submit.
func (p *Pool) Free() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.outstanding < p.queueDepth
}

// FreeSignal returns the channel signalled after every finished item.
//
// The channel holds one token and drops further ones, so it is a wake-up hint
// to be paired with a Free check, never a count of idle workers.
func (p *Pool) FreeSignal() <-chan struct{} {
	if p == nil {
		return nil
	}
	return p.free
}

// Submit queues work, returning ctx or pool cancellation when no slot is free.
//
//nolint:contextcheck // submission cancellation is intentionally caller-owned.
func (p *Pool) Submit(ctx context.Context, work Work) error {
	if p == nil || work.Run == nil {
		return errors.New("dispatch: nil pool or work")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return errors.New("dispatch: pool is closed")
	}
	p.active++
	p.outstanding++
	p.mu.Unlock()
	defer p.finishSubmit()
	select {
	case p.queue <- work:
		return nil
	case <-ctx.Done():
		p.release()
		return ctx.Err()
	case <-p.ctx.Done():
		p.release()
		return p.ctx.Err()
	case <-p.closing:
		p.release()
		return errors.New("dispatch: pool is closed")
	}
}

// Close stops accepting work and waits for queued work to finish.
func (p *Pool) Close() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.closing)
	if p.active == 0 {
		close(p.idle)
	}
	idle := p.idle
	p.mu.Unlock()
	<-idle
	p.workers.Wait()
	p.cancel()
}

func (p *Pool) finishSubmit() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.active--
	if p.closed && p.active == 0 {
		close(p.idle)
	}
}

// release records one accepted item as finished and wakes a waiter.
//
// The decrement happens before the hint is sent, so a waiter that checks Free
// after receiving the hint cannot miss this completion: either the counts
// already reflect it, or the buffered token is still there to be received.
func (p *Pool) release() {
	p.mu.Lock()
	p.outstanding--
	p.mu.Unlock()
	select {
	case p.free <- struct{}{}:
	default:
	}
}

func (p *Pool) start(queue <-chan Work) {
	p.workers.Go(func() {
		for {
			select {
			case work := <-queue:
				work.Run(p.ctx)
				p.release()
			case <-p.closing:
				<-p.idle
				for {
					select {
					case work := <-queue:
						work.Run(p.ctx)
						p.release()
					default:
						return
					}
				}
			}
		}
	})
}
