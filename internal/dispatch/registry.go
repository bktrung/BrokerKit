package dispatch

import (
	"context"
	"sync"
)

// Registry counts accepted work until the worker finishes it. The zero value
// is empty, and every method is safe for concurrent use.
type Registry struct {
	mu    sync.Mutex
	count int
	// zero is closed when count next reaches zero; nil while nobody waits.
	zero chan struct{}
}

// Add registers one piece of work.
func (r *Registry) Add() {
	r.mu.Lock()
	r.count++
	r.mu.Unlock()
}

// Done finishes one piece of work.
func (r *Registry) Done() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.count--
	if r.count == 0 && r.zero != nil {
		close(r.zero)
		r.zero = nil
	}
}

// Len returns the number of pieces of work still registered.
func (r *Registry) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.count
}

// WaitZero waits until the registry is empty.
func (r *Registry) WaitZero(ctx context.Context) error {
	r.mu.Lock()
	if r.count == 0 {
		r.mu.Unlock()
		return nil
	}
	if r.zero == nil {
		r.zero = make(chan struct{})
	}
	zero := r.zero
	r.mu.Unlock()
	select {
	case <-zero:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
