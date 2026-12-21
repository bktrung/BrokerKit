package brokerkit

import (
	"sync"

	"github.com/bktrung/brokerkit/internal/sched"
)

type deferredDelivery struct {
	work   *delivery
	laneID string
}

type deferredQueue struct {
	items   []deferredDelivery
	head    int
	blocked bool
}

func (q *deferredQueue) len() int {
	return len(q.items) - q.head
}

func (q *deferredQueue) push(d deferredDelivery) {
	q.items = append(q.items, d)
}

func (q *deferredQueue) peek() *deferredDelivery {
	return &q.items[q.head]
}

func (q *deferredQueue) pop() deferredDelivery {
	item := q.items[q.head]
	q.items[q.head] = deferredDelivery{}
	q.head++
	if q.head == len(q.items) {
		q.items = q.items[:0]
		q.head = 0
	}
	return item
}

// completedKeys collects finished ordering keys from workers without ever
// blocking a worker goroutine, even if the dispatch loop exits early on error.
// At most Concurrency keys can be in flight at once, so keys stays bounded.
type completedKeys struct {
	mu     sync.Mutex
	keys   []string
	notify chan struct{}
}

func newCompletedKeys() *completedKeys {
	return &completedKeys{notify: make(chan struct{}, 1)}
}

func (c *completedKeys) push(key string) {
	c.mu.Lock()
	c.keys = append(c.keys, key)
	c.mu.Unlock()
	select {
	case c.notify <- struct{}{}:
	default:
	}
}

func (c *completedKeys) drain() []string {
	c.mu.Lock()
	if len(c.keys) == 0 {
		c.mu.Unlock()
		return nil
	}
	out := c.keys
	c.keys = nil
	c.mu.Unlock()
	return out
}

// orderedDispatchState keeps at most one item per key inside sched.Scheduler
// (or executing on a worker) at any time. Subsequent arrivals for that key wait
// in a per-key FIFO queue, so:
//   - same-key messages stay strictly serialized in arrival order even across
//     mixed priorities;
//   - busy keys never clog scheduler lanes or starve idle workers;
//   - all eligible inactive keys stay inside sched.Scheduler so WRR priority
//     weighting and deadline promotion remain exact.
//
// All methods except done.push run exclusively on the runDispatchPipeline
// goroutine.
type orderedDispatchState struct {
	maxPipeline   int
	inFlight      map[string]struct{}
	inScheduler   map[string]struct{}
	deferred      map[string]*deferredQueue
	deferredCount int
	blockedKeys   []string
	done          *completedKeys
}

func newOrderedDispatchState(maxPipeline int) *orderedDispatchState {
	return &orderedDispatchState{
		maxPipeline: maxPipeline,
		inFlight:    make(map[string]struct{}),
		inScheduler: make(map[string]struct{}),
		deferred:    make(map[string]*deferredQueue),
		done:        newCompletedKeys(),
	}
}

func (o *orderedDispatchState) pendingCount() int {
	if o == nil {
		return 0
	}
	return o.deferredCount
}

func (o *orderedDispatchState) inPipeline(schedulerPending int) int {
	return len(o.inFlight) + schedulerPending + o.deferredCount
}

func (o *orderedDispatchState) hasKey(key string) bool {
	if _, ok := o.inFlight[key]; ok {
		return true
	}
	if _, ok := o.inScheduler[key]; ok {
		return true
	}
	q := o.deferred[key]
	return q != nil && q.len() > 0
}

func (o *orderedDispatchState) isActiveOrScheduled(key string) bool {
	if _, ok := o.inFlight[key]; ok {
		return true
	}
	_, ok := o.inScheduler[key]
	return ok
}

func (o *orderedDispatchState) deferItem(key string, work *delivery, laneID string) {
	q := o.deferred[key]
	if q == nil {
		q = &deferredQueue{}
		o.deferred[key] = q
	}
	q.push(deferredDelivery{work: work, laneID: laneID})
	o.deferredCount++
}

func (o *orderedDispatchState) drainDoneKeys(r *Runner, scheduler *sched.Scheduler) error {
	for _, key := range o.done.drain() {
		if err := o.releaseKey(r, scheduler, key); err != nil {
			return err
		}
	}
	return nil
}

func (o *orderedDispatchState) releaseKey(r *Runner, scheduler *sched.Scheduler, key string) error {
	delete(o.inFlight, key)
	q := o.deferred[key]
	if q == nil || q.len() == 0 {
		return nil
	}
	head := q.peek()
	laneID, queued, err := enqueuePendingDelivery(r, scheduler, head.work, head.laneID)
	if err != nil {
		return err
	}
	if queued {
		q.pop()
		o.deferredCount--
		if q.len() == 0 {
			delete(o.deferred, key)
		}
		o.inScheduler[key] = struct{}{}
		return nil
	}
	head.laneID = laneID
	if !q.blocked {
		q.blocked = true
		o.blockedKeys = append(o.blockedKeys, key)
	}
	return nil
}

func (o *orderedDispatchState) promoteBlocked(r *Runner, scheduler *sched.Scheduler) error {
	if len(o.blockedKeys) == 0 {
		return nil
	}
	remaining := o.blockedKeys[:0]
	for _, key := range o.blockedKeys {
		q := o.deferred[key]
		if q == nil || q.len() == 0 {
			delete(o.deferred, key)
			continue
		}
		if o.isActiveOrScheduled(key) {
			q.blocked = false
			continue
		}
		head := q.peek()
		laneID, queued, err := enqueuePendingDelivery(r, scheduler, head.work, head.laneID)
		if err != nil {
			return err
		}
		if queued {
			q.blocked = false
			q.pop()
			o.deferredCount--
			if q.len() == 0 {
				delete(o.deferred, key)
			}
			o.inScheduler[key] = struct{}{}
			continue
		}
		head.laneID = laneID
		remaining = append(remaining, key)
	}
	for i := len(remaining); i < len(o.blockedKeys); i++ {
		o.blockedKeys[i] = ""
	}
	o.blockedKeys = remaining
	return nil
}

func enqueueOrDefer(r *Runner, scheduler *sched.Scheduler, ordered *orderedDispatchState, pending *delivery, pendingLane string) (string, bool, error) {
	if ordered != nil {
		key := string(pending.message.Key)
		if ordered.hasKey(key) {
			ordered.deferItem(key, pending, pendingLane)
			return "", true, nil
		}
		laneID, queued, err := enqueuePendingDelivery(r, scheduler, pending, pendingLane)
		if queued {
			ordered.inScheduler[key] = struct{}{}
		}
		return laneID, queued, err
	}
	return enqueuePendingDelivery(r, scheduler, pending, pendingLane)
}
