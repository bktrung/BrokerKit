package brokerkit

import "github.com/bktrung/brokerkit/internal/sched"

// orderedDispatch keeps at most one delivery per key inside the scheduler or on
// a worker. Later arrivals for a busy key wait here in arrival order, so equal
// keys stay serialized across mixed priorities, busy keys never clog lanes or
// starve idle workers, and every idle key stays visible to the scheduler. Only
// the dispatch loop touches it.
type orderedDispatch struct {
	// queues has an entry while a key owns a delivery in a lane or on a worker,
	// or is blocked. The value holds the deliveries waiting behind it.
	queues  map[string][]*delivery
	waiting int
	// blocked lists the keys whose next delivery found its lane full.
	blocked []string
}

func (o *orderedDispatch) admit(r *Runner, scheduler *sched.Scheduler, item *delivery) (bool, error) {
	item.key = string(item.message.Key)
	if queue, busy := o.queues[item.key]; busy {
		o.queues[item.key] = append(queue, item)
		o.waiting++
		return true, nil
	}
	queued, err := enqueueLane(r, scheduler, item)
	if queued {
		o.queues[item.key] = nil
	}
	return queued, err
}

// finish hands the key of a completed delivery to the next one waiting on it.
func (o *orderedDispatch) finish(r *Runner, scheduler *sched.Scheduler, key string) error {
	if len(o.queues[key]) == 0 {
		delete(o.queues, key)
		return nil
	}
	o.blocked = append(o.blocked, key)
	return o.promote(r, scheduler)
}

// promote moves the head of every blocked key whose lane has room again.
func (o *orderedDispatch) promote(r *Runner, scheduler *sched.Scheduler) error {
	kept := o.blocked[:0]
	for _, key := range o.blocked {
		queue := o.queues[key]
		queued, err := enqueueLane(r, scheduler, queue[0])
		if err != nil {
			return err
		}
		if !queued {
			kept = append(kept, key)
			continue
		}
		queue[0] = nil
		o.queues[key] = queue[1:]
		o.waiting--
	}
	clear(o.blocked[len(kept):])
	o.blocked = kept
	return nil
}
