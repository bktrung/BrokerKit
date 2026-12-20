package kafka

import (
	"context"
	"errors"
	"sync"
)

// errCommitRoundAbandoned marks partitions whose sender context ended before completion.
var errCommitRoundAbandoned = errors.New("kafka: offset commit round abandoned by its sender")

// commitSender sends one batched offset commit request and returns per-partition errors.
type commitSender func(ctx context.Context, points map[partitionKey]int64) map[partitionKey]error

// offsetCommitter coalesces concurrent offset commits into a single in-flight
// request without a background goroutine. Each partition keeps its highest
// requested offset; the first caller sends and hands off queued callers on return.
// The zero value is ready for concurrent use.
type offsetCommitter struct {
	mu      sync.Mutex
	sending bool
	round   *commitRound
}

type commitWaiter struct {
	point int64
}

type commitRound struct {
	points  map[partitionKey]int64
	waiters map[partitionKey][]*commitWaiter
	errs    map[partitionKey]error // written by sender before closing done
	done    chan struct{}
	lead    chan struct{} // closed when the preceding flight ends
}

// commit commits point (offset+1) for key's partition and waits for its round.
func (o *offsetCommitter) commit(ctx context.Context, key partitionKey, point int64, send commitSender) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		round, waiter := o.join(key, point)
		err := o.await(ctx, round, key, waiter, send)
		if !errors.Is(err, errCommitRoundAbandoned) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (o *offsetCommitter) join(key partitionKey, point int64) (*commitRound, *commitWaiter) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.round == nil {
		o.round = &commitRound{
			points:  make(map[partitionKey]int64, 1),
			waiters: make(map[partitionKey][]*commitWaiter, 1),
			done:    make(chan struct{}),
			lead:    make(chan struct{}),
		}
	}
	waiter := &commitWaiter{point: point}
	o.round.waiters[key] = append(o.round.waiters[key], waiter)
	if current, queued := o.round.points[key]; !queued || point > current {
		o.round.points[key] = point
	}
	return o.round, waiter
}

// withdraw removes waiter before round is claimed so canceled callers do not commit.
func (o *offsetCommitter) withdraw(round *commitRound, key partitionKey, waiter *commitWaiter) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.round != round {
		return false
	}
	waiters := round.waiters[key]
	for i, candidate := range waiters {
		if candidate != waiter {
			continue
		}
		last := len(waiters) - 1
		waiters[i] = waiters[last]
		waiters[last] = nil
		waiters = waiters[:last]
		break
	}
	if len(waiters) == 0 {
		delete(round.waiters, key)
		delete(round.points, key)
	} else {
		round.waiters[key] = waiters
		maxPoint := waiters[0].point
		for _, remaining := range waiters[1:] {
			if remaining.point > maxPoint {
				maxPoint = remaining.point
			}
		}
		round.points[key] = maxPoint
	}
	if len(round.points) == 0 {
		o.round = nil
	}
	return true
}

func (o *offsetCommitter) await(ctx context.Context, round *commitRound, key partitionKey, waiter *commitWaiter, send commitSender) error {
	lead := round.lead
	for {
		if o.claim(round) {
			o.send(ctx, round, send)
		}
		select {
		case <-round.done:
			return round.errs[key]
		case <-lead:
			lead = nil
		case <-ctx.Done():
			o.withdraw(round, key, waiter)
			return ctx.Err()
		}
	}
}

func (o *offsetCommitter) claim(round *commitRound) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.sending || o.round != round {
		return false
	}
	o.sending = true
	o.round = nil
	return true
}

// send executes round and closes next.lead only after clearing sending.
func (o *offsetCommitter) send(ctx context.Context, round *commitRound, send commitSender) {
	errs := send(ctx, round.points)
	if ctx.Err() != nil {
		for key, err := range errs {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				errs[key] = errCommitRoundAbandoned
			}
		}
	}
	round.errs = errs
	close(round.done)
	o.mu.Lock()
	o.sending = false
	next := o.round
	o.mu.Unlock()
	if next != nil {
		close(next.lead)
	}
}
