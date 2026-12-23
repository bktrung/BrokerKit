package kafka

import (
	"context"
	"errors"
	"slices"
	"sync"
)

// errCommitAbandoned marks waiters whose sender's context ended mid-request;
// each retries under its own context.
var errCommitAbandoned = errors.New("kafka: offset commit abandoned by its sender")

// commitSender sends one batched offset commit request and returns per-partition errors. A
// partition missing from the result committed.
type commitSender func(ctx context.Context, points map[partitionKey]int64) map[partitionKey]error

// offsetCommitter coalesces concurrent offset commits into one in-flight request without a
// background goroutine: whichever caller takes the turn sends everything queued. franz-go runs
// one CommitOffsetsSync at a time, so one request per settlement would put all of a consumer's
// settlements in a line, each behind a broker round trip. Batching needs no timer or size limit:
// a batch is what arrived during one round trip, so it is one point at low load and grows with
// load.
//
// A Kafka commit is cumulative, so a batch carries only the highest point per partition. Every
// point is a record its caller already handled, so sending one whose caller stopped waiting is
// safe. A lower point that lands after a higher one only causes redelivery.
//
// The zero value is ready for concurrent use.
type offsetCommitter struct {
	mu    sync.Mutex
	queue []*commitWaiter
	turn  chan struct{} // holds one token while a request is in flight
}

type commitWaiter struct {
	key     partitionKey
	point   int64
	tracker *ackTracker
	done    chan error
}

func (o *offsetCommitter) turnChan() chan struct{} {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.turn == nil {
		o.turn = make(chan struct{}, 1)
	}
	return o.turn
}

// commit commits point (offset+1) for key's partition and waits for the result.
func (o *offsetCommitter) commit(ctx context.Context, key partitionKey, tracker *ackTracker, point int64, send commitSender) error {
	turn := o.turnChan()
	w := &commitWaiter{key: key, point: point, tracker: tracker, done: make(chan error, 1)}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		o.mu.Lock()
		o.queue = append(o.queue, w)
		o.mu.Unlock()
		var err error
		select {
		case err = <-w.done:
		case turn <- struct{}{}:
			if len(w.done) == 0 {
				o.sendQueued(ctx, send)
			}
			<-turn
			err = <-w.done
		case <-ctx.Done():
			o.mu.Lock()
			o.queue = slices.DeleteFunc(o.queue, func(q *commitWaiter) bool { return q == w })
			o.mu.Unlock()
			return ctx.Err()
		}
		if !errors.Is(err, errCommitAbandoned) {
			return err
		}
	}
}

// sendDirect sends points in turn, bypassing the queue and its revocation check. The revoke path
// needs this because it commits what a tracker settled after dropping that tracker.
func (o *offsetCommitter) sendDirect(ctx context.Context, points map[partitionKey]int64, send commitSender) map[partitionKey]error {
	turn := o.turnChan()
	select {
	case turn <- struct{}{}:
	case <-ctx.Done():
		return failAll(points, ctx.Err())
	}
	defer func() { <-turn }()
	return send(ctx, points)
}

// sendQueued sends the highest live point per partition. Waiters whose tracker
// was dropped fail here, immediately before the request, so a revoked delivery
// cannot commit under a later assignment. The caller holds the turn.
func (o *offsetCommitter) sendQueued(ctx context.Context, send commitSender) {
	o.mu.Lock()
	queue := o.queue
	o.queue = nil
	o.mu.Unlock()
	points := make(map[partitionKey]int64, len(queue))
	live := queue[:0]
	for _, w := range queue {
		if w.tracker != nil && w.tracker.IsRevoked() {
			w.done <- ErrRevoked
			continue
		}
		points[w.key] = max(points[w.key], w.point)
		live = append(live, w)
	}
	if len(live) == 0 {
		return
	}
	errs := send(ctx, points)
	for _, w := range live {
		err := errs[w.key]
		if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			err = errCommitAbandoned
		}
		w.done <- err
	}
}

func failAll(points map[partitionKey]int64, err error) map[partitionKey]error {
	results := make(map[partitionKey]error, len(points))
	for key := range points {
		results[key] = err
	}
	return results
}
