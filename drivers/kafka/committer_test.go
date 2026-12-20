package kafka

import (
	"context"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/internal/clock"
)

type gatedSender struct {
	gate, started chan struct{}
	once          sync.Once
	mu            sync.Mutex
	rounds        []map[partitionKey]int64
	fail          map[partitionKey]error
}

func newGatedSender() *gatedSender {
	return &gatedSender{gate: make(chan struct{}), started: make(chan struct{})}
}

func (g *gatedSender) send(ctx context.Context, points map[partitionKey]int64) map[partitionKey]error {
	g.mu.Lock()
	g.rounds = append(g.rounds, maps.Clone(points))
	first := len(g.rounds) == 1
	g.mu.Unlock()
	res := make(map[partitionKey]error, len(points))
	if first {
		g.once.Do(func() { close(g.started) })
		select {
		case <-g.gate:
		case <-ctx.Done():
			for k := range points {
				res[k] = ctx.Err()
			}
			return res
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for k := range points {
		res[k] = g.fail[k]
	}
	return res
}

func (g *gatedSender) sent() []map[partitionKey]int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]map[partitionKey]int64(nil), g.rounds...)
}

func waitRound(t *testing.T, o *offsetCommitter, ready func(map[partitionKey]int64) bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for {
		o.mu.Lock()
		var pts map[partitionKey]int64
		if o.round != nil {
			pts = maps.Clone(o.round.points)
		}
		o.mu.Unlock()
		if ready(pts) {
			return
		}
		if err := clock.NewReal().Sleep(ctx, time.Millisecond); err != nil {
			t.Fatalf("collecting round did not converge: %v", pts)
		}
	}
}

type commitResult struct {
	key partitionKey
	err error
}

func commitAsync(o *offsetCommitter, ctx context.Context, key partitionKey, point int64, send commitSender, out chan<- commitResult) {
	go func() { out <- commitResult{key: key, err: o.commit(ctx, key, point, send)} }()
}

func TestCommitter(t *testing.T) {
	p0, p1, p2 := partitionKey{destination: "topic", partition: 0}, partitionKey{destination: "topic", partition: 1}, partitionKey{destination: "topic", partition: 2}
	other := partitionKey{destination: "other", partition: 0}

	t.Run("batches commits arriving during flight", func(t *testing.T) {
		var o offsetCommitter
		s := newGatedSender()
		res := make(chan commitResult, 4)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		commitAsync(&o, ctx, p0, 10, s.send, res)
		<-s.started
		commitAsync(&o, ctx, p1, 5, s.send, res)
		commitAsync(&o, ctx, other, 7, s.send, res)
		waitRound(t, &o, func(p map[partitionKey]int64) bool { return len(p) == 2 })
		commitAsync(&o, ctx, p1, 6, s.send, res)
		waitRound(t, &o, func(p map[partitionKey]int64) bool { return p[p1] == 6 })
		close(s.gate)
		for range 4 {
			if r := <-res; r.err != nil {
				t.Fatalf("commit %v = %v", r.key, r.err)
			}
		}
		if rounds := s.sent(); len(rounds) != 2 || !maps.Equal(rounds[1], map[partitionKey]int64{p1: 6, other: 7}) {
			t.Fatalf("rounds = %v", rounds)
		}
	})
	t.Run("reports each partition its own result", func(t *testing.T) {
		var o offsetCommitter
		s := newGatedSender()
		errRefused := errors.New("refused")
		s.fail = map[partitionKey]error{p1: errRefused}
		res := make(chan commitResult, 3)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		commitAsync(&o, ctx, p0, 1, s.send, res)
		<-s.started
		commitAsync(&o, ctx, p1, 1, s.send, res)
		commitAsync(&o, ctx, p2, 1, s.send, res)
		waitRound(t, &o, func(p map[partitionKey]int64) bool { return len(p) == 2 })
		close(s.gate)
		for range 3 {
			r := <-res
			if r.key == p1 && !errors.Is(r.err, errRefused) {
				t.Fatalf("refused = %v", r.err)
			} else if r.key != p1 && r.err != nil {
				t.Fatalf("accepted %v = %v", r.key, r.err)
			}
		}
	})
	t.Run("sender cancellation does not fail others", func(t *testing.T) {
		var o offsetCommitter
		s := newGatedSender()
		o.mu.Lock()
		o.sending = true
		o.mu.Unlock()
		done := make(chan error, 1)
		go func() { done <- o.commit(context.Background(), p1, 4, s.send) }()
		waitRound(t, &o, func(p map[partitionKey]int64) bool { return len(p) == 1 })
		o.mu.Lock()
		round := o.round
		o.sending = false
		o.mu.Unlock()
		if !o.claim(round) {
			t.Fatal("claim failed")
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		o.send(ctx, round, s.send)
		if err := <-done; err != nil {
			t.Fatalf("follower = %v", err)
		}
		if rounds := s.sent(); len(rounds) != 2 || rounds[1][p1] != 4 {
			t.Fatalf("rounds = %v", rounds)
		}
	})
	t.Run("withdrawn caller removed from round", func(t *testing.T) {
		var o offsetCommitter
		s := newGatedSender()
		res := make(chan commitResult, 3)
		commitAsync(&o, context.Background(), p0, 1, s.send, res)
		<-s.started
		cCtx, cancel := context.WithCancel(context.Background())
		commitAsync(&o, cCtx, p1, 99, s.send, res)
		waitRound(t, &o, func(p map[partitionKey]int64) bool { return len(p) == 1 })
		commitAsync(&o, context.Background(), p2, 7, s.send, res)
		waitRound(t, &o, func(p map[partitionKey]int64) bool { return len(p) == 2 })
		cancel()
		waitRound(t, &o, func(p map[partitionKey]int64) bool { return len(p) == 1 })
		close(s.gate)
		for range 3 {
			r := <-res
			if r.key == p1 && !errors.Is(r.err, context.Canceled) {
				t.Fatalf("cancelled = %v", r.err)
			} else if r.key != p1 && r.err != nil {
				t.Fatalf("live %v = %v", r.key, r.err)
			}
		}
		if rounds := s.sent(); len(rounds) != 2 || !maps.Equal(rounds[1], map[partitionKey]int64{p2: 7}) {
			t.Fatalf("rounds = %v", rounds)
		}
	})
	t.Run("withdrawn highest falls back to lower waiter", func(t *testing.T) {
		var o offsetCommitter
		s := newGatedSender()
		res := make(chan commitResult, 3)
		commitAsync(&o, context.Background(), p0, 1, s.send, res)
		<-s.started
		commitAsync(&o, context.Background(), p1, 5, s.send, res)
		waitRound(t, &o, func(p map[partitionKey]int64) bool { return p[p1] == 5 })
		hCtx, cancel := context.WithCancel(context.Background())
		commitAsync(&o, hCtx, p1, 9, s.send, res)
		waitRound(t, &o, func(p map[partitionKey]int64) bool { return p[p1] == 9 })
		cancel()
		waitRound(t, &o, func(p map[partitionKey]int64) bool { return p[p1] == 5 })
		close(s.gate)
		for range 3 {
			<-res
		}
		if rounds := s.sent(); len(rounds) != 2 || rounds[1][p1] != 5 {
			t.Fatalf("rounds = %v", rounds)
		}
	})
	t.Run("withdraw only waiter drops round", func(t *testing.T) {
		var o offsetCommitter
		s := newGatedSender()
		res := make(chan commitResult, 2)
		commitAsync(&o, context.Background(), p0, 1, s.send, res)
		<-s.started
		cCtx, cancel := context.WithCancel(context.Background())
		commitAsync(&o, cCtx, p1, 4, s.send, res)
		waitRound(t, &o, func(p map[partitionKey]int64) bool { return len(p) == 1 })
		cancel()
		waitRound(t, &o, func(p map[partitionKey]int64) bool { return len(p) == 0 })
		close(s.gate)
		for range 2 {
			<-res
		}
		if rounds := s.sent(); len(rounds) != 1 {
			t.Fatalf("rounds = %v, want 1", rounds)
		}
	})
}
