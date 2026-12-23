package kafka

import (
	"context"
	"errors"
	"maps"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestConsumerBuildChecksRebalanceTimeout(t *testing.T) {
	const explicit = 250 * time.Millisecond
	for _, tc := range []struct {
		name             string
		drain, rebalance time.Duration
		wantErr          bool
	}{
		{"equal explicit", explicit, explicit, true},
		{"below default", 0, defaultKafkaRebalanceDrainTimeout - time.Second, true},
		{"above explicit", explicit, explicit + time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bound := tc.drain
			if bound == 0 {
				bound = defaultKafkaRebalanceDrainTimeout
			}
			c := &conn{
				clientOpts: []kgo.Opt{noDialKafkaOption()}, rebalanceDrainTimeout: tc.drain,
				driverOptions: map[string]string{"kafka.rebalanceTimeout": tc.rebalance.String()},
			}
			val, err := c.Consumer(context.Background(), driver.ConsumerConfig{Group: "rt", Destinations: []string{"topic"}, Prefetch: 1})
			if tc.wantErr {
				var classified *driver.Error
				if err == nil || !errors.As(err, &classified) || classified.Kind() != driver.KindFatal {
					t.Fatalf("Consumer = (%v, %v), want fatal error", val, err)
				}
				for _, want := range []string{"kafka.rebalanceTimeout", tc.rebalance.String(), bound.String()} {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("error %q missing %q", err, want)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("Consumer = %v", err)
			}
			stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := val.Stop(stopCtx); err != nil {
				t.Fatalf("Stop = %v", err)
			}
		})
	}
}

func TestConsumerRevokeCommitIsBatchedAndBounded(t *testing.T) {
	newConsumer := func(t *testing.T, drain time.Duration) (*consumer, *clock.Fake, *settler) {
		t.Helper()
		p0, p1, p2 := partitionKey{destination: "topic", partition: 0}, partitionKey{destination: "topic", partition: 1}, partitionKey{destination: "topic", partition: 2}
		t0, t1, t2 := newAckTracker(41), newAckTracker(10), newAckTracker(7)
		for off := int64(10); off <= 12; off++ {
			_ = t1.Ack(off, commitOK)
		}
		_ = t2.Ack(7, commitOK)
		s := &settler{record: &kgo.Record{Topic: "topic", Partition: 0, Offset: 41}, tracker: t0, key: p0}
		clk := clock.NewFake(time.Unix(0, 0))
		return &consumer{
			errors: make(chan error, 8), clock: clk, rebalanceDrainTimeout: drain,
			trackers: map[partitionKey]*ackTracker{p0: t0, p1: t1, p2: t2},
			owned:    map[partitionKey]bool{p0: true, p1: true, p2: true},
			settlers: map[partitionKey]*settler{s.key: s}, settlerCh: make(chan struct{}, 1), commitFn: commitNothing,
			userPaused: make(map[string]bool),
		}, clk, s
	}
	// Advancing the fake clock before the timer is armed would not fire it, and the test would
	// hang.
	waitWaiter := func(t *testing.T, clk *clock.Fake) {
		t.Helper()
		guard := clock.NewReal().Timer(time.Second)
		defer guard.Stop()
		for clk.NumWaiters() == 0 {
			select {
			case <-guard.C:
				t.Fatal("timer not armed")
			default:
				runtime.Gosched()
			}
		}
	}
	assertExpired := func(t *testing.T, c *consumer, want int) {
		t.Helper()
		found := 0
		for {
			select {
			case err := <-c.Errors():
				if !errors.Is(err, errRevokeCommitBound) {
					continue
				}
				if k, ok := driver.Classify(err); !ok || k != driver.KindTransient {
					t.Fatalf("err %v kind=(%v,%t), want transient", err, k, ok)
				}
				found++
			default:
				if found != want {
					t.Fatalf("bound-expired errors = %d, want %d", found, want)
				}
				return
			}
		}
	}
	// Partition 3 has no tracker, so the revoke has nothing to commit for it and must not report
	// it.
	parts := map[string][]int32{"topic": {0, 1, 2, 3}}
	t.Run("bound ends batched request", func(t *testing.T) {
		const drain, bound = 300 * time.Millisecond, 100 * time.Millisecond
		c, clk, held := newConsumer(t, drain)
		pts, obs := make(chan map[partitionKey]int64, 1), make(chan error, 1)
		calls := 0
		c.commitFn = func(ctx context.Context, sent map[partitionKey]int64) map[partitionKey]error {
			calls++
			pts <- sent
			<-ctx.Done()
			obs <- ctx.Err()
			return nil
		}
		start, done := clk.Now(), make(chan struct{})
		go func() { c.onPartitionsRevoked(context.Background(), nil, parts); close(done) }()
		waitWaiter(t, clk)
		clk.Advance(drain)
		want := map[partitionKey]int64{{destination: "topic", partition: 0}: 41, {destination: "topic", partition: 1}: 13, {destination: "topic", partition: 2}: 8}
		if got := <-pts; !maps.Equal(got, want) {
			t.Fatalf("points = %v, want %v", got, want)
		}
		waitWaiter(t, clk)
		clk.Advance(bound)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("onPartitionsRevoked hung")
		}
		if clk.Since(start) != drain+bound || <-obs == nil || calls != 1 || !errors.Is(held.tracker.Ack(41, commitOK), ErrRevoked) {
			t.Fatalf("elapsed=%s calls=%d", clk.Since(start), calls)
		}
		assertExpired(t, c, 3)
	})
	// The commit gets a third of the drain bound. A bound of 2ns rounds that down to zero.
	t.Run("zero commit room starts no request", func(t *testing.T) {
		c, clk, _ := newConsumer(t, 2*time.Nanosecond)
		calls := 0
		c.commitFn = func(context.Context, map[partitionKey]int64) map[partitionKey]error { calls++; return nil }
		done := make(chan struct{})
		go func() { c.onPartitionsRevoked(context.Background(), nil, parts); close(done) }()
		waitWaiter(t, clk)
		clk.Advance(2 * time.Nanosecond)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("onPartitionsRevoked hung")
		}
		if calls != 0 {
			t.Fatalf("calls = %d, want 0", calls)
		}
		assertExpired(t, c, 3)
	})
}
