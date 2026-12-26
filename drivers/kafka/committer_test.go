package kafka

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/bktrung/brokerkit/driver"
)

// newCommitWindow owns partitions 0 to 2 with a stored first position and hands out records records
// of each, in the order of their partitions.
func newCommitWindow(t *testing.T, records int) (*testWindow, map[int32][]driver.InboundMessage) {
	t.Helper()
	w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 100})
	w.assign(0, 1, 2)
	for partition := range int32(3) {
		w.fetch(testPartition(partition), offsetRange(0, int64(records))...)
	}
	held := make(map[int32][]driver.InboundMessage)
	for _, message := range w.started() {
		held[message.Ref.Partition] = append(held[message.Ref.Partition], message)
	}
	w.commitTurn(context.Background())
	w.log.rounds = nil
	return w, held
}

func (w *testWindow) commitTurn(ctx context.Context) {
	w.committer.turn <- struct{}{}
	w.round(ctx)
	<-w.committer.turn
}

// holdFirst blocks the first request until the returned function runs.
func (l *commitLog) holdFirst(rest func(points commitPoints) commitErrors) (release func()) {
	gate := make(chan struct{})
	l.respond(func(ctx context.Context, request int, points commitPoints) commitErrors {
		if request == 1 {
			select {
			case <-gate:
				return nil
			case <-ctx.Done():
				return failAll(points, ctx.Err())
			}
		}
		if rest == nil {
			return nil
		}
		return rest(points)
	})
	return func() { close(gate) }
}

func TestCommitter(t *testing.T) {
	acking := func(message driver.InboundMessage) <-chan error {
		return inBackground(func() error { return ack(message) })
	}
	timed(t, "batches commits arriving during flight", func(t *testing.T) {
		w, held := newCommitWindow(t, 2)
		release := w.log.holdFirst(nil)
		results := []<-chan error{acking(held[0][0])}
		synctest.Wait()
		for _, message := range []driver.InboundMessage{held[1][0], held[1][1], held[2][0]} {
			results = append(results, acking(message))
			synctest.Wait()
		}
		release()
		for _, result := range results {
			require.NoError(t, <-result)
		}
		require.Equal(t, []commitPoints{
			{testPartition(0): {1, 7}},
			{testPartition(1): {2, 7}, testPartition(2): {1, 7}},
		}, w.log.rounds)
	})
	timed(t, "reports each partition its own result", func(t *testing.T) {
		w, held := newCommitWindow(t, 1)
		release := w.log.holdFirst(func(commitPoints) commitErrors {
			return commitErrors{testPartition(1): kerr.NotCoordinator}
		})
		first := acking(held[0][0])
		synctest.Wait()
		refused, accepted := acking(held[1][0]), acking(held[2][0])
		synctest.Wait()
		release()
		require.NoError(t, <-first)
		require.ErrorIs(t, <-refused, kerr.NotCoordinator)
		require.NoError(t, <-accepted)
	})
	// Whoever holds the turn sends for everybody. When that caller's context ends, the others must
	// not see it as their error.
	timed(t, "sender cancellation does not fail others", func(t *testing.T) {
		w, held := newCommitWindow(t, 1)
		w.log.holdFirst(nil)
		w.committer.turn <- struct{}{}
		other := acking(held[1][0])
		synctest.Wait()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		w.round(ctx)
		<-w.committer.turn
		require.NoError(t, <-other)
		require.Equal(t, []int64{1, 1}, w.log.offsets(testPartition(1)))
		require.Empty(t, w.reported(), "a cancelled round is not an outage")
	})
	// The record of a caller that gave up is finished all the same, so the next round stores it.
	timed(t, "a caller that gives up leaves nothing behind", func(t *testing.T) {
		w, held := newCommitWindow(t, 1)
		release := w.log.holdFirst(nil)
		first := acking(held[0][0])
		synctest.Wait()
		ctx, cancel := context.WithCancel(context.Background())
		gone := inBackground(func() error { return held[1][0].Settle.Ack(ctx) })
		synctest.Wait()
		other := acking(held[2][0])
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-gone, context.Canceled)
		require.Empty(t, w.owned[testPartition(1)].waiters)
		release()
		require.NoError(t, <-first)
		require.NoError(t, <-other)
		require.NoError(t, ack(held[1][0]), "a repeated Ack finds the position stored")
		require.Equal(t, []int64{1}, w.log.offsets(testPartition(1)))
	})
	timed(t, "a higher waiter that gives up does not hold back a lower one", func(t *testing.T) {
		w, held := newCommitWindow(t, 2)
		release := w.log.holdFirst(nil)
		first := acking(held[0][0])
		synctest.Wait()
		low := acking(held[1][0])
		synctest.Wait()
		ctx, cancel := context.WithCancel(context.Background())
		high := inBackground(func() error { return held[1][1].Settle.Ack(ctx) })
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-high, context.Canceled)
		release()
		require.NoError(t, <-first)
		require.NoError(t, <-low)
		require.Equal(t, []int64{2}, w.log.offsets(testPartition(1)), "a round sends the current point")
	})
	// The old assignment finished record 0, and the new one has not. Committing the old point now
	// would skip the record.
	timed(t, "a lost partition is left out and its waiter gets ErrRevoked", func(t *testing.T) {
		w, held := newCommitWindow(t, 1)
		release := w.log.holdFirst(nil)
		first := acking(held[0][0])
		synctest.Wait()
		lost, kept := acking(held[1][0]), acking(held[2][0])
		synctest.Wait()
		w.lose(1)
		require.ErrorIs(t, <-lost, ErrRevoked)
		w.assign(1)
		release()
		require.NoError(t, <-first)
		require.NoError(t, <-kept)
		require.Empty(t, w.log.offsets(testPartition(1)))
		require.Equal(t, []int64{1}, w.log.offsets(testPartition(2)))
	})
	timed(t, "nothing is sent when every waiter lost its partition", func(t *testing.T) {
		w, held := newCommitWindow(t, 1)
		release := w.log.holdFirst(nil)
		first := acking(held[0][0])
		synctest.Wait()
		lost := acking(held[1][0])
		synctest.Wait()
		w.lose(1)
		require.ErrorIs(t, <-lost, ErrRevoked)
		release()
		require.NoError(t, <-first)
		require.Equal(t, 1, w.log.requests())
	})
	timed(t, "a caller whose context ends stops waiting for the turn", func(t *testing.T) {
		w, held := newCommitWindow(t, 1)
		w.committer.turn <- struct{}{}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		within(t, 20*time.Millisecond, func() {
			require.ErrorIs(t, held[0][0].Settle.Ack(ctx), context.DeadlineExceeded)
		})
		require.Zero(t, w.log.requests())
	})
	timed(t, "a round that hangs ends at its bound", func(t *testing.T) {
		w, held := newCommitWindow(t, 1)
		w.log.holdFirst(nil)
		start := time.Now()
		require.NoError(t, ack(held[0][0]))
		require.Equal(t, w.commitBound(), time.Since(start))
		require.Equal(t, 2, w.log.requests())
		reported := w.reported()
		require.Len(t, reported, 1)
		requireKind(t, driver.KindNotification, reported[0])
	})
	timed(t, "a real error after a round that hangs reaches the caller", func(t *testing.T) {
		w, held := newCommitWindow(t, 1)
		w.log.holdFirst(func(points commitPoints) commitErrors { return failAll(points, kerr.NotCoordinator) })
		require.ErrorIs(t, ack(held[0][0]), kerr.NotCoordinator)
	})
	timed(t, "a caller waits for rounds that hang until its context ends", func(t *testing.T) {
		w, held := newCommitWindow(t, 1)
		w.log.respond(hangCommits)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		start := time.Now()
		require.ErrorIs(t, held[0][0].Settle.Ack(ctx), context.DeadlineExceeded)
		require.Equal(t, 20*time.Second, time.Since(start))
		w.mu.Lock()
		defer w.mu.Unlock()
		require.Empty(t, w.owned[testPartition(0)].waiters)
	})
	timed(t, "a tiny bound does not send without pause", func(t *testing.T) {
		w, held := newCommitWindow(t, 1)
		w.rebalanceDrainTimeout = 2 * time.Nanosecond
		w.log.respond(hangCommits)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		require.ErrorIs(t, held[0][0].Settle.Ack(ctx), context.DeadlineExceeded)
		require.LessOrEqual(t, w.log.requests(), 5)
	})
}

// hangCommits never answers a request.
func hangCommits(ctx context.Context, _ int, points commitPoints) commitErrors {
	<-ctx.Done()
	return failAll(points, ctx.Err())
}

// franz-go sends no commit while the group joins, which can take longer than one round may.
func TestAckOutlastsAGroupJoin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10, Ordering: driver.OrderingPartition})
		w.runRecommitLoop()
		w.assign(0, 1)
		w.fetch(testPartition(0), 0, 1)
		w.fetch(testPartition(1), 0, 1)
		messages := w.started()
		require.Len(t, messages, 2)
		joined := make(chan struct{})
		w.log.respond(func(ctx context.Context, _ int, points commitPoints) commitErrors {
			select {
			case <-joined:
				return nil
			case <-ctx.Done():
				return failAll(points, ctx.Err())
			}
		})
		first := inBackground(func() error { return ack(messages[0]) })
		second := inBackground(func() error { return ack(messages[1]) })
		synctest.Sleep(3*w.commitBound() + time.Second)
		requireBlocked(t, first)
		requireBlocked(t, second)
		require.Empty(t, w.received())
		close(joined)
		within(t, 0, func() {
			require.NoError(t, <-first)
			require.NoError(t, <-second)
		})
		require.Equal(t, []int64{1, 1}, refOffsets(w.received()))
		require.Len(t, w.reported(), 1, "one report per outage")
	})
}

func TestAckDuringAnOutageEndsWithItsAssignment(t *testing.T) {
	for name, end := range map[string]func(w *testWindow){
		"lost":    func(w *testWindow) { w.lose(0) },
		"revoke":  func(w *testWindow) { w.revoke(0) },
		"release": func(w *testWindow) { _ = w.Release(context.Background()) },
		"stop":    func(w *testWindow) { _ = w.Stop(context.Background()) },
	} {
		timed(t, name, func(t *testing.T) {
			w, held := newCommitWindow(t, 1)
			w.log.respond(hangCommits)
			result := inBackground(func() error { return ack(held[0][0]) })
			requireBlocked(t, result)
			if name == "release" || name == "stop" {
				// The other partitions' deliveries would hold up a Stop.
				w.lose(1, 2)
			}
			go end(w)
			within(t, w.commitBound(), func() { require.ErrorIs(t, <-result, ErrRevoked) })
		})
	}
}

func TestQuietPartitionIsCommittedByTheRetryLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.runRecommitLoop()
		w.log.respond(func(_ context.Context, request int, points commitPoints) commitErrors {
			if request <= 2 {
				return failAll(points, kerr.NotCoordinator)
			}
			return nil
		})
		w.assign(0)
		w.fetch(testPartition(0), 5)
		require.ErrorIs(t, ack(w.started()[0]), kerr.NotCoordinator)
		synctest.Sleep(2*recommitInterval + time.Millisecond)
		require.Equal(t, []int64{6, 6, 6}, w.log.offsets(testPartition(0)))
		_, all := w.storedPosition(testPartition(0))
		require.True(t, all)
		synctest.Sleep(10 * recommitInterval)
		require.Equal(t, 3, w.log.requests(), "nothing is left to store")
		require.Len(t, w.reported(), 1, "one report per outage")
	})
}

func TestCommitErrorKinds(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want driver.Kind
	}{
		{kerr.NotCoordinator, driver.KindNotification},
		{kerr.UnknownTopicOrPartition, driver.KindNotification},
		{errors.New("connection reset"), driver.KindNotification},
		{kerr.GroupAuthorizationFailed, driver.KindPermission},
		{kerr.FencedInstanceID, driver.KindFatal},
	} {
		timed(t, tc.err.Error(), func(t *testing.T) {
			w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
			w.assign(0)
			w.fetch(testPartition(0), 0, 1)
			w.log.respond(func(_ context.Context, request int, points commitPoints) commitErrors {
				if request == 1 {
					return failAll(points, tc.err)
				}
				return nil
			})
			messages := w.started()
			require.ErrorIs(t, ack(messages[0]), tc.err)
			reported := w.reported()
			require.Len(t, reported, 1)
			requireKind(t, tc.want, reported[0])
			require.NoError(t, ack(messages[1]), "the consumer goes on")
			require.NoError(t, ack(messages[0]))
		})
	}
}

// Once a second kind of failure is one that a retry cannot fix, it must still get through.
func TestPermissionErrorIsReportedDuringAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0)
		failure := error(kerr.NotCoordinator)
		w.log.respond(func(_ context.Context, _ int, points commitPoints) commitErrors { return failAll(points, failure) })
		message := w.started()[0]
		require.Error(t, ack(message))
		failure = kerr.GroupAuthorizationFailed
		require.Error(t, ack(message))
		require.Error(t, ack(message))
		reported := w.reported()
		require.Len(t, reported, 2)
		requireKind(t, driver.KindNotification, reported[0])
		requireKind(t, driver.KindPermission, reported[1])
	})
}
