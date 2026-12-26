package kafka

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/bktrung/brokerkit/driver"
)

// coreStopTimeout is what the core gives Stop by default.
const coreStopTimeout = 10 * time.Second

func (w *testWindow) stopLikeTheCore() error {
	ctx, cancel := context.WithTimeout(context.Background(), coreStopTimeout)
	defer cancel()
	return w.Stop(ctx)
}

func TestStopReturnsTheCommitError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0)
		w.log.respond(failCommits)
		require.Error(t, ack(w.started()[0]))
		within(t, coreStopTimeout-time.Second, func() {
			err := w.stopLikeTheCore()
			require.ErrorIs(t, err, kerr.NotCoordinator)
			require.ErrorIs(t, err, errCommitBound)
		})
		require.Empty(t, w.conn.consumers, "a failed commit must not keep the consumer registered")
	})
}

func TestStopStoresWorkFinishedInAnyOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0, 1, 2)
		messages := w.started()
		require.NoError(t, ack(messages[2]))
		require.NoError(t, ack(messages[1]))
		require.ErrorIs(t, w.Stop(context.Background()), driver.ErrResourcesOutstanding)
		require.NoError(t, ack(messages[0]))
		require.NoError(t, w.stopLikeTheCore())
		require.Contains(t, w.log.offsets(testPartition(0)), int64(3))
	})
}

func TestReleaseWithNothingOutstandingStoresFinishedWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0)
		w.log.respond(func(_ context.Context, request int, points commitPoints) commitErrors {
			if request == 1 {
				return failAll(points, kerr.NotCoordinator)
			}
			return nil
		})
		require.Error(t, ack(w.started()[0]))
		require.NoError(t, w.Release(context.Background()))
		require.Equal(t, []int64{1, 1}, w.log.offsets(testPartition(0)))
	})
	t.Run("and only logs a commit that fails", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
			w.assign(0)
			w.fetch(testPartition(0), 0)
			w.log.respond(failCommits)
			require.Error(t, ack(w.started()[0]))
			require.NoError(t, w.Release(context.Background()))
		})
	})
}

func TestReleaseAbandonsWhatIsOutstanding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0, 1)
		messages := w.started()
		waiting := make(chan struct{})
		w.log.respond(func(ctx context.Context, _ int, points commitPoints) commitErrors {
			close(waiting)
			<-ctx.Done()
			return failAll(points, ctx.Err())
		})
		stuck := inBackground(func() error { return ack(messages[0]) })
		<-waiting
		within(t, 0, func() { require.NoError(t, w.Release(context.Background())) })
		require.ErrorIs(t, <-stuck, ErrRevoked)
		require.ErrorIs(t, ack(messages[1]), ErrRevoked)
		require.Equal(t, 1, w.log.requests())
		_, open := <-w.Messages()
		require.False(t, open, "Messages() is still open")
	})
}

// StartLatest: the group has no position yet. If the consumer stops without storing one, the next one
// starts at the end of the log and skips this record.
func TestStopStoresTheFirstPosition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
		w.assign(0)
		w.fetch(testPartition(0), 5)
		message := w.started()[0]
		require.NoError(t, w.Drain(context.Background()))
		require.NoError(t, requeue(message))
		require.NoError(t, w.stopLikeTheCore())
		require.Equal(t, []int64{5}, w.log.offsets(testPartition(0)))
	})
}

func TestFailedCommitIsRetriedDuringADrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.runRecommitLoop()
		w.assign(0)
		w.fetch(testPartition(0), 0, 1)
		messages := w.started()
		require.NoError(t, w.Drain(context.Background()))
		w.log.respond(failCommits)
		require.Error(t, ack(messages[0]))
		w.log.respond(nil)
		synctest.Sleep(recommitInterval)
		stored, _ := w.storedPosition(testPartition(0))
		require.EqualValues(t, 1, stored)
		require.NoError(t, ack(messages[1]))
		require.NoError(t, w.stopLikeTheCore())
	})
}

func TestStopReportsWorkLostDuringTheDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0, 1)
		messages := w.started()
		require.NoError(t, w.Drain(context.Background()))
		w.log.respond(failCommits)
		require.Error(t, ack(messages[0]))
		w.lose(0)
		w.assign() // the client joined again, and got nothing
		w.log.respond(nil)
		require.ErrorIs(t, ack(messages[1]), ErrRevoked)
		require.ErrorIs(t, w.stopLikeTheCore(), ErrRevoked)
	})
}

func TestStopIgnoresACommitThatFailedInAnEarlierRebalance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0)
		w.log.respond(failCommits)
		require.Error(t, ack(w.started()[0]))
		w.revoke(0)
		w.log.respond(nil)
		w.assign(0)
		w.fetch(testPartition(0), 0)
		require.NoError(t, ack(w.started()[0]))
		require.NoError(t, w.stopLikeTheCore())
	})
}

// The leave ends the group session, so a revoke in progress must store its positions first.
func TestLeaveWaitsForTheRevoke(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0, 1)
		w.fetch(testPartition(0), 10)
		w.fetch(testPartition(1), 20)
		messages := w.started()
		if messages[0].Ref.Partition != 0 {
			messages[0], messages[1] = messages[1], messages[0]
		}
		w.log.respond(func(_ context.Context, _ int, points commitPoints) commitErrors {
			require.False(t, w.leaveRequested.Load(), "left before the position was stored")
			if len(w.log.rounds) == 1 {
				return failAll(points, kerr.NotCoordinator)
			}
			return nil
		})
		require.NoError(t, w.Drain(context.Background()))
		revoked := inBackground(func() error { w.revoke(0); return nil })
		requireBlocked(t, revoked)
		_ = ack(messages[0]) // fails, or is covered by the final commit, whichever sends first
		<-revoked
		require.Equal(t, []int64{11, 11}, w.log.offsets(testPartition(0)))
		require.False(t, w.leaveRequested.Load(), "partition 1 is still at work")
		w.log.respond(nil)
		require.NoError(t, ack(messages[1]))
		<-w.leaveDone
		require.NoError(t, w.stopLikeTheCore())
	})
}

func TestLeaveWaitsForTheRevokeOfAnUnreadDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0, 1)
		messages := w.received()
		require.NoError(t, messages[0].Settle.(driver.Starter).Start())
		require.NoError(t, w.Drain(context.Background()))
		w.log.respond(failCommits)
		require.Error(t, ack(messages[0]))
		stored := false
		w.log.respond(func(context.Context, int, commitPoints) commitErrors {
			require.False(t, w.leaveRequested.Load())
			stored = true
			return nil
		})
		w.revoke(0)
		<-w.leaveDone
		require.True(t, stored)
		require.ErrorIs(t, messages[1].Settle.(driver.Starter).Start(), ErrRevoked)
		require.NoError(t, w.stopLikeTheCore())
	})
}

// Nothing is outstanding here, so only the running callback can hold the leave back.
func TestLeaveWaitsForARunningRevokeCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0)
		w.log.respond(failCommits)
		require.Error(t, ack(w.started()[0]))
		release := make(chan struct{})
		w.log.respond(func(context.Context, int, commitPoints) commitErrors { <-release; return nil })
		revoked := inBackground(func() error { w.revoke(0); return nil })
		requireBlocked(t, revoked)
		drained := inBackground(func() error { return w.Drain(context.Background()) })
		synctest.Wait()
		require.False(t, w.leaveRequested.Load(), "left while the final commit was on its way")
		close(release)
		<-revoked
		require.NoError(t, <-drained)
		<-w.leaveDone
		require.NoError(t, w.stopLikeTheCore())
	})
}

func TestRetryLoopStopsWhenTheLeaveStarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.runRecommitLoop()
		w.assign(0)
		w.fetch(testPartition(0), 0)
		w.log.respond(failCommits)
		require.Error(t, ack(w.started()[0]))
		release := make(chan struct{})
		w.leaveFn = func(context.Context) error { <-release; return nil }
		drained := inBackground(func() error { return w.Drain(context.Background()) })
		synctest.Wait()
		require.True(t, w.leaveRequested.Load())
		before := w.log.requests()
		synctest.Sleep(10 * recommitInterval)
		require.Equal(t, before, w.log.requests(), "the leave stores the last positions itself")
		close(release)
		require.NoError(t, <-drained)
	})
}
