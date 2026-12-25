package kafka

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

func failCommits(_ context.Context, _ int, points commitPoints) commitErrors {
	return failAll(points, kerr.NotCoordinator)
}

func TestRevokeWaitsForStartedDeliveries(t *testing.T) {
	timed(t, "until they settle", func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0, 1)
		messages := w.started()
		revoked := inBackground(func() error { w.revoke(0); return nil })
		requireBlocked(t, revoked)
		require.NoError(t, ack(messages[0]), "settlements count until the revoke is over")
		requireBlocked(t, revoked)
		require.NoError(t, ack(messages[1]))
		within(t, 0, func() { require.NoError(t, <-revoked) })
		require.Equal(t, int64(2), slices.Max(w.log.offsets(testPartition(0))))
		require.Empty(t, w.owned)
	})
	timed(t, "but no longer than the bound", func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0, 1)
		messages := w.started()
		require.NoError(t, ack(messages[0]))
		start := time.Now()
		w.revoke(0)
		require.Equal(t, w.settleBound(), time.Since(start))
		require.ErrorIs(t, ack(messages[1]), ErrRevoked)
		require.Equal(t, int64(1), slices.Max(w.log.offsets(testPartition(0))), "the next owner starts at the unfinished record")
	})
	timed(t, "not for one that nobody started", func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0)
		within(t, 0, func() { w.revoke(0) })
		unread := w.received()[0]
		err := unread.Settle.(driver.Starter).Start()
		require.ErrorIs(t, err, ErrRevoked)
		require.ErrorIs(t, err, driver.ErrDeliveryLost)
		w.charged(0)
		require.Error(t, unread.Settle.(driver.Starter).Start(), "a failed start stays failed")
		w.charged(0)
		require.NoError(t, w.Stop(context.Background()))
	})
	timed(t, "and lets none start meanwhile", func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0, 1)
		messages := w.received()
		require.NoError(t, messages[0].Settle.(driver.Starter).Start())
		revoked := inBackground(func() error { w.revoke(0); return nil })
		requireBlocked(t, revoked)
		require.ErrorIs(t, messages[1].Settle.(driver.Starter).Start(), ErrRevoked)
		require.NoError(t, ack(messages[0]))
		<-revoked
	})
	timed(t, "until a lost callback takes the partition away", func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0)
		message := w.started()[0]
		revoked := inBackground(func() error { w.revoke(0); return nil })
		requireBlocked(t, revoked)
		w.lose(0)
		within(t, 0, func() { require.NoError(t, <-revoked) })
		require.Zero(t, w.log.requests())
		require.ErrorIs(t, ack(message), ErrRevoked)
	})
}

// The consumer lives on after a revoke, so a delivery that can no longer start must give its slot back.
func TestUnstartedDeliveryOfARevokedPartitionFreesItsSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
		w.assign(0, 1)
		w.fetch(testPartition(0), 0)
		w.fetch(testPartition(1), 0)
		within(t, 0, func() { w.revoke(0) })
		require.ErrorIs(t, w.received()[0].Settle.(driver.Starter).Start(), driver.ErrDeliveryLost)
		kept := w.started()
		require.Len(t, kept, 1)
		require.EqualValues(t, 1, kept[0].Ref.Partition)
		require.NoError(t, ack(kept[0]))
		require.NoError(t, w.Stop(context.Background()))
	})
}

func TestLostPartitionIsGivenUpAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.log.respond(failCommits)
		w.assign(0)
		w.fetch(testPartition(0), 0, 1)
		messages := w.started()
		require.ErrorIs(t, ack(messages[0]), kerr.NotCoordinator)
		sent := w.log.requests()
		within(t, 0, func() { w.lose(0) })
		require.Equal(t, sent, w.log.requests(), "the partition belongs to somebody else")
		require.ErrorIs(t, ack(messages[0]), ErrRevoked)
		require.ErrorIs(t, ack(messages[1]), ErrRevoked)
	})
}

func TestFinalCommit(t *testing.T) {
	timed(t, "retries until it succeeds", func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0, 1)
		messages := w.started()
		w.log.respond(func(_ context.Context, request int, points commitPoints) commitErrors {
			if request <= 3 {
				return failAll(points, kerr.RebalanceInProgress)
			}
			return nil
		})
		require.ErrorIs(t, ack(messages[0]), kerr.RebalanceInProgress)
		require.NoError(t, requeue(messages[1]))
		w.received()
		within(t, 2*finalCommitRetry, func() { w.revoke(0) })
		require.Equal(t, []int64{1, 1, 1, 1}, w.log.offsets(testPartition(0)))
		require.NoError(t, ack(messages[0]), "the final commit covered it")
	})
	timed(t, "sends one request for all partitions and ends at its bound", func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0, 1, 2, 3)
		w.fetch(testPartition(0), 41)
		w.fetch(testPartition(1), 10, 11, 12)
		w.fetch(testPartition(2), 7)
		w.log.respond(failCommits)
		held := w.started()
		for _, message := range held {
			if message.Ref.Partition != 0 {
				require.Error(t, ack(message))
			}
		}
		w.reported()
		before := w.log.requests()
		// A request that ignores its context must not hold the group's rebalance open.
		hung := make(chan struct{})
		defer close(hung)
		w.log.respond(func(context.Context, int, commitPoints) commitErrors { <-hung; return nil })
		start := time.Now()
		w.revoke(0, 1, 2, 3)
		require.Equal(t, w.settleBound()+w.commitBound(), time.Since(start))
		require.Equal(t, before+1, w.log.requests())
		require.Equal(t, commitPoints{
			testPartition(0): {41, 7}, testPartition(1): {13, 7}, testPartition(2): {8, 7},
		}, w.log.rounds[before], "partition 3 was never fetched")
	})
	timed(t, "cancels a round that hangs", func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0, 1)
		w.fetch(testPartition(0), 0)
		w.fetch(testPartition(1), 0)
		w.log.holdFirst(nil)
		messages := w.started()
		first := inBackground(func() error { return ack(messages[0]) })
		synctest.Wait()
		second := inBackground(func() error { return ack(messages[1]) })
		synctest.Wait()
		within(t, 0, func() { w.revoke(messages[0].Ref.Partition) })
		require.NoError(t, <-first)
		require.NoError(t, <-second, "a waiter on another partition does not see the cancellation")
		require.Empty(t, w.reported())
	})
	timed(t, "goes ahead of every waiting ack", func(t *testing.T) {
		const partitions = 8
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: partitions})
		all := make([]int32, partitions)
		for i := range all {
			all[i] = int32(i)
		}
		w.assign(all...)
		for _, partition := range all {
			w.fetch(testPartition(partition), 0)
		}
		// Only the final commit carries the revoked partition alone. Everything else hangs.
		w.log.respond(func(ctx context.Context, request int, points commitPoints) commitErrors {
			if _, revoked := points[testPartition(0)]; revoked && len(points) == 1 {
				return nil
			}
			return hangCommits(ctx, request, points)
		})
		ackCtx, stopAcks := context.WithCancel(context.Background())
		var acks []<-chan error
		for _, message := range w.started() {
			acks = append(acks, inBackground(func() error { return message.Settle.Ack(ackCtx) }))
		}
		synctest.Wait()
		within(t, 0, func() { w.revoke(0) })
		stopAcks()
		for _, result := range acks {
			<-result
		}
		require.Contains(t, w.log.rounds, commitPoints{testPartition(0): {1, 7}})
	})
	timed(t, "covers a waiter of the cancelled round", func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0, 1)
		w.fetch(testPartition(0), 0)
		w.fetch(testPartition(1), 0)
		w.log.holdFirst(nil)
		messages := w.started()
		first := inBackground(func() error { return ack(messages[0]) })
		synctest.Wait()
		// The other partition is revoked, so this waiter needs another round.
		require.NoError(t, requeue(messages[1]))
		w.received()
		w.revoke(messages[1].Ref.Partition)
		require.NoError(t, <-first)
	})
}

// The core repeats a failed Ack. After a revoke the answer must come at once: a worker that waited
// here would hang, because its context has no deadline.
func TestRepeatedAckAfterARevokeReturnsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10})
		w.assign(0)
		w.fetch(testPartition(0), 0)
		message := w.started()[0]
		w.log.respond(failCommits)
		require.ErrorIs(t, ack(message), kerr.NotCoordinator)
		w.revoke(0)
		within(t, 0, func() { require.ErrorIs(t, ack(message), ErrRevoked) })
		require.ErrorIs(t, ack(message), driver.ErrAlreadySettled)
	})
}

func TestAdmissionWhileCommitsFail(t *testing.T) {
	for name, tc := range map[string]struct {
		ordering driver.Ordering
		handled  int
	}{
		"no order":        {driver.OrderingNone, 20},
		"key order":       {driver.OrderingKey, 20},
		"partition order": {driver.OrderingPartition, 1},
	} {
		timed(t, name, func(t *testing.T) {
			w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 5, Ordering: tc.ordering})
			w.rules.span = 20
			w.runRecommitLoop()
			w.assign(0)
			w.log.respond(failCommits)
			w.fetch(testPartition(0), offsetRange(0, 50)...)
			handled := 0
			for messages := w.started(); len(messages) > 0; messages = w.started() {
				for _, message := range messages {
					require.Error(t, ack(message))
					handled++
				}
			}
			require.Equal(t, tc.handled, handled, "a crash must not repeat more than this")
			w.charged(0)
			w.log.respond(nil)
			time.Sleep(recommitInterval)
			synctest.Wait()
			require.NotEmpty(t, w.started())
		})
	}
}

// Record 12 comes behind a transaction marker at 11, and while the commit of 11 is on its way.
func TestRecordBehindAMarkerIsHandedOutWithTheCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 10, Ordering: driver.OrderingPartition})
		w.assign(0)
		w.fetch(testPartition(0), 10)
		release := w.log.holdFirst(nil)
		message := w.started()[0]
		acked := inBackground(func() error { return ack(message) })
		requireBlocked(t, acked)
		w.fetch(testPartition(0), 12)
		require.Empty(t, w.received())
		release()
		require.NoError(t, <-acked)
		require.Equal(t, []int64{12}, refOffsets(w.received()))
	})
}

func TestTruncatedLogReplacesTheConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 100})
		w.runRecommitLoop()
		w.assign(0)
		w.fetch(testPartition(0), offsetRange(0, 100)...)
		for i, message := range w.started() {
			if i < 50 || i >= 80 {
				require.NoError(t, ack(message))
			}
		}
		w.reported()
		for range cap(w.errors) {
			require.True(t, w.sendError(classify("consumer", driver.KindTransient, errors.New("filler"))))
		}
		w.fetch(testPartition(0), 80, 81)
		require.Empty(t, w.owned)
		require.Empty(t, w.received())
		require.Len(t, w.reported(), cap(w.errors), "the buffer was full")
		time.Sleep(3 * recommitInterval)
		reported := w.reported()
		require.Len(t, reported, 1, "it is offered until the buffer takes it, and then no more")
		requireKind(t, driver.KindTransient, reported[0])
		require.ErrorContains(t, reported[0], "went back from 99 to 80")
		require.EqualValues(t, 50, slices.Max(w.log.offsets(testPartition(0))))
		for _, round := range w.log.rounds {
			require.EqualValues(t, 7, round[testPartition(0)].epoch)
		}
	})
}

// A consumer that starts below a truncation point gets this error too, so it must not make the core
// replace the consumer: the next one would get it again.
func TestDataLossIsOnlyANotification(t *testing.T) {
	w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
	require.True(t, w.handleFetches(kafkaTestFetchError(testTopic, 0, &kgo.ErrDataLoss{Topic: testTopic, ConsumedTo: 9, ResetTo: 5})))
	reported := w.reported()
	require.Len(t, reported, 1)
	requireKind(t, driver.KindNotification, reported[0])
}

func TestAssignmentWarnings(t *testing.T) {
	warned := func(w *testWindow, partitions ...int32) []partitionWarning {
		w.assign(partitions...)
		w.mu.Lock()
		defer w.mu.Unlock()
		clear(w.warned)
		return w.assignmentWarningsLocked(map[string][]int32{w.destinations[0]: partitions})
	}
	partitionOrder := driver.ConsumerConfig{Prefetch: 4, Ordering: driver.OrderingPartition}
	require.Equal(t, []partitionWarning{{testTopic, 1, 4}}, warned(newTestWindow(t, partitionOrder), 0))
	for _, ordering := range []driver.Ordering{driver.OrderingNone, driver.OrderingKey} {
		require.Empty(t, warned(newTestWindow(t, driver.ConsumerConfig{Prefetch: 4, Ordering: ordering}), 0), "one partition can fill every slot")
	}
	delayed := partitionOrder
	delayed.Delays = map[string]time.Duration{testTopic: time.Second}
	require.Empty(t, warned(newTestWindow(t, delayed), 0), "the slots of a retry destination wait out a delay")

	// A cooperative rebalance can hand out partitions in two rounds, so the first round can look
	// short of a budget that the second one fills. The warning may be early then, but it must not
	// repeat.
	w := newTestWindow(t, partitionOrder)
	w.assign(0)
	require.True(t, w.warned[testTopic])
	w.assign(1, 2)
	w.mu.Lock()
	defer w.mu.Unlock()
	require.Equal(t, 3, w.ownedPartitionsLocked(testTopic))
	require.Empty(t, w.assignmentWarningsLocked(map[string][]int32{testTopic: {1, 2}}))
}

func TestAssignmentReplacesAnOpenOwnership(t *testing.T) {
	w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
	w.assign(0)
	w.fetch(testPartition(0), 0)
	message := w.started()[0]
	w.assign(0)
	require.Equal(t, []*ownership{w.owned[testPartition(0)]}, w.order)
	require.ErrorIs(t, ack(message), ErrRevoked)
}

func TestRebalanceNotificationsStopWithTheConsumer(t *testing.T) {
	w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
	next := func() error {
		select {
		case err := <-w.errors:
			return err
		default:
			return nil
		}
	}
	for want, event := range map[string]func(...int32){"assigned": w.assign, "revoked": w.revoke, "lost": w.lose} {
		event(0)
		err := next()
		requireKind(t, driver.KindNotification, err)
		require.ErrorContains(t, err, want)
	}
	w.stopped = true
	w.assign(0)
	w.revoke(0)
	w.lose(0)
	require.NoError(t, next())
}
