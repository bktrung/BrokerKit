package clock_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/internal/clock"
)

func TestFake_AdvanceFiresTimersInOrder(t *testing.T) {
	t.Parallel()

	fc := clock.NewFake(time.Unix(0, 0))

	// Register out of due-time order to verify firing uses due time.
	t3 := fc.Timer(3 * time.Second)
	t1 := fc.Timer(1 * time.Second)
	t2 := fc.Timer(2 * time.Second)

	fc.Advance(1 * time.Second)
	requireFired(t, t1.C)
	requireNotFired(t, t2.C)
	requireNotFired(t, t3.C)

	fc.Advance(1 * time.Second)
	requireFired(t, t2.C)
	requireNotFired(t, t3.C)

	fc.Advance(1 * time.Second)
	requireFired(t, t3.C)
}

func TestFake_SleepIsDeterministicUnderParallel(t *testing.T) {
	t.Parallel()

	fc := clock.NewFake(time.Unix(0, 0))

	const n = 50
	results := make(chan error, n)
	for range n {
		go func() {
			results <- fc.Sleep(context.Background(), time.Second)
		}()
	}

	// Synchronize registration before advancing the clock.
	fc.BlockUntil(n)
	fc.Advance(time.Second)

	for range n {
		require.NoError(t, <-results)
	}
}

func TestFake_SleepWithRegistrationReportsWaiter(t *testing.T) {
	t.Parallel()

	fc := clock.NewFake(time.Unix(0, 0))
	registered := make(chan struct{}, 1)
	result := make(chan error, 1)
	go func() {
		result <- fc.SleepWithRegistration(context.Background(), time.Second, func() {
			registered <- struct{}{}
		})
	}()

	<-registered
	require.Equal(t, 1, fc.NumWaiters())
	fc.Advance(time.Second)
	require.NoError(t, <-result)
}

func TestFake_NowAndSinceTrackAdvance(t *testing.T) {
	t.Parallel()

	start := time.Unix(0, 0)
	fc := clock.NewFake(start)
	require.Equal(t, start, fc.Now())

	fc.Advance(90 * time.Second)
	require.Equal(t, start.Add(90*time.Second), fc.Now())
	require.Equal(t, 90*time.Second, fc.Since(start))
}

func TestFake_TimerStopPreventsFiring(t *testing.T) {
	t.Parallel()

	fc := clock.NewFake(time.Unix(0, 0))
	tm := fc.Timer(time.Second)

	require.True(t, tm.Stop(), "Stop before firing must report true")
	require.False(t, tm.Stop(), "a second Stop on an already-removed Timer must report false")
	require.Zero(t, fc.NumWaiters())

	fc.Advance(2 * time.Second)
	requireNotFired(t, tm.C)
}

func TestFake_TickerStopStopsFiring(t *testing.T) {
	t.Parallel()

	fc := clock.NewFake(time.Unix(0, 0))
	tk := fc.Ticker(time.Second)

	fc.Advance(time.Second)
	requireFired(t, tk.C)

	tk.Stop()
	require.Zero(t, fc.NumWaiters())
	fc.Advance(2 * time.Second)
	requireNotFired(t, tk.C)
}

func TestFake_TickerCatchesUpButDropsExtraTicks(t *testing.T) {
	t.Parallel()

	fc := clock.NewFake(time.Unix(0, 0))
	tk := fc.Ticker(time.Second)

	// A long advance catches up the ticker, but the buffered channel keeps one tick.
	fc.Advance(3 * time.Second)
	requireFired(t, tk.C)
	requireNotFired(t, tk.C)

	// Catch-up should leave the next due time one interval ahead.
	fc.Advance(time.Second)
	requireFired(t, tk.C)
}

func TestFake_SleepReturnsCtxErrorOnCancel(t *testing.T) {
	t.Parallel()

	fc := clock.NewFake(time.Unix(0, 0))
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() { errCh <- fc.Sleep(ctx, time.Hour) }()

	fc.BlockUntil(1)
	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)

	// Cancellation must remove the waiter.
	require.Zero(t, fc.NumWaiters())
}

// The bubble gives time.Now an exact value, so each wait can be checked to the
// nanosecond without waiting for it.
func TestRealFollowsTheTimePackage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := clock.NewReal()
		start := time.Now()
		require.Equal(t, start, r.Now())

		require.NoError(t, r.Sleep(t.Context(), time.Second))
		require.Equal(t, time.Second, r.Since(start))

		tm := r.Timer(time.Second)
		<-tm.C
		require.Equal(t, 2*time.Second, r.Since(start))
		require.False(t, tm.Stop(), "a fired timer cannot be stopped")
		require.True(t, r.Timer(time.Second).Stop())

		tk := r.Ticker(time.Second)
		<-tk.C
		<-tk.C
		require.Equal(t, 4*time.Second, r.Since(start))
		tk.Stop()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, r.Sleep(ctx, time.Hour), context.Canceled)
		require.Equal(t, 4*time.Second, r.Since(start))
	})
}

func TestTickerPanicsOnNonPositiveInterval(t *testing.T) {
	t.Parallel()

	for _, c := range []clock.Clock{clock.NewReal(), clock.NewFake(time.Unix(0, 0))} {
		require.Panics(t, func() { c.Ticker(0) })
		require.Panics(t, func() { c.Ticker(-time.Second) })
	}
}

func requireFired(t *testing.T, c <-chan time.Time) {
	t.Helper()
	select {
	case <-c:
	default:
		t.Fatal("expected the timer to have fired")
	}
}

func requireNotFired(t *testing.T, c <-chan time.Time) {
	t.Helper()
	select {
	case <-c:
		t.Fatal("expected the timer not to have fired yet")
	default:
	}
}

func TestFakeAndReal_NonPositiveOneShotsFireImmediately(t *testing.T) {
	t.Parallel()

	start := time.Unix(100, 0)
	for _, tc := range []struct {
		name     string
		duration time.Duration
	}{
		{name: "zero", duration: 0},
		{name: "negative", duration: -time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			fake := clock.NewFake(start)
			ft := fake.Timer(tc.duration)
			require.Zero(t, fake.NumWaiters())
			select {
			case got := <-ft.C:
				require.Equal(t, start, got)
			default:
				t.Fatalf("Fake.Timer(%s) did not fire immediately", tc.duration)
			}
			require.False(t, ft.Stop(), "Stop on an already-fired Fake timer must report false")

			realClock := clock.NewReal()
			rt := realClock.Timer(tc.duration)
			select {
			case <-rt.C:
			case <-time.After(time.Second):
				t.Fatalf("Real.Timer(%s) did not fire", tc.duration)
			}
			require.False(t, rt.Stop(), "Stop on an already-fired Real timer must report false")

			registered := false
			require.NoError(t, fake.SleepWithRegistration(context.Background(), tc.duration, func() {
				registered = true
			}))
			require.True(t, registered)
			require.Zero(t, fake.NumWaiters())

			require.NoError(t, realClock.Sleep(context.Background(), tc.duration))
		})
	}
}
