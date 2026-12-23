package clock_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/internal/clock"
)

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
