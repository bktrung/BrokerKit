package kafka

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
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

// The commit gets a third of the drain bound. A bound of 2ns rounds that down to zero.
func TestRevokeWithoutRoomForACommitSendsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTestWindow(t, driver.ConsumerConfig{Prefetch: 1})
		w.rebalanceDrainTimeout = 2 * time.Nanosecond
		w.assign(0)
		w.fetch(testPartition(0), 0)
		w.revoke(0)
		reported := w.reported()
		require.Len(t, reported, 1)
		require.ErrorIs(t, reported[0], errCommitBound)
		requireKind(t, driver.KindNotification, reported[0])
	})
}
