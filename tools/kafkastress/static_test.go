package kafkastress

import (
	"context"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

// TestReplacedMemberKeepsItsPartitions stops an instance after a new one has joined with the same
// instance ID, as an overlapping deploy does. The leave of the old one must not remove the new one.
func TestReplacedMemberKeepsItsPartitions(t *testing.T) {
	t.Parallel()
	for name, wait := range map[string]bool{"before it knows": false, "after its fatal error": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			const partitions = 4
			b := newBroker(t, newLedger(scopeRecord, drainBound), partitions, false, "orders")
			cfg := memberConfig{static: true, workers: 4, prefetch: 4}
			open := func() (driver.Conn, driver.Consumer) {
				conn := connect(t, b, "same", cfg)
				consumer, err := conn.Consumer(ctx, driver.ConsumerConfig{Group: group, Destinations: b.topics, Prefetch: 4})
				if err != nil {
					t.Fatal(err)
				}
				return conn, consumer
			}
			holder := func() string {
				info := b.GroupInfo(group)
				if info == nil || len(info.Members) != 1 || len(info.Members[0].Assignment["orders"]) != partitions {
					return ""
				}
				return info.Members[0].MemberID
			}
			await := func(what string, holds func() bool) {
				t.Helper()
				for !holds() {
					select {
					case <-ctx.Done():
						t.Fatalf("no %s", what)
					case <-time.After(10 * time.Millisecond):
					}
				}
			}
			oldConn, oldConsumer := open()
			await("first assignment", func() bool { return holder() != "" })
			first := holder()
			newConn, newConsumer := open()
			await("second assignment", func() bool { return holder() != "" && holder() != first })
			second := holder()

			for wait {
				select {
				case err := <-oldConsumer.Errors():
					kind, _ := driver.Classify(err)
					wait = kind != driver.KindFatal
				case <-ctx.Done():
					t.Fatal("the replaced member reported no fatal error")
				}
			}
			if err := oldConsumer.Stop(ctx); err != nil {
				t.Errorf("stop of the replaced member: %v", err)
			}
			_ = oldConn.Close(ctx)

			// The new member notices a removal at its next heartbeat, 3 seconds apart at most.
			for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
				if now := holder(); now != second {
					t.Fatalf("the new member %q lost its partitions, held by %q", second, now)
				}
			}
			for drained := false; !drained; {
				select {
				case err := <-newConsumer.Errors():
					if kind, _ := driver.Classify(err); kind != driver.KindNotification {
						t.Errorf("the new member reported %v", err)
					}
				default:
					drained = true
				}
			}
			if err := newConsumer.Stop(ctx); err != nil {
				t.Errorf("stop of the new member: %v", err)
			}
			await("empty group", func() bool { info := b.GroupInfo(group); return info == nil || len(info.Members) == 0 })
			_ = newConn.Close(ctx)
		})
	}
}
