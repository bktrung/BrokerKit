//go:build integration

package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

const windowHotKey = "hot"

// windowLedger is the test's own account of what was published and what was finished.
type windowLedger struct {
	mu        sync.Mutex
	published map[int32]map[int64]bool // offset to whether a handler finished it
	total     int
	finished  int
	running   map[string]map[string]int // handlers per unit of order and member
	released  map[string]bool           // members whose handlers may outlive their partitions
	overlaps  []string
	handled   map[string]int // finished handler calls per member
}

func (l *windowLedger) publish(partition int32, offset int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.published[partition] == nil {
		l.published[partition] = make(map[int64]bool)
	}
	if _, known := l.published[partition][offset]; !known { // a handler can be faster than the producer's callback
		l.published[partition][offset] = false
	}
	l.total++
}

func (l *windowLedger) begin(member, unit string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if unit == "" || l.released[member] {
		return
	}
	others := 0
	for name, count := range l.running[unit] {
		if !l.released[name] {
			others += count
		}
	}
	if others > 0 {
		l.overlaps = append(l.overlaps, unit)
	}
	if l.running[unit] == nil {
		l.running[unit] = make(map[string]int)
	}
	l.running[unit][member]++
}

// release says that member gives its partitions back without waiting for its handlers. The next owner
// may then run beside them.
func (l *windowLedger) release(member string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.released[member] = true
}

func (l *windowLedger) end(member, unit string, ref driver.BrokerRef) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.running[unit][member] > 0 {
		l.running[unit][member]--
	}
	l.handled[member]++
	if l.published[ref.Partition] == nil {
		l.published[ref.Partition] = make(map[int64]bool)
	}
	if !l.published[ref.Partition][ref.Offset] {
		l.published[ref.Partition][ref.Offset] = true
		l.finished++
	}
}

func (l *windowLedger) counts(member string) (total, finished, handled int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.total, l.finished, l.handled[member]
}

// checkCommits fails when a stored position lies above a record nobody finished. A crash would then
// lose that record. Read the positions before the ledger: a handler finishes before its commit.
func (l *windowLedger) checkCommits(t *testing.T, ctx context.Context, admin *kadm.Client, group, topic string) map[int32]int64 {
	t.Helper()
	offsets, err := admin.FetchOffsets(ctx, group)
	if err != nil {
		t.Fatalf("FetchOffsets: %v", err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	committed := make(map[int32]int64)
	offsets.Each(func(o kadm.OffsetResponse) {
		if o.Topic != topic || o.Err != nil {
			return
		}
		committed[o.Partition] = o.At
		for offset, finished := range l.published[o.Partition] {
			if offset < o.At && !finished {
				t.Errorf("partition %d: stored position %d is above the unfinished offset %d", o.Partition, o.At, offset)
			}
		}
	})
	return committed
}

// windowMember is one instance: a connection, a consumer and its workers.
type windowMember struct {
	name     string
	conn     *conn
	consumer driver.Consumer
	workers  sync.WaitGroup
}

func joinWindow(t *testing.T, ctx context.Context, l *windowLedger, name string, cfg driver.ConsumerConfig) *windowMember {
	t.Helper()
	opened, err := (Driver{}).Open(ctx, driver.Config{
		Endpoints: []string{kafkaEndpoint}, ClientID: name, RebalanceDrainTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	m := &windowMember{name: name, conn: opened.(*conn)}
	t.Cleanup(func() { _ = m.conn.Close(context.WithoutCancel(ctx)) })
	m.consumer = openTestConsumer(t, ctx, m.conn, cfg)
	t.Cleanup(func() { // a no-op after a clean end; otherwise it lets the workers finish
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_ = m.consumer.Release(ctx)
		if !m.waitForWorkers(ctx) {
			t.Errorf("%s: the workers did not finish", name)
		}
	})
	for range 32 {
		m.workers.Go(func() {
			for message := range m.consumer.Messages() {
				if message.Settle.(driver.Starter).Start() != nil {
					continue // the partition moved
				}
				unit := ""
				switch cfg.Ordering {
				case driver.OrderingKey:
					unit = string(message.Key)
				case driver.OrderingPartition:
					unit = fmt.Sprint(message.Ref.Partition)
				}
				l.begin(name, unit)
				work := 10 * time.Millisecond
				if cfg.Ordering != driver.OrderingPartition && message.Ref.Offset%100 == 0 {
					work = 300 * time.Millisecond // later records finish first, so the stored position has to wait
				}
				time.Sleep(work)
				l.end(name, unit, message.Ref)
				if err := message.Settle.Ack(ctx); err != nil && ctx.Err() == nil && !errors.Is(err, driver.ErrDeliveryLost) {
					t.Errorf("%s: Ack(%s): %v", name, message.Ref.Raw, err)
				}
			}
		})
	}
	return m
}

func (m *windowMember) waitForWorkers(ctx context.Context) bool {
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.workers.Wait()
	}()
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}

// stop asks again while handlers still run, because Stop refuses until every delivery is settled.
func (m *windowMember) stop(ctx context.Context) error {
	for {
		err := m.consumer.Stop(ctx)
		if !errors.Is(err, driver.ErrResourcesOutstanding) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (m *windowMember) end(t *testing.T, ctx context.Context, end func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := end(ctx); err != nil {
		t.Fatalf("%s: end: %v", m.name, err)
	}
	if !m.waitForWorkers(ctx) {
		t.Fatalf("%s: the workers did not finish", m.name)
	}
	if err := m.conn.Close(ctx); err != nil {
		t.Fatalf("%s: close: %v", m.name, err)
	}
}

// TestWindowSurvivesRebalances has a third consumer come and go while records arrive. Nothing may be
// lost, and no stored position may pass a record that nobody finished.
func TestWindowSurvivesRebalances(t *testing.T) {
	const (
		partitions = 8
		records    = 20_000
		rounds     = 5
		batch      = 40
	)
	for name, ordering := range map[string]driver.Ordering{
		"unordered": driver.OrderingNone, "ordered by key": driver.OrderingKey, "ordered by partition": driver.OrderingPartition,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, base, admin, topic, group := setupConsumerTopic(t, "window", partitions)
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
			defer cancel()
			l := &windowLedger{published: map[int32]map[int64]bool{}, running: map[string]map[string]int{}, released: map[string]bool{}, handled: map[string]int{}}
			cfg := driver.ConsumerConfig{
				Group: group, Destinations: []string{topic}, Prefetch: 64,
				PerDestination: map[string]int{topic: 64}, Ordering: ordering,
			}

			joinsDone, published := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(published)
				joining := true
				for sent := 0; (joining || sent < records) && ctx.Err() == nil; sent += batch {
					for i := range batch {
						key := fmt.Sprintf("key-%d", (sent+i)%997)
						if i%20 == 0 {
							key = windowHotKey
						}
						base.client.Produce(ctx, &kgo.Record{Topic: topic, Key: []byte(key), Value: []byte("value")}, func(r *kgo.Record, err error) {
							if err != nil {
								if ctx.Err() != nil {
									return
								}
								t.Errorf("produce: %v", err)
								return
							}
							l.publish(r.Partition, r.Offset)
						})
					}
					select {
					case <-joinsDone:
						joining = false
					case <-time.After(batch * time.Second / 500):
					}
				}
				if err := base.client.Flush(ctx); err != nil && ctx.Err() == nil {
					t.Errorf("flush: %v", err)
				}
			}()
			defer func() {
				cancel()
				<-published
			}()

			permanent := []*windowMember{joinWindow(t, ctx, l, "first", cfg), joinWindow(t, ctx, l, "second", cfg)}
			await := func(what string, holds func() bool) {
				t.Helper()
				for !holds() {
					select {
					case <-ctx.Done():
						total, finished, _ := l.counts("")
						t.Fatalf("no %s: %d of %d records finished", what, finished, total)
					case <-time.After(20 * time.Millisecond):
					}
				}
			}
			for round := range rounds {
				guest := joinWindow(t, ctx, l, fmt.Sprintf("guest-%d", round), cfg)
				await("work for the third consumer", func() bool { _, _, handled := l.counts(guest.name); return handled >= 20 })
				if round%2 == 0 {
					guest.end(t, ctx, guest.stop)
				} else {
					l.release(guest.name)
					guest.end(t, ctx, guest.consumer.Release) // with deliveries unfinished
				}
				l.checkCommits(t, ctx, admin, group, topic)
			}
			close(joinsDone)
			<-published
			await("end of the corpus", func() bool { total, finished, _ := l.counts(""); return finished == total })
			for _, m := range permanent {
				m.end(t, ctx, m.stop)
			}

			committed := l.checkCommits(t, ctx, admin, group, topic)
			ends, err := admin.ListEndOffsets(ctx, topic)
			if err != nil {
				t.Fatal(err)
			}
			ends.Each(func(o kadm.ListedOffset) {
				if committed[o.Partition] != o.Offset {
					t.Errorf("partition %d: stored position %d, want the end %d", o.Partition, committed[o.Partition], o.Offset)
				}
			})
			if total, _, _ := l.counts(""); total < records {
				t.Errorf("published %d records, want at least %d", total, records)
			}
			if len(l.overlaps) > 0 {
				t.Errorf("%d handlers ran beside another one for the same unit of order, first %q", len(l.overlaps), l.overlaps[0])
			}

			late := openTestConsumer(t, ctx, base, cfg)
			for assigned := false; !assigned; {
				select {
				case err := <-late.Errors():
					assigned = strings.Contains(err.Error(), "kafka partitions assigned")
				case <-ctx.Done():
					t.Fatal("the last consumer got no partitions")
				}
			}
			expectNoKafkaMessage(t, late, 2*time.Second)
		})
	}
}
