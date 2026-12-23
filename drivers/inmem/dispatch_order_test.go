package inmem

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func mkTestConsumer(group string, buf int) *consumer {
	return &consumer{
		cfg:          driver.ConsumerConfig{Group: group, Prefetch: 4},
		messages:     make(chan driver.InboundMessage, buf),
		paused:       make(map[string]bool),
		unsettled:    make(map[string]int),
		unsettledKey: make(map[deliveryKey]int),
		startAfter:   map[string]uint64{"orders": 0},
		inflight:     make(map[*settler]struct{}),
	}
}

func TestDispatchSinglePassPreservesGroupAttachOrderWithLaterEligibleConsumer(t *testing.T) {
	now := time.Date(2026, 8, 5, 12, 0, 0, 0, time.UTC)
	groupAFirst := mkTestConsumer("group-a", 4)
	groupAFirst.paused["orders"] = true
	groupBHolder := mkTestConsumer("group-b", 4)
	groupASecond := mkTestConsumer("group-a", 4)

	dest := &destination{
		spec:     driver.DestinationSpec{Name: "orders"},
		order:    []*consumer{groupAFirst, groupBHolder, groupASecond},
		affinity: map[affinityKey]*consumer{{group: "group-b", key: "k1"}: groupBHolder},
		next:     make(map[string]int),
	}
	msg := &queuedMessage{message: driver.OutboundMessage{Destination: "orders", Key: []byte("k1")}, key: "k1", sequence: 1}

	if chosen := dest.selectConsumer(msg, now); chosen != groupASecond {
		t.Fatalf("selectConsumer() = %p, want %p", chosen, groupASecond)
	}
}

func TestRetireLockedUsesCachedMessageKey(t *testing.T) {
	cs := &consumer{
		cfg:          driver.ConsumerConfig{Group: "g"},
		unsettled:    map[string]int{"orders": 1},
		unsettledKey: map[deliveryKey]int{{destination: "orders", key: "cached"}: 1},
		inflight:     make(map[*settler]struct{}),
	}
	dest := &destination{
		spec:     driver.DestinationSpec{Name: "orders"},
		affinity: map[affinityKey]*consumer{{group: "g", key: "cached"}: cs},
	}
	s := &settler{
		conn:     &conn{destinations: map[string]*destination{"orders": dest}},
		consumer: cs,
		message:  &queuedMessage{message: driver.OutboundMessage{Destination: "orders", Key: []byte("other")}, key: "cached"},
	}
	cs.inflight[s] = struct{}{}
	s.retireLocked()
	if _, ok := cs.unsettledKey[deliveryKey{destination: "orders", key: "cached"}]; ok {
		t.Fatal("expected cached key entry to be removed from unsettledKey")
	}
	if _, ok := dest.affinity[affinityKey{group: "g", key: "cached"}]; ok {
		t.Fatal("expected cached key affinity to be removed")
	}
}

func TestShortenedDelayIsNotHeldBehindOlderMessages(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	ctx, impl, p := openConn(t, fake, driver.DestinationSpec{Name: "orders", Delay: time.Hour})
	cs := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Destinations: []string{"orders"}, Prefetch: 2})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("slow")})
	_, err := impl.Admin().EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: "orders", Delay: time.Second}}})
	require.NoError(t, err)
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("fast")})
	fake.Advance(time.Second)
	got := receiveNow(t, impl, cs)
	require.Equal(t, "fast", string(got.Body))
	require.NoError(t, got.Settle.Ack(ctx))
	require.NoError(t, cs.Release(ctx))
}

func TestReplayedMessageIsNotHeldBehindDelayedMessages(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	ctx, impl, p := openConn(t, fake, driver.DestinationSpec{Name: "orders", Delay: time.Second})
	g1 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g1", Destinations: []string{"orders"}, Prefetch: 2, StartAt: driver.StartEarliest})
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("old")})
	fake.Advance(time.Second)
	require.NoError(t, receiveNow(t, impl, g1).Settle.Ack(ctx))
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: "orders", Body: []byte("new")})
	g2 := mustConsumer(t, ctx, impl, driver.ConsumerConfig{Group: "g2", Destinations: []string{"orders"}, Prefetch: 2, StartAt: driver.StartEarliest})
	got := receiveNow(t, impl, g2)
	require.Equal(t, "old", string(got.Body))
	require.NoError(t, got.Settle.Ack(ctx))
	require.NoError(t, g1.Release(ctx))
	require.NoError(t, g2.Release(ctx))
}
