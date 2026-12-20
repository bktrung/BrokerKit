package inmem

import (
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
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

	if group, holder, count := dest.takingGroup(msg, now); group != "group-a" || holder != nil || count != 1 {
		t.Fatalf("takingGroup() = (%q, %v, %d), want (\"group-a\", nil, 1)", group, holder, count)
	}
	if chosen, blocked, _, chosenGroup, _ := dest.pickConsumerForDispatch(msg, now, nil); chosen != groupASecond || chosenGroup != "group-a" || blocked {
		t.Fatalf("pickConsumerForDispatch() = (%p, %q, blocked=%t), want (%p, \"group-a\", blocked=false)",
			chosen, chosenGroup, blocked, groupASecond)
	}
}

func TestPickConsumerForDispatchDoesNotMarkBlockedWhenGroupHasReadyConsumer(t *testing.T) {
	now := time.Date(2026, 8, 5, 12, 0, 0, 0, time.UTC)
	full, ready := mkTestConsumer("group-a", 1), mkTestConsumer("group-a", 1)
	full.messages <- driver.InboundMessage{}
	dest := &destination{
		spec:     driver.DestinationSpec{Name: "orders"},
		order:    []*consumer{full, ready},
		affinity: make(map[affinityKey]*consumer),
		next:     make(map[string]int),
	}
	msg := &queuedMessage{message: driver.OutboundMessage{Destination: "orders"}, sequence: 1}
	if chosen, blocked, _, chosenGroup, _ := dest.pickConsumerForDispatch(msg, now, nil); chosen != ready || chosenGroup != "group-a" || blocked {
		t.Fatalf("pickConsumerForDispatch() = (%p, %q, blocked=%t), want (%p, \"group-a\", blocked=false)",
			chosen, chosenGroup, blocked, ready)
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
