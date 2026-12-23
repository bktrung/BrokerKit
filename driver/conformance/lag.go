package conformance

import (
	"testing"

	"github.com/bktrung/brokerkit/driver"
)

func runLag(group *groupContext) {
	group.Check("lag covers each subscribed destination and no others", func(t *testing.T) {
		first, second := group.dest("lag.coverage.first"), group.dest("lag.coverage.second")
		firstProducer, secondProducer := openProducer(t, group, first), openProducer(t, group, second)
		consumer := newConsumerFor(t, group, driver.ConsumerConfig{Destinations: []string{first, second}, Prefetch: 1, Effective: &group.effective})
		if err := consumer.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		mustPublish(t, group, firstProducer, first)
		publishCount(t, group, secondProducer, second, 3)
		lag, ok := lagMap(t, group, consumer)
		if !ok {
			return
		}
		if len(lag) != 2 || lag[first] != 1 || lag[second] != 3 {
			t.Fatalf("Lag=%v, want %q=1 and %q=3", lag, first, second)
		}
	})

	group.Check("lag rises across each published backlog step", func(t *testing.T) {
		name := group.dest("lag.rises")
		producer, consumer := openPair(t, group, name, 1)
		previous, ok := lagFor(t, group, consumer, name)
		if !ok {
			return
		}
		for range 3 {
			mustPublish(t, group, producer, name)
			lag, _ := lagFor(t, group, consumer, name)
			if lag < previous {
				t.Fatalf("lag fell from %d to %d while publishing", previous, lag)
			}
			previous = lag
		}
		ackAll(t, group, consumer, 3)
	})

	group.Check("lag falls across each settled backlog step", func(t *testing.T) {
		name := group.dest("lag.falls")
		producer, consumer := openPair(t, group, name, 1)
		publishCount(t, group, producer, name, 3)
		previous, ok := lagFor(t, group, consumer, name)
		if !ok {
			ackAll(t, group, consumer, 3)
			return
		}
		for range 3 {
			ackMessage(t, group, receiveMessage(t, group, consumer))
			lag, _ := lagFor(t, group, consumer, name)
			if lag > previous {
				t.Fatalf("lag rose from %d to %d while settling", previous, lag)
			}
			previous = lag
		}
	})

	group.Check("lag equals broker ready depth at the same observation", func(t *testing.T) {
		name := group.dest("lag.accuracy")
		producer, consumer := openPair(t, group, name, 1)
		if err := consumer.Drain(group.ctx); err != nil {
			t.Fatal(err)
		}
		publishCount(t, group, producer, name, 4)
		if lag, ok := lagFor(t, group, consumer, name); ok {
			if view := inspectDestination(t, group, name); lag != view.Ready {
				t.Fatalf("Lag=%d, Ready=%d", lag, view.Ready)
			}
		}
	})

	group.Check("unavailable lag returns a classified unsupported error", func(t *testing.T) {
		name := group.dest("lag.unsupported")
		_, consumer := openPair(t, group, name, 1)
		_, err := consumer.Lag(group.ctx)
		if group.effective.LagQueryable {
			if err != nil {
				t.Fatal(err)
			}
			return
		}
		assertErrIsAndKind(t, "Lag", err, driver.ErrUnsupported, driver.KindFatal)
	})
}

func lagMap(t *testing.T, group *groupContext, consumer driver.Consumer) (map[string]int64, bool) {
	t.Helper()
	if !group.effective.LagQueryable {
		_, err := consumer.Lag(group.ctx)
		assertErrIsAndKind(t, "Lag", err, driver.ErrUnsupported, driver.KindFatal)
		return nil, false
	}
	lag, err := consumer.Lag(group.ctx)
	if err != nil {
		t.Fatal(err)
	}
	return lag, true
}

func lagFor(t *testing.T, group *groupContext, consumer driver.Consumer, destination string) (int64, bool) {
	t.Helper()
	lag, ok := lagMap(t, group, consumer)
	if !ok {
		return 0, false
	}
	value, exists := lag[destination]
	if !exists {
		t.Fatalf("Lag keys=%v, missing %q", lag, destination)
	}
	return value, true
}
