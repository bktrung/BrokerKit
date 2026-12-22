package conformance

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/bktrung/brokerkit/driver"
)

func TestDestinationIsUniquePerRun(t *testing.T) {
	first := (&groupContext{profile: ProfileFull, runID: "run-one"}).dest("topology.create")
	second := (&groupContext{profile: ProfileFull, runID: "run-two"}).dest("topology.create")
	if first == second || !strings.Contains(first, "run-one") || !strings.Contains(second, "run-two") {
		t.Fatalf("scoped names = %q and %q", first, second)
	}
}

func TestRecordedEventsKeepTheNamesChecksDeclare(t *testing.T) {
	names := []string{"name", "topology.create", "topology.orphan.under.low", "consume-earliest-new"}
	for _, profile := range []Profile{ProfileFull, ProfileStrictPortability} {
		group := &groupContext{profile: profile, runID: "run-round-trip"}
		for _, name := range names {
			group.record(BehaviorEvent{ID: name, FinalDestination: group.dest(name)})
		}
		group.record(BehaviorEvent{ID: "pair", FinalDestination: group.dest("consume.a") + "," + group.dest("consume.b")})
		for i, want := range append(slices.Clone(names), "consume.a,consume.b") {
			if got := group.vector[i].FinalDestination; got != want {
				t.Errorf("profile=%s recorded %q, want %q", profile, got, want)
			}
		}
	}
}

func TestScopePrefixCoversTheDestinationsUnderIt(t *testing.T) {
	group := &groupContext{profile: ProfileFull, runID: "run-scope"}
	if scope, dest := group.dest("topology.orphan."), group.dest("topology.orphan.low"); !strings.HasPrefix(dest, scope) || !strings.HasSuffix(scope, ".") {
		t.Fatalf("scope %q does not cover destination %q", scope, dest)
	}
}

// TestRunReclaimsEveryDestinationItCreates measures what the broker still holds after a
// passing run, not whether a cleanup ran.
func TestRunReclaimsEveryDestinationItCreates(t *testing.T) {
	useOnlyGroups(t, manifestEntry{name: "reclaim", declared: 1, run: func(group *groupContext) {
		group.Check("a check's destinations outlive neither the check nor the run", func(t *testing.T) {
			dest := group.dest("reclaim.created")
			producer := newProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
			if err := producer.Publish(group.ctx, driver.OutboundMessage{Destination: dest}); err != nil {
				t.Fatalf("Publish(%q): %v", dest, err)
			}
			consumer := openConsumer(t, group, dest, 1)
			ackMessage(t, group, receiveMessage(t, group, consumer))
			group.record(BehaviorEvent{ID: "reclaim-created", Outcome: "published", FinalDestination: "reclaim.created"})
		})
	}})
	conn := newFakeConn(fakeOptions{})
	Run(t, Suite{Driver: fakeDriver{conn: conn}, NewInspector: fakeInspector})
	if len(conn.queues) != 0 {
		t.Fatalf("broker holds %d destinations after run: %v", len(conn.queues), slices.Sorted(maps.Keys(conn.queues)))
	}
}

func TestRunReclaimsADestinationItDidNotRecord(t *testing.T) {
	useOnlyGroups(t, manifestEntry{name: "reclaim", declared: 1, run: func(group *groupContext) {
		group.Check("a destination on a private connection is reclaimed too", func(t *testing.T) {
			recorded := group.dest("reclaim.recorded")
			producer := newProducer(t, group, recorded, driver.ProducerConfig{Effective: &group.effective})
			if err := producer.Publish(group.ctx, driver.OutboundMessage{Destination: recorded}); err != nil {
				t.Fatalf("Publish(%q): %v", recorded, err)
			}
			private, err := group.drv.Open(group.ctx, group.cfg)
			if err != nil {
				t.Fatalf("open private connection: %v", err)
			}
			t.Cleanup(func() { _ = private.Close(context.Background()) })
			// Built without dest, which would record it: only the broker scan can find this one.
			unrecorded := strings.TrimSuffix(recorded, "recorded") + "unrecorded"
			if _, err := private.Admin().EnsureTopology(group.ctx, driver.TopologySpec{
				Destinations: []driver.DestinationSpec{{Name: unrecorded}},
			}); err != nil {
				t.Fatalf("EnsureTopology(%q): %v", unrecorded, err)
			}
			group.record(BehaviorEvent{ID: "reclaim-unrecorded", Outcome: "published", FinalDestination: "reclaim.unrecorded"})
		})
	}})
	conn := newFakeConn(fakeOptions{scanOrphans: true})
	Run(t, Suite{Driver: fakeDriver{conn: conn}, NewInspector: fakeInspector})
	if len(conn.queues) != 0 {
		t.Fatalf("broker holds %d destinations after run: %v", len(conn.queues), slices.Sorted(maps.Keys(conn.queues)))
	}
}
