package conformance

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/bktrung/brokerkit/driver"
)

func TestProfileDestinationIsUniquePerRun(t *testing.T) {
	first := profileDestination(&groupContext{profile: ProfileFull, runID: "run-one"}, "topology.create")
	second := profileDestination(&groupContext{profile: ProfileFull, runID: "run-two"}, "topology.create")
	if first == second || !strings.Contains(first, "run-one") || !strings.Contains(second, "run-two") {
		t.Fatalf("scoped names = %q and %q", first, second)
	}
}

func TestProfileDestinationRoundTripsEveryShape(t *testing.T) {
	logical := []string{"name", "topology.create", "topology.orphan.under.low", "consume-earliest-new"}
	for _, profile := range []Profile{ProfileFull, ProfileStrictPortability} {
		group := &groupContext{profile: profile, runID: "run-round-trip"}
		for _, dest := range logical {
			scoped := profileDestination(group, dest)
			if got := unprofileDestination(group, scoped); got != dest {
				t.Errorf("profile=%s unprofileDestination(%q) = %q, want %q", profile, scoped, got, dest)
			}
			if again := profileDestination(group, scoped); again != scoped {
				t.Errorf("profile=%s profileDestination(%q) = %q, want unchanged", profile, scoped, again)
			}
		}
		scoped, reverse := profileDestinations(group, logical)
		for i, name := range scoped {
			if reverse[name] != logical[i] {
				t.Errorf("profile=%s logical[%q] = %q, want %q", profile, name, reverse[name], logical[i])
			}
		}
	}
}

func TestRunReclaimsEveryDestinationItCreates(t *testing.T) {
	useOnlyGroups(t, []manifestEntry{{name: "reclaim", declared: 1}}, map[string]groupRunner{
		"reclaim": func(group *groupContext) {
			group.Check("a check's destinations outlive neither the check nor the run", func(t *testing.T) {
				dest := profileDestination(group, "reclaim.created")
				producer := newProducer(t, group, dest, driver.ProducerConfig{Effective: &group.effective})
				if err := producer.Publish(group.ctx, driver.OutboundMessage{Destination: "reclaim.created"}); err != nil {
					t.Fatalf("Publish(%q): %v", dest, err)
				}
				consumer := newConsumer(t, group, dest, 1)
				ackMessage(t, group, receiveMessage(t, group, consumer))
				group.vector.add(BehaviorEvent{ID: "reclaim-created", Outcome: "published", FinalDestination: "reclaim.created"})
			})
		},
	})
	conn := newFakeConn(fakeOptions{})
	Run(t, Suite{Driver: fakeDriver{conn: conn}, NewInspector: fakeInspector})
	if len(conn.queues) != 0 {
		t.Fatalf("broker holds %d destinations after run: %v", len(conn.queues), slices.Sorted(maps.Keys(conn.queues)))
	}
}

func TestRunReclaimsADestinationItDidNotRecord(t *testing.T) {
	useOnlyGroups(t, []manifestEntry{{name: "reclaim", declared: 1}}, map[string]groupRunner{
		"reclaim": func(group *groupContext) {
			group.Check("a destination on a private connection is reclaimed too", func(t *testing.T) {
				recorded := profileDestination(group, "reclaim.recorded")
				producer := newProducer(t, group, recorded, driver.ProducerConfig{Effective: &group.effective})
				if err := producer.Publish(group.ctx, driver.OutboundMessage{Destination: "reclaim.recorded"}); err != nil {
					t.Fatalf("Publish(%q): %v", recorded, err)
				}
				private, err := group.drv.Open(group.ctx, group.cfg)
				if err != nil {
					t.Fatalf("open private connection: %v", err)
				}
				t.Cleanup(func() { _ = private.Close(context.Background()) })
				unrecorded := profileDestination(group, "reclaim.unrecorded")
				if _, err := private.Admin().EnsureTopology(group.ctx, driver.TopologySpec{
					Destinations: []driver.DestinationSpec{{Name: unrecorded}},
				}); err != nil {
					t.Fatalf("EnsureTopology(%q): %v", unrecorded, err)
				}
				group.vector.add(BehaviorEvent{ID: "reclaim-unrecorded", Outcome: "published", FinalDestination: "reclaim.unrecorded"})
			})
		},
	})
	conn := newFakeConn(fakeOptions{scanOrphans: true})
	Run(t, Suite{Driver: fakeDriver{conn: conn}, NewInspector: fakeInspector})
	if len(conn.queues) != 0 {
		t.Fatalf("broker holds %d destinations after run: %v", len(conn.queues), slices.Sorted(maps.Keys(conn.queues)))
	}
}

func TestFailedGroupCleanupDeletesTheGroupDestinations(t *testing.T) {
	raw := newFakeConn(fakeOptions{})
	tracked := newTrackedConn(raw)
	ctx := context.Background()
	const dest = "reclaim.failed-group"
	tracked.beginGroup()
	if _, err := tracked.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: dest}},
	}); err != nil {
		t.Fatalf("EnsureTopology(%q): %v", dest, err)
	}
	if errs := tracked.cleanup(ctx); len(errs) != 0 {
		t.Fatalf("cleanup errors = %v, want none", errs)
	}
	if _, exists := raw.queues[dest]; exists {
		t.Fatalf("destination %q survived failed group cleanup", dest)
	}
}
