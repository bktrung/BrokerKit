package conformance

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

const topologyParkDelay = 10 * time.Second

func runTopology(group *groupContext) {
	runTopologyPolicyChecks(group)

	group.Check("EnsureTopology creates missing destinations", func(t *testing.T) {
		maintenance, admin := group.optionalMaintenance(), group.conn.Admin()
		name := group.dest("topology.create")
		diff, err := admin.EnsureTopology(group.ctx, driver.TopologySpec{
			Destinations: []driver.DestinationSpec{{Name: name}},
			Effective:    group.effective,
		})
		// Register before checking err: creation may partially succeed before failing.
		cleanupTopologyDestinations(t, admin, maintenance, group.ctx, name)
		if err != nil {
			t.Fatalf("EnsureTopology(%q): %v", name, err)
		}
		if !containsName(diff.CreatedDestinations, name) {
			t.Fatalf("CreatedDestinations=%v, want %q", diff.CreatedDestinations, name)
		}
		if containsName(diff.ExistingDestinations, name) {
			t.Fatalf("ExistingDestinations=%v, want %q absent on first creation", diff.ExistingDestinations, name)
		}
		group.record(BehaviorEvent{ID: "topology-create", Outcome: "created", FinalDestination: name})
	})

	group.Check("EnsureTopology is idempotent on a repeat call", func(t *testing.T) {
		maintenance, admin := group.optionalMaintenance(), group.conn.Admin()
		name := group.dest("topology.idempotent")
		spec := driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: name}}, Effective: group.effective}
		seedDestinations(t, group, admin, maintenance, nil, name)
		diff := mustEnsureTopology(t, group, admin, spec, "second EnsureTopology")
		if containsName(diff.CreatedDestinations, name) {
			t.Fatalf("CreatedDestinations=%v on repeat, want %q reported existing only", diff.CreatedDestinations, name)
		}
		if !containsName(diff.ExistingDestinations, name) {
			t.Fatalf("ExistingDestinations=%v, want %q", diff.ExistingDestinations, name)
		}
		// The destination must still work, which proves the repeat call tore nothing down.
		mustPublish(t, group, openProducer(t, group, name), name)
		waitForView(t, group, "destination to accept a publish after the repeat call", name, func(v BrokerView) bool { return v.Ready == 1 })
		group.record(BehaviorEvent{ID: "topology-idempotent", Outcome: "existing", FinalDestination: name})
	})

	group.Check("EnsureTopology reports created and existing destinations together in one call", func(t *testing.T) {
		maintenance, admin := group.optionalMaintenance(), group.conn.Admin()
		existing, created := group.dest("topology.mixed.existing"), group.dest("topology.mixed.created")
		_, err := admin.EnsureTopology(group.ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: existing}}, Effective: group.effective})
		cleanupTopologyDestinations(t, admin, maintenance, group.ctx, existing)
		if err != nil {
			t.Fatalf("EnsureTopology(seed): %v", err)
		}
		diff, err := admin.EnsureTopology(group.ctx, driver.TopologySpec{
			Destinations: []driver.DestinationSpec{{Name: existing}, {Name: created}},
			Effective:    group.effective,
		})
		cleanupTopologyDestinations(t, admin, maintenance, group.ctx, created)
		if err != nil {
			t.Fatalf("EnsureTopology(mixed): %v", err)
		}
		if !containsName(diff.ExistingDestinations, existing) {
			t.Fatalf("ExistingDestinations=%v, want %q", diff.ExistingDestinations, existing)
		}
		if !containsName(diff.CreatedDestinations, created) {
			t.Fatalf("CreatedDestinations=%v, want %q", diff.CreatedDestinations, created)
		}
		group.record(BehaviorEvent{ID: "topology-mixed-diff", Outcome: "mixed", FinalDestination: created})
	})

	group.Check("EnsureTopology reports a destination dropped from the spec but still in scope", func(t *testing.T) {
		maintenance, admin := group.optionalMaintenance(), group.conn.Admin()
		kept, dropped := group.dest("topology.orphan.under.high"), group.dest("topology.orphan.under.low")
		scope := []string{group.dest("topology.orphan.under.")}
		seedDestinations(t, group, admin, maintenance, scope, kept, dropped)
		diff := mustScanOrphans(t, group, admin, kept, scope)
		if _, ok := findOrphan(diff.Orphaned, dropped); !ok {
			t.Fatalf("Orphaned=%v, want %q", diff.Orphaned, dropped)
		}
		group.record(BehaviorEvent{ID: "topology-orphan-under-report", Outcome: "orphaned", FinalDestination: dropped})
	})

	group.Check("EnsureTopology does not report a destination outside the requested scope", func(t *testing.T) {
		maintenance, admin := group.optionalMaintenance(), group.conn.Admin()
		inSpec, droppedInScope, sibling := group.dest("topology.orphan.over.sub1.main"), group.dest("topology.orphan.over.sub1.retry"), group.dest("topology.orphan.over.sub2.main")
		seedDestinations(t, group, admin, maintenance, nil, inSpec, droppedInScope, sibling)
		diff := mustScanOrphans(t, group, admin, inSpec, []string{group.dest("topology.orphan.over.sub1.")})
		// The dropped destination in scope proves the scan ran, so the absent sibling
		// is an exclusion and not an empty result.
		if _, ok := findOrphan(diff.Orphaned, droppedInScope); !ok {
			t.Fatalf("Orphaned=%v, want %q (in scope, dropped)", diff.Orphaned, droppedInScope)
		}
		if _, ok := findOrphan(diff.Orphaned, sibling); ok {
			t.Fatalf("Orphaned=%v, sibling %q outside scope must not be reported", diff.Orphaned, sibling)
		}
		group.record(BehaviorEvent{ID: "topology-orphan-over-report", Outcome: "excluded", FinalDestination: sibling})
	})

	group.Check("EnsureTopology scope prefix matches only at a component boundary", func(t *testing.T) {
		maintenance, admin := group.optionalMaintenance(), group.conn.Admin()
		inSpec, continuation, dropped := group.dest("topology.orphan.boundary.worker.main"), group.dest("topology.orphan.boundary.worker-v2.main"), group.dest("topology.orphan.boundary.worker.retry")
		seedDestinations(t, group, admin, maintenance, nil, inSpec, continuation, dropped)
		diff := mustScanOrphans(t, group, admin, inSpec, []string{group.dest("topology.orphan.boundary.worker.")})
		if _, ok := findOrphan(diff.Orphaned, dropped); !ok {
			t.Fatalf("Orphaned=%v, want %q (proves the scan ran)", diff.Orphaned, dropped)
		}
		if _, ok := findOrphan(diff.Orphaned, continuation); ok {
			t.Fatalf("Orphaned=%v, %q must not match the scope by same-token continuation", diff.Orphaned, continuation)
		}
		// Without the trailing separator the same prefix must match worker-v2.main too.
		// That proves the exclusion above is plain prefix matching, not a driver that
		// parses components. The caller's trailing separator is what makes a scope safe.
		unbounded := mustEnsureTopology(t, group, admin, driver.TopologySpec{
			Destinations: []driver.DestinationSpec{{Name: inSpec}},
			Scope:        []string{group.dest("topology.orphan.boundary.worker")},
			Effective:    group.effective,
		}, "EnsureTopology(unbounded scope)")
		if _, ok := findOrphan(unbounded.Orphaned, continuation); !ok {
			t.Fatalf("Orphaned=%v, want %q reported under a scope without a trailing separator", unbounded.Orphaned, continuation)
		}
		group.record(BehaviorEvent{ID: "topology-orphan-boundary", Outcome: "excluded", FinalDestination: continuation})
	})

	group.Check("EnsureTopology with an empty scope disables orphan scanning", func(t *testing.T) {
		maintenance, admin := group.optionalMaintenance(), group.conn.Admin()
		kept, dropped := group.dest("topology.orphan.noscan.kept"), group.dest("topology.orphan.noscan.dropped")
		scope := []string{group.dest("topology.orphan.noscan.")}
		seedDestinations(t, group, admin, maintenance, scope, kept, dropped)
		// With a scope the orphan is reported, so there is one for the disabled scan to miss.
		control := mustEnsureTopology(t, group, admin, driver.TopologySpec{
			Destinations: []driver.DestinationSpec{{Name: kept}},
			Scope:        scope,
			Effective:    group.effective,
		}, "EnsureTopology(scoped control)")
		if _, ok := findOrphan(control.Orphaned, dropped); !ok {
			t.Fatalf("Orphaned=%v, want %q (control: scope enabled)", control.Orphaned, dropped)
		}
		diff := mustEnsureTopology(t, group, admin, driver.TopologySpec{
			Destinations: []driver.DestinationSpec{{Name: kept}},
			Effective:    group.effective,
		}, "EnsureTopology(no scope)")
		if diff.OrphanScanError == "" {
			t.Fatal("OrphanScanError empty, want a reason for not scanning")
		}
		if len(diff.Orphaned) != 0 {
			t.Fatalf("Orphaned=%v, want none reported when scanning is disabled", diff.Orphaned)
		}
		group.record(BehaviorEvent{ID: "topology-orphan-scan-disabled", Outcome: "skipped", FinalDestination: dropped})
	})

	group.Check("EnsureTopology folds deferred messages into an orphaned destination's message count", func(t *testing.T) {
		maintenance, admin := group.optionalMaintenance(), group.conn.Admin()
		kept, dropped := group.dest("topology.orphan.aux.kept"), group.dest("topology.orphan.aux.dropped")
		scope := []string{group.dest("topology.orphan.aux.")}
		seedDestinations(t, group, admin, maintenance, scope, kept, dropped)
		mustPublish(t, group, openProducer(t, group, dropped), dropped)
		mustPublish(t, group, newDeferredProducer(t, group, dropped, topologyParkDelay), dropped)
		waitForView(t, group, "seeded messages to land on the dropped destination", dropped, func(v BrokerView) bool { return v.Ready == 1 && v.Auxiliary == 1 })
		diff := mustScanOrphans(t, group, admin, kept, scope)
		orphan, ok := findOrphan(diff.Orphaned, dropped)
		if !ok {
			t.Fatalf("Orphaned=%v, want %q", diff.Orphaned, dropped)
		}
		if orphan.Messages != 2 {
			t.Fatalf("Orphaned %q Messages=%d, want 2 (ready + deferred)", dropped, orphan.Messages)
		}
		group.record(BehaviorEvent{ID: "topology-orphan-auxiliary", Outcome: "counted", FinalDestination: dropped})
	})

	group.Check("DescribeTopology reports depth including deferred messages", func(t *testing.T) {
		admin, name := group.conn.Admin(), group.dest("topology.describe.depth")
		mustPublish(t, group, openProducer(t, group, name), name)
		mustPublishMsgs(t, group, newDeferredProducer(t, group, name, topologyParkDelay),
			driver.OutboundMessage{Destination: name}, driver.OutboundMessage{Destination: name})
		waitForView(t, group, "seeded messages to land on the destination", name, func(v BrokerView) bool { return v.Ready == 1 && v.Auxiliary == 2 })
		state, err := admin.DescribeTopology(group.ctx, []string{name})
		if err != nil {
			t.Fatalf("DescribeTopology(%q): %v", name, err)
		}
		if depth, ok := state.Depth[name]; !ok || depth != 3 {
			t.Fatalf("Depth[%q]=(%d,%t), want (3,true) (ready + deferred)", name, depth, ok)
		}
		group.record(BehaviorEvent{ID: "topology-describe-depth", Outcome: "counted", FinalDestination: name})
	})

	group.Check("Prune refuses a destination that still holds ready messages", func(t *testing.T) {
		checkPruneRefusal(t, group, group.dest("topology.prune.ready"), group.dest("topology.prune.ready.eligible"), "topology-prune-ready-guard", false, func(t *testing.T, nonEmpty string) {
			mustPublish(t, group, openProducer(t, group, nonEmpty), nonEmpty)
			waitForView(t, group, "ready message to land", nonEmpty, func(v BrokerView) bool { return v.Ready == 1 })
		})
	})

	group.Check("Prune refuses an empty destination whose park still holds messages", func(t *testing.T) {
		// The ready queue is empty while the park is not, so this catches a driver that
		// checks only the ready queue and deletes the parked messages.
		checkPruneRefusal(t, group, group.dest("topology.prune.park"), group.dest("topology.prune.park.eligible"), "topology-prune-park-guard", false, func(t *testing.T, parked string) {
			mustPublish(t, group, newDeferredProducer(t, group, parked, topologyParkDelay), parked)
			waitForView(t, group, "deferred message to land in the park", parked, func(v BrokerView) bool { return v.Ready == 0 && v.Auxiliary == 1 })
		})
	})

	group.Check("Prune refuses a destination with an attached consumer", func(t *testing.T) {
		checkPruneRefusal(t, group, group.dest("topology.prune.consumer"), group.dest("topology.prune.consumer.eligible"), "topology-prune-consumer-guard", true, func(t *testing.T, attached string) {
			_ = openConsumer(t, group, attached, 1)
		})
	})

	group.Check("Prune on an unknown destination reports not-deleted without erroring", func(t *testing.T) {
		maintenance, name := group.maintenance(t), group.dest("topology.prune.missing")
		results, err := maintenance.Prune(group.ctx, []string{name})
		if err != nil {
			t.Fatalf("Prune(%q): %v", name, err)
		}
		if result := findPruneResult(results, name); result.Deleted || result.Reason == "" {
			t.Fatalf("Prune(%q)=%+v, want not deleted with a reason", name, result)
		}
		group.record(BehaviorEvent{ID: "topology-prune-missing", Outcome: "refused", FinalDestination: name})
	})

	group.Check("Purge empties a destination and keeps it", func(t *testing.T) {
		maintenance, admin, name := group.maintenance(t), group.conn.Admin(), group.dest("topology.purge")
		producer := openProducer(t, group, name)
		mustPublishMsgs(t, group, producer, driver.OutboundMessage{Destination: name}, driver.OutboundMessage{Destination: name})
		waitForView(t, group, "seeded messages to land", name, func(v BrokerView) bool { return v.Ready == 2 })
		purged, err := maintenance.Purge(group.ctx, name)
		if err != nil {
			t.Fatalf("Purge(%q): %v", name, err)
		}
		if purged != 2 {
			t.Fatalf("Purge(%q)=%d, want 2", name, purged)
		}
		state, err := admin.DescribeTopology(group.ctx, []string{name})
		if err != nil {
			t.Fatalf("DescribeTopology(%q) after purge: %v", name, err)
		}
		if depth, ok := state.Depth[name]; !ok || depth != 0 {
			t.Fatalf("Depth[%q]=(%d,%t) after purge, want (0,true)", name, depth, ok)
		}
		mustPublish(t, group, producer, name)
		waitForView(t, group, "purged destination to accept a new publish", name, func(v BrokerView) bool { return v.Ready == 1 })
		group.record(BehaviorEvent{ID: "topology-purge", Outcome: "emptied", FinalDestination: name})
	})

	group.Check("cancelled context prevents topology admin calls without a partial effect", func(t *testing.T) {
		maintenance, admin := group.maintenance(t), group.conn.Admin()
		name, newName := group.dest("topology.cancel"), group.dest("topology.cancel.new")
		seedDestinations(t, group, admin, maintenance, nil, name)
		// newName must never exist, so a missing-destination error is expected here.
		t.Cleanup(func() { _, _ = maintenance.Purge(group.ctx, newName) })
		// An empty destination could not tell a refused Purge from one that had nothing to do.
		mustPublish(t, group, openProducer(t, group, name), name)
		waitForView(t, group, "seeded message to land before the cancelled calls", name, func(v BrokerView) bool { return v.Ready == 1 })

		ctx, cancel := context.WithCancel(group.ctx)
		cancel()
		// No earlier call has seen newName, so a driver that creates it and only then
		// checks its context leaves it behind and fails the lookup below.
		_, err := admin.EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: newName}}, Effective: group.effective})
		assertCancelled(t, "EnsureTopology", err)
		_, err = admin.DescribeTopology(ctx, []string{name})
		assertCancelled(t, "DescribeTopology", err)
		_, err = maintenance.Purge(ctx, name)
		assertCancelled(t, "Purge", err)
		_, err = maintenance.Prune(ctx, []string{name})
		assertCancelled(t, "Prune", err)

		_, err = admin.DescribeTopology(group.ctx, []string{newName})
		assertErrIsAndKind(t, "DescribeTopology", err, driver.ErrDestinationMissing, driver.KindNotFound)
		waitForStable(t, group, "name to stay unaffected by the cancelled calls", func() (bool, string) {
			state, describeErr := admin.DescribeTopology(group.ctx, []string{name})
			if describeErr != nil {
				return false, fmt.Sprintf("DescribeTopology(%q): %v", name, describeErr)
			}
			depth, ok := state.Depth[name]
			return ok && depth == 1, fmt.Sprintf("Depth[%q]=(%d,%t), want (1,true)", name, depth, ok)
		})
		group.record(BehaviorEvent{ID: "topology-cancel", Outcome: "cancelled", FinalDestination: name})
	})
}

func checkPruneRefusal(t *testing.T, group *groupContext, target, eligible, eventID string, seedTarget bool, setup func(*testing.T, string)) {
	t.Helper()
	maintenance, admin := group.maintenance(t), group.conn.Admin()
	seed := []driver.DestinationSpec{{Name: eligible}}
	cleanup := []string{eligible}
	if seedTarget {
		seed = []driver.DestinationSpec{{Name: target}, {Name: eligible}}
		cleanup = []string{target, eligible}
	}
	_, err := admin.EnsureTopology(group.ctx, driver.TopologySpec{Destinations: seed, Effective: group.effective})
	// Register before setup/consumer creation so Stop runs before Prune under LIFO.
	cleanupTopologyDestinationsIfPresent(t, admin, maintenance, group.ctx, cleanup...)
	if err != nil {
		t.Fatalf("EnsureTopology(seed): %v", err)
	}
	setup(t, target)
	results, err := maintenance.Prune(group.ctx, []string{target, eligible})
	refused, deleted := findPruneResult(results, target), findPruneResult(results, eligible)
	if refused.Deleted || refused.Reason == "" {
		t.Fatalf("Prune(%q)=%+v, want refused with a reason", target, refused)
	}
	if err != nil {
		t.Fatalf("Prune() error = %v, want nil", err)
	}
	// The eligible destination is deleted by the same call, so the refusal above is
	// not a Prune that did nothing.
	if !deleted.Deleted {
		t.Fatalf("Prune(%q)=%+v, want deleted", eligible, deleted)
	}
	group.record(BehaviorEvent{ID: eventID, Outcome: "refused", FinalDestination: target})
}

func seedDestinations(t *testing.T, group *groupContext, admin driver.Admin, maintenance driver.Maintenance, scope []string, names ...string) {
	t.Helper()
	specs := make([]driver.DestinationSpec, len(names))
	for i, name := range names {
		specs[i] = driver.DestinationSpec{Name: name}
	}
	mustEnsureTopology(t, group, admin, driver.TopologySpec{Destinations: specs, Scope: scope, Effective: group.effective}, "EnsureTopology(seed)")
	if maintenance == nil {
		return
	}
	t.Cleanup(func() {
		for _, name := range names {
			if _, err := maintenance.Purge(group.ctx, name); err != nil {
				t.Errorf("purge destination %q: %v", name, err)
			}
		}
	})
}

func mustEnsureTopology(t *testing.T, group *groupContext, admin driver.Admin, spec driver.TopologySpec, what string) driver.TopologyDiff {
	t.Helper()
	diff, err := admin.EnsureTopology(group.ctx, spec)
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	return diff
}

func mustScanOrphans(t *testing.T, group *groupContext, admin driver.Admin, kept string, scope []string) driver.TopologyDiff {
	t.Helper()
	diff := mustEnsureTopology(t, group, admin, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: kept}},
		Scope:        scope,
		Effective:    group.effective,
	}, "EnsureTopology(scoped)")
	if diff.OrphanScanError != "" {
		t.Fatalf("OrphanScanError=%q, want empty", diff.OrphanScanError)
	}
	return diff
}

func containsName(names []string, want string) bool {
	return slices.Contains(names, want)
}

func cleanupTopologyDestinations(t *testing.T, admin driver.Admin, maintenance driver.Maintenance, ctx context.Context, names ...string) {
	t.Helper()
	if maintenance == nil {
		return
	}
	t.Cleanup(func() {
		if !pruneAllDeleted(t, maintenance, ctx, names) {
			return
		}
		for _, name := range names {
			if _, describeErr := admin.DescribeTopology(ctx, []string{name}); describeErr == nil {
				t.Errorf("DescribeTopology(%q) succeeded after cleanup, want destination missing", name)
			} else if !errors.Is(describeErr, driver.ErrDestinationMissing) {
				t.Errorf("DescribeTopology(%q) after cleanup: %v", name, describeErr)
			}
		}
	})
}

// cleanupTopologyDestinationsIfPresent reclaims only destinations that still
// exist at cleanup time (unlike cleanupTopologyDestinations, absence passes). A
// passing prune check has already deleted its eligible destination, so only a check
// that ends early leaves it behind.
func cleanupTopologyDestinationsIfPresent(t *testing.T, admin driver.Admin, maintenance driver.Maintenance, ctx context.Context, names ...string) {
	t.Helper()
	t.Cleanup(func() {
		present := make([]string, 0, len(names))
		for _, name := range names {
			_, err := admin.DescribeTopology(ctx, []string{name})
			if errors.Is(err, driver.ErrDestinationMissing) {
				continue
			}
			if err != nil {
				t.Errorf("DescribeTopology(%q) before cleanup: %v", name, err)
				continue
			}
			present = append(present, name)
		}
		if len(present) > 0 {
			pruneAllDeleted(t, maintenance, ctx, present)
		}
	})
}

func purgeAndCleanupTopologyDestinations(t *testing.T, maintenance driver.Maintenance, ctx context.Context, names ...string) {
	t.Helper()
	if maintenance == nil {
		return
	}
	t.Cleanup(func() {
		for _, name := range names {
			if _, err := maintenance.Purge(ctx, name); err != nil && !errors.Is(err, driver.ErrDestinationMissing) {
				t.Errorf("purge destination %q: %v", name, err)
			}
		}
		pruneAllDeleted(t, maintenance, ctx, names)
	})
}

func pruneAllDeleted(t *testing.T, maintenance driver.Maintenance, ctx context.Context, names []string) bool {
	t.Helper()
	results, err := maintenance.Prune(ctx, names)
	if err != nil {
		t.Errorf("prune destinations %v: %v", names, err)
		return false
	}
	ok := true
	for _, name := range names {
		if result := findPruneResult(results, name); !result.Deleted {
			t.Errorf("Prune(%q)=%+v, want deleted", name, result)
			ok = false
		}
	}
	return ok
}

func findOrphan(orphans []driver.OrphanedDestination, name string) (driver.OrphanedDestination, bool) {
	for _, orphan := range orphans {
		if orphan.Name == name {
			return orphan, true
		}
	}
	return driver.OrphanedDestination{}, false
}

func findPruneResult(results []driver.PruneResult, name string) driver.PruneResult {
	for _, result := range results {
		if result.Name == name {
			return result
		}
	}
	return driver.PruneResult{}
}

func runTopologyPolicyChecks(group *groupContext) {
	group.Check("TopologyVerify reports the first missing destination without creating", func(t *testing.T) {
		maintenance, admin := group.optionalMaintenance(), group.conn.Admin()
		existing, missing, second := group.dest("topology.verify.existing"), group.dest("topology.verify.missing"), group.dest("topology.verify.second")
		seedDestinations(t, group, admin, maintenance, nil, existing)
		_, err := admin.EnsureTopology(group.ctx, driver.TopologySpec{
			Destinations: []driver.DestinationSpec{{Name: existing}, {Name: missing}, {Name: second}},
			Policy:       driver.TopologyVerify,
			Effective:    group.effective,
		})
		assertClassification(t, "TopologyVerify", err, driver.KindNotFound)
		if !strings.Contains(err.Error(), missing) || strings.Contains(err.Error(), second) {
			t.Fatalf("TopologyVerify error = %q, want first missing %q only", err, missing)
		}
		for _, name := range []string{missing, second} {
			if _, inspectErr := group.inspect(group.ctx, name); inspectErr == nil {
				t.Fatalf("TopologyVerify created %q", name)
			}
		}
		group.record(BehaviorEvent{ID: "topology-verify-missing", Outcome: "not-found", FinalDestination: missing})
	})

	group.Check("TopologyVerify reports argument drift or fails verification", func(t *testing.T) {
		admin := group.conn.Admin()
		// Register cleanup directly when Maintenance exists so drivers without it still run this check.
		cleanupIfMaint := func(name string) {
			if maintenance, ok := group.conn.Admin().(driver.Maintenance); ok {
				cleanupTopologyDestinations(t, admin, maintenance, group.ctx, name)
			}
		}

		// Delay is a port-level marker, not a broker argument, so a driver may check
		// only that the destination exists, verify the auxiliary behind it, or report
		// drift. Only refusing the destination fails. This comes before the drift
		// attempt, which returns early on a driver that fails verification.
		deferred := group.dest("topology.verify.deferred")
		deferredSpec := driver.DestinationSpec{Name: deferred, Delay: topologyParkDelay}
		mustEnsureTopology(t, group, admin, driver.TopologySpec{Destinations: []driver.DestinationSpec{deferredSpec}, Effective: group.effective}, "EnsureTopology(seed deferred)")
		cleanupIfMaint(deferred)
		deferredDiff := mustEnsureTopology(t, group, admin, driver.TopologySpec{
			Destinations: []driver.DestinationSpec{deferredSpec},
			Policy:       driver.TopologyVerify,
			Effective:    group.effective,
		}, "TopologyVerify(deferred)")
		if !containsName(deferredDiff.ExistingDestinations, deferred) {
			t.Fatalf("TopologyVerify ExistingDestinations = %v, want %q", deferredDiff.ExistingDestinations, deferred)
		}

		name := group.dest("topology.verify.drift")
		declared := driver.DestinationSpec{Name: name, DeliveryLimit: 7}
		mustEnsureTopology(t, group, admin, driver.TopologySpec{Destinations: []driver.DestinationSpec{declared}, Effective: group.effective}, "EnsureTopology(seed)")
		cleanupIfMaint(name)
		requested := declared
		requested.DeliveryLimit = 9
		diff, err := admin.EnsureTopology(group.ctx, driver.TopologySpec{
			Destinations: []driver.DestinationSpec{requested},
			Policy:       driver.TopologyVerify,
			Effective:    group.effective,
		})
		if err != nil {
			group.record(BehaviorEvent{ID: "topology-argument-drift", Outcome: "failed", FinalDestination: name})
			return
		}
		found := slices.ContainsFunc(diff.Drifted, func(d driver.ArgumentDrift) bool {
			return d.Name == name && d.Argument == "x-delivery-limit"
		})
		if !found {
			t.Fatalf("TopologyVerify returned clean successful diff=%+v for changed delivery limit", diff)
		}
		group.record(BehaviorEvent{ID: "topology-argument-drift", Outcome: "reported", FinalDestination: name})
	})

	group.Check("FanoutAtConsume ignores bindings", func(t *testing.T) {
		if group.effective.Fanout != driver.FanoutAtConsume {
			group.Skip(t, "FanoutAtConsume ignores bindings", fmt.Sprintf("effective fanout mode %d is not FanoutAtConsume", group.effective.Fanout))
			return
		}
		maintenance := group.optionalMaintenance()
		prefix := group.dest("topology.consume-fanout")
		first, second := group.dest("topology.consume-fanout.first"), group.dest("topology.consume-fanout.second")
		diff, err := group.conn.Admin().EnsureTopology(group.ctx, driver.TopologySpec{
			Destinations: []driver.DestinationSpec{{Name: first}, {Name: second}},
			Bindings:     []driver.BindingSpec{{Source: prefix + ".exchange", Destination: first}},
			Effective:    group.effective,
		})
		purgeAndCleanupTopologyDestinations(t, maintenance, group.ctx, first, second)
		if err != nil {
			t.Fatalf("FanoutAtConsume EnsureTopology: %v", err)
		}
		if !containsName(diff.CreatedDestinations, first) || !containsName(diff.CreatedDestinations, second) {
			t.Fatalf("FanoutAtConsume CreatedDestinations=%v, want %q and %q", diff.CreatedDestinations, first, second)
		}
		producer, err := group.conn.Producer(group.ctx, driver.ProducerConfig{Effective: &group.effective})
		if err != nil {
			t.Fatalf("FanoutAtConsume producer: %v", err)
		}
		t.Cleanup(func() {
			if err := producer.Close(group.ctx); err != nil {
				t.Errorf("close FanoutAtConsume producer: %v", err)
			}
		})
		consumer := newConsumerFor(t, group, driver.ConsumerConfig{Destinations: []string{first}, Prefetch: 1, Effective: &group.effective})
		mustPublish(t, group, producer, first, []byte("consume-fanout")...)
		ackMessage(t, group, receiveBody(t, group, consumer, "consume-fanout"))
		group.record(BehaviorEvent{ID: "topology-fanout-consume", Outcome: "ignored", FinalDestination: prefix})
	})

	group.Check("TopologyNone leaves missing topology untouched", func(t *testing.T) {
		admin, name := group.conn.Admin(), group.dest("topology.none")
		diff := mustEnsureTopology(t, group, admin, driver.TopologySpec{
			Destinations: []driver.DestinationSpec{{Name: name}},
			Policy:       driver.TopologyNone,
			Effective:    group.effective,
		}, "TopologyNone")
		if len(diff.CreatedExchanges) != 0 || len(diff.CreatedDestinations) != 0 || len(diff.CreatedBindings) != 0 ||
			len(diff.ExistingExchanges) != 0 || len(diff.ExistingDestinations) != 0 || len(diff.ExistingBindings) != 0 ||
			len(diff.Orphaned) != 0 {
			t.Fatalf("TopologyNone diff = %+v, want empty", diff)
		}
		producer, err := group.conn.Producer(group.ctx, driver.ProducerConfig{Effective: &group.effective})
		if err != nil {
			t.Fatalf("producer: %v", err)
		}
		t.Cleanup(func() {
			if err := producer.Close(group.ctx); err != nil {
				t.Errorf("close producer: %v", err)
			}
		})
		assertClassification(t, "Publish", producer.Publish(group.ctx, driver.OutboundMessage{Destination: name}), driver.KindNotFound)
		group.record(BehaviorEvent{ID: "topology-none", Outcome: "untouched", FinalDestination: name})
	})
}
