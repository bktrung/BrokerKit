package conformance

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/bktrung/brokerkit/driver"
)

func reclaimGroupRunners(destination string) map[string]groupRunner {
	return map[string]groupRunner{
		"reclaim": func(group *groupContext) {
			group.Check("a check creates a destination and leaves it to the run", func(t *testing.T) {
				producer := newProducer(t, group, profileDestination(group, destination), driver.ProducerConfig{Effective: &group.effective})
				if err := producer.Publish(group.ctx, driver.OutboundMessage{Destination: destination, Body: []byte("reclaim")}); err != nil {
					t.Fatalf("Publish(%q): %v", destination, err)
				}
			})
		},
	}
}

func TestRunReportsADestinationTheReclaimDidNotDelete(t *testing.T) {
	useOnlyGroups(t, []manifestEntry{{name: "reclaim", declared: 1}}, reclaimGroupRunners("reclaim.survivor"))
	conn := newFakeConn(fakeOptions{keepOnPrune: "survivor"})
	_, out, failed, _ := runCapturing(t, Suite{Driver: fakeDriver{conn: conn}, NewInspector: fakeInspector}, nil)
	if !failed {
		t.Fatalf("Run passed with surviving destination:\n%s", out)
	}
	for _, want := range []string{"left destinations behind", ".full.survivor", ".strict.survivor"} {
		if !strings.Contains(out, want) {
			t.Fatalf("Run output omitted %q:\n%s", want, out)
		}
	}
}

func TestRunReportsFailedDestinationRead(t *testing.T) {
	useOnlyGroups(t, []manifestEntry{{name: "reclaim", declared: 1}}, reclaimGroupRunners("reclaim.read-failure"))
	conn := newFakeConn(fakeOptions{describeErrName: "read-failure", describeErr: errors.New("deliberate describe failure")})
	_, out, failed, _ := runCapturing(t, Suite{Driver: fakeDriver{conn: conn}, NewInspector: fakeInspector}, nil)
	if !failed {
		t.Fatalf("Run passed after failed destination read:\n%s", out)
	}
	for _, profile := range []string{"full", "strict"} {
		if !strings.Contains(out, "conformance "+profile+" profile reclaim verification") {
			t.Fatalf("Run output omitted failed verification for %s:\n%s", profile, out)
		}
		if strings.Contains(out, "conformance "+profile+" profile left destinations behind") {
			t.Fatalf("Run counted unreadable destination as left behind for %s:\n%s", profile, out)
		}
	}
	if !strings.Contains(out, "deliberate describe failure") {
		t.Fatalf("Run output omitted DescribeTopology failure:\n%s", out)
	}
}

func TestRunKeepsADestinationTheFixtureCarriedBeforeIt(t *testing.T) {
	useOnlyGroups(t, []manifestEntry{{name: "reclaim", declared: 1}}, reclaimGroupRunners("reclaim.fresh"))
	const seeded = "reclaim.seeded.history"
	conn := newFakeConn(fakeOptions{scanOrphans: true})
	conn.queues[seeded] = nil
	Run(t, Suite{Driver: fakeDriver{conn: conn}, NewInspector: fakeInspector})
	if remaining := slices.Sorted(maps.Keys(conn.queues)); !slices.Equal(remaining, []string{seeded}) {
		t.Fatalf("broker holds %v after run, want only %q", remaining, seeded)
	}
}

func TestRunLooksForSurvivorsAfterItReclaims(t *testing.T) {
	useOnlyGroups(t, []manifestEntry{{name: "reclaim", declared: 1}}, reclaimGroupRunners("reclaim.order"))
	conn := newFakeConn(fakeOptions{})
	Run(t, Suite{Driver: fakeDriver{conn: conn}, NewInspector: fakeInspector})

	prunes, describes := make(map[string]int), make(map[string]int)
	for i, event := range conn.adminEvents {
		kind, name, ok := strings.Cut(event, ":")
		if !ok || !strings.HasSuffix(name, ".order") {
			continue
		}
		switch kind {
		case "prune":
			prunes[name] = i
		case "describe":
			if _, seen := describes[name]; !seen {
				describes[name] = i
			}
		}
	}
	if len(describes) != 2 {
		t.Fatalf("read %d destinations back, want 2: events=%v", len(describes), conn.adminEvents)
	}
	for name, describe := range describes {
		prune, reclaimed := prunes[name]
		if !reclaimed || describe < prune {
			t.Fatalf("%q describe=%d prune=%d reclaimed=%t events=%v", name, describe, prune, reclaimed, conn.adminEvents)
		}
	}
}
