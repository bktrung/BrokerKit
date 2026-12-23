package conformance

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

func TestInspectProbeSurvivesADirtyBroker(t *testing.T) {
	useOnlyGroups(t)
	conn := newFakeConn(fakeOptions{})
	for _, profile := range []Profile{ProfileFull, ProfileStrictPortability} {
		conn.queues["conformance.inspect."+profile.String()+".probe"] = []fakeMessage{{message: driver.OutboundMessage{Body: []byte("old residue")}}}
	}
	Run(t, Suite{Driver: fakeDriver{conn: conn}, NewInspector: fakeInspector})

	if len(conn.created) != 2 {
		t.Fatalf("created probe destinations = %v, want 2", conn.created)
	}
	runIDs := make(map[string]struct{})
	for _, dest := range conn.created {
		parts := strings.Split(dest, ".")
		if len(parts) != 5 || parts[0] != "conformance" || parts[1] != "inspect" || parts[4] != "probe" {
			t.Fatalf("probe destination %q lacks run component", dest)
		}
		runIDs[parts[2]] = struct{}{}
	}
	if len(runIDs) != 1 {
		t.Fatalf("probe destinations use run IDs %v, want 1", runIDs)
	}
	for _, profile := range []Profile{ProfileFull, ProfileStrictPortability} {
		old := "conformance.inspect." + profile.String() + ".probe"
		if got := len(conn.queues[old]); got != 1 {
			t.Fatalf("previous-generation %q has %d messages, want 1", old, got)
		}
	}
}

func TestInspectProbeReclaimsItsDestination(t *testing.T) {
	useOnlyGroups(t)
	conn := newFakeConn(fakeOptions{})
	const destination = "conformance.inspect.reclaim-test-run.full.probe"
	if !t.Run("completed profile", func(t *testing.T) {
		runProfile(realReporter{t: t}, context.Background(), conn, fakeInspect(conn), "reclaim-test-run", ProfileFull, driver.Capabilities{}, nil, nil, &Report{}, Suite{Driver: fakeDriver{conn: conn}})
	}) {
		t.Fatal("completed profile failed")
	}
	if _, err := conn.Admin().DescribeTopology(context.Background(), []string{destination}); !errors.Is(err, driver.ErrDestinationMissing) {
		t.Fatalf("DescribeTopology(%q) = %v, want ErrDestinationMissing", destination, err)
	}

	if _, err := conn.Admin().EnsureTopology(context.Background(), driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: destination}}}); err != nil {
		t.Fatalf("EnsureTopology: %v", err)
	}
	conn.events = nil
	consumer := &fakeConsumer{conn: conn, refuseStop: destination}
	producer := &fakeProducer{conn: conn, recordEvents: true}
	cleanupProfileErrors(context.Background(), conn, producer, consumer, destination)
	if got, want := strings.Join(conn.events, ","), "stop,release,purge,prune,producer-close"; got != want {
		t.Fatalf("teardown events = %s, want %s", got, want)
	}
	if _, err := conn.Admin().DescribeTopology(context.Background(), []string{destination}); !errors.Is(err, driver.ErrDestinationMissing) {
		t.Fatalf("DescribeTopology(%q) after refused stop = %v, want ErrDestinationMissing", destination, err)
	}
}

func TestProbeReclaimRetriesARefusedOrTransientPrune(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts fakeOptions
	}{
		{name: "refused", opts: fakeOptions{pruneRefusals: 2}},
		{name: "transient error", opts: fakeOptions{pruneTransientErrors: 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn := newFakeConn(tc.opts)
				dest := "conformance.inspect." + strings.ReplaceAll(tc.name, " ", "-") + ".probe"
				if _, err := conn.Admin().EnsureTopology(context.Background(), driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest}}}); err != nil {
					t.Fatalf("EnsureTopology: %v", err)
				}
				if errs := cleanupProfileErrors(context.Background(), conn, &fakeProducer{conn: conn, recordEvents: true}, nil, dest); len(errs) != 0 {
					t.Fatalf("cleanup errors = %v, want none", errs)
				}
				if conn.pruneCalls != 3 {
					t.Fatalf("Prune calls = %d, want 3", conn.pruneCalls)
				}
				if _, err := conn.Admin().DescribeTopology(context.Background(), []string{dest}); !errors.Is(err, driver.ErrDestinationMissing) {
					t.Fatalf("DescribeTopology(%q) = %v, want ErrDestinationMissing", dest, err)
				}
			})
		})
	}
}

func TestProbeReclaimReportsAPermanentPruneError(t *testing.T) {
	conn := newFakeConn(fakeOptions{prunePermanentError: true})
	const dest = "conformance.inspect.permanent.probe"
	if _, err := conn.Admin().EnsureTopology(context.Background(), driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest}}}); err != nil {
		t.Fatalf("EnsureTopology: %v", err)
	}
	errs := cleanupProfileErrors(context.Background(), conn, nil, nil, dest)
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), dest) || conn.pruneCalls != 1 {
		t.Fatalf("errs=%v calls=%d", errs, conn.pruneCalls)
	}
	var classified *driver.Error
	if !errors.As(errs[0], &classified) || classified.Kind() == driver.KindTransient {
		t.Fatalf("cleanup error = %v, want non-retryable driver error", errs[0])
	}
}

type probeRetryBudgetContext struct {
	context.Context
	loopDeadline *time.Time
	deadline     time.Time
	calls        int
}

func (c *probeRetryBudgetContext) Deadline() (time.Time, bool) {
	if c.calls == 0 {
		// The first Deadline call comes from the retry budget's WithTimeout, so this
		// is the end of that budget plus a margin of one retry delay.
		*c.loopDeadline = realNow().Add(pruneRetryBudget + pruneRetryDelay)
	}
	c.calls++
	return c.deadline, true
}

func TestInspectProbeTeardownReportsAnUnreclaimedDestination(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := newFakeConn(fakeOptions{pruneForever: true})
		const dest = "conformance.inspect.unreclaimed.probe"
		if _, err := conn.Admin().EnsureTopology(context.Background(), driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest}}}); err != nil {
			t.Fatalf("EnsureTopology: %v", err)
		}
		var loopDeadline time.Time
		ctx := &probeRetryBudgetContext{Context: context.Background(), loopDeadline: &loopDeadline, deadline: realNow().Add(24 * time.Hour)}
		start := realNow()
		errs := cleanupProfileErrors(ctx, conn, nil, nil, dest)
		if len(errs) != 1 || !strings.Contains(errs[0].Error(), "retry budget exhausted") || !strings.Contains(errs[0].Error(), "after 5 attempts") {
			t.Fatalf("cleanup errors = %v", errs)
		}
		if conn.pruneCalls != 5 || len(conn.pruneDeadlines) != 5 {
			t.Fatalf("pruneCalls=%d deadlines=%d", conn.pruneCalls, len(conn.pruneDeadlines))
		}
		if final := conn.pruneDeadlines[len(conn.pruneDeadlines)-1]; !final.After(loopDeadline) {
			t.Fatalf("final deadline %s not after loop deadline %s", final, loopDeadline)
		}
		if elapsed := realNow().Sub(start); elapsed > pruneRetryBudget+pruneAttemptTimeout+pruneRetryDelay {
			t.Fatalf("elapsed = %s exceeded budget", elapsed)
		}
	})
}

func TestInspectProbeTeardownSurvivesARefusedStop(t *testing.T) {
	conn := newFakeConn(fakeOptions{})
	const dest = "conformance.inspect.refused-stop.probe"
	conn.queues[dest] = []fakeMessage{{message: driver.OutboundMessage{Body: []byte("unsettled")}}}
	consumer := &fakeConsumer{conn: conn, refuseStop: dest}
	producer := &fakeProducer{conn: conn, recordEvents: true}
	errs := cleanupProfileErrors(context.Background(), conn, producer, consumer, dest)
	if len(errs) != 1 || !errors.Is(errs[0], driver.ErrResourcesOutstanding) || !strings.Contains(errs[0].Error(), "stop profile consumer") {
		t.Fatalf("cleanup errors = %v", errs)
	}
	if got, want := strings.Join(conn.events, ","), "stop,release,purge,prune,producer-close"; got != want {
		t.Fatalf("teardown events = %s, want %s", got, want)
	}
	if _, err := conn.Admin().DescribeTopology(context.Background(), []string{dest}); !errors.Is(err, driver.ErrDestinationMissing) {
		t.Fatalf("DescribeTopology(%q) = %v, want ErrDestinationMissing", dest, err)
	}
}
