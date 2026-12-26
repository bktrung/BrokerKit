package conformance

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

func reclaimGroup(name string) manifestEntry {
	return manifestEntry{name: "reclaim", declared: 1, run: func(group *groupContext) {
		group.Check("a check creates a destination and leaves it to the run", func(t *testing.T) {
			mustPublish(t, group, openProducer(t, group, group.dest(name)), group.dest(name), []byte("reclaim")...)
		})
	}}
}

// TestRunReportsADestinationTheReclaimDidNotDelete uses a driver that reports a delete
// and keeps the destination. The reclaim's own account cannot see that; only a read
// taken after it can.
func TestRunReportsADestinationTheReclaimDidNotDelete(t *testing.T) {
	useOnlyGroups(t, reclaimGroup("reclaim.survivor"))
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
	useOnlyGroups(t, reclaimGroup("reclaim.read-failure"))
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

// TestRunKeepsADestinationTheFixtureCarriedBeforeIt covers a fixture with history. The
// seeded name shares its first component with the run's own, and the connection answers
// a scoped scan, so only the missing run id keeps it out of the reclaim.
func TestRunKeepsADestinationTheFixtureCarriedBeforeIt(t *testing.T) {
	useOnlyGroups(t, reclaimGroup("reclaim.fresh"))
	const seeded = "reclaim.seeded.history"
	conn := newFakeConn(fakeOptions{scanOrphans: true})
	conn.queues[seeded] = nil
	Run(t, Suite{Driver: fakeDriver{conn: conn}, NewInspector: fakeInspector})
	if remaining := slices.Sorted(maps.Keys(conn.queues)); !slices.Equal(remaining, []string{seeded}) {
		t.Fatalf("broker holds %v after run, want only %q", remaining, seeded)
	}
}

// TestRunReclaimsItsDestinationsAndThenLooksForSurvivors also pins the order. A survivor read registered as
// a second cleanup would run first under LIFO and report every destination the reclaim
// is about to delete.
func TestRunReclaimsItsDestinationsAndThenLooksForSurvivors(t *testing.T) {
	useOnlyGroups(t, reclaimGroup("reclaim.order"))
	conn := newFakeConn(fakeOptions{})
	Run(t, Suite{Driver: fakeDriver{conn: conn}, NewInspector: fakeInspector})
	if len(conn.queues) != 0 {
		t.Fatalf("broker holds %d destinations after run: %v", len(conn.queues), slices.Sorted(maps.Keys(conn.queues)))
	}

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
	// One read per profile: a survivor check that read nothing would pass the loop below.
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

func TestRunFailurePathsInProcess(t *testing.T) {
	okCheck := func(name string) func(*groupContext) {
		return func(g *groupContext) { g.Check(name, func(*testing.T) {}) }
	}
	for _, tc := range []struct {
		name      string
		entries   []manifestEntry
		driver    driver.Driver
		inspector InspectorFactory
		failWhen  func(string) bool
		wantAll   []string
		wantSub   string
	}{
		{
			name:   "zero inspector",
			driver: fakeDriver{},
			inspector: func(driver.Conn) (Inspect, error) {
				return func(context.Context, string) (BrokerView, error) { return BrokerView{}, nil }, nil
			},
			wantAll: []string{"ready delta"},
		},
		{
			name:      "factory error",
			driver:    fakeDriver{},
			inspector: func(driver.Conn) (Inspect, error) { return nil, errors.New("admin unavailable") },
			wantAll:   []string{"admin unavailable"},
		},
		{
			name:    "short group",
			entries: []manifestEntry{{name: "publish", declared: 2, run: okCheck("one")}},
			wantAll: []string{"ran 1 checks; manifest declares 2"},
		},
		{
			name: "long group",
			entries: []manifestEntry{{name: "publish", declared: 1, run: func(g *groupContext) {
				g.Check("declared", func(*testing.T) {})
				g.Check("undeclared", func(*testing.T) {})
			}}},
			wantAll: []string{"ran 2 checks; manifest declares 1"},
		},
		{
			name:    "two failed groups",
			entries: []manifestEntry{{name: "publish", declared: 1, run: okCheck("pub")}, {name: "consume", declared: 1, run: okCheck("con")}},
			failWhen: func(n string) bool {
				return strings.HasSuffix(n, "/publish") || strings.HasSuffix(n, "/consume")
			},
			wantAll: []string{"conformance group publish failed", "conformance group consume failed"},
		},
		{
			name:     "profile failure continues to strict",
			entries:  []manifestEntry{{name: "publish", declared: 1, run: okCheck("check")}},
			failWhen: func(n string) bool { return n == "full/publish" },
			wantSub:  "strict",
		},
		{
			name:    "profile setup failure continues to strict",
			entries: []manifestEntry{{name: "publish", declared: 1, run: okCheck("check")}},
			driver:  fakeDriver{opts: fakeOptions{failFullProfileSetup: true}},
			wantSub: "strict",
		},
		{
			name: "vector diff emits report",
			entries: []manifestEntry{{name: "publish", declared: 1, run: func(g *groupContext) {
				g.Check("diff", func(*testing.T) { g.record(BehaviorEvent{ID: "profile", Outcome: g.profile.String()}) })
			}}},
			wantAll: []string{"full and strict behavior vectors differ", "conformance report:"},
		},
		{
			name:     "validates count after failed group",
			entries:  []manifestEntry{{name: "publish", declared: 2, run: okCheck("short")}},
			failWhen: func(n string) bool { return strings.HasSuffix(n, "/publish") },
			wantAll:  []string{`conformance group "publish" ran 1 checks; manifest declares 2`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.entries != nil {
				useOnlyGroups(t, tc.entries...)
			}
			drv, insp := tc.driver, tc.inspector
			if drv == nil {
				drv = fakeDriver{}
			}
			if insp == nil {
				insp = fakeInspector
			}
			_, out, failed, rec := runCapturing(t, Suite{Driver: drv, NewInspector: insp}, tc.failWhen)
			if !failed {
				t.Fatalf("unexpected pass; output:\n%s", out)
			}
			for _, want := range tc.wantAll {
				if !strings.Contains(out, want) {
					t.Fatalf("output omitted %q:\n%s", want, out)
				}
			}
			if tc.wantSub != "" && !rec.sawSubtest(tc.wantSub) {
				t.Fatalf("subtest %q did not run; output:\n%s", tc.wantSub, out)
			}
		})
	}
}

// duplicate-group and unrecorded-group fail inside manifest.go via g.t.Errorf
// (concrete *testing.T), so they run in a child test process.
func TestManifestGroupCheckRejections(t *testing.T) {
	for _, tc := range []struct{ mode, want string }{
		{mode: "duplicate-group", want: "duplicate check name"},
		{mode: "unrecorded-group", want: "skipped without an explicit fixture record"},
		{mode: "failed-holding-delivery", want: "destinations left behind: 0"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=TestManifestFailureHelper", "-test.v") //nolint:gosec // intentional test binary self-exec for manifest.go *testing.T failure.
			cmd.Env = append(os.Environ(), "CONFORMANCE_MANIFEST_FAIL="+tc.mode)
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("Run unexpectedly passed for %s:\n%s", tc.mode, out)
			}
			if !strings.Contains(string(out), tc.want) {
				t.Fatalf("output for %s omitted %q:\n%s", tc.mode, tc.want, out)
			}
		})
	}
}

func TestManifestFailureHelper(t *testing.T) {
	mode := os.Getenv("CONFORMANCE_MANIFEST_FAIL")
	if mode == "" {
		return
	}
	conn := newFakeConn(fakeOptions{})
	switch mode {
	// The unsettled delivery makes Stop refuse, and a consumer left attached makes
	// the broker refuse to delete the destination.
	case "failed-holding-delivery":
		useOnlyGroups(t, manifestEntry{name: "consume", declared: 1, run: func(g *groupContext) {
			g.Check("fails while it holds a delivery", func(t *testing.T) {
				producer, consumer := openPair(t, g, g.dest("consume.held"), 1)
				mustPublish(t, g, producer, g.dest("consume.held"), []byte("held")...)
				receiveMessage(t, g, consumer)
				t.Fatal("deliberate check failure")
			})
		}})
		t.Cleanup(func() { t.Logf("destinations left behind: %d", len(conn.queues)) })
	case "duplicate-group":
		useOnlyGroups(t, manifestEntry{name: "publish", declared: 2, run: func(g *groupContext) {
			g.Check("same", func(*testing.T) {})
			g.Check("same", func(*testing.T) {})
		}})
	case "unrecorded-group":
		useOnlyGroups(t, manifestEntry{name: "publish", declared: 1, run: func(g *groupContext) {
			g.Check("unrecorded skip", func(ct *testing.T) { ct.Skip("fixture pending") })
		}})
	default:
		t.Fatalf("unknown mode %q", mode)
	}
	Run(t, Suite{Driver: fakeDriver{conn: conn}, NewInspector: fakeInspector})
	t.Fatal("Run returned after expected failure")
}

func TestRunUsesOneConnectionAndInspector(t *testing.T) {
	useOnlyGroups(t)
	opens, inspectors := 0, 0
	report := Run(t, Suite{
		Driver: fakeDriver{opts: fakeOptions{opens: &opens}},
		NewInspector: func(conn driver.Conn) (Inspect, error) {
			inspectors++
			return fakeInspector(conn)
		},
	})
	if opens != 1 || inspectors != 1 || len(report.Profiles) != 2 {
		t.Fatalf("opens=%d inspectors=%d profiles=%d; want 1, 1, 2", opens, inspectors, len(report.Profiles))
	}
}

func TestMaintenanceLessDriverSkipsMaintenanceChecksLoudly(t *testing.T) {
	useOnlyGroups(t, manifestEntry{name: "topology", declared: 19, run: runTopology})
	report := Run(t, Suite{
		Driver:       fakeDriver{opts: fakeOptions{name: "no-maintenance", noMaintenance: true, scanOrphans: true}},
		NewInspector: fakeInspector,
	})
	if len(report.Profiles) != 2 {
		t.Fatalf("profiles = %d, want 2", len(report.Profiles))
	}
	for _, profile := range report.Profiles {
		group := profile.Groups[0]
		if group.Name != "topology" || group.Declared != 19 || group.Observed != 19 || group.Status != "passed-with-skips" {
			t.Fatalf("%s topology result = %+v", profile.Profile, group)
		}
		if len(group.Skipped) != 6 {
			t.Fatalf("%s skipped %d checks, want 6", profile.Profile, len(group.Skipped))
		}
		for _, skipped := range group.Skipped {
			if !strings.Contains(skipped.Reason, "driver.Maintenance") {
				t.Fatalf("%s unexpected skip %q reason = %q, want driver.Maintenance", profile.Profile, skipped.Name, skipped.Reason)
			}
		}
		if len(profile.Vector) != 13 {
			t.Fatalf("%s vector = %+v, want 13 non-maintenance events", profile.Profile, profile.Vector)
		}
	}
}

func TestManifestEntriesAreUniqueAndRunnable(t *testing.T) {
	names := make(map[string]bool)
	for _, entry := range groupManifest {
		if entry.run == nil || entry.declared == 0 || names[entry.name] {
			t.Fatalf("manifest entry %q must be unique and have a runner and checks", entry.name)
		}
		names[entry.name] = true
	}
}

func TestBehaviorVectorDiffAndReportArchive(t *testing.T) {
	want := BehaviorVector{
		{ID: "first", Outcome: "ack", AttemptCount: 1, FinalDestination: "main"},
		{ID: "second", Outcome: "ack", AttemptCount: 1, FinalDestination: "main"},
	}
	if diff := want.Diff(BehaviorVector{want[1], want[0]}); diff == "" {
		t.Fatal("reordered behavior vector compared equal")
	}
	report := Report{
		Driver:       "inmem",
		Profiles:     []ProfileReport{{Profile: ProfileFull}},
		Capabilities: []CapabilityResult{{Profile: ProfileFull, Capability: "NativeDelay", Declared: "true", Status: "passed", Evidence: "native"}},
	}
	var jsonOut, mdOut bytes.Buffer
	if err := report.WriteJSON(&jsonOut); err != nil || !strings.Contains(jsonOut.String(), "NativeDelay") {
		t.Fatalf("WriteJSON err=%v out=%s", err, jsonOut.String())
	}
	if err := report.WriteMarkdown(&mdOut); err != nil || !strings.Contains(mdOut.String(), "NativeDelay") {
		t.Fatalf("WriteMarkdown err=%v out=%s", err, mdOut.String())
	}
}

func TestRunScopedPersistentGroups(t *testing.T) {
	collect := func(profile Profile, runID string) []driver.ConsumerConfig {
		conn := newFakeConn(fakeOptions{recordConsumerCfgs: true})
		group := &groupContext{
			t: t, ctx: context.Background(), conn: conn, inspect: fakeInspect(conn),
			profile: profile, checkNames: make(map[string]struct{}), skips: make(map[string]string), runID: runID,
			checkFilter: func(name string) bool {
				return name == "StartEarliest includes retained messages for a new group" ||
					name == "StartAt does not reposition an existing group"
			},
		}
		runConsume(group)
		return conn.consumerConfigs
	}
	p1, p2, p3 := collect(ProfileFull, "run-alpha"), collect(ProfileFull, "run-beta"), collect(ProfileStrictPortability, "run-alpha")
	if len(p1) != 3 || len(p2) != 3 || len(p3) != 3 {
		t.Fatalf("config counts = %d, %d, %d; want 3 each", len(p1), len(p2), len(p3))
	}
	if !strings.Contains(p1[0].Group, "run-alpha") || !strings.Contains(p2[0].Group, "run-beta") || p1[0].Group == p2[0].Group {
		t.Fatalf("StartEarliest groups = %q, %q", p1[0].Group, p2[0].Group)
	}
	if p1[1].Group != p1[2].Group || p2[1].Group != p2[2].Group || p3[1].Group != p3[2].Group {
		t.Fatal("StartAt consumers within a check used different groups")
	}
	if !strings.Contains(p1[1].Group, "run-alpha") || !strings.Contains(p2[1].Group, "run-beta") || p1[1].Group == p2[1].Group {
		t.Fatalf("StartAt groups = %q, %q", p1[1].Group, p2[1].Group)
	}
	if p1[0].Group == p3[0].Group || p1[1].Group == p3[1].Group {
		t.Fatal("full and strict profiles shared consumer groups")
	}
}

func TestIsRevokedSettlementError(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"unclassified", driver.ErrDeliveryLost, false},
		{"transient", &driver.Error{Driver: "test", Op: "ack", K: driver.KindTransient, Err: driver.ErrDeliveryLost}, false},
		{"fatal unrelated", &driver.Error{Driver: "test", Op: "ack", K: driver.KindFatal, Err: errors.New("broker unavailable")}, false},
		{"fatal revoked", &driver.Error{Driver: "test", Op: "ack", K: driver.KindFatal, Err: fmt.Errorf("partition moved: %w", driver.ErrDeliveryLost)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRevokedSettlementError(tc.err); got != tc.want {
				t.Fatalf("isRevokedSettlementError(%v) = %t, want %t", tc.err, got, tc.want)
			}
		})
	}
}

func TestWaitForRebalanceAssignmentError(t *testing.T) {
	unexpected := &driver.Error{Driver: "test", Op: "consume", K: driver.KindFatal, Err: errors.New("broker unavailable")}
	for _, tc := range []struct {
		name      string
		setup     func() (context.Context, <-chan error)
		wantText  string
		wantCause error
	}{
		{"notification", func() (context.Context, <-chan error) {
			ch := make(chan error, 1)
			ch <- &driver.Error{Driver: "test", Op: "consume", K: driver.KindNotification, Err: errors.New("assignment")}
			return context.Background(), ch
		}, "", nil},
		{"closed", func() (context.Context, <-chan error) {
			ch := make(chan error)
			close(ch)
			return context.Background(), ch
		}, "Errors channel closed", nil},
		{"nil", func() (context.Context, <-chan error) {
			ch := make(chan error, 1)
			ch <- nil
			return context.Background(), ch
		}, "nil error", nil},
		{"unexpected", func() (context.Context, <-chan error) {
			ch := make(chan error, 1)
			ch <- unexpected
			return context.Background(), ch
		}, "broker unavailable", unexpected},
		{"cancelled", func() (context.Context, <-chan error) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx, make(chan error)
		}, "timed out", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, errs := tc.setup()
			err := waitForRebalanceAssignmentError(ctx, errs)
			if tc.wantText == "" {
				if err != nil {
					t.Fatalf("got %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantText) || (tc.wantCause != nil && !errors.Is(err, tc.wantCause)) {
				t.Fatalf("got %v, want text %q cause %v", err, tc.wantText, tc.wantCause)
			}
		})
	}
}

// stalledDeadlineFixture is a DeadlineFixture whose clock stands still, which is what a
// descheduled check sees from the fixture while wall time keeps moving.
type stalledDeadlineFixture struct{ now time.Time }

func (*stalledDeadlineFixture) Consumer(context.Context, time.Duration, driver.ConsumerConfig) (driver.Consumer, error) {
	return nil, errors.New("stalled deadline fixture has no consumers")
}
func (f *stalledDeadlineFixture) Now() time.Time { return f.now }
func (*stalledDeadlineFixture) Advance(time.Duration) {
}

// TestReceiveBeforeWaitsForTheDeliveryAfterAFixtureClockStall reproduces a deferred
// timing failure in which nothing is late: a long deschedule spends the whole deferred
// budget in wall time while the fixture clock stands still. A fixture deadline must
// wait for the harness's delivery budget, not for the remainder of that instant.
func TestReceiveBeforeWaitsForTheDeliveryAfterAFixtureClockStall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		group := &groupContext{t: t, ctx: context.Background(), deadline: &stalledDeadlineFixture{now: realNow()}}
		consumer := &fakeConsumer{messages: make(chan driver.InboundMessage, 1), errs: make(chan error, 1)}
		// Lets the delivery goroutine end when the receive fails, so a failing run does
		// not leave the bubble with a goroutine still waiting.
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		go func() {
			timer := time.NewTimer(deferredLateBound + waitInterval)
			defer timer.Stop()
			select {
			case <-release:
			case <-timer.C:
				consumer.messages <- driver.InboundMessage{Body: []byte("released")}
			}
		}()
		deadline := group.deadline.Now().Add(deferredLateBound)
		// The deschedule: wall time passes after the deadline is computed and before the
		// wait starts, while the fixture clock stays put.
		time.Sleep(deferredLateBound)
		message := receiveBefore(t, group, consumer, deadline, "fixture delivery after a fixture clock stall")
		if string(message.Body) != "released" {
			t.Fatalf("body=%q, want released", message.Body)
		}
	})
}

type nonFaultFakeDriver struct{ fakeDriver }

func (d nonFaultFakeDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, &driver.Error{Driver: d.Name(), Op: "open", K: driver.KindTransient, Err: err}
	}
	conn, err := d.fakeDriver.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &nonFaultFakeConn{fakeConn: conn.(*fakeConn)}, nil
}

type nonFaultFakeConn struct {
	*fakeConn
	openProducers int
}

func (c *nonFaultFakeConn) Ping(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return &driver.Error{Driver: c.opts.name, Op: "ping", K: driver.KindTransient, Err: err}
	}
	return c.fakeConn.Ping(ctx)
}

func (c *nonFaultFakeConn) Producer(ctx context.Context, cfg driver.ProducerConfig) (driver.Producer, error) {
	p, err := c.fakeConn.Producer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.openProducers++
	c.mu.Unlock()
	return &nonFaultFakeProducer{Producer: p, conn: c}, nil
}

func (c *nonFaultFakeConn) Close(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return &driver.Error{Driver: c.opts.name, Op: "close", K: driver.KindTransient, Err: err}
	}
	c.mu.Lock()
	open := c.openProducers
	c.mu.Unlock()
	if open > 0 {
		return driver.ErrResourcesOutstanding
	}
	return c.fakeConn.Close(ctx)
}

type nonFaultFakeProducer struct {
	driver.Producer
	conn   *nonFaultFakeConn
	closed bool
}

func (p *nonFaultFakeProducer) Close(ctx context.Context) error {
	err := p.Producer.Close(ctx)
	if err == nil && !p.closed {
		p.closed = true
		p.conn.mu.Lock()
		p.conn.openProducers--
		p.conn.mu.Unlock()
	}
	return err
}

func TestFaultInjectorLessDriverRunsNonFaultChecks(t *testing.T) {
	useOnlyGroups(t, manifestEntry{name: "failure", declared: 23, run: runFailure})
	report := Run(t, Suite{
		Driver:       nonFaultFakeDriver{fakeDriver: fakeDriver{opts: fakeOptions{name: "no-fault-injector"}}},
		NewInspector: func(raw driver.Conn) (Inspect, error) { return fakeInspect(raw.(*nonFaultFakeConn).fakeConn), nil },
	})
	if len(report.Profiles) != 2 {
		t.Fatalf("profiles = %d, want 2", len(report.Profiles))
	}
	for _, profile := range report.Profiles {
		group := profile.Groups[0]
		if group.Name != "failure" || group.Declared != 23 || group.Observed != 23 || group.Status != "passed-with-skips" {
			t.Fatalf("%s failure result = %+v", profile.Profile, group)
		}
		if len(group.Skipped) != 19 {
			t.Fatalf("%s skipped %d checks, want 19 fault-injecting checks", profile.Profile, len(group.Skipped))
		}
		for _, skipped := range group.Skipped {
			if !strings.Contains(skipped.Reason, "fault injector") {
				t.Fatalf("%s skip %q reason = %q, want fault injector", profile.Profile, skipped.Name, skipped.Reason)
			}
		}
		if len(profile.Vector) != 4 {
			t.Fatalf("%s vector = %+v, want 4 non-fault events", profile.Profile, profile.Vector)
		}
	}
}

func TestDestinationNamesCarryTheRun(t *testing.T) {
	first := &groupContext{profile: ProfileFull, runID: "run-one"}
	second := &groupContext{profile: ProfileFull, runID: "run-two"}
	if a, b := first.dest("topology.create"), second.dest("topology.create"); a == b || !strings.Contains(a, "run-one") || !strings.Contains(b, "run-two") {
		t.Fatalf("scoped names = %q and %q", a, b)
	}
	if scope, dest := first.dest("topology.orphan."), first.dest("topology.orphan.low"); !strings.HasPrefix(dest, scope) || !strings.HasSuffix(scope, ".") {
		t.Fatalf("scope %q does not cover destination %q", scope, dest)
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
