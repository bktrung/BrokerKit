package conformance

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

func TestRunFailurePathsInProcess(t *testing.T) {
	okCheck := func(name string) groupRunner {
		return func(g *groupContext) { g.Check(name, func(*testing.T) {}) }
	}
	for _, tc := range []struct {
		name      string
		entries   []manifestEntry
		runners   map[string]groupRunner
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
			entries: []manifestEntry{{name: "publish", declared: 2}},
			runners: map[string]groupRunner{"publish": okCheck("one")},
			wantAll: []string{"ran 1 checks; manifest declares 2"},
		},
		{
			name:    "long group",
			entries: []manifestEntry{{name: "publish", declared: 1}},
			runners: map[string]groupRunner{"publish": func(g *groupContext) {
				g.Check("declared", func(*testing.T) {})
				g.Check("undeclared", func(*testing.T) {})
			}},
			wantAll: []string{"ran 2 checks; manifest declares 1"},
		},
		{
			name:    "two failed groups",
			entries: []manifestEntry{{name: "publish", declared: 1}, {name: "consume", declared: 1}},
			runners: map[string]groupRunner{"publish": okCheck("pub"), "consume": okCheck("con")},
			failWhen: func(n string) bool {
				return strings.HasSuffix(n, "/publish") || strings.HasSuffix(n, "/consume")
			},
			wantAll: []string{"conformance group publish failed", "conformance group consume failed"},
		},
		{
			name:     "profile failure continues to strict",
			entries:  []manifestEntry{{name: "publish", declared: 1}},
			runners:  map[string]groupRunner{"publish": okCheck("check")},
			failWhen: func(n string) bool { return n == "full/publish" },
			wantSub:  "strict",
		},
		{
			name:    "profile setup failure continues to strict",
			entries: []manifestEntry{{name: "publish", declared: 1}},
			runners: map[string]groupRunner{"publish": okCheck("check")},
			driver:  fakeDriver{opts: fakeOptions{failFullProfileSetup: true}},
			wantSub: "strict",
		},
		{
			name:    "vector diff emits report",
			entries: []manifestEntry{{name: "publish", declared: 1}},
			runners: map[string]groupRunner{"publish": func(g *groupContext) {
				g.Check("diff", func(*testing.T) { g.vector.add(BehaviorEvent{ID: "profile", Outcome: g.profile.String()}) })
			}},
			wantAll: []string{"full and strict behavior vectors differ", "conformance report:"},
		},
		{
			name:     "validates count after failed group",
			entries:  []manifestEntry{{name: "publish", declared: 2}},
			runners:  map[string]groupRunner{"publish": okCheck("short")},
			failWhen: func(n string) bool { return strings.HasSuffix(n, "/publish") },
			wantAll:  []string{`conformance group "publish" ran 1 checks; manifest declares 2`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.runners != nil {
				useOnlyGroups(t, tc.entries, tc.runners)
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
	switch mode {
	case "duplicate-group":
		useOnlyGroups(t, []manifestEntry{{name: "publish", declared: 2}}, map[string]groupRunner{
			"publish": func(g *groupContext) {
				g.Check("same", func(*testing.T) {})
				g.Check("same", func(*testing.T) {})
			},
		})
	case "unrecorded-group":
		useOnlyGroups(t, []manifestEntry{{name: "publish", declared: 1}}, map[string]groupRunner{
			"publish": func(g *groupContext) {
				g.Check("unrecorded skip", func(ct *testing.T) { ct.Skip("fixture pending") })
			},
		})
	default:
		t.Fatalf("unknown mode %q", mode)
	}
	Run(t, Suite{Driver: fakeDriver{}, NewInspector: fakeInspector})
	t.Fatal("Run returned after expected failure")
}

func TestRunUsesOneConnectionAndInspector(t *testing.T) {
	useOnlyGroups(t, nil, map[string]groupRunner{})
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

func TestTrackedAdminRecordsMaintenanceDestinations(t *testing.T) {
	raw := newFakeConn(fakeOptions{})
	raw.queues["tracked.prune.a"] = nil
	raw.queues["tracked.prune.b"] = nil
	tracked := newTrackedConn(raw)
	admin, ok := tracked.Admin().(driver.Maintenance)
	if !ok {
		t.Fatal("tracked admin does not expose driver.Maintenance")
	}
	if _, err := admin.Purge(context.Background(), "tracked.purge"); err != nil {
		t.Fatalf("Purge: %v", err)
	}
	results, err := admin.Prune(context.Background(), []string{"tracked.prune.a", "tracked.prune.b"})
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	for _, result := range results {
		if !result.Deleted {
			t.Fatalf("Prune(%q) = %+v, want deleted", result.Name, result)
		}
	}
	tracked.mu.Lock()
	defer tracked.mu.Unlock()
	for _, name := range []string{"tracked.purge", "tracked.prune.a", "tracked.prune.b"} {
		if _, ok := tracked.touched[name]; !ok {
			t.Fatalf("tracked destinations = %v, missing %q", tracked.touched, name)
		}
	}
}

func TestMaintenanceLessDriverSkipsMaintenanceChecksLoudly(t *testing.T) {
	useOnlyGroups(t, []manifestEntry{{name: "topology", declared: 19}}, map[string]groupRunner{"topology": runTopology})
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

func TestInspectorAndManifestValidation(t *testing.T) {
	if err := validateInspectorDelta(BrokerView{}, BrokerView{}, BrokerView{}, BrokerView{}, 2); err == nil {
		t.Fatal("zero inspector passed self-check")
	}
	if err := validateInspectorFactory(nil, errors.New("admin unavailable")); err == nil || !strings.Contains(err.Error(), "admin unavailable") {
		t.Fatalf("factory error = %v", err)
	}
	for _, tc := range []struct {
		observed int
		wantErr  bool
	}{{13, true}, {14, false}, {15, true}} {
		if err := validateGroupCount("publish", 14, tc.observed); (err != nil) != tc.wantErr {
			t.Fatalf("validateGroupCount(%d) err=%v wantErr=%t", tc.observed, err, tc.wantErr)
		}
	}
	if !runCheck(t, "skipped", func(ct *testing.T) { ct.Skip("fixture pending") }) {
		t.Fatal("skipped check was not detected")
	}
	group := &groupContext{t: t, skips: make(map[string]string)}
	group.Check("fixture-gated", func(ct *testing.T) { group.Skip(ct, "fixture-gated", "deadline fixture unavailable") })
	if group.checks != 1 || group.skips["fixture-gated"] != "deadline fixture unavailable" {
		t.Fatalf("checks=%d skips=%#v", group.checks, group.skips)
	}
	manifest := []manifestEntry{{name: "publish", declared: 1}}
	runner := groupRunner(func(*groupContext) {})
	for _, err := range []error{
		validateManifestState(manifest, nil, map[string]groupRunner{}),
		validateManifestState(manifest, []string{"publish"}, map[string]groupRunner{"publish": runner}),
		validateManifestState(manifest, []string{"missing"}, map[string]groupRunner{}),
	} {
		if err == nil {
			t.Fatal("expected manifest validation error")
		}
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
		Pending:      []string{"publish"},
	}
	var jsonOut, mdOut bytes.Buffer
	if err := report.WriteJSON(&jsonOut); err != nil || !strings.Contains(jsonOut.String(), "NativeDelay") {
		t.Fatalf("WriteJSON err=%v out=%s", err, jsonOut.String())
	}
	if err := report.WriteMarkdown(&mdOut); err != nil || !strings.Contains(mdOut.String(), "Pending groups") {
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
		{"unclassified", errors.New("partition assignment revoked"), false},
		{"transient", &driver.Error{Driver: "test", Op: "ack", K: driver.KindTransient, Err: errors.New("partition assignment revoked")}, false},
		{"fatal unrelated", &driver.Error{Driver: "test", Op: "ack", K: driver.KindFatal, Err: errors.New("broker unavailable")}, false},
		{"fatal revoked", &driver.Error{Driver: "test", Op: "ack", K: driver.KindFatal, Err: errors.New("PARTITION ASSIGNMENT REVOKED")}, true},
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

type stalledDeadlineFixture struct{ now time.Time }

func (*stalledDeadlineFixture) Consumer(context.Context, time.Duration, driver.ConsumerConfig) (driver.Consumer, error) {
	return nil, errors.New("stalled deadline fixture has no consumers")
}
func (f *stalledDeadlineFixture) Now() time.Time { return f.now }
func (*stalledDeadlineFixture) Advance(time.Duration) {
}

func TestReceiveBeforeWaitsForTheDeliveryAfterAFixtureClockStall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		group := &groupContext{t: t, ctx: context.Background(), deadline: &stalledDeadlineFixture{now: realNow()}}
		consumer := &fakeConsumer{messages: make(chan driver.InboundMessage, 1), errs: make(chan error, 1)}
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
	useOnlyGroups(t, []manifestEntry{{name: "failure", declared: 23}}, map[string]groupRunner{"failure": runFailure})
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
