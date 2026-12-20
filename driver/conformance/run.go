package conformance

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

func newRunID() (string, error) {
	var raw [16]byte
	if _, err := cryptorand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

const (
	pruneRetryAttempts  = 100
	pruneRetryDelay     = 200 * time.Millisecond
	pruneRetryBudget    = 10 * time.Second
	pruneAttemptTimeout = 2 * time.Second
)

func realTimer(duration time.Duration) *time.Timer {
	return time.NewTimer(duration)
}

// deliveryCeiling caps unsettled deliveries on one destination for a driver
// that declares both ScalingPartitionBound and OrderedByKey (where key count
// bounds partition count). Other drivers keep want unchanged.
func deliveryCeiling(capabilities driver.Capabilities, partitions, want int) int {
	if capabilities.OrderedByKey && capabilities.ConsumerScaling == driver.ScalingPartitionBound {
		return min(want, partitions)
	}
	return want
}

type testReporter interface {
	Helper()
	Fatalf(format string, args ...any)
	Fatal(args ...any)
	Errorf(format string, args ...any)
	Error(args ...any)
	Logf(format string, args ...any)
	Cleanup(func())
	runSubtest(name string, fn func(testReporter)) bool
	testingT() *testing.T
}

type realReporter struct{ t *testing.T }

func (r realReporter) Helper()                           { r.t.Helper() }
func (r realReporter) Fatalf(format string, args ...any) { r.t.Helper(); r.t.Fatalf(format, args...) }

func (r realReporter) Fatal(args ...any) { r.t.Helper(); r.t.Fatal(args...) }

func (r realReporter) Errorf(format string, args ...any) { r.t.Helper(); r.t.Errorf(format, args...) }

func (r realReporter) Error(args ...any) { r.t.Helper(); r.t.Error(args...) }

func (r realReporter) Logf(format string, args ...any) { r.t.Helper(); r.t.Logf(format, args...) }
func (r realReporter) Cleanup(fn func())               { r.t.Cleanup(fn) }
func (r realReporter) testingT() *testing.T            { return r.t }
func (r realReporter) runSubtest(n string, fn func(testReporter)) bool {
	return r.t.Run(n, func(sub *testing.T) { fn(realReporter{t: sub}) })
}

// Run opens one connection and runs the registered checks under the full and
// strict profiles described by suite. Suite.Driver and Suite.NewInspector are
// required. It returns the collected report, compares behavior vectors when
// both profiles complete, and reports check failures through t.
func Run(t *testing.T, suite Suite) Report {
	t.Helper()
	return runWith(realReporter{t: t}, suite)
}

func runWith(t testReporter, suite Suite) Report {
	t.Helper()
	if suite.Driver == nil {
		t.Fatalf("conformance: Driver is required")
	}
	if suite.NewInspector == nil {
		t.Fatalf("conformance: NewInspector is required")
	}
	if err := validateManifestState(groupManifest, pendingGroups, groupRunners); err != nil {
		t.Fatalf("conformance: invalid group manifest: %v", err)
	}

	ctx := context.Background()
	factoryCapabilities := suite.Driver.Capabilities()
	conn, err := suite.Driver.Open(ctx, suite.Config)
	if err != nil {
		t.Fatalf("conformance: open driver: %v", err)
	}
	defer func() {
		if err := conn.Close(ctx); err != nil {
			t.Errorf("conformance: close driver: %v", err)
		}
	}()

	inspect, err := suite.NewInspector(conn)
	if validationErr := validateInspectorFactory(inspect, err); validationErr != nil {
		t.Fatalf("conformance: NewInspector: %v", validationErr)
	}
	runID, err := newRunID()
	if err != nil {
		t.Fatalf("conformance: generate run id: %v", err)
	}
	var inject FaultInjector
	if suite.NewFaultInjector != nil {
		inject, err = suite.NewFaultInjector(conn)
		if err != nil {
			t.Fatalf("conformance: NewFaultInjector: %v", err)
		}
		if inject == nil {
			t.Fatal("conformance: NewFaultInjector returned nil")
		}
	}
	var deadline DeadlineFixture
	if suite.NewDeadlineFixture != nil {
		deadline, err = suite.NewDeadlineFixture(conn)
		if err != nil {
			t.Fatalf("conformance: NewDeadlineFixture: %v", err)
		}
		if deadline == nil {
			t.Fatal("conformance: NewDeadlineFixture returned nil")
		}
	}

	report := Report{
		Driver:  suite.Driver.Name(),
		Pending: append([]string(nil), pendingGroups...),
	}
	defer func() {
		if data, err := json.Marshal(report); err == nil {
			t.Logf("conformance report: %s", data)
		} else {
			t.Errorf("conformance: marshal report: %v", err)
		}
	}()
	profileReports := make([]ProfileReport, 0, 2)
	profilesRan := 0
	groupsRan := 0
	for _, profile := range []Profile{ProfileFull, ProfileStrictPortability} {
		var result ProfileReport
		profileStarted := false
		profileCompleted := false
		t.runSubtest(profile.String(), func(profileTest testReporter) {
			profileStarted = true
			result = runProfile(profileTest, ctx, conn, inspect, runID, profile, factoryCapabilities, inject, deadline, &report, suite.Driver, suite.Config, suite.NewFaultInjector)
			profileCompleted = true
		})
		if profileCompleted {
			profilesRan++
			groupsRan += len(result.Groups)
			profileReports = append(profileReports, result)
		} else if profileStarted {
			t.Logf("conformance: profile=%s did not complete; behavior vector comparison may be skipped", profile)
		} else {
			t.Logf("conformance: profile=%s filtered out", profile)
		}
	}
	report.Profiles = profileReports
	if len(groupRunners) != 0 && groupsRan == 0 {
		t.Logf("conformance: behavior vector comparison skipped: no groups completed")
		t.Fatalf("conformance: filtered run executed no groups")
	}
	if profilesRan == 2 {
		if diff := report.Profiles[0].Vector.Diff(report.Profiles[1].Vector); diff != "" {
			t.Fatalf("conformance: full and strict behavior vectors differ: %s", diff)
		}
	} else {
		t.Logf("conformance: behavior vector comparison skipped: %d of 2 profiles completed", profilesRan)
	}
	for _, pending := range report.Pending {
		t.Logf("conformance: pending group=%s", pending)
	}
	return report
}

func runProfile(
	t testReporter,
	ctx context.Context,
	conn driver.Conn,
	inspect Inspect,
	runID string,
	profile Profile,
	factoryCapabilities driver.Capabilities,
	inject FaultInjector,
	deadline DeadlineFixture,
	report *Report,
	drv driver.Driver,
	cfg driver.Config,
	injectFactory func(driver.Conn) (FaultInjector, error),
) ProfileReport {
	effective := effectiveCapabilities(conn.Capabilities(), profile)
	inspectScope := "conformance.inspect." + runID + "." + profile.String() + "."
	destination := inspectScope + "probe"
	var producer driver.Producer
	var consumer driver.Consumer
	messages := make([]driver.InboundMessage, 0, 2)
	t.Cleanup(func() {
		cleanupProfile(t, ctx, conn, producer, consumer, destination, messages...)
	})
	_, err := conn.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Destinations: []driver.DestinationSpec{{Name: destination}},
		Scope:        []string{inspectScope},
		Effective:    effective,
	})
	if err != nil {
		t.Fatalf("ensure topology: %v", err)
	}
	producer, err = conn.Producer(ctx, driver.ProducerConfig{
		Effective: effective,
	})
	if err != nil {
		t.Fatalf("create producer: %v", err)
	}
	before, err := inspect(ctx, destination)
	if err != nil {
		t.Fatalf("inspect baseline: %v", err)
	}
	// Partition-bound drivers cap unsettled deliveries per partition, and the
	// probe creates a destination by name alone (potentially one partition).
	n := 2
	if factoryCapabilities.ConsumerScaling == driver.ScalingPartitionBound {
		n = 1
	}
	for i := range n {
		if err := producer.Publish(ctx, driver.OutboundMessage{
			Destination: destination,
			Body:        []byte{byte(i)},
		}); err != nil {
			t.Fatalf("publish inspector probe %d: %v", i, err)
		}
	}
	afterPublish, err := inspect(ctx, destination)
	if err != nil {
		t.Fatalf("inspect after publish: %v", err)
	}

	consumer, err = conn.Consumer(ctx, driver.ConsumerConfig{
		Destinations: []string{destination},
		Prefetch:     n,
		Effective:    effective,
	})
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	for i := range n {
		receiveCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		select {
		case message := <-consumer.Messages():
			cancel()
			if message.Settle == nil {
				t.Fatalf("inspector probe message %d has nil settler", i)
			}
			messages = append(messages, message)
		case <-receiveCtx.Done():
			cancel()
			t.Fatalf("receive inspector probe %d: %v", i, receiveCtx.Err())
		}
	}
	afterReceive, err := inspect(ctx, destination)
	if err != nil {
		t.Fatalf("inspect after receive: %v", err)
	}
	for i := range messages {
		if err := messages[i].Settle.Ack(ctx); err != nil {
			t.Fatalf("settle inspector probe %d: %v", i, err)
		}
	}
	messages = messages[:0]
	afterSettle, err := inspect(ctx, destination)
	if err != nil {
		t.Fatalf("inspect after settle: %v", err)
	}
	if validationErr := validateInspectorDelta(before, afterPublish, afterReceive, afterSettle, n); validationErr != nil {
		t.Fatalf("Inspect self-check: %v", validationErr)
	}

	result := ProfileReport{Profile: profile, Vector: BehaviorVector{}, Groups: []GroupResult{}}
	profileFailed := false
	tracked := newTrackedConn(conn)
	// Registered before any check runs so reclaim and survivor verification run
	// on pass, fatal failure, or panic. Keep both inside one cleanup because
	// t.Cleanup is LIFO.
	t.Cleanup(func() {
		for _, err := range tracked.reclaimRun(ctx, runID) {
			t.Errorf("conformance %s profile reclaim: %v", profile, err)
		}
		survivors, err := tracked.unreclaimedDestinations(ctx, runID)
		if err != nil {
			t.Errorf("conformance %s profile reclaim verification: %v", profile, err)
		}
		if len(survivors) != 0 {
			t.Errorf("conformance %s profile left destinations behind: %s", profile, strings.Join(survivors, ", "))
		}
	})
	for _, entry := range groupManifest {
		runner, runnerExists := groupRunners[entry.name]
		if !runnerExists {
			continue
		}
		tracked.beginGroup()
		var groupResult *groupContext
		groupSkipped := false
		groupOK := t.runSubtest(entry.name, func(groupTest testReporter) {
			rawT := groupTest.testingT()
			if entry.name == "failure" && inject == nil {
				groupSkipped = true
				rawT.Skip("conformance failure fixture is not configured")
			}
			groupResult = &groupContext{
				t: rawT, ctx: ctx, conn: tracked, inspect: inspect,
				profile: profile, effective: effective, factoryCapabilities: factoryCapabilities, inject: inject, report: report,
				drv: drv, cfg: cfg, injectFactory: injectFactory,
				checkNames: make(map[string]struct{}),
				skips:      make(map[string]string), deadline: deadline,
				runID: runID,
			}
			runner(groupResult)
		})
		groupFailed := !groupOK
		if !groupOK {
			profileFailed = true
			t.Errorf("conformance group %s failed", entry.name)
			for _, cleanupErr := range tracked.cleanup(ctx) {
				profileFailed = true
				t.Errorf("conformance group %s cleanup: %v", entry.name, cleanupErr)
			}
		}
		if groupSkipped {
			result.Groups = append(result.Groups, GroupResult{Name: entry.name, Declared: entry.declared, Status: "skipped"})
			continue
		}
		if groupResult == nil {
			if groupFailed {
				result.Groups = append(result.Groups, GroupResult{Name: entry.name, Declared: entry.declared, Status: "failed"})
			}
			t.Logf("conformance: group=%s filtered out, count not validated", entry.name)
			continue
		}
		observed := groupResult.checks
		if err := validateGroupCount(entry.name, entry.declared, observed); err != nil {
			profileFailed = true
			groupFailed = true
			t.Error(err)
		}
		result.Vector = append(result.Vector, groupResult.vector...)
		status := "passed"
		if groupFailed {
			status = "failed"
		} else if len(groupResult.skips) != 0 {
			status = "passed-with-skips"
		}
		skipped := make([]CheckSkip, 0, len(groupResult.skips))
		for name, reason := range groupResult.skips {
			skipped = append(skipped, CheckSkip{Name: name, Reason: reason})
		}
		sort.Slice(skipped, func(i, j int) bool { return skipped[i].Name < skipped[j].Name })
		result.Groups = append(result.Groups, GroupResult{Name: entry.name, Declared: entry.declared, Observed: observed, Status: status, Skipped: skipped})
	}
	if profileFailed {
		t.Errorf("conformance: %s profile failed", profile)
	}
	return result
}

type trackedConn struct {
	driver.Conn
	mu        sync.Mutex
	producers map[*trackedProducer]struct{}
	consumers map[*trackedConsumer]struct{}
	touched   map[string]struct{} // current group destinations (for failed-group cleanup)
	created   map[string]struct{} // all profile destinations (for profile-exit reclaim)
}

func newTrackedConn(conn driver.Conn) *trackedConn {
	return &trackedConn{
		Conn:      conn,
		producers: make(map[*trackedProducer]struct{}),
		consumers: make(map[*trackedConsumer]struct{}),
		touched:   make(map[string]struct{}),
		created:   make(map[string]struct{}),
	}
}

func (c *trackedConn) beginGroup() {
	c.mu.Lock()
	c.touched = make(map[string]struct{})
	c.mu.Unlock()
}

func (c *trackedConn) rememberDestinations(names ...string) {
	c.mu.Lock()
	for _, name := range names {
		if name != "" {
			c.touched[name] = struct{}{}
			c.created[name] = struct{}{}
		}
	}
	c.mu.Unlock()
}

func (c *trackedConn) touchedDestinations() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Sorted(maps.Keys(c.touched))
}

func (c *trackedConn) createdDestinations() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Sorted(maps.Keys(c.created))
}

func (c *trackedConn) Admin() driver.Admin {
	raw := c.Conn.Admin()
	base := &trackedAdminBase{Admin: raw, owner: c}
	maintenance, ok := raw.(driver.Maintenance)
	if !ok {
		return &trackedAdminWithoutMaintenance{trackedAdminBase: base}
	}
	return &trackedAdmin{trackedAdminBase: base, maintenance: maintenance}
}

func (c *trackedConn) Producer(ctx context.Context, cfg driver.ProducerConfig) (driver.Producer, error) {
	producer, err := c.Conn.Producer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	tracked := &trackedProducer{Producer: producer, owner: c}
	c.mu.Lock()
	c.producers[tracked] = struct{}{}
	c.mu.Unlock()
	return tracked, nil
}

func (c *trackedConn) Consumer(ctx context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	consumer, err := c.Conn.Consumer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	tracked := &trackedConsumer{Consumer: consumer, owner: c}
	c.rememberDestinations(cfg.Destinations...)
	c.rememberDestinations(slices.Collect(maps.Keys(cfg.PerDestination))...)
	c.mu.Lock()
	c.consumers[tracked] = struct{}{}
	c.mu.Unlock()
	return tracked, nil
}

// cleanup reclaims destinations touched by the current group after a failure.
func (c *trackedConn) cleanup(ctx context.Context) []error {
	consumers, producers := c.trackedHandles()
	return c.reclaim(ctx, consumers, producers, c.touchedDestinations())
}

// reclaimRun reclaims every destination recorded or discovered for runID.
func (c *trackedConn) reclaimRun(ctx context.Context, runID string) []error {
	recorded := c.createdDestinations()
	orphaned, err := c.discoverRunDestinations(ctx, runID, recorded)
	var errs []error
	if err != nil {
		errs = append(errs, err)
	}
	destinations := slices.Compact(slices.Sorted(slices.Values(append(recorded, orphaned...))))
	consumers, producers := c.trackedHandles()
	return append(errs, c.reclaim(ctx, consumers, producers, destinations)...)
}

// unreclaimedDestinations reports destinations created by this profile that
// still exist after reclaimRun. Drivers without Maintenance are skipped.
func (c *trackedConn) unreclaimedDestinations(ctx context.Context, runID string) ([]string, error) {
	if _, ok := c.Conn.Admin().(driver.Maintenance); !ok {
		return nil, nil
	}
	recorded := c.createdDestinations()
	orphaned, err := c.discoverRunDestinations(ctx, runID, recorded)
	candidates := slices.Compact(slices.Sorted(slices.Values(append(recorded, orphaned...))))
	admin := c.Conn.Admin()
	survivors := make([]string, 0, len(candidates))
	for _, destination := range candidates {
		_, describeErr := admin.DescribeTopology(ctx, []string{destination})
		if errors.Is(describeErr, driver.ErrDestinationMissing) {
			continue
		}
		if describeErr != nil {
			err = errors.Join(err, fmt.Errorf("describe %q after reclaim: %w", destination, describeErr))
			continue
		}
		survivors = append(survivors, destination)
	}
	return survivors, err
}

// discoverRunDestinations scans broker scopes matching recorded head.runID.
// prefixes so destinations created on private connections are also reclaimed.
func (c *trackedConn) discoverRunDestinations(ctx context.Context, runID string, recorded []string) ([]string, error) {
	if runID == "" {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(recorded))
	scopes := make([]string, 0, len(recorded))
	for _, destination := range recorded {
		head, _, ok := strings.Cut(destination, ".")
		if !ok {
			continue
		}
		scope := head + "." + runID + "."
		if _, duplicate := seen[scope]; duplicate {
			continue
		}
		seen[scope] = struct{}{}
		scopes = append(scopes, scope)
	}
	if len(scopes) == 0 {
		return nil, nil
	}
	diff, err := c.Conn.Admin().EnsureTopology(ctx, driver.TopologySpec{
		Scope:     scopes,
		Effective: c.Capabilities(),
	})
	if err != nil {
		return nil, fmt.Errorf("discover run destinations: %w", err)
	}
	orphaned := make([]string, 0, len(diff.Orphaned))
	for _, orphan := range diff.Orphaned {
		orphaned = append(orphaned, orphan.Name)
	}
	return orphaned, nil
}

func (c *trackedConn) trackedHandles() ([]*trackedConsumer, []*trackedProducer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	consumers := make([]*trackedConsumer, 0, len(c.consumers))
	for consumer := range c.consumers {
		consumers = append(consumers, consumer)
	}
	producers := make([]*trackedProducer, 0, len(c.producers))
	for producer := range c.producers {
		producers = append(producers, producer)
	}
	return consumers, producers
}

func (c *trackedConn) reclaim(ctx context.Context, consumers []*trackedConsumer, producers []*trackedProducer, destinations []string) []error {
	var errs []error
	// Release consumers first so Prune does not refuse attached destinations.
	for _, consumer := range consumers {
		if err := consumer.Release(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	// Retry prune refusals across passes to honor dependency order.
	pending := slices.Clone(destinations)
	for len(pending) > 0 {
		next := make([]string, 0, len(pending))
		var refused []error
		progressed := false
		for _, destination := range pending {
			if err := purgeAndPruneIfSupported(ctx, c.Conn, destination); err != nil {
				if _, ok := errors.AsType[*pruneRefusalError](err); ok {
					next = append(next, destination)
					refused = append(refused, err)
					continue
				}
				errs = append(errs, err)
				continue
			}
			progressed = true
		}
		if len(next) == 0 {
			break
		}
		if !progressed {
			errs = append(errs, refused...)
			break
		}
		pending = next
	}
	for _, producer := range producers {
		if err := producer.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

func (c *trackedConn) removeProducer(producer *trackedProducer) {
	c.mu.Lock()
	delete(c.producers, producer)
	c.mu.Unlock()
}

func (c *trackedConn) removeConsumer(consumer *trackedConsumer) {
	c.mu.Lock()
	delete(c.consumers, consumer)
	c.mu.Unlock()
}

type trackedProducer struct {
	driver.Producer
	owner *trackedConn
}

func (p *trackedProducer) Publish(ctx context.Context, messages ...driver.OutboundMessage) error {
	for _, message := range messages {
		p.owner.rememberDestinations(message.Destination)
	}
	return p.Producer.Publish(ctx, messages...)
}

func (p *trackedProducer) Close(ctx context.Context) error {
	err := p.Producer.Close(ctx)
	if err == nil {
		p.owner.removeProducer(p)
	}
	return err
}

type trackedConsumer struct {
	driver.Consumer
	owner *trackedConn
}

func (c *trackedConsumer) Stop(ctx context.Context) error {
	err := c.Consumer.Stop(ctx)
	if err == nil {
		c.owner.removeConsumer(c)
	}
	return err
}

func (c *trackedConsumer) Release(ctx context.Context) error {
	err := c.Consumer.Release(ctx)
	if err == nil {
		c.owner.removeConsumer(c)
	}
	return err
}

type trackedAdminBase struct {
	driver.Admin
	owner *trackedConn
}

func (a *trackedAdminBase) EnsureTopology(ctx context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	for _, destination := range spec.Destinations {
		a.owner.rememberDestinations(destination.Name)
	}
	for _, binding := range spec.Bindings {
		a.owner.rememberDestinations(binding.Destination)
	}
	return a.Admin.EnsureTopology(ctx, spec)
}

func (a *trackedAdminBase) DescribeTopology(ctx context.Context, names []string) (driver.TopologyState, error) {
	a.owner.rememberDestinations(names...)
	return a.Admin.DescribeTopology(ctx, names)
}

type trackedAdmin struct {
	*trackedAdminBase
	maintenance driver.Maintenance
}

func (a *trackedAdmin) Purge(ctx context.Context, name string) (int64, error) {
	a.owner.rememberDestinations(name)
	return a.maintenance.Purge(ctx, name)
}

func (a *trackedAdmin) Prune(ctx context.Context, names []string) ([]driver.PruneResult, error) {
	a.owner.rememberDestinations(names...)
	return a.maintenance.Prune(ctx, names)
}

type trackedAdminWithoutMaintenance struct {
	*trackedAdminBase
}

func purgeIfSupported(ctx context.Context, conn driver.Conn, destination string) error {
	maintenance, ok := conn.Admin().(driver.Maintenance)
	if !ok {
		return nil
	}
	_, err := maintenance.Purge(ctx, destination)
	return err
}

func purgeAndPruneIfSupported(ctx context.Context, conn driver.Conn, destination string) error {
	maintenance, ok := conn.Admin().(driver.Maintenance)
	if !ok {
		return nil
	}
	if _, err := maintenance.Purge(ctx, destination); err != nil && !errors.Is(err, driver.ErrDestinationMissing) {
		return err
	}
	return pruneProfileDestination(ctx, maintenance, destination)
}

func cleanupProfile(t testReporter, ctx context.Context, conn driver.Conn, producer driver.Producer, consumer driver.Consumer, destination string, messages ...driver.InboundMessage) {
	t.Helper()
	for _, err := range cleanupProfileErrors(ctx, conn, producer, consumer, destination, messages...) {
		t.Errorf("%v", err)
	}
}

func cleanupProfileErrors(ctx context.Context, conn driver.Conn, producer driver.Producer, consumer driver.Consumer, destination string, messages ...driver.InboundMessage) []error {
	var errs []error
	for _, message := range messages {
		if message.Settle != nil {
			if err := message.Settle.Nack(ctx, driver.NackOptions{}); err != nil {
				errs = append(errs, fmt.Errorf("nack profile message: %w", err))
			}
		}
	}
	if consumer != nil {
		if err := consumer.Stop(ctx); err != nil {
			errs = append(errs, fmt.Errorf("stop profile consumer: %w", err))
			if errors.Is(err, driver.ErrResourcesOutstanding) {
				if releaseErr := consumer.Release(ctx); releaseErr != nil {
					errs = append(errs, fmt.Errorf("release profile consumer: %w", releaseErr))
				}
			}
		}
	}
	if maintenance, ok := conn.Admin().(driver.Maintenance); ok {
		if _, err := maintenance.Purge(ctx, destination); err != nil && !errors.Is(err, driver.ErrDestinationMissing) {
			errs = append(errs, fmt.Errorf("purge profile destination: %w", err))
		}
		if err := pruneProfileDestination(ctx, maintenance, destination); err != nil {
			errs = append(errs, err)
		}
	}
	if producer != nil {
		if err := producer.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close profile producer: %w", err))
		}
	}
	return errs
}

type pruneRefusalError struct {
	destination string
	reason      string
}

func (e *pruneRefusalError) Error() string {
	return fmt.Sprintf("prune profile destination %q refused: %s", e.destination, e.reason)
}

func pruneProfileDestination(ctx context.Context, maintenance driver.Maintenance, destination string) error {
	retryCtx, cancel := context.WithTimeout(ctx, pruneRetryBudget)
	defer cancel()

	var last driver.PruneResult
	for attempt := 1; attempt <= pruneRetryAttempts; attempt++ {
		if err := retryCtx.Err(); err != nil {
			return pruneRetryBudgetError(destination, attempt-1, err)
		}
		attemptCtx, attemptCancel := context.WithTimeout(ctx, pruneAttemptTimeout)
		results, err := maintenance.Prune(attemptCtx, []string{destination})
		attemptCancel()
		if err != nil {
			if errors.Is(err, driver.ErrDestinationMissing) {
				return nil
			}
			if !transientPruneError(err) {
				return fmt.Errorf("prune profile destination %q: %w", destination, err)
			}
		} else {
			last = findPruneResult(results, destination)
			if last.Name != destination {
				return fmt.Errorf("prune profile destination %q returned no result", destination)
			}
			if last.Deleted || pruneResultMissing(last) {
				return nil
			}
			if last.Reason == "" {
				return fmt.Errorf("prune profile destination %q reported not deleted without a reason", destination)
			}
			if !transientPruneReason(last.Reason) {
				return &pruneRefusalError{destination: destination, reason: last.Reason}
			}
		}
		if attempt == pruneRetryAttempts {
			break
		}
		if err := waitForPruneRetry(retryCtx, destination, attempt); err != nil {
			return err
		}
	}
	return fmt.Errorf("prune profile destination %q was not deleted after %d attempts: %s", destination, pruneRetryAttempts, last.Reason)
}

func transientPruneError(err error) bool {
	kind, ok := driver.Classify(err)
	return ok && kind == driver.KindTransient
}

func waitForPruneRetry(ctx context.Context, destination string, attempt int) error {
	timer := realTimer(pruneRetryDelay)
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		return pruneRetryBudgetError(destination, attempt, ctx.Err())
	}
}

func pruneRetryBudgetError(destination string, attempts int, err error) error {
	return fmt.Errorf("prune profile destination %q retry budget exhausted after %d attempts: %w", destination, attempts, err)
}

func pruneResultMissing(result driver.PruneResult) bool {
	reason := strings.ToLower(strings.TrimSpace(result.Reason))
	return reason == "missing" || strings.Contains(reason, "does not exist") || strings.Contains(reason, "not found")
}

func transientPruneReason(reason string) bool {
	reason = strings.ToLower(strings.TrimSpace(reason))
	return (strings.Contains(reason, "consumer") && strings.Contains(reason, "attached")) ||
		strings.Contains(reason, "disappeared before deletion") ||
		strings.Contains(reason, "no longer prunable")
}

// WriteJSON writes the report as indented JSON followed by a newline and
// returns any encoding or writer error.
func (r Report) WriteJSON(w io.Writer) error {
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(r)
}

// WriteMarkdown writes the driver name, capability results, and pending groups
// as Markdown, and returns any writer error.
func (r Report) WriteMarkdown(w io.Writer) error {
	if _, err := fmt.Fprintf(w, "# Conformance report: %s\n\n", r.Driver); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w, "| Profile | Capability | Declared | Status | Evidence |\n|---|---|---|---|---|"); err != nil {
		return err
	}
	for _, capability := range r.Capabilities {
		if _, err := fmt.Fprintf(w, "| %s | %s | %s | %s | %s |\n",
			capability.Profile, capability.Capability, capability.Declared,
			capability.Status, capability.Evidence); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintln(w, "\n## Pending groups"); err != nil {
		return err
	}
	for _, pending := range r.Pending {
		if _, err := fmt.Fprintf(w, "- %s\n", pending); err != nil {
			return err
		}
	}
	return nil
}
