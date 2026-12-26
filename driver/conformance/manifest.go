package conformance

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

type manifestEntry struct {
	name     string
	declared int
	run      func(*groupContext)
}

var groupManifest = []manifestEntry{
	{name: "publish", declared: 15, run: runPublish},
	{name: "consume", declared: 23, run: runConsume},
	{name: "settle", declared: 16, run: runSettle},
	{name: "ordering", declared: 8, run: runOrdering},
	{name: "window", declared: 8, run: runWindow},
	{name: "deferred", declared: 8, run: runDeferred},
	{name: "drain", declared: 16, run: runDrain},
	{name: "rebalance", declared: 11, run: runRebalance},
	{name: "failure", declared: 23, run: runFailure},
	{name: "topology", declared: 19, run: runTopology},
	{name: "capability", declared: 13, run: runCapability},
	{name: "lag", declared: 5, run: runLag},
	{name: "enqueue", declared: 6, run: runEnqueue},
}

type groupContext struct {
	t                   *testing.T
	ctx                 context.Context
	conn                driver.Conn
	inspect             Inspect
	profile             Profile
	effective           driver.Capabilities
	factoryCapabilities driver.Capabilities
	vector              BehaviorVector
	checks              int
	checkNames          map[string]struct{}
	skips               map[string]string
	inject              FaultInjector
	drv                 driver.Driver
	cfg                 driver.Config
	injectFactory       func(driver.Conn) (FaultInjector, error)
	deadline            DeadlineFixture
	report              *Report
	currentCheck        string
	runID               string
	checkFilter         func(string) bool
	destinations        map[string]struct{} // every name dest returned under this profile
	stabilityWindow     time.Duration
	onePerPartition     bool
}

func (g *groupContext) capability(capability, declared, status, evidence string) {
	g.report.Capabilities = append(g.report.Capabilities, CapabilityResult{
		Profile: g.profile, Capability: capability, Declared: declared, Status: status, Evidence: evidence,
	})
}

func (g *groupContext) Check(name string, fn func(*testing.T)) {
	if g.checkFilter != nil && !g.checkFilter(name) {
		return
	}
	if g.checkNames == nil {
		g.checkNames = make(map[string]struct{})
	}
	if _, exists := g.checkNames[name]; exists {
		g.t.Errorf("conformance group has duplicate check name %q", name)
		return
	}
	g.checkNames[name] = struct{}{}
	g.currentCheck = name
	skipped := runCheck(g.t, name, fn)
	g.currentCheck = ""
	if skipped {
		if _, recorded := g.skips[name]; recorded {
			g.checks++
			return
		} else {
			g.t.Errorf("conformance check %q was skipped without an explicit fixture record", name)
			return
		}
	}
	g.checks++
}

// Skip records a check the harness's declared conditions gate before marking its
// subtest skipped. It distinguishes an intentional result, such as an absent
// fixture or a deferral model the check does not apply to, from t.Skip used to
// pad a group while still satisfying its manifest count.
func (g *groupContext) Skip(t *testing.T, name, reason string) {
	if g.skips == nil {
		g.skips = make(map[string]string)
	}
	g.skips[name] = reason
	t.Skip(reason)
}

func runCheck(t *testing.T, name string, fn func(*testing.T)) (skipped bool) {
	t.Helper()
	t.Run(name, func(checkTest *testing.T) {
		defer func() { skipped = checkTest.Skipped() }()
		fn(checkTest)
	})
	return skipped
}

// validateGroupCount requires the observed check count to equal the declared
// one exactly, in both directions. The declared count is the length of the
// group's specification, so a group that has grown past it has grown past the
// specification too. Reconciling the two means re-reading the specification and
// finding out which clause the extra check was serving, not moving the number
// to whatever the group happens to run.
func validateGroupCount(name string, declared, observed int) error {
	if observed != declared {
		return fmt.Errorf("conformance group %q ran %d checks; manifest declares %d", name, observed, declared)
	}
	return nil
}
