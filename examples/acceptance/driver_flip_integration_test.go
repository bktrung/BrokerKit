//go:build integration

package acceptance_test

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/driver/conformance"
	"github.com/bktrung/brokerkit/drivers/kafka"
	"github.com/bktrung/brokerkit/drivers/rabbitmq"
	"github.com/bktrung/brokerkit/internal/clock"
)

const (
	flipGateEnv       = "BROKERKIT_DRIVER_FLIP"
	flipCorpusEnv     = "BROKERKIT_DRIVER_FLIP_CORPUS"
	flipOutEnv        = "BROKERKIT_DRIVER_FLIP_OUT"
	flipStepTimeout   = 2 * time.Minute
	flipCorpusTimeout = 20 * time.Minute
	flipRetryTiers    = 1
	flipPruneAttempts = 5
	flipPruneWait     = time.Second
	flipTopologyPoll  = 100 * time.Millisecond
	flipStallTimeout  = 60 * time.Second
	flipProgressPoll  = time.Second
)

var (
	flipClock      = clock.NewReal()
	flipPriorities = []string{"high", "medium", "low"}
)

type flipSpec struct {
	name, endpoint string
	driver         driver.Driver
	caps           driver.Capabilities
}

type flipLimits struct {
	Driver   string `json:"driver"`
	Broker   string `json:"broker"`
	Features []struct {
		Feature string `json:"feature"`
		Mode    string `json:"mode"`
		Detail  string `json:"detail,omitempty"`
	} `json:"features"`
}

type flipTopology struct{ entryPoints, destinations []string }

type flipRun struct {
	spec         flipSpec
	outDir       string
	vector       conformance.BehaviorVector
	arrivalOrder []string
	limits       *flipLimits
	summary      string
}

// TestDriverFlipAcceptance runs the same publisher and consumer binaries against each driver
// with the same corpus, then compares the two runs. It needs two brokers, so an environment
// gate guards it in addition to the build tag.
//
// The vector is ordered by corpus position, not by arrival. Neither driver promises order
// across messages in the default mode, and a partition-bound consumer interleaves
// partitions that a single queue does not. Arrival order is reported separately, so a
// difference stays visible.
func TestDriverFlipAcceptance(t *testing.T) {
	if os.Getenv(flipGateEnv) != "1" {
		t.Skipf("driver-flip acceptance: set %s=1, or run make test-driver-flip, to perform the run", flipGateEnv)
	}
	corpus := flipEnvInt(flipCorpusEnv, 10000)
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	outDir := flipEnv(flipOutEnv, filepath.Join(repoRoot, ".cache", "driver-flip"))
	if err := os.MkdirAll(outDir, 0o750); err != nil {
		t.Fatalf("create output directory %s: %v", outDir, err)
	}

	binDir := t.TempDir()
	var digests strings.Builder
	for _, svc := range []string{"publisher", "consumer"} {
		out := filepath.Join(binDir, svc)
		cmd := exec.Command("go", "build", "-o", out, "./examples/acceptance/"+svc) //nolint:gosec // builds this repository's acceptance services.
		cmd.Dir = repoRoot
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", svc, err, output)
		}
		data, err := os.ReadFile(out) //nolint:gosec // reads the build output created above.
		if err != nil {
			t.Fatalf("hash %s: %v", svc, err)
		}
		sum := sha256.Sum256(data)
		fmt.Fprintf(&digests, "%s  %s\n", hex.EncodeToString(sum[:]), svc)
	}
	t.Logf("DRIVER-FLIP image (built once, run by both drivers)\n%s", digests.String())

	// Unique per invocation, so a repeated run cannot read an earlier run's messages or
	// a Kafka group's committed offsets. Both drivers share it to keep inputs comparable.
	ns := strings.ToLower(filepath.Base(filepath.Dir(t.TempDir())))
	topic, sub, env := "acceptance.flip."+ns, "acceptance-flip-"+ns, "acceptance"
	specs := []flipSpec{
		{name: "kafka", endpoint: flipEnv("BROKERKIT_KAFKA_ENDPOINT", "localhost:19092"), driver: kafka.Driver{}},
		{name: "rabbitmq", endpoint: flipEnv("BROKERKIT_RABBITMQ_ENDPOINT", "amqp://guest:guest@localhost:5672/"), driver: rabbitmq.Driver{}},
	}
	runs := make([]flipRun, 0, len(specs))
	for _, spec := range specs {
		conn, ctx, cancel := openFlipConn(t, t.Context(), spec, "brokerkit-driver-flip-capabilities", flipStepTimeout)
		// Compare the connection's capabilities, not the driver's ceiling: a connection
		// may reduce what the driver advertises, and Client.Limits() reports the reduced set.
		spec.caps = conn.Capabilities()
		closeErr := conn.Close(ctx)
		cancel()
		if closeErr != nil {
			t.Fatalf("%s: close capabilities connection: %v", spec.name, closeErr)
		}
		topo := flipTopologyFor(spec.caps, env, topic, sub)
		t.Cleanup(func() { purgeFlipDestinations(t, spec, topo.destinations) })
		runs = append(runs, runFlipDriver(t, spec, binDir, outDir, env, topic, sub, corpus, topo))
	}

	first, second := runs[0], runs[1]
	if diff := first.vector.Diff(second.vector); diff != "" {
		t.Errorf("behaviour vectors differ: %s\n%s", diff, strings.Join(vectorFieldDiff(first.vector, second.vector), "\n"))
	} else {
		t.Logf("DRIVER-FLIP behaviour vectors: Diff(%s, %s) = %q", first.spec.name, second.spec.name, diff)
	}
	assertLimitsDeclared(t, first, second)
	reportArrivalOrder(t, first, second)
	t.Logf("DRIVER-FLIP summary corpus=%d %s=%s %s=%s", corpus, first.spec.name, first.summary, second.spec.name, second.summary)
}

func runFlipDriver(t *testing.T, spec flipSpec, binDir, outDir, env, topic, sub string, corpus int, topo flipTopology) flipRun {
	t.Helper()
	childEnv := append(os.Environ(),
		"BROKERKIT_ACCEPTANCE_DRIVER="+spec.name,
		"BROKERKIT_ACCEPTANCE_ENDPOINT="+spec.endpoint,
		"BROKERKIT_ACCEPTANCE_ENV="+env,
		"BROKERKIT_ACCEPTANCE_TOPIC="+topic,
		"BROKERKIT_ACCEPTANCE_SUBSCRIPTION="+sub,
		"BROKERKIT_ACCEPTANCE_COUNT="+strconv.Itoa(corpus),
	)
	// The consumer starts first and publishing waits for its deployment. Subscribe returns
	// before the destinations exist, and a broker that fans out at publish time refuses a
	// publish that arrives earlier, so the readiness line alone is not a barrier.
	consumer := startService(t, spec.name+" consumer", filepath.Join(binDir, "consumer"), childEnv, corpus,
		"CONSUMER_READY ", filepath.Join(outDir, "consumer-"+spec.name+".log"))
	waitForService(t, consumer, "CONSUMER_READY", flipStepTimeout)
	waitForDeployment(t, spec, topo, flipStepTimeout)

	publisher := startService(t, spec.name+" publisher", filepath.Join(binDir, "publisher"), childEnv, 0,
		"PUBLISH_SUMMARY ", filepath.Join(outDir, "publisher-"+spec.name+".log"))
	waitForService(t, publisher, "PUBLISH_SUMMARY", flipCorpusTimeout)
	stopService(t, publisher, flipStepTimeout)
	var pubSummary string
	var pubErrs []string
	for _, line := range publisher.lines() {
		if strings.HasPrefix(line, "PUBLISH_SUMMARY ") {
			pubSummary = line
		} else if strings.HasPrefix(line, "PUBLISH_ERROR ") {
			pubErrs = append(pubErrs, line)
		}
	}
	published, err := strconv.Atoi(parseFields(strings.TrimPrefix(pubSummary, "PUBLISH_SUMMARY "))["published"])
	if pubSummary == "" || err != nil || published != corpus {
		t.Fatalf("%s publisher published %d of %d (%s)\n%s", spec.name, published, corpus, pubSummary, strings.Join(pubErrs, "\n"))
	}

	waitForCorpus(t, consumer, flipCorpusTimeout)
	stopService(t, consumer, flipStepTimeout)
	vector, arrival, limits, summary := parseConsumerRun(t, consumer.lines(), corpus)
	fields := parseFields(strings.TrimPrefix(summary, "CONSUMER_SUMMARY "))
	h, eh := strconv.Atoi(fields["handled"])
	r, er := strconv.Atoi(fields["retried"])
	d, ed := strconv.Atoi(fields["dead_lettered"])
	if eh != nil || er != nil || ed != nil {
		t.Fatalf("%s: CONSUMER_SUMMARY missing counts: %s", spec.name, summary)
	}
	// These counts prove that the retry and dead-letter paths ran. Without them, two runs
	// that both delivered nothing would have equal vectors.
	if h != corpus-1 || r != 1 || d != 1 {
		t.Errorf("%s: summary %q, want handled=%d retried=1 dead_lettered=1", spec.name, summary, corpus-1)
	}

	var vb strings.Builder
	for _, e := range vector {
		fmt.Fprintf(&vb, "%s outcome=%s attempt=%d destination=%s\n", e.ID, e.Outcome, e.AttemptCount, e.FinalDestination)
	}
	writeArtifact(t, filepath.Join(outDir, "vector-"+spec.name+".txt"), []byte(vb.String()))
	writeArtifact(t, filepath.Join(outDir, "arrival-"+spec.name+".txt"), []byte(strings.Join(arrival, "\n")+"\n"))
	return flipRun{spec: spec, outDir: outDir, vector: vector, arrivalOrder: arrival, limits: limits, summary: summary}
}

type serviceProcess struct {
	name, ready string
	cmd         *exec.Cmd
	mu          sync.Mutex
	recorded    []string
	terminals   int
	corpus      int
	readyCh     chan struct{}
	readyOnce   sync.Once
	done        chan struct{}
	waitErr     error
}

func startService(t *testing.T, name, path string, env []string, corpus int, readyPrefix, logPath string) *serviceProcess {
	t.Helper()
	cmd := exec.Command(path)
	cmd.Env, cmd.Dir = env, filepath.Dir(path)
	stderr := &strings.Builder{}
	cmd.Stderr = stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("%s: stdout pipe: %v", name, err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("%s: start: %v", name, err)
	}
	p := &serviceProcess{name: name, ready: readyPrefix, cmd: cmd, corpus: corpus, readyCh: make(chan struct{}), done: make(chan struct{})}
	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for sc.Scan() {
			p.observe(sc.Text())
		}
	}()
	go func() {
		p.waitErr = cmd.Wait()
		if stderr.Len() > 0 {
			p.observe("STDERR " + strings.TrimSpace(stderr.String()))
		}
		close(p.done)
	}()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			_ = cmd.Process.Kill()
			<-p.done
		}
		// Written from cleanup, so a failed run still leaves what the service printed.
		if err := os.WriteFile(logPath, []byte(p.output()+"\n"), 0o600); err != nil {
			t.Logf("%s: write log %s: %v", name, logPath, err)
		}
	})
	return p
}

func (p *serviceProcess) observe(line string) {
	p.mu.Lock()
	p.recorded = append(p.recorded, line)
	isReady := strings.HasPrefix(line, p.ready)
	if strings.HasPrefix(line, "HANDLED ") || strings.HasPrefix(line, "DEAD_LETTER ") {
		p.terminals++
	}
	p.mu.Unlock()
	if isReady {
		p.readyOnce.Do(func() { close(p.readyCh) })
	}
}

func (p *serviceProcess) lines() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.recorded)
}

func (p *serviceProcess) output() string { return strings.Join(p.lines(), "\n") }

func waitForService(t *testing.T, p *serviceProcess, cond string, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	select {
	case <-p.readyCh:
	case <-p.done:
		t.Fatalf("%s exited before %s\n%s", p.name, cond, p.output())
	case <-ctx.Done():
		t.Fatalf("%s did not reach %s within %s\n%s", p.name, cond, timeout, p.output())
	}
}

func stopService(t *testing.T, p *serviceProcess, timeout time.Duration) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Errorf("%s: SIGTERM: %v", p.name, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	select {
	case <-p.done:
	case <-ctx.Done():
		_ = p.cmd.Process.Kill()
		t.Fatalf("%s did not exit within %s of SIGTERM\n%s", p.name, timeout, p.output())
	}
	if p.waitErr != nil {
		t.Errorf("%s exited with %v\n%s", p.name, p.waitErr, p.output())
	}
}

// waitForCorpus waits for one terminal event per corpus message. It fails on a stall as well
// as on the timeout: a consumer that stopped looks like a slow one, and waiting out the full
// timeout for every stalled run would make the check unusable.
func waitForCorpus(t *testing.T, p *serviceProcess, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	progress, seen := flipClock.Now(), 0
	for {
		p.mu.Lock()
		n := p.terminals
		p.mu.Unlock()
		if n >= p.corpus {
			return
		}
		if n > seen {
			seen, progress = n, flipClock.Now()
		} else if flipClock.Since(progress) > flipStallTimeout {
			t.Fatalf("%s consumed %d/%d and stalled for %s\n%s", p.name, n, p.corpus, flipStallTimeout, p.output())
		}
		if err := flipClock.Sleep(ctx, flipProgressPoll); err != nil {
			t.Fatalf("%s consumed %d/%d within %s\n%s", p.name, n, p.corpus, timeout, p.output())
		}
	}
}

func openFlipConn(t *testing.T, parent context.Context, spec flipSpec, clientID string, timeout time.Duration) (driver.Conn, context.Context, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, timeout)
	conn, err := spec.driver.Open(ctx, driver.Config{Endpoints: []string{spec.endpoint}, ClientID: clientID, ConnectTimeout: 10 * time.Second})
	if err != nil {
		cancel()
		t.Fatalf("%s: open (%s): %v", spec.name, clientID, err)
	}
	return conn, ctx, cancel
}

// waitForDeployment waits until every destination the consumer declares exists and, on a
// broker that routes at publish time, every publish lane is bound to its entry point. The
// driver declares destinations before bindings, so a publish that starts once the
// destinations exist can still reach an entry point with no queue bound to it. The
// verification only reads; the consumer's own declaration does the creating.
func waitForDeployment(t *testing.T, spec flipSpec, topo flipTopology, timeout time.Duration) {
	t.Helper()
	conn, ctx, cancel := openFlipConn(t, t.Context(), spec, "brokerkit-driver-flip-topology", timeout)
	defer cancel()
	defer func() { _ = conn.Close(ctx) }()
	admin := conn.Admin()
	if admin == nil {
		t.Fatalf("%s: driver has no admin", spec.name)
	}
	poll := func(label string, check func() (bool, error)) {
		for {
			ok, err := check()
			if err != nil {
				t.Fatalf("%s: waiting for %s: %v", spec.name, label, err)
			}
			if ok {
				return
			}
			if err := flipClock.Sleep(ctx, flipTopologyPoll); err != nil {
				t.Fatalf("%s: %s did not arrive in time", spec.name, label)
			}
		}
	}
	poll("destinations "+strings.Join(topo.destinations, ", "), func() (bool, error) {
		state, err := admin.DescribeTopology(ctx, topo.destinations)
		if errors.Is(err, driver.ErrDestinationMissing) {
			return false, nil
		}
		return err == nil && len(state.Depth) == len(topo.destinations), err
	})
	if len(topo.entryPoints) > 0 && topo.entryPoints[0] != topo.destinations[0] {
		bindings := make([]driver.BindingSpec, len(topo.entryPoints))
		for i := range topo.entryPoints {
			bindings[i] = driver.BindingSpec{Source: topo.entryPoints[i], Destination: topo.destinations[i]}
		}
		verify := driver.TopologySpec{Policy: driver.TopologyVerify, Effective: spec.caps, Bindings: bindings}
		poll("publish lane bindings", func() (bool, error) {
			_, err := admin.EnsureTopology(ctx, verify)
			if errors.Is(err, driver.ErrDestinationMissing) {
				return false, nil
			}
			return err == nil, err
		})
	}
}

func parseConsumerRun(t *testing.T, lines []string, corpus int) (conformance.BehaviorVector, []string, *flipLimits, string) {
	t.Helper()
	bySeq := make(map[int]conformance.BehaviorEvent, corpus)
	arrival := make([]string, 0, corpus)
	var limits *flipLimits
	var summary string
	record := func(outcome, rest, line string) {
		f := parseFields(rest)
		seq, es := strconv.Atoi(f["sequence"])
		att, ea := strconv.Atoi(f["attempt"])
		if es != nil || ea != nil {
			t.Fatalf("terminal event missing sequence/attempt: %s", line)
		}
		if _, dup := bySeq[seq]; dup {
			t.Errorf("corpus message %d has duplicate terminal event: %s", seq, line)
		}
		bySeq[seq] = conformance.BehaviorEvent{ID: f["key"], Outcome: outcome, AttemptCount: att, FinalDestination: f["destination"]}
		arrival = append(arrival, f["key"])
	}
	for _, line := range lines {
		switch {
		case strings.HasPrefix(line, "LIMITS "):
			var report flipLimits
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "LIMITS ")), &report); err != nil {
				t.Fatalf("invalid LIMITS JSON: %v\n%s", err, line)
			}
			limits = &report
		case strings.HasPrefix(line, "CONSUMER_SUMMARY "):
			summary = line
		case strings.HasPrefix(line, "HANDLED "):
			record("handled", strings.TrimPrefix(line, "HANDLED "), line)
		case strings.HasPrefix(line, "DEAD_LETTER "):
			record("dead_lettered", strings.TrimPrefix(line, "DEAD_LETTER "), line)
		}
	}
	vector := make(conformance.BehaviorVector, 0, corpus)
	for seq := 1; seq <= corpus; seq++ {
		if e, ok := bySeq[seq]; ok {
			vector = append(vector, e)
		} else {
			t.Errorf("corpus message %d has no terminal event", seq)
		}
	}
	if limits == nil {
		t.Error("consumer printed no LIMITS line")
	}
	if summary == "" {
		t.Error("consumer printed no CONSUMER_SUMMARY line")
	}
	return vector, arrival, limits, summary
}

// parseFields reads key=value fields. The error field ends the parse, because its value
// contains spaces.
func parseFields(line string) map[string]string {
	fields := make(map[string]string, 8)
	for field := range strings.FieldsSeq(line) {
		k, v, ok := strings.Cut(field, "=")
		if !ok || k == "error" {
			break
		}
		fields[k] = v
	}
	return fields
}

// vectorFieldDiff lists every differing message, because BehaviorVector.Diff reports only
// the first.
func vectorFieldDiff(a, b conformance.BehaviorVector) []string {
	var lines []string
	if len(a) != len(b) {
		lines = append(lines, fmt.Sprintf("length differs: %d vs %d", len(a), len(b)))
	}
	for i := range min(len(a), len(b)) {
		l, r := a[i], b[i]
		if l == r {
			continue
		}
		lines = append(lines, fmt.Sprintf("message %d (%s): %+v vs %+v", i+1, l.ID, l, r))
	}
	return lines
}

var capabilityGetters = map[string]func(driver.Capabilities) string{
	"per_message_ack":      func(c driver.Capabilities) string { return strconv.FormatBool(c.PerMessageAck) },
	"ordered_by_key":       func(c driver.Capabilities) string { return strconv.FormatBool(c.OrderedByKey) },
	"ordered_by_partition": func(c driver.Capabilities) string { return strconv.FormatBool(c.OrderedByPartition) },
	"native_delay":         func(c driver.Capabilities) string { return strconv.FormatBool(c.NativeDelay) },
	"delivery_count":       func(c driver.Capabilities) string { return strconv.FormatBool(c.NativeDeliveryCount) },
	"dlq_backstop":         func(c driver.Capabilities) string { return strconv.FormatBool(c.NativeDLQ) },
	"lag_metrics":          func(c driver.Capabilities) string { return strconv.FormatBool(c.LagQueryable) },
	"consumer_scaling":     func(c driver.Capabilities) string { return c.ConsumerScaling.String() },
}

func assertLimitsDeclared(t *testing.T, first, second flipRun) {
	t.Helper()
	if first.limits == nil || second.limits == nil {
		t.Fatal("both runs must report Client.Limits()")
	}
	for _, run := range []flipRun{first, second} {
		encoded, err := json.MarshalIndent(run.limits, "", "  ")
		if err != nil {
			encoded = fmt.Appendf(nil, "limits unencodable: %v", err)
		}
		encoded = append(encoded, '\n')
		t.Logf("DRIVER-FLIP limits: %s driver=%s broker=%s\n%s", run.spec.name, run.limits.Driver, run.limits.Broker, encoded)
		writeArtifact(t, filepath.Join(run.outDir, "limits-"+run.spec.name+".json"), encoded)
	}
	if first.limits.Driver == second.limits.Driver {
		t.Errorf("both runs report driver %q", first.limits.Driver)
	}
	if first.limits.Broker == second.limits.Broker {
		t.Errorf("both runs report broker %q", first.limits.Broker)
	}
	otherByName := make(map[string]struct{ mode, detail string }, len(second.limits.Features))
	for _, f := range second.limits.Features {
		otherByName[f.Feature] = struct{ mode, detail string }{f.Mode, f.Detail}
	}
	for _, f := range first.limits.Features {
		other, ok := otherByName[f.Feature]
		if !ok {
			t.Errorf("feature %s absent from %s limits", f.Feature, second.spec.name)
			continue
		}
		if f.Mode == other.mode && f.Detail == other.detail {
			continue
		}
		getter, known := capabilityGetters[f.Feature]
		if !known {
			t.Errorf("feature %s differs (%s/%s vs %s/%s) with no declaring capability", f.Feature, f.Mode, f.Detail, other.mode, other.detail)
			continue
		}
		va, vb := getter(first.spec.caps), getter(second.spec.caps)
		switch {
		case va != vb:
		case f.Mode == other.mode: // the same support, explained in each driver's own words
			t.Logf("feature %s is %s on both drivers, with different details", f.Feature, f.Mode)
		default:
			t.Errorf("feature %s differs (%s/%s vs %s/%s) but declared value matches (%s)", f.Feature, f.Mode, f.Detail, other.mode, other.detail, va)
		}
	}
}

func reportArrivalOrder(t *testing.T, first, second flipRun) {
	t.Helper()
	if slices.Equal(first.arrivalOrder, second.arrivalOrder) {
		t.Logf("DRIVER-FLIP arrival order identical: %s and %s", first.spec.name, second.spec.name)
		return
	}
	for i := range min(len(first.arrivalOrder), len(second.arrivalOrder)) {
		if first.arrivalOrder[i] != second.arrivalOrder[i] {
			t.Logf("DRIVER-FLIP arrival order differs at %d: %s=%s %s=%s", i+1, first.spec.name, first.arrivalOrder[i], second.spec.name, second.arrivalOrder[i])
			return
		}
	}
	t.Logf("DRIVER-FLIP arrival order length differs: %s=%d %s=%d", first.spec.name, len(first.arrivalOrder), second.spec.name, len(second.arrivalOrder))
}

// flipTopologyFor names every destination and entry point one run uses, so the harness can
// wait for them and later delete exactly those. It repeats the core's naming, so it must
// change when that does.
func flipTopologyFor(caps driver.Capabilities, env, topic, sub string) flipTopology {
	var topo flipTopology
	dlq := fmt.Sprintf("brokerkit.%s.%s.dlq.%s", env, topic, sub)
	for _, p := range flipPriorities {
		entry := fmt.Sprintf("brokerkit.%s.%s.%s", env, topic, p)
		main := entry
		if caps.Fanout == driver.FanoutAtPublish {
			main = fmt.Sprintf("brokerkit.%s.%s.%s.%s", env, topic, sub, p)
		}
		topo.entryPoints = append(topo.entryPoints, entry)
		topo.destinations = append(topo.destinations, main)
	}
	topo.destinations = append(topo.destinations, dlq, fmt.Sprintf("brokerkit.%s.unknown.dlq.%s", env, sub))
	if caps.NativeDLQ {
		topo.destinations = append(topo.destinations, dlq+".backstop")
	}
	for _, p := range flipPriorities {
		for tier := 1; tier <= flipRetryTiers; tier++ {
			topo.destinations = append(topo.destinations, fmt.Sprintf("brokerkit.%s.%s.%s.%s.retry.%d", env, topic, sub, p, tier))
		}
	}
	return topo
}

func purgeFlipDestinations(t *testing.T, spec flipSpec, destinations []string) {
	t.Helper()
	// Cleanup runs after the test context is cancelled, so it needs its own.
	ctx, cancel := context.WithTimeout(context.Background(), flipStepTimeout)
	defer cancel()
	conn, err := spec.driver.Open(ctx, driver.Config{Endpoints: []string{spec.endpoint}, ClientID: "brokerkit-driver-flip-cleanup", ConnectTimeout: 10 * time.Second})
	if err != nil {
		t.Logf("cleanup %s: open: %v", spec.name, err)
		return
	}
	defer func() { _ = conn.Close(ctx) }()
	maintenance, ok := conn.Admin().(driver.Maintenance)
	if !ok {
		return
	}
	var existing []string
	for _, dest := range destinations {
		if _, err := maintenance.Purge(ctx, dest); err == nil {
			existing = append(existing, dest)
		} else if !errors.Is(err, driver.ErrDestinationMissing) {
			t.Logf("cleanup %s: purge %s: %v", spec.name, dest, err)
		}
	}
	// A consumer group can hold membership briefly after its process exits, and Prune
	// refuses until that clears.
	for attempt := 0; attempt < flipPruneAttempts && len(existing) > 0; attempt++ {
		results, err := maintenance.Prune(ctx, existing)
		if err != nil {
			t.Logf("cleanup %s: prune: %v", spec.name, err)
			return
		}
		var remaining []string
		for _, r := range results {
			if !r.Deleted {
				remaining = append(remaining, r.Name)
			}
		}
		existing = remaining
		if len(existing) == 0 || flipClock.Sleep(ctx, flipPruneWait) != nil {
			break
		}
	}
	if len(existing) > 0 {
		t.Logf("cleanup %s: still present after %d prune attempts: %s", spec.name, flipPruneAttempts, strings.Join(existing, ", "))
	}
}

func writeArtifact(t *testing.T, path string, content []byte) {
	t.Helper()
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func flipEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func flipEnvInt(key string, fallback int) int {
	if v, err := strconv.Atoi(flipEnv(key, strconv.Itoa(fallback))); err == nil && v >= 1 {
		return v
	}
	return fallback
}
