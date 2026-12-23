package conformance

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

type fakeOptions struct {
	name                 string
	noMaintenance        bool
	failFullProfileSetup bool
	scanOrphans          bool
	recordConsumerCfgs   bool
	keepOnPrune          string
	describeErrName      string
	describeErr          error
	pruneRefusals        int
	pruneTransientErrors int
	prunePermanentError  bool
	pruneForever         bool
	opens                *int
}

type fakeDriver struct {
	conn *fakeConn
	opts fakeOptions
}

func (d fakeDriver) Name() string {
	if d.opts.name != "" {
		return d.opts.name
	}
	return "fake-conformance"
}

func (fakeDriver) Capabilities() driver.Capabilities { return driver.Capabilities{} }

func (d fakeDriver) Open(context.Context, driver.Config) (driver.Conn, error) {
	if d.opts.opens != nil {
		(*d.opts.opens)++
	}
	if d.conn != nil {
		return d.conn, nil
	}
	return newFakeConn(d.opts), nil
}

// fakeMessage is one queued message. deferred is fixed at publish, as a broker parks a
// message at publish, and the inspector counts it as Auxiliary.
type fakeMessage struct {
	message  driver.OutboundMessage
	deferred bool
}

type fakeConn struct {
	opts fakeOptions

	mu              sync.Mutex
	queues          map[string][]fakeMessage
	unsettled       map[string]int
	specs           map[string]driver.DestinationSpec
	consumers       map[string][]*fakeConsumer
	created         []string
	events          []string
	adminEvents     []string
	consumerConfigs []driver.ConsumerConfig
	attached        bool
	pruneCalls      int
	pruneDeadlines  []time.Time
}

func newFakeConn(opts fakeOptions) *fakeConn {
	return &fakeConn{
		opts:      opts,
		queues:    make(map[string][]fakeMessage),
		unsettled: make(map[string]int),
		specs:     make(map[string]driver.DestinationSpec),
		consumers: make(map[string][]*fakeConsumer),
	}
}

func (c *fakeConn) Capabilities() driver.Capabilities { return driver.Capabilities{} }
func (c *fakeConn) BrokerInfo() driver.BrokerInfo     { return driver.BrokerInfo{Kind: "fake-conformance"} }
func (c *fakeConn) Ping(context.Context) error        { return nil }
func (c *fakeConn) Close(context.Context) error       { return nil }

func (c *fakeConn) Admin() driver.Admin {
	base := fakeBaseAdmin{conn: c}
	if c.opts.noMaintenance {
		return base
	}
	return fakeMaintenanceAdmin{fakeBaseAdmin: base}
}

func (c *fakeConn) Producer(context.Context, driver.ProducerConfig) (driver.Producer, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	deferred := make(map[string]bool, len(c.specs))
	for name, spec := range c.specs {
		if spec.Delay > 0 {
			deferred[name] = true
		}
	}
	return &fakeProducer{conn: c, deferred: deferred}, nil
}

func (c *fakeConn) Consumer(_ context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.opts.recordConsumerCfgs {
		c.consumerConfigs = append(c.consumerConfigs, cfg)
	}
	capacity := max(cfg.Prefetch, 1)
	consumer := &fakeConsumer{
		conn:         c,
		messages:     make(chan driver.InboundMessage, capacity),
		errs:         make(chan error, 1),
		settlers:     make(map[*fakeSettler]struct{}),
		destinations: append([]string(nil), cfg.Destinations...),
		capacity:     capacity,
	}
	for _, destination := range cfg.Destinations {
		c.consumers[destination] = append(c.consumers[destination], consumer)
		queued := c.queues[destination]
		for len(queued) > 0 && consumer.outstanding < capacity {
			message := queued[0].message
			queued = queued[1:]
			settler := &fakeSettler{conn: c, consumer: consumer, destination: destination, message: message}
			consumer.settlers[settler] = struct{}{}
			consumer.messages <- driver.InboundMessage{
				Destination: destination,
				Body:        message.Body,
				Settle:      settler,
			}
			consumer.outstanding++
			c.unsettled[destination]++
		}
		c.queues[destination] = queued
	}
	return consumer, nil
}

func fakeInspector(raw driver.Conn) (Inspect, error) {
	conn, ok := raw.(*fakeConn)
	if !ok {
		return nil, errors.New("unexpected fake connection")
	}
	return fakeInspect(conn), nil
}

func fakeInspect(conn *fakeConn) Inspect {
	return func(_ context.Context, destination string) (BrokerView, error) {
		messages, ok := conn.queues[destination]
		if !ok {
			return BrokerView{}, &driver.Error{Driver: "fake-conformance", Op: "inspect", K: driver.KindNotFound, Err: driver.ErrDestinationMissing}
		}
		var ready, auxiliary int64
		for _, message := range messages {
			if message.deferred {
				auxiliary++
				continue
			}
			ready++
		}
		return BrokerView{Ready: ready, Auxiliary: auxiliary, Unsettled: int64(conn.unsettled[destination])}, nil
	}
}

type fakeProducer struct {
	conn         *fakeConn
	recordEvents bool
	deferred     map[string]bool
}

func (p *fakeProducer) Publish(_ context.Context, messages ...driver.OutboundMessage) error {
	p.conn.mu.Lock()
	defer p.conn.mu.Unlock()
	for _, message := range messages {
		if _, exists := p.conn.queues[message.Destination]; !exists {
			return &driver.Error{Driver: "fake-conformance", Op: "publish", K: driver.KindNotFound, Err: driver.ErrDestinationMissing}
		}
	}
	for _, message := range messages {
		deferred := p.deferred[message.Destination]
		if !deferred && p.deferred == nil {
			deferred = p.conn.specs[message.Destination].Delay > 0
		}
		if !deferred {
			delivered := false
			for _, consumer := range p.conn.consumers[message.Destination] {
				if consumer.stopped || consumer.outstanding >= consumer.capacity {
					continue
				}
				settler := &fakeSettler{conn: p.conn, consumer: consumer, destination: message.Destination, message: message}
				consumer.settlers[settler] = struct{}{}
				consumer.messages <- driver.InboundMessage{
					Destination: message.Destination,
					Body:        message.Body,
					Settle:      settler,
				}
				consumer.outstanding++
				p.conn.unsettled[message.Destination]++
				delivered = true
				break
			}
			if delivered {
				continue
			}
		}
		p.conn.queues[message.Destination] = append(p.conn.queues[message.Destination], fakeMessage{message: message, deferred: deferred})
	}
	return nil
}

func (p *fakeProducer) Close(context.Context) error {
	if p.recordEvents {
		p.conn.events = append(p.conn.events, "producer-close")
	}
	return nil
}

type fakeConsumer struct {
	conn         *fakeConn
	messages     chan driver.InboundMessage
	errs         chan error
	destinations []string
	capacity     int
	outstanding  int
	stopped      bool
	settlers     map[*fakeSettler]struct{}
	refuseStop   string // destination to re-enqueue on Release when non-empty
}

func (c *fakeConsumer) Messages() <-chan driver.InboundMessage { return c.messages }
func (c *fakeConsumer) Errors() <-chan error                   { return c.errs }
func (*fakeConsumer) Pause(...string) error                    { return nil }
func (*fakeConsumer) Resume(...string) error                   { return nil }
func (*fakeConsumer) Drain(context.Context) error              { return nil }
func (*fakeConsumer) Lag(context.Context) (map[string]int64, error) {
	return nil, nil
}

func (c *fakeConsumer) Stop(context.Context) error {
	if c.refuseStop != "" {
		c.conn.events = append(c.conn.events, "stop")
		c.conn.attached = true
		return driver.ErrResourcesOutstanding
	}
	if c.outstanding != 0 {
		return errors.New("fake consumer has unsettled messages")
	}
	if !c.stopped {
		c.stopped = true
		close(c.messages)
		close(c.errs)
	}
	return nil
}

func (c *fakeConsumer) Release(context.Context) error {
	if c.refuseStop != "" {
		c.conn.events = append(c.conn.events, "release")
		c.conn.attached = false
		c.conn.queues[c.refuseStop] = append(c.conn.queues[c.refuseStop], fakeMessage{message: driver.OutboundMessage{Body: []byte("released")}})
		return nil
	}
	if c.stopped {
		return nil
	}
	for settler := range c.settlers {
		if settler.settled {
			continue
		}
		settler.settled = true
		delete(c.settlers, settler)
		c.outstanding--
		c.conn.unsettled[settler.destination]--
		c.conn.queues[settler.destination] = append([]fakeMessage{{message: settler.message}}, c.conn.queues[settler.destination]...)
	}
	c.stopped = true
	close(c.messages)
	close(c.errs)
	return nil
}

type fakeSettler struct {
	conn        *fakeConn
	consumer    *fakeConsumer
	destination string
	message     driver.OutboundMessage
	settled     bool
}

func (s *fakeSettler) Ack(context.Context) error                      { return s.settle() }
func (s *fakeSettler) Nack(context.Context, driver.NackOptions) error { return s.settle() }
func (s *fakeSettler) settle() error {
	if s.settled {
		return errors.New("already settled")
	}
	s.settled = true
	delete(s.consumer.settlers, s)
	s.consumer.outstanding--
	s.conn.unsettled[s.destination]--
	return nil
}

type fakeBaseAdmin struct{ conn *fakeConn }

func (a fakeBaseAdmin) EnsureTopology(_ context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	var diff driver.TopologyDiff
	if a.conn.opts.failFullProfileSetup && len(spec.Destinations) == 1 && strings.Contains(spec.Destinations[0].Name, ".full.") {
		return diff, errors.New("deliberate full profile setup failure")
	}
	if a.conn.opts.scanOrphans && len(spec.Scope) != 0 && len(spec.Destinations) == 0 {
		for _, name := range slices.Sorted(maps.Keys(a.conn.queues)) {
			for _, scope := range spec.Scope {
				if strings.HasPrefix(name, scope) {
					diff.Orphaned = append(diff.Orphaned, driver.OrphanedDestination{Name: name, Messages: int64(len(a.conn.queues[name]))})
					break
				}
			}
		}
		return diff, nil
	}
	if spec.Policy == driver.TopologyNone {
		return diff, nil
	}
	if spec.Policy == driver.TopologyVerify {
		for _, destination := range spec.Destinations {
			declared, exists := a.conn.specs[destination.Name]
			if !exists {
				return diff, &driver.Error{
					Driver: "fake-conformance", Op: "ensure_topology", K: driver.KindNotFound,
					Err: fmt.Errorf("%s: %w", destination.Name, driver.ErrDestinationMissing),
				}
			}
			diff.ExistingDestinations = append(diff.ExistingDestinations, destination.Name)
			if declared.DeliveryLimit != destination.DeliveryLimit {
				diff.Drifted = append(diff.Drifted, driver.ArgumentDrift{
					Name: destination.Name, Argument: "x-delivery-limit",
					Want: fmt.Sprint(destination.DeliveryLimit), Got: fmt.Sprint(declared.DeliveryLimit),
				})
			}
		}
		return diff, nil
	}
	inSpec := make(map[string]bool, len(spec.Destinations))
	for _, destination := range spec.Destinations {
		inSpec[destination.Name] = true
		if _, exists := a.conn.queues[destination.Name]; exists {
			// A redeclare can add a delay, so the spec follows the latest declaration
			// while queued messages keep the state they were published with.
			a.conn.specs[destination.Name] = destination
			diff.ExistingDestinations = append(diff.ExistingDestinations, destination.Name)
			continue
		}
		a.conn.queues[destination.Name] = nil
		a.conn.specs[destination.Name] = destination
		diff.CreatedDestinations = append(diff.CreatedDestinations, destination.Name)
	}
	if a.conn.opts.scanOrphans {
		if len(spec.Scope) == 0 {
			diff.OrphanScanError = "orphan scanning disabled: empty scope"
		} else {
			for _, name := range slices.Sorted(maps.Keys(a.conn.queues)) {
				if inSpec[name] {
					continue
				}
				for _, scope := range spec.Scope {
					if strings.HasPrefix(name, scope) {
						diff.Orphaned = append(diff.Orphaned, driver.OrphanedDestination{Name: name, Messages: int64(len(a.conn.queues[name]))})
						break
					}
				}
			}
		}
	}
	a.conn.created = append(a.conn.created, diff.CreatedDestinations...)
	return diff, nil
}

func (a fakeBaseAdmin) DescribeTopology(_ context.Context, names []string) (driver.TopologyState, error) {
	depth := make(map[string]int64, len(names))
	for _, name := range names {
		a.conn.adminEvents = append(a.conn.adminEvents, "describe:"+name)
		if a.conn.opts.describeErr != nil && strings.Contains(name, a.conn.opts.describeErrName) {
			return driver.TopologyState{}, a.conn.opts.describeErr
		}
		queue, exists := a.conn.queues[name]
		if !exists {
			return driver.TopologyState{}, &driver.Error{
				Driver: "fake-conformance", Op: "describe", K: driver.KindNotFound, Err: driver.ErrDestinationMissing,
			}
		}
		depth[name] = int64(len(queue))
	}
	return driver.TopologyState{Depth: depth}, nil
}

type fakeMaintenanceAdmin struct{ fakeBaseAdmin }

func (a fakeMaintenanceAdmin) Purge(_ context.Context, destination string) (int64, error) {
	a.conn.events = append(a.conn.events, "purge")
	count := int64(len(a.conn.queues[destination]))
	a.conn.queues[destination] = nil
	return count, nil
}

func (a fakeMaintenanceAdmin) Prune(ctx context.Context, names []string) ([]driver.PruneResult, error) {
	a.conn.events = append(a.conn.events, "prune")
	a.conn.pruneCalls++
	deadline, _ := ctx.Deadline()
	a.conn.pruneDeadlines = append(a.conn.pruneDeadlines, deadline)
	results := make([]driver.PruneResult, 0, len(names))
	for _, name := range names {
		a.conn.adminEvents = append(a.conn.adminEvents, "prune:"+name)
		// Models a driver that reports a deletion it did not perform.
		if a.conn.opts.keepOnPrune != "" && strings.Contains(name, a.conn.opts.keepOnPrune) {
			results = append(results, driver.PruneResult{Name: name, Deleted: true})
			continue
		}
		if _, exists := a.conn.queues[name]; !exists {
			results = append(results, driver.PruneResult{Name: name, Reason: "destination does not exist"})
			continue
		}
		if a.conn.opts.prunePermanentError {
			return nil, &driver.Error{Driver: "fake-conformance", Op: "prune", K: driver.KindFatal, Err: errors.New("permanent prune error")}
		}
		if a.conn.pruneCalls <= a.conn.opts.pruneTransientErrors {
			return nil, &driver.Error{Driver: "fake-conformance", Op: "prune", K: driver.KindTransient, Err: errors.New("transient prune error")}
		}
		if a.conn.opts.pruneForever {
			<-ctx.Done()
			return nil, &driver.Error{Driver: "fake-conformance", Op: "prune", K: driver.KindTransient, Err: ctx.Err()}
		}
		if a.conn.opts.pruneRefusals > 0 && a.conn.pruneCalls <= a.conn.opts.pruneRefusals {
			results = append(results, driver.PruneResult{Name: name, Reason: "consumer attached"})
			continue
		}
		if a.conn.attached || a.conn.unsettled[name] != 0 {
			results = append(results, driver.PruneResult{Name: name, Reason: "consumer attached"})
			continue
		}
		delete(a.conn.queues, name)
		results = append(results, driver.PruneResult{Name: name, Deleted: true})
	}
	return results, nil
}

// useOnlyGroups replaces the manifest for one test and restores it on cleanup.
func useOnlyGroups(t *testing.T, entries ...manifestEntry) {
	t.Helper()
	manifest := groupManifest
	groupManifest = entries
	t.Cleanup(func() { groupManifest = manifest })
}

type fatalAbort struct{}

// recordingReporter captures Run's failure, log, and subtest events in-process
// without failing the parent testing.T.
type recordingReporter struct {
	t        *testing.T
	prefix   string
	mu       *sync.Mutex
	lines    *[]string
	subtests *[]string
	failed   bool
	cleanups []func()
	failWhen func(subtestName string) bool
}

func newRecordingReporter(t *testing.T, failWhen func(string) bool) *recordingReporter {
	t.Helper()
	return &recordingReporter{
		t:        t,
		mu:       &sync.Mutex{},
		lines:    &[]string{},
		subtests: &[]string{},
		failWhen: failWhen,
	}
}

func (*recordingReporter) Helper() {}
func (r *recordingReporter) testingT() *testing.T {
	return r.t
}

func (r *recordingReporter) record(msg string) {
	r.mu.Lock()
	*r.lines = append(*r.lines, r.prefix+msg)
	r.mu.Unlock()
}

func (r *recordingReporter) output() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(*r.lines, "\n")
}

func (r *recordingReporter) sawSubtest(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Contains(*r.subtests, name)
}

func (r *recordingReporter) Fatalf(format string, args ...any) {
	r.failed = true
	r.record(fmt.Sprintf(format, args...))
	panic(fatalAbort{})
}

func (r *recordingReporter) Fatal(args ...any) {
	r.failed = true
	r.record(fmt.Sprint(args...))
	panic(fatalAbort{})
}

func (r *recordingReporter) Errorf(format string, args ...any) {
	r.failed = true
	r.record(fmt.Sprintf(format, args...))
}

func (r *recordingReporter) Error(args ...any) {
	r.failed = true
	r.record(fmt.Sprint(args...))
}

func (r *recordingReporter) Logf(format string, args ...any) {
	r.record(fmt.Sprintf(format, args...))
}

func (r *recordingReporter) Cleanup(fn func()) {
	r.cleanups = append(r.cleanups, fn)
}

func (r *recordingReporter) runCleanups() {
	for _, fn := range slices.Backward(r.cleanups) {
		fn()
	}
	r.cleanups = nil
}

func (r *recordingReporter) runSubtest(name string, fn func(testReporter)) bool {
	fullName := name
	if r.prefix != "" {
		fullName = r.prefix + name
	}
	r.mu.Lock()
	*r.subtests = append(*r.subtests, name)
	r.mu.Unlock()
	sub := &recordingReporter{
		t:        r.t,
		prefix:   fullName + "/",
		mu:       r.mu,
		lines:    r.lines,
		subtests: r.subtests,
		failWhen: r.failWhen,
	}
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				if _, ok := rec.(fatalAbort); !ok {
					panic(rec)
				}
			}
			sub.runCleanups()
		}()
		fn(sub)
		if r.failWhen != nil && r.failWhen(fullName) {
			sub.failed = true
		}
	}()
	if sub.failed {
		r.failed = true
	}
	return !sub.failed
}

func runCapturing(t *testing.T, suite Suite, failWhen func(string) bool) (report Report, output string, failed bool, rec *recordingReporter) {
	t.Helper()
	rec = newRecordingReporter(t, failWhen)
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(fatalAbort); !ok {
					panic(r)
				}
			}
			rec.runCleanups()
		}()
		report = runWith(rec, suite)
	}()
	return report, rec.output(), rec.failed, rec
}
