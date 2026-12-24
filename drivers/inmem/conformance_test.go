package inmem

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/driver/conformance"
	"github.com/bktrung/brokerkit/internal/clock"
)

// stabilityWindow is shorter than the suite's default because an in-memory
// dispatch takes microseconds, not a broker round trip.
const stabilityWindow = 25 * time.Millisecond

func newInspector(raw driver.Conn) (conformance.Inspect, error) {
	c, ok := raw.(*conn)
	if !ok {
		return nil, errors.New("inmem conformance inspector received a different connection")
	}
	return func(ctx context.Context, destination string) (conformance.BrokerView, error) {
		if err := ctx.Err(); err != nil {
			return conformance.BrokerView{}, err
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		item, ok := c.destinations[destination]
		if !ok {
			return conformance.BrokerView{}, driver.ErrDestinationMissing
		}
		var unsettled int64
		for cs := range item.consumers {
			unsettled += int64(cs.unsettled[destination])
		}
		now := c.clock.Now()
		var ready, auxiliary int64
		for _, msg := range item.messages {
			if !msg.due.IsZero() && now.Before(msg.due) {
				auxiliary++
				continue
			}
			ready++
		}
		return conformance.BrokerView{Ready: ready, Unsettled: unsettled, Auxiliary: auxiliary}, nil
	}, nil
}

func newFaultInjector(raw driver.Conn) (conformance.FaultInjector, error) {
	c, ok := raw.(*conn)
	if !ok {
		return nil, errors.New("inmem conformance injector received a different connection")
	}
	return func(ctx context.Context, kind conformance.FaultKind) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		switch kind {
		case conformance.FaultPublishFailure:
			c.failPublish = true
		case conformance.FaultConnectionDrop:
			c.dropInFlightLocked("connection")
		case conformance.FaultLaneChannelClose:
			c.dropLaneLocked("lane channel")
		case conformance.FaultDeliveryFailure:
			c.dropInFlightLocked("delivery")
		case conformance.FaultFatalPublish:
			c.failPublishFatal = true
		case conformance.FaultCloseFailure:
			c.closeFault = true
		default:
			return errors.New("unsupported conformance fault")
		}
		return nil
	}, nil
}

func (c *conn) dropLaneLocked(op string) {
	var target *consumer
	var destination string
	for item := range c.consumers {
		if len(item.destinations) < 2 {
			continue
		}
		for _, name := range item.destinations {
			if destination == "" || name < destination {
				target, destination = item, name
			}
		}
	}
	if target == nil {
		return
	}
	now := c.clock.Now()
	deliveries := sortedInflight(target.inflight, func(d *settler) bool {
		return d.message.message.Destination == destination
	})
	for _, delivery := range deliveries {
		c.requeueDeliveryLocked(delivery, now)
	}
	if dest, ok := c.destinations[destination]; ok {
		delete(dest.consumers, target)
		for i, item := range dest.order {
			if item == target {
				dest.order = append(dest.order[:i], dest.order[i+1:]...)
				break
			}
		}
	}
	select {
	case target.errs <- classify(op, driver.KindTransient, errors.New("injected lane channel closure")):
	default:
	}
	c.dispatchLocked()
	c.signalWake()
}

type deadlineFixture struct {
	conn *conn
	fake *clock.Fake
}

func newDeadlineFixture(raw driver.Conn) (conformance.DeadlineFixture, error) {
	c, ok := raw.(*conn)
	if !ok {
		return nil, errors.New("inmem conformance deadline fixture received a different connection")
	}
	fake, ok := c.clock.(*clock.Fake)
	if !ok {
		return nil, errors.New("inmem conformance deadline fixture requires a fake clock")
	}
	return &deadlineFixture{conn: c, fake: fake}, nil
}

func (f *deadlineFixture) Consumer(ctx context.Context, deadline time.Duration, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	return f.conn.newConsumer(ctx, cfg, deadline)
}

func (f *deadlineFixture) Now() time.Time { return f.fake.Now() }

func (f *deadlineFixture) Advance(duration time.Duration) {
	f.fake.Advance(duration)
	f.conn.mu.Lock()
	f.conn.expireDeadlinesLocked()
	f.conn.dispatchLocked()
	f.conn.signalWake()
	f.conn.mu.Unlock()
}

func TestInspectorSeparatesDeferredMessages(t *testing.T) {
	const dest = "conformance.inspector.deferred"
	ctx, raw, p := openTest(t, nil, driver.DestinationSpec{Name: dest})
	t.Cleanup(func() { _ = p.Close(ctx); _ = raw.Close(ctx) })
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: dest})
	// Redeclared with a delay, so the second message parks while the first stays ready.
	_, err := raw.Admin().EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest, Delay: time.Hour}}})
	require.NoError(t, err)
	mustPublish(t, ctx, p, driver.OutboundMessage{Destination: dest})
	inspect, err := newInspector(raw)
	require.NoError(t, err)
	view, err := inspect(ctx, dest)
	require.NoError(t, err)
	require.Equal(t, int64(1), view.Ready)
	require.Equal(t, int64(1), view.Auxiliary)
}

func TestConformance(t *testing.T) {
	t.Parallel()
	var output bytes.Buffer
	report := runConformance(t, Driver{clock: clock.NewFake(clock.NewReal().Now())})
	assertOnlyBacklogSkips(t, report)
	assertEveryCapabilityHasEvidence(t, report)
	require.NoError(t, report.WriteMarkdown(&output))
	t.Log(output.String())
}

func TestConformanceMinimalCapabilities(t *testing.T) {
	t.Parallel()
	assertEveryCapabilityHasEvidence(t, runConformance(t, Driver{clock: clock.NewFake(clock.NewReal().Now()), minimal: true}))
}

func runConformance(t *testing.T, candidate Driver) conformance.Report {
	t.Helper()
	return conformance.Run(t, conformance.Suite{
		Driver:             candidate,
		Config:             driver.Config{},
		NewInspector:       newInspector,
		NewFaultInjector:   newFaultInjector,
		NewDeadlineFixture: newDeadlineFixture,
		StabilityWindow:    stabilityWindow,
	})
}

// assertEveryCapabilityHasEvidence pins the capability rows of both profiles, so
// a probe that returns early without recording its result is noticed.
func assertEveryCapabilityHasEvidence(t *testing.T, report conformance.Report) {
	t.Helper()
	recorded := make(map[conformance.Profile][]string)
	for _, result := range report.Capabilities {
		recorded[result.Profile] = append(recorded[result.Profile], result.Capability)
	}
	for _, profile := range []conformance.Profile{conformance.ProfileFull, conformance.ProfileStrictPortability} {
		require.ElementsMatch(t, []string{
			"PerMessageAck", "PerMessageAck/independent",
			"OrderedByKey", "OrderedByKey/receipt", "OrderedByPartition",
			"Fanout", "Fanout/delivery",
			"NativeDelay", "NativeDelay/delivery",
			"NativeDeliveryCount", "NativeDeliveryCount/redelivery",
			"NativeDLQ", "NackRequeueFalse/settlement",
			"ConsumerScaling", "ConsumerScaling/delivery",
			"LagQueryable", "LagQueryable/query",
			"MaxMessageBytes", "MaxMessageBytes/probe",
			"MaxHeaderBytes", "MaxHeaderBytes/probe",
			"Exclusive/competition",
		}, recorded[profile], "%s profile", profile)
	}
}

// assertOnlyBacklogSkips pins the exact skips. The strict profile turns backlog
// reporting off; any other skip means the suite stopped seeing something the
// driver implements.
func assertOnlyBacklogSkips(t *testing.T, report conformance.Report) {
	t.Helper()
	require.Len(t, report.Profiles, 2)
	skipped := make(map[conformance.Profile][]string)
	for _, profile := range report.Profiles {
		for _, group := range profile.Groups {
			for _, skip := range group.Skipped {
				skipped[profile.Profile] = append(skipped[profile.Profile], group.Name+"/"+skip.Name)
			}
		}
	}
	require.Empty(t, skipped[conformance.ProfileFull])
	require.ElementsMatch(t, []string{
		"enqueue/backlog counts match Lag",
		"enqueue/backlog head is in the publish window or unknown",
		"enqueue/empty destination has an unknown backlog head",
		"enqueue/backlog head does not get younger",
	}, skipped[conformance.ProfileStrictPortability])
}

// TestConformanceBoundedTiming runs the real bounded-lateness check in a child process,
// because a deliberately early or late driver must fail a testing.T without failing this
// test.
func TestConformanceBoundedTiming(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"publication-latency", "early", "late"} {
		t.Run(mode, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestConformanceBoundedTimingHelper$/^(full|strict)$/^deferred$/.*bounded.*", "-test.v") //nolint:gosec // intentionally re-executes the test binary.
			cmd.Env = append(os.Environ(), "INMEM_BOUNDED_TIMING_MODE="+mode)
			output, err := cmd.CombinedOutput()
			status := "PASS"
			if mode == "publication-latency" {
				require.NoError(t, err, "%s", output)
			} else {
				status = "FAIL"
				require.Error(t, err, "%s", output)
				require.Contains(t, string(output), "ReceivedAt=")
			}
			for _, profile := range []string{"full", "strict"} {
				require.Contains(t, string(output), "--- "+status+": TestConformanceBoundedTimingHelper/"+profile+"/deferred/deferred_delivery_is_bounded_in_lateness")
			}
		})
	}
}

func TestConformanceBoundedTimingHelper(t *testing.T) {
	mode := os.Getenv("INMEM_BOUNDED_TIMING_MODE")
	if mode == "" {
		return
	}
	fake := clock.NewFake(clock.NewReal().Now())
	conformance.Run(t, conformance.Suite{
		Driver: boundedTimingDriver{Driver: Driver{clock: fake}, mode: mode, fake: fake},
		NewInspector: func(raw driver.Conn) (conformance.Inspect, error) {
			return newInspector(raw.(*boundedTimingConn).conn)
		},
		NewDeadlineFixture: func(raw driver.Conn) (conformance.DeadlineFixture, error) {
			fixture, err := newDeadlineFixture(raw.(*boundedTimingConn).conn)
			if err != nil {
				return nil, err
			}
			return boundedTimingFixture{DeadlineFixture: fixture, mode: mode}, nil
		},
		StabilityWindow: stabilityWindow,
	})
}

type boundedTimingDriver struct {
	Driver
	mode string
	fake *clock.Fake
}

func (d boundedTimingDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	raw, err := d.Driver.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &boundedTimingConn{conn: raw.(*conn), mode: d.mode, fake: d.fake}, nil
}

type boundedTimingConn struct {
	*conn
	mode string
	fake *clock.Fake
}

func (c *boundedTimingConn) Producer(ctx context.Context, cfg driver.ProducerConfig) (driver.Producer, error) {
	p, err := c.conn.Producer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return boundedTimingProducer{Producer: p, conn: c}, nil
}

type boundedTimingProducer struct {
	driver.Producer
	conn *boundedTimingConn
}

func (p boundedTimingProducer) Publish(ctx context.Context, messages ...driver.OutboundMessage) error {
	for _, msg := range messages {
		if !strings.HasSuffix(msg.Destination, ".bounded-late") {
			continue
		}
		switch p.conn.mode {
		case "publication-latency":
			// Publishing takes one second before the broker accepts, so the message is
			// really due one second later than the check's first clock sample.
			p.conn.fake.Advance(time.Second)
		case "early":
			p.conn.mu.Lock()
			p.conn.destinations[msg.Destination].spec.Delay = 0
			p.conn.mu.Unlock()
		case "late":
			p.conn.mu.Lock()
			p.conn.destinations[msg.Destination].spec.Delay = 1250 * time.Millisecond
			p.conn.mu.Unlock()
		}
	}
	return p.Producer.Publish(ctx, messages...)
}

type boundedTimingFixture struct {
	conformance.DeadlineFixture
	mode string
}

func (f boundedTimingFixture) Advance(duration time.Duration) {
	// Advance far enough to release the late delivery, so the check rejects its
	// ReceivedAt instead of timing out.
	if f.mode == "late" {
		duration += time.Second
	}
	f.DeadlineFixture.Advance(duration)
}

func TestPublisherOnlyClientReachesSeparateSubscriber(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := testBrokerConfig("orders", "publisher-topology-test", time.Minute, 5*time.Second, 10*time.Second)
	shared := NewShared()
	publisher, err := brokerkit.New(ctx, cfg, brokerkit.WithDriver(shared), brokerkit.WithPublishTopics("orders.created"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = publisher.Close(context.Background()) })
	subscriber, err := brokerkit.New(ctx, cfg, brokerkit.WithDriver(shared), brokerkit.WithTopology(brokerkit.TopologyNone))
	require.NoError(t, err)
	t.Cleanup(func() { _ = subscriber.Close(context.Background()) })

	handled := make(chan struct{})
	var once sync.Once
	runner, err := subscriber.Subscribe(ctx, brokerkit.Subscription{
		Name: "orders-worker", Topics: []string{"orders.created"}, Concurrency: 1, Prefetch: 1,
		Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}, Retry: brokerkit.RetryConfig{MaxAttempts: 1},
		Handlers: map[string]brokerkit.Handler{
			"orders.created.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				once.Do(func() { close(handled) })
				return nil
			}),
		},
	})
	require.NoError(t, err)
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()
	_, err = publisher.Publisher().Publish(ctx, "orders.created.v1", map[string]string{"id": "o1"})
	require.NoError(t, err)
	waitSettlementSignal(t, handled, "separate subscriber did not receive publisher-only message")
	require.NoError(t, publisher.Close(context.Background()))
	require.NoError(t, subscriber.Health(context.Background()))
	cancel()
	timer := clock.NewReal().Timer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-runDone:
	case <-timer.C:
		t.Fatal("subscriber runner did not stop")
	}
}
