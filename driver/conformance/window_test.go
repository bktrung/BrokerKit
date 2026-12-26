package conformance

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

// defect is one way for logDriver to break a promise the window group checks.
type defect string

const (
	defectNone           defect = "none"
	defectCommitsHighest defect = "commits the highest acknowledged position"
	defectForgetsOnStop  defect = "stops without storing the last positions"
	defectJoinsLate      defect = "stops without storing the last positions, and joins late"
	defectSkipsRequeued  defect = "commits past a message that was handed back"
	defectOverlaps       defect = "ignores ordering by partition"
	defectBlocksKeys     defect = "holds every key behind a busy one"
	defectRequeuesLast   defect = "requeues behind the next message"
	defectStartsLost     defect = "starts a delivery it gave back"
	defectAcceptsAll     defect = "accepts an ordering it does not offer"

	// onePerPartition is no defect: a driver may do so if it declares it.
	onePerPartition defect = "hands out one message at a time"
)

func TestWindowChecksCatchBrokenDrivers(t *testing.T) {
	for broken, check := range map[defect]string{
		defectNone:           "",
		onePerPartition:      "",
		defectCommitsHighest: "an unfinished message returns after later ones were acknowledged",
		defectForgetsOnStop:  "Stop stores acknowledgements made in any order",
		defectJoinsLate:      "Stop stores acknowledgements made in any order",
		defectSkipsRequeued:  "Stop leaves a message handed back to the next consumer",
		defectOverlaps:       "partition ordering keeps one message outstanding",
		defectBlocksKeys:     "a busy key does not hold back another key",
		defectRequeuesLast:   "a requeued message returns before later ones with its key",
		defectStartsLost:     "a delivery cannot start after the consumer gave it back",
		defectAcceptsAll:     "an ordering the driver does not offer is refused",
	} {
		t.Run(string(broken), func(t *testing.T) {
			t.Parallel()
			// A check fails the testing.T it runs under, so a broken driver needs a process of its own.
			cmd := exec.Command(os.Args[0], "-test.run=^TestWindowChecksHelper$/^full$", "-test.v") //nolint:gosec // re-executes the test binary.
			cmd.Env = append(os.Environ(), "WINDOW_DEFECT="+string(broken))
			output, err := cmd.CombinedOutput()
			if check == "" {
				if err != nil {
					t.Fatalf("the correct driver failed:\n%s", output)
				}
				want := 0
				if broken == onePerPartition {
					want = 4 // the checks that need several messages, and no others
				}
				if skipped := strings.Count(string(output), "--- SKIP: TestWindowChecksHelper/full/"); skipped != want {
					t.Fatalf("%d checks were skipped, want %d:\n%s", skipped, want, output)
				}
				return
			}
			want := "--- FAIL: TestWindowChecksHelper/full/window/" + strings.ReplaceAll(check, " ", "_")
			if err == nil || !strings.Contains(string(output), want) {
				t.Fatalf("output has no %q:\n%s", want, output)
			}
		})
	}
}

func TestWindowChecksHelper(t *testing.T) {
	broken := defect(os.Getenv("WINDOW_DEFECT"))
	if broken == "" {
		t.Skip("run by TestWindowChecksCatchBrokenDrivers")
	}
	useOnlyGroups(t, manifestEntry{name: "window", declared: 8, run: runWindow})
	waitTimeout = 500 * time.Millisecond // this process runs nothing else
	Run(t, Suite{
		Driver: &logDriver{defect: broken, topics: map[string]*logTopic{}}, NewInspector: inspectLog,
		OnePerPartition: broken == onePerPartition, StabilityWindow: logStabilityWindow,
	})
}

const logStabilityWindow = 100 * time.Millisecond

// logDriver is a broker of one-partition logs that stores one position per group, like Kafka.
// It is its own connection, producer and admin.
type logDriver struct {
	defect defect
	mu     sync.Mutex
	topics map[string]*logTopic
}

type logTopic struct {
	records  []driver.OutboundMessage
	stored   map[string]int // by group
	consumer *logConsumer
	done     int
	opened   bool // a consumer has existed
}

func (*logDriver) Name() string { return "log" }
func (d *logDriver) Capabilities() driver.Capabilities {
	return driver.Capabilities{OrderedByKey: d.defect != defectAcceptsAll, OrderedByPartition: true, ConsumerScaling: driver.ScalingFree}
}
func (d *logDriver) Open(context.Context, driver.Config) (driver.Conn, error) { return d, nil }
func (*logDriver) BrokerInfo() driver.BrokerInfo                              { return driver.BrokerInfo{Kind: "log"} }

func (d *logDriver) Producer(context.Context, driver.ProducerConfig) (driver.Producer, error) {
	return d, nil
}
func (d *logDriver) Admin() driver.Admin         { return d }
func (*logDriver) Ping(context.Context) error    { return nil }
func (d *logDriver) Close(context.Context) error { return nil }

func (d *logDriver) EnsureTopology(_ context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, destination := range spec.Destinations {
		if d.topics[destination.Name] == nil {
			d.topics[destination.Name] = &logTopic{stored: map[string]int{}}
		}
	}
	return driver.TopologyDiff{}, nil
}

func (d *logDriver) DescribeTopology(context.Context, []string) (driver.TopologyState, error) {
	return driver.TopologyState{}, nil
}

func (d *logDriver) Publish(_ context.Context, messages ...driver.OutboundMessage) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, message := range messages {
		topic := d.topics[message.Destination]
		topic.records = append(topic.records, message)
		if topic.consumer != nil {
			topic.consumer.pump()
		}
	}
	return nil
}

func inspectLog(raw driver.Conn) (Inspect, error) {
	d := raw.(*logDriver)
	return func(_ context.Context, name string) (BrokerView, error) {
		d.mu.Lock()
		defer d.mu.Unlock()
		topic := d.topics[name]
		view := BrokerView{Ready: int64(len(topic.records) - topic.done)}
		if topic.consumer != nil {
			view.Unsettled = int64(topic.consumer.outstanding())
			view.Ready -= view.Unsettled
		}
		return view, nil
	}, nil
}

func (d *logDriver) Consumer(_ context.Context, cfg driver.ConsumerConfig) (driver.Consumer, error) {
	if cfg.Ordering == driver.OrderingKey && !cfg.Effective.OrderedByKey && d.defect != defectAcceptsAll {
		return nil, &driver.Error{Driver: "log", Op: "consumer", K: driver.KindFatal, Err: driver.ErrUnsupported}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	topic := d.topics[cfg.Destinations[0]]
	c := &logConsumer{
		driver: d, cfg: cfg, topic: topic,
		messages: make(chan driver.InboundMessage, 100), errs: make(chan error),
	}
	c.stored = topic.stored[cfg.Group]
	for range c.stored {
		c.entries = append(c.entries, logAcked)
	}
	topic.consumer = c
	if d.defect == defectJoinsLate && c.stored == 0 && topic.opened {
		c.joining = true
		time.AfterFunc(2*logStabilityWindow, func() {
			d.mu.Lock()
			defer d.mu.Unlock()
			c.joining = false
			c.pump()
		})
	}
	topic.opened = true
	c.pump()
	return c, nil
}

type logEntry int

const (
	logWaiting logEntry = iota
	logDelivered
	logAcked
)

type logConsumer struct {
	driver   *logDriver
	cfg      driver.ConsumerConfig
	topic    *logTopic
	entries  []logEntry // by position
	stored   int
	last     int // the message requeued last, plus one
	closed   bool
	joining  bool // it gets nothing yet
	draining bool
	messages chan driver.InboundMessage
	errs     chan error
}

func (c *logConsumer) outstanding() (n int) {
	for _, entry := range c.entries {
		if entry == logDelivered {
			n++
		}
	}
	return n
}

// pump delivers what the ordering allows. The caller holds the driver's lock.
func (c *logConsumer) pump() {
	for len(c.entries) < len(c.topic.records) {
		c.entries = append(c.entries, logWaiting)
	}
	ordering, broken := c.cfg.Ordering, c.driver.defect
	if broken == onePerPartition {
		ordering = driver.OrderingPartition
	}
	busy := map[string]bool{}
	for i, entry := range c.entries {
		if c.closed || c.joining || c.draining || c.outstanding() >= c.cfg.Prefetch {
			return
		}
		key := string(c.topic.records[i].Key)
		if ordering == driver.OrderingPartition && broken != defectOverlaps || ordering == driver.OrderingKey && broken == defectBlocksKeys {
			key = ""
		}
		skip := ordering != driver.OrderingNone && broken != defectOverlaps && busy[key]
		if broken == defectRequeuesLast && c.last == i+1 && i+1 < len(c.entries) && c.entries[i+1] == logWaiting {
			c.last = 0
			continue
		}
		if entry == logDelivered || entry == logWaiting {
			busy[key] = true
		}
		if entry != logWaiting || skip {
			continue
		}
		c.entries[i] = logDelivered
		c.messages <- driver.InboundMessage{
			Destination: c.cfg.Destinations[0], Key: c.topic.records[i].Key, Body: c.topic.records[i].Body,
			DeliveryCount: -1, Ref: driver.BrokerRef{Offset: int64(i), Raw: "log"}, Settle: &logSettler{consumer: c, position: i},
		}
	}
}

func (c *logConsumer) Messages() <-chan driver.InboundMessage { return c.messages }
func (c *logConsumer) Errors() <-chan error                   { return c.errs }
func (c *logConsumer) Drain(context.Context) error {
	c.driver.mu.Lock()
	defer c.driver.mu.Unlock()
	c.draining = true
	return nil
}

func (c *logConsumer) Lag(context.Context) (map[string]int64, error) {
	return nil, driver.ErrUnsupported
}

func (c *logConsumer) Stop(context.Context) error {
	c.driver.mu.Lock()
	defer c.driver.mu.Unlock()
	if c.closed {
		return nil
	}
	if c.outstanding() > 0 {
		return driver.ErrResourcesOutstanding
	}
	if c.driver.defect == defectForgetsOnStop || c.driver.defect == defectJoinsLate {
		c.stored = 0
	}
	c.close()
	return nil
}

func (c *logConsumer) Release(context.Context) error {
	c.driver.mu.Lock()
	defer c.driver.mu.Unlock()
	c.close()
	return nil
}

func (c *logConsumer) close() {
	if c.closed {
		return
	}
	c.closed = true
	c.topic.stored[c.cfg.Group] = c.stored
	c.topic.consumer = nil
	close(c.messages)
	close(c.errs)
}

type logSettler struct {
	consumer *logConsumer
	position int
}

func (s *logSettler) Start() error {
	s.consumer.driver.mu.Lock()
	defer s.consumer.driver.mu.Unlock()
	if s.consumer.closed && s.consumer.driver.defect != defectStartsLost {
		return &driver.Error{Driver: "log", Op: "start", K: driver.KindFatal, Err: driver.ErrDeliveryLost}
	}
	return nil
}

func (s *logSettler) Ack(context.Context) error {
	return s.settle(logAcked)
}

func (s *logSettler) Nack(_ context.Context, options driver.NackOptions) error {
	if !options.Requeue {
		return s.settle(logAcked)
	}
	return s.settle(logWaiting)
}

func (s *logSettler) settle(entry logEntry) error {
	c := s.consumer
	c.driver.mu.Lock()
	defer c.driver.mu.Unlock()
	if c.closed {
		return &driver.Error{Driver: "log", Op: "settle", K: driver.KindFatal, Err: fmt.Errorf("closed: %w", driver.ErrDeliveryLost)}
	}
	c.entries[s.position] = entry
	switch {
	case entry == logWaiting:
		c.last = s.position + 1
	case c.driver.defect == defectCommitsHighest:
		c.stored = max(c.stored, s.position+1)
		c.topic.done++
	case c.driver.defect == defectSkipsRequeued:
		c.stored = 1 + max(slices.Index(c.entries, logDelivered)-1, -1)
		if c.outstanding() == 0 {
			c.stored = len(c.entries)
		}
		c.topic.done++
	default:
		c.stored = slices.IndexFunc(append(slices.Clone(c.entries), logWaiting), func(e logEntry) bool { return e != logAcked })
		c.topic.done++
	}
	c.pump()
	return nil
}
