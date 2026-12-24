package kafkastress

import (
	"context"
	"io"
	"log/slog"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/drivers/kafka"
)

const (
	drainBound = time.Second
	// The client heartbeats every 3 seconds, which is also how long a member can take to notice
	// a rebalance, so the session cannot be shorter.
	sessionTimeout = 3500 * time.Millisecond
)

// load is how long handlers take and how often they misbehave.
type load struct {
	base         time.Duration
	slow         time.Duration
	slowShare    float64
	hang         time.Duration // outlasts the drain bound
	hangShare    float64
	requeueShare float64
	abandonShare float64 // record goes back while its handler keeps running
}

func (l load) next(r *rand.Rand) time.Duration {
	switch x := r.Float64(); {
	case x < l.hangShare:
		return l.hang
	case x < l.hangShare+l.slowShare:
		return l.slow
	}
	return l.base
}

// fault makes a member misuse the port, to prove that the ledger notices.
type fault string

const (
	faultNone     fault = ""
	faultAckEarly fault = "ack before the handler ends"
	faultDrop     fault = "ack without handling"
	faultOverlap  fault = "take the next record before the last one ends"
	faultNeverAck fault = "keep one record forever"
)

type memberConfig struct {
	ordering driver.Ordering
	span     int // 0 keeps the default of the driver
	workers  int
	prefetch int
	load     load
	delays   map[string]time.Duration
	static   bool
	fault    fault
}

// member is one service instance: a connection, a consumer and its handler workers. Like the
// core, it opens a new consumer after an error that ends the old one.
type member struct {
	t       *testing.T
	name    string
	broker  *broker
	cfg     memberConfig
	conn    driver.Conn
	dead    atomic.Bool
	quit    chan struct{} // closed to stop reopening
	done    chan struct{} // closed when the member has stopped
	mu      sync.Mutex
	current driver.Consumer
	keys    sync.Map // one handler at a time per key, as the core runs them
	reopens atomic.Int64
	stopErr error
	kept    atomic.Bool
}

func connect(t *testing.T, b *broker, name string, cfg memberConfig) driver.Conn {
	t.Helper()
	options := map[string]string{
		"kafka.sessionTimeout":   sessionTimeout.String(),
		"kafka.rebalanceTimeout": "8s",
		"kafka.staticMembership": strconv.FormatBool(cfg.static),
	}
	if cfg.span > 0 {
		options["kafka.maxUncommittedSpan"] = strconv.Itoa(cfg.span)
	}
	conn, err := kafka.Driver{}.Open(context.Background(), driver.Config{
		Endpoints: b.ListenAddrs(), ClientID: name, InstanceID: name,
		RebalanceDrainTimeout: drainBound, ConnectTimeout: 5 * time.Second,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		DriverOptions: options,
	})
	if err != nil {
		t.Fatalf("%s: open: %v", name, err)
	}
	return conn
}

func join(t *testing.T, b *broker, name string, cfg memberConfig) *member {
	t.Helper()
	m := &member{t: t, name: name, broker: b, cfg: cfg, quit: make(chan struct{}), done: make(chan struct{})}
	m.conn = connect(t, b, name, cfg)
	consumer, err := m.open()
	if err != nil {
		t.Fatalf("%s: consumer: %v", name, err)
	}
	go m.run(consumer)
	return m
}

func (m *member) open() (driver.Consumer, error) {
	consumer, err := m.conn.Consumer(context.Background(), driver.ConsumerConfig{
		Group: group, Destinations: m.broker.topics, Prefetch: m.cfg.prefetch, Delays: m.cfg.delays,
		Ordering: m.cfg.ordering,
	})
	if err == nil {
		m.mu.Lock()
		m.current = consumer
		m.mu.Unlock()
	}
	return consumer, err
}

func (m *member) run(consumer driver.Consumer) {
	defer close(m.done)
	for {
		var workers sync.WaitGroup
		for range m.cfg.workers {
			workers.Go(func() { m.work(consumer) })
		}
		ended := m.watchErrors(consumer)
		if !ended {
			workers.Wait()
			return
		}
		m.reopens.Add(1)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = consumer.Release(ctx)
		cancel()
		workers.Wait()
		for {
			next, err := m.open()
			if err == nil {
				consumer = next
				break
			}
			select {
			case <-m.quit:
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
}

// watchErrors returns true when an error ended the consumer and false when the member stopped.
func (m *member) watchErrors(consumer driver.Consumer) bool {
	for err := range consumer.Errors() {
		if strings.Contains(err.Error(), "went back") {
			m.t.Errorf("%s: %v", m.name, err) // the fake broker never truncates
		}
		if kind, _ := driver.Classify(err); kind == driver.KindNotification || m.stopping() {
			continue
		}
		return true
	}
	return false
}

func (m *member) stopping() bool {
	select {
	case <-m.quit:
		return true
	default:
		return false
	}
}

func (m *member) work(consumer driver.Consumer) {
	random := rand.New(rand.NewSource(rand.Int63()))
	for message := range consumer.Messages() {
		if m.dead.Load() {
			continue
		}
		m.handle(message, random)
	}
}

func (m *member) handle(message driver.InboundMessage, random *rand.Rand) {
	p := partition{message.Destination, message.Ref.Partition}
	offset, key := message.Ref.Offset, string(message.Key)
	if m.cfg.ordering == driver.OrderingKey {
		lock, _ := m.keys.LoadOrStore(keyID(p.topic, key), &sync.Mutex{})
		lock.(*sync.Mutex).Lock()
		defer lock.(*sync.Mutex).Unlock()
	}
	if message.Settle.(driver.Starter).Start() != nil {
		return
	}
	m.broker.checkSpan(p, offset, m.cfg.span)
	if delay := m.cfg.delays[message.Destination]; delay > 0 {
		if early := time.Until(message.EnqueuedAt.Add(delay)); early > 0 {
			m.broker.ledger.flagEarly(p, offset, early)
		}
	}
	switch {
	case m.cfg.fault == faultDrop && random.Intn(200) == 0:
		m.ack(message)
		return
	case m.cfg.fault == faultNeverAck && m.kept.CompareAndSwap(false, true):
		return
	case m.cfg.fault == faultAckEarly:
		m.ack(message)
	}
	run := m.broker.ledger.begin(m, p, offset, key)
	if m.cfg.fault == faultOverlap && random.Intn(50) == 0 {
		second := m.broker.ledger.begin(m, p, offset, key)
		defer m.broker.ledger.end(second, p, offset, key, false)
	}
	hold := m.cfg.load.next(random)
	switch x := random.Float64(); {
	case x < m.cfg.load.abandonShare:
		m.broker.ledger.abandon(run)
		time.AfterFunc(m.cfg.load.slow, func() { m.broker.ledger.end(run, p, offset, key, false) })
		m.nack(message)
		return
	case x < m.cfg.load.abandonShare+m.cfg.load.requeueShare:
		time.Sleep(hold)
		m.broker.ledger.end(run, p, offset, key, false)
		m.nack(message)
		return
	}
	time.Sleep(hold)
	m.broker.ledger.end(run, p, offset, key, true)
	if m.cfg.fault != faultAckEarly {
		m.ack(message)
	}
}

func final(err error) bool {
	kind, _ := driver.Classify(err)
	return err == nil || kind == driver.KindFatal
}

// ack repeats a failed ack a few times. The record is handled, so it never goes back.
func (m *member) ack(message driver.InboundMessage) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for range 3 {
		if final(message.Settle.Ack(ctx)) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (m *member) nack(message driver.InboundMessage) {
	_ = message.Settle.Nack(context.Background(), driver.NackOptions{Requeue: true})
}

func (m *member) consumer() driver.Consumer {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.current
}

// stop drains and leaves the group, as a service does on shutdown.
func (m *member) stop() {
	close(m.quit)
	consumer := m.consumer()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := consumer.Drain(ctx); err != nil {
		m.t.Logf("%s: drain: %v", m.name, err)
	}
	for {
		m.stopErr = consumer.Stop(ctx)
		if m.stopErr == nil || ctx.Err() != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if m.stopErr != nil {
		_ = consumer.Release(context.Background())
	}
	<-m.done
	_ = m.conn.Close(ctx)
}

// release leaves without settling what the member still holds.
func (m *member) release() {
	close(m.quit)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.consumer().Release(ctx); err != nil {
		m.t.Errorf("%s: release: %v", m.name, err)
	}
	<-m.done
	_ = m.conn.Close(ctx)
}

// crash makes the broker hear nothing more from the member. The group finds out when the session
// times out, and what the member handled but did not commit is delivered again.
func (m *member) crash(cleanup *sync.WaitGroup) {
	m.dead.Store(true)
	m.broker.crash(m.name)
	close(m.quit)
	cleanup.Go(func() {
		time.Sleep(sessionTimeout * 3 / 2)
		m.broker.bury(m.name)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = m.consumer().Release(ctx)
		<-m.done
		_ = m.conn.Close(ctx)
	})
	// Tear the local state down now, so the dead member cannot rejoin the group.
	cleanup.Go(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_ = m.consumer().Release(ctx)
	})
}
