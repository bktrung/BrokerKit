//go:build integration

package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/driver"
)

func rabbitRawChannel(t *testing.T) *amqp.Channel {
	t.Helper()
	requireBroker(t)
	raw, err := amqp.Dial(defaultEndpoint)
	if err != nil {
		t.Fatalf("raw broker connection: %v", err)
	}
	t.Cleanup(func() { _ = raw.CloseDeadline(time.Now().Add(3 * time.Second)) })
	ch, err := raw.Channel()
	if err != nil {
		t.Fatalf("raw channel: %v", err)
	}
	return ch
}

// openTestConsumer releases the consumer when the test ends. Release does not wait for deliveries
// that the test left unsettled.
func openTestConsumer(t *testing.T, ctx context.Context, c driver.Conn, cfg driver.ConsumerConfig) *consumer {
	t.Helper()
	cs, err := c.Consumer(ctx, cfg)
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	t.Cleanup(func() { _ = cs.Release(context.WithoutCancel(ctx)) })
	return cs.(*consumer)
}

func awaitGroup(t *testing.T, group *sync.WaitGroup, what string) {
	t.Helper()
	done := make(chan struct{})
	go func() { group.Wait(); close(done) }()
	await(t, done, what)
}

func rabbitLaneFor(t *testing.T, live *consumer, topic string) *lane {
	t.Helper()
	for _, l := range live.lanes {
		if strings.Contains(l.destination, topic) {
			return l
		}
	}
	t.Fatalf("no consumer lane names topic %q", topic)
	return nil
}

func receiveRabbitConsumerError(t *testing.T, ctx context.Context, cs driver.Consumer, what string) error {
	t.Helper()
	select {
	case err := <-cs.Errors():
		if err != nil {
			return err
		}
	case <-ctx.Done():
	}
	t.Fatalf("no report of %s", what)
	return nil
}

// openAdmissionFixture returns a connection and a quorum queue named after the test. Its cleanup
// releases every consumer the test left on the connection, and none of them may fail.
func openAdmissionFixture(t *testing.T) (string, *conn) {
	t.Helper()
	queue := "brokerkit.test.consumer-admission." + strings.ReplaceAll(t.Name(), "/", ".")
	_ = openRawChannelWithCleanup(t, []string{queue})
	ctx := within(t, giveUp)
	c := openIntegrationConn(t, ctx, nil).(*conn)
	mustEnsureTopology(t, ctx, c, durableQueues(queue))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c.mu.RLock()
		active := slices.Collect(maps.Keys(c.active))
		c.mu.RUnlock()
		for _, left := range active {
			if err := left.Release(ctx); err != nil && !errors.Is(err, amqp.ErrClosed) {
				t.Errorf("cleanup %q: release: %v", queue, err)
			}
		}
		if err := c.Close(ctx); err != nil {
			t.Errorf("cleanup %q: close: %v", queue, err)
		}
	})
	return queue, c
}

// failedDrainContext passes the checks before the drain and has expired once the drain waits.
type failedDrainContext struct {
	context.Context
	done     <-chan struct{}
	errCalls atomic.Int32
}

func newFailedDrainContext() *failedDrainContext {
	done := make(chan struct{})
	close(done)
	return &failedDrainContext{Context: context.Background(), done: done}
}

func (c *failedDrainContext) Done() <-chan struct{} { return c.done }
func (c *failedDrainContext) Err() error {
	if c.errCalls.Add(1) <= 2 {
		return nil
	}
	return context.DeadlineExceeded
}

func TestConsumerPauseResume(t *testing.T) {
	t.Parallel()
	ctx := within(t, 15*time.Second)
	const qA, qB = "rabbitmq-driver-consumer-a", "rabbitmq-driver-consumer-b"
	ch := openRawChannelWithCleanup(t, []string{qA, qB})
	declareQuorumQueue(t, ch, qA)
	declareQuorumQueue(t, ch, qB)
	c := openIntegrationConn(t, ctx, nil)
	cs := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{qA, qB}, Prefetch: 2, PerDestination: map[string]int{qA: 1, qB: 1}})
	receive := func(queue, body string) {
		t.Helper()
		m := mustReceiveMsg(t, ctx, cs)
		if m.Destination != queue || string(m.Body) != body {
			t.Fatalf("delivery = %q/%q, want %q/%q", m.Destination, m.Body, queue, body)
		}
		if err := m.Settle.Ack(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err := cs.Pause(qA); err != nil {
			t.Fatal(err)
		}
	}
	mustPublishOne(t, ctx, ch, qA, "a-1")
	mustPublishOne(t, ctx, ch, qB, "b-1")
	receive(qB, "b-1")
	mustPublishOne(t, ctx, ch, qB, "b-2")
	receive(qB, "b-2")
	select {
	case m := <-cs.Messages():
		t.Fatalf("received paused destination: %q/%q", m.Destination, m.Body)
	case <-time.After(100 * time.Millisecond):
	}
	if err := cs.Resume(qA); err != nil {
		t.Fatal(err)
	}
	receive(qA, "a-1")
	if err := cs.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestConsumerDrainAfterCreationContextCancellation(t *testing.T) {
	t.Parallel()
	queue, c := openAdmissionFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cs := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	cancel()
	drainCtx := within(t, 5*time.Second)
	if err := cs.Drain(drainCtx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if err := cs.Stop(drainCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestStopReleasesReaderBlockedOnFullLane(t *testing.T) {
	queue, c := openAdmissionFixture(t)
	blockedSends := countBlockedReaderSends(t, nil)
	built := openTestConsumer(t, context.Background(), c, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 2})
	l := built.lanes[0]
	ch := rabbitRawChannel(t)
	if err := built.Pause(queue); err != nil {
		t.Fatal(err)
	}
	for range cap(built.messages) {
		built.messages <- driver.InboundMessage{}
	}
	for tag := range cap(l.pending) {
		l.pending <- laneDelivery{DeliveryTag: uint64(tag + 1), generation: 1}
	}
	waitUntil(t, "the paused forwarder to take one delivery", func() bool { return len(l.pending) == cap(l.pending)-1 })
	mustPublishOne(t, context.Background(), ch, queue, "blocked-1")
	mustPublishOne(t, context.Background(), ch, queue, "blocked-2")
	waitUntil(t, "the reader to block", func() bool {
		return blockedSends.Load() == 1 && len(built.messages) == cap(built.messages) && len(l.pending) == cap(l.pending)
	})
	if err := built.Stop(within(t, time.Second)); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	awaitGroup(t, &built.readers, "the reader to exit after Stop")
}

// countBlockedReaderSends counts the sends of a reader that find the lane's buffer full. laneReady
// may be nil; it runs once the first lane is built.
func countBlockedReaderSends(t *testing.T, laneReady func(*consumer)) *atomic.Int32 {
	t.Helper()
	blocked := &atomic.Int32{}
	installConsumerConstructionHook(t, func(built *consumer, phase consumerConstructionPhase) {
		switch phase {
		case consumerConstructionStarted:
			built.readerSendHook = func(l *lane) {
				if len(l.pending) == cap(l.pending) {
					blocked.Add(1)
				}
			}
		case consumerConstructionLaneReady:
			if laneReady != nil {
				laneReady(built)
			}
		}
	})
	return blocked
}

func TestStopAfterFailedDrainLeavesTheConsumerRetryable(t *testing.T) {
	queue, c := openAdmissionFixture(t)
	cancelStarted, releaseCancel := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(releaseCancel) })
	t.Cleanup(unblock)
	var cancelCalls atomic.Int32
	installConsumerConstructionHook(t, func(cand *consumer, phase consumerConstructionPhase) {
		if phase == consumerConstructionStarted {
			cand.cancelHook = func() {
				if cancelCalls.Add(1) == 1 {
					close(cancelStarted)
					<-releaseCancel
				}
			}
		}
	})
	built := openTestConsumer(t, context.Background(), c, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	mustPublishOne(t, context.Background(), rabbitRawChannel(t), queue, "retryable")
	msg := mustReceiveMsg(t, within(t, giveUp), built)

	stopCtx := newFailedDrainContext()
	if err := built.Stop(stopCtx); !errors.Is(err, driver.ErrDrainTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop = %v", err)
	}
	await(t, cancelStarted, "the first channel cancellation")
	if stopCtx.errCalls.Load() != 3 {
		t.Fatalf("stopCtx.errCalls = %d, want 3", stopCtx.errCalls.Load())
	}
	built.mu.Lock()
	out, stopped := len(built.settlers), built.state >= teardownStopped
	built.mu.Unlock()
	if out != 1 || stopped || built.lanes[0].channel.IsClosed() || messagesClosed(built) {
		t.Fatalf("bad state after failed Drain: out=%d stopped=%t", out, stopped)
	}
	if err := msg.Settle.Ack(context.Background()); err != nil {
		t.Fatal(err)
	}
	retry := async(func() error { return built.Stop(context.Background()) })
	select {
	case err := <-retry:
		t.Fatalf("retry Stop returned while the first cancellation was held: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	unblock()
	if err := await(t, retry, "the retried Stop"); err != nil {
		t.Fatalf("retry Stop: %v", err)
	}
	if cancelCalls.Load() != 2 {
		t.Fatalf("cancelCalls = %d, want 2", cancelCalls.Load())
	}
}

func TestReleaseDoesNotWaitForInFlightCancellation(t *testing.T) {
	queue, c := openAdmissionFixture(t)
	cancelStarted, releaseCancel := make(chan struct{}), make(chan struct{})
	installConsumerConstructionHook(t, func(cand *consumer, phase consumerConstructionPhase) {
		if phase == consumerConstructionStarted {
			cand.cancelHook = func() { close(cancelStarted); <-releaseCancel }
		}
	})
	built := openTestConsumer(t, context.Background(), c, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	t.Cleanup(func() { close(releaseCancel) })
	if err := built.Stop(newFailedDrainContext()); !errors.Is(err, driver.ErrDrainTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop = %v", err)
	}
	await(t, cancelStarted, "the in-flight cancellation")
	if err := await(t, async(func() error { return built.Release(context.Background()) }), "Release during the cancellation"); err != nil {
		t.Fatalf("Release: %v", err)
	}
}

func TestNewConsumerRollsBackAfterLateFailure(t *testing.T) {
	queue, c := openAdmissionFixture(t)
	missing := queue + ".missing"
	laneReady, release := make(chan *consumer, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	blockedSends := countBlockedReaderSends(t, func(built *consumer) {
		laneReady <- built
		<-release
	})
	result := consumeAsync(c, driver.ConsumerConfig{Destinations: []string{queue, missing}, Prefetch: 2})
	built := await(t, laneReady, "the first lane")
	l := built.lanes[0]
	built.mu.Lock()
	l.paused = true
	built.mu.Unlock()
	for range cap(built.messages) {
		built.messages <- driver.InboundMessage{}
	}
	l.pending <- laneDelivery{DeliveryTag: 1001, generation: 1}
	waitUntil(t, "the paused forwarder to take one delivery", func() bool { return l.emitting.Load() == 1 && len(l.pending) == 0 })
	l.pending <- laneDelivery{DeliveryTag: 1002, generation: 1}
	mustPublishOne(t, context.Background(), rabbitRawChannel(t), queue, "rollback")
	waitUntil(t, "the reader to block", func() bool { return blockedSends.Load() >= 1 && len(l.pending) == cap(l.pending) })
	unblock()
	if res := await(t, result, "the late construction failure"); res.consumer != nil || res.err == nil {
		t.Fatalf("Consumer = (%v, %v), want nil and error", res.consumer, res.err)
	}
	awaitGroup(t, &built.readers, "reader rollback")
	awaitGroup(t, &built.forward, "forwarder rollback")
	awaitGroup(t, &built.events, "watcher rollback")
	if !l.channel.IsClosed() {
		t.Fatal("first lane channel remained open")
	}
	built.mu.Lock()
	stopped := built.state >= teardownStopped
	built.mu.Unlock()
	if !stopped {
		t.Fatal("failed consumer not marked stopped")
	}
}

func TestNewConsumerRejectsDuplicateDestinationWithoutLeaking(t *testing.T) {
	queue, c := openAdmissionFixture(t)
	var hookCalls atomic.Int32
	installConsumerConstructionHook(t, func(*consumer, consumerConstructionPhase) { hookCalls.Add(1) })
	before := consumerSequence.Load()
	if cs, err := c.Consumer(context.Background(), driver.ConsumerConfig{Destinations: []string{queue, queue}}); cs != nil || err == nil {
		t.Fatalf("Consumer duplicate = (%v, %v)", cs, err)
	}
	if hookCalls.Load() != 0 || consumerSequence.Load() != before {
		t.Fatalf("hookCalls=%d seq=%d->%d", hookCalls.Load(), before, consumerSequence.Load())
	}
	if err := c.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// The queue is declared here with a one-second x-consumer-timeout, so the cancel is the broker's
// own decision and does not depend on what the driver declares. Without the cancel handling the
// lane stops delivering and reports nothing.
func TestConsumerReestablishesAfterServerCancel(t *testing.T) {
	t.Parallel()
	ctx := within(t, 30*time.Second)
	const queue = "rabbitmq-driver-consumer-server-cancel"
	ch := openRawChannelWithCleanup(t, []string{queue})
	if _, err := ch.QueueDeclare(queue, true, false, false, false, amqp.Table{"x-queue-type": "quorum", "x-consumer-timeout": int32(1000)}); err != nil {
		t.Fatal(err)
	}
	c := openIntegrationConn(t, ctx, nil)
	cs := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	// The "held" delivery is never settled on purpose: holding it past the timeout is what makes the
	// broker cancel the consumer.
	mustPublishOne(t, ctx, ch, queue, "held")
	if m := mustReceiveMsg(t, ctx, cs); m.Destination != queue || string(m.Body) != "held" {
		t.Fatalf("first delivery = %+v", m)
	}
	err := receiveRabbitConsumerError(t, ctx, cs, "the cancel")
	if kind, ok := driver.Classify(err); !ok || kind != driver.KindNotification || !strings.Contains(err.Error(), queue) {
		t.Fatalf("cancel notification = %v", err)
	}
	// The broker requeued "held" when it cancelled the consumer, so it can arrive before "after".
	mustPublishOne(t, ctx, ch, queue, "after")
	for body := ""; body != "after"; {
		m := mustReceiveMsg(t, ctx, cs)
		if err := m.Settle.Ack(ctx); err != nil {
			t.Fatal(err)
		}
		body = string(m.Body)
	}
}

// Only a server cancel earns a replacement consumer. A reader that waited for one after its channel
// died would stay parked until teardown.
func TestConsumerLaneEndsWhenChannelDies(t *testing.T) {
	t.Parallel()
	queue, c := openAdmissionFixture(t)
	built := openTestConsumer(t, context.Background(), c, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	if err := built.lanes[0].channel.Close(); err != nil {
		t.Fatal(err)
	}
	awaitGroup(t, &built.readers, "reader after channel death")
	awaitGroup(t, &built.forward, "forwarder after channel death")
}

func TestConsumerReattachFailureIsAGenerationEndingSignal(t *testing.T) {
	t.Parallel()
	ctx := within(t, 30*time.Second)
	const queue = "brokerkit.test.rabbitmq-driver-reattach-signal"
	ch := openRawChannelWithCleanup(t, []string{queue})
	declareQuorumQueue(t, ch, queue)
	c := openIntegrationConn(t, ctx, nil)
	cs := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	// The cancel is still reported while the reattach waits, because that happens before the lane's
	// channel lock is needed.
	var first error
	deleteBeforeReattach(t, ch, cs.lanes[0], func() { first = receiveRabbitConsumerError(t, ctx, cs, "the cancel") })
	if kind, ok := driver.Classify(first); !ok || kind != driver.KindNotification {
		t.Fatalf("first report = %v, want notification", first)
	}
	// The failed reattach and the channel close it causes come from two watchers in no fixed order.
	failure := first
	for !strings.Contains(failure.Error(), "re-establishing destination") {
		failure = receiveRabbitConsumerError(t, ctx, cs, "the failed reattach")
	}
	requireMissingQueue(t, failure, driver.KindTransient)
	declareQuorumQueue(t, ch, queue)
	reopened := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	mustPublishOne(t, ctx, ch, queue, "after-reattach")
	if m := mustReceiveMsg(t, ctx, reopened); string(m.Body) != "after-reattach" {
		t.Fatalf("reopened delivery = %q", m.Body)
	}
}

// deleteBeforeReattach deletes the lane's queue and holds the lane's channel lock until the delete
// has finished, so the reattach meets a missing queue. If they overlapped, the broker could report
// the deletion on the lane's channel instead. meanwhile runs before the lock is released.
func deleteBeforeReattach(t *testing.T, ch *amqp.Channel, l *lane, meanwhile func()) {
	t.Helper()
	l.channelMu.Lock()
	defer l.channelMu.Unlock()
	if _, err := ch.QueueDelete(l.destination, false, false, false); err != nil {
		t.Fatal(err)
	}
	if meanwhile != nil {
		meanwhile()
	}
}

// requireMissingQueue fails unless err has the kind and carries the broker's own 404, and returns the
// broker's text.
func requireMissingQueue(t *testing.T, err error, want driver.Kind) (reason string) {
	t.Helper()
	var amqpErr *amqp.Error
	if kind, ok := driver.Classify(err); !ok || kind != want || !errors.Is(err, driver.ErrDestinationMissing) || !errors.As(err, &amqpErr) || amqpErr.Code != 404 {
		t.Fatalf("error = %v, want kind %v for a missing destination with the broker's 404", err, want)
	}
	return amqpErr.Reason
}

func TestRabbitMQCoreRebuildsTheConsumerWhenAReattachedDestinationReturns(t *testing.T) {
	t.Parallel()
	live := startLiveClient(t, liveSpec{
		name: "reattach-return", topics: []string{"deleted", "sibling"},
		configure: func(_ *brokerkit.Config, sub *brokerkit.Subscription) { sub.Prefetch = 1 },
	})
	_, before := waitRabbitConnConsumer(t, live.capture, 0)
	for _, topic := range live.topics {
		live.publish(t, topic, 1)
	}
	deleteBeforeReattach(t, rabbitRawChannel(t), rabbitLaneFor(t, before, live.topics[0]), nil)
	waitRabbitConsumerReplacement(t, live.capture, before)
	live.requireOneConnection(t)
	for _, topic := range live.topics {
		live.publish(t, topic, 2)
	}
	if err := live.Health(within(t, giveUp)); err != nil {
		t.Fatalf("Health: %v", err)
	}
	requirePending(t, "Run()", live.runDone)
}

// The client under test uses TopologyNone, so the rebuild declares nothing and the reopen meets the
// broker's own not-found. Under Declare the rebuild would recreate the queue, and under Verify it
// would fail earlier with the driver's message.
func TestRabbitMQCoreFailsTheSubscriptionWhenTheReattachedDestinationStaysGone(t *testing.T) {
	t.Parallel()
	// This client only creates the topology.
	declaring := startLiveClient(t, liveSpec{name: "reattach-gone"})
	_, _ = waitRabbitConnConsumer(t, declaring.capture, 0)
	declaring.stop(t)

	live := startLiveClient(t, liveSpec{
		name: "reattach-gone",
		configure: func(cfg *brokerkit.Config, sub *brokerkit.Subscription) {
			cfg.Topology.Policy = brokerkit.TopologyNone
			sub.Prefetch, sub.Topics = 1, declaring.topics
		},
		options: []brokerkit.Option{brokerkit.WithTopology(driver.TopologyNone)},
	})
	_, active := waitRabbitConnConsumer(t, live.capture, 0)
	gone := rabbitLaneFor(t, active, live.topics[0])
	deleteBeforeReattach(t, rabbitRawChannel(t), gone, nil)
	reason := requireMissingQueue(t, await(t, live.runDone, "Run to return"), driver.KindNotFound)
	health := live.Health(within(t, giveUp))
	if health == nil {
		t.Fatal("Health() = nil")
	}
	for _, want := range []string{"reattach-gone-live", gone.destination, reason} {
		if !strings.Contains(health.Error(), want) {
			t.Fatalf("Health() = %v, missing %q", health, want)
		}
	}
}

// AMQP does not correlate replies, so a Close that overlaps Drain's basic.cancel on one channel
// could lose its close-ok to the Cancel and then wait forever.
func TestReleaseRacingDrainCancellationAlwaysReturns(t *testing.T) {
	t.Parallel()
	queue, c := openAdmissionFixture(t)
	for round := range 100 {
		cs, err := c.Consumer(context.Background(), driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
		if err != nil {
			t.Fatalf("round %d Consumer: %v", round, err)
		}
		drain := async(func() error { return cs.Drain(context.Background()) })
		release := async(func() error { return cs.Release(context.Background()) })
		if err := await(t, release, fmt.Sprintf("Release in round %d", round)); err != nil {
			t.Fatalf("round %d Release: %v", round, err)
		}
		_ = await(t, drain, fmt.Sprintf("Drain in round %d", round))
	}
}

func TestConsumerLaneCloseMeasurements(t *testing.T) {
	t.Parallel()
	requireBroker(t)
	for _, candidate := range []string{"delete_queue", "delete_then_ack", "delete_then_qos", "revoke_read", "revoke_read_then_delete", "delete_user"} {
		t.Run(candidate, func(t *testing.T) {
			ctx := within(t, 15*time.Second)
			name := fmt.Sprintf("lane-measure.%d.%d", os.Getpid(), rabbitReconnectSequence.Add(1))
			guest := mustManagement(t)
			userPath := "/api/users/" + name
			permPath := "/api/permissions/" + url.PathEscape(guest.vhost) + "/" + name
			t.Cleanup(func() {
				managementRequest(t, guest, http.MethodDelete, userPath, "")
				managementRequest(t, guest, http.MethodDelete, "/api/queues/"+url.PathEscape(guest.vhost)+"/"+name, "")
			})
			managementRequest(t, guest, http.MethodPut, userPath, `{"password":"lane-measure","tags":""}`)
			managementRequest(t, guest, http.MethodPut, permPath, `{"configure":".*","write":".*","read":".*"}`)
			raw := rabbitRawChannel(t)
			declareQuorumQueue(t, raw, name)
			endpoint, err := url.Parse(defaultEndpoint)
			if err != nil {
				t.Fatal(err)
			}
			endpoint.User = url.UserPassword(name, "lane-measure")
			c, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{endpoint.String()}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = c.Close(context.Background()) })
			cs := openTestConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{name}, Prefetch: 1})
			l := cs.lanes[0]
			// Separate listeners, so an event the driver's own watchers already took is still seen here.
			cancels := l.channel.NotifyCancel(make(chan string, 1))
			closes := l.channel.NotifyClose(make(chan *amqp.Error, 1))
			publish := func(body string) driver.InboundMessage {
				mustPublishOne(t, ctx, raw, name, body)
				m := mustReceiveMsg(t, ctx, cs)
				if string(m.Body) != body {
					t.Fatalf("delivery = %q, want %q", m.Body, body)
				}
				return m
			}
			msg := publish("before")
			// Hold back the reattach until the actions below are done. Its 404 would otherwise hide what
			// they cause.
			l.channelMu.Lock()
			locked := true
			defer func() {
				if locked {
					l.channelMu.Unlock()
				}
			}()
			if strings.HasPrefix(candidate, "revoke_read") {
				managementRequest(t, guest, http.MethodPut, permPath, `{"configure":".*","write":".*","read":"^$"}`)
			}
			if strings.HasPrefix(candidate, "delete_") && candidate != "delete_user" || candidate == "revoke_read_then_delete" {
				if _, err := raw.QueueDelete(name, false, false, false); err != nil {
					t.Fatal(err)
				}
			}
			switch candidate {
			case "delete_then_ack":
				if err := msg.Settle.Ack(ctx); err != nil {
					t.Fatal(err)
				}
			case "delete_then_qos":
				if err := l.channel.Qos(1, 0, false); err != nil {
					t.Fatal(err)
				}
			case "delete_user":
				managementRequest(t, guest, http.MethodDelete, userPath, "")
			case "revoke_read":
				if err := msg.Settle.Ack(ctx); err != nil {
					t.Fatal(err)
				}
				if err := l.channel.Qos(1, 0, false); err != nil {
					t.Fatal(err)
				}
				if err := publish("after").Settle.Ack(ctx); err != nil {
					t.Fatal(err)
				}
			}
			l.channelMu.Unlock()
			locked = false
			if candidate == "revoke_read" {
				select {
				case ev := <-closes:
					t.Fatalf("read revocation closed channel: %v", ev)
				case tag := <-cancels:
					t.Fatalf("read revocation cancelled consumer: %q", tag)
				case <-time.After(300 * time.Millisecond):
				}
				return
			}
			var closeErr *amqp.Error
			select {
			case closeErr = <-closes:
			case <-ctx.Done():
				t.Fatal("no channel close")
			}
			// amqp091 delivers a cancel before it handles a later frame, so a value buffered here after
			// the close proves that the cancel came first, whatever the scheduling.
			tag, cancelled := <-cancels
			cancelled = cancelled && tag != ""
			wantCode := 404
			if candidate == "delete_user" {
				wantCode = 320
			}
			if closeErr == nil || closeErr.Code != wantCode || cancelled != (candidate != "delete_user") {
				t.Fatalf("cancel_first=%t close=%v, want cancel=%t code=%d", cancelled, closeErr, candidate != "delete_user", wantCode)
			}
			var recovery error
			for recovery == nil {
				report := receiveRabbitConsumerError(t, ctx, cs, "the end of the lane")
				if kind, ok := driver.Classify(report); ok && kind == driver.KindTransient {
					recovery = report
				}
			}
			if !strings.Contains(recovery.Error(), closeErr.Reason) {
				t.Fatalf("recovery report %v lost broker text %q", recovery, closeErr.Reason)
			}
		})
	}
}

type consumerResult struct {
	consumer driver.Consumer
	err      error
}

func consumeAsync(c *conn, cfg driver.ConsumerConfig) <-chan consumerResult {
	return async(func() consumerResult {
		cs, err := c.Consumer(context.Background(), cfg)
		return consumerResult{cs, err}
	})
}

func installConsumerConstructionHook(t *testing.T, hook func(*consumer, consumerConstructionPhase)) {
	t.Helper()
	prev := consumerConstructionHook
	consumerConstructionHook = hook
	t.Cleanup(func() { consumerConstructionHook = prev })
}

func TestConsumerConstructionDoesNotHoldConnectionLock(t *testing.T) {
	queue, c := openAdmissionFixture(t)
	started, unblock := holdFirstConsumer(t, consumerConstructionStarted)
	firstDone := consumeAsync(c, driver.ConsumerConfig{Destinations: []string{queue}})
	await(t, started, "the first consumer's setup")

	if err := await(t, async(func() error { return c.Ping(context.Background()) }), "Ping during consumer construction"); err != nil {
		t.Fatal(err)
	}
	openProducer := func() error {
		p, err := c.Producer(context.Background(), driver.ProducerConfig{})
		if err != nil {
			return err
		}
		return p.Close(context.Background())
	}
	if err := await(t, async(openProducer), "Producer during consumer construction"); err != nil {
		t.Fatal(err)
	}
	second := await(t, consumeAsync(c, driver.ConsumerConfig{Destinations: []string{queue}}), "the second consumer")
	if second.err != nil {
		t.Fatal(second.err)
	}
	if err := c.Close(context.Background()); !errors.Is(err, driver.ErrResourcesOutstanding) {
		t.Fatalf("Close() = %v, want ErrResourcesOutstanding", err)
	}
	if err := second.consumer.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	unblock()
	first := await(t, firstDone, "the first consumer")
	if first.err != nil {
		t.Fatal(first.err)
	}
	if err := first.consumer.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// holdFirstConsumer stops the first consumer to reach phase, hands it over, and keeps it there until
// unblock.
func holdFirstConsumer(t *testing.T, phase consumerConstructionPhase) (held <-chan *consumer, unblock func()) {
	t.Helper()
	reached, release := make(chan *consumer, 1), make(chan struct{})
	unblock = sync.OnceFunc(func() { close(release) })
	var calls atomic.Int32
	installConsumerConstructionHook(t, func(built *consumer, at consumerConstructionPhase) {
		if at == phase && calls.Add(1) == 1 {
			reached <- built
			<-release
		}
	})
	t.Cleanup(unblock)
	return reached, unblock
}

func TestConcurrentNonexclusiveAndExclusiveConsumersRemainSymmetric(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second driver.Ordering
		want          string
	}{
		{"exclusive existing and nonexclusive new", driver.OrderingKey, driver.OrderingNone, "exclusive consumer refused: destination %q already has a consumer"},
		{"nonexclusive existing and exclusive new", driver.OrderingNone, driver.OrderingKey, "exclusive consumer refused: destination %q already has an exclusive consumer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queue, c := openAdmissionFixture(t)
			ready, unblock := holdFirstConsumer(t, consumerConstructionReady)
			firstDone := consumeAsync(c, driver.ConsumerConfig{Destinations: []string{queue}, Ordering: tc.first})
			// Close the lane, so the broker's own exclusivity does not refuse the second consumer.
			_ = await(t, ready, "the first consumer").lanes[0].channel.Close()
			second := await(t, consumeAsync(c, driver.ConsumerConfig{Destinations: []string{queue}, Ordering: tc.second}), "the second consumer")
			if second.err != nil {
				t.Fatalf("second Consumer() = %v", second.err)
			}
			unblock()
			first := await(t, firstDone, "the first consumer's refusal")
			if kind, ok := driver.Classify(first.err); first.consumer != nil || !ok || kind != driver.KindFatal || !strings.Contains(first.err.Error(), fmt.Sprintf(tc.want, queue)) {
				t.Fatalf("first Consumer() = (%v, %v), want fatal %q", first.consumer, first.err, fmt.Sprintf(tc.want, queue))
			}
			c.mu.RLock()
			active := len(c.active)
			c.mu.RUnlock()
			if active != 1 {
				t.Fatalf("active consumers = %d, want 1", active)
			}
			winner := second.consumer.(*consumer)
			if len(winner.lanes) != 1 || winner.lanes[0].channel.IsClosed() {
				t.Fatal("winner lane not open")
			}
			if err := winner.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
			if !winner.lanes[0].channel.IsClosed() {
				t.Fatal("winner lane stayed open after Stop")
			}
		})
	}
}

func TestConsumerCloseWinsBeforeInstallAndCleansBuiltLanes(t *testing.T) {
	queue, c := openAdmissionFixture(t)
	ready, unblock := holdFirstConsumer(t, consumerConstructionReady)
	result := consumeAsync(c, driver.ConsumerConfig{Destinations: []string{queue}})
	built := await(t, ready, "the built consumer")
	if err := await(t, async(func() error { return c.Close(context.Background()) }), "Close before the install"); err != nil {
		t.Fatal(err)
	}
	unblock()
	if res := await(t, result, "the rejected consumer"); res.consumer != nil || res.err == nil {
		t.Fatalf("Consumer() = (%v, %v), want nil and error", res.consumer, res.err)
	}
	c.mu.RLock()
	active := len(c.active)
	c.mu.RUnlock()
	if active != 0 || len(built.lanes) != 1 || !built.lanes[0].channel.IsClosed() {
		t.Fatalf("active=%d lanes=%d closed=%t", active, len(built.lanes), built.lanes[0].channel.IsClosed())
	}
}

const brokerPrefetchSafetyValue = 64

// Broker prefetch above the SDK's window makes the broker hand over deliveries that no handler has
// seen. They must wait outside the window, and their redelivery must raise the broker's count.
func TestBrokerPrefetchHeldQuorumDeliveries(t *testing.T) {
	t.Parallel()
	ctx := within(t, 15*time.Second)
	const queue = "rabbitmq-broker-prefetch-safety"
	built, ch := openBrokerPrefetchFixture(t, ctx, queue)
	l := built.lanes[0]
	if len(built.lanes) != 1 || l.prefetch != brokerPrefetchSafetyValue {
		t.Fatalf("lanes=%d prefetch=%d, want one lane with %d", len(built.lanes), l.prefetch, brokerPrefetchSafetyValue)
	}
	first := mustReceiveMsg(t, ctx, built)
	if first.DeliveryCount < 0 {
		t.Fatal("held delivery has no native delivery count")
	}
	// One delivery is SDK-admitted. The next waits at admission while the remaining transport credit
	// fills pending, without registering settlers.
	waitUntil(t, "all broker-prefetched deliveries", func() bool { return len(l.pending) == brokerPrefetchSafetyValue-2 })
	select {
	case message := <-built.Messages():
		t.Fatalf("broker prefetch bypassed SDK cap: %q", message.Body)
	default:
	}
	built.mu.Lock()
	outstanding := len(built.settlers)
	built.mu.Unlock()
	if outstanding != 1 {
		t.Fatalf("SDK-admitted unsettled deliveries = %d, want 1", outstanding)
	}
	if err := built.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}

	if err := ch.Qos(1, 0, false); err != nil {
		t.Fatalf("Qos: %v", err)
	}
	redelivered := mustReceiveAMQP(t, ctx, mustConsumeAMQP(t, ch, queue, "broker-prefetch-safety-second"))
	if count := deliveryCount(redelivered, true); count <= first.DeliveryCount {
		t.Fatalf("redelivery count=%d, first=%d; headers=%v", count, first.DeliveryCount, redelivered.Headers)
	}
	if err := redelivered.Ack(false); err != nil {
		t.Fatalf("Ack redelivery: %v", err)
	}
}

// openBrokerPrefetchFixture publishes one broker window of messages and consumes them with an SDK
// window of one.
func openBrokerPrefetchFixture(t *testing.T, ctx context.Context, queue string) (*consumer, *amqp.Channel) {
	t.Helper()
	ch := openRawChannelWithCleanup(t, []string{queue})
	declareQuorumQueue(t, ch, queue)
	for i := range brokerPrefetchSafetyValue {
		mustPublishOne(t, ctx, ch, queue, fmt.Sprintf("held-%d", i))
	}
	c := openIntegrationConn(t, ctx, map[string]string{brokerPrefetchOption: strconv.Itoa(brokerPrefetchSafetyValue)})
	return openTestConsumer(t, ctx, c, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1}), ch
}

func TestBrokerPrefetchDeliversEveryMessageOnce(t *testing.T) {
	t.Parallel()
	ctx := within(t, 15*time.Second)
	built, _ := openBrokerPrefetchFixture(t, ctx, "rabbitmq-broker-prefetch-delivery")
	seen := make(map[string]int, brokerPrefetchSafetyValue)
	for range brokerPrefetchSafetyValue {
		message := mustReceiveMsg(t, ctx, built)
		seen[string(message.Body)]++
		if err := message.Settle.Ack(ctx); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
	// As many different bodies as deliveries means that none came twice.
	if len(seen) != brokerPrefetchSafetyValue {
		t.Fatalf("received %d unique messages, want %d: %v", len(seen), brokerPrefetchSafetyValue, seen)
	}
}

func TestConsumerAggregateAdmissionAcrossDestinations(t *testing.T) {
	t.Parallel()
	for name, options := range map[string]map[string]string{
		"sdk-prefetch": nil, "broker-prefetch-8": {brokerPrefetchOption: "8"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := within(t, 10*time.Second)
			queues := []string{"rabbitmq-aggregate-admission-first-" + name, "rabbitmq-aggregate-admission-second-" + name}
			ch := openRawChannelWithCleanup(t, queues)
			for _, queue := range queues {
				declareQuorumQueue(t, ch, queue)
				for i := range 4 {
					mustPublishOne(t, ctx, ch, queue, fmt.Sprintf("held-%d", i))
				}
			}
			sdk := openTestConsumer(t, ctx, openIntegrationConn(t, ctx, options), driver.ConsumerConfig{
				Destinations: queues, Prefetch: 2, PerDestination: map[string]int{queues[0]: 2, queues[1]: 2},
			})
			assertSaturated := func() {
				t.Helper()
				select {
				case message := <-sdk.Messages():
					t.Fatalf("aggregate cap exceeded by delivery from %q", message.Destination)
				case <-time.After(30 * time.Millisecond):
				}
			}
			first, second := mustReceiveMsg(t, ctx, sdk), mustReceiveMsg(t, ctx, sdk)
			assertSaturated()
			if err := first.Settle.Ack(ctx); err != nil {
				t.Fatalf("Ack: %v", err)
			}
			refill := mustReceiveMsg(t, ctx, sdk)
			assertSaturated()
			if err := sdk.Drain(ctx); err != nil {
				t.Fatalf("Drain at saturated admission: %v", err)
			}
			for _, message := range []driver.InboundMessage{second, refill} {
				if err := message.Settle.Ack(ctx); err != nil {
					t.Fatalf("Ack after Drain: %v", err)
				}
			}
			select {
			case message := <-sdk.Messages():
				t.Fatalf("delivery admitted after Drain: %q", message.Body)
			default:
			}
			if err := sdk.Stop(ctx); err != nil {
				t.Fatalf("Stop after saturated Drain: %v", err)
			}
		})
	}
}

func TestRabbitMQSettlementRequeueIncrementsDeliveryCount(t *testing.T) {
	t.Parallel()
	ctx := within(t, 15*time.Second)
	cs := openSettlementFixture(t, ctx, "rabbitmq-driver-settlement-requeue")
	// Exact values, not "greater than": a driver that cannot read the broker's counter and returns a
	// constant for a redelivery would satisfy an inequality.
	for want := range 3 {
		message := mustReceiveMsg(t, ctx, cs)
		if message.DeliveryCount != want {
			t.Fatalf("DeliveryCount = %d, want %d", message.DeliveryCount, want)
		}
		if err := message.Settle.Nack(ctx, driver.NackOptions{Requeue: want < 2}); err != nil {
			t.Fatalf("Nack %d: %v", want, err)
		}
	}
	if err := cs.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := cs.conn.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestRabbitMQSettlementConcurrentCallsSingleFlight(t *testing.T) {
	t.Parallel()
	ctx := within(t, 15*time.Second)
	cs := openSettlementFixture(t, ctx, "rabbitmq-driver-settlement-concurrent")
	message := mustReceiveMsg(t, ctx, cs)
	start := make(chan struct{})
	ack := func() error {
		<-start
		return message.Settle.Ack(ctx)
	}
	results := []<-chan error{async(ack), async(ack)}
	close(start)
	var successes, alreadySettled int
	for _, result := range results {
		switch err := <-result; {
		case err == nil:
			successes++
		case errors.Is(err, driver.ErrAlreadySettled):
			alreadySettled++
		default:
			t.Fatalf("concurrent settlement error = %v", err)
		}
	}
	if successes != 1 || alreadySettled != 1 {
		t.Fatalf("concurrent settlement results = successes %d, already-settled %d, want 1, 1", successes, alreadySettled)
	}
	if err := cs.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := cs.conn.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// openSettlementFixture consumes a quorum queue that holds one message.
func openSettlementFixture(t *testing.T, ctx context.Context, queue string) *consumer {
	t.Helper()
	ch := openRawChannelWithCleanup(t, []string{queue})
	declareQuorumQueue(t, ch, queue)
	mustPublishOne(t, ctx, ch, queue, "body")
	return openTestConsumer(t, ctx, openIntegrationConn(t, ctx, nil), driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1, PerDestination: map[string]int{queue: 1}})
}

func TestExclusiveConsumerPreservesKeyOrderOnQuorum(t *testing.T) {
	t.Parallel()
	ctx := within(t, 30*time.Second)
	const queue, messages = "brokerkit.test.rabbitmq-ordering", 48
	c, _, producer := openQueueProducer(t, ctx, queue)
	cs := openTestConsumer(t, ctx, c, driver.ConsumerConfig{
		Destinations: []string{queue}, Prefetch: 1, PerDestination: map[string]int{queue: 1}, Ordering: driver.OrderingKey,
	})
	// One key has a run of its own before four keys interleave.
	keys := []string{"alpha", "beta", "gamma", "delta"}
	published, received := map[string]int{}, map[string]int{}
	for i := range messages {
		key := "ordered"
		if i >= 8 {
			key = keys[i%len(keys)]
		}
		published[key]++
		if err := producer.Publish(ctx, driver.OutboundMessage{Destination: queue, Key: []byte(key), Body: fmt.Appendf(nil, "%s:%d", key, published[key])}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	for range messages {
		message := mustReceiveMsg(t, ctx, cs)
		if err := message.Settle.Ack(ctx); err != nil {
			t.Fatalf("Ack(%q): %v", message.Body, err)
		}
		key, sequence, _ := strings.Cut(string(message.Body), ":")
		received[key]++
		if sequence != strconv.Itoa(received[key]) {
			t.Fatalf("key %q sequence=%q, want %d", key, sequence, received[key])
		}
	}
	if err := cs.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}
