//go:build integration

package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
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
	raw, err := amqp.Dial(defaultEndpoint)
	if err != nil {
		t.Fatalf("raw broker connection: %v", err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	ch, err := raw.Channel()
	if err != nil {
		t.Fatalf("raw channel: %v", err)
	}
	t.Cleanup(func() { _ = ch.Close() })
	return ch
}

func waitConsumerWaitGroupDone(t *testing.T, group *sync.WaitGroup, what string) {
	t.Helper()
	done := make(chan struct{})
	go func() { group.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("%s did not finish", what)
	}
}

func rabbitActiveConsumerOrNil(capture *captureRabbitDriver) *consumer {
	for _, opened := range capture.connections() {
		if c, ok := opened.(*conn); ok {
			if live := activeRabbitConsumer(c); live != nil {
				return live
			}
		}
	}
	return nil
}

func rabbitActiveConsumer(t *testing.T, capture *captureRabbitDriver) *consumer {
	t.Helper()
	if live := rabbitActiveConsumerOrNil(capture); live != nil {
		return live
	}
	t.Fatal("no active RabbitMQ consumer")
	return nil
}

func waitRabbitActiveConsumer(t *testing.T, capture *captureRabbitDriver) *consumer {
	t.Helper()
	waitRabbit(t, func() bool { return rabbitActiveConsumerOrNil(capture) != nil })
	return rabbitActiveConsumer(t, capture)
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

func receiveRabbitConsumerError(ctx context.Context, cs driver.Consumer) error {
	select {
	case err, ok := <-cs.Errors():
		if !ok {
			return nil
		}
		return err
	case <-ctx.Done():
		return nil
	}
}

func purgeAdmissionQueue(t *testing.T) (string, driver.Conn) {
	t.Helper()
	q := consumerAdmissionQueue(t)
	c := openConsumerAdmissionConn(t, q)
	if _, err := c.Admin().(driver.Maintenance).Purge(context.Background(), q); err != nil {
		t.Fatalf("Purge: %v", err)
	}
	return q, c
}

type failedDrainContext struct {
	context.Context
	done     <-chan struct{}
	errCalls atomic.Int32
}

func (c *failedDrainContext) Done() <-chan struct{} { return c.done }
func (c *failedDrainContext) Err() error {
	if c.errCalls.Add(1) <= 2 {
		return nil
	}
	return context.DeadlineExceeded
}

func TestConsumerPauseResume(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	const qA, qB = "rabbitmq-driver-consumer-a", "rabbitmq-driver-consumer-b"
	ch := openRawChannelWithCleanup(t, []string{qA, qB})
	for _, name := range []string{qA, qB} {
		if _, err := ch.QueueDeclare(name, true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err != nil {
			t.Fatal(err)
		}
	}
	c := openIntegrationConn(t, ctx, nil)
	cs, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{qA, qB}, Prefetch: 2, PerDestination: map[string]int{qA: 1, qB: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if err := cs.(driver.Pauser).Pause(qA); err != nil {
		t.Fatal(err)
	}
	if err := cs.(driver.Pauser).Pause(qA); err != nil {
		t.Fatal(err)
	}
	mustPublishOne(t, ctx, ch, qA, "a-1")
	mustPublishOne(t, ctx, ch, qB, "b-1")
	rCtx, rCancel := context.WithTimeout(ctx, 5*time.Second)
	defer rCancel()
	if m := mustReceiveMsg(t, rCtx, cs); m.Destination != qB || string(m.Body) != "b-1" || m.Settle.Ack(ctx) != nil {
		t.Fatalf("unexpected delivery while paused: %+v", m)
	}
	mustPublishOne(t, ctx, ch, qB, "b-2")
	if m := mustReceiveMsg(t, rCtx, cs); m.Destination != qB || string(m.Body) != "b-2" || m.Settle.Ack(ctx) != nil {
		t.Fatalf("unexpected second delivery: %+v", m)
	}
	select {
	case m := <-cs.Messages():
		t.Fatalf("received paused destination: %q/%q", m.Destination, m.Body)
	case <-time.After(100 * time.Millisecond):
	}
	if err := cs.(driver.Pauser).Resume(qA); err != nil {
		t.Fatal(err)
	}
	if m := mustReceiveMsg(t, rCtx, cs); m.Destination != qA || string(m.Body) != "a-1" || m.Settle.Ack(ctx) != nil {
		t.Fatalf("unexpected resumed delivery: %+v", m)
	}
	if err := cs.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestConsumerDrainAfterCreationContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const queue = "rabbitmq-driver-consumer-cancel-drain"
	c := openIntegrationConn(t, ctx, nil)
	mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: queue, Durable: true}}})
	t.Cleanup(func() { _, _ = mustManagement(t).deleteQueue(context.Background(), queue) })
	cs, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	drainCtx, drainCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer drainCancel()
	if err := cs.Drain(drainCtx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if err := cs.Stop(drainCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestStopReleasesReaderBlockedOnFullLane(t *testing.T) {
	queue, c := purgeAdmissionQueue(t)
	var blockedSends atomic.Int32
	installConsumerConstructionHook(t, func(cand *consumer, phase consumerConstructionPhase) {
		if phase == consumerConstructionStarted {
			cand.readerSendHook = func(l *lane) {
				if len(l.pending) == cap(l.pending) {
					blockedSends.Add(1)
				}
			}
		}
	})
	cs, err := c.Consumer(context.Background(), driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 2})
	if err != nil {
		t.Fatal(err)
	}
	built := cs.(*consumer)
	l := built.lanes[0]
	t.Cleanup(func() { _ = cs.Release(context.Background()) })
	ch := rabbitRawChannel(t)
	if err := cs.(driver.Pauser).Pause(queue); err != nil {
		t.Fatal(err)
	}
	for range cap(built.messages) {
		built.messages <- driver.InboundMessage{}
	}
	for tag := range cap(l.pending) {
		l.pending <- laneDelivery{DeliveryTag: uint64(tag + 1), generation: 1}
	}
	waitForwarderState(t, "paused forwarder", func() bool { return len(l.pending) == cap(l.pending)-1 })
	readerDone := make(chan struct{})
	go func() { built.readers.Wait(); close(readerDone) }()
	mustPublishOne(t, context.Background(), ch, queue, "blocked-1")
	mustPublishOne(t, context.Background(), ch, queue, "blocked-2")
	waitForwarderState(t, "blocked reader send", func() bool {
		return blockedSends.Load() == 1 && len(built.messages) == cap(built.messages) && len(l.pending) == cap(l.pending)
	})
	stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cs.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	select {
	case <-readerDone:
	case <-time.After(time.Second):
		t.Fatal("reader did not exit after Stop")
	}
}

func TestDrainJoinsForwardersBeforeReturning(t *testing.T) {
	queue, c := purgeAdmissionQueue(t)
	var exited atomic.Int32
	exitStarted, releaseExit := make(chan struct{}), make(chan struct{})
	installConsumerConstructionHook(t, func(cand *consumer, phase consumerConstructionPhase) {
		if phase == consumerConstructionStarted {
			cand.forwarderExitHook = func() { close(exitStarted); <-releaseExit; exited.Add(1) }
		}
	})
	cs, err := c.Consumer(context.Background(), driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	if err != nil {
		t.Fatal(err)
	}
	built := cs.(*consumer)
	t.Cleanup(func() { _ = cs.Release(context.Background()) })
	built.messages <- driver.InboundMessage{}
	mustPublishOne(t, context.Background(), rabbitRawChannel(t), queue, "blocked")
	waitForwarderState(t, "blocked forwarder", func() bool {
		built.mu.Lock()
		defer built.mu.Unlock()
		return len(built.settlers) == 1 && len(built.messages) == cap(built.messages)
	})
	drainDone := make(chan error, 1)
	go func() { drainDone <- cs.Drain(context.Background()) }()
	waitForConsumerSignal(t, exitStarted, "forwarder exit")
	select {
	case err := <-drainDone:
		close(releaseExit)
		t.Fatalf("Drain returned before forwarder exit: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(releaseExit)
	if err := <-drainDone; err != nil || exited.Load() != 1 {
		t.Fatalf("Drain=%v exited=%d", err, exited.Load())
	}
}

func TestStopAfterFailedDrainLeavesTheConsumerRetryable(t *testing.T) {
	queue, c := purgeAdmissionQueue(t)
	cancelStarted, releaseCancel := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(releaseCancel) }) }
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
	t.Cleanup(unblock)
	cs, err := c.Consumer(context.Background(), driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cs.Release(context.Background()) })
	mustPublishOne(t, context.Background(), rabbitRawChannel(t), queue, "retryable")
	rCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	msg := mustReceiveMsg(t, rCtx, cs)

	done := make(chan struct{})
	close(done)
	stopCtx := &failedDrainContext{Context: context.Background(), done: done}
	if err := cs.Stop(stopCtx); !errors.Is(err, driver.ErrDrainTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop = %v", err)
	}
	waitForConsumerSignal(t, cancelStarted, "first channel cancellation")
	if stopCtx.errCalls.Load() != 3 {
		t.Fatalf("stopCtx.errCalls = %d, want 3", stopCtx.errCalls.Load())
	}
	built := cs.(*consumer)
	built.mu.Lock()
	out, stopped := len(built.settlers), built.state >= teardownStopped
	built.mu.Unlock()
	if out != 1 || stopped || built.lanes[0].channel.IsClosed() || messagesClosed(built) {
		t.Fatalf("bad state after failed Drain: out=%d stopped=%t", out, stopped)
	}
	if err := msg.Settle.Ack(context.Background()); err != nil {
		t.Fatal(err)
	}
	retryDone := make(chan error, 1)
	go func() { retryDone <- cs.Stop(context.Background()) }()
	select {
	case err := <-retryDone:
		unblock()
		t.Fatalf("retry Stop returned while first cancellation held: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	unblock()
	select {
	case err := <-retryDone:
		if err != nil {
			t.Fatalf("retry Stop: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("retry Stop timed out")
	}
	if cancelCalls.Load() != 2 {
		t.Fatalf("cancelCalls = %d, want 2", cancelCalls.Load())
	}
}

func TestReleaseDoesNotWaitForInFlightCancellation(t *testing.T) {
	queue, c := purgeAdmissionQueue(t)
	cancelStarted, releaseCancel := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(releaseCancel) }) }
	t.Cleanup(unblock)
	installConsumerConstructionHook(t, func(cand *consumer, phase consumerConstructionPhase) {
		if phase == consumerConstructionStarted {
			cand.cancelHook = func() { close(cancelStarted); <-releaseCancel }
		}
	})
	cs, err := c.Consumer(context.Background(), driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { unblock(); _ = cs.Release(context.Background()) })
	done := make(chan struct{})
	close(done)
	if err := cs.Stop(&failedDrainContext{Context: context.Background(), done: done}); !errors.Is(err, driver.ErrDrainTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop = %v", err)
	}
	waitForConsumerSignal(t, cancelStarted, "in-flight cancellation")
	releaseDone := make(chan error, 1)
	go func() { releaseDone <- cs.Release(context.Background()) }()
	select {
	case err := <-releaseDone:
		if err != nil {
			t.Fatalf("Release: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Release waited for cancellation")
	}
}

func TestNewConsumerRollsBackAfterLateFailure(t *testing.T) {
	queue, c := purgeAdmissionQueue(t)
	missing := queue + ".missing"
	_, _ = c.Admin().(driver.Maintenance).Prune(context.Background(), []string{missing})
	laneReady, releaseC := make(chan struct{}), make(chan struct{})
	builtC := make(chan *consumer, 1)
	var once sync.Once
	unblock := func() { once.Do(func() { close(releaseC) }) }
	var blockedSends atomic.Int32
	installConsumerConstructionHook(t, func(built *consumer, phase consumerConstructionPhase) {
		switch phase {
		case consumerConstructionStarted:
			built.readerSendHook = func(l *lane) {
				if len(l.pending) == cap(l.pending) {
					blockedSends.Add(1)
				}
			}
		case consumerConstructionLaneReady:
			builtC <- built
			close(laneReady)
			<-releaseC
		}
	})
	resC := make(chan consumerResult, 1)
	t.Cleanup(func() { unblock(); stopIfPresent(resC) })
	go func() {
		cs, err := c.Consumer(context.Background(), driver.ConsumerConfig{Destinations: []string{queue, missing}, Prefetch: 2})
		resC <- consumerResult{consumer: cs, err: err}
	}()
	waitForConsumerSignal(t, laneReady, "first lane construction")
	built := <-builtC
	l := built.lanes[0]
	built.mu.Lock()
	l.paused = true
	built.mu.Unlock()
	for range cap(built.messages) {
		built.messages <- driver.InboundMessage{}
	}
	l.pending <- laneDelivery{DeliveryTag: 1001, generation: 1}
	waitRabbit(t, func() bool { return l.emitting.Load() == 1 && len(l.pending) == 0 })
	l.pending <- laneDelivery{DeliveryTag: 1002, generation: 1}
	pubCh := rabbitRawChannel(t)
	if err := pubCh.Confirm(false); err != nil {
		t.Fatalf("Confirm: %v", err)
	}
	pubCtx, pubCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer pubCancel()
	confirm, err := pubCh.PublishWithDeferredConfirmWithContext(pubCtx, "", queue, false, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent, Body: []byte("rollback"),
	})
	if err != nil {
		t.Fatalf("PublishWithDeferredConfirm(%q): %v", queue, err)
	}
	if ok, err := confirm.WaitContext(pubCtx); err != nil || !ok {
		t.Fatalf("WaitContext(%q) = (%t, %v), want (true, nil)", queue, ok, err)
	}
	waitRabbit(t, func() bool { return blockedSends.Load() >= 1 && len(l.pending) == cap(l.pending) })
	unblock()
	res := waitConsumerResult(t, resC, "late construction failure")
	if res.consumer != nil || res.err == nil {
		t.Fatalf("Consumer = (%v, %v), want nil and error", res.consumer, res.err)
	}
	waitConsumerWaitGroupDone(t, &built.readers, "reader rollback")
	waitConsumerWaitGroupDone(t, &built.forward, "forwarder rollback")
	waitConsumerWaitGroupDone(t, &built.events, "watcher rollback")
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
	queue, c := purgeAdmissionQueue(t)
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
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const queue = "rabbitmq-driver-consumer-server-cancel"
	ch := openRawChannelWithCleanup(t, []string{queue})
	if _, err := ch.QueueDeclare(queue, true, false, false, false, amqp.Table{"x-queue-type": "quorum", "x-consumer-timeout": int32(1000)}); err != nil {
		t.Fatal(err)
	}
	c := openIntegrationConn(t, ctx, nil)
	cs, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	if err != nil {
		t.Fatal(err)
	}
	// Release and not Stop, because the "held" delivery is never settled on purpose: holding it past
	// the timeout is what makes the broker cancel the consumer.
	t.Cleanup(func() { _ = cs.Release(context.Background()) })
	mustPublishOne(t, ctx, ch, queue, "held")
	firstCtx, firstCancel := context.WithTimeout(ctx, 5*time.Second)
	defer firstCancel()
	if m := mustReceiveMsg(t, firstCtx, cs); m.Destination != queue || string(m.Body) != "held" {
		t.Fatalf("first delivery = %+v", m)
	}
	repCtx, repCancel := context.WithTimeout(ctx, 15*time.Second)
	defer repCancel()
	select {
	case err := <-cs.Errors():
		if kind, ok := driver.Classify(err); !ok || kind != driver.KindNotification || !strings.Contains(err.Error(), queue) {
			t.Fatalf("cancel notification = %v", err)
		}
	case <-repCtx.Done():
		t.Fatal("timed out waiting for cancel notification")
	}
	// The broker requeued "held" when it cancelled the consumer, so it can arrive before "after".
	mustPublishOne(t, ctx, ch, queue, "after")
	afterCtx, afterCancel := context.WithTimeout(ctx, 15*time.Second)
	defer afterCancel()
	for {
		m := mustReceiveMsg(t, afterCtx, cs)
		if err := m.Settle.Ack(ctx); err != nil {
			t.Fatal(err)
		}
		if string(m.Body) == "after" {
			return
		}
	}
}

// Only a server cancel earns a replacement consumer. A reader that waited for one after its channel
// died would stay parked until teardown.
func TestConsumerLaneEndsWhenChannelDies(t *testing.T) {
	queue, c := purgeAdmissionQueue(t)
	cs, err := c.Consumer(context.Background(), driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	if err != nil {
		t.Fatal(err)
	}
	built := cs.(*consumer)
	t.Cleanup(func() { _ = cs.Release(context.Background()) })
	if err := built.lanes[0].channel.Close(); err != nil {
		t.Fatal(err)
	}
	waitConsumerWaitGroupDone(t, &built.readers, "reader after channel death")
	waitConsumerWaitGroupDone(t, &built.forward, "forwarder after channel death")
}

func TestConsumerReattachFailureIsAGenerationEndingSignal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const queue = "brokerkit.test.rabbitmq-driver-reattach-signal"
	ch := openRawChannelWithCleanup(t, []string{queue})
	if _, err := ch.QueueDeclare(queue, true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err != nil {
		t.Fatal(err)
	}
	c := openIntegrationConn(t, ctx, nil)
	cs, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cs.Release(context.Background()) })
	// Hold the lane's channel lock across the delete, so the reattach can only run once the queue is
	// gone. The cancel is still reported, because that happens before the lock is needed.
	l := cs.(*consumer).lanes[0]
	l.channelMu.Lock()
	if _, err := ch.QueueDelete(queue, false, false, false); err != nil {
		l.channelMu.Unlock()
		t.Fatal(err)
	}
	err = receiveRabbitConsumerError(ctx, cs)
	l.channelMu.Unlock()
	if kind, ok := driver.Classify(err); err == nil || !ok || kind != driver.KindNotification {
		t.Fatalf("first report = %v, want notification", err)
	}
	// The failed reattach and the channel close it causes come from two watchers in no fixed order.
	scanCtx, scanCancel := context.WithTimeout(ctx, 15*time.Second)
	defer scanCancel()
	var failure error
	for failure == nil {
		err := receiveRabbitConsumerError(scanCtx, cs)
		if err == nil {
			t.Fatal("no reattach failure reported")
		}
		if strings.Contains(err.Error(), "re-establishing destination") {
			failure = err
		}
	}
	var amqpErr *amqp.Error
	if kind, ok := driver.Classify(failure); !ok || kind != driver.KindTransient || !errors.Is(failure, driver.ErrDestinationMissing) || !errors.As(failure, &amqpErr) || amqpErr.Code != 404 {
		t.Fatalf("reattach failure = %v", failure)
	}
	if _, err := ch.QueueDeclare(queue, true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err != nil {
		t.Fatal(err)
	}
	reopened, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Release(context.Background()) })
	mustPublishOne(t, ctx, ch, queue, "after-reattach")
	rCtx, rCancel := context.WithTimeout(ctx, 10*time.Second)
	defer rCancel()
	if m := mustReceiveMsg(t, rCtx, reopened); string(m.Body) != "after-reattach" {
		t.Fatalf("reopened delivery = %q", m.Body)
	}
}

func TestRabbitMQCoreRebuildsTheConsumerWhenAReattachedDestinationReturns(t *testing.T) {
	requireBroker(t)
	seq := rabbitReconnectSequence.Add(1)
	deleted := fmt.Sprintf("reattach.return.%d.%d", os.Getpid(), seq)
	sibling := fmt.Sprintf("reattach.sibling.%d.%d", os.Getpid(), seq)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cfg := newRabbitBrokerConfig("reattach", fmt.Sprint(seq), defaultEndpoint, 3, 1, nil)
	capture := &captureRabbitDriver{base: Driver{}}
	client := newRabbitClient(t, cfg, capture, []string{"brokerkit.test." + deleted, "brokerkit.test." + sibling})
	var handledDeleted, handledSibling atomic.Int32
	runner, err := client.Subscribe(context.Background(), brokerkit.Subscription{
		Name: "reattach-return", Topics: []string{deleted, sibling}, Prefetch: 1, HandlerTimeout: 2 * time.Second,
		Handlers: map[string]brokerkit.Handler{
			deleted: brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error { handledDeleted.Add(1); return nil }),
			sibling: brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error { handledSibling.Add(1); return nil }),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(context.Background()) }()
	live := waitRabbitActiveConsumer(t, capture)
	for _, topic := range []string{deleted, sibling} {
		if _, err := client.Publisher().Publish(ctx, topic, map[string]string{"source": "reattach"}); err != nil {
			t.Fatal(err)
		}
	}
	waitRabbit(t, func() bool { return handledDeleted.Load() == 1 && handledSibling.Load() == 1 })
	deletedLane := rabbitLaneFor(t, live, deleted)
	ch := rabbitRawChannel(t)
	// Let the reattach run only after the delete has finished. If they overlap, the broker can report
	// the deletion on the lane's channel instead, and the test would not cover the reattach report.
	deletedLane.channelMu.Lock()
	_, err = ch.QueueDelete(deletedLane.destination, false, false, false)
	deletedLane.channelMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	waitRabbitConsumerReplacement(t, capture, live)
	if len(capture.connections()) != 1 {
		t.Fatalf("Open count = %d, want 1", len(capture.connections()))
	}
	for _, topic := range []string{deleted, sibling} {
		if _, err := client.Publisher().Publish(ctx, topic, map[string]string{"source": "reattach"}); err != nil {
			t.Fatal(err)
		}
	}
	waitRabbit(t, func() bool { return handledDeleted.Load() == 2 && handledSibling.Load() == 2 })
	if err := client.Health(ctx); err != nil {
		t.Fatalf("Health: %v", err)
	}
	select {
	case err := <-runDone:
		t.Fatalf("Run() exited early: %v", err)
	default:
	}
}

// The client under test uses TopologyNone, so the rebuild declares nothing and the reopen meets the
// broker's own not-found. Under Declare the rebuild would recreate the queue, and under Verify it
// would fail earlier with the driver's message.
func TestRabbitMQCoreFailsTheSubscriptionWhenTheReattachedDestinationStaysGone(t *testing.T) {
	requireBroker(t)
	seq := rabbitReconnectSequence.Add(1)
	topic := fmt.Sprintf("reattach.gone.%d.%d", os.Getpid(), seq)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	const subName = "reattach-gone"
	sub := func() brokerkit.Subscription {
		return brokerkit.Subscription{
			Name: subName, Topics: []string{topic}, Prefetch: 1, HandlerTimeout: 2 * time.Second,
			Handlers: map[string]brokerkit.Handler{topic: brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error { return nil })},
		}
	}
	// This client only creates the topology and tells the test which queue the topic resolves to.
	declCapture := &captureRabbitDriver{base: Driver{}}
	declClient := newRabbitClient(t, newRabbitBrokerConfig("reattach", fmt.Sprint(seq), defaultEndpoint, 3, 1, nil), declCapture, []string{"brokerkit.test." + topic})
	declRunner, err := declClient.Subscribe(context.Background(), sub())
	if err != nil {
		t.Fatal(err)
	}
	declDone := make(chan error, 1)
	go func() { declDone <- declRunner.Run(context.Background()) }()
	queue := rabbitLaneFor(t, waitRabbitActiveConsumer(t, declCapture), topic).destination
	if err := declClient.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-declDone

	cfg := newRabbitBrokerConfig("reattach", fmt.Sprint(seq), defaultEndpoint, 3, 1, nil)
	cfg.Topology.Policy = brokerkit.TopologyNone
	capture := &captureRabbitDriver{base: Driver{}}
	client := newRabbitClient(t, cfg, capture, nil, brokerkit.WithTopology(driver.TopologyNone))
	runner, err := client.Subscribe(ctx, sub())
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(context.Background()) }()
	goneLane := rabbitLaneFor(t, waitRabbitActiveConsumer(t, capture), topic)
	ch := rabbitRawChannel(t)
	// Same ordering of the delete before the reattach as in the test above.
	goneLane.channelMu.Lock()
	_, err = ch.QueueDelete(queue, false, false, false)
	goneLane.channelMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	var runErr error
	select {
	case runErr = <-runDone:
	case <-time.After(30 * time.Second):
		t.Fatal("runner Run did not return")
	}
	var amqpErr *amqp.Error
	if kind, ok := driver.Classify(runErr); runErr == nil || !ok || kind != driver.KindNotFound || !errors.Is(runErr, driver.ErrDestinationMissing) || !errors.As(runErr, &amqpErr) || amqpErr.Code != 404 {
		t.Fatalf("Run() = %v", runErr)
	}
	health := client.Health(ctx)
	if health == nil {
		t.Fatal("Health() = nil")
	}
	for _, want := range []string{subName, queue, amqpErr.Reason} {
		if !strings.Contains(health.Error(), want) {
			t.Fatalf("Health() = %v, missing %q", health, want)
		}
	}
}

// AMQP does not correlate replies, so a Close that overlaps Drain's basic.cancel on one channel
// could lose its close-ok to the Cancel and then wait forever.
func TestReleaseRacingDrainCancellationAlwaysReturns(t *testing.T) {
	queue, c := purgeAdmissionQueue(t)
	for round := range 100 {
		cs, err := c.Consumer(context.Background(), driver.ConsumerConfig{Destinations: []string{queue}, Prefetch: 1})
		if err != nil {
			t.Fatalf("round %d Consumer: %v", round, err)
		}
		drainDone := make(chan struct{})
		go func() { defer close(drainDone); _ = cs.Drain(context.Background()) }()
		releaseDone := make(chan error, 1)
		go func() { releaseDone <- cs.Release(context.Background()) }()
		select {
		case err := <-releaseDone:
			if err != nil {
				t.Fatalf("round %d Release: %v", round, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("round %d Release timed out", round)
		}
		select {
		case <-drainDone:
		case <-time.After(5 * time.Second):
			t.Fatalf("round %d Drain timed out", round)
		}
	}
}

func TestConsumerLaneCloseMeasurements(t *testing.T) {
	requireBroker(t)
	for _, candidate := range []string{"delete_queue", "delete_then_ack", "delete_then_qos", "revoke_read", "revoke_read_then_delete", "delete_user"} {
		t.Run(candidate, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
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
			if _, err := raw.QueueDeclare(name, true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err != nil {
				t.Fatal(err)
			}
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
			cs, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{name}, Prefetch: 1})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cs.Release(context.Background()) })
			l := cs.(*consumer).lanes[0]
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
				report := receiveRabbitConsumerError(ctx, cs)
				if report == nil {
					t.Fatal("no generation-ending lane report")
				}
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
