//go:build integration

package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

type consumerResult struct {
	consumer driver.Consumer
	err      error
}

func installConsumerConstructionHook(t *testing.T, hook func(*consumer, consumerConstructionPhase)) {
	t.Helper()
	prev := consumerConstructionHook
	consumerConstructionHook = hook
	t.Cleanup(func() { consumerConstructionHook = prev })
}

func consumerAdmissionQueue(t *testing.T) string {
	t.Helper()
	return "brokerkit.test.consumer-admission." + strings.ReplaceAll(t.Name(), "/", ".")
}

func openConsumerAdmissionConn(t *testing.T, queue string) *conn {
	t.Helper()
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	public, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{defaultEndpoint}})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	c := public.(*conn)
	if _, err := c.Admin().EnsureTopology(ctx, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: queue, Durable: true}}}); err != nil {
		_ = c.Close(context.Background())
		t.Fatalf("EnsureTopology: %v", err)
	}
	t.Cleanup(func() { cleanupConsumerAdmissionConn(t, c, queue) })
	return c
}

func cleanupConsumerAdmissionConn(t *testing.T, c *conn, queue string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c.mu.RLock()
	active := make([]*consumer, 0, len(c.active))
	for cand := range c.active {
		active = append(active, cand)
	}
	c.mu.RUnlock()
	for _, cand := range active {
		if err := cand.Release(ctx); err != nil && !errors.Is(err, amqp.ErrClosed) {
			t.Errorf("cleanup %q: release: %v", queue, err)
		}
	}
	if err := c.Close(ctx); err != nil {
		t.Errorf("cleanup %q: close: %v", queue, err)
	}
	fresh, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{defaultEndpoint}})
	if err != nil {
		t.Errorf("cleanup %q: reopen: %v", queue, err)
		return
	}
	defer func() { _ = fresh.Close(context.Background()) }()
	maint := fresh.Admin().(driver.Maintenance)
	if _, err := maint.Purge(ctx, queue); err != nil && !errors.Is(err, driver.ErrDestinationMissing) {
		t.Errorf("cleanup %q: purge: %v", queue, err)
	}
	if res, err := maint.Prune(ctx, []string{queue}); err != nil {
		t.Errorf("cleanup %q: prune: %v", queue, err)
	} else {
		for _, r := range res {
			if !r.Deleted {
				t.Errorf("cleanup %q: prune kept %q: %s", queue, r.Name, r.Reason)
			}
		}
	}
}

func waitConsumerResult(t *testing.T, done <-chan consumerResult, what string) consumerResult {
	t.Helper()
	select {
	case res := <-done:
		return res
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		return consumerResult{}
	}
}

func waitForConsumerSignal(t *testing.T, sig <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-sig:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func assertAdmissionReturns(t *testing.T, done <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		t.Fatalf("%s did not progress while consumer construction blocked", what)
		return nil
	}
}

func stopIfPresent(done <-chan consumerResult) {
	select {
	case res := <-done:
		if res.consumer != nil {
			_ = res.consumer.Stop(context.Background())
		}
	default:
	}
}

func TestConsumerConstructionDoesNotHoldConnectionLock(t *testing.T) {
	queue := consumerAdmissionQueue(t)
	c := openConsumerAdmissionConn(t, queue)
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	installConsumerConstructionHook(t, func(_ *consumer, phase consumerConstructionPhase) {
		if phase == consumerConstructionStarted && calls.Add(1) == 1 {
			close(started)
			<-release
		}
	})
	firstDone, secondDone := make(chan consumerResult, 1), make(chan consumerResult, 1)
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(func() { unblock(); stopIfPresent(firstDone); stopIfPresent(secondDone) })

	go func() {
		cs, err := c.Consumer(context.Background(), driver.ConsumerConfig{Destinations: []string{queue}})
		firstDone <- consumerResult{cs, err}
	}()
	waitForConsumerSignal(t, started, "first consumer setup")

	pingDone := make(chan error, 1)
	go func() { pingDone <- c.Ping(context.Background()) }()
	if err := assertAdmissionReturns(t, pingDone, "Ping"); err != nil {
		t.Fatal(err)
	}
	prodDone := make(chan error, 1)
	go func() {
		p, err := c.Producer(context.Background(), driver.ProducerConfig{})
		if err == nil {
			err = p.Close(context.Background())
		}
		prodDone <- err
	}()
	if err := assertAdmissionReturns(t, prodDone, "Producer admission"); err != nil {
		t.Fatal(err)
	}
	go func() {
		cs, err := c.Consumer(context.Background(), driver.ConsumerConfig{Destinations: []string{queue}})
		secondDone <- consumerResult{cs, err}
	}()
	second := waitConsumerResult(t, secondDone, "second consumer")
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
	first := waitConsumerResult(t, firstDone, "first consumer")
	if first.err != nil {
		t.Fatal(first.err)
	}
	if err := first.consumer.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentNonexclusiveAndExclusiveConsumersRemainSymmetric(t *testing.T) {
	t.Run("exclusive existing and nonexclusive new", func(t *testing.T) {
		runConsumerConflictTest(t, driver.OrderingKey, driver.OrderingNone, "exclusive consumer refused: destination %q already has a consumer")
	})
	t.Run("nonexclusive existing and exclusive new", func(t *testing.T) {
		runConsumerConflictTest(t, driver.OrderingNone, driver.OrderingKey, "exclusive consumer refused: destination %q already has an exclusive consumer")
	})
}

func runConsumerConflictTest(t *testing.T, firstOrdering, secondOrdering driver.Ordering, want string) {
	t.Helper()
	queue := consumerAdmissionQueue(t)
	c := openConsumerAdmissionConn(t, queue)
	ready, release := make(chan struct{}), make(chan struct{})
	firstBuilt := make(chan *consumer, 1)
	var calls atomic.Int32
	installConsumerConstructionHook(t, func(built *consumer, phase consumerConstructionPhase) {
		if phase == consumerConstructionReady && calls.Add(1) == 1 {
			firstBuilt <- built
			close(ready)
			<-release
		}
	})
	firstDone, secondDone := make(chan consumerResult, 1), make(chan consumerResult, 1)
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(func() { unblock(); stopIfPresent(firstDone); stopIfPresent(secondDone) })

	go func() {
		cs, err := c.Consumer(context.Background(), driver.ConsumerConfig{Destinations: []string{queue}, Ordering: firstOrdering})
		firstDone <- consumerResult{cs, err}
	}()
	waitForConsumerSignal(t, ready, "first conflicting consumer")
	_ = (<-firstBuilt).lanes[0].channel.Close()
	go func() {
		cs, err := c.Consumer(context.Background(), driver.ConsumerConfig{Destinations: []string{queue}, Ordering: secondOrdering})
		secondDone <- consumerResult{cs, err}
	}()
	second := waitConsumerResult(t, secondDone, "second conflicting consumer")
	if second.err != nil {
		t.Fatalf("second Consumer() = %v", second.err)
	}
	unblock()
	first := waitConsumerResult(t, firstDone, "first conflicting consumer")
	if kind, ok := driver.Classify(first.err); first.consumer != nil || !ok || kind != driver.KindFatal || !strings.Contains(first.err.Error(), fmt.Sprintf(want, queue)) {
		t.Fatalf("first Consumer() = (%v, %v), want fatal %q", first.consumer, first.err, fmt.Sprintf(want, queue))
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
	if err := second.consumer.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !winner.lanes[0].channel.IsClosed() {
		t.Fatal("winner lane stayed open after Stop")
	}
}

func TestConsumerCloseWinsBeforeInstallAndCleansBuiltLanes(t *testing.T) {
	queue := consumerAdmissionQueue(t)
	c := openConsumerAdmissionConn(t, queue)
	ready, release := make(chan struct{}), make(chan struct{})
	builtC := make(chan *consumer, 1)
	var readyOnce, relOnce sync.Once
	unblock := func() { relOnce.Do(func() { close(release) }) }
	installConsumerConstructionHook(t, func(built *consumer, phase consumerConstructionPhase) {
		if phase == consumerConstructionReady {
			builtC <- built
			readyOnce.Do(func() { close(ready) })
			<-release
		}
	})
	consumerDone := make(chan consumerResult, 1)
	closeDone := make(chan error, 1)
	t.Cleanup(func() { unblock(); stopIfPresent(consumerDone) })
	go func() {
		cs, err := c.Consumer(context.Background(), driver.ConsumerConfig{Destinations: []string{queue}})
		consumerDone <- consumerResult{cs, err}
	}()
	waitForConsumerSignal(t, ready, "built consumer before install")
	built := <-builtC
	go func() { closeDone <- c.Close(context.Background()) }()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close() blocked on built consumer waiting for install")
	}
	unblock()
	if res := waitConsumerResult(t, consumerDone, "rejected built consumer"); res.consumer != nil || res.err == nil {
		t.Fatalf("Consumer() = (%v, %v), want nil and error", res.consumer, res.err)
	}
	c.mu.RLock()
	active := len(c.active)
	c.mu.RUnlock()
	if active != 0 || len(built.lanes) != 1 || !built.lanes[0].channel.IsClosed() {
		t.Fatalf("active=%d lanes=%d closed=%t", active, len(built.lanes), built.lanes[0].channel.IsClosed())
	}
}
