package kafka

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestConsumerFetchMaxWaitOption(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options map[string]string
		want    time.Duration
	}{
		{name: "default", want: 50 * time.Millisecond},
		{name: "override", options: map[string]string{fetchMaxWaitOption: "125ms"}, want: 125 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts, err := consumerClientOpts(&conn{clientOpts: []kgo.Opt{noDialKafkaOption()}, driverOptions: tc.options}, driver.ConsumerConfig{Destinations: []string{"topic"}}, "group", nil)
			if err != nil {
				t.Fatalf("consumerClientOpts: %v", err)
			}
			cl, err := kgo.NewClient(opts...)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			defer cl.Close()
			if got := cl.OptValues(kgo.FetchMaxWait); !reflect.DeepEqual(got, []any{tc.want}) {
				t.Fatalf("FetchMaxWait = %v, want %v", got, tc.want)
			}
		})
	}
	t.Run("open refuses invalid", func(t *testing.T) {
		_, err := (Driver{}).Open(context.Background(), driver.Config{Endpoints: []string{"localhost:1"}, DriverOptions: map[string]string{fetchMaxWaitOption: "not-a-duration"}})
		assertFatalOpenError(t, err, fetchMaxWaitOption)
	})
	for _, val := range []string{"1ns", "1.5ms", (maxKafkaFetchMaxWait + time.Millisecond).String()} {
		t.Run("rejects/"+val, func(t *testing.T) {
			_, err := resolveFetchMaxWait(map[string]string{fetchMaxWaitOption: val})
			if err == nil || !strings.Contains(err.Error(), "1ms") || !strings.Contains(err.Error(), maxKafkaFetchMaxWait.String()) {
				t.Fatalf("resolveFetchMaxWait(%q) = %v, want range refusal", val, err)
			}
		})
	}
}

func TestAssignmentWarnings(t *testing.T) {
	t.Run("skips retry tiers", func(t *testing.T) {
		c := &consumer{
			clock:   clock.NewReal(),
			cfg:     driver.ConsumerConfig{Delays: map[string]time.Duration{"orders.retry.1": time.Second}},
			budgets: map[string]int{"orders.retry.1": 4, "orders": 4},
			owned:   map[partitionKey]bool{{destination: "orders.retry.1"}: true, {destination: "orders"}: true},
		}
		c.mu.Lock()
		ws := c.assignmentWarningsLocked(map[string][]int32{"orders.retry.1": {0}, "orders": {0}})
		c.mu.Unlock()
		if len(ws) != 1 || ws[0].destination != "orders" || ws[0].held != 1 || ws[0].budget != 4 {
			t.Fatalf("warnings = %+v, want orders 1/4", ws)
		}
	})
	t.Run("warns once across two rounds", func(t *testing.T) {
		c := &consumer{
			clock:   clock.NewReal(),
			budgets: map[string]int{"orders": 3},
			owned:   map[partitionKey]bool{{destination: "orders", partition: 0}: true},
		}
		c.mu.Lock()
		first := c.assignmentWarningsLocked(map[string][]int32{"orders": {0}})
		c.owned[partitionKey{destination: "orders", partition: 1}] = true
		c.owned[partitionKey{destination: "orders", partition: 2}] = true
		second := c.assignmentWarningsLocked(map[string][]int32{"orders": {1, 2}})
		held := c.ownedPartitionsLocked("orders")
		c.mu.Unlock()
		if len(first) != 1 || len(second) != 0 || held != 3 {
			t.Fatalf("first=%d second=%d held=%d, want 1/0/3", len(first), len(second), held)
		}
	})
}

func TestInboundMessageEnqueueFields(t *testing.T) {
	t.Parallel()
	receivedAt := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	producerAt := receivedAt.Add(-time.Hour)
	brokerAt := receivedAt.Add(-2 * time.Hour)
	for _, tc := range []struct {
		name       string
		rec        *kgo.Record
		wantAt     time.Time
		wantSource driver.EnqueueSource
	}{
		{name: "producer", rec: kafkaTestRecord(t, "orders", 0, 1, producerAt, 0, false), wantAt: producerAt, wantSource: driver.EnqueueSourceProducer},
		{name: "broker", rec: kafkaTestRecord(t, "orders", 0, 1, brokerAt, 1, false), wantAt: brokerAt, wantSource: driver.EnqueueSourceBroker},
		{name: "zero", rec: &kgo.Record{Topic: "orders", Partition: 0, Offset: 1}, wantSource: driver.EnqueueSourceUnknown},
		{name: "unknown type", rec: kafkaTestRecord(t, "orders", 0, 1, producerAt, -1, false), wantSource: driver.EnqueueSourceUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := inboundMessage(tc.rec, nil, receivedAt)
			if !msg.EnqueuedAt.Equal(tc.wantAt) || msg.EnqueuedAtSource != tc.wantSource || !msg.ReceivedAt.Equal(receivedAt) {
				t.Fatalf("got (%v, %v, %v), want (%v, %v, %v)", msg.EnqueuedAt, msg.EnqueuedAtSource, msg.ReceivedAt, tc.wantAt, tc.wantSource, receivedAt)
			}
		})
	}
}

func waitForKafkaConsumerState(t *testing.T, c *consumer, description string, check func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !check() {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s: %v", description, ctx.Err())
		case <-ticker.C:
		}
	}
}

func TestConsumerStaticMembershipOptionInspection(t *testing.T) {
	cfg := driver.ConsumerConfig{Group: "group", Destinations: []string{"topic"}}
	for _, tc := range []struct {
		name       string
		static     bool
		instanceID string
		enabled    bool
	}{
		{name: "enabled", static: true, instanceID: "worker-1", enabled: true},
		{name: "disabled", instanceID: "worker-1"},
		{name: "empty id", static: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts, err := consumerClientOpts(&conn{clientOpts: []kgo.Opt{noDialKafkaOption()}, staticMembership: tc.static, instanceID: tc.instanceID}, cfg, "group", nil)
			if err != nil {
				t.Fatalf("consumerClientOpts: %v", err)
			}
			cl, err := kgo.NewClient(opts...)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			defer cl.Close()
			vals := cl.OptValues(kgo.InstanceID)
			if tc.enabled && (len(vals) != 2 || vals[0] != tc.instanceID || vals[1] != true) {
				t.Fatalf("InstanceID = %v, want [%s true]", vals, tc.instanceID)
			}
			if !tc.enabled && len(vals) == 2 && vals[1] == true {
				t.Fatalf("InstanceID unexpectedly enabled: %v", vals)
			}
		})
	}
}

func newRevokeTestConsumer(t *testing.T, errCap int, drainTimeout time.Duration) (*consumer, partitionKey, *ackTracker) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers("localhost:1"), noDialKafkaOption())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(cl.Close)
	key := partitionKey{destination: "topic", partition: 0}
	tr := newAckTracker(0)
	return &consumer{
		client: cl, errors: make(chan error, errCap), rebalanceDrainTimeout: drainTimeout,
		clock: clock.NewReal(), trackers: map[partitionKey]*ackTracker{key: tr},
		owned: map[partitionKey]bool{key: true}, settlers: make(map[*settler]struct{}),
		settlerCh: make(chan struct{}, 1), unsettled: map[string]int{"topic": 1},
		admitted: 1, budgets: map[string]int{"topic": 1}, pauseReasons: make(map[string]pauseReasonSet),
	}, key, tr
}

func newAdmissionTestConsumer(msgCap, budget int) *consumer {
	return &consumer{
		trackers: make(map[partitionKey]*ackTracker), owned: make(map[partitionKey]bool),
		settlers: make(map[*settler]struct{}), messages: make(chan driver.InboundMessage, msgCap),
		budgets: map[string]int{"topic": budget}, unsettled: map[string]int{"topic": 0},
		pauseReasons: make(map[string]pauseReasonSet), clock: clock.NewFake(time.Unix(0, 0)),
	}
}

func TestConsumerRevokeAndLostBounds(t *testing.T) {
	t.Run("waits inside bound", func(t *testing.T) {
		c, key, tr := newRevokeTestConsumer(t, 1, 500*time.Millisecond)
		s := &settler{owner: c, record: &kgo.Record{Topic: "topic", Partition: 0}, tracker: tr, key: key}
		c.settlers[s] = struct{}{}
		done := make(chan struct{})
		start := time.Now()
		go func() {
			c.onPartitionsRevoked(context.Background(), nil, map[string][]int32{"topic": {0}})
			close(done)
		}()
		waitForKafkaConsumerState(t, c, "partition unowned", func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			return !c.owned[key]
		})
		c.completeSettlement(s, false)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("onPartitionsRevoked timed out")
		}
		if time.Since(start) >= 450*time.Millisecond {
			t.Fatalf("revoke waited too long: %v", time.Since(start))
		}
		if err := tr.Ack(0, nil); !errors.Is(err, ErrRevoked) {
			t.Fatalf("Ack after drop = %v, want ErrRevoked", err)
		}
	})
	t.Run("tombstones after bound", func(t *testing.T) {
		c, key, tr := newRevokeTestConsumer(t, 1, 60*time.Millisecond)
		c.settlers[&settler{owner: c, record: &kgo.Record{Topic: "topic", Partition: 0}, tracker: tr, key: key}] = struct{}{}
		start := time.Now()
		done := make(chan struct{})
		go func() {
			c.onPartitionsRevoked(context.Background(), nil, map[string][]int32{"topic": {0}})
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(400 * time.Millisecond):
			t.Fatal("onPartitionsRevoked exceeded bound")
		}
		if elapsed := time.Since(start); elapsed < 50*time.Millisecond || elapsed > 350*time.Millisecond {
			t.Fatalf("elapsed = %v, want ~60ms", elapsed)
		}
		if err := tr.Ack(0, nil); !errors.Is(err, ErrRevoked) {
			t.Fatalf("Ack after bound = %v, want ErrRevoked", err)
		}
	})
	t.Run("lost drops immediately", func(t *testing.T) {
		c, key, tr := newRevokeTestConsumer(t, 2, 5*time.Second)
		c.settlers[&settler{owner: c, record: &kgo.Record{Topic: "topic", Partition: 0}, tracker: tr, key: key}] = struct{}{}
		start := time.Now()
		c.onPartitionsLost(context.Background(), nil, map[string][]int32{"topic": {0}})
		if time.Since(start) > 100*time.Millisecond {
			t.Fatalf("onPartitionsLost waited: %v", time.Since(start))
		}
		if err := tr.Ack(0, nil); !errors.Is(err, ErrRevoked) {
			t.Fatalf("Ack after lost = %v, want ErrRevoked", err)
		}
		for {
			select {
			case err := <-c.Errors():
				if kind, ok := driver.Classify(err); !ok || kind != driver.KindNotification {
					t.Fatalf("unexpected error %v", err)
				}
			default:
				return
			}
		}
	})
}

func TestConsumerRefusesRebalanceTimeoutBelowRevokeBound(t *testing.T) {
	const bound = 25 * time.Second
	if _, err := resolveRebalanceTimeout(map[string]string{"kafka.rebalanceTimeout": "10s"}, bound); err == nil ||
		!strings.Contains(err.Error(), "kafka.rebalanceTimeout") || !strings.Contains(err.Error(), "10s") || !strings.Contains(err.Error(), "25s") {
		t.Fatalf("resolveRebalanceTimeout(10s, 25s) = %v", err)
	}
	if got, err := resolveRebalanceTimeout(map[string]string{"kafka.rebalanceTimeout": "60s"}, bound); err != nil || got != 60*time.Second {
		t.Fatalf("60s = (%s, %v)", got, err)
	}
	if got, err := resolveRebalanceTimeout(nil, bound); err != nil || got != defaultKafkaRebalanceTimeout {
		t.Fatalf("default = (%s, %v)", got, err)
	}
	if _, err := resolveRebalanceTimeout(map[string]string{"kafka.rebalanceTimeout": "soon"}, bound); err == nil {
		t.Fatal("expected parse error for soon")
	}
	if got, err := resolveRebalanceTimeout(map[string]string{"kafka.rebalanceTimeout": "1s"}, 0); err != nil || got != time.Second {
		t.Fatalf("unbounded = (%s, %v)", got, err)
	}
}

func TestWaitForSettlersTimesOutOnFakeClock(t *testing.T) {
	key := partitionKey{destination: "topic", partition: 0}
	runWait := func(t *testing.T) (*consumer, *settler, *clock.Fake, <-chan struct{}) {
		t.Helper()
		fake := clock.NewFake(time.Unix(0, 0))
		s := &settler{key: key}
		c := &consumer{clock: fake, settlerCh: make(chan struct{}, 1), settlers: map[*settler]struct{}{s: {}}}
		done := make(chan struct{})
		go func() {
			c.waitForSettlers(map[partitionKey]struct{}{key: {}}, 60*time.Millisecond)
			close(done)
		}()
		guard := clock.NewReal().Timer(time.Second)
		defer guard.Stop()
		for fake.NumWaiters() == 0 {
			select {
			case <-guard.C:
				t.Fatal("timer not registered")
			default:
				runtime.Gosched()
			}
		}
		return c, s, fake, done
	}
	t.Run("settlement releases", func(t *testing.T) {
		c, s, _, done := runWait(t)
		c.mu.Lock()
		delete(c.settlers, s)
		c.mu.Unlock()
		c.settlerCh <- struct{}{}
		select {
		case <-done:
		case <-clock.NewReal().Timer(time.Second).C:
			t.Fatal("waitForSettlers did not return after settlement")
		}
	})
	t.Run("timeout advances fake clock", func(t *testing.T) {
		_, _, fake, done := runWait(t)
		select {
		case <-done:
			t.Fatal("returned before advance")
		default:
		}
		fake.Advance(60 * time.Millisecond)
		select {
		case <-done:
		case <-clock.NewReal().Timer(time.Second).C:
			t.Fatal("did not return after advance")
		}
	})
}

func TestConsumerStaleRecordFencing(t *testing.T) {
	key := partitionKey{destination: "topic", partition: 0}
	t.Run("buffered record fenced after revoke", func(t *testing.T) {
		c := newAdmissionTestConsumer(10, 10)
		c.onPartitionsAssigned(context.Background(), nil, map[string][]int32{"topic": {0}})
		c.onPartitionsRevoked(context.Background(), nil, map[string][]int32{"topic": {0}})
		seedQueuedRecords(c, &kgo.Record{Topic: "topic", Partition: 0, Offset: 42})
		if !c.flushPending() || len(queuedRecords(c, key)) != 0 || len(c.messages) != 0 {
			t.Fatalf("stale record leaked: queued=%d msgs=%d", len(queuedRecords(c, key)), len(c.messages))
		}
	})
	t.Run("unassigned record cannot revive", func(t *testing.T) {
		rec := &kgo.Record{Topic: "topic", Partition: 0, Offset: 7}
		c := newAdmissionTestConsumer(1, 1)
		c.mu.Lock()
		stale := c.isRecordStaleLocked(rec)
		c.mu.Unlock()
		if !stale {
			t.Fatal("unowned record not stale")
		}
		seedQueuedRecords(c, rec)
		c.flushPending()
		c.onPartitionsAssigned(context.Background(), nil, map[string][]int32{"topic": {0}})
		if len(queuedRecords(c, key)) != 0 || len(c.messages) != 0 || len(c.trackers) != 0 {
			t.Fatalf("revived: queued=%d msgs=%d trackers=%d", len(queuedRecords(c, key)), len(c.messages), len(c.trackers))
		}
	})
	t.Run("single partition drop keeps destination accounting", func(t *testing.T) {
		t0, t1 := newAckTracker(0), newAckTracker(0)
		c := &consumer{
			trackers: map[partitionKey]*ackTracker{key: t0, {destination: "topic", partition: 1}: t1},
			owned:    map[partitionKey]bool{key: true, {destination: "topic", partition: 1}: true},
			settlers: make(map[*settler]struct{}), unsettled: map[string]int{"topic": 7},
			admitted: 7, budgets: map[string]int{"topic": 10}, pauseReasons: make(map[string]pauseReasonSet), clock: clock.NewReal(),
		}
		c.dropTracker("topic", 0)
		if c.unsettled["topic"] != 7 || c.trackers[partitionKey{destination: "topic", partition: 1}] != t1 || t1.Ack(0, nil) != nil {
			t.Fatal("dropping partition 0 disturbed destination or partition 1")
		}
	})
}

func TestConsumerErrorChannelPriority(t *testing.T) {
	const capN = 8
	t.Run("severe does not displace fatal", func(t *testing.T) {
		c := &consumer{errors: make(chan error, capN)}
		c.sendError(classify("consumer", driver.KindFatal, errors.New("fatal")))
		for i := range capN - 1 {
			c.sendError(classify("consumer", driver.KindTransient, fmt.Errorf("transient %d", i)))
		}
		c.sendError(classify("consumer", driver.KindNotFound, errors.New("missing")))
		fatal := false
		for range capN {
			if k, ok := driver.Classify(<-c.errors); ok && k == driver.KindFatal {
				fatal = true
			}
		}
		if !fatal {
			t.Fatal("queued fatal displaced by severe error")
		}
	})
	t.Run("notification does not displace fatal", func(t *testing.T) {
		c := &consumer{errors: make(chan error, capN), clock: clock.NewReal()}
		c.sendError(classify("consumer", driver.KindFatal, errors.New("fatal")))
		for i := range capN - 1 {
			c.sendError(classify("consumer", driver.KindTransient, fmt.Errorf("transient %d", i)))
		}
		c.sendRebalanceError("assigned", map[string][]int32{"topic": {0}})
		fatal, note := false, false
		for range capN {
			k, ok := driver.Classify(<-c.Errors())
			fatal = fatal || (ok && k == driver.KindFatal)
			note = note || (ok && k == driver.KindNotification)
		}
		if !fatal || note {
			t.Fatalf("fatal=%t note=%t, want true/false", fatal, note)
		}
		c.sendRebalanceError("assigned", map[string][]int32{"topic": {0}})
		select {
		case err := <-c.Errors():
			if k, ok := driver.Classify(err); !ok || k != driver.KindNotification {
				t.Fatalf("got (%v, %t), want notification", k, ok)
			}
		default:
			t.Fatal("notification dropped when channel had space")
		}
	})
}

func TestConsumerNotificationsObservableAndQuietOnClose(t *testing.T) {
	c := &consumer{
		errors: make(chan error, 8), pauseReasons: make(map[string]pauseReasonSet),
		trackers: make(map[partitionKey]*ackTracker), owned: make(map[partitionKey]bool),
		settlers: make(map[*settler]struct{}), clock: clock.NewFake(time.Unix(0, 0)),
	}
	assertNote := func(want string) {
		t.Helper()
		select {
		case err := <-c.Errors():
			if k, ok := driver.Classify(err); !ok || k != driver.KindNotification || !strings.Contains(err.Error(), want) {
				t.Fatalf("got %v (kind=%v ok=%t), want %s notification", err, k, ok, want)
			}
		default:
			t.Fatalf("missing %s notification", want)
		}
	}
	c.onPartitionsAssigned(context.Background(), nil, map[string][]int32{"topic": {0}})
	assertNote("assigned")
	c.onPartitionsRevoked(context.Background(), nil, map[string][]int32{"topic": {0}})
	assertNote("revoked")
	c.onPartitionsLost(context.Background(), nil, map[string][]int32{"topic": {0}})
	assertNote("lost")

	c.mu.Lock()
	c.stopped = true
	c.mu.Unlock()
	for _, ev := range []string{"assigned", "revoked", "lost"} {
		c.sendRebalanceError(ev, map[string][]int32{"topic": {0}})
	}
	select {
	case err := <-c.Errors():
		t.Fatalf("unexpected notification after close: %v", err)
	default:
	}
}

func TestConsumerLeaveSelectsMembershipPath(t *testing.T) {
	for _, tc := range []struct {
		name       string
		static     bool
		instanceID string
	}{
		{name: "static instance", static: true, instanceID: "worker-1"},
		{name: "dynamic member"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantErr := errors.New("leave failed")
			var staticCalls, dynamicCalls int
			var gotGroup, gotID string
			c := &consumer{
				group: "group", staticMembership: tc.static, instanceID: tc.instanceID,
				errors: make(chan error, 1), clock: clock.NewReal(),
				leaveRequestC: make(chan struct{}, 1), leaveStopC: make(chan struct{}),
				leaveFinished: make(chan struct{}), leaveLoopDone: make(chan struct{}),
			}
			c.leaveStatic = func(_ context.Context, g, id string) error { staticCalls++; gotGroup, gotID = g, id; return wantErr }
			c.leaveDynamic = func(context.Context) error { dynamicCalls++; return wantErr }
			c.leaveFn = c.leaveGroup
			if _, err := c.waitForLeave(context.Background()); !errors.Is(err, wantErr) {
				t.Fatalf("waitForLeave = %v, want %v", err, wantErr)
			}
			<-c.leaveLoopDone
			if tc.static && (staticCalls != 1 || dynamicCalls != 0 || gotGroup != "group" || gotID != tc.instanceID) {
				t.Fatalf("static=(%d,%q,%q) dynamic=%d", staticCalls, gotGroup, gotID, dynamicCalls)
			}
			if !tc.static && (staticCalls != 0 || dynamicCalls != 1) {
				t.Fatalf("static=%d dynamic=%d", staticCalls, dynamicCalls)
			}
			select {
			case err := <-c.errors:
				if !errors.Is(err, wantErr) {
					t.Fatalf("Errors() = %v, want %v", err, wantErr)
				}
			default:
				t.Fatal("leave error not reported")
			}
		})
	}
}

func TestConsumerLeaveTeardownCancelsBoundedOperation(t *testing.T) {
	c := newLeaveTestConsumer(t, newLeaveTestConnection("topic"), "topic", 1)
	c.pollDone = make(chan struct{})
	c.rebalanceDrainTimeout = time.Hour
	started, canceled := make(chan struct{}), make(chan struct{})
	c.leaveFn = func(ctx context.Context, _ leaveRequest) error {
		close(started)
		<-ctx.Done()
		close(canceled)
		return ctx.Err()
	}
	drainCtx, cancelDrain := context.WithCancel(context.Background())
	drainDone := make(chan error, 1)
	go func() { drainDone <- c.Drain(drainCtx) }()
	waitForKafkaConsumerState(t, c, "draining", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.draining
	})
	cancelDrain()
	if err := <-drainDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("Drain = %v, want context.Canceled", err)
	}
	c.requestLeave()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("leave did not start")
	}
	tCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { c.closeTeardown(tCtx); close(done) }()
	select {
	case <-canceled:
	case <-tCtx.Done():
		t.Fatal("leave context not canceled")
	}
	select {
	case <-done:
	case <-tCtx.Done():
		t.Fatal("teardown exceeded context")
	}
}

func TestConsumerSendCommitsRespectsContextWhileWaitingOnOffsetSem(t *testing.T) {
	cl, err := kgo.NewClient(noDialKafkaOption())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cl.Close()
	c := &consumer{client: cl, offsetSem: make(chan struct{}, 1)}
	c.offsetSem <- struct{}{}
	key := partitionKey{destination: "topic", partition: 0}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	done := make(chan map[partitionKey]error, 1)
	go func() { done <- c.sendCommits(ctx, map[partitionKey]int64{key: 5}) }()
	select {
	case res := <-done:
		if !errors.Is(res[key], context.DeadlineExceeded) {
			t.Fatalf("sendCommits = %v, want DeadlineExceeded", res[key])
		}
	case <-time.After(time.Second):
		t.Fatal("sendCommits did not exit on ctx expiry")
	}
}

func TestFormatKafkaRef(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("a", 80)
	for _, tc := range []struct {
		topic string
		part  int32
		off   int64
		want  string
	}{
		{"orders", 3, 42, "orders/3/42"},
		{"t", 0, 0, "t/0/0"},
		{long, 12, 9876543210, long + "/12/9876543210"},
	} {
		if got := formatKafkaRef(tc.topic, tc.part, tc.off); got != tc.want {
			t.Fatalf("formatKafkaRef() = %q, want %q", got, tc.want)
		}
	}
}

func TestDeliverHeadRequeueIgnoresHandlerMutations(t *testing.T) {
	c, key := newHoldRuleConsumer(t, 1)
	seedQueuedRecords(c, &kgo.Record{
		Topic: key.destination, Partition: key.partition, Offset: 5,
		Key: []byte("orig-key"), Value: []byte("orig-body"), Headers: []kgo.RecordHeader{{Key: "h", Value: []byte("orig-hdr")}},
	})
	c.flushPending()
	first := holdRuleDelivery(t, c)
	first.Key[0], first.Body[0], first.Headers[0].Value[0] = 'X', 'Y', 'Z'
	if err := first.Settle.Nack(context.Background(), driver.NackOptions{Requeue: true}); err != nil {
		t.Fatalf("Nack(requeue): %v", err)
	}
	r := holdRuleDelivery(t, c)
	if !bytes.Equal(r.Key, []byte("orig-key")) || !bytes.Equal(r.Body, []byte("orig-body")) || len(r.Headers) != 1 || !bytes.Equal(r.Headers[0].Value, []byte("orig-hdr")) {
		t.Fatalf("mutated redelivery: key=%q body=%q hdrs=%#v", r.Key, r.Body, r.Headers)
	}
}

func TestTrackerBaseLockedScansOnlyOwnPartition(t *testing.T) {
	key, other := partitionKey{destination: "orders", partition: 0}, partitionKey{destination: "orders", partition: 1}
	c := &consumer{pending: map[partitionKey][]*kgo.Record{
		key:   {{Topic: "orders", Partition: 0, Offset: 10}, {Topic: "orders", Partition: 0, Offset: 7}, {Topic: "orders", Partition: 0, Offset: 12}},
		other: {{Topic: "orders", Partition: 1, Offset: 1}},
	}}
	c.mu.Lock()
	got := c.trackerBaseLocked(key, 9)
	c.mu.Unlock()
	if got != 7 {
		t.Fatalf("trackerBaseLocked = %d, want 7", got)
	}
}

func TestFlushPendingVisitedKeys(t *testing.T) {
	t.Run("partial pass deduplicates", func(t *testing.T) {
		c, key := newHoldRuleConsumer(t, holdRuleBudget)
		c.mu.Lock()
		c.partialScan = true
		c.trackers[key] = newAckTracker(10)
		c.pending[key] = []*kgo.Record{holdRuleRecord(key, 0), holdRuleRecord(key, 1), holdRuleRecord(key, 2)}
		c.markDirtyLocked(key)
		c.mu.Unlock()
		if !c.flushPending() || c.visitedAll || len(c.visitedKeys) != 1 || c.visitedKeys[0] != key || len(c.visitedSet) != 0 {
			t.Fatalf("visitedAll=%t keys=%v set=%d", c.visitedAll, c.visitedKeys, len(c.visitedSet))
		}
	})
	t.Run("full pass skips visitedKeys", func(t *testing.T) {
		c, key := newHoldRuleConsumer(t, holdRuleBudget)
		seedQueuedRecords(c, holdRuleRecord(key, 0))
		c.mu.Lock()
		c.partialScan = false
		c.mu.Unlock()
		if !c.flushPending() || !c.visitedAll || len(c.visitedKeys) != 0 {
			t.Fatalf("visitedAll=%t keys=%v", c.visitedAll, c.visitedKeys)
		}
	})
}
