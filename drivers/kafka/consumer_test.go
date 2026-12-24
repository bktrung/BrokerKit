package kafka

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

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
	// A cooperative rebalance can hand out partitions in two rounds, so the first round can look
	// short of a budget that the second one fills. The warning may be early then, but it must
	// not repeat.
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
		owned: map[partitionKey]bool{key: true}, settlers: make(map[partitionKey]*settler),
		settlerCh: make(chan struct{}, 1), commitFn: commitNothing, unsettled: map[string]int{"topic": 1},
		admitted: 1, budgets: map[string]int{"topic": 1}, userPaused: make(map[string]bool),
	}, key, tr
}

func newAdmissionTestConsumer(msgCap, budget int) *consumer {
	return &consumer{
		trackers: make(map[partitionKey]*ackTracker), owned: make(map[partitionKey]bool),
		settlers: make(map[partitionKey]*settler), messages: make(chan driver.InboundMessage, msgCap), commitFn: commitNothing,
		budgets: map[string]int{"topic": budget}, unsettled: map[string]int{"topic": 0},
		userPaused: make(map[string]bool), clock: clock.NewFake(time.Unix(0, 0)),
	}
}

func TestConsumerRevokeAndLostBounds(t *testing.T) {
	t.Run("waits inside bound", func(t *testing.T) {
		c, key, tr := newRevokeTestConsumer(t, 1, 500*time.Millisecond)
		s := &settler{owner: c, record: &kgo.Record{Topic: "topic", Partition: 0}, tracker: tr, key: key}
		c.settlers[s.key] = s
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
		c.completeSettlement(s)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("onPartitionsRevoked timed out")
		}
		if time.Since(start) >= 450*time.Millisecond {
			t.Fatalf("revoke waited too long: %v", time.Since(start))
		}
		if err := tr.Ack(0, commitOK); !errors.Is(err, ErrRevoked) {
			t.Fatalf("Ack after drop = %v, want ErrRevoked", err)
		}
	})
	t.Run("tombstones after bound", func(t *testing.T) {
		c, key, tr := newRevokeTestConsumer(t, 1, 60*time.Millisecond)
		c.settlers[key] = &settler{owner: c, record: &kgo.Record{Topic: "topic", Partition: 0}, tracker: tr, key: key}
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
		if err := tr.Ack(0, commitOK); !errors.Is(err, ErrRevoked) {
			t.Fatalf("Ack after bound = %v, want ErrRevoked", err)
		}
	})
	// A lost partition already belongs to someone else, so there is nothing to wait for. The 5s
	// drain bound would show up if the callback waited.
	t.Run("lost drops immediately", func(t *testing.T) {
		c, key, tr := newRevokeTestConsumer(t, 2, 5*time.Second)
		c.settlers[key] = &settler{owner: c, record: &kgo.Record{Topic: "topic", Partition: 0}, tracker: tr, key: key}
		start := time.Now()
		c.onPartitionsLost(context.Background(), nil, map[string][]int32{"topic": {0}})
		if time.Since(start) > 100*time.Millisecond {
			t.Fatalf("onPartitionsLost waited: %v", time.Since(start))
		}
		if err := tr.Ack(0, commitOK); !errors.Is(err, ErrRevoked) {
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
		c := &consumer{clock: fake, settlerCh: make(chan struct{}, 1), commitFn: commitNothing, settlers: map[partitionKey]*settler{s.key: s}}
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
		delete(c.settlers, s.key)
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
	// A record of a partition this consumer does not own must not create a tracker. The next
	// assignment would inherit its commit point.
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
			settlers: make(map[partitionKey]*settler), unsettled: map[string]int{"topic": 7},
			admitted: 7, budgets: map[string]int{"topic": 10}, userPaused: make(map[string]bool), clock: clock.NewReal(),
		}
		c.dropTracker("topic", 0)
		if c.unsettled["topic"] != 7 || c.trackers[partitionKey{destination: "topic", partition: 1}] != t1 || t1.Ack(0, commitOK) != nil {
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
		errors: make(chan error, 8), userPaused: make(map[string]bool),
		trackers: make(map[partitionKey]*ackTracker), owned: make(map[partitionKey]bool),
		settlers: make(map[partitionKey]*settler), clock: clock.NewFake(time.Unix(0, 0)), commitFn: commitNothing,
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

func TestConsumerSendCommitsRespectsContextWhileWaitingOnOffsetSem(t *testing.T) {
	cl, err := kgo.NewClient(noDialKafkaOption())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cl.Close()
	c := &consumer{client: cl}
	c.committer.turnChan() <- struct{}{}
	key := partitionKey{destination: "topic", partition: 0}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	done := make(chan map[partitionKey]error, 1)
	go func() { done <- c.committer.sendDirect(ctx, map[partitionKey]int64{key: 5}, c.sendCommits) }()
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

func TestConsumerRevokeWhileDrainingWaitsAndPreservesRetained(t *testing.T) {
	p0 := partitionKey{destination: "topic", partition: 0}
	p1 := partitionKey{destination: "topic", partition: 1}
	t0, t1 := newAckTracker(10), newAckTracker(20)
	s0 := &settler{record: &kgo.Record{Topic: "topic", Partition: 0, Offset: 10}, tracker: t0, key: p0}
	s1 := &settler{record: &kgo.Record{Topic: "topic", Partition: 1, Offset: 20}, tracker: t1, key: p1}
	var commitMu sync.Mutex
	var committed []map[partitionKey]int64
	var leaveCalls atomic.Int32
	clk := clock.NewFake(time.Unix(0, 0))
	c := &consumer{
		errors:                make(chan error, 8),
		clock:                 clk,
		rebalanceDrainTimeout: 500 * time.Millisecond,
		trackers:              map[partitionKey]*ackTracker{p0: t0, p1: t1},
		owned:                 map[partitionKey]bool{p0: true, p1: true},
		settlers:              map[partitionKey]*settler{p0: s0, p1: s1},
		settlerCh:             make(chan struct{}, 1), commitFn: commitNothing,
		unsettled:  map[string]int{"topic": 2},
		admitted:   2,
		budgets:    map[string]int{"topic": 2},
		userPaused: make(map[string]bool),
		draining:   true,
		leaveCtx:   context.Background(),
		leaveDone:  make(chan struct{}),

		leaveFn: func(context.Context) error {
			leaveCalls.Add(1)
			return nil
		},
	}
	s0.owner = c
	s1.owner = c
	c.commitFn = func(_ context.Context, points map[partitionKey]int64) map[partitionKey]error {
		cp := maps.Clone(points)
		commitMu.Lock()
		committed = append(committed, cp)
		commitMu.Unlock()
		return nil
	}

	revokeDone := make(chan struct{})
	go func() {
		c.onPartitionsRevoked(context.Background(), nil, map[string][]int32{"topic": {0}})
		close(revokeDone)
	}()

	waitForKafkaConsumerState(t, c, "p0 unowned", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return !c.owned[p0]
	})

	// While s0 is still in flight, revoke must wait and leave must not be requested.
	select {
	case <-revokeDone:
		t.Fatal("onPartitionsRevoked returned before revoked settler finished")
	default:
	}
	if leaveCalls.Load() != 0 {
		t.Fatal("left prematurely")
	}

	// The revoke waits for s0 before it drops the tracker for good, so this Ack must succeed.
	if err := s0.Ack(context.Background()); err != nil {
		t.Fatalf("s0.Ack during draining revoke = %v, want nil", err)
	}
	select {
	case <-revokeDone:
	case <-time.After(time.Second):
		t.Fatal("onPartitionsRevoked did not complete after s0 settled")
	}

	// s1 on retained p1 is still active, so leave must NOT have been requested yet.
	if leaveCalls.Load() != 0 {
		t.Fatalf("leaveCalls=%d while retained p1 settler still active", leaveCalls.Load())
	}

	// Settled prefix commit for p0 must have recorded offset 11.
	commitMu.Lock()
	sawPrefix := false
	for _, m := range committed {
		if m[p0] == 11 {
			sawPrefix = true
		}
	}
	commitMu.Unlock()
	if !sawPrefix {
		t.Fatalf("committed = %v, expected p0:11", committed)
	}

	// Settling retained s1 now triggers leaveRequested.
	if err := s1.Ack(context.Background()); err != nil {
		t.Fatalf("s1.Ack = %v, want nil", err)
	}
	<-c.leaveDone
	if leaveCalls.Load() != 1 {
		t.Fatal("no leave after final retained settler settled")
	}
}

func TestWaitForSettlersWakesOnDetachAllTrackers(t *testing.T) {
	key := partitionKey{destination: "topic", partition: 0}
	fake := clock.NewFake(time.Unix(0, 0))
	s := &settler{key: key}
	c := &consumer{
		clock:     fake,
		settlerCh: make(chan struct{}, 1), commitFn: commitNothing,
		settlers: map[partitionKey]*settler{s.key: s},
		trackers: map[partitionKey]*ackTracker{key: newAckTracker(0)},
		owned:    map[partitionKey]bool{key: true},
	}
	done := make(chan struct{})
	go func() {
		// The fake clock never advances, so only the detach signal can end this wait.
		c.waitForSettlers(map[partitionKey]struct{}{key: {}}, 25*time.Second)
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
	c.mu.Lock()
	_ = c.detachAllTrackersLocked()
	c.mu.Unlock()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("waitForSettlers did not wake immediately after detachAllTrackersLocked")
	}
}

func TestConsumerCommitOffsetSkipsRevokedWaiterAfterOffsetSem(t *testing.T) {
	var offsetCommits atomic.Int32
	// Kafka 2.0 has no flexible request versions, so the fixture can parse frames without tagged
	// fields. Version -1 turns ApiVersions off, so the client uses these limits as they are.
	versions := kversion.FromString("2.0.0")
	versions.SetMaxKeyVersion(18, -1)
	versions.SetMaxKeyVersion(3, 4)
	versions.SetMaxKeyVersion(10, 1) // FindCoordinator
	versions.SetMaxKeyVersion(8, 2)  // OffsetCommit

	var (
		mu      sync.Mutex
		pipes   []net.Conn
		workers sync.WaitGroup
		closed  bool
	)
	cl, err := kgo.NewClient(
		kgo.SeedBrokers("commit-guard:9092"),
		kgo.ConsumerGroup("g"),
		kgo.MaxVersions(versions),
		kgo.RequestRetries(0),
		kgo.Dialer(func(_ context.Context, _, _ string) (net.Conn, error) {
			mu.Lock()
			defer mu.Unlock()
			if closed {
				return nil, net.ErrClosed
			}
			front, back := net.Pipe()
			pipes = append(pipes, front, back)
			workers.Go(func() {
				defer back.Close()
				for {
					var size [4]byte
					if _, err := io.ReadFull(back, size[:]); err != nil {
						return
					}
					n := binary.BigEndian.Uint32(size[:])
					frame := make([]byte, n)
					if _, err := io.ReadFull(back, frame); err != nil {
						return
					}
					key := binary.BigEndian.Uint16(frame)
					version := int16(binary.BigEndian.Uint16(frame[2:])) //nolint:gosec // pinned test API version
					corrID := frame[4:8]
					clientIDLen := int(binary.BigEndian.Uint16(frame[8:10]))
					payload := frame[10+clientIDLen:]
					var body []byte
					switch key {
					case 3:
						resp := kmsg.NewPtrMetadataResponse()
						resp.Version = version
						resp.ControllerID = 1
						resp.Brokers = []kmsg.MetadataResponseBroker{{NodeID: 1, Host: "commit-guard", Port: 9092}}
						body = resp.AppendTo(nil)
					case 10:
						resp := kmsg.NewPtrFindCoordinatorResponse()
						resp.Version = version
						resp.NodeID = 1
						resp.Host = "commit-guard"
						resp.Port = 9092
						body = resp.AppendTo(nil)
					case 8:
						offsetCommits.Add(1)
						req := kmsg.NewPtrOffsetCommitRequest()
						req.SetVersion(version)
						_ = req.ReadFrom(payload)
						resp := kmsg.NewPtrOffsetCommitResponse()
						resp.Version = version
						for _, topic := range req.Topics {
							rt := kmsg.OffsetCommitResponseTopic{Topic: topic.Topic}
							for _, part := range topic.Partitions {
								rt.Partitions = append(rt.Partitions, kmsg.OffsetCommitResponseTopicPartition{Partition: part.Partition})
							}
							resp.Topics = append(resp.Topics, rt)
						}
						body = resp.AppendTo(nil)
					default:
						return
					}
					respFrame := make([]byte, 8+len(body))
					binary.BigEndian.PutUint32(respFrame[:4], uint32(4+len(body))) //nolint:gosec // bounded fixture frame
					copy(respFrame[4:8], corrID)
					copy(respFrame[8:], body)
					if _, err := back.Write(respFrame); err != nil {
						return
					}
				}
			})
			return front, nil
		}),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() {
		cl.Close()
		mu.Lock()
		closed = true
		for _, p := range pipes {
			_ = p.Close()
		}
		mu.Unlock()
		workers.Wait()
	})
	c := &consumer{
		client: cl,
		group:  "g",
	}
	c.commitFn = c.sendCommits
	turn := c.committer.turnChan()
	// Hold the turn so commitOffset queues its commit and waits.
	turn <- struct{}{}
	key := partitionKey{destination: "topic", partition: 0}
	tr := newAckTracker(0)
	errCh := make(chan error, 1)
	go func() {
		errCh <- c.commitOffset(context.Background(), key, tr, 42)
	}()
	// Wait until the commit is queued behind the held turn.
	waitForKafkaConsumerState(t, c, "commit round claimed", func() bool {
		c.committer.mu.Lock()
		defer c.committer.mu.Unlock()
		return len(c.committer.queue) == 1
	})
	// Revoke the tracker while its commit waits, then let the commit take the turn.
	tr.Drop()
	<-turn
	if err := <-errCh; !errors.Is(err, ErrRevoked) {
		t.Fatalf("commitOffset = %v, want ErrRevoked", err)
	}
	if got := offsetCommits.Load(); got != 0 {
		t.Fatalf("OffsetCommit RPCs = %d, want 0", got)
	}
	// The revoke path commits what a dropped tracker had settled, so sendCommits itself must not
	// check for a revoke.
	res := c.sendCommits(context.Background(), map[partitionKey]int64{key: 7})
	if res[key] != nil || offsetCommits.Load() != 1 {
		t.Fatalf("sendCommits res=%v rpcs=%d, want nil and 1 RPC", res[key], offsetCommits.Load())
	}
}

func TestReserveConsumerExclusiveScopedByGroup(t *testing.T) {
	cn := &conn{consumers: make(map[*consumer]struct{})}
	add := func(group string, dest string, ordering driver.Ordering) error {
		return cn.reserveConsumer(&consumer{
			cfg:          driver.ConsumerConfig{Group: group, Destinations: []string{dest}, Ordering: ordering},
			destinations: []string{dest},
		})
	}
	if err := add("g1", "orders", driver.OrderingKey); err != nil {
		t.Fatalf("first named group failed: %v", err)
	}
	if err := add("g2", "orders", driver.OrderingKey); err != nil {
		t.Fatalf("distinct named group should be allowed: %v", err)
	}
	if err := add("g3", "orders", driver.OrderingNone); err != nil {
		t.Fatalf("distinct non-exclusive named group should be allowed: %v", err)
	}
	if err := add("g1", "orders", driver.OrderingKey); !errors.Is(err, errExclusiveConsumer) {
		t.Fatalf("same named group = %v, want errExclusiveConsumer", err)
	}
	if err := add("", "orders", driver.OrderingKey); !errors.Is(err, errExclusiveConsumer) {
		t.Fatalf("anonymous exclusive group = %v, want errExclusiveConsumer", err)
	}
	if err := add("", "events", driver.OrderingKey); err != nil {
		t.Fatalf("anonymous on disjoint topic failed: %v", err)
	}
	if err := add("g4", "events", driver.OrderingKey); !errors.Is(err, errExclusiveConsumer) {
		t.Fatalf("named colliding with anonymous exclusive = %v, want errExclusiveConsumer", err)
	}
}

func TestHandleFetchesExitsOnFencedInstanceID(t *testing.T) {
	cl, err := kgo.NewClient(noDialKafkaOption())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cl.Close()
	c := &consumer{
		client: cl,
		errors: make(chan error, 4),
	}
	if cont := c.handleFetches(kafkaTestFetchError("orders", 0, kerr.FencedInstanceID), false); cont {
		t.Fatal("handleFetches returned true on FencedInstanceID, want false")
	}
	select {
	case err := <-c.Errors():
		if kind, ok := driver.Classify(err); !ok || kind != driver.KindFatal || !errors.Is(err, kerr.FencedInstanceID) {
			t.Fatalf("error = %v (kind=%v ok=%t), want fatal FencedInstanceID", err, kind, ok)
		}
	default:
		t.Fatal("expected fatal FencedInstanceID error on c.Errors()")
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
				leaveCtx:  context.Background(),
				leaveDone: make(chan struct{}),
			}
			c.leaveStatic = func(_ context.Context, g, id string) error { staticCalls++; gotGroup, gotID = g, id; return wantErr }
			c.leaveDynamic = func(context.Context) error { dynamicCalls++; return wantErr }
			c.leaveFn = c.leaveGroup
			if _, err := c.waitForLeave(context.Background()); !errors.Is(err, wantErr) {
				t.Fatalf("waitForLeave = %v, want %v", err, wantErr)
			}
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

func TestRevokeWhileDrainingCommitsBeforeLeaving(t *testing.T) {
	c := newLeaveTestConsumer(t, newLeaveTestConnection("topic"), "topic", 1)
	key := partitionKey{destination: "topic", partition: 0}
	tracker := newAckTracker(0)
	if err := tracker.Ack(0, commitOK); err != nil {
		t.Fatal(err)
	}
	var left atomic.Bool
	c.leaveFn = func(context.Context) error { left.Store(true); return nil }
	committed := false
	c.commitFn = func(_ context.Context, points map[partitionKey]int64) map[partitionKey]error {
		time.Sleep(20 * time.Millisecond) // let a leave that started too early run
		if left.Load() {
			t.Error("left the group before the final commit")
		}
		committed = points[key] == 1
		return nil
	}
	c.mu.Lock()
	c.draining = true
	c.owned = map[partitionKey]bool{key: true}
	c.trackers = map[partitionKey]*ackTracker{key: tracker}
	c.mu.Unlock()
	c.onPartitionsRevoked(context.Background(), nil, map[string][]int32{"topic": {0}})
	<-c.leaveDone
	if !committed || !left.Load() {
		t.Fatalf("committed=%t left=%t, want both", committed, left.Load())
	}
}

func TestRevokeWhileDrainingCommitsBeforeUnreadDeliveriesLeave(t *testing.T) {
	c := newLeaveTestConsumer(t, newLeaveTestConnection("topic"), "topic", 1)
	key := partitionKey{destination: "topic", partition: 0}
	tracker := newAckTracker(0)
	if err := tracker.Ack(0, commitOK); err != nil {
		t.Fatal(err)
	}
	c.leaveFn = func(context.Context) error { return nil }
	committed := false
	c.commitFn = func(context.Context, map[partitionKey]int64) map[partitionKey]error {
		committed = true
		if c.leaveRequested.Load() {
			t.Error("requested the leave before the final commit")
		}
		return nil
	}
	// The revoke discards this unread delivery, which leaves nothing outstanding. That is what
	// starts the leave of a draining consumer, so it must not happen before the commit.
	unread := &settler{owner: c, record: &kgo.Record{Topic: "topic", Offset: 1}, tracker: tracker, key: key}
	c.mu.Lock()
	c.draining = true
	c.owned = map[partitionKey]bool{key: true}
	c.trackers = map[partitionKey]*ackTracker{key: tracker}
	c.settlers = map[partitionKey]*settler{key: unread}
	c.messages = make(chan driver.InboundMessage, 1)
	c.messages <- driver.InboundMessage{Settle: unread}
	c.mu.Unlock()
	c.onPartitionsRevoked(context.Background(), nil, map[string][]int32{"topic": {0}})
	<-c.leaveDone
	if !committed {
		t.Fatal("the settled prefix was not committed")
	}
}

func TestDrainDoesNotWaitForALeaveAlreadyRequested(t *testing.T) {
	c := newLeaveTestConsumer(t, newLeaveTestConnection("topic"), "topic", 1)
	release := make(chan struct{})
	c.leaveFn = func(context.Context) error { <-release; return errors.New("leave failed") }
	c.requestLeave()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.Drain(ctx); err != nil {
		t.Fatalf("Drain = %v, want nil while the leave runs", err)
	}
	close(release)
	<-c.leaveDone
}

func TestRevokedSettlementWakesTheReassignedDelayedHead(t *testing.T) {
	c := newLeaveTestConsumer(t, newLeaveTestConnection("topic"), "topic", 1)
	key := partitionKey{destination: "topic", partition: 0}
	old := newAckTracker(0)
	old.Drop()
	late := &settler{owner: c, record: &kgo.Record{Topic: "topic"}, tracker: old, key: key}
	c.mu.Lock()
	c.owned = map[partitionKey]bool{key: true}
	c.trackers = map[partitionKey]*ackTracker{key: newAckTracker(1)}
	c.settlers = map[partitionKey]*settler{key: late}
	c.setHeadHoldLocked(key, c.currentTime().Add(time.Hour))
	c.pollWakePending = false
	c.mu.Unlock()
	if err := late.Ack(context.Background()); !errors.Is(err, ErrRevoked) {
		t.Fatalf("Ack = %v, want ErrRevoked", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.pollWakePending {
		t.Fatal("the hold was cleared and nothing will look at the delayed head again")
	}
}
