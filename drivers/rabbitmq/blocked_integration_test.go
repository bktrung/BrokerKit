//go:build integration

package rabbitmq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

// These tests raise a real memory alarm in the fixture container. None of them is parallel, because
// the alarm is node-wide and blocks every publisher on the broker.
//
// alarmWatermark is a share of memory no running node can stay under. blockedBatchMessages times
// blockedMessageSize is 16 MiB, more than the socket buffers on both sides hold. alarmGuardDelay
// lifts the alarm if a call is not bounded by its deadline: without it, a channel close that the
// blocked broker never answers would outlast the package timeout and hide which call was stuck.
const (
	alarmContainerEnv    = "BROKERKIT_RABBITMQ_CONTAINER"
	containerCLIEnv      = "BROKERKIT_CONTAINER_CLI"
	alarmWatermark       = "0.0000001"
	publishDeadline      = 3 * time.Second
	publishBound         = 5 * time.Second
	blockedBatchMessages = 256
	blockedMessageSize   = 64 << 10
	blockNoticeTimeout   = 15 * time.Second
	blockStatePoll       = 5 * time.Millisecond
	alarmGuardDelay      = 30 * time.Second
	unreportedDeadline   = 2 * time.Second
	unreportedBound      = 4 * time.Second
)

// requireAlarmContainer fails and does not skip, so a run that cannot raise the alarm never reports
// success.
func requireAlarmContainer(t *testing.T) string {
	t.Helper()
	container := os.Getenv(alarmContainerEnv)
	if container == "" {
		t.Fatalf("%s is empty: make test-rabbitmq passes its id", alarmContainerEnv)
	}
	return container
}

func containerCLI() string {
	if cli := strings.TrimSpace(os.Getenv(containerCLIEnv)); cli != "" {
		return cli
	}
	if _, err := exec.LookPath("kiri"); err == nil {
		return "kiri"
	}
	return "docker"
}

func rabbitmqctl(container string, args ...string) (string, error) {
	cli := containerCLI()
	cmd := exec.Command(cli, append([]string{"exec", container, "rabbitmqctl"}, args...)...) //nolint:gosec // fixture container id and literal args
	output, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%s exec rabbitmqctl %s: %w: %s", cli, strings.Join(args, " "), err, bytes.TrimSpace(output))
	}
	return strings.TrimSpace(string(output)), nil
}

// memoryWatermark reads the current setting so the test can put back exactly what it replaced. It
// fails on an absolute watermark, which this test cannot restore.
func memoryWatermark(t *testing.T, container string) string {
	t.Helper()
	status, err := rabbitmqctl(container, "status", "--formatter", "json")
	if err != nil {
		t.Fatalf("reading broker status: %v", err)
	}
	var parsed struct {
		Setting struct {
			Relative *float64 `json:"relative"`
		} `json:"vm_memory_high_watermark_setting"`
	}
	if err := json.Unmarshal([]byte(status), &parsed); err != nil {
		t.Fatalf("parsing broker status: %v", err)
	}
	if parsed.Setting.Relative == nil {
		t.Fatalf("vm_memory_high_watermark_setting is not relative: %s", status)
	}
	return strconv.FormatFloat(*parsed.Setting.Relative, 'f', -1, 64)
}

func raiseMemoryAlarm(t *testing.T, container string) func() {
	t.Helper()
	original := memoryWatermark(t, container)
	// A killed run can leave the alarm value behind. Restoring that would block every later test.
	if original == alarmWatermark {
		var err error
		if original, err = configuredMemoryWatermark(container); err != nil || original == alarmWatermark {
			t.Fatalf("configured watermark = %q err=%v", original, err)
		}
	}
	var once sync.Once
	restore := func() {
		once.Do(func() {
			if _, err := rabbitmqctl(container, "set_vm_memory_high_watermark", original); err != nil {
				t.Errorf("restoring vm_memory_high_watermark %s: %v", original, err)
			}
		})
	}
	// Register the restore first, so an alarm raised by a command that then reported an error is
	// still lifted.
	t.Cleanup(restore)
	if _, err := rabbitmqctl(container, "set_vm_memory_high_watermark", alarmWatermark); err != nil {
		t.Fatalf("raising memory alarm: %v", err)
	}
	return restore
}

func openBlockedDestination(t *testing.T, dest string) {
	t.Helper()
	ch := openRawChannelWithCleanup(t, []string{dest})
	if _, err := ch.QueueDeclare(dest, true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err != nil {
		t.Fatalf("QueueDeclare(%q): %v", dest, err)
	}
}

// raiseBlockedConnection publishes to trigger the notification: the broker tells a connection that
// it is blocked only when that connection publishes under the alarm. The publish is a raw one so
// that no code under test takes part in the setup.
func raiseBlockedConnection(t *testing.T, ctx context.Context, publicConn driver.Conn, dest string) {
	t.Helper()
	rc := publicConn.(*conn)
	events := rc.amqp.NotifyBlocked(make(chan amqp.Blocking, 1))
	ch, err := rc.amqp.Channel()
	if err != nil {
		t.Fatalf("raw channel: %v", err)
	}
	if err := ch.PublishWithContext(ctx, "", dest, false, false, amqp.Publishing{Body: []byte("trigger block")}); err != nil {
		t.Fatalf("trigger publish: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, blockNoticeTimeout)
	defer cancel()
	select {
	case ev := <-events:
		if !ev.Active {
			t.Fatalf("unexpected unblock event: %+v", ev)
		}
	case <-waitCtx.Done():
		t.Fatalf("broker did not report publishing block within %s", blockNoticeTimeout)
	}
	// The driver's listener got the event first, but its goroutine may not have recorded it yet.
	for deadline := time.Now().Add(blockNoticeTimeout); rc.blocked.Load() == nil && time.Now().Before(deadline); {
		time.Sleep(blockStatePoll)
	}
	if rc.blocked.Load() == nil {
		t.Fatalf("driver did not record publishing block within %s", blockNoticeTimeout)
	}
}

// blockedMessage sets an id because a batch without ids is published one message at a time and
// would never fill a socket buffer.
func blockedMessage(dest, id string) driver.OutboundMessage {
	return driver.OutboundMessage{Destination: dest, Headers: []driver.Header{{Key: "id", Value: []byte(id)}}, Body: []byte("blocked")}
}

func blockedBatch(dest string) []driver.OutboundMessage {
	body := bytes.Repeat([]byte("b"), blockedMessageSize)
	msgs := make([]driver.OutboundMessage, blockedBatchMessages)
	for i := range msgs {
		msgs[i] = blockedMessage(dest, fmt.Sprintf("blocked-%d", i))
		msgs[i].Body = body
	}
	return msgs
}

func publishUnderDeadline(ctx context.Context, p driver.Producer, deadline time.Duration, msgs ...driver.OutboundMessage) (time.Duration, error) {
	pCtx, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()
	start := time.Now()
	err := p.Publish(pCtx, msgs...)
	return time.Since(start), err
}

// openBlockedProducer must run before the alarm is raised. Cleanups run in reverse order, so its
// close, a round trip the blocked broker cannot answer, then runs after the alarm is lifted.
func openBlockedProducer(t *testing.T, c driver.Conn, ctx context.Context) driver.Producer {
	t.Helper()
	p, err := c.Producer(ctx, driver.ProducerConfig{})
	if err != nil {
		t.Fatalf("Producer: %v", err)
	}
	t.Cleanup(func() { _ = p.Close(context.WithoutCancel(ctx)) })
	return p
}

// assertBlockedByDeadline requires the deadline as the cause. Otherwise an unrelated transient
// failure that returns early would pass.
func assertBlockedByDeadline(t *testing.T, op string, err error) {
	t.Helper()
	if kind, ok := driver.Classify(err); err == nil || !ok || kind != driver.KindTransient || !strings.Contains(err.Error(), "blocked") || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%s = %v, want transient deadline+blocked error", op, err)
	}
}

func TestPingReportsBrokerPublishingBlock(t *testing.T) {
	container := requireAlarmContainer(t)
	const dest = "rabbitmq-driver-blocked-health"
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	openBlockedDestination(t, dest)
	c := openIntegrationConn(t, ctx, nil)
	restore := raiseMemoryAlarm(t, container)
	guard := time.AfterFunc(alarmGuardDelay, restore)
	defer guard.Stop()

	// The broker has not told this connection about the alarm yet, so this result is not asserted.
	_ = c.Ping(ctx)
	raiseBlockedConnection(t, ctx, c, dest)
	if err := c.Ping(ctx); err == nil || !strings.Contains(err.Error(), "blocked") {
		t.Fatalf("Ping under block = %v", err)
	} else if kind, ok := driver.Classify(err); !ok || kind != driver.KindTransient {
		t.Fatalf("Ping under block kind = (%v, %t), want transient", kind, ok)
	}
	restore()
	waitCtx, waitCancel := context.WithTimeout(ctx, blockNoticeTimeout)
	defer waitCancel()
	if err := c.(*conn).awaitUnblocked(waitCtx); err != nil {
		t.Fatalf("awaitUnblocked: %v", err)
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("Ping after alarm cleared: %v", err)
	}
}

func TestPublishDeadlineBoundsBlockedPublish(t *testing.T) {
	container := requireAlarmContainer(t)
	const dest = "rabbitmq-driver-blocked-deadline"
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	openBlockedDestination(t, dest)
	c := openIntegrationConn(t, ctx, nil)
	cases := []struct {
		name string
		msgs []driver.OutboundMessage
	}{
		{"batch larger than socket buffers", blockedBatch(dest)},
		{"single small message", []driver.OutboundMessage{blockedMessage(dest, "blocked-small")}},
	}
	producers := make([]driver.Producer, len(cases))
	for i := range cases {
		producers[i] = openBlockedProducer(t, c, ctx)
	}
	restore := raiseMemoryAlarm(t, container)
	guard := time.AfterFunc(alarmGuardDelay, restore)
	defer guard.Stop()
	raiseBlockedConnection(t, ctx, c, dest)
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			elapsed, err := publishUnderDeadline(ctx, producers[i], publishDeadline, tc.msgs...)
			if kind, ok := driver.Classify(err); elapsed > publishBound || err == nil || !ok || kind != driver.KindTransient || !strings.Contains(err.Error(), "blocked") {
				t.Fatalf("Publish(%s) elapsed=%s err=%v", tc.name, elapsed, err)
			}
		})
	}
}

// The first publish and the batch start on connections the broker has not told about the alarm, so
// no gate stops them and only the caller's deadline can end them. The first publish makes the
// broker report the block on its connection, and the two cases after it must name that block. The
// batch needs a connection of its own: on the first one the gate would stop it before its first
// write.
func TestPublishDeadlineBoundsPublishIntoUnreportedBlock(t *testing.T) {
	container := requireAlarmContainer(t)
	const firstDest, batchDest = "rabbitmq-driver-blocked-unreported", "rabbitmq-driver-blocked-midwindow"
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	openBlockedDestination(t, firstDest)
	openBlockedDestination(t, batchDest)
	firstConn := openIntegrationConn(t, ctx, nil)
	firstProducer := openBlockedProducer(t, firstConn, ctx)
	spareProducer := openBlockedProducer(t, firstConn, ctx)
	batchConn := openIntegrationConn(t, ctx, nil)
	batchProducer := openBlockedProducer(t, batchConn, ctx)

	restore := raiseMemoryAlarm(t, container)
	guard := time.AfterFunc(alarmGuardDelay, restore)
	defer guard.Stop()

	t.Run("first publish ends on deadline", func(t *testing.T) {
		elapsed, err := publishUnderDeadline(ctx, firstProducer, unreportedDeadline, blockedMessage(firstDest, "unreported-first"))
		// Do not require the block to be named: the broker had not reported it when this publish began.
		if kind, ok := driver.Classify(err); elapsed > unreportedBound || err == nil || !ok || kind != driver.KindTransient || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("first Publish elapsed=%s err=%v", elapsed, err)
		}
	})
	t.Run("producer after alarm reports block", func(t *testing.T) {
		pCtx, pCancel := context.WithTimeout(ctx, unreportedDeadline)
		defer pCancel()
		start := time.Now()
		_, err := firstConn.Producer(pCtx, driver.ProducerConfig{})
		if elapsed := time.Since(start); elapsed > unreportedBound {
			t.Fatalf("Producer elapsed=%s err=%v", elapsed, err)
		}
		assertBlockedByDeadline(t, "Producer", err)
	})
	t.Run("spare producer reports block", func(t *testing.T) {
		elapsed, err := publishUnderDeadline(ctx, spareProducer, unreportedDeadline, blockedMessage(firstDest, "unreported-spare"))
		if elapsed > unreportedBound {
			t.Fatalf("spare Publish elapsed=%s err=%v", elapsed, err)
		}
		assertBlockedByDeadline(t, "Publish", err)
	})
	t.Run("batch ends on deadline", func(t *testing.T) {
		elapsed, err := publishUnderDeadline(ctx, batchProducer, publishDeadline, blockedBatch(batchDest)...)
		if elapsed > publishBound {
			t.Fatalf("batch Publish elapsed=%s err=%v", elapsed, err)
		}
		assertBlockedByDeadline(t, "Publish of batch", err)
	})
}

func TestSettlementEndsAtDeadlineWhileTheSocketIsStuck(t *testing.T) {
	container := requireAlarmContainer(t)
	const dest = "rabbitmq-driver-blocked-settle"
	const deliveries = 4
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	openBlockedDestination(t, dest)
	c := openIntegrationConn(t, ctx, nil)
	producer := openBlockedProducer(t, c, ctx)
	for i := range deliveries {
		if err := producer.Publish(ctx, blockedMessage(dest, fmt.Sprintf("settle-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	cs, err := c.Consumer(ctx, driver.ConsumerConfig{Destinations: []string{dest}, Prefetch: deliveries})
	if err != nil {
		t.Fatal(err)
	}
	// Registered before the alarm is raised, so it runs after the alarm is lifted: the blocked broker
	// never answers the channel close.
	t.Cleanup(func() {
		releaseCtx, cancelRelease := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancelRelease()
		_ = cs.Release(releaseCtx)
	})
	var messages []driver.InboundMessage
	for range deliveries {
		messages = append(messages, mustReceiveMsg(t, ctx, cs))
	}

	restore := raiseMemoryAlarm(t, container)
	guard := time.AfterFunc(alarmGuardDelay, restore)
	defer guard.Stop()
	// Fill the socket: the broker stops reading a connection that publishes under an alarm.
	raw, err := c.(*conn).amqp.Channel()
	if err != nil {
		t.Fatal(err)
	}
	filled := make(chan struct{})
	go func() {
		defer close(filled)
		body := make([]byte, blockedMessageSize)
		for range 4 * blockedBatchMessages {
			if err := raw.PublishWithContext(ctx, "", "rabbitmq-driver-blocked-nowhere", false, false, amqp.Publishing{Body: body}); err != nil {
				return
			}
		}
	}()
	select {
	case <-filled:
		t.Fatal("the broker kept reading under the alarm")
	case <-time.After(3 * time.Second):
	}

	// Only an ack that reaches its deadline proves that the socket is stuck: the path to the broker can
	// take some more bytes after a quiet period, and an ack written then succeeds.
	unacked := deliveries
	for stuck := false; !stuck; {
		if unacked == 0 {
			t.Fatal("every ack was written under the alarm")
		}
		settleCtx, cancelSettle := context.WithTimeout(ctx, unreportedDeadline)
		start := time.Now()
		err := messages[deliveries-unacked].Settle.Ack(settleCtx)
		elapsed := time.Since(start)
		cancelSettle()
		stuck = errors.Is(err, context.DeadlineExceeded)
		if elapsed > unreportedBound || (err != nil && !stuck) {
			t.Fatalf("Ack elapsed=%s err=%v, want it to end at its deadline", elapsed, err)
		}
		if !stuck {
			t.Logf("Ack elapsed=%s was still written", elapsed)
		}
		unacked--
	}
	restore()
	<-filled
	waitRabbit(t, func() bool {
		rc := cs.(*consumer)
		rc.mu.Lock()
		defer rc.mu.Unlock()
		return len(rc.settlers) == unacked
	})
}
