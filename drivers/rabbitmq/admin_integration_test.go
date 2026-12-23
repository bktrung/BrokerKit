//go:build integration

package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

// deleteQueue lives in the tests because the driver deletes queues only through Prune, over AMQP
// and behind its guards.
func (m *managementClient) deleteQueue(ctx context.Context, name string) (bool, error) {
	resp, err := m.do(ctx, http.MethodDelete, m.queuePath(name))
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return false, nil
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return false, fmt.Errorf("management API DELETE queue %q: %s: %s", name, resp.Status, strings.TrimSpace(string(body)))
	}
	return true, nil
}

func setupPruneTest(t *testing.T, kind queueKind, specs ...driver.DestinationSpec) (context.Context, *conn, *admin) {
	t.Helper()
	var names []string
	for _, spec := range specs {
		names = append(names, spec.Name)
		if spec.Delay > 0 {
			names = append(names, parkQueueName(spec.Name))
		}
	}
	return setupPruneTopology(t, kind, driver.TopologySpec{Destinations: specs}, names, nil)
}

func setupPruneExchangeTest(t *testing.T, spec driver.TopologySpec) (context.Context, *conn, *admin) {
	t.Helper()
	var queues, exchanges []string
	for _, d := range spec.Destinations {
		queues = append(queues, d.Name)
	}
	for _, ex := range spec.Exchanges {
		exchanges = append(exchanges, ex.Name)
	}
	return setupPruneTopology(t, queueKindQuorum, spec, queues, exchanges)
}

func setupPruneTopology(t *testing.T, kind queueKind, spec driver.TopologySpec, queues, exchanges []string) (context.Context, *conn, *admin) {
	t.Helper()
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	mgmt := mustManagement(t)
	cleanup := func() {
		for _, q := range queues {
			_, _ = mgmt.deleteQueue(context.Background(), q)
		}
		for _, ex := range exchanges {
			_, _ = mgmt.deleteExchange(context.Background(), ex)
		}
	}
	cleanup()
	raw := openIntegrationConn(t, ctx, map[string]string{"rabbitmq.queueType": string(kind)})
	t.Cleanup(func() { cleanup(); cancel() })
	mustEnsureTopology(t, ctx, raw, spec)
	return ctx, raw.(*conn), raw.Admin().(*admin)
}

func openPrunePublisher(t *testing.T) (*amqp.Channel, <-chan amqp.Confirmation) {
	t.Helper()
	raw, err := amqp.Dial(defaultEndpoint)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	ch, err := raw.Channel()
	if err != nil {
		_ = raw.Close()
		t.Fatalf("Channel: %v", err)
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		_ = raw.Close()
		t.Fatalf("Confirm: %v", err)
	}
	t.Cleanup(func() { _ = raw.CloseDeadline(time.Now().Add(3 * time.Second)) })
	return ch, ch.NotifyPublish(make(chan amqp.Confirmation, 1))
}

func openConnPublisher(t *testing.T, c *conn) (*amqp.Channel, <-chan amqp.Confirmation) {
	t.Helper()
	ch, err := c.amqp.Channel()
	if err != nil {
		t.Fatalf("Channel: %v", err)
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		t.Fatalf("Confirm: %v", err)
	}
	t.Cleanup(func() { _ = ch.Close() })
	return ch, ch.NotifyPublish(make(chan amqp.Confirmation, 1))
}

func publishPruneMessage(ctx context.Context, ch *amqp.Channel, conf <-chan amqp.Confirmation, dest string) error {
	if err := ch.PublishWithContext(ctx, "", dest, true, false, amqp.Publishing{Body: []byte("raced")}); err != nil {
		return err
	}
	select {
	case c, ok := <-conf:
		if !ok || !c.Ack {
			return fmt.Errorf("publish confirmation ok=%t ack=%t", ok, c.Ack)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func attachPruneConsumer(t *testing.T, ctx context.Context, dest string) (*amqp.Channel, string) {
	t.Helper()
	raw, err := amqp.Dial(defaultEndpoint)
	if err != nil {
		t.Fatalf("Dial consumer: %v", err)
	}
	ch, err := raw.Channel()
	if err != nil {
		_ = raw.Close()
		t.Fatalf("consumer Channel: %v", err)
	}
	tag := "rabbitmq-driver-prune-consumer-" + strings.ReplaceAll(t.Name(), "/", "-")
	if _, err := ch.Consume(dest, tag, false, false, false, false, nil); err != nil {
		_ = ch.Close()
		_ = raw.Close()
		t.Fatalf("Consume(%q): %v", dest, err)
	}
	probe, err := raw.Channel()
	if err != nil {
		_ = ch.Cancel(tag, false)
		_ = ch.Close()
		_ = raw.Close()
		t.Fatalf("probe Channel: %v", err)
	}
	t.Cleanup(func() {
		_ = ch.Cancel(tag, false)
		_ = ch.Close()
		_ = probe.Close()
		_ = raw.Close()
	})
	for {
		q, err := probe.QueueDeclarePassive(dest, true, false, false, false, nil)
		if err != nil {
			t.Fatalf("QueueDeclarePassive(%q): %v", dest, err)
		}
		if q.Consumers > 0 {
			return ch, tag
		}
		select {
		case <-ctx.Done():
			t.Fatalf("consumer for %q not registered: %v", dest, ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func findQueue(queues []managementQueue, name string) (managementQueue, bool) {
	for _, q := range queues {
		if q.Name == name {
			return q, true
		}
	}
	return managementQueue{}, false
}

func waitForPruneManagementConsumer(t *testing.T, ctx context.Context, facade *admin, dest string) {
	t.Helper()
	for {
		queues, err := facade.conn.management.listQueues(ctx)
		if err != nil {
			t.Fatalf("listQueues: %v", err)
		}
		if q, ok := findQueue(queues, dest); ok && q.Consumers > 0 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("management snapshot for %q did not report consumer: %v", dest, ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func assertPruneQueuePresent(t *testing.T, ctx context.Context, facade *admin, name string, want bool) {
	t.Helper()
	queues, err := facade.conn.management.listQueues(ctx)
	if err != nil {
		t.Fatalf("listQueues: %v", err)
	}
	if _, ok := findQueue(queues, name); ok != want {
		t.Fatalf("queue %q present=%t, want %t", name, ok, want)
	}
}

func assertPruneExchangePresent(t *testing.T, ctx context.Context, facade *admin, name string, want bool) {
	t.Helper()
	exchanges, err := facade.conn.management.listExchanges(ctx)
	if err != nil {
		t.Fatalf("listExchanges: %v", err)
	}
	if ok := slices.ContainsFunc(exchanges, func(e managementExchange) bool { return e.Name == name }); ok != want {
		t.Fatalf("exchange %q present=%t, want %t", name, ok, want)
	}
}

func managementRequest(t *testing.T, client *managementClient, method, path, body string) {
	t.Helper()
	var payload io.Reader
	if body != "" {
		payload = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, client.baseURL+path, payload)
	if err != nil {
		t.Errorf("management %s %s: %v", method, path, err)
		return
	}
	if body != "" {
		req.Header.Set("content-type", "application/json")
	}
	req.SetBasicAuth(client.username, client.password)
	resp, err := client.client.Do(req)
	if err != nil {
		t.Errorf("management %s %s: %v", method, path, err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest && resp.StatusCode != http.StatusNotFound {
		detail, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		t.Errorf("management %s %s: %s: %s", method, path, resp.Status, strings.TrimSpace(string(detail)))
	}
}

func TestPruneDeletesUnboundExchange(t *testing.T) {
	const ex = "rabbitmq-driver-prune-unbound-exchange"
	ctx, _, facade := setupPruneExchangeTest(t, driver.TopologySpec{
		Exchanges: []driver.ExchangeSpec{{Name: ex, Kind: "fanout", Durable: true}},
	})
	assertPruneExchangePresent(t, ctx, facade, ex, true)
	res, err := facade.Prune(ctx, []string{ex})
	if err != nil || len(res) != 1 || res[0].Name != ex || !res[0].Deleted || res[0].Reason != "" {
		t.Fatalf("Prune = (%+v, %v)", res, err)
	}
	assertPruneExchangePresent(t, ctx, facade, ex, false)
}

func TestPruneRefusesBoundExchange(t *testing.T) {
	const ex, dest, otherEx, otherDest = "rabbitmq-driver-prune-bound-exchange", "rabbitmq-driver-prune-bound-exchange-queue", "rabbitmq-driver-prune-unrelated-exchange", "rabbitmq-driver-prune-unrelated-exchange-queue"
	ctx, _, facade := setupPruneExchangeTest(t, driver.TopologySpec{
		Exchanges:    []driver.ExchangeSpec{{Name: ex, Kind: "fanout", Durable: true}, {Name: otherEx, Kind: "fanout", Durable: true}},
		Destinations: []driver.DestinationSpec{{Name: dest, Durable: true}, {Name: otherDest, Durable: true}},
		Bindings:     []driver.BindingSpec{{Source: ex, Destination: dest}, {Source: otherEx, Destination: otherDest}},
	})
	res, err := facade.Prune(ctx, []string{ex})
	want := fmt.Sprintf("exchange %q has binding to destination %q", ex, dest)
	if err != nil || len(res) != 1 || res[0].Deleted || res[0].Reason != want {
		t.Fatalf("Prune = (%+v, %v), want reason %q", res, err, want)
	}
	assertPruneExchangePresent(t, ctx, facade, ex, true)
}

func TestPruneRefusesIncomingE2EBoundExchangeAndAllowsIntraBatchQueueThenExchange(t *testing.T) {
	t.Run("incoming e2e binding refused", func(t *testing.T) {
		const srcEx, dstEx = "rabbitmq-driver-prune-e2e-src", "rabbitmq-driver-prune-e2e-dst"
		ctx, c, facade := setupPruneExchangeTest(t, driver.TopologySpec{
			Exchanges: []driver.ExchangeSpec{
				{Name: srcEx, Kind: "fanout", Durable: true},
				{Name: dstEx, Kind: "fanout", Durable: true},
			},
		})
		ch, err := c.openChannel(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer ch.Close()
		if err := ch.ExchangeBind(dstEx, "", srcEx, false, nil); err != nil {
			t.Fatalf("ExchangeBind: %v", err)
		}
		res, err := facade.Prune(ctx, []string{dstEx})
		want := fmt.Sprintf("exchange %q has incoming binding from exchange %q", dstEx, srcEx)
		if err != nil || len(res) != 1 || res[0].Deleted || res[0].Reason != want {
			t.Fatalf("Prune = (%+v, %v), want reason %q", res, err, want)
		}
		assertPruneExchangePresent(t, ctx, facade, dstEx, true)
	})

	t.Run("intra-batch queue then exchange", func(t *testing.T) {
		const ex, dest = "rabbitmq-driver-prune-batch-ex", "rabbitmq-driver-prune-batch-q"
		ctx, _, facade := setupPruneExchangeTest(t, driver.TopologySpec{
			Exchanges:    []driver.ExchangeSpec{{Name: ex, Kind: "fanout", Durable: true}},
			Destinations: []driver.DestinationSpec{{Name: dest, Durable: true}},
			Bindings:     []driver.BindingSpec{{Source: ex, Destination: dest}},
		})
		res, err := facade.Prune(ctx, []string{dest, ex})
		if err != nil || len(res) != 2 || !res[0].Deleted || !res[1].Deleted {
			t.Fatalf("Prune([queue, ex]) = (%+v, %v), want both deleted", res, err)
		}
		assertPruneQueuePresent(t, ctx, facade, dest, false)
		assertPruneExchangePresent(t, ctx, facade, ex, false)
	})
}

func TestPruneReportsUnknownBuiltInNameAsMissing(t *testing.T) {
	const name = "amq.not-created-by-rabbitmq-driver"
	ctx, _, facade := setupPruneExchangeTest(t, driver.TopologySpec{})
	res, err := facade.Prune(ctx, []string{name})
	if err != nil || len(res) != 1 || res[0].Deleted || res[0].Reason != "destination does not exist" {
		t.Fatalf("Prune = (%+v, %v)", res, err)
	}
}

func TestPruneDoesNotDeleteQueueThatGainedAMessage(t *testing.T) {
	for _, kind := range []queueKind{queueKindClassic, queueKindQuorum} {
		t.Run(string(kind), func(t *testing.T) {
			dest := "rabbitmq-driver-prune-precondition-message-" + string(kind)
			ctx, _, facade := setupPruneTest(t, kind, driver.DestinationSpec{Name: dest, Durable: true})
			pub, conf := openPrunePublisher(t)
			published := false
			facade.pruneBeforeDeleteHook = func(name string) {
				if name == dest && !published {
					if err := publishPruneMessage(ctx, pub, conf, dest); err != nil {
						t.Errorf("publishPruneMessage: %v", err)
					}
					published = true
				}
			}
			res, err := facade.Prune(ctx, []string{dest})
			if err != nil || !published || len(res) != 1 || res[0].Deleted || res[0].Reason == "" {
				t.Fatalf("Prune = (%+v, %v) published=%t", res, err, published)
			}
			assertPruneQueuePresent(t, ctx, facade, dest, true)
		})
	}
}

func TestPruneDoesNotDeleteQueueThatGainedAConsumer(t *testing.T) {
	for _, kind := range []queueKind{queueKindClassic, queueKindQuorum} {
		t.Run(string(kind), func(t *testing.T) {
			dest := "rabbitmq-driver-prune-precondition-consumer-" + string(kind)
			ctx, _, facade := setupPruneTest(t, kind, driver.DestinationSpec{Name: dest, Durable: true})
			attached := false
			facade.pruneBeforeDeleteHook = func(name string) {
				if name == dest && !attached {
					_, _ = attachPruneConsumer(t, ctx, dest)
					attached = true
				}
			}
			res, err := facade.Prune(ctx, []string{dest})
			want := map[queueKind]string{
				queueKindClassic: "destination is no longer prunable",
				queueKindQuorum:  fmt.Sprintf("destination %q has consumers attached", dest),
			}[kind]
			if err != nil || !attached || len(res) != 1 || res[0].Deleted || res[0].Reason != want {
				t.Fatalf("Prune = (%+v, %v) attached=%t want=%q", res, err, attached, want)
			}
			assertPruneQueuePresent(t, ctx, facade, dest, true)
		})
	}
}

func TestPruneDeletesQueueWhoseConsumerJustDetached(t *testing.T) {
	for _, kind := range []queueKind{queueKindClassic, queueKindQuorum} {
		t.Run(string(kind), func(t *testing.T) {
			dest := "rabbitmq-driver-prune-detached-consumer-" + string(kind)
			ctx, _, facade := setupPruneTest(t, kind, driver.DestinationSpec{Name: dest, Durable: true})
			ch, tag := attachPruneConsumer(t, ctx, dest)
			waitForPruneManagementConsumer(t, ctx, facade, dest)
			// Cancel, do not close the channel. A quorum queue keeps counting the consumer of a
			// closed channel until the queue process handles it, so Prune could still refuse.
			// Cancel is acknowledged only once the count no longer includes the consumer.
			if err := ch.Cancel(tag, false); err != nil {
				t.Fatalf("Cancel: %v", err)
			}
			queues, err := facade.conn.management.listQueues(ctx)
			if err != nil {
				t.Fatalf("listQueues: %v", err)
			}
			if q, ok := findQueue(queues, dest); !ok || q.Consumers == 0 {
				t.Fatalf("management snapshot after detach = %+v, want Consumers > 0", q)
			}
			res, err := facade.Prune(ctx, []string{dest})
			if err != nil || len(res) != 1 || !res[0].Deleted || res[0].Reason != "" {
				t.Fatalf("Prune = (%+v, %v)", res, err)
			}
			assertPruneQueuePresent(t, ctx, facade, dest, false)
		})
	}
}

func TestPruneRefusesDestinationWithALiveConsumer(t *testing.T) {
	for _, kind := range []queueKind{queueKindClassic, queueKindQuorum} {
		t.Run(string(kind), func(t *testing.T) {
			dest := "rabbitmq-driver-prune-live-consumer-" + string(kind)
			ctx, _, facade := setupPruneTest(t, kind, driver.DestinationSpec{Name: dest, Durable: true})
			_, _ = attachPruneConsumer(t, ctx, dest)
			waitForPruneManagementConsumer(t, ctx, facade, dest)
			res, err := facade.Prune(ctx, []string{dest})
			want := fmt.Sprintf("destination %q has consumers attached", dest)
			if err != nil || len(res) != 1 || res[0].Deleted || res[0].Reason != want {
				t.Fatalf("Prune = (%+v, %v), want %q", res, err, want)
			}
		})
	}
}

func TestPrunePreconditionFailureDoesNotAbortRemainingNames(t *testing.T) {
	for _, kind := range []queueKind{queueKindClassic, queueKindQuorum} {
		t.Run(string(kind), func(t *testing.T) {
			first := "rabbitmq-driver-prune-precondition-first-" + string(kind)
			second := "rabbitmq-driver-prune-precondition-second-" + string(kind)
			ctx, _, facade := setupPruneTest(t, kind,
				driver.DestinationSpec{Name: first, Durable: true},
				driver.DestinationSpec{Name: second, Durable: true},
			)
			pub, conf := openPrunePublisher(t)
			published := false
			facade.pruneBeforeDeleteHook = func(name string) {
				if name == first && !published {
					if err := publishPruneMessage(ctx, pub, conf, first); err != nil {
						t.Errorf("publishPruneMessage: %v", err)
					}
					published = true
				}
			}
			res, err := facade.Prune(ctx, []string{first, second})
			if err != nil || !published || len(res) != 2 || res[0].Deleted || !res[1].Deleted {
				t.Fatalf("Prune = (%+v, %v) published=%t", res, err, published)
			}
			assertPruneQueuePresent(t, ctx, facade, first, true)
			assertPruneQueuePresent(t, ctx, facade, second, false)
		})
	}
}

func TestPruneDoesNotDeleteParkingQueueThatGainedAMessage(t *testing.T) {
	for _, kind := range []queueKind{queueKindClassic, queueKindQuorum} {
		t.Run(string(kind), func(t *testing.T) {
			dest := "rabbitmq-driver-prune-parking-message-" + string(kind)
			park := parkQueueName(dest)
			ctx, _, facade := setupPruneTest(t, kind, driver.DestinationSpec{Name: dest, Durable: true, Delay: time.Hour})
			pub, conf := openPrunePublisher(t)
			published := false
			facade.pruneBeforeDeleteHook = func(name string) {
				if name == park && !published {
					if err := publishPruneMessage(ctx, pub, conf, park); err != nil {
						t.Errorf("publishPruneMessage: %v", err)
					}
					published = true
				}
			}
			res, err := facade.Prune(ctx, []string{dest})
			want := map[queueKind]string{
				queueKindClassic: "parking destination is no longer prunable",
				queueKindQuorum:  fmt.Sprintf("auxiliary %q holds 1 ready message(s)", park),
			}[kind]
			if err != nil || !published || len(res) != 1 || res[0].Deleted || res[0].Reason != want {
				t.Fatalf("Prune = (%+v, %v) published=%t want=%q", res, err, published, want)
			}
			assertPruneQueuePresent(t, ctx, facade, dest, true)
			assertPruneQueuePresent(t, ctx, facade, park, true)
		})
	}
}

func TestPruneQuorumKeepsTheConnectionAlive(t *testing.T) {
	const dest = "rabbitmq-driver-prune-quorum-connection"
	ctx, c, facade := setupPruneTest(t, queueKindQuorum, driver.DestinationSpec{Name: dest, Durable: true})
	pub, conf := openPrunePublisher(t)
	published := false
	facade.pruneBeforeDeleteHook = func(name string) {
		if name == dest && !published {
			if err := publishPruneMessage(ctx, pub, conf, dest); err != nil {
				t.Errorf("publishPruneMessage: %v", err)
			}
			published = true
		}
	}
	res, err := facade.Prune(ctx, []string{dest})
	if err != nil || !published || len(res) != 1 || res[0].Deleted || !strings.Contains(res[0].Reason, "holds 1 ready message(s)") {
		t.Fatalf("Prune = (%+v, %v)", res, err)
	}
	if state, err := facade.DescribeTopology(ctx, []string{dest}); err != nil || state.Depth[dest] != 1 {
		t.Fatalf("DescribeTopology = (%+v, %v)", state, err)
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("Ping after Prune: %v", err)
	}
}

func TestPruneSurvivesAPreconditionFailure(t *testing.T) {
	const dest = "rabbitmq-driver-prune-precondition-nondurable"
	ctx, c, facade := setupPruneTest(t, queueKindClassic, driver.DestinationSpec{Name: dest})
	pub, conf := openConnPublisher(t, c)
	published := false
	facade.pruneBeforeDeleteHook = func(name string) {
		if name == dest && !published {
			if err := publishPruneMessage(ctx, pub, conf, dest); err != nil {
				t.Errorf("publishPruneMessage: %v", err)
			}
			published = true
		}
	}
	if res, err := facade.Prune(ctx, []string{dest}); err != nil || len(res) != 1 || res[0].Deleted || !strings.Contains(res[0].Reason, "no longer prunable") {
		t.Fatalf("first Prune = (%+v, %v)", res, err)
	}
	if res, err := facade.Prune(ctx, []string{dest}); err != nil || len(res) != 1 || res[0].Deleted || !strings.Contains(res[0].Reason, "holds 1 ready message(s)") {
		t.Fatalf("second Prune = (%+v, %v)", res, err)
	}
}

func TestConcurrentAdminOperationsDoNotCrossReplies(t *testing.T) {
	const (
		first, second          = "rabbitmq-driver-admin-concurrent-first", "rabbitmq-driver-admin-concurrent-second"
		firstN, secondN        = int64(2), int64(5)
		operationsPerIteration = 8
		iterations             = 200
	)
	ctx, c, facade := setupPruneTest(t, queueKindClassic,
		driver.DestinationSpec{Name: first, Delay: time.Hour},
		driver.DestinationSpec{Name: second, Delay: time.Hour},
	)
	pub, conf := openConnPublisher(t, c)
	for range firstN {
		if err := publishPruneMessage(ctx, pub, conf, first); err != nil {
			t.Fatal(err)
		}
	}
	for range secondN {
		if err := publishPruneMessage(ctx, pub, conf, second); err != nil {
			t.Fatal(err)
		}
	}
	names, rev := []string{first, second}, []string{second, first}
	// The many round trips can outlast the setup budget on a busy machine. This test checks that
	// replies are not crossed, not how fast they arrive.
	loopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	type result struct {
		state driver.TopologyState
		err   error
	}
	for iter := range iterations {
		start := make(chan struct{})
		ready := make(chan struct{}, operationsPerIteration)
		results := make(chan result, operationsPerIteration)
		var wg sync.WaitGroup
		wg.Add(operationsPerIteration)
		for op := range operationsPerIteration {
			targets := names
			if op%2 == 1 {
				targets = rev
			}
			go func(targets []string) {
				defer wg.Done()
				ready <- struct{}{}
				<-start
				st, err := facade.DescribeTopology(loopCtx, targets)
				results <- result{st, err}
			}(targets)
		}
		for range operationsPerIteration {
			<-ready
		}
		close(start)
		wg.Wait()
		close(results)
		for r := range results {
			if r.err != nil || r.state.Depth[first] != firstN || r.state.Depth[second] != secondN {
				t.Fatalf("iter %d: state=%+v err=%v", iter, r.state, r.err)
			}
		}
	}
}

func TestNonDurableDestinationOutlivesTheCallThatDeclaredIt(t *testing.T) {
	const dest = "rabbitmq-driver-admin-nondurable-lifetime"
	ctx, c, facade := setupPruneTest(t, queueKindClassic, driver.DestinationSpec{Name: dest})
	pub, conf := openConnPublisher(t, c)
	if q, err := pub.QueueDeclarePassive(dest, true, false, false, false, nil); err != nil || q.Messages != 0 {
		t.Fatalf("QueueDeclarePassive = (%+v, %v)", q, err)
	}
	if err := publishPruneMessage(ctx, pub, conf, dest); err != nil {
		t.Fatal(err)
	}
	if st, err := facade.DescribeTopology(ctx, []string{dest}); err != nil || st.Depth[dest] != 1 {
		t.Fatalf("DescribeTopology = (%+v, %v)", st, err)
	}
}

func TestParkingQueuePruneDescribeAndPurge(t *testing.T) {
	for _, tc := range []struct {
		name, dest string
		delay      time.Duration
		wantReason string
	}{
		{"non-empty parking", "rabbitmq-driver-admin-prune-parking", time.Hour, ".park"},
		{"fixed parking queue", "rabbitmq-driver-prune-fixed-queue", 5 * time.Second, fmt.Sprintf("auxiliary %q holds 1 ready message(s)", parkQueueName("rabbitmq-driver-prune-fixed-queue"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			park := parkQueueName(tc.dest)
			ctx, c, facade := setupPruneTest(t, queueKindQuorum, driver.DestinationSpec{Name: tc.dest, Durable: true, Delay: tc.delay})
			p, err := c.Producer(ctx, driver.ProducerConfig{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = p.Close(context.Background()) }()
			if err := p.Publish(ctx, driver.OutboundMessage{Destination: tc.dest, Body: []byte("parked")}); err != nil {
				t.Fatal(err)
			}
			if ready, err := facade.inspectQueue(ctx, park); err != nil || ready != 1 {
				t.Fatalf("inspectQueue(%q) = (%d, %v), want 1", park, ready, err)
			}
			res, err := facade.Prune(ctx, []string{tc.dest})
			if err != nil || len(res) != 1 || res[0].Deleted || !strings.Contains(res[0].Reason, tc.wantReason) {
				t.Fatalf("Prune = (%+v, %v), want %q", res, err, tc.wantReason)
			}
			if st, err := facade.DescribeTopology(ctx, []string{tc.dest}); err != nil || st.Depth[tc.dest] != 1 {
				t.Fatalf("DescribeTopology = (%+v, %v), want 1", st, err)
			}
			if purged, err := facade.Purge(ctx, tc.dest); err != nil || purged != 1 {
				t.Fatalf("Purge = (%d, %v), want 1", purged, err)
			}
			if after, err := facade.inspectQueue(ctx, park); err != nil || after != 0 {
				t.Fatalf("inspectQueue(%q) after Purge = (%d, %v), want 0", park, after, err)
			}
			assertPruneQueuePresent(t, ctx, facade, tc.dest, true)
			assertPruneQueuePresent(t, ctx, facade, park, true)
		})
	}
}

func TestPruneGuardAndTransportErrors(t *testing.T) {
	t.Run("missing queue reported as disappeared", func(t *testing.T) {
		const dest = "rabbitmq-driver-prune-guard-missing"
		ctx, _, facade := setupPruneTest(t, queueKindQuorum, driver.DestinationSpec{Name: dest, Durable: true})
		if del, err := facade.conn.management.deleteQueue(ctx, dest); err != nil || !del {
			t.Fatalf("deleteQueue = (%t, %v)", del, err)
		}
		if reason, err := facade.pruneGuard(ctx, &adminChannel{admin: facade}, dest, false); err != nil || reason != "destination disappeared before deletion" {
			t.Fatalf("pruneGuard = (%q, %v)", reason, err)
		}
	})
	t.Run("inspection transport error", func(t *testing.T) {
		const dest = "rabbitmq-driver-prune-guard-transport"
		ctx, c, facade := setupPruneTest(t, queueKindQuorum, driver.DestinationSpec{Name: dest, Durable: true})
		next := facade.conn.management.client.Transport
		if next == nil {
			next = http.DefaultTransport
		}
		var once sync.Once
		facade.conn.management.client.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
			resp, err := next.RoundTrip(req)
			if err == nil {
				once.Do(func() { _ = c.amqp.Close() })
			}
			return resp, err
		})
		_, err := facade.Prune(ctx, []string{dest})
		var portErr *driver.Error
		if kind, ok := driver.Classify(err); !ok || kind != driver.KindTransient || !errors.As(err, &portErr) || portErr.Op != "prune" {
			t.Fatalf("Prune = %v, want transient prune error", err)
		}
	})
}

// A passive declare needs no configure permission, so the prune guard passes and only the delete
// reports the 403. It must stay a permission error, not a transient one the core would retry.
func TestPruneRefusesQueueDeleteWithoutConfigurePermission(t *testing.T) {
	requireBroker(t)
	const user, password, dest = "t089-prune-403-user", "t089-prune-403-password", "t089-prune-403-queue" //nolint:gosec // fixture credentials
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	guest := mustManagement(t)
	restricted, err := url.Parse(defaultEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	restricted.User = url.UserPassword(user, password)
	vhost := url.PathEscape(guest.vhost)
	managementRequest(t, guest, http.MethodPut, "/api/users/"+user, fmt.Sprintf(`{"password":%q,"tags":"monitoring"}`, password))
	managementRequest(t, guest, http.MethodPut, "/api/permissions/"+vhost+"/"+user, `{"configure":"^t089-prune-403-allowed","write":".*","read":".*"}`)
	t.Cleanup(func() {
		managementRequest(t, guest, http.MethodDelete, "/api/permissions/"+vhost+"/"+user, "")
		managementRequest(t, guest, http.MethodDelete, "/api/users/"+user, "")
		managementRequest(t, guest, http.MethodDelete, "/api/queues/"+vhost+"/"+dest, "")
	})
	owner := openIntegrationConn(t, ctx, nil)
	mustEnsureTopology(t, ctx, owner, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest, Durable: true}}})
	maintConn, err := (Driver{}).Open(ctx, driver.Config{Endpoints: []string{restricted.String()}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = maintConn.Close(context.Background()) })
	_, err = maintConn.Admin().(driver.Maintenance).Prune(ctx, []string{dest})
	var portErr *driver.Error
	var amqpErr *amqp.Error
	if kind, ok := driver.Classify(err); !ok || kind != driver.KindPermission || !errors.As(err, &portErr) || portErr.Op != "prune" || !errors.As(err, &amqpErr) || amqpErr.Code != 403 {
		t.Fatalf("Prune = %v, want 403 permission prune error", err)
	}
}

// A failed attempt must not end the connect while another endpoint, or the same one after its
// refusal clears, can still serve it.
func TestOpenStillConnectsWhenEarlierAttemptsFail(t *testing.T) {
	requireBroker(t)
	for _, tc := range []struct {
		name      string
		endpoints func(*testing.T) []string
	}{
		{"transient failure first", func(t *testing.T) []string { return []string{unreachableLoopbackEndpoint(t), defaultEndpoint} }},
		{"refused credentials first", func(t *testing.T) []string {
			r, _ := credentialRefusingEndpoint(t)
			return []string{r, defaultEndpoint}
		}},
		{"refusal that clears", func(t *testing.T) []string { return []string{clearingEndpoint(t, 2)} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			c, err := (Driver{}).Open(ctx, driver.Config{
				Endpoints: tc.endpoints(t), ConnectTimeout: 10 * time.Second,
				DriverOptions: map[string]string{managementPortOption: strconv.Itoa(rabbitManagementPort(t))},
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if err := c.Close(context.Background()); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	}
}

// clearingEndpoint refuses the first connections the way rejected credentials look to the client,
// then relays every later one to the fixture broker. It listens on plaintext loopback, so an amqps
// fixture endpoint is not supported.
func clearingEndpoint(t *testing.T, refusals int) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	broker := brokerAddress(defaultEndpoint)
	go func() {
		refused := 0
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			if refused < refusals {
				refused++
				go refuseAfterStartOk(in)
				continue
			}
			go proxyToBroker(in, broker)
		}
	}()
	fixture, err := url.Parse(defaultEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	fixture.Scheme = "amqp"
	fixture.Host = ln.Addr().String()
	return fixture.String()
}

func proxyToBroker(in net.Conn, broker string) {
	defer in.Close()
	out, err := net.Dial("tcp", broker)
	if err != nil {
		return
	}
	defer out.Close()
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(out, in); done <- struct{}{} }()
	go func() { _, _ = io.Copy(in, out); done <- struct{}{} }()
	<-done
}
