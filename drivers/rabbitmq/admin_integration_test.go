//go:build integration

package rabbitmq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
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
	"github.com/bktrung/brokerkit/internal/clock"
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
	if resp.StatusCode >= http.StatusMultipleChoices {
		return false, newManagementHTTPError(resp, http.MethodDelete, fmt.Sprintf("queue %q", name))
	}
	return true, nil
}

// setupPruneTest declares spec on a connection of its own and deletes everything it names afterwards.
func setupPruneTest(t *testing.T, kind queueKind, spec driver.TopologySpec) (context.Context, *conn, *admin) {
	t.Helper()
	requireBroker(t)
	ctx := within(t, 15*time.Second)
	mgmt := mustManagement(t)
	cleanup := func() {
		for _, d := range spec.Destinations {
			_, _ = mgmt.deleteQueue(context.Background(), d.Name)
			_, _ = mgmt.deleteQueue(context.Background(), parkQueueName(d.Name))
		}
		for _, ex := range spec.Exchanges {
			_, _ = mgmt.deleteExchange(context.Background(), ex.Name)
		}
	}
	cleanup()
	t.Cleanup(cleanup)
	raw := openIntegrationConn(t, ctx, map[string]string{"rabbitmq.queueType": string(kind)})
	mustEnsureTopology(t, ctx, raw, spec)
	return ctx, raw.(*conn), raw.Admin().(*admin)
}

func durableQueues(names ...string) driver.TopologySpec {
	var spec driver.TopologySpec
	for _, name := range names {
		spec.Destinations = append(spec.Destinations, driver.DestinationSpec{Name: name, Durable: true})
	}
	return spec
}

// forBothQueueKinds runs test for a classic and a quorum queue. The driver relies on the broker's
// conditional delete for the first and on its own repeated check for the second.
func forBothQueueKinds(t *testing.T, test func(t *testing.T, kind queueKind)) {
	for _, kind := range []queueKind{queueKindClassic, queueKindQuorum} {
		t.Run(string(kind), func(t *testing.T) { test(t, kind) })
	}
}

// confirmedPublisher sends messages and returns once the broker confirmed them.
func confirmedPublisher(t *testing.T, ch *amqp.Channel) func(ctx context.Context, dest string, timestamps ...time.Time) {
	t.Helper()
	if err := ch.Confirm(false); err != nil {
		t.Fatalf("Confirm: %v", err)
	}
	return func(ctx context.Context, dest string, timestamps ...time.Time) {
		t.Helper()
		for _, timestamp := range timestamps {
			confirm, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", dest, true, false, amqp.Publishing{
				DeliveryMode: amqp.Persistent, Timestamp: timestamp, Body: []byte("message"),
			})
			if err != nil {
				t.Errorf("Publish(%q): %v", dest, err)
				return
			}
			if ok, err := confirm.WaitContext(ctx); err != nil || !ok {
				t.Errorf("confirmation from %q = (%t, %v), want an ack", dest, ok, err)
				return
			}
		}
	}
}

// publishBeforeDelete publishes one message to name in the window between Prune's check and its
// delete. The connection's own channel is needed to reach a non-durable, exclusive queue.
func publishBeforeDelete(t *testing.T, ctx context.Context, c *conn, facade *admin, name string) (published *bool) {
	t.Helper()
	ch, err := c.amqp.Channel()
	if err != nil {
		t.Fatalf("Channel: %v", err)
	}
	t.Cleanup(func() { _ = ch.Close() })
	publish := confirmedPublisher(t, ch)
	published = new(bool)
	facade.pruneBeforeDeleteHook = func(deleting string) {
		if deleting == name && !*published {
			publish(ctx, name, time.Time{})
			*published = true
		}
	}
	return published
}

func attachPruneConsumer(t *testing.T, ctx context.Context, dest string) (*amqp.Channel, string) {
	t.Helper()
	const tag = "prune-consumer"
	ch, probe := rabbitRawChannel(t), rabbitRawChannel(t)
	_ = mustConsumeAMQP(t, ch, dest, tag)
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

// staleQueueListing makes the management API report a consumer on every queue, as it does for a while
// after the last one left.
type staleQueueListing struct{ next http.RoundTripper }

func (s staleQueueListing) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := s.next.RoundTrip(request)
	if err != nil || request.Method != http.MethodGet || !strings.Contains(request.URL.Path, "/api/queues") {
		return response, err
	}
	defer response.Body.Close()
	var queues []map[string]any
	if err := json.NewDecoder(response.Body).Decode(&queues); err != nil {
		return nil, err
	}
	for _, queue := range queues {
		queue["consumers"] = 1
	}
	body, err := json.Marshal(queues)
	if err != nil {
		return nil, err
	}
	response.Body, response.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
	return response, nil
}

func assertPruneQueuePresent(t *testing.T, ctx context.Context, facade *admin, name string, want bool) {
	t.Helper()
	queues, err := facade.conn.management.listQueues(ctx)
	if err != nil {
		t.Fatalf("listQueues: %v", err)
	}
	if ok := slices.ContainsFunc(queues, func(q managementQueue) bool { return q.Name == name }); ok != want {
		t.Fatalf("queue %q present=%t, want %t", name, ok, want)
	}
}

// requirePruned prunes the names of want in order and compares why each was kept. An empty reason
// means deleted.
func requirePruned(t *testing.T, ctx context.Context, facade *admin, want ...driver.PruneResult) {
	t.Helper()
	names := make([]string, len(want))
	for i := range want {
		names[i] = want[i].Name
		want[i].Deleted = want[i].Reason == ""
	}
	if got, err := facade.Prune(ctx, names); err != nil || !slices.Equal(got, want) {
		t.Fatalf("Prune = (%+v, %v), want %+v", got, err, want)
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

func TestPruneExchangesOnTheBroker(t *testing.T) {
	t.Parallel()
	const (
		unbound, bound, queue  = "rabbitmq-driver-prune-unbound-exchange", "rabbitmq-driver-prune-bound-exchange", "rabbitmq-driver-prune-bound-queue"
		otherBound, otherQueue = "rabbitmq-driver-prune-unrelated-exchange", "rabbitmq-driver-prune-unrelated-queue"
		source, target         = "rabbitmq-driver-prune-e2e-source", "rabbitmq-driver-prune-e2e-target"
		unknown                = "amq.not-created-by-rabbitmq-driver"
	)
	spec := durableQueues(queue, otherQueue)
	for _, name := range []string{unbound, bound, otherBound, source, target} {
		spec.Exchanges = append(spec.Exchanges, driver.ExchangeSpec{Name: name, Kind: "fanout", Durable: true})
	}
	spec.Bindings = []driver.BindingSpec{{Source: bound, Destination: queue}, {Source: otherBound, Destination: otherQueue}}
	ctx, _, facade := setupPruneTest(t, queueKindQuorum, spec)
	if err := rabbitRawChannel(t).ExchangeBind(target, "", source, false, nil); err != nil {
		t.Fatalf("ExchangeBind: %v", err)
	}
	assertPruneExchangePresent(t, ctx, facade, unbound, true)
	requirePruned(t, ctx, facade,
		driver.PruneResult{Name: unbound},
		driver.PruneResult{Name: bound, Reason: fmt.Sprintf("exchange %q has binding to destination %q", bound, queue)},
		driver.PruneResult{Name: target, Reason: fmt.Sprintf("exchange %q has incoming binding from exchange %q", target, source)},
		driver.PruneResult{Name: unknown, Reason: "destination does not exist"},
	)
	assertPruneExchangePresent(t, ctx, facade, unbound, false)
	assertPruneExchangePresent(t, ctx, facade, bound, true)
	assertPruneExchangePresent(t, ctx, facade, target, true)

	// Deleting the queue removes its binding, so the exchange can go in the same call.
	requirePruned(t, ctx, facade, driver.PruneResult{Name: queue}, driver.PruneResult{Name: bound})
	assertPruneQueuePresent(t, ctx, facade, queue, false)
	assertPruneExchangePresent(t, ctx, facade, bound, false)
}

// The refusal closes a channel on a classic queue. It must cost neither the remaining names nor the
// connection, which owns the non-durable queues.
func TestPruneKeepsAQueueThatGainedAMessage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		kind    queueKind
		durable bool
	}{
		{"classic", queueKindClassic, true},
		{"classic-non-durable", queueKindClassic, false},
		{"quorum", queueKindQuorum, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gained, idle := "rabbitmq-driver-prune-gained-message-"+tc.name, "rabbitmq-driver-prune-idle-"+tc.name
			ctx, c, facade := setupPruneTest(t, tc.kind, driver.TopologySpec{Destinations: []driver.DestinationSpec{
				{Name: gained, Durable: tc.durable}, {Name: idle, Durable: tc.durable},
			}})
			holds := fmt.Sprintf("destination %q holds 1 ready message(s)", gained)
			reason := "destination is no longer prunable"
			if tc.kind == queueKindQuorum {
				reason = holds
			}
			published := publishBeforeDelete(t, ctx, c, facade, gained)
			requirePruned(t, ctx, facade, driver.PruneResult{Name: gained, Reason: reason}, driver.PruneResult{Name: idle})
			if !*published {
				t.Fatal("Prune did not reach the delete of the first queue")
			}
			assertPruneQueuePresent(t, ctx, facade, gained, true)
			assertPruneQueuePresent(t, ctx, facade, idle, false)
			if state, err := facade.DescribeTopology(ctx, []string{gained}); err != nil || state.Depth[gained] != 1 {
				t.Fatalf("DescribeTopology = (%+v, %v), want depth 1", state, err)
			}
			if err := c.Ping(ctx); err != nil {
				t.Fatalf("Ping after Prune: %v", err)
			}
			requirePruned(t, ctx, facade, driver.PruneResult{Name: gained, Reason: holds})
		})
	}
}

func TestPruneDoesNotDeleteQueueThatGainedAConsumer(t *testing.T) {
	t.Parallel()
	forBothQueueKinds(t, func(t *testing.T, kind queueKind) {
		dest := "rabbitmq-driver-prune-precondition-consumer-" + string(kind)
		ctx, _, facade := setupPruneTest(t, kind, durableQueues(dest))
		attached := false
		facade.pruneBeforeDeleteHook = func(name string) {
			if name == dest && !attached {
				_, _ = attachPruneConsumer(t, ctx, dest)
				attached = true
			}
		}
		reason := "destination is no longer prunable"
		if kind == queueKindQuorum {
			reason = fmt.Sprintf("destination %q has consumers attached", dest)
		}
		requirePruned(t, ctx, facade, driver.PruneResult{Name: dest, Reason: reason})
		if !attached {
			t.Fatal("Prune did not reach the delete")
		}
		assertPruneQueuePresent(t, ctx, facade, dest, true)
	})
}

func TestPruneDeletesAQueueOnlyAfterItsConsumerDetached(t *testing.T) {
	t.Parallel()
	forBothQueueKinds(t, func(t *testing.T, kind queueKind) {
		dest := "rabbitmq-driver-prune-detached-consumer-" + string(kind)
		ctx, _, facade := setupPruneTest(t, kind, durableQueues(dest))
		ch, tag := attachPruneConsumer(t, ctx, dest)
		requirePruned(t, ctx, facade, driver.PruneResult{Name: dest, Reason: fmt.Sprintf("destination %q has consumers attached", dest)})
		// Cancel, do not close the channel. A quorum queue keeps counting the consumer of a
		// closed channel until the queue process handles it, so Prune could still refuse.
		// Cancel is acknowledged only once the count no longer includes the consumer.
		if err := ch.Cancel(tag, false); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		facade.conn.management.client.Transport = staleQueueListing{next: facade.conn.management.client.Transport}
		queues, err := facade.conn.management.listQueues(ctx)
		if err != nil {
			t.Fatalf("listQueues: %v", err)
		}
		if !slices.ContainsFunc(queues, func(q managementQueue) bool { return q.Name == dest && q.Consumers > 0 }) {
			t.Fatalf("management listing after the detach shows no consumer on %q: %+v", dest, queues)
		}
		requirePruned(t, ctx, facade, driver.PruneResult{Name: dest})
		assertPruneQueuePresent(t, ctx, facade, dest, false)
	})
}

func TestPruneDoesNotDeleteParkingQueueThatGainedAMessage(t *testing.T) {
	t.Parallel()
	forBothQueueKinds(t, func(t *testing.T, kind queueKind) {
		dest := "rabbitmq-driver-prune-parking-message-" + string(kind)
		park := parkQueueName(dest)
		ctx, c, facade := setupPruneTest(t, kind, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest, Durable: true, Delay: time.Hour}}})
		published := publishBeforeDelete(t, ctx, c, facade, park)
		reason := "parking destination is no longer prunable"
		if kind == queueKindQuorum {
			reason = fmt.Sprintf("auxiliary %q holds 1 ready message(s)", park)
		}
		requirePruned(t, ctx, facade, driver.PruneResult{Name: dest, Reason: reason})
		if !*published {
			t.Fatal("Prune did not reach the delete of the parking queue")
		}
		assertPruneQueuePresent(t, ctx, facade, dest, true)
		assertPruneQueuePresent(t, ctx, facade, park, true)
	})
}

func TestConcurrentAdminOperationsDoNotCrossReplies(t *testing.T) {
	t.Parallel()
	const (
		first, second          = "rabbitmq-driver-admin-concurrent-first", "rabbitmq-driver-admin-concurrent-second"
		operationsPerIteration = 8
		iterations             = 200
	)
	ctx, c, facade := setupPruneTest(t, queueKindClassic, driver.TopologySpec{Destinations: []driver.DestinationSpec{
		{Name: first, Delay: time.Hour}, {Name: second, Delay: time.Hour},
	}})
	want := map[string]int64{first: 2, second: 5}
	publish := confirmedPublisher(t, mustRawChannelOn(t, c))
	for name, count := range want {
		publish(ctx, name, make([]time.Time, count)...)
	}
	// The many round trips can outlast the setup budget on a busy machine. This test checks that
	// replies are not crossed, not how fast they arrive.
	loopCtx := within(t, 2*time.Minute)
	for iteration := range iterations {
		start := make(chan struct{})
		errs := make([]error, operationsPerIteration)
		var ready, done sync.WaitGroup
		ready.Add(operationsPerIteration)
		for op := range operationsPerIteration {
			names := []string{first, second}
			if op%2 == 1 {
				names = []string{second, first}
			}
			done.Go(func() {
				ready.Done()
				<-start
				state, err := facade.DescribeTopology(loopCtx, names)
				if err == nil && !maps.Equal(state.Depth, want) {
					err = fmt.Errorf("depths = %v, want %v", state.Depth, want)
				}
				errs[op] = err
			})
		}
		ready.Wait()
		close(start)
		done.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatalf("iteration %d: %v", iteration, err)
		}
	}
}

func mustRawChannelOn(t *testing.T, c *conn) *amqp.Channel {
	t.Helper()
	ch, err := c.amqp.Channel()
	if err != nil {
		t.Fatalf("Channel: %v", err)
	}
	t.Cleanup(func() { _ = ch.Close() })
	return ch
}

func TestNonDurableDestinationOutlivesTheCallThatDeclaredIt(t *testing.T) {
	t.Parallel()
	const dest = "rabbitmq-driver-admin-nondurable-lifetime"
	ctx, c, facade := setupPruneTest(t, queueKindClassic, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest}}})
	ch := mustRawChannelOn(t, c)
	if q, err := ch.QueueDeclarePassive(dest, true, false, false, false, nil); err != nil || q.Messages != 0 {
		t.Fatalf("QueueDeclarePassive = (%+v, %v)", q, err)
	}
	confirmedPublisher(t, ch)(ctx, dest, time.Time{})
	if st, err := facade.DescribeTopology(ctx, []string{dest}); err != nil || st.Depth[dest] != 1 {
		t.Fatalf("DescribeTopology = (%+v, %v)", st, err)
	}
}

func TestParkingQueuePruneDescribeAndPurge(t *testing.T) {
	t.Parallel()
	const dest = "rabbitmq-driver-admin-prune-parking"
	park := parkQueueName(dest)
	ctx, c, facade := setupPruneTest(t, queueKindQuorum, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest, Durable: true, Delay: time.Hour}}})
	if err := openTestProducer(t, ctx, c).Publish(ctx, driver.OutboundMessage{Destination: dest, Body: []byte("parked")}); err != nil {
		t.Fatal(err)
	}
	if ready, err := facade.inspectQueue(ctx, park); err != nil || ready != 1 {
		t.Fatalf("inspectQueue(%q) = (%d, %v), want 1", park, ready, err)
	}
	requirePruned(t, ctx, facade, driver.PruneResult{Name: dest, Reason: fmt.Sprintf("auxiliary %q holds 1 ready message(s)", park)})
	if st, err := facade.DescribeTopology(ctx, []string{dest}); err != nil || st.Depth[dest] != 1 {
		t.Fatalf("DescribeTopology = (%+v, %v), want 1", st, err)
	}
	if purged, err := facade.Purge(ctx, dest); err != nil || purged != 1 {
		t.Fatalf("Purge = (%d, %v), want 1", purged, err)
	}
	if after, err := facade.inspectQueue(ctx, park); err != nil || after != 0 {
		t.Fatalf("inspectQueue(%q) after Purge = (%d, %v), want 0", park, after, err)
	}
	assertPruneQueuePresent(t, ctx, facade, dest, true)
	assertPruneQueuePresent(t, ctx, facade, park, true)
}

func TestPruneGuardAndTransportErrors(t *testing.T) {
	t.Parallel()
	t.Run("missing queue reported as disappeared", func(t *testing.T) {
		const dest = "rabbitmq-driver-prune-guard-missing"
		ctx, _, facade := setupPruneTest(t, queueKindQuorum, durableQueues(dest))
		if del, err := facade.conn.management.deleteQueue(ctx, dest); err != nil || !del {
			t.Fatalf("deleteQueue = (%t, %v)", del, err)
		}
		if reason, err := facade.pruneGuard(ctx, &adminChannel{admin: facade}, dest, false); err != nil || reason != "destination disappeared before deletion" {
			t.Fatalf("pruneGuard = (%q, %v)", reason, err)
		}
	})
	t.Run("inspection transport error", func(t *testing.T) {
		const dest = "rabbitmq-driver-prune-guard-transport"
		ctx, c, facade := setupPruneTest(t, queueKindQuorum, durableQueues(dest))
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
	t.Parallel()
	requireBroker(t)
	const user, password, dest = "rabbitmq-driver-prune-403-user", "rabbitmq-driver-prune-403-password", "rabbitmq-driver-prune-403-queue"
	ctx := within(t, 15*time.Second)
	guest := mustManagement(t)
	restricted, err := url.Parse(defaultEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	restricted.User = url.UserPassword(user, password)
	vhost := url.PathEscape(guest.vhost)
	managementRequest(t, guest, http.MethodPut, "/api/users/"+user, fmt.Sprintf(`{"password":%q,"tags":"monitoring"}`, password))
	managementRequest(t, guest, http.MethodPut, "/api/permissions/"+vhost+"/"+user, `{"configure":"^rabbitmq-driver-prune-403-allowed","write":".*","read":".*"}`)
	t.Cleanup(func() {
		managementRequest(t, guest, http.MethodDelete, "/api/permissions/"+vhost+"/"+user, "")
		managementRequest(t, guest, http.MethodDelete, "/api/users/"+user, "")
		managementRequest(t, guest, http.MethodDelete, "/api/queues/"+vhost+"/"+dest, "")
	})
	owner := openIntegrationConn(t, ctx, nil)
	mustEnsureTopology(t, ctx, owner, durableQueues(dest))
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
	t.Parallel()
	requireBroker(t)
	refusing, _ := refusingEndpoint(t, "")
	for _, tc := range []struct {
		name      string
		endpoints []string
	}{
		{"transient failure first", []string{unreachableLoopbackEndpoint(t), defaultEndpoint}},
		{"refused credentials first", []string{refusing, defaultEndpoint}},
		{"refusal that clears", []string{newRabbitProxy(t, 2).endpoint(t)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := (Driver{}).Open(within(t, 15*time.Second), driver.Config{
				Endpoints: tc.endpoints, ConnectTimeout: 10 * time.Second,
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

// openParkTopology returns a connection and a raw channel, and deletes dest and its parking queue
// before and after the test.
func openParkTopology(t *testing.T, ctx context.Context, dest string, opts map[string]string) (driver.Conn, *amqp.Channel) {
	t.Helper()
	ch := openRawChannelWithCleanup(t, []string{parkQueueName(dest), dest})
	return openIntegrationConn(t, ctx, opts), ch
}

func TestEnsureTopologyDeclaresFanoutAndBinding(t *testing.T) {
	t.Parallel()
	ctx := within(t, 15*time.Second)
	const ex, q = "rabbitmq-driver-topology-exchange", "rabbitmq-driver-topology-queue"
	ch := openRawChannelWithCleanup(t, []string{q}, ex)
	c := openIntegrationConn(t, ctx, nil)
	binding := driver.BindingSpec{Source: ex, Destination: q}
	spec := driver.TopologySpec{
		Exchanges:    []driver.ExchangeSpec{{Name: ex, Kind: "fanout", Durable: true}},
		Destinations: []driver.DestinationSpec{{Name: q, Durable: true}},
		Bindings:     []driver.BindingSpec{binding},
	}
	first := mustEnsureTopology(t, ctx, c, spec)
	if !slices.Contains(first.CreatedExchanges, ex) || !slices.Contains(first.CreatedDestinations, q) || !slices.Contains(first.CreatedBindings, binding) {
		t.Fatalf("first diff = %#v", first)
	}
	second := mustEnsureTopology(t, ctx, c, spec)
	if slices.Contains(second.CreatedExchanges, ex) || slices.Contains(second.CreatedDestinations, q) || slices.Contains(second.CreatedBindings, binding) ||
		!slices.Contains(second.ExistingExchanges, ex) || !slices.Contains(second.ExistingDestinations, q) || !slices.Contains(second.ExistingBindings, binding) {
		t.Fatalf("second diff = %#v", second)
	}
	deliveries := mustConsumeAMQP(t, ch, q, "topology-test")
	if err := ch.PublishWithContext(ctx, ex, "", false, false, amqp.Publishing{Body: []byte("routed")}); err != nil {
		t.Fatal(err)
	}
	d := mustReceiveAMQP(t, ctx, deliveries)
	if string(d.Body) != "routed" {
		t.Fatalf("routed body = %q", d.Body)
	}
	if err := d.Ack(false); err != nil {
		t.Fatal(err)
	}

	if err := ch.QueueUnbind(q, "", ex, nil); err != nil {
		t.Fatal(err)
	}
	spec.Policy = driver.TopologyVerify
	_, err := c.Admin().EnsureTopology(ctx, spec)
	if err == nil || !strings.Contains(err.Error(), "binding") || !strings.Contains(err.Error(), ex) || !strings.Contains(err.Error(), q) {
		t.Fatalf("verify after the binding was deleted = %v, want an error that names it", err)
	}
	spec.Policy = driver.TopologyDeclare
	if repaired := mustEnsureTopology(t, ctx, c, spec); !slices.Contains(repaired.CreatedBindings, binding) {
		t.Fatalf("repaired = %#v", repaired)
	}
}

func TestVerifyTopologyReportsScopedOrphan(t *testing.T) {
	t.Parallel()
	ctx := within(t, 15*time.Second)
	const q = "rabbitmq-driver-verify-orphan-queue"
	ch := openRawChannelWithCleanup(t, []string{q})
	if _, err := ch.QueueDeclare(q, true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	c := openIntegrationConn(t, ctx, nil)
	diff := mustEnsureTopology(t, ctx, c, driver.TopologySpec{Policy: driver.TopologyVerify, Scope: []string{"rabbitmq-driver-verify-orphan-"}})
	if diff.OrphanScanError != "" || len(diff.Orphaned) != 1 || diff.Orphaned[0].Name != q {
		t.Fatalf("orphan diff = %#v", diff)
	}
}

func TestVerifyTopologyReportsArgumentDrift(t *testing.T) {
	t.Parallel()
	ctx := within(t, 15*time.Second)
	const drifted, clean = "rabbitmq-driver-verify-drift-queue", "rabbitmq-driver-verify-drift-clean-queue"
	park := parkQueueName(drifted)
	ch := openRawChannelWithCleanup(t, []string{drifted, park, clean})
	// The parking queue is declared by hand without the two at-least-once arguments, as by something
	// other than this driver.
	for name, args := range map[string]amqp.Table{
		drifted: {"x-queue-type": "quorum", "x-delivery-limit": int32(3)},
		park:    {"x-queue-type": "quorum", "x-dead-letter-exchange": "", "x-dead-letter-routing-key": drifted},
	} {
		if _, err := ch.QueueDeclare(name, true, false, false, false, args); err != nil {
			t.Fatal(err)
		}
	}
	c := openIntegrationConn(t, ctx, nil)
	diff := mustEnsureTopology(t, ctx, c, driver.TopologySpec{
		Policy:       driver.TopologyVerify,
		Destinations: []driver.DestinationSpec{{Name: drifted, Durable: true, DeliveryLimit: 7, Delay: time.Second}},
	})
	for _, want := range []driver.ArgumentDrift{
		{Name: drifted, Argument: "x-delivery-limit", Want: "7", Got: "3"},
		{Name: park, Argument: "x-dead-letter-strategy", Want: "at-least-once", Got: "<absent>"},
	} {
		if !slices.Contains(diff.Drifted, want) {
			t.Fatalf("Drifted = %+v, want %+v", diff.Drifted, want)
		}
	}
	// A matching queue must report no drift, or the check could simply always fail.
	cleanSpec := driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: clean, Durable: true, DeliveryLimit: 7}}}
	mustEnsureTopology(t, ctx, c, cleanSpec)
	cleanSpec.Policy = driver.TopologyVerify
	if cleanDiff := mustEnsureTopology(t, ctx, c, cleanSpec); len(cleanDiff.Drifted) != 0 {
		t.Fatalf("clean Drifted = %+v", cleanDiff.Drifted)
	}
}

// The arguments are read back through the management API, because an AMQP passive declare does not
// report them. A queue TTL would cap every message's wait and could not follow a changed delay.
func TestEnsureTopologyParkQueueArguments(t *testing.T) {
	t.Parallel()
	const quorum, classic = "rabbitmq-driver-park-args-queue", "rabbitmq-driver-park-args-classic-queue"
	for _, tc := range []struct {
		dest    string
		options map[string]string
		want    map[string]any
		absent  []string
	}{
		{quorum, nil, map[string]any{
			"x-queue-type": "quorum", "x-dead-letter-exchange": "", "x-dead-letter-routing-key": quorum,
			"x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
		}, []string{"x-message-ttl"}},
		{
			classic,
			map[string]string{"rabbitmq.queueType": "classic"},
			map[string]any{"x-queue-type": "classic"},
			[]string{"x-message-ttl", "x-dead-letter-strategy", "x-overflow"},
		},
	} {
		t.Run(tc.dest, func(t *testing.T) {
			ctx := within(t, 15*time.Second)
			park := parkQueueName(tc.dest)
			c, _ := openParkTopology(t, ctx, tc.dest, tc.options)
			diff := mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: tc.dest, Durable: true, Delay: 2 * time.Second}}})
			if !slices.Equal(diff.CreatedDestinations, []string{tc.dest, park}) {
				t.Fatalf("CreatedDestinations = %v, want the destination and one parking queue", diff.CreatedDestinations)
			}
			q, err := mustManagement(t).getQueue(ctx, park)
			if err != nil {
				t.Fatal(err)
			}
			for key, want := range tc.want {
				if got, ok := q.Arguments[key]; !ok || got != want {
					t.Fatalf("parking queue argument %q = (%v, %t), want %q", key, got, ok, want)
				}
			}
			for _, key := range tc.absent {
				if got, ok := q.Arguments[key]; ok {
					t.Fatalf("unexpected parking queue argument %s=%v", key, got)
				}
			}
		})
	}
}

// RabbitMQ answers x-consumer-timeout on a classic queue with a 406 that closes the channel, so a
// missing kind check would fail the classic case at the declare. The unset case guards against a
// driver default, which would cancel consumers nobody asked to bound.
func TestEnsureTopologyDeclaresConsumerTimeout(t *testing.T) {
	t.Parallel()
	ctx := within(t, 20*time.Second)
	mgmt := mustManagement(t)
	for _, tc := range []struct {
		name, queue string
		options     map[string]string
		want        any
	}{
		{"quorum", "rabbitmq-driver-consumer-timeout-quorum", map[string]string{"rabbitmq.consumerTimeout": "90s"}, int64(90000)},
		{"classic omits", "rabbitmq-driver-consumer-timeout-classic", map[string]string{"rabbitmq.queueType": "classic", "rabbitmq.consumerTimeout": "90s"}, nil},
		{"unset", "rabbitmq-driver-consumer-timeout-unset", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_ = openRawChannelWithCleanup(t, []string{tc.queue})
			c := openIntegrationConn(t, ctx, tc.options)
			mustEnsureTopology(t, ctx, c, driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: tc.queue, Durable: true}}})
			q, err := mgmt.getQueue(ctx, tc.queue)
			if err != nil {
				t.Fatal(err)
			}
			got, ok := q.Arguments["x-consumer-timeout"]
			if tc.want == nil {
				if ok {
					t.Fatalf("unexpected x-consumer-timeout = %v", got)
				}
				return
			}
			if !ok || !argumentValuesEqual(tc.want, got) {
				t.Fatalf("x-consumer-timeout = (%v, %t), want %v", got, ok, tc.want)
			}
		})
	}
}

func TestEnsureTopologyDelayChangeReusesTheParkingQueue(t *testing.T) {
	t.Parallel()
	ctx := within(t, 15*time.Second)
	const dest = "rabbitmq-driver-park-delay-change"
	c, ch := openParkTopology(t, ctx, dest, nil)
	spec := func(delay time.Duration) driver.TopologySpec {
		return driver.TopologySpec{Destinations: []driver.DestinationSpec{{Name: dest, Durable: true, Delay: delay}}, Scope: []string{dest}}
	}
	mustEnsureTopology(t, ctx, c, spec(25*time.Second))
	diff := mustEnsureTopology(t, ctx, c, spec(time.Second))
	if len(diff.CreatedDestinations) != 0 || !slices.Contains(diff.ExistingDestinations, parkQueueName(dest)) || len(diff.Orphaned) != 0 {
		t.Fatalf("delay change diff = %+v", diff)
	}
	deliveries := mustConsumeAMQP(t, ch, dest, "park-delay-change")
	p := openTestProducer(t, ctx, c)
	publishedAt := time.Now()
	if err := p.Publish(ctx, driver.OutboundMessage{Destination: dest, Body: []byte("new-delay")}); err != nil {
		t.Fatal(err)
	}
	d := mustReceiveAMQP(t, within(t, 5*time.Second), deliveries)
	if waited := time.Since(publishedAt); waited < time.Second {
		t.Fatalf("delivery arrived after %s, before the 1s delay", waited)
	}
	if err := d.Ack(false); err != nil {
		t.Fatal(err)
	}
}

func openBacklogFixture(t *testing.T, kind queueKind, name string) (context.Context, *consumer, *amqp.Channel) {
	t.Helper()
	// RabbitMQ refreshes its management statistics every 5 seconds by default, and the head timestamp
	// can stay zero through two refreshes after a publish, so this leaves room for a third.
	ctx := within(t, 20*time.Second)
	ch := openRawChannelWithCleanup(t, []string{name})
	if _, err := ch.QueueDeclare(name, true, false, false, false, amqp.Table{"x-queue-type": string(kind)}); err != nil {
		t.Fatalf("QueueDeclare(%q): %v", name, err)
	}
	c := openIntegrationConn(t, ctx, map[string]string{"rabbitmq.queueType": string(kind)}).(*conn)
	return ctx, &consumer{
		conn:  c,
		clock: clock.NewReal(),
		cfg:   driver.ConsumerConfig{Effective: &driver.Capabilities{LagQueryable: true}},
		lanes: []*lane{{destination: name}},
	}, ch
}

// requireBacklogWithoutHead fails unless the backlog holds the count and no head time.
func requireBacklogWithoutHead(t *testing.T, ctx context.Context, c *consumer, lag int64) {
	t.Helper()
	backlog, err := c.Backlog(ctx)
	if err != nil {
		t.Fatalf("Backlog: %v", err)
	}
	sample := backlog[c.lanes[0].destination]
	if sample.Lag != lag || !sample.HeadEnqueuedAt.IsZero() || sample.HeadSource != driver.EnqueueSourceUnknown {
		t.Fatalf("backlog = %+v, want lag %d and an unknown head", sample, lag)
	}
}

func TestRabbitMQBacklogOfAClassicQueue(t *testing.T) {
	t.Parallel()
	const destination = "rabbitmq-driver-backlog-classic"
	ctx, consumer, channel := openBacklogFixture(t, queueKindClassic, destination)
	requireBacklogWithoutHead(t, ctx, consumer, 0)

	head := time.Date(2026, time.January, 2, 3, 4, 5, 678_000_000, time.UTC)
	confirmedPublisher(t, channel)(ctx, destination, head, head.Add(time.Second))
	management := &consumer.conn.management.client
	working, refused := management.Transport, 0
	management.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		refused++
		return nil, errors.New("injected management failure")
	})
	requireBacklogWithoutHead(t, ctx, consumer, 2)
	if refused == 0 {
		t.Fatal("Backlog did not ask the management API for the head")
	}
	management.Transport = working

	var sample driver.BacklogSample
	for sample.HeadEnqueuedAt.IsZero() {
		backlog, err := consumer.Backlog(ctx)
		if err != nil {
			t.Fatalf("Backlog: %v", err)
		}
		sample = backlog[destination]
		select {
		case <-ctx.Done():
			t.Fatalf("head did not appear: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	lag, err := consumer.Lag(ctx)
	if err != nil {
		t.Fatalf("Lag: %v", err)
	}
	if sample.Lag != 2 || lag[destination] != 2 {
		t.Fatalf("Backlog lag = %d, Lag = %d; want both 2", sample.Lag, lag[destination])
	}
	// AMQP timestamps hold whole seconds.
	if want := head.Truncate(time.Second); !sample.HeadEnqueuedAt.Equal(want) || sample.HeadSource != driver.EnqueueSourceProducer {
		t.Fatalf("head = %s from %q, want %s from the producer", sample.HeadEnqueuedAt, sample.HeadSource, want)
	}
}

func TestRabbitMQBacklogQuorumDoesNotReadManagement(t *testing.T) {
	t.Parallel()
	const destination = "rabbitmq-driver-backlog-quorum"
	ctx, consumer, channel := openBacklogFixture(t, queueKindQuorum, destination)
	consumer.conn.management.client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		t.Errorf("unexpected management request %s %s", request.Method, request.URL)
		return nil, errors.New("no management request expected")
	})
	confirmedPublisher(t, channel)(ctx, destination, time.Unix(1_724_123_456, 0), time.Unix(1_724_123_457, 0))
	requireBacklogWithoutHead(t, ctx, consumer, 2)
}
