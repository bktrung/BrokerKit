package brokerkit_test

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/brokerkittest"
)

type observerScenario struct {
	name  string
	run   func(*testing.T, *brokerkittest.Client, *brokerkittest.Recorder)
	count map[brokerkit.ObserverKind]int
	order [][]string
}

type publishTraceKey struct{}

type canceledPublishObserver struct {
	*brokerkittest.Recorder
}

func (o *canceledPublishObserver) Start(ctx context.Context, event brokerkit.StartEvent) (context.Context, brokerkit.Token) {
	_, token := o.Recorder.Start(ctx, event)
	if event.Kind == brokerkit.ObserverPublish && event.Route == brokerkit.PublishRoutePrimary {
		ctx = context.WithValue(ctx, publishTraceKey{}, "publish-span")
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		return canceled, token
	}
	return ctx, token
}

func (o *canceledPublishObserver) InjectTrace(ctx context.Context) (string, string) {
	if ctx.Value(publishTraceKey{}) != "publish-span" {
		return "", ""
	}
	return "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01", "test=observer"
}

func TestObserverPublishValuesSurviveCanceledObservation(t *testing.T) {
	observer := &canceledPublishObserver{Recorder: brokerkittest.NewRecorder()}
	capture := publishWithCanceledObservation(t, observer)
	if got := capture.Headers["traceparent"]; got != "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01" {
		t.Fatalf("traceparent = %q, want observer trace value", got)
	}
	if got := capture.Headers["tracestate"]; got != "test=observer" {
		t.Fatalf("tracestate = %q, want observer trace value", got)
	}
}

func publishWithCanceledObservation(t *testing.T, observer *canceledPublishObserver) brokerkittest.Captured {
	t.Helper()
	client := inmemObserverFactory(t, observer)
	handled := make(chan string, 1)
	startObserverRunner(t, client, observerSubscription("orders", "orders.created.v1", 1, func(_ context.Context, event *brokerkit.Event) error {
		var payload string
		if err := event.Decode(&payload); err != nil {
			return err
		}
		handled <- payload
		return nil
	}, brokerkit.Ignore))
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	id, err := client.Publisher().Publish(ctx, "orders.created.v1", "observed-payload")
	if err != nil {
		t.Fatalf("Publish with canceled observer context: %v", err)
	}
	select {
	case payload := <-handled:
		if payload != "observed-payload" {
			t.Fatalf("handled payload = %q, want observed-payload", payload)
		}
	case <-ctx.Done():
		t.Fatalf("handler did not receive published payload: %v", ctx.Err())
	}
	calls := waitForCounts(t, observer.Recorder, successCounts())
	assertObserverContract(t, calls, successCounts())
	assertObserverOrder(t, calls, [][]string{
		{"start publish", "start message_built", "finish message_built", "finish publish"},
		{"record delivery_received", "start process", "finish process", "start settle", "finish settle"},
	})
	captures := client.Published()
	if len(captures) != 1 || captures[0].Headers["id"] != id {
		t.Fatalf("accepted messages = %#v, want one with ID %q", captures, id)
	}
	if ctx.Err() != nil || ctx.Value(publishTraceKey{}) != nil {
		t.Fatal("observation changed the caller context")
	}
	return captures[0]
}

// TestObserverContract drives each scenario through the inmem public API. Decode
// failure, poison without a route, reconnect and a partial batch failure cannot
// be produced from there, so the package-internal observer tests own them.
func TestObserverContract(t *testing.T) {
	factory := inmemObserverFactory
	for _, scenario := range []observerScenario{
		{
			name:  "success",
			count: successCounts(),
			order: [][]string{
				{"start publish", "start message_built", "finish message_built", "finish publish"},
				{"record delivery_received", "start process", "finish process", "start settle", "finish settle"},
			},
			run: runSuccess,
		},
		{
			name:  "handler error retry success",
			count: retryCounts(),
			order: [][]string{
				{"record delivery_received", "start process", "finish process", "start settle", "finish settle"},
				{"finish process", "start publish", "finish publish", "record retry_scheduled", "start settle", "finish settle"},
			},
			run: runRetry,
		},
		{
			name:  "max attempts dead letter",
			count: maxAttemptsCounts(),
			order: [][]string{
				{"record delivery_received", "start process", "finish process", "start settle", "finish settle"},
				{"finish process", "record dead_letter_decided", "start publish", "finish publish", "record dead_letter_published", "start settle", "finish settle"},
			},
			run: runMaxAttempts,
		},
		{
			name:  "handler panic",
			count: panicCounts(),
			order: [][]string{
				{"record delivery_received", "start process", "finish process", "record dead_letter_decided", "start publish", "finish publish", "record dead_letter_published", "start settle", "finish settle"},
			},
			run: runHandlerPanic,
		},
		{
			name:  "unmatched event type",
			count: unmatchedCounts(),
			order: [][]string{
				{"record delivery_received", "record dead_letter_decided", "start publish", "finish publish", "record dead_letter_published", "start settle", "finish settle"},
			},
			run: runUnmatched,
		},
		{
			name:  "expired message",
			count: expiredCounts(),
			order: [][]string{
				{"record delivery_received", "record dead_letter_decided", "start publish", "finish publish", "record dead_letter_published", "start settle", "finish settle"},
			},
			run: runExpired,
		},
		{
			name:  "drain with delivery in flight",
			count: drainCounts(),
			order: [][]string{
				{"record delivery_received", "start process", "start drain", "finish process", "start settle", "finish settle", "finish drain"},
			},
			run: runDrain,
		},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			recorder := brokerkittest.NewRecorder()
			client := factory(t, recorder)
			scenario.run(t, client, recorder)
			calls := waitForCounts(t, recorder, scenario.count)
			assertObserverContract(t, calls, scenario.count)
			assertObserverOrder(t, calls, scenario.order)
		})
	}
}

func TestObserverContractLockProbe(t *testing.T) {
	probe := &lockProbeObserver{recorder: brokerkittest.NewRecorder()}
	client := inmemObserverFactory(t, probe)
	probe.client = client.Client
	run := startObserverRunner(t, client, observerSubscription("orders", "orders.created.v1", 1, func(context.Context, *brokerkit.Event) error {
		return nil
	}, brokerkit.Ignore))
	client.Deliver(t, "orders.created.v1", map[string]string{"id": "lock-probe"})
	calls := waitForCounts(t, probe.recorder, successCounts())
	assertObserverContract(t, calls, successCounts())
	assertObserverOrder(t, calls, [][]string{
		{"start publish", "start message_built", "finish message_built", "finish publish"},
		{"record delivery_received", "start process", "finish process", "start settle", "finish settle"},
	})
	if failures := probe.failuresSnapshot(); len(failures) != 0 {
		t.Fatalf("Health lock probe failures = %v", failures)
	}
	run.cancel()
	<-run.done
}

func TestObserverPanicsDoNotChangeSettlement(t *testing.T) {
	for _, mode := range []string{"success", "retry", "dead letter"} {
		t.Run(mode, func(t *testing.T) {
			baselineRecorder := brokerkittest.NewRecorder()
			baselinePublished, baselineDLQ := runSettlementScenario(t, baselineRecorder, mode)

			panicRecorder := brokerkittest.NewRecorder()
			panicPublished, panicDLQ := runSettlementScenario(t, &panickingObserver{recorder: panicRecorder}, mode)

			if got, want := normalizeCaptures(panicPublished), normalizeCaptures(baselinePublished); !reflect.DeepEqual(got, want) {
				t.Fatalf("Published() with panicking observer = %#v, baseline = %#v", got, want)
			}
			if got, want := normalizeCaptures(panicDLQ), normalizeCaptures(baselineDLQ); !reflect.DeepEqual(got, want) {
				t.Fatalf("DLQ() with panicking observer = %#v, baseline = %#v", got, want)
			}
		})
	}
}

func normalizeCaptures(captures []brokerkittest.Captured) []brokerkittest.Captured {
	out := make([]brokerkittest.Captured, len(captures))
	for i, capture := range captures {
		out[i] = capture
		out[i].Payload = append([]byte(nil), capture.Payload...)
		out[i].Headers = make(map[string]string, len(capture.Headers))
		for key, value := range capture.Headers {
			switch key {
			case "id", "brokerkitidempotencykey", "brokerkitcorrelationid":
				continue
			default:
				out[i].Headers[key] = value
			}
		}
	}
	return out
}

func inmemObserverFactory(t *testing.T, observer brokerkit.Observer) *brokerkittest.Client {
	t.Helper()
	return brokerkittest.NewClient(t, brokerkit.WithObserver(observer), brokerkit.WithBacklogPollInterval(-1))
}

func observerSubscription(name, eventType string, maxAttempts int, handler func(context.Context, *brokerkit.Event) error, unmatched brokerkit.UnmatchedPolicy) brokerkit.Subscription {
	return brokerkit.Subscription{
		Name:            name,
		Topics:          []string{"orders.created"},
		Concurrency:     1,
		Prefetch:        4,
		Priorities:      []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:           brokerkit.RetryConfig{MaxAttempts: maxAttempts, Tiers: []time.Duration{time.Second}},
		HandlerTimeout:  time.Second,
		UnmatchedPolicy: unmatched,
		Handlers:        map[string]brokerkit.Handler{eventType: brokerkit.HandlerFunc(handler)},
	}
}

type observerRunner struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	runner *brokerkit.Runner
}

func startObserverRunner(t *testing.T, client *brokerkittest.Client, subscription brokerkit.Subscription) observerRunner {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	runner, err := client.Subscribe(ctx, subscription)
	if err != nil {
		cancel()
		t.Fatalf("Subscribe() error = %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = runner.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return observerRunner{ctx: ctx, cancel: cancel, done: done, runner: runner}
}

func runSuccess(t *testing.T, client *brokerkittest.Client, recorder *brokerkittest.Recorder) {
	startObserverRunner(t, client, observerSubscription("orders", "orders.created.v1", 1, func(context.Context, *brokerkit.Event) error {
		return nil
	}, brokerkit.Ignore))
	client.Deliver(t, "orders.created.v1", map[string]string{"id": "success"})
	waitForCounts(t, recorder, successCounts())
}

func runRetry(t *testing.T, client *brokerkittest.Client, recorder *brokerkittest.Recorder) {
	attempts := 0
	startObserverRunner(t, client, observerSubscription("orders", "orders.created.v1", 2, func(context.Context, *brokerkit.Event) error {
		attempts++
		if attempts == 1 {
			return errors.New("retry")
		}
		return nil
	}, brokerkit.Ignore))
	client.Deliver(t, "orders.created.v1", map[string]string{"id": "retry"})
	waitForCounts(t, recorder, map[brokerkit.ObserverKind]int{
		brokerkit.ObserverDriverSelected:   1,
		brokerkit.ObserverPublish:          4,
		brokerkit.ObserverMessageBuilt:     2,
		brokerkit.ObserverDeliveryReceived: 1,
		brokerkit.ObserverProcess:          2,
		brokerkit.ObserverRetryScheduled:   1,
		brokerkit.ObserverSettle:           2,
	})
	client.Advance(time.Second)
	waitForCounts(t, recorder, retryCounts())
}

func runMaxAttempts(t *testing.T, client *brokerkittest.Client, recorder *brokerkittest.Recorder) {
	startObserverRunner(t, client, observerSubscription("orders", "orders.created.v1", 2, func(context.Context, *brokerkit.Event) error {
		return errors.New("always retry")
	}, brokerkit.Ignore))
	client.Deliver(t, "orders.created.v1", map[string]string{"id": "max-attempts"})
	waitForCounts(t, recorder, map[brokerkit.ObserverKind]int{
		brokerkit.ObserverDriverSelected:   1,
		brokerkit.ObserverPublish:          4,
		brokerkit.ObserverMessageBuilt:     2,
		brokerkit.ObserverDeliveryReceived: 1,
		brokerkit.ObserverProcess:          2,
		brokerkit.ObserverRetryScheduled:   1,
		brokerkit.ObserverSettle:           2,
	})
	client.Advance(time.Second)
	waitForCounts(t, recorder, maxAttemptsCounts())
}

func runHandlerPanic(t *testing.T, client *brokerkittest.Client, recorder *brokerkittest.Recorder) {
	startObserverRunner(t, client, observerSubscription("orders", "orders.created.v1", 1, func(context.Context, *brokerkit.Event) error {
		panic("handler panic")
	}, brokerkit.Ignore))
	client.Deliver(t, "orders.created.v1", map[string]string{"id": "panic"})
	waitForCounts(t, recorder, panicCounts())
}

func runUnmatched(t *testing.T, client *brokerkittest.Client, recorder *brokerkittest.Recorder) {
	startObserverRunner(t, client, observerSubscription("orders", "other.event", 1, func(context.Context, *brokerkit.Event) error {
		return nil
	}, brokerkit.DeadLetter))
	client.Deliver(t, "orders.created.v1", map[string]string{"id": "unmatched"})
	waitForCounts(t, recorder, unmatchedCounts())
}

func runExpired(t *testing.T, client *brokerkittest.Client, recorder *brokerkittest.Recorder) {
	startObserverRunner(t, client, observerSubscription("orders", "orders.created.v1", 1, func(context.Context, *brokerkit.Event) error {
		return nil
	}, brokerkit.Ignore))
	client.Deliver(t, "orders.created.v1", map[string]string{"id": "expired"}, brokerkit.WithExpiry(time.Unix(-1, 0)))
	waitForCounts(t, recorder, expiredCounts())
}

func runDrain(t *testing.T, client *brokerkittest.Client, recorder *brokerkittest.Recorder) {
	release := make(chan struct{})
	run := startObserverRunner(t, client, observerSubscription("orders", "orders.created.v1", 1, func(context.Context, *brokerkit.Event) error {
		<-release
		return nil
	}, brokerkit.Ignore))
	client.Deliver(t, "orders.created.v1", map[string]string{"id": "drain"})
	waitForCounts(t, recorder, map[brokerkit.ObserverKind]int{
		brokerkit.ObserverDriverSelected:   1,
		brokerkit.ObserverPublish:          2,
		brokerkit.ObserverMessageBuilt:     2,
		brokerkit.ObserverDeliveryReceived: 1,
		brokerkit.ObserverProcess:          1,
	})
	drainDone := make(chan error, 1)
	go func() { drainDone <- run.runner.Drain(context.Background()) }()
	waitForCounts(t, recorder, map[brokerkit.ObserverKind]int{
		brokerkit.ObserverDriverSelected:   1,
		brokerkit.ObserverPublish:          2,
		brokerkit.ObserverMessageBuilt:     2,
		brokerkit.ObserverDeliveryReceived: 1,
		brokerkit.ObserverProcess:          1,
		brokerkit.ObserverDrain:            1,
	})
	close(release)
	if err := <-drainDone; err != nil {
		t.Fatalf("Runner.Drain() error = %v", err)
	}
	<-run.done
	waitForCounts(t, recorder, drainCounts())
}

func runSettlementScenario(t *testing.T, observer brokerkit.Observer, mode string) ([]brokerkittest.Captured, []brokerkittest.Captured) {
	t.Helper()
	client := inmemObserverFactory(t, observer)
	var counts map[brokerkit.ObserverKind]int
	switch mode {
	case "success":
		startObserverRunner(t, client, observerSubscription("orders", "orders.created.v1", 1, func(context.Context, *brokerkit.Event) error {
			return nil
		}, brokerkit.Ignore))
		client.Deliver(t, "orders.created.v1", map[string]string{"id": mode})
		counts = successCounts()
	case "retry":
		attempts := 0
		startObserverRunner(t, client, observerSubscription("orders", "orders.created.v1", 2, func(context.Context, *brokerkit.Event) error {
			attempts++
			if attempts == 1 {
				return errors.New("retry")
			}
			return nil
		}, brokerkit.Ignore))
		client.Deliver(t, "orders.created.v1", map[string]string{"id": mode})
		partial := map[brokerkit.ObserverKind]int{
			brokerkit.ObserverDriverSelected:   1,
			brokerkit.ObserverPublish:          4,
			brokerkit.ObserverMessageBuilt:     2,
			brokerkit.ObserverDeliveryReceived: 1,
			brokerkit.ObserverProcess:          2,
			brokerkit.ObserverRetryScheduled:   1,
			brokerkit.ObserverSettle:           2,
		}
		waitForCounts(t, observerRecorder(observer), partial)
		client.Advance(time.Second)
		counts = retryCounts()
	case "dead letter":
		startObserverRunner(t, client, observerSubscription("orders", "orders.created.v1", 1, func(context.Context, *brokerkit.Event) error {
			return errors.New("dead letter")
		}, brokerkit.Ignore))
		client.Deliver(t, "orders.created.v1", map[string]string{"id": mode})
		counts = deadLetterCounts()
	default:
		t.Fatalf("unknown settlement scenario %q", mode)
	}
	waitForCounts(t, observerRecorder(observer), counts)
	return client.Published(), client.DLQ()
}

func observerRecorder(observer brokerkit.Observer) *brokerkittest.Recorder {
	switch observer := observer.(type) {
	case *brokerkittest.Recorder:
		return observer
	case *panickingObserver:
		return observer.recorder
	default:
		panic("observer does not expose a recorder")
	}
}

type panickingObserver struct {
	recorder *brokerkittest.Recorder
}

func (o *panickingObserver) Start(ctx context.Context, event brokerkit.StartEvent) (context.Context, brokerkit.Token) {
	o.recorder.Start(ctx, event)
	panic("observer start")
}

func (o *panickingObserver) Finish(token brokerkit.Token, event brokerkit.FinishEvent) {
	o.recorder.Finish(token, event)
	panic("observer finish")
}

func (o *panickingObserver) Record(event brokerkit.PointEvent) {
	o.recorder.Record(event)
	panic("observer record")
}

type lockProbeObserver struct {
	recorder *brokerkittest.Recorder
	client   *brokerkit.Client
	mu       sync.Mutex
	failures []error
}

func (o *lockProbeObserver) Start(ctx context.Context, event brokerkit.StartEvent) (context.Context, brokerkit.Token) {
	gotCtx, token := o.recorder.Start(ctx, event)
	o.probeHealth()
	return gotCtx, token
}

func (o *lockProbeObserver) Finish(token brokerkit.Token, event brokerkit.FinishEvent) {
	o.recorder.Finish(token, event)
}

func (o *lockProbeObserver) Record(event brokerkit.PointEvent) {
	o.recorder.Record(event)
	o.probeHealth()
}

func (o *lockProbeObserver) probeHealth() {
	if o.client == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		_ = o.client.Health(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		o.mu.Lock()
		o.failures = append(o.failures, ctx.Err())
		o.mu.Unlock()
	}
}

func (o *lockProbeObserver) failuresSnapshot() []error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]error(nil), o.failures...)
}

func waitForCounts(t *testing.T, recorder *brokerkittest.Recorder, want map[brokerkit.ObserverKind]int) []brokerkittest.ObserverCall {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var got []brokerkittest.ObserverCall
	if err := recorder.Wait(ctx, func(calls []brokerkittest.ObserverCall) bool {
		if !hasAtLeastCounts(calls, want) {
			return false
		}
		got = calls
		return true
	}); err != nil {
		t.Fatalf("waiting for observer calls: %v; calls = %#v", err, recorder.Calls())
	}
	return got
}

func hasAtLeastCounts(calls []brokerkittest.ObserverCall, want map[brokerkit.ObserverKind]int) bool {
	got := countKinds(calls)
	for kind, count := range want {
		if got[kind] < count {
			return false
		}
	}
	return true
}

func assertObserverContract(t *testing.T, calls []brokerkittest.ObserverCall, want map[brokerkit.ObserverKind]int) {
	t.Helper()
	got := countKinds(calls)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("observer kind counts = %#v, want %#v; calls = %#v", got, want, calls)
	}
	started := make(map[brokerkit.Token]bool)
	finished := make(map[brokerkit.Token]bool)
	deliveryReceived := 0
	processStarted := 0
	processFinished := 0
	settleStarted := 0
	settleFinished := 0
	for _, call := range calls {
		switch call.Op {
		case brokerkittest.ObserverOpStart:
			if started[call.Token] {
				t.Fatalf("token %#v started more than once", call.Token)
			}
			started[call.Token] = true
			switch call.Kind {
			case brokerkit.ObserverProcess:
				if processStarted >= deliveryReceived {
					t.Fatalf("process start occurred before delivery_received: %#v", calls)
				}
				processStarted++
			case brokerkit.ObserverSettle:
				if processStarted > 0 && settleStarted >= processFinished {
					t.Fatalf("settle start occurred before process finish: %#v", calls)
				}
				settleStarted++
			}
		case brokerkittest.ObserverOpFinish:
			if !started[call.Token] {
				t.Fatalf("finish for token %#v occurred before its start", call.Token)
			}
			if finished[call.Token] {
				t.Fatalf("token %#v finished more than once", call.Token)
			}
			finished[call.Token] = true
			switch call.Kind {
			case brokerkit.ObserverProcess:
				processFinished++
				if processFinished > processStarted {
					t.Fatalf("process finish occurred before process start: %#v", calls)
				}
			case brokerkit.ObserverSettle:
				settleFinished++
				if settleFinished > settleStarted {
					t.Fatalf("settle finish occurred before settle start: %#v", calls)
				}
			}
		case brokerkittest.ObserverOpRecord:
			if call.Kind == brokerkit.ObserverDeliveryReceived {
				deliveryReceived++
			}
		}
	}
	for token := range started {
		if !finished[token] {
			t.Fatalf("start token %#v has no finish", token)
		}
	}
	for token := range finished {
		if !started[token] {
			t.Fatalf("finish token %#v has no start", token)
		}
	}
}

func assertObserverOrder(t *testing.T, calls []brokerkittest.ObserverCall, sequences [][]string) {
	t.Helper()
	labels := make([]string, len(calls))
	for i, call := range calls {
		switch call.Op {
		case brokerkittest.ObserverOpStart:
			labels[i] = "start " + string(call.Kind)
		case brokerkittest.ObserverOpFinish:
			labels[i] = "finish " + string(call.Kind)
		case brokerkittest.ObserverOpRecord:
			labels[i] = "record " + string(call.Kind)
		}
	}
	for _, sequence := range sequences {
		next := 0
		for _, label := range labels {
			if next < len(sequence) && label == sequence[next] {
				next++
			}
		}
		if next != len(sequence) {
			t.Fatalf("observer order missing %q in %v; calls = %#v", sequence[next:], labels, calls)
		}
	}
}

func countKinds(calls []brokerkittest.ObserverCall) map[brokerkit.ObserverKind]int {
	got := make(map[brokerkit.ObserverKind]int)
	for _, call := range calls {
		got[call.Kind]++
	}
	return got
}

func successCounts() map[brokerkit.ObserverKind]int {
	return map[brokerkit.ObserverKind]int{
		brokerkit.ObserverDriverSelected:   1,
		brokerkit.ObserverPublish:          2,
		brokerkit.ObserverMessageBuilt:     2,
		brokerkit.ObserverDeliveryReceived: 1,
		brokerkit.ObserverProcess:          2,
		brokerkit.ObserverSettle:           2,
	}
}

func retryCounts() map[brokerkit.ObserverKind]int {
	return map[brokerkit.ObserverKind]int{
		brokerkit.ObserverDriverSelected:   1,
		brokerkit.ObserverPublish:          4,
		brokerkit.ObserverMessageBuilt:     2,
		brokerkit.ObserverDeliveryReceived: 2,
		brokerkit.ObserverProcess:          4,
		brokerkit.ObserverRetryScheduled:   1,
		brokerkit.ObserverSettle:           4,
	}
}

func maxAttemptsCounts() map[brokerkit.ObserverKind]int {
	return map[brokerkit.ObserverKind]int{
		brokerkit.ObserverDriverSelected:      1,
		brokerkit.ObserverPublish:             6,
		brokerkit.ObserverMessageBuilt:        2,
		brokerkit.ObserverDeliveryReceived:    2,
		brokerkit.ObserverProcess:             4,
		brokerkit.ObserverRetryScheduled:      1,
		brokerkit.ObserverDeadLetterDecided:   1,
		brokerkit.ObserverDeadLetterPublished: 1,
		brokerkit.ObserverSettle:              4,
	}
}

func panicCounts() map[brokerkit.ObserverKind]int {
	return deadLetterCounts()
}

func deadLetterCounts() map[brokerkit.ObserverKind]int {
	return map[brokerkit.ObserverKind]int{
		brokerkit.ObserverDriverSelected:      1,
		brokerkit.ObserverPublish:             4,
		brokerkit.ObserverMessageBuilt:        2,
		brokerkit.ObserverDeliveryReceived:    1,
		brokerkit.ObserverProcess:             2,
		brokerkit.ObserverDeadLetterDecided:   1,
		brokerkit.ObserverDeadLetterPublished: 1,
		brokerkit.ObserverSettle:              2,
	}
}

func unmatchedCounts() map[brokerkit.ObserverKind]int {
	return deadLetterCountsNoProcess()
}

func expiredCounts() map[brokerkit.ObserverKind]int {
	return deadLetterCountsNoProcess()
}

func deadLetterCountsNoProcess() map[brokerkit.ObserverKind]int {
	return map[brokerkit.ObserverKind]int{
		brokerkit.ObserverDriverSelected:      1,
		brokerkit.ObserverPublish:             4,
		brokerkit.ObserverMessageBuilt:        2,
		brokerkit.ObserverDeliveryReceived:    1,
		brokerkit.ObserverDeadLetterDecided:   1,
		brokerkit.ObserverDeadLetterPublished: 1,
		brokerkit.ObserverSettle:              2,
	}
}

func drainCounts() map[brokerkit.ObserverKind]int {
	counts := successCounts()
	counts[brokerkit.ObserverDrain] = 2
	return counts
}
