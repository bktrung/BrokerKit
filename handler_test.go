package brokerkit

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/codec"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestBuildHandlerChainRecoversPanicDirectly(t *testing.T) {
	t.Parallel()
	chain := buildHandlerChain(nil, HandlerFunc(func(context.Context, *Event) error {
		panic("direct chain panic")
	}))

	err := chain.Handle(context.Background(), &Event{})
	var panicErr *handlerPanicError
	if !errors.As(err, &panicErr) {
		t.Fatalf("buildHandlerChain() error = %T %v, want *handlerPanicError", err, err)
	}
	if !strings.Contains(panicErr.Error(), "direct chain panic") {
		t.Fatalf("panic error = %q, want panic value", panicErr)
	}
}

func TestTypedPassesDecodedPayloadAndEvent(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
	}
	event := &Event{
		envelope: Envelope{ID: "evt-typed", Attempt: 2},
		raw:      []byte(`{"name":"Ada"}`),
		codec:    codec.JSON{},
	}
	var gotEvent *Event
	var gotPayload payload
	err := Typed(func(_ context.Context, receivedEvent *Event, receivedPayload payload) error {
		gotEvent = receivedEvent
		gotPayload = receivedPayload
		return nil
	}).Handle(context.Background(), event)
	if err != nil {
		t.Fatal(err)
	}
	if gotEvent != event {
		t.Fatalf("event pointer = %p, want %p", gotEvent, event)
	}
	if gotPayload.Name != "Ada" {
		t.Fatalf("decoded payload = %#v, want name Ada", gotPayload)
	}
}

func TestTypedDecodeFailureIsTerminalOnFirstAttempt(t *testing.T) {
	producer := &dispatchProducer{}
	client, err := New(context.Background(), testClientConfig(t),
		WithDriver(&dispatchDriver{conn: &dispatchConn{producer: producer}}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close(context.Background()) }()

	handled := false
	runner, err := client.Subscribe(context.Background(), Subscription{
		Name:   "orders",
		Topics: []string{"orders.created"},
		Handlers: map[string]Handler{
			"orders.created": Typed(func(context.Context, *Event, struct {
				Name string `json:"name"`
			},
			) error {
				handled = true
				return nil
			}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	envelope := Envelope{
		SpecVersion: "1.0",
		ID:          "evt-invalid-payload",
		Source:      "/test/orders",
		Type:        "orders.created",
		Attempt:     1,
	}
	headers, err := envelope.EncodeHeaders(CoreMaxHeaderBytes)
	if err != nil {
		t.Fatal(err)
	}
	settler := &dispatchSettler{}
	if !dispatchMessage(runner, context.Background(), driver.InboundMessage{
		Destination: "orders",
		Headers:     headerSlice(headers),
		Body:        []byte(`{"name":`),
		Settle:      settler,
	}, &Envelope{}, new(bool), &deliveryState{}) {
		t.Fatal("typed decode failure was not settled")
	}
	if handled {
		t.Fatal("handler ran after typed decode failure")
	}
	if !settler.acked {
		t.Fatal("typed decode failure was not acked after dead-letter publish")
	}
	if settler.nacked {
		t.Fatal("typed decode failure was retried")
	}
	if len(producer.messages) != 1 {
		t.Fatalf("successor messages = %d, want one dead-letter message", len(producer.messages))
	}
	if got, want := headerValue(producer.messages[0].Headers, "brokerkitdeathreason"), ReasonTerminal.String(); got != want {
		t.Fatalf("typed decode failure death reason = %q, want %q", got, want)
	}
	if got, want := headerValue(producer.messages[0].Headers, "brokerkitattempt"), "1"; got != want {
		t.Fatalf("dead-letter attempt = %q, want %q", got, want)
	}
}

func TestChain_UserMiddlewareOrderIsPreserved(t *testing.T) {
	producer := &dispatchProducer{}
	order := make([]string, 0, 4)
	sawRaw := false
	client, err := New(context.Background(), testClientConfig(t),
		WithDriver(&dispatchDriver{conn: &dispatchConn{producer: producer}}),
		WithMiddleware(traceMiddleware("a", &order, nil)),
		WithMiddleware(traceMiddleware("b", &order, func(err error) error {
			sawRaw = errors.Is(err, errRawMiddleware)
			return Terminal(err)
		})),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close(context.Background()) }()

	runner, err := client.Subscribe(context.Background(), Subscription{
		Name:   "orders",
		Topics: []string{"orders.created"},
		Handlers: map[string]Handler{
			"orders.created": HandlerFunc(func(context.Context, *Event) error {
				return errRawMiddleware
			}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	envelope := Envelope{SpecVersion: "1.0", ID: "evt-middleware", Source: "/test/orders", Type: "orders.created", Attempt: 1}
	headers, err := envelope.EncodeHeaders(CoreMaxHeaderBytes)
	if err != nil {
		t.Fatal(err)
	}
	settler := &dispatchSettler{}
	if !dispatchMessage(runner, context.Background(), driver.InboundMessage{
		Destination: "orders",
		Headers:     headerSlice(headers),
		Body:        []byte(`{}`),
		Settle:      settler,
	}, &Envelope{}, new(bool), &deliveryState{}) {
		t.Fatal("middleware-classified message was not settled")
	}
	if !settler.acked {
		t.Fatal("middleware-classified message was not acked after DLQ publish")
	}
	if len(producer.messages) != 1 || headerValue(producer.messages[0].Headers, "brokerkitdeathreason") != ReasonTerminal.String() {
		t.Fatalf("DLQ messages = %#v, want one terminal message", producer.messages)
	}
	if !sawRaw {
		t.Fatal("inner user middleware did not observe the raw handler error")
	}
	if want := []string{"a:in", "b:in", "b:out", "a:out"}; !reflect.DeepEqual(order, want) {
		t.Fatalf("user middleware order = %v, want %v", order, want)
	}
}

func TestChain_UserMiddlewarePanicIsRecovered(t *testing.T) {
	producer := &dispatchProducer{}
	const marker = "middleware panic marker"
	client, err := New(context.Background(), testClientConfig(t),
		WithDriver(&dispatchDriver{conn: &dispatchConn{producer: producer}}),
		WithMiddleware(func(next Handler) Handler {
			return HandlerFunc(func(context.Context, *Event) error {
				panic(marker + strings.Repeat("x", 16<<10))
			})
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close(context.Background()) }()

	runner, err := client.Subscribe(context.Background(), Subscription{
		Name:   "orders",
		Topics: []string{"orders.created"},
		Handlers: map[string]Handler{
			"orders.created": HandlerFunc(func(context.Context, *Event) error { return nil }),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	envelope := Envelope{SpecVersion: "1.0", ID: "evt-middleware-panic", Source: "/test/orders", Type: "orders.created", Attempt: 1}
	headers, err := envelope.EncodeHeaders(CoreMaxHeaderBytes)
	if err != nil {
		t.Fatal(err)
	}
	settler := &dispatchSettler{}
	if !dispatchMessage(runner, context.Background(), driver.InboundMessage{
		Destination: "orders",
		Headers:     headerSlice(headers),
		Body:        []byte(`{}`),
		Settle:      settler,
	}, &Envelope{}, new(bool), &deliveryState{}) {
		t.Fatal("panicking middleware message was not settled")
	}
	if !settler.acked {
		t.Fatal("panicking middleware message was not acked after DLQ publish")
	}
	if len(producer.messages) != 1 || headerValue(producer.messages[0].Headers, "brokerkitdeathreason") != ReasonPanic.String() {
		t.Fatalf("DLQ messages = %#v, want one panic message", producer.messages)
	}
	deathError := headerValue(producer.messages[0].Headers, "brokerkitdeatherror")
	if !strings.HasPrefix(deathError, "handler panic: "+marker) || len(deathError) > 4<<10 {
		t.Fatalf("panic error header = %q, want marker prefix and <= 4 KiB", deathError)
	}
}

var errRawMiddleware = errors.New("raw handler error")

func traceMiddleware(name string, order *[]string, classify func(error) error) Middleware {
	return func(next Handler) Handler {
		return HandlerFunc(func(ctx context.Context, event *Event) error {
			*order = append(*order, name+":in")
			err := next.Handle(ctx, event)
			if classify != nil {
				err = classify(err)
			}
			*order = append(*order, name+":out")
			return err
		})
	}
}

func TestReturnedLeftoverReleasesBudget(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	client, err := New(context.Background(), testClientConfig(t),
		WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}}}), withClock(fake))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner := &Runner{
		client: client, asyncGroup: new(sync.WaitGroup),
		subscription: Subscription{Name: "returned-leftover", Concurrency: 2, HandlerTimeout: time.Minute},
	}
	t.Cleanup(func() { runner.asyncGroup.Wait() })
	abandon := func() chan struct{} {
		t.Helper()
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		result := make(chan handlerResult, 1)
		go func() {
			result <- invokeHandler(runner, context.Background(), HandlerFunc(func(context.Context, *Event) error {
				<-release
				return nil
			}), &Event{}, "", 0)
		}()
		fake.BlockUntil(1)
		fake.Advance(2 * time.Minute)
		fake.BlockUntil(1)
		fake.Advance(2 * time.Minute)
		select {
		case got := <-result:
			if !got.stuck {
				t.Fatalf("abandon result = %#v", got)
			}
		case <-oneSecondTimer(t).C:
			t.Fatal("handler was not abandoned")
		}
		return release
	}
	first := abandon()
	first <- struct{}{}
	// Joining only the released invocation establishes completion without
	// polling the private counter or introducing a production test hook.
	runner.asyncGroup.Wait()
	abandon()
	handled := false
	result := invokeHandler(runner, context.Background(), HandlerFunc(func(context.Context, *Event) error {
		handled = true
		return nil
	}), &Event{}, "", 0)
	if !handled || result.stuck || result.err != nil {
		t.Fatalf("returned leftover did not restore budget: handled=%v result=%#v", handled, result)
	}
	abandon()
	handled = false
	result = invokeHandler(runner, context.Background(), HandlerFunc(func(context.Context, *Event) error {
		handled = true
		return nil
	}), &Event{}, "", 0)
	if handled || !result.stuck {
		t.Fatalf("exhausted budget admitted another handler: handled=%v result=%#v", handled, result)
	}
}
