package brokerkit

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/codec"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestBuildHandlerChainRecoversPanicDirectly(t *testing.T) {
	t.Parallel()
	err := buildHandlerChain(nil, HandlerFunc(func(context.Context, *Event) error {
		panic("direct chain panic")
	})).Handle(context.Background(), &Event{})
	var panicErr *handlerPanicError
	require.ErrorAs(t, err, &panicErr)
	require.ErrorContains(t, panicErr, "direct chain panic")
}

func TestTypedPassesDecodedPayloadAndEvent(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
	}
	event := &Event{envelope: Envelope{ID: "evt-typed", Attempt: 2}, raw: []byte(`{"name":"Ada"}`), codec: codec.JSON{}}
	var gotEvent *Event
	var gotPayload payload
	require.NoError(t, Typed(func(_ context.Context, ev *Event, p payload) error {
		gotEvent, gotPayload = ev, p
		return nil
	}).Handle(context.Background(), event))
	require.Same(t, event, gotEvent)
	require.Equal(t, "Ada", gotPayload.Name)
}

func dispatchHandlerTestMessage(t *testing.T, id string, body []byte, handler Handler, opts ...Option) (*dispatchProducer, *dispatchSettler) {
	t.Helper()
	producer := &dispatchProducer{}
	client, err := New(context.Background(), testClientConfig(t), append([]Option{WithDriver(&dispatchDriver{conn: &dispatchConn{producer: producer}})}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner, err := client.Subscribe(context.Background(), Subscription{
		Name: "orders", Topics: []string{"orders.created"},
		Handlers: map[string]Handler{"orders.created": handler},
	})
	require.NoError(t, err)
	headers, err := (Envelope{SpecVersion: "1.0", ID: id, Source: "/test/orders", Type: "orders.created", Attempt: 1}).EncodeHeaders(CoreMaxHeaderBytes)
	require.NoError(t, err)
	settler := &dispatchSettler{}
	require.True(t, dispatchMessage(runner, context.Background(), driver.InboundMessage{Destination: "orders", Headers: headerSlice(headers), Body: body, Settle: settler}, &Envelope{}, new(bool), &deliveryState{}))
	return producer, settler
}

func TestHandlerChainTerminalAndMiddlewareCases(t *testing.T) {
	t.Run("typed_decode_failure_terminal_on_first_attempt", func(t *testing.T) {
		handled := false
		p, s := dispatchHandlerTestMessage(t, "evt-invalid-payload", []byte(`{"name":`), Typed(func(context.Context, *Event, struct {
			Name string `json:"name"`
		},
		) error {
			handled = true
			return nil
		}))
		require.False(t, handled)
		require.True(t, s.acked && !s.nacked)
		require.Len(t, p.messages, 1)
		require.Equal(t, ReasonTerminal.String(), headerValue(p.messages[0].Headers, "brokerkitdeathreason"))
		require.Equal(t, "1", headerValue(p.messages[0].Headers, "brokerkitattempt"))
	})

	t.Run("user_middleware_order_preserved", func(t *testing.T) {
		rawErr := errors.New("raw handler error")
		var order []string
		sawRaw := false
		trace := func(name string, classify func(error) error) Middleware {
			return func(next Handler) Handler {
				return HandlerFunc(func(ctx context.Context, ev *Event) error {
					order = append(order, name+":in")
					err := next.Handle(ctx, ev)
					if classify != nil {
						err = classify(err)
					}
					order = append(order, name+":out")
					return err
				})
			}
		}
		p, s := dispatchHandlerTestMessage(t, "evt-middleware", []byte(`{}`),
			HandlerFunc(func(context.Context, *Event) error { return rawErr }),
			WithMiddleware(trace("a", nil)),
			WithMiddleware(trace("b", func(err error) error { sawRaw = errors.Is(err, rawErr); return Terminal(err) })),
		)
		require.True(t, s.acked)
		require.Len(t, p.messages, 1)
		require.Equal(t, ReasonTerminal.String(), headerValue(p.messages[0].Headers, "brokerkitdeathreason"))
		require.True(t, sawRaw)
		require.Equal(t, []string{"a:in", "b:in", "b:out", "a:out"}, order)
	})

	t.Run("user_middleware_panic_recovered", func(t *testing.T) {
		const marker = "middleware panic marker"
		p, s := dispatchHandlerTestMessage(t, "evt-middleware-panic", []byte(`{}`),
			HandlerFunc(func(context.Context, *Event) error { return nil }),
			WithMiddleware(func(Handler) Handler {
				return HandlerFunc(func(context.Context, *Event) error { panic(marker + strings.Repeat("x", 16<<10)) })
			}),
		)
		require.True(t, s.acked)
		require.Len(t, p.messages, 1)
		require.Equal(t, ReasonPanic.String(), headerValue(p.messages[0].Headers, "brokerkitdeathreason"))
		deathErr := headerValue(p.messages[0].Headers, "brokerkitdeatherror")
		require.True(t, strings.HasPrefix(deathErr, "handler panic: "+marker) && len(deathErr) <= 4<<10)
	})
}

func TestReturnedLeftoverReleasesBudget(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	client, err := New(context.Background(), testClientConfig(t), WithDriver(&dispatchDriver{conn: &dispatchConn{producer: &dispatchProducer{}}}), withClock(fake))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner := &Runner{client: client, subscription: Subscription{Name: "returned-leftover", Concurrency: 2, HandlerTimeout: time.Minute}}
	t.Cleanup(func() { runner.asyncGroup.Wait() })
	abandon := func() chan struct{} {
		t.Helper()
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		res := make(chan handlerResult, 1)
		go func() {
			res <- invokeHandler(runner, context.Background(), HandlerFunc(func(context.Context, *Event) error { <-release; return nil }), &Event{}, "", 0)
		}()
		fake.BlockUntil(1)
		fake.Advance(2 * time.Minute)
		fake.BlockUntil(1)
		fake.Advance(2 * time.Minute)
		require.True(t, waitCh(t, res, time.Second, "handler abandon").stuck)
		return release
	}
	first := abandon()
	first <- struct{}{}
	// Joining the released invocation proves it has returned its budget, without polling a private
	// counter.
	runner.asyncGroup.Wait()
	abandon()
	handled := false
	res := invokeHandler(runner, context.Background(), HandlerFunc(func(context.Context, *Event) error { handled = true; return nil }), &Event{}, "", 0)
	require.True(t, handled && !res.stuck && res.err == nil)
	abandon()
	handled = false
	res = invokeHandler(runner, context.Background(), HandlerFunc(func(context.Context, *Event) error { handled = true; return nil }), &Event{}, "", 0)
	require.True(t, !handled && res.stuck)
}
