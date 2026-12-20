package brokerkittest

import (
	"context"
	"testing"

	"github.com/bktrung/brokerkit"
)

func TestConsumeFanoutPerSubscription(t *testing.T) {
	for _, strict := range []bool{false, true} {
		name := "native"
		opts := []brokerkit.Option{quietLogger()}
		if strict {
			name = "strict"
			opts = append(opts, brokerkit.WithStrictPortability())
		}
		t.Run("consume/fanout_per_subscription/"+name, func(t *testing.T) {
			c := NewClient(t, opts...)
			ctx, cancel := context.WithCancel(context.Background())
			firstHandled, secondHandled := make(chan struct{}), make(chan struct{})
			firstDone := subscribeAndRun(t, ctx, c, testSub("orders-worker", "orders.created", "orders.created.v1", func(context.Context, *brokerkit.Event) error {
				close(firstHandled)
				return nil
			}))
			secondDone := subscribeAndRun(t, ctx, c, testSub("billing-worker", "orders.created", "orders.created.v1", func(context.Context, *brokerkit.Event) error {
				close(secondHandled)
				return nil
			}))
			defer func() {
				cancel()
				waitFor(t, firstDone, "first runner did not stop")
				waitFor(t, secondDone, "second runner did not stop")
			}()
			c.Deliver(t, "orders.created.v1", map[string]string{"id": "order-1"})
			waitFor(t, firstHandled, "first subscription did not receive the message")
			waitFor(t, secondHandled, "second subscription did not receive the message")
		})
	}
}
