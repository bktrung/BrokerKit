package brokerkittest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
)

func TestConsumeFanoutPerSubscription(t *testing.T) {
	for _, strict := range []bool{false, true} {
		name := "native"
		var options []brokerkit.Option
		if strict {
			name = "strict"
			options = append(options, brokerkit.WithStrictPortability())
		}
		t.Run("consume/fanout_per_subscription/"+name, func(t *testing.T) {
			c := NewClient(t, append(options, quietLogger())...)
			ctx, cancel := context.WithCancel(context.Background())
			firstHandled := make(chan struct{})
			secondHandled := make(chan struct{})
			first, err := c.Subscribe(ctx, brokerkit.Subscription{
				Name:        "orders-worker",
				Topics:      []string{"orders.created"},
				Concurrency: 1,
				Prefetch:    1,
				Priorities:  []brokerkit.Priority{brokerkit.PriorityMedium},
				Retry:       brokerkit.RetryConfig{MaxAttempts: 1},
				Handlers: map[string]brokerkit.Handler{
					"orders.created.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
						close(firstHandled)
						return nil
					}),
				},
			})
			require.NoError(t, err)
			second, err := c.Subscribe(ctx, brokerkit.Subscription{
				Name:        "billing-worker",
				Topics:      []string{"orders.created"},
				Concurrency: 1,
				Prefetch:    1,
				Priorities:  []brokerkit.Priority{brokerkit.PriorityMedium},
				Retry:       brokerkit.RetryConfig{MaxAttempts: 1},
				Handlers: map[string]brokerkit.Handler{
					"orders.created.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
						close(secondHandled)
						return nil
					}),
				},
			})
			require.NoError(t, err)

			firstDone := make(chan struct{})
			secondDone := make(chan struct{})
			go func() {
				defer close(firstDone)
				_ = first.Run(ctx)
			}()
			go func() {
				defer close(secondDone)
				_ = second.Run(ctx)
			}()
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
