package testkit

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
)

// TestCancellingRunCancelsHandlersWithoutGrace pins the hard stop: cancelling Run's context
// ends a running handler's context without waiting for HandlerGrace. The grace is five
// seconds on a fake clock this test never advances, so a stop that honored it would block.
// Runner.Drain is the graceful stop.
func TestCancellingRunCancelsHandlersWithoutGrace(t *testing.T) {
	c := NewClient(t, quietLogger())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handlerStarted, handlerCanceled := make(chan struct{}), make(chan struct{})
	var startedOnce, canceledOnce sync.Once
	runner, err := c.Subscribe(ctx, testSub("orders", "orders.created", "orders.created.v1", func(handlerCtx context.Context, _ *brokerkit.Event) error {
		startedOnce.Do(func() { close(handlerStarted) })
		<-handlerCtx.Done()
		canceledOnce.Do(func() { close(handlerCanceled) })
		return handlerCtx.Err()
	}))
	require.NoError(t, err)

	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()

	c.Deliver(t, "orders.created.v1", map[string]string{"id": "order-1"})
	waitFor(t, handlerStarted, "handler did not start")

	cancel()
	waitFor(t, handlerCanceled, "handler context was not cancelled after Run's context was cancelled")

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-runDone:
	case <-timer.C:
		t.Fatal("runner did not stop after its context was cancelled")
	}
}
