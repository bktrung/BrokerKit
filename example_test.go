package brokerkit_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/bktrung/brokerkit"
	//nolint:depguard // the example runs the client on the in-memory driver, which needs no broker.
	"github.com/bktrung/brokerkit/drivers/inmem"
)

func Example() {
	ctx := context.Background()
	client, err := brokerkit.New(ctx, brokerkit.Config{
		Env:     "example",
		Service: "godoc",
		Broker:  brokerkit.BrokerConfig{Driver: "inmem"},
		Topology: brokerkit.TopologyConfig{
			Policy: brokerkit.TopologyDeclare,
		},
	},
		brokerkit.WithDriver(inmem.New()),
		brokerkit.WithPublishTopics("events.created"),
		brokerkit.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	)
	if err != nil {
		panic(err)
	}

	handled := make(chan struct{})
	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name:           "example-consumer",
		Topics:         []string{"events.created"},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Second,
		Handlers: map[string]brokerkit.Handler{
			"events.created.v1": brokerkit.HandlerFunc(func(_ context.Context, event *brokerkit.Event) error {
				fmt.Println(string(event.Raw()))
				close(handled)
				return nil
			}),
		},
	})
	if err != nil {
		panic(err)
	}

	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()
	if _, err := client.Publisher().Publish(ctx, "events.created.v1", struct {
		Message string `json:"message"`
	}{Message: "hello"}); err != nil {
		panic(err)
	}

	<-handled
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), time.Second)
	defer cancelDrain()
	if err := runner.Drain(drainCtx); err != nil {
		panic(err)
	}
	if err := <-runDone; err != nil {
		panic(err)
	}

	closeCtx, cancelClose := context.WithTimeout(context.Background(), time.Second)
	defer cancelClose()
	if err := client.Close(closeCtx); err != nil {
		panic(err)
	}

	// Output: {"message":"hello"}
}
