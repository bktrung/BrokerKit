package brokerkitotel_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	metricdata "go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/brokerkitotel"
	"github.com/bktrung/brokerkit/drivers/inmem"
)

func ExampleNew() {
	ctx := context.Background()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	observer, err := brokerkitotel.New(brokerkitotel.WithMeterProvider(provider))
	if err != nil {
		panic(err)
	}

	client, err := brokerkit.New(ctx, brokerkit.Config{
		Env:     "example",
		Service: "godoc",
		Broker:  brokerkit.BrokerConfig{Driver: "inmem"},
		Topology: brokerkit.TopologyConfig{
			AutoCreate: true,
		},
	},
		brokerkit.WithDriver(inmem.New()),
		brokerkit.WithPublishTopics("events.created"),
		brokerkit.WithObserver(observer),
		brokerkit.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	)
	if err != nil {
		panic(err)
	}
	if _, err := client.Publisher().Publish(ctx, "events.created.v1", struct {
		Message string `json:"message"`
	}{Message: "hello"}); err != nil {
		panic(err)
	}

	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		panic(err)
	}
	names := make([]string, 0)
	for _, scope := range data.ScopeMetrics {
		for _, metric := range scope.Metrics {
			names = append(names, metric.Name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		fmt.Println(name)
	}

	closeCtx, cancelClose := context.WithTimeout(context.Background(), time.Second)
	defer cancelClose()
	if err := client.Close(closeCtx); err != nil {
		panic(err)
	}

	// Output:
	// messaging.client.operation.duration
	// messaging.client.sent.messages
}
