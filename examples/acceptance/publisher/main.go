// Package main runs the acceptance publisher service.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/codec"
	"github.com/bktrung/brokerkit/drivers/kafka"
	"github.com/bktrung/brokerkit/drivers/rabbitmq"
)

const eventType = "acceptance.message.v1"

type message struct {
	Sequence int    `json:"sequence"`
	Outcome  string `json:"outcome"`
	Text     string `json:"text"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	service := envString("BROKERKIT_ACCEPTANCE_PUBLISHER_SERVICE", "acceptance-publisher")
	topic := envString("BROKERKIT_ACCEPTANCE_TOPIC", "acceptance.message")
	count := envInt("BROKERKIT_ACCEPTANCE_COUNT", 10)
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	cfg := serviceConfig(service)
	driverOption, err := configuredDriverOption(cfg)
	if err != nil {
		fmt.Printf("PUBLISHER_START_ERROR error=%v\n", err)
		return
	}

	client, err := brokerkit.New(ctx, cfg,
		driverOption,
		brokerkit.WithCodec(codec.JSON{}),
		brokerkit.WithTopology(brokerkit.TopologyDeclare),
		brokerkit.WithPublishTopics(topic),
		brokerkit.WithLogger(logger),
	)
	if err != nil {
		fmt.Printf("PUBLISHER_START_ERROR error=%v\n", err)
		return
	}

	published := 0
	for sequence := 1; sequence <= count; sequence++ {
		if ctx.Err() != nil {
			break
		}

		outcome := "handled"
		switch sequence {
		case 4:
			outcome = "retry"
		case 5:
			outcome = "dead"
		}
		payload := message{Sequence: sequence, Outcome: outcome, Text: fmt.Sprintf("acceptance-%03d", sequence)}
		id, publishErr := client.Publisher().Publish(ctx, eventType, payload,
			brokerkit.WithTopic(topic),
			brokerkit.WithSubject(payload.Text),
			brokerkit.WithKey(payload.Text),
			brokerkit.WithIdempotencyKey(payload.Text),
		)
		if publishErr != nil {
			fmt.Printf("PUBLISH_ERROR sequence=%d error=%v\n", sequence, publishErr)
		} else {
			published++
			fmt.Printf("PUBLISH_OK sequence=%d id=%s\n", sequence, id)
		}
	}

	fmt.Printf("PUBLISH_SUMMARY published=%d requested=%d\n", published, count)
	<-ctx.Done()

	closeCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	closeErr := client.Close(closeCtx)
	fmt.Printf("PUBLISHER_CLOSE error=%v\n", closeErr)
}

func serviceConfig(service string) brokerkit.Config {
	driverName := envString("BROKERKIT_ACCEPTANCE_DRIVER", "rabbitmq")
	return brokerkit.Config{
		Env:     envString("BROKERKIT_ACCEPTANCE_ENV", "acceptance"),
		Service: service,
		Broker: brokerkit.BrokerConfig{
			Driver:          driverName,
			Endpoints:       []string{envString("BROKERKIT_ACCEPTANCE_ENDPOINT", defaultEndpoint(driverName))},
			ConnectTimeout:  5 * time.Second,
			DefaultPrefetch: 16,
		},
		Topology: brokerkit.TopologyConfig{
			Policy:     brokerkit.TopologyDeclare,
			Priorities: []brokerkit.Priority{brokerkit.PriorityHigh, brokerkit.PriorityMedium, brokerkit.PriorityLow},
		},
		Codec: brokerkit.CodecConfig{
			Default:        "json",
			MaxHeaderBytes: 8192,
			MaxBodyBytes:   1 << 20,
		},
		Lifecycle: brokerkit.LifecycleConfig{
			DrainTimeout: 10 * time.Second,
			HandlerGrace: 1 * time.Second,
			CloseTimeout: 5 * time.Second,
		},
	}
}

func configuredDriverOption(cfg brokerkit.Config) (brokerkit.Option, error) {
	switch cfg.Broker.Driver {
	case "kafka":
		return brokerkit.WithDriver(kafka.Driver{}), nil
	case "rabbitmq":
		return brokerkit.WithDriver(rabbitmq.Driver{}), nil
	default:
		return nil, fmt.Errorf("unsupported acceptance driver %q", cfg.Broker.Driver)
	}
}

func defaultEndpoint(driverName string) string {
	if driverName == "kafka" {
		return "localhost:19092"
	}
	return "amqp://guest:guest@localhost:5672/"
}

func envString(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func envInt(key string, fallback int) int {
	value, err := strconv.Atoi(envString(key, strconv.Itoa(fallback)))
	if err != nil || value < 1 {
		return fallback
	}
	return value
}
