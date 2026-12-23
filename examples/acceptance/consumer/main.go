// Package main runs the acceptance consumer service.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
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

	service := envString("BROKERKIT_ACCEPTANCE_CONSUMER_SERVICE", "acceptance-consumer")
	topic := envString("BROKERKIT_ACCEPTANCE_TOPIC", "acceptance.message")
	subscription := envString("BROKERKIT_ACCEPTANCE_SUBSCRIPTION", "acceptance-consumer")
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	var handled atomic.Int64
	var retried atomic.Int64
	var deadLettered atomic.Int64

	cfg := serviceConfig(service)
	driverOption, err := configuredDriverOption(cfg)
	if err != nil {
		fmt.Printf("CONSUMER_START_ERROR error=%v\n", err)
		return
	}
	client, err := brokerkit.New(ctx, cfg,
		driverOption,
		brokerkit.WithCodec(codec.JSON{}),
		brokerkit.WithTopology(brokerkit.TopologyDeclare),
		brokerkit.WithLogger(logger),
	)
	if err != nil {
		fmt.Printf("CONSUMER_START_ERROR error=%v\n", err)
		return
	}
	limits := client.Limits()
	logger.Info("consumer limits", "driver", limits.Driver, "broker", limits.Broker, "features", limits.Features)
	// The slog line is the operator-facing form; the harness reads this one. An
	// encode failure is not fatal: the app keeps consuming, and the harness
	// reports the missing line.
	if encodedLimits, encodeErr := json.Marshal(limitsReportOf(limits)); encodeErr != nil {
		fmt.Printf("LIMITS_ERROR error=%v\n", encodeErr)
	} else {
		fmt.Printf("LIMITS %s\n", encodedLimits)
	}

	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name:            subscription,
		Topics:          []string{topic},
		Concurrency:     1,
		Prefetch:        16,
		Priorities:      []brokerkit.Priority{brokerkit.PriorityHigh, brokerkit.PriorityMedium, brokerkit.PriorityLow},
		Retry:           brokerkit.RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{500 * time.Millisecond}},
		HandlerTimeout:  2 * time.Second,
		UnmatchedPolicy: brokerkit.DeadLetter,
		OnDeadLetter: func(_ context.Context, dead brokerkit.DeadLettered) {
			deadLettered.Add(1)
			var deadBody message
			_ = json.Unmarshal(dead.Body, &deadBody)
			fmt.Printf("DEAD_LETTER id=%s key=%s sequence=%d reason=%s attempt=%d destination=%s error=%v\n",
				dead.Envelope.ID, dead.Envelope.IdempotencyKey, deadBody.Sequence, dead.Reason, dead.Attempt, dead.Destination, dead.LastErr)
		},
		Handlers: map[string]brokerkit.Handler{
			eventType: brokerkit.HandlerFunc(func(_ context.Context, event *brokerkit.Event) error {
				var payload message
				if decodeErr := event.Decode(&payload); decodeErr != nil {
					return brokerkit.Terminal(decodeErr)
				}
				switch payload.Outcome {
				case "retry":
					if event.Attempt() == 1 {
						fmt.Printf("RETRY id=%s sequence=%d attempt=%d\n", event.ID(), payload.Sequence, event.Attempt())
						return errors.New("planned transient failure")
					}
					retried.Add(1)
				case "dead":
					return brokerkit.Terminal(errors.New("planned permanent failure"))
				}
				handled.Add(1)
				fmt.Printf("HANDLED id=%s key=%s sequence=%d attempt=%d destination=%s\n",
					event.ID(), event.IdempotencyKey(), payload.Sequence, event.Attempt(), topic)
				return nil
			}),
		},
	})
	if err != nil {
		fmt.Printf("CONSUMER_SUBSCRIBE_ERROR error=%v\n", err)
		_ = client.Close(context.Background())
		return
	}

	// The driver-flip harness reads this line and then waits for the subscription
	// itself: this prints when Subscribe returns, and the destinations are
	// created later, at the top of the runner's loop. A publish that arrives in
	// between is refused with ErrDestinationMissing on a broker that fans out at
	// publish time rather than held for the subscriber that is about to appear.
	fmt.Printf("CONSUMER_READY driver=%s topic=%s subscription=%s\n", cfg.Broker.Driver, topic, subscription)

	runErr := make(chan error, 1)
	go func() { runErr <- runner.Run(ctx) }()
	<-ctx.Done()

	closeCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	closeErr := client.Close(closeCtx)
	if err := <-runErr; err != nil && !errors.Is(err, context.Canceled) {
		fmt.Printf("CONSUMER_RUN_ERROR error=%v\n", err)
	}
	fmt.Printf("CONSUMER_SUMMARY handled=%d retried=%d dead_lettered=%d\n", handled.Load(), retried.Load(), deadLettered.Load())
	fmt.Printf("CONSUMER_CLOSE error=%v\n", closeErr)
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

// limitsReport is the machine-readable form of Client.Limits() that the
// driver-flip harness compares between two driver runs. The slog line above it
// stays because it is the operator-facing form.
type limitsReport struct {
	Driver   string          `json:"driver"`
	Broker   string          `json:"broker"`
	Features []featureReport `json:"features"`
}

type featureReport struct {
	Feature string `json:"feature"`
	Mode    string `json:"mode"`
	Detail  string `json:"detail,omitempty"`
}

func limitsReportOf(limits brokerkit.Limits) limitsReport {
	report := limitsReport{Driver: limits.Driver, Broker: limits.Broker}
	for _, status := range limits.Features {
		report.Features = append(report.Features, featureReport{
			Feature: status.Feature,
			Mode:    featureModeName(status.Mode),
			Detail:  status.Detail,
		})
	}
	return report
}

// featureModeName names a FeatureMode for the machine-readable report. It is
// local because the core's equivalent is unexported.
func featureModeName(mode brokerkit.FeatureMode) string {
	switch mode {
	case brokerkit.FeatureNative:
		return "native"
	case brokerkit.FeatureEmulated:
		return "emulated"
	default:
		return "unavailable"
	}
}
