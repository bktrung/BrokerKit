// Package main runs the RabbitMQ consumer quickstart service.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/brokerkitotel"
	"github.com/bktrung/brokerkit/drivers/rabbitmq"

	//nolint:depguard // application-owned providers are configured in this composition root.
	"go.opentelemetry.io/otel/propagation"
	//nolint:depguard // application-owned providers are configured in this composition root.
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	//nolint:depguard // application-owned providers are configured in this composition root.
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const subscriptionName = "quickstart"

type consumerPayload struct {
	Message string `json:"message"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() (runErr error) {
	configPath := flag.String("config", "examples/config.yaml", "path to the BrokerKit YAML configuration")
	readyAddr := flag.String("ready-addr", ":8081", "address for the /readyz and /healthz probes")
	flag.Parse()

	ctx := context.Background()
	cfg, err := brokerkit.LoadConfig(*configPath)
	if err != nil {
		return err
	}
	// Exporters attach through these application-owned provider options:
	// sdkmetric.WithReader and sdktrace.WithBatcher.
	meterProvider := sdkmetric.NewMeterProvider()
	tracerProvider := sdktrace.NewTracerProvider()
	defer func() {
		providerCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		runErr = errors.Join(runErr, meterProvider.Shutdown(providerCtx), tracerProvider.Shutdown(providerCtx))
		cancel()
	}()

	observer, err := brokerkitotel.New(
		brokerkitotel.WithMeterProvider(meterProvider),
		brokerkitotel.WithTracerProvider(tracerProvider),
		brokerkitotel.WithPropagator(propagation.TraceContext{}),
	)
	if err != nil {
		return err
	}
	client, err := brokerkit.New(ctx, cfg,
		// The driver is selected in main so the service code only uses the SDK API.
		brokerkit.WithDriver(rabbitmq.Driver{}),
		brokerkit.WithObserver(observer),
	)
	if err != nil {
		return err
	}

	// Shutdown budgets are 5s readiness + 15s drain + 5s close + 2s telemetry flush = 27s,
	// below the pod's terminationGracePeriodSeconds (30s by default).
	// The probe server runs for the life of the process, so /readyz answers
	// while the subscription is still attaching its consumer.
	server := &http.Server{Addr: *readyAddr, Handler: probeHandler(client), ReadHeaderTimeout: 5 * time.Second}
	serverErr := make(chan error, 1)
	go func() {
		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()
	defer func() {
		serverCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = server.Shutdown(serverCtx)
		cancel()
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		runErr = errors.Join(runErr, client.Close(closeCtx))
		cancel()
	}()

	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name: subscriptionName,
		Handlers: map[string]brokerkit.Handler{
			"quickstart.message.v1": brokerkit.HandlerFunc(handleMessage),
			"quickstart.audit.v1":   brokerkit.HandlerFunc(handleAudit),
		},
		OnDeadLetter: func(_ context.Context, message brokerkit.DeadLettered) {
			fmt.Printf("dead-lettered event type=%s reason=%s error=%v\n", message.Envelope.Type, message.Reason, message.LastErr)
		},
	})
	if err != nil {
		return err
	}

	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	// Run declares topology and attaches the consumer after this point, so the
	// subscription is starting here, not yet ready to receive.
	fmt.Println("consumer starting; press Ctrl+C to stop")
	select {
	case err := <-runDone:
		return err
	case err := <-serverErr:
		return fmt.Errorf("readiness server: %w", err)
	case <-signals:
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := server.Shutdown(shutdownCtx); err != nil {
			cancel()
			return fmt.Errorf("readiness shutdown: %w", err)
		}
		cancel()
		drainCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := runner.Drain(drainCtx); err != nil {
			return fmt.Errorf("drain: %w", err)
		}
		fmt.Println("consumer drained cleanly")
		if err := <-runDone; err != nil {
			return err
		}
		return nil
	}
}

// probeHandler serves the two probes a deployment asks of this consumer.
// /healthz is liveness: Client.Health reports a client that still takes work,
// any subscription that stopped, and a client that cannot reach the broker, so
// a liveness probe here restarts the process through a broker outage; a
// deployment that must not restart for a broker it is reconnecting to should
// point liveness at the process's own loop instead. /readyz is readiness:
// Client.Ready reports ready only once every registered subscription's runner
// has admitted a consumer, so a process that has not attached yet, or one
// reconnecting, stays out of the traffic pool.
func probeHandler(client *brokerkit.Client) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", probe(client.Health))
	mux.HandleFunc("/readyz", probe(client.Ready))
	return mux
}

// probe turns a client probe into the handler a deployment calls: 204 when the
// probe reports nil, and 503 carrying the probe's error otherwise, with a
// two-second deadline for the request.
func probe(check func(context.Context) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := check(ctx); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func handleMessage(_ context.Context, event *brokerkit.Event) error {
	var payload consumerPayload
	if err := event.Decode(&payload); err != nil {
		return brokerkit.Terminal(fmt.Errorf("decode message payload: %w", err))
	}
	if payload.Message == "" {
		return brokerkit.Terminal(errors.New("message field is empty"))
	}
	fmt.Printf("handled message: %s\n", payload.Message)
	return nil
}

func handleAudit(_ context.Context, event *brokerkit.Event) error {
	var payload consumerPayload
	if err := event.Decode(&payload); err != nil {
		return brokerkit.Terminal(fmt.Errorf("decode audit payload: %w", err))
	}
	if payload.Message == "" {
		return brokerkit.Terminal(errors.New("audit message field is empty"))
	}
	fmt.Printf("handled audit: %s\n", payload.Message)
	return nil
}
