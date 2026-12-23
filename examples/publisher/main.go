// Package main runs the RabbitMQ publisher quickstart service.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/drivers/rabbitmq"
)

const publisherTopic = "quickstart.message"

type publisherPayload struct {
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
	waitForConsumer := flag.Bool("wait", false, "wait for Enter before publishing")
	flag.Parse()

	ctx, stop := signalContext()
	defer stop()
	cfg, err := brokerkit.LoadConfig(*configPath)
	if err != nil {
		return err
	}
	client, err := brokerkit.New(ctx, cfg,
		// The driver is selected in main so the service code only uses the SDK API.
		brokerkit.WithDriver(rabbitmq.Driver{}),
		brokerkit.WithPublishTopics(publisherTopic),
	)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		runErr = errors.Join(runErr, client.Close(closeCtx))
	}()

	if *waitForConsumer {
		fmt.Println("publisher ready; press Enter after the consumer is ready")
		if err := waitForEnter(ctx); err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return fmt.Errorf("wait for publish: %w", err)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil
	}
	id, err := client.Publisher().Publish(ctx, "quickstart.message.v1", publisherPayload{Message: "hello from publisher"})
	if err != nil {
		return fmt.Errorf("publish: %w", err)
	}
	fmt.Printf("published message id=%s\n", id)
	return nil
}

func signalContext() (context.Context, context.CancelFunc) {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	return ctx, cancel
}

func waitForEnter(ctx context.Context) error {
	result := make(chan error, 1)
	go func() {
		_, err := bufio.NewReader(os.Stdin).ReadString('\n')
		if errors.Is(err, io.EOF) {
			err = nil
		}
		result <- err
	}()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
