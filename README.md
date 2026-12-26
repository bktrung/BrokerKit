# BrokerKit - Event-Driven Messaging SDK

[![ci](https://github.com/bktrung/BrokerKit/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/bktrung/BrokerKit/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/bktrung/brokerkit.svg)](https://pkg.go.dev/github.com/bktrung/brokerkit)

BrokerKit is a Go SDK for publishing and consuming events without writing broker code.

**[Documentation](https://bktrung.github.io/BrokerKit/)** · **[Getting started](https://bktrung.github.io/BrokerKit/learn/getting-started)** · **[Quickstart](https://bktrung.github.io/BrokerKit/learn/quickstart)**

<a href="https://bktrung.github.io/BrokerKit/"><img src="docs/public/intro.webp" width="100%" alt="An animation in five parts. You write one handler. BrokerKit acks a message when the handler succeeds, retries it after 1, 5 and 25 seconds when it fails, and dead-letters a message that can never work, with the reason. The same handler runs on the in-memory, RabbitMQ and Kafka drivers. On SIGTERM, accepted messages finish before the service stops."></a>

<sub>Click the picture to open the documentation, where you can pause this animation and jump between its parts.</sub>

An HTTP handler never reads a request off a socket; `net/http` does that for it. BrokerKit does the same job
for message brokers. The RabbitMQ and Kafka client libraries hand you raw deliveries and leave the
hard parts to you: when to ack, how to retry after a delay, where a message that keeps failing goes,
and how to shut down without dropping what is in flight. BrokerKit solves those once, the same way on every
supported broker.

A service author writes handlers and event structs. BrokerKit handles envelope construction, delivery
guarantees, acknowledgement, retry delays, dead-letter routing, poison-message, priorities,
zero-loss shutdown, and observability. The message broker is a pluggable
driver, swapped by configuration.

## Install

```sh
go get github.com/bktrung/brokerkit
```

BrokerKit requires Go 1.27 or newer. The drivers are tested against RabbitMQ 4.3.4 and Kafka 4.2.1.

## Example

This complete program publishes an event and handles it. It uses the in-memory driver, so it needs no
broker:

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/drivers/inmem"
)

type OrderPlaced struct {
	OrderID string `json:"orderId"`
}

func main() {
	ctx := context.Background()
	client, err := brokerkit.New(ctx, brokerkit.Config{
		Env:      "dev",
		Service:  "orders",
		Broker:   brokerkit.BrokerConfig{Driver: "inmem"},
		Topology: brokerkit.TopologyConfig{Policy: brokerkit.TopologyDeclare},
	}, brokerkit.WithDriver(inmem.New()), brokerkit.WithPublishTopics("orders.placed"))
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close(ctx)

	handled := make(chan struct{})
	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name:   "billing",
		Topics: []string{"orders.placed"},
		Handlers: map[string]brokerkit.Handler{
			"orders.placed.v1": brokerkit.HandlerFunc(func(_ context.Context, event *brokerkit.Event) error {
				var order OrderPlaced
				if err := event.Decode(&order); err != nil {
					return err
				}
				fmt.Println("billing order", order.OrderID)
				close(handled)
				return nil // nil acks; an error retries, then dead-letters
			}),
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	go func() {
		if err := runner.Run(ctx); err != nil {
			log.Fatal(err)
		}
	}()
	if _, err := client.Publisher().Publish(ctx, "orders.placed.v1", OrderPlaced{OrderID: "42"}); err != nil {
		log.Fatal(err)
	}
	<-handled
	if err := runner.Drain(ctx); err != nil { // finish accepted work, then stop
		log.Fatal(err)
	}
}
```

It prints `billing order 42`. To use RabbitMQ or Kafka, change the driver and the configuration; the
handler stays the same. See [Getting started](https://bktrung.github.io/BrokerKit/learn/getting-started), or run the
[RabbitMQ quickstart](#quickstart-with-rabbitmq) below.

## Guarantees

These are the guarantees BrokerKit owes a service author. Each of these is testable. The GitHub Actions workflow in
[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs every gate and both broker-backed suites on
each push to `main` and each pull request, through the same [Makefile](Makefile) targets you run locally.

<!-- #region guarantees -->
- **At-least-once delivery, with a stable message identity.** Transport redelivers during failures
  and rolling restarts - that is the guarantee, not a bug. BrokerKit generates an event id, uses it as the
  idempotency key by default, and preserves that key across every retry, dead-letter and
  redelivery copy of the same message. BrokerKit does not deduplicate handler effects and keeps no store of
  seen keys: a service reads `Event.IdempotencyKey()` and makes its own effect safe to apply twice.
- **Zero-loss graceful shutdown.** On a rolling restart or `SIGTERM`, a drain finishes the messages
  already accepted within the configured time limits. A message that cannot finish in time is not
  dropped; the broker delivers it again, and `Drain` returns an error.
- **Automatic retry to a dead-letter queue.** Retryable failures move through retry steps with
  growing delays; exhausted or terminal failures dead-letter with a recorded death reason and error. That
  holds for every entry BrokerKit itself writes. The broker's own dead-letter queue is a separate destination,
  reached only when the broker's own delivery limit kills a message BrokerKit never routed, and its entries
  carry no BrokerKit death reason by construction - a non-zero depth there is the alert, not the norm.
- **Starvation-free priority handling.** Every priority keeps a weighted share of the workers, and
  an overdue low-priority lane can jump the queue under sustained high-priority load. BrokerKit does not
  promise a maximum wait.
- **Poison-message safety, with explicit loss exceptions.** Decode failures and handler panics go through dead-letter containment rather than retrying forever or taking down the process. BrokerKit acknowledges without retaining a copy when a poison message has no dead-letter route, the broker refuses the dead-letter copy as too large, or its headers cannot be encoded.
- **Ordered execution, where declared.** A subscription requesting per-key ordering serializes
  equal-key handlers in the order their messages arrive. Later messages can run before a delayed
  retry; BrokerKit does not promise publish order across priorities or global ordering across
  partitions or queues.
- **Non-leaking abstraction.** No broker-specific concept is visible in the handler-facing API.
  Broker differences may appear in configuration; they never appear in business code.
- **Capability declaration, no silent degradation.** BrokerKit declares its limits under the connected
  driver at runtime (`Client.Limits()`) and fails or degrades explicitly and observably when a
  requested feature is unavailable under that driver.
- **Broker agnostic.** The core depends on the `driver` port, not a broker client. Concrete drivers
  are selected by the application and import-boundary linting is enforced by `make verify-agnostic`.
<!-- #endregion guarantees -->

For poison-message loss, see [exceptions and prevention](https://bktrung.github.io/BrokerKit/advanced-topics/failure-handling#follow-a-failed-delivery), the `otelkit` [`brokerkit.messaging.poison_dropped` counter](https://bktrung.github.io/BrokerKit/advanced-topics/observability#opentelemetry-metrics), and its [drop alert](https://bktrung.github.io/BrokerKit/advanced-topics/alerts#poison-messages-dropped-without-a-retained-copy).

## Observability

Attach `otelkit` with one `brokerkit.WithObserver` option for standard OpenTelemetry
metrics without adding instrumentation to handlers. The adapter uses an
application-owned `MeterProvider` and records publish, receive, process,
ack, retry, dead-letter, backlog, and scheduler metrics. It is safe for
concurrent calls and uses BrokerKit event timestamps. See the [observability
guide](https://bktrung.github.io/BrokerKit/advanced-topics/observability) for the adapter contract, metric
attributes, enqueue-time sources, and broker settings.

## Quickstart with RabbitMQ

This repository includes two separate services that use the public SDK API against the local
RabbitMQ fixture. The [compose fixture](docker/docker-compose.yml) also defines Kafka for driver
tests and acceptance runs. The services share `examples/config.yaml`;
change the broker endpoint there when using a real broker. The development config sets
`topology.policy: declare` so the publisher can declare its entry point. Production should
provision topology separately and leave auto-creation disabled.

The fixture's RabbitMQ image includes the management plugin. The consumer's subscription path
requires that plugin's HTTP API: it reads bindings, and under startup verification the broker's
queue arguments, through it, so a broker whose management plugin is disabled, firewalled, or on a
non-default port fails at subscription start. The API defaults to the AMQP host with the AMQP port
plus 10000, which is 15672 for the fixture; set `broker.rabbitmq.managementPort` when it listens
elsewhere. `TopologyNone` is the only policy that starts a subscription without the management API,
and it requires the topology to already exist.

From a clean checkout:

```sh
make broker-up
make broker-smoke
go build -o /tmp/brokerkit-quickstart-publisher ./examples/publisher
go build -o /tmp/brokerkit-quickstart-consumer ./examples/consumer
```

In terminal 1, start the publisher. It declares its publish entry point and waits for the consumer:

```sh
/tmp/brokerkit-quickstart-publisher --config examples/config.yaml --wait
```

In terminal 2, start the consumer:

```sh
/tmp/brokerkit-quickstart-consumer --config examples/config.yaml
```

When the consumer prints `consumer starting; press Ctrl+C to stop`, it is live but has not
attached its consumer yet. Press Enter in terminal 1 once `curl -fsS localhost:8081/readyz`
succeeds. The publisher prints its message ID and the consumer prints
`handled message: hello from publisher`. Press Ctrl-C in terminal 2, then stop the broker:

```sh
make broker-down
```

For a fresh broker volume, use `make broker-reset` instead of `make broker-down`.

## Comment conventions

Comments should help a reader understand the code without narrating obvious statements.

- Prefer clear names, types, and structure over explanatory comments.
- Keep package and exported Go documentation immediately before the declaration. Start with the
  declared name and write a complete sentence.
- Document observable contracts: purpose, inputs, outputs, zero values, errors, panics, concurrency,
  and wire-format behavior when they are not obvious from the API.
- Use inline comments for non-obvious intent, invariants, constraints, or trade-offs. Explain why
  the code matters, not what the next line does.
- Keep comments short, local, accurate, and maintained with the code. Remove stale history,
  issue references, milestones, external design references, and commented-out code.
- Preserve compiler and tool directives such as `//go:...` and `//nolint:...`; every suppression
  must name its linter and explain its reason.
- Run `gofmt` after changing Go comments. Wrap long comments for source readability; there is no
  fixed line-length rule.

Reference guides: [Go Doc Comments](https://go.dev/doc/comment), [Go Code Review Comments](https://go.dev/wiki/CodeReviewComments),
and the [Google Go Style Guide](https://google.github.io/styleguide/go/guide.html).

## Documentation

The documentation is at **<https://bktrung.github.io/BrokerKit/>**. Good places to start:

- [Getting started](https://bktrung.github.io/BrokerKit/learn/getting-started) - install and connect the SDK in a Go service.
- [Failure handling](https://bktrung.github.io/BrokerKit/advanced-topics/failure-handling) - retries, dead letters and what an error means.
- [Running in production](https://bktrung.github.io/BrokerKit/advanced-topics/running-in-production) - production configuration, probes, shutdown, observability, and launch checklist.
- [Architecture](https://bktrung.github.io/BrokerKit/development/architecture) - current package boundaries and invariants.

The site is built from the Markdown under `docs/` and published from `main`. To work on it, use Node.js 18 or
newer:

```sh
npm ci
npm run docs:dev       # live authoring server
npm run docs:build     # static output under docs/.vitepress/dist; fails on a dead link
npm run docs:preview   # preview the last build
```

## License

BrokerKit is licensed under the [Apache License 2.0](LICENSE).
