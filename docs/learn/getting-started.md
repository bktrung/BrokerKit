# Getting started

BrokerKit is a Go SDK for publishing and consuming events without writing broker code.

An HTTP handler never reads a request off a socket; `net/http` does that for it. BrokerKit does the same job
for message brokers. The RabbitMQ and Kafka client libraries hand you raw deliveries and leave the
hard parts to you: when to ack, how to retry after a delay, where a message that keeps failing goes,
and how to shut down without dropping what is in flight. BrokerKit solves those once, the same way on every
supported broker.

A service author writes handlers and event structs. BrokerKit handles envelope construction, delivery
guarantees, acknowledgement, retry delays, dead-letter routing, poison-message, priorities,
zero-loss shutdown, and observability.

New to a term? See the [glossary](/learn/glossary).

BrokerKit ships three drivers: in-memory for tests and local runs, RabbitMQ, and Kafka. You choose one in
configuration, and your handlers never talk to a broker client, so switching brokers does not change
them. When a broker lacks a feature, such as delayed retries on RabbitMQ, BrokerKit provides it;
`Client.Limits()` lists what the connected broker supports.

The minimal program follows one lifecycle: create the client, declare the subscription, start the runner, publish, handle, acknowledge, and close.

```mermaid
sequenceDiagram
    participant app
    participant BrokerKit
    participant broker
    participant handler
    app->>BrokerKit: New
    app->>BrokerKit: Subscribe
    app->>BrokerKit: Run (BrokerKit starts consuming)
    app->>BrokerKit: Publish
    BrokerKit->>broker: Publish
    broker-->>BrokerKit: deliver
    BrokerKit->>handler: call handler
    handler-->>BrokerKit: return nil
    BrokerKit->>broker: ack
    app->>BrokerKit: Close
```

## Install

Add the module to your application:

```sh
go get github.com/bktrung/brokerkit
```

Use the Go version declared in [`go.mod`](https://github.com/bktrung/brokerkit/blob/main/go.mod),
and keep endpoints, credentials, and driver settings in the application's configuration rather than
in handler code. [Quickstart](/learn/quickstart) runs a complete program with no broker at all.

## The one-minute background

An event has two names. Its **event type** is the contract being handled, such as
`orders.placed.v1`. Its **topic** is the name your code uses for the stream carrying related events: BrokerKit derives
`orders.placed` from `orders.placed.v1` by removing the trailing version segment. The publisher
encodes the payload and attaches an [**envelope**](/learn/glossary#envelope) carrying the event type, ID, subject, routing
metadata, and delivery metadata. A subscription reads topics and routes each event to the handler
registered for its type.

Delivery is [at least once](/learn/glossary#at-least-once-delivery). A handler can see the same event again after a redelivery, so the side
effect it performs must be idempotent. `Event.IdempotencyKey()` returns the stable [idempotency key](/learn/glossary#idempotency-key)
when the publisher set one, and the event ID otherwise; an attempt number is not a deduplication
key, because attempts change on redelivery. Version the event type when the payload contract
changes, and keep the old handler until its events are retired.

## Connect the client

BrokerKit needs a resolved [`brokerkit.Config`](https://github.com/bktrung/brokerkit/blob/main/config.go),
normally loaded with `brokerkit.LoadConfig`, and the concrete
[`driver.Driver`](https://github.com/bktrung/brokerkit/blob/main/driver/driver.go)
your composition layer selected:

```go
// selectedDriver is built by the application's composition layer.
func connect(ctx context.Context, configPath string, selectedDriver driver.Driver) (*brokerkit.Client, error) {
	cfg, err := brokerkit.LoadConfig(configPath)
	if err != nil {
		return nil, fmt.Errorf("load BrokerKit config: %w", err)
	}
	return brokerkit.New(ctx, cfg, brokerkit.WithDriver(selectedDriver))
}
```

`brokerkit.New` opens the driver before it returns, so a startup failure surfaces at the connection
boundary. Keep `broker.driver` aligned with `selectedDriver.Name()`: with `WithLogger` set, BrokerKit logs a driver-identity
mismatch so a configuration split is visible. Add `brokerkit.WithPublishTopics(...)` when BrokerKit should set up
the publisher's topology at startup; production topology is normally provisioned separately. Every
driver setting is in [Drivers and capabilities](/drivers-and-capabilities).

## Publish an event

Define a payload type for the event contract, then publish it:

```go
type OrderPlaced struct {
	OrderID string `json:"orderId"`
}

func publishOrder(ctx context.Context, client *brokerkit.Client, orderID string) error {
	_, err := client.Publisher().Publish(
		ctx,
		"orders.placed.v1",
		OrderPlaced{OrderID: orderID},
		brokerkit.WithKey(orderID),
		brokerkit.WithIdempotencyKey("order-placed:"+orderID),
	)
	if err != nil {
		return fmt.Errorf("publish order %s: %w", orderID, err)
	}
	return nil
}
```

`Publish` returns only after the selected driver reports durable broker acknowledgement, and it
returns the generated event ID, which is useful in logs and traces. `WithKey` carries the business
routing key and is also the key the driver uses when nothing else is supplied, so a stable value
such as an order ID beats a random one. Use `brokerkit.WithTopic` only to override the derived topic.

## Subscribe and handle events

A subscription names its [consumer group](/learn/glossary#consumer-group), declares the topics it reads, and maps event types
to handlers:

```go
func subscribeOrders(ctx context.Context, client *brokerkit.Client) (*brokerkit.Runner, error) {
	return client.Subscribe(ctx, brokerkit.Subscription{
		Name:   "order-projector",
		Topics: []string{"orders.placed"},
		Handlers: map[string]brokerkit.Handler{
			"orders.placed.v1": brokerkit.HandlerFunc(func(ctx context.Context, event *brokerkit.Event) error {
				var placed OrderPlaced
				if err := event.Decode(&placed); err != nil {
					return brokerkit.Terminal(fmt.Errorf("decode %s: %w", event.Type(), err))
				}
				// Replace this with the application's idempotent side effect.
				return applyOrder(ctx, event.IdempotencyKey(), placed)
			}),
		},
	})
}
```

The handler's result decides the [ack or nack](/learn/glossary#settlement):

- return `nil` after the side effect succeeds, and BrokerKit acks the event as handled;
- return an ordinary error for a transient failure, and BrokerKit applies the configured retry policy; and
- wrap an unrecoverable error with `brokerkit.Terminal` when retrying cannot help.

The `applyOrder` call stands for the application's side effect, which should record or update state
under the idempotency key so a redelivery cannot apply the same operation twice. With no handler
registered for an event type, the subscription's `UnmatchedPolicy` decides whether BrokerKit ignores or
dead-letters the event.

## Run and shut down

`Subscribe` validates the subscription and returns a runner but does not start fetching. `Run` owns
the delivery loop and blocks until its context is cancelled or the runner stops with an error:

```go
func runOrders(ctx context.Context, client *brokerkit.Client, runner *brokerkit.Runner) error {
	runDone := make(chan error, 1)
	// Run keeps the values ctx carries, but not its cancellation: the shutdown
	// trigger must not cut in-flight handlers off.
	go func() { runDone <- runner.Run(context.WithoutCancel(ctx)) }()

	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := client.Close(shutdownCtx); err != nil {
		return fmt.Errorf("close BrokerKit client: %w", err)
	}

	// Close drains the runner, so Run returns even though its context was never cancelled.
	if runErr := <-runDone; runErr != nil && !errors.Is(runErr, context.Canceled) {
		return fmt.Errorf("order subscription stopped: %w", runErr)
	}
	return nil
}
```

Here `ctx` is only the shutdown trigger. A real service watches termination signals and calls
`client.Close` with a fresh timeout context, or `runner.Drain` for one subscription, rather than
cancelling `Run`'s context: cancelling `Run` skips the grace period and gives up on the handler in
flight. Give shutdown its own deadline so a stalled handler cannot keep the process alive, and note
that the process creating the client owns its runners and must drain them. [Lifecycle and
shutdown](/advanced-topics/lifecycle-and-shutdown) shows the signal-driven pattern.

## Observe it

One `brokerkit.WithObserver` option is all the instrumentation a service needs. The `otelkit` adapter turns
BrokerKit's lifecycle events into standard OpenTelemetry metrics and spans:

```go
observer, err := otelkit.New(otelkit.WithMeterProvider(meterProvider))
if err != nil {
	return err
}
client, err := brokerkit.New(ctx, cfg, brokerkit.WithDriver(selectedDriver), brokerkit.WithObserver(observer))
```

For the adapter setup, the metric names, and the broker timestamp settings, see
[Observability](/advanced-topics/observability); [Observer](/basics/observer) explains the model.

## What BrokerKit guarantees

Each guarantee below is tested, and the repository gates exercise them.

<!--@include: ../../README.md#guarantees-->

For poison-message loss, see [exceptions and prevention](/advanced-topics/failure-handling#follow-a-failed-delivery), the `otelkit` [`brokerkit.messaging.poison_dropped` counter](/advanced-topics/observability#opentelemetry-metrics), and its [drop alert](/advanced-topics/alerts#poison-messages-dropped-without-a-retained-copy).

## What BrokerKit does not do

These are out of scope. Plan for them in the application or the platform rather than
expecting the SDK to cover them.

- Exactly-once *transport* (Kafka transactions), and exactly-once *effects*. At-least-once delivery
  is the guarantee.
- SDK-owned deduplication. BrokerKit supplies a stable idempotency key; the application owns effect
  deduplication and the store that would have to remember a key.
- Transactional publish bound to a database transaction, and an outbox to carry it. BrokerKit opens no
  database, so the window between a local commit and a publish is named rather than closed, and it
  is the application's to close.
- Global ordering across partitions/queues. Per-key ordering only.
- Cross-region replication and DR topology. Owned by the platform team.
- Request/reply over messaging. Use gRPC.
- Schema registry integration. BrokerKit uses JSON plus a versioned envelope; the codec port has hooks
  for Avro/Protobuf, but no registry client ships with it.
- NATS JetStream / Pulsar drivers. The port is designed to accommodate them; neither is present.
- Per-message acknowledgement and delivery counts done by Kafka itself, and scaling independent of the
  partition count. The adapter consumes with consumer groups, commits offsets, and uses BrokerKit's own
  implementation of delay, delivery count, and dead-letter behavior.
- Multiple broker versions per broker. The RabbitMQ adapter targets one stable broker family.

## Go further

- [Message](/basics/message) and [Publisher and subscriber](/basics/pubsub) - the event, envelope,
  and subscription model.
- [Failure handling](/advanced-topics/failure-handling) - retry, terminal, drop, and dead-letter.
- [Observability](/advanced-topics/observability) and [Alerts](/advanced-topics/alerts) - metrics,
  spans, and the runbook built on them.
- [Drivers and capabilities](/drivers-and-capabilities) - configuration for each adapter, and the
  rest of Basics and Advanced in the sidebar.
