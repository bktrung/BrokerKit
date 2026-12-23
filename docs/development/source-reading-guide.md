# Source-reading guide

Read BrokerKit's public vocabulary and driver port before the runtime that uses them. Do not
begin in `runner.go`: it coordinates contracts defined elsewhere. The code and its tests are
authoritative; this page only gives an order.

## Reading order

| Pass | Read | To learn |
| --- | --- | --- |
| 1. Public vocabulary | [`doc.go`](https://github.com/bktrung/brokerkit/blob/main/doc.go), [`event.go`](https://github.com/bktrung/brokerkit/blob/main/event.go), [`envelope.go`](https://github.com/bktrung/brokerkit/blob/main/envelope.go), [`errors.go`](https://github.com/bktrung/brokerkit/blob/main/errors.go), [`priority.go`](https://github.com/bktrung/brokerkit/blob/main/priority.go), [`observer.go`](https://github.com/bktrung/brokerkit/blob/main/observer.go) | What a service author can observe. |
| 2. Driver port | [`driver/`](https://github.com/bktrung/brokerkit/tree/main/driver) | What every adapter owes the core. |
| 3. Construction and publishing | [`config.go`](https://github.com/bktrung/brokerkit/blob/main/config.go), [`broker_config.go`](https://github.com/bktrung/brokerkit/blob/main/broker_config.go), [`options.go`](https://github.com/bktrung/brokerkit/blob/main/options.go), [`client.go`](https://github.com/bktrung/brokerkit/blob/main/client.go), [`publisher.go`](https://github.com/bktrung/brokerkit/blob/main/publisher.go) | What happens before the driver publishes. |
| 4. Primitives | [`internal/clock/`](https://github.com/bktrung/brokerkit/tree/main/internal/clock), [`internal/retry/`](https://github.com/bktrung/brokerkit/tree/main/internal/retry), [`internal/sched/`](https://github.com/bktrung/brokerkit/tree/main/internal/sched), [`internal/dispatch/`](https://github.com/bktrung/brokerkit/tree/main/internal/dispatch), [`internal/lifecycle/`](https://github.com/bktrung/brokerkit/tree/main/internal/lifecycle) | The invariants the runtime composes. |
| 5. Consuming | [`subscription.go`](https://github.com/bktrung/brokerkit/blob/main/subscription.go), then the owners listed in [Consume flow](/development/consume-flow#end-to-end-path) | Who owns a delivery at each moment. |
| 6. Adapters | [`drivers/inmem/`](https://github.com/bktrung/brokerkit/tree/main/drivers/inmem), [`testkit/`](https://github.com/bktrung/brokerkit/tree/main/testkit), [`drivers/rabbitmq/`](https://github.com/bktrung/brokerkit/tree/main/drivers/rabbitmq), [`drivers/kafka/`](https://github.com/bktrung/brokerkit/tree/main/drivers/kafka) | How each broker meets the port. |
| 7. Checks | [`driver/conformance/`](https://github.com/bktrung/brokerkit/tree/main/driver/conformance), [`tools/apidiff/`](https://github.com/bktrung/brokerkit/tree/main/tools/apidiff), [`Makefile`](https://github.com/bktrung/brokerkit/blob/main/Makefile), [`.github/workflows/ci.yml`](https://github.com/bktrung/brokerkit/blob/main/.github/workflows/ci.yml) | What evidence a change needs. |

Read each file beside its tests. The core never imports a broker client: if the port cannot
express a behavior, decide whether it is provider-specific or missing from the port before
changing an import.

## Trace one message

To follow a publish, start at `Publisher.PublishBatch` in [`publisher.go`](https://github.com/bktrung/brokerkit/blob/main/publisher.go). To follow a
delivery, start at `Runner.Run` in [`runner.go`](https://github.com/bktrung/brokerkit/blob/main/runner.go), then `runDispatchPipeline` in
[`dispatch.go`](https://github.com/bktrung/brokerkit/blob/main/dispatch.go) and `processDelivery` in [`worker.go`](https://github.com/bktrung/brokerkit/blob/main/worker.go).

## Code behind the deep dives

The deep dives explain mechanisms without naming internals. This is where each one lives.

| Topic | Files |
| --- | --- |
| Reconnect, generations, and consumer repair | [`reconnect.go`](https://github.com/bktrung/brokerkit/blob/main/reconnect.go), [`admission.go`](https://github.com/bktrung/brokerkit/blob/main/admission.go), [`runner.go`](https://github.com/bktrung/brokerkit/blob/main/runner.go), [`runner_consumer.go`](https://github.com/bktrung/brokerkit/blob/main/runner_consumer.go) |
| One owner per runner | [`runner.go`](https://github.com/bktrung/brokerkit/blob/main/runner.go), [`runner_owner_test.go`](https://github.com/bktrung/brokerkit/blob/main/runner_owner_test.go) |
| Retries and dead letters | [`worker.go`](https://github.com/bktrung/brokerkit/blob/main/worker.go), [`successor.go`](https://github.com/bktrung/brokerkit/blob/main/successor.go), [`internal/retry/`](https://github.com/bktrung/brokerkit/tree/main/internal/retry), [`deathreason.go`](https://github.com/bktrung/brokerkit/blob/main/deathreason.go) |
| Scheduling | [`internal/sched/scheduler.go`](https://github.com/bktrung/brokerkit/blob/main/internal/sched/scheduler.go), [`dispatch.go`](https://github.com/bktrung/brokerkit/blob/main/dispatch.go), [`prefetch.go`](https://github.com/bktrung/brokerkit/blob/main/prefetch.go) |
| Kafka ack tracker | [`drivers/kafka/acktracker.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/acktracker.go), [`drivers/kafka/committer.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/committer.go), [`drivers/kafka/settler.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/settler.go) |
| Kafka rebalance ownership | [`drivers/kafka/balancer.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/balancer.go), [`drivers/kafka/rebalance.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/rebalance.go) |
| Kafka retry delays | [`drivers/kafka/deferral.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/deferral.go), [`drivers/kafka/consumer_poll.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/consumer_poll.go) |
| RabbitMQ retry parking | [`drivers/rabbitmq/topology.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/rabbitmq/topology.go), [`drivers/rabbitmq/producer.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/rabbitmq/producer.go) |
| RabbitMQ publish channels | [`drivers/rabbitmq/producer.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/rabbitmq/producer.go), [`drivers/rabbitmq/publish_watcher.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/rabbitmq/publish_watcher.go) |
| RabbitMQ settlement and consumer errors | [`drivers/rabbitmq/settlement.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/rabbitmq/settlement.go), [`drivers/rabbitmq/consumer_errors.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/rabbitmq/consumer_errors.go), [`drivers/rabbitmq/consumer_lane.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/rabbitmq/consumer_lane.go) |
| Header size cap | [`envelope.go`](https://github.com/bktrung/brokerkit/blob/main/envelope.go), [`config.go`](https://github.com/bktrung/brokerkit/blob/main/config.go), [`successor.go`](https://github.com/bktrung/brokerkit/blob/main/successor.go) |

## Go further

- [Architecture](/development/architecture) - package ownership and import boundaries.
- [Testing](/development/testing) - how to protect a change once you understand it.
- [Writing style](/development/writing-style) - rules for pages under `docs/`.
