# Source-reading guide

Read BrokerKit's public vocabulary and driver ports before the orchestration that uses
them. The route then follows construction, runtime primitives, consumption,
concrete drivers, and verification. Do not begin in `runner.go`: the runner
coordinates contracts defined elsewhere.

The links below are navigation, not a second source of implementation detail.
When a claim matters, open the linked source, its nearest tests, and the
relevant development guide.

## How to use the route

Read one pass at a time. After each pass, be able to answer the question in
the pass goal before moving deeper.

```mermaid
flowchart TD
    A[Public vocabulary] --> B[Driver contract]
    B --> C[Construction and publishing]
    C --> D[Runtime primitives]
    D --> E[Consumption and reconnect]
    E --> F[Concrete behavior]
    F --> G[Contract verification]
```

Start with [Architecture](/development/architecture) when you need package ownership or
import boundaries, [Publish flow](/development/publish-flow) for the outbound path, and
[Consume flow](/development/consume-flow) for delivery, dispatch, settlement, drain, and
reconnect. Use [Testing strategy](/development/testing) to choose which tests should
accompany a change.

Use [Writing style](/development/writing-style) when adding or revising documentation.

## Pass 1: public vocabulary

Read the public nouns and guarantees before reading orchestration:

1. [`doc.go`](https://github.com/bktrung/brokerkit/blob/main/doc.go) - package purpose and public boundary.
2. [`event.go`](https://github.com/bktrung/brokerkit/blob/main/event.go) - event identity, payload, and handler-facing
   values.
3. [`envelope.go`](https://github.com/bktrung/brokerkit/blob/main/envelope.go) - wire metadata, headers, identity, and
   encoding limits.
4. [`errors.go`](https://github.com/bktrung/brokerkit/blob/main/errors.go) - public error wrappers and caller-visible
   classification.
5. [`priority.go`](https://github.com/bktrung/brokerkit/blob/main/priority.go) - priority values and their public
   ordering meaning.
6. [`observer.go`](https://github.com/bktrung/brokerkit/blob/main/observer.go) - observer lifecycle events, pairing, ordering, and trace injection.

Then read the public package comments and the nearest focused tests. The goal
is to understand what a service author can observe: event identity, headers,
payload encoding, errors, priority, and at-least-once consequences.

Do not infer broker behavior from these files. Broker-independent transport
rules begin in the driver port.

## Pass 2: driver contract

Read the port before any adapter or worker implementation:

1. [`driver/driver.go`](https://github.com/bktrung/brokerkit/blob/main/driver/driver.go) - `Driver`, `Conn`, `Admin`,
   `Producer`, `Consumer`, and their lifecycle contracts.
2. [`driver/message.go`](https://github.com/bktrung/brokerkit/blob/main/driver/message.go) - inbound and outbound
   messages, headers, broker references, and settlement.
3. [`driver/capability.go`](https://github.com/bktrung/brokerkit/blob/main/driver/capability.go) - native capability
   declarations, physical limits, and strict portability.
4. [`driver/topology.go`](https://github.com/bktrung/brokerkit/blob/main/driver/topology.go) - topology specifications,
   policies, scopes, diffs, and state inspection.
5. [`driver/errors.go`](https://github.com/bktrung/brokerkit/blob/main/driver/errors.go) - sentinel errors, error kinds,
   classified errors, and partial publish errors.

The goal is to know which behavior belongs in every adapter and which behavior
must remain in core. Continue with [Driver contract](/development/driver-contract) for
the behavioral rules and [Driver conformance](/development/driver-conformance) for how
they are checked.

The core must not import a broker client to make a driver easier to implement.
If a behavior cannot be expressed through the port, decide whether it is
provider-specific or whether the port is missing a genuinely portable
contract before changing an import boundary.

## Pass 3: construction and publishing

Trace how an application becomes a connected client and a durable outbound
message:

1. [`config.go`](https://github.com/bktrung/brokerkit/blob/main/config.go) - user configuration and resolved defaults.
2. [`broker_config.go`](https://github.com/bktrung/brokerkit/blob/main/broker_config.go) - broker connection and driver
   configuration.
3. [`internal/kafka/drain.go`](https://github.com/bktrung/brokerkit/blob/main/internal/kafka/drain.go) - the standard-library-only Kafka timeout rule shared by core validation and Kafka consumer admission.
4. [`options.go`](https://github.com/bktrung/brokerkit/blob/main/options.go) - functional options and runtime option
   resolution.
5. [`client.go`](https://github.com/bktrung/brokerkit/blob/main/client.go) - driver opening, topology initialization,
   shared producer admission, reconnect ownership, and client close.
6. [`publisher.go`](https://github.com/bktrung/brokerkit/blob/main/publisher.go) - publish validation, codec selection,
   envelope construction, topic routing, and durable publication.
7. [`envelope.go`](https://github.com/bktrung/brokerkit/blob/main/envelope.go) again at `EncodeHeaders` - the wire
   boundary between core metadata and driver headers.

The goal is to understand which work happens before driver publication and
which work is the driver's durability responsibility. Follow
[Publish flow](/development/publish-flow) for the complete path and close barriers.

## Pass 4: runtime primitives

Read the small, portable mechanisms before the worker that composes them:

1. [`internal/clock/`](https://github.com/bktrung/brokerkit/tree/main/internal/clock) - real and manually advanced
   clocks used by retries, delays, deadlines, and tests.
2. [`internal/retry/`](https://github.com/bktrung/brokerkit/tree/main/internal/retry) - backoff tiers and delay
   resolution.
3. [`internal/sched/`](https://github.com/bktrung/brokerkit/tree/main/internal/sched) - bounded weighted lanes,
   priority, deadline promotion, and fairness.
4. [`internal/dispatch/`](https://github.com/bktrung/brokerkit/tree/main/internal/dispatch) - the count of
   in-flight deliveries that drain waits on.
5. [`internal/lifecycle/`](https://github.com/bktrung/brokerkit/tree/main/internal/lifecycle) - runner state and
   drain transitions.

The goal is to recognize an algorithmic invariant when it appears in a higher
level flow. Read the package-local tests with each primitive; they are faster
than reconstructing the invariant from the worker.

## Pass 5: consumption and reconnect

Only after the contracts and primitives are clear, read the orchestration:

1. [`subscription.go`](https://github.com/bktrung/brokerkit/blob/main/subscription.go) - subscription resolution,
   handler registration, topology inputs, and runner construction.
2. [`runner.go`](https://github.com/bktrung/brokerkit/blob/main/runner.go) - runner generations and drain;
   [`runner_consumer.go`](https://github.com/bktrung/brokerkit/blob/main/runner_consumer.go) - opening, watching, and tearing down the driver consumer;
   [`dispatch.go`](https://github.com/bktrung/brokerkit/blob/main/dispatch.go) - fetch, lanes, and dispatch;
   [`worker.go`](https://github.com/bktrung/brokerkit/blob/main/worker.go) and [`handler_call.go`](https://github.com/bktrung/brokerkit/blob/main/handler_call.go) - delivery processing and handler invocation;
   [`successor.go`](https://github.com/bktrung/brokerkit/blob/main/successor.go) - retry and dead-letter routing;
   [`settlement.go`](https://github.com/bktrung/brokerkit/blob/main/settlement.go) - ack and nack.
3. [`reconnect.go`](https://github.com/bktrung/brokerkit/blob/main/reconnect.go) - connection replacement and runner
   re-entry after transient driver failure.
4. [`observer_call.go`](https://github.com/bktrung/brokerkit/blob/main/observer_call.go) - synchronous observer calls, panic containment, finish guards, and trace injection.
5. [`backlog_poll.go`](https://github.com/bktrung/brokerkit/blob/main/backlog_poll.go) - backlog sampling and observer backlog point events.

Use the function map in [Consume flow](/development/consume-flow) while reading
them. Start at `Runner.Run`, then follow a delivery through fetch, dispatch,
processing, handler, and settlement.

The goal is to preserve the ownership boundaries: the driver owns delivery and
settlement, the core owns logical routing and handler policy, and the internal
packages own scheduling, dispatch, and lifecycle state.

## Pass 6: concrete behavior

Read adapters in this order:

1. [`drivers/inmem/`](https://github.com/bktrung/brokerkit/tree/main/drivers/inmem) - the deterministic reference
   adapter and the easiest place to see topology, delivery, settlement,
   deferred work, and fault behavior.
2. [`testkit/`](https://github.com/bktrung/brokerkit/tree/main/testkit) - the handler-facing deterministic test client
   built on the in-memory adapter and fake clock.
3. [`drivers/rabbitmq/`](https://github.com/bktrung/brokerkit/tree/main/drivers/rabbitmq) - AMQP translation,
   management inspection, queue/exchange behavior, reconnect, and settlement.
4. [`drivers/kafka/`](https://github.com/bktrung/brokerkit/tree/main/drivers/kafka) - classic consumer groups,
   partition-bound scaling, offsets, deferral, lag, and rebalance ownership.

For Kafka operations, follow
[`topology.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/topology.go)
for declaration, verification, and partition floors;
[`admin.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/admin.go)
for purge/prune ownership guards; and
[`backlog.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/backlog.go)
for offset snapshots and optional head probes. The
[Kafka driver guide](/drivers/kafka) explains the operator-owned topic-policy
and maintenance boundaries.

Read the adapter source beside its tests. The in-memory implementation shows
the port contract with fewer external moving parts; RabbitMQ and Kafka then
show which details must remain inside a provider. Do not transfer a broker
client assumption back into the core because it is convenient in one adapter.

For provider differences and current capability limits, use
[Topology and capabilities](/advanced-topics/topology-and-capabilities)
and the provider notes in
[`drivers-and-capabilities.md`](/drivers-and-capabilities).

## Pass 7: contract verification

Finish by reading the checks that protect the repository boundaries:

1. [`driver/conformance/`](https://github.com/bktrung/brokerkit/tree/main/driver/conformance) - the broker-independent
   driver contract suite, profiles, behavior vectors, and provider fixtures.
2. [`tools/apisurface/`](https://github.com/bktrung/brokerkit/tree/main/tools/apisurface) - exported-symbol checks
   against committed public API fixtures.
3. [`tools/apidiff/`](https://github.com/bktrung/brokerkit/tree/main/tools/apidiff) - compatibility comparison and
   normalization for API baselines.
4. [`Makefile`](https://github.com/bktrung/brokerkit/blob/main/Makefile) - build, unit, lint, API-surface, API-diff,
   import-boundary, self-contained, and broker-backed verification targets.
5. [`.github/workflows/ci.yml`](https://github.com/bktrung/brokerkit/blob/main/.github/workflows/ci.yml) - the CI composition that makes
   the local gates meaningful.

The goal is to know what evidence a change must provide. A driver change needs
the shared conformance suite and affected provider tests. A public API change
needs API-surface and API-diff review. A package-boundary change needs the
import-boundary gate. A documentation citation or path change needs the
self-contained check.

## Trace a publish

Use this recipe for an application-originated event:

```text
Publisher.Publish
  -> Publisher.PublishBatch
  -> buildOutbound
  -> codec encode and topic validation
  -> Envelope.EncodeHeaders
  -> sharedProducer
  -> driver.Producer.Publish
```

Start at [`Publisher.Publish`](https://github.com/bktrung/brokerkit/blob/main/publisher.go), which delegates to
`PublishBatch`. Then follow `buildOutbound` in the same file for codec
selection, event identity, envelope fields, routing, allowlists, and headers.
Follow `sharedProducer` in [`client.go`](https://github.com/bktrung/brokerkit/blob/main/client.go)
for shared-producer admission and the close barrier. The final durable
publication contract is the `driver.Producer` implementation in the selected
adapter.

The short form is:

```text
Publisher.Publish -> Publisher.PublishBatch -> buildOutbound
  -> Envelope.EncodeHeaders -> sharedProducer -> driver.Producer.Publish
```

Use [Publish flow](/development/publish-flow) when the question concerns batch partial
failure, retry and dead-letter successor publication, or reconnect behavior.

## Trace a consume

Use this recipe for a broker delivery:

```text
Runner.Run
  -> openRunnerConsumerWith
  -> fetchRunner
  -> runDispatchPipeline
  -> processDelivery
  -> dispatchMessage
  -> invokeHandlerMessage
  -> retryAndSettle / deadLetterAndSettle / ackDelivery
```

`Runner.Run` owns one owner loop, the generation, and the lifecycle.
`openRunnerConsumerWith` reads the connection and its epoch and opens the
generation's consumer on it. `fetchRunner` receives from that consumer and
admits deliveries. `runDispatchPipeline` selects lanes and
submits work to the dispatch pool. `processDelivery` owns per-delivery cleanup;
`dispatchMessage` decodes and classifies the event; `invokeHandlerMessage` runs the
handler under its lifecycle context. The final branch publishes a retry or
dead-letter successor before settling the original, or acknowledges/discards
it directly.

The named owners are:

- `Runner.Run` in [`runner.go`](https://github.com/bktrung/brokerkit/blob/main/runner.go);
- `fetchRunner`, `fetchRunnerAfterCancel`, and `runDispatchPipeline` in
  [`dispatch.go`](https://github.com/bktrung/brokerkit/blob/main/dispatch.go);
- `processDelivery` and `dispatchMessage` in [`worker.go`](https://github.com/bktrung/brokerkit/blob/main/worker.go);
- `invokeHandlerMessage` in [`handler_call.go`](https://github.com/bktrung/brokerkit/blob/main/handler_call.go);
- `retryAndSettle` and `deadLetterAndSettle` in [`successor.go`](https://github.com/bktrung/brokerkit/blob/main/successor.go); and
- `ackDelivery` in [`settlement.go`](https://github.com/bktrung/brokerkit/blob/main/settlement.go).

Use [Consume flow](/development/consume-flow) for the full lifecycle, including ordered
keys, priorities, delays, concurrency, drain, shutdown, and reconnect.

## Read the nearest tests

After tracing a flow, read the tests that guard its boundary rather than every
test in the repository. Good first stops are:

- [`publish_test.go`](https://github.com/bktrung/brokerkit/blob/main/publish_test.go),
  [`client_publish_quiescence_test.go`](https://github.com/bktrung/brokerkit/blob/main/client_publish_quiescence_test.go), and
  [`worker_retry_bridge_test.go`](https://github.com/bktrung/brokerkit/blob/main/worker_retry_bridge_test.go) for
  publication and successor ordering;
- [`dispatch_test.go`](https://github.com/bktrung/brokerkit/blob/main/dispatch_test.go),
  [`worker_scheduling_test.go`](https://github.com/bktrung/brokerkit/blob/main/worker_scheduling_test.go), and
  [`settle_order_test.go`](https://github.com/bktrung/brokerkit/blob/main/settle_order_test.go) for dispatch,
  ordering, and settlement;
- [`client_close_sequencing_test.go`](https://github.com/bktrung/brokerkit/blob/main/client_close_sequencing_test.go),
  [`client_drain_budget_test.go`](https://github.com/bktrung/brokerkit/blob/main/client_drain_budget_test.go), and
  [`worker_settlement_test.go`](https://github.com/bktrung/brokerkit/blob/main/worker_settlement_test.go) for shutdown;
- [`reconnection_test.go`](https://github.com/bktrung/brokerkit/blob/main/reconnection_test.go) and
  [`lane_repair_test.go`](https://github.com/bktrung/brokerkit/blob/main/lane_repair_test.go) for recovery; and
- [`testkit/testkit_test.go`](https://github.com/bktrung/brokerkit/blob/main/testkit/testkit_test.go),
  [`testkit/fanout_test.go`](https://github.com/bktrung/brokerkit/blob/main/testkit/fanout_test.go), and
  [`testkit/ordered_test.go`](https://github.com/bktrung/brokerkit/blob/main/testkit/ordered_test.go) for handler-facing
  behavior.

When a test fails, use the lowest owning layer to diagnose it: a primitive
invariant in `internal`, a public orchestration rule in the root package, a
port rule in conformance, or a broker translation in the provider suite.

## Code behind the deep dives

The deep dives explain mechanisms without naming internals. This is where each
one lives in the code.

- **Reconnect and generations**: `reconnect.go` (`reconnectSupervisor`,
  `requestReconnect`, `reconnectOnce`, `awaitRebuild`, `claimReplaced`,
  `abandonRunners`, `publishQuiescence`, `retireConnection`,
  `Runner.abandonForReconnect`); `client.go` (the `Client` fields and their
  comments, `requestReconnectOnTransient`, `sharedProducer`, `beginPublish`,
  `endPublish`); `admission.go` (`admit`, `connStateLocked`, `staleClaimLocked`);
  `publisher.go` (`Publisher.PublishBatch` and its captured epoch); `runner.go` and
  `runner_consumer.go` (generation opening, consumer admission, repair after a connection error).
- **One owner per runner**: `runner.go` (`runnerEvent` and its kinds,
  `runnerOwner`, `await`, `handle`, `awaitRebuild`, `requestDrain`,
  `Runner.Run`, `Runner.Drain`, the source goroutines' deferred reports, and the
  one consumer teardown:
  `consumerTeardown`, `teardownRunnerConsumer`,
  `stopRunnerConsumer`, `releaseRunnerConsumer`); `reconnect.go` (the
  supervisor's abandon); `runner_owner_test.go`.
- **Retries and dead letters**: `worker.go` (`dispatchMessage`,
  `classifyRetryError`); `successor.go` (`retryAndSettle`, `deadLetterAndSettle`, `deadLetter`,
  `publishObservedSuccessor`); `internal/retry/ladder.go` (`DelayFor`,
  `ResolveTier`); `internal/retry/sanity.go`
  (`CounterRunaway`); `deathreason.go`.
- **Scheduling**: `internal/sched/scheduler.go` (`Next`, `mostOverdue`);
  `internal/sched/doc_trace_test.go` checks the committed interactive trace;
  `prefetch.go` and `dispatch.go` share lane sizing and dispatch admission.
- **Kafka ack tracker**: `drivers/kafka/acktracker.go` (`Ack`, `AckOwn`,
  `Drop`, `CommitPoint`); `drivers/kafka/committer.go` batches confirmed
  settlement points; `drivers/kafka/settler.go` routes late settlements.
- **Kafka rebalance ownership**: `drivers/kafka/balancer.go` selects the
  protocol; `drivers/kafka/rebalance.go` (`assignmentWarningsLocked`,
  `revokeTrackers`, `commitSettledPrefix`) handles assignment and teardown.
- **RabbitMQ retry parking**: `drivers/rabbitmq/topology.go`
  (`parkArguments`, `parkDelayMillis`); `drivers/rabbitmq/producer.go`
  (`target`) translates a delayed destination into parking publication.
- **Kafka retry delays**: `drivers/kafka/deferral.go` (`dueTime`,
  `admissionLocked`, `setHeadHoldLocked`, `syncHeadTimerLocked`,
  `armHeadTimerLocked`, `rearmHeadTimerLocked`, `headHoldLoop`);
  `drivers/kafka/consumer_poll.go` (the poll loop's head admission);
  `drivers/kafka/settler.go` (`completeSettlement`); `driver/driver.go` (`ConsumerConfig.Delays`).
- **RabbitMQ publish channels**: `drivers/rabbitmq/producer.go`
  (`publishChannelCount`, `publishSegment`, `reserve`, `channelIn`, `write`,
  `decide`, `Close`); `drivers/rabbitmq/publish_watcher.go`
  (`publishWatcher`, `answer`, `registerIDs`).
- **Header size cap**: `envelope.go` (`CoreMaxHeaderBytes`, `EncodeHeaders`,
  `shrinkDeathError`); `config.go` (`effectiveHeaderLimit`); `successor.go`
  (`deadLetter`, `truncateError`, `successorNeverPublishable`, the retry copy's
  encode fallback); `errors.go` (`WithDetails`).
- **Consumer repair**: `runner.go` (`Runner.Run`'s repair decision,
  `runnerOwner.repairs`); `settlement.go` (`ackDeliveryAs`);
  `runner_consumer.go` (`consumeRunnerErrors`).

## Keep the route current

Update this guide
when package ownership or the source-reading order changes. Keep source links
close to the decision they explain, and let source, tests, fixtures, API
manifests, and the Makefile remain authoritative for mutable details.

## Go further

- [Architecture](/development/architecture) - the package map this route walks.
- [Consume flow](/development/consume-flow) and [Publish flow](/development/publish-flow) - the runtime traces.
- [Testing](/development/testing) - how to protect a change once you understand it.
