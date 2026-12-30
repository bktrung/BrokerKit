# Driver contract

A BrokerKit driver implements the broker-facing interfaces in the `driver` package,
and this page is the guide for writing one. The
interfaces and comments in [`driver/driver.go`](https://github.com/bktrung/brokerkit/blob/main/driver/driver.go),
[`driver/message.go`](https://github.com/bktrung/brokerkit/blob/main/driver/message.go),
[`driver/capability.go`](https://github.com/bktrung/brokerkit/blob/main/driver/capability.go),
[`driver/topology.go`](https://github.com/bktrung/brokerkit/blob/main/driver/topology.go), and
[`driver/errors.go`](https://github.com/bktrung/brokerkit/blob/main/driver/errors.go) are the executable contract. This
page explains the boundaries and the behavioral rules behind them.

The driver port is broker-independent. The core owns BrokerKit semantics and logical
routing; a driver owns broker clients, physical destinations, confirmations,
offsets, exchanges, queues, partitions, consumer groups, and broker-specific
resource management.

## Port shape

```mermaid
flowchart TB
    CORE[Root package brokerkit]
    DRIVER[driver.Driver]
    CONN[driver.Conn]
    ADMIN[driver.Admin]
    PRODUCER[driver.Producer]
    CONSUMER[driver.Consumer]
    SETTLER[driver.Settler]
    INBOUND[driver.InboundMessage]
    OUTBOUND[driver.OutboundMessage]
    BROKER[(Broker client and broker)]

    CORE --> DRIVER
    DRIVER --> CONN
    CONN --> ADMIN
    CONN --> PRODUCER
    CONN --> CONSUMER
    CONSUMER --> INBOUND
    INBOUND --> SETTLER
    CORE --> OUTBOUND
    PRODUCER --> BROKER
    CONSUMER --> BROKER
    ADMIN --> BROKER
```

The resource interfaces are concurrent-use contracts. A driver may use
provider-specific synchronization internally, but it must not require the core
to serialize calls that the port declares safe for concurrent use.

## `driver.Driver`

`Driver` is the stateless adapter entry point. Its implementation should be a
safe registry value; connection-specific state belongs in the `Conn` returned
by `Open`.

The contract is:

- `Name` returns the stable driver registry key used in configuration and
  diagnostics;
- `Capabilities` reports the driver's pessimistic native ceiling without
  reading a live connection;
- `Open` does not return until the connection is usable or the context expires;
- transient connection failures during `Open` are handled within the driver's
  configured connection budget;
- concurrent calls to the driver are safe.

If a capability depends on broker version, authentication, cluster topology,
or negotiated protocol features, `Capabilities` must report the pessimistic
value and `Conn.Capabilities` may refine it downward for the live connection.
It must never refine a capability upward beyond the driver's declared ceiling.

The public interface and shared connection configuration are in
[`driver/driver.go`](https://github.com/bktrung/brokerkit/blob/main/driver/driver.go).

## `driver.Conn`

`Conn` represents one usable live broker connection and owns factories for all
resources created from it.

### Connection responsibilities

- `Capabilities` reports the live capability view and may reduce the static
  driver declaration, never increase it.
- `BrokerInfo` provides diagnostic metadata; it is not a routing or behavior
  contract.
- `Producer` creates a producer using the core-selected configuration.
- `Consumer` creates a consumer over the physical destination set supplied by
  the core.
- `Admin` returns the required topology surface.
- `Ping` performs a lightweight readiness check.
- `Close` releases connection resources only after all producers and consumers
  created from the connection have been closed.

The core may create producer and consumer resources concurrently. A driver must
protect connection state accordingly.

`Conn.Close` must not silently tear down resources that the core still owns. A
driver should return [`ErrResourcesOutstanding`](https://github.com/bktrung/brokerkit/blob/main/driver/errors.go) when
the caller violates the close order. The client close sequence is documented in
[Lifecycle and shutdown](/advanced-topics/lifecycle-and-shutdown).

## Message types and settlement

There is no type named `driver.Message` in the current port. The message
contract is split deliberately:

- [`driver.OutboundMessage`](https://github.com/bktrung/brokerkit/blob/main/driver/message.go) is the portable value the
  core gives to a producer;
- [`driver.InboundMessage`](https://github.com/bktrung/brokerkit/blob/main/driver/message.go) is the delivery a consumer
  gives to the core;
- [`driver.Header`](https://github.com/bktrung/brokerkit/blob/main/driver/message.go) carries opaque key/value metadata;
- [`driver.BrokerRef`](https://github.com/bktrung/brokerkit/blob/main/driver/message.go) carries broker identity without
  exposing its fields to core routing; and
- [`driver.Settler`](https://github.com/bktrung/brokerkit/blob/main/driver/message.go) finishes one inbound delivery.

### `OutboundMessage`

The core has already selected the physical `Destination`. Drivers must use it
as provided and must not parse it, rebuild BrokerKit names, or infer whether it is a
publish entry point from the name. The `EntryPoint` flag is also core-owned and
must be honored as supplied.

Drivers transport the body, headers, and key. Priority is already part of the
physical destination, because the core schedules priority lanes itself.

When the broker distinguishes a missing payload from an empty one, send a nil `Body` as
missing and a non-nil empty `Body` as empty. Keep the same difference in
`InboundMessage`.

A message carries no due time of its own. A message sent to a destination that
declares a `Delay` is owed delivery at its publish instant plus that delay, and
never earlier; within one partition of a destination, delayed messages are
delivered in the order they were published.

### `InboundMessage`

An inbound message must include the physical destination, body, headers, broker
reference, and a valid `Settler`. `Key` is the message key; in ordered mode
the core handles deliveries with equal keys one at a time. `ReceivedAt` is when the driver received
the delivery and must not be zero. `EnqueuedAt` is when the broker or producer
enqueued the event, with `EnqueuedAtSource` saying which; both stay zero when
unknown, and the conformance suite checks that they are set together. `DeliveryCount` is the previous broker
redelivery count or `-1` when the broker cannot provide it. The core does not
interpret provider-specific fields inside `BrokerRef`.

The delivery body and headers must remain usable until the core has completed
the handler and settlement path. If a driver reuses buffers, it must copy them
before the next delivery can mutate the storage.

### `Settler`

`Settler` provides per-delivery `Ack` and `Nack`. A driver must not allow the
same delivery to be settled twice; subsequent calls should expose
[`ErrAlreadySettled`](https://github.com/bktrung/brokerkit/blob/main/driver/errors.go) or the equivalent documented
portable error.

For Kafka's committed offset and commit ordering, see [the Kafka ack tracker](/deep-dives/kafka-ack-tracker).

- `Ack` marks the original delivery successfully handled. A nil error means this
  consumer will not deliver it again while it keeps the partition or queue. It
  does not always mean the broker has stored that: a broker that keeps one position
  per partition cannot record a message while an earlier one is unfinished, and a
  crash or a rebalance before then delivers the message again. `Stop` returns an error if a position it could store was not
  stored.
- `Nack` asks the broker to redeliver or apply broker failure policy according
  to `NackOptions`.
- `NackOptions.Requeue` requests redelivery. Under an ordering, the message comes
  back before any later one it is ordered with that has not been handed out yet.

After a failed call, the core only repeats the same call. After a failed `Ack` in
particular, the message is handled and the driver may still store that by itself,
so it may refuse a `Nack` with `ErrAlreadySettled`. An error that wraps
`ErrDeliveryLost` or `ErrAlreadySettled` is final.

A driver that can lose a delivery after handing it over, for example when a
partition moves, also implements `Starter` on the settler. `Start` claims the
delivery before any work is done for it. It fails with an error that wraps
`ErrDeliveryLost` when the message already belongs to someone else, and the
caller then drops the message without settling it. A lost delivery must therefore
not keep its prefetch slot once `Start` has failed, and must not make `Stop`
refuse. `Start` and the loss must exclude each other: in an orderly handover, a
started delivery gets time to finish before the driver lets it go, and one that
was never started is not waited for.

The core uses these operations only after it has classified the message. A
driver must not convert an ack into a requeue or a requeue nack into a durable
commit merely because its broker API uses a different verb.

## `driver.Producer`

`Producer` is the durable publication boundary.

### Publish durability

`Producer.Publish` must not return `nil` until every message in the call has a
durable broker acknowledgment. This holds for every producer a driver builds;
there is no setting that relaxes it, and a driver must not downgrade it based
on a provider default. The exact confirmation mechanism is provider-specific,
but a local buffer write or an unconfirmed client enqueue is not sufficient.

`Publish` accepts multiple messages and must be safe for concurrent use. It may
return a [`PublishError`](https://github.com/bktrung/brokerkit/blob/main/driver/errors.go) when only some indexes failed.
The `Failed` map uses input indexes and contains the individual causes for
messages that were not acknowledged. The core maps that result into per-message
batch outcomes; it does not treat a batch as atomic.

If the transport result is ambiguous, the driver must return a classified
error rather than claiming success. The caller may observe a duplicate if the
broker accepted a message before the connection failure became visible.

### Close

`Close` releases producer resources. It must not discard accepted but
unacknowledged work silently, and it must coordinate with concurrent `Publish`
calls according to the provider's resource guarantees. There is no separate
teardown call before it: the core closes the producer once application
publishes reach quiescence. A canceled `Close` must still leave the producer
and the connection in a state the caller can reason about, unless the provider
has made the resource unusable.

Concrete producer implementations are the source of provider mechanics:

- [`drivers/inmem/producer.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/inmem/producer.go)
- [`drivers/rabbitmq/producer.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/rabbitmq/producer.go)
- [`drivers/kafka/producer.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/producer.go)

## `driver.Consumer`

`Consumer` owns transport intake for a set of physical destinations. It must be
safe for concurrent use and must keep message delivery, asynchronous errors,
drain, stop, and release distinguishable.

### Message and error channels

`Messages` yields `InboundMessage` values. The channel closes only after
`Stop` or `Release` completes. A transient broker or connection error must not
close `Messages` on its own; report it on `Errors` so the core can decide
whether to repair the generation or reconnect the connection.

`Errors` carries connection loss, rebalance notifications, and transport
failures that do not belong to one message. Fatal errors must be distinguishable
from routine notifications and transient errors through `driver.Classify`.

Report errors in the order they happened, and never block delivery or settlement
on a full channel. If the buffer is bounded, drop routine reports first: losing a
fatal error or a transient one leaves a dead consumer running silently. When a
consumer ends, the core reads the errors still queued, so a fatal error behind a
transient one still counts.

Do not send an error on `Errors` and then close `Messages` before the core has a
chance to observe the error and release or drain outstanding deliveries.

### Pause and resume

`Pause` stops delivery without leaving the consumer group. `Resume` restarts
delivery. An empty destination list applies the operation to all destinations
owned by the consumer. If any named destination is not held, both return
`ErrDestinationMissing` and change nothing.

They belong to the optional `driver.Pauser` interface, not to `Consumer`.

Pause must preserve both SDK admission ceilings in `ConsumerConfig`. Transport
buffering is separate and must remain bounded during an outage or paused lane;
see the [prefetch contract](/advanced-topics/configuration#prefetch-resolution).

### Drain

`Drain` stops fetching new messages while keeping already-delivered messages
settleable. When `Drain` returns, `Messages` must yield no new deliveries, but
the driver must continue to accept settlement calls for deliveries already
handed to the core.

This boundary covers every delivery sender, including a settlement call that
hands the next queued record to `Messages`. Stopping the fetch loop alone is
not sufficient when settlement can deliver independently.
The fence stops new sends; it does not discard deliveries already buffered on
`Messages`, which remain settleable.

Drain is not Stop and is not Release. It is the first phase of an orderly
handoff: stop intake, preserve ownership of accepted work, and let the core
settle or explicitly return it.

### Stop

`Stop` is final consumer shutdown after outstanding deliveries have been
settled. A nil error means the broker has stored every acknowledgement it can
represent. A broker that keeps one position per partition cannot store an
acknowledgement that follows a message nobody handled, and delivers that message
and the ones after it again. The driver must flush positions or equivalent broker
progress before it returns nil. If the context expires first, return
[`ErrDrainTimeout`](https://github.com/bktrung/brokerkit/blob/main/driver/errors.go), preserving the distinction from a
caller's ordinary resource or protocol failure.

Calling `Stop` while the driver still owns unsettled deliveries is a contract
violation. A driver should return [`ErrResourcesOutstanding`](https://github.com/bktrung/brokerkit/blob/main/driver/errors.go)
instead of silently committing past those deliveries.

### Release

`Release` abandons every outstanding delivery without settling it and closes
the consumer. The broker must be allowed to redeliver what this consumer held
but did not settle.

Release makes no durability promise about committed positions. It is the
explicit handoff operation for connection loss, reconnect, and shutdown paths
where the core cannot prove settlement. It must be idempotent and safe after a
previous release or stop. The core calls `Release` after any `Stop` error, and a
driver whose `Stop` did not return within the phase budget may still receive it,
so the two calls can overlap. A `Stop` after `Release` returns nil.

A `Release` that returned an error has not released. The core keeps that
consumer and calls `Release` again before it closes the connection, so the next
call must finish the teardown rather than return nil for a release that never
happened. Concurrent calls must not tear the consumer down twice. A broker
that cannot return unsettled work must return [`ErrUnsupported`](https://github.com/bktrung/brokerkit/blob/main/driver/errors.go).

### Lag

`Lag` reports per-destination backlog when the broker can determine it. A driver
without a reliable lag query returns `ErrUnsupported`; it must not invent a
zero backlog.

The complete consumer interface is in
[`driver/driver.go`](https://github.com/bktrung/brokerkit/blob/main/driver/driver.go). The core's use of these operations
is traced in [Consume flow](/development/consume-flow).

## `driver.Admin` and topology

`Admin` is the required topology administration surface. The core owns the
logical BrokerKit topology and passes a declarative [`TopologySpec`](https://github.com/bktrung/brokerkit/blob/main/driver/topology.go).
The driver owns how that spec maps to broker objects.

### Policies

`TopologyPolicy` has three meanings:

| Policy | Driver responsibility |
| --- | --- |
| `TopologyDeclare` | Create missing topology, preserve existing topology, and return a diff. The operation is idempotent and must not delete. |
| `TopologyVerify` | Create nothing; verify requested objects and configured arguments, reporting drift or failing when verification is not possible. |
| `TopologyNone` | Make no topology round trip and assume the supplied physical destinations already exist. |

The core may pass `Policy` on each spec. A driver must apply the requested
policy rather than use an environment-specific default.

### Spec and diff rules

`TopologySpec` can contain exchanges, destinations, bindings, an orphan-scan
scope, and the effective capability profile. Destination names are already
resolved by the core. Drivers must not reconstruct logical topic, retry, or
dead-letter names.

`EnsureTopology` must be idempotent, must not delete, and must report created
and existing objects in its `TopologyDiff`. When `Scope` is provided, it must
report in-scope orphaned core-owned destinations. If scanning is unavailable,
populate `OrphanScanError` rather than claiming the scan was clean. An empty
`Scope` means no scan, and `OrphanScanError` says so. The core leaves `Scope`
empty; the conformance suite sets it.

Under `TopologyVerify`, a driver must verify arguments represented by the spec.
If its primary broker API cannot expose those arguments, it must use an
appropriate provider-side inspection channel or fail verification; it must not
return a clean diff it did not actually verify.

`DescribeTopology` reads current state for requested names and distinguishes a
missing destination from an existing empty destination.

The topology structures and their ownership rules are defined in
[`driver/topology.go`](https://github.com/bktrung/brokerkit/blob/main/driver/topology.go). Optional destructive
operations are exposed separately through `driver.Maintenance`; they are not
part of the required `Admin` contract. `Purge` empties a destination and keeps
it. `Prune` is the only delete in the port: it deletes a destination only when
it and its driver-managed auxiliary destinations are empty and no consumer is
attached, rechecks those guards before each delete, deletes auxiliaries first,
and reports a refusal per name, so a nil error does not mean everything was
deleted.

## Configuration passed to a driver

`driver.Config` contains the portable connection inputs: endpoints, client and
instance identity, the connect and rebalance-drain time limits, TLS, SASL, a logger, and
`DriverOptions`. Credentials must not be logged.

Option keys start with the driver's name. The core checks the full key only for
the built-in drivers, so a custom driver must reject unknown keys itself in `Open`.

`ProducerConfig` carries `Effective`, the capability profile selected by the
core.

`ConsumerConfig` carries:

- group identity and physical destinations;
- the delay each destination declares, keyed by its physical name, for a driver
  that defers on the consumer side. The core fills it from the same topology it
  passes to `EnsureTopology`, and a destination absent from the map has no
  delay, which is how a driver is told a destination defers nothing;
- the positive resolved total prefetch and full `PerDestination` lane windows.
  Neither ceiling may be exceeded by SDK-admitted unsettled deliveries; these
  windows are not static shares of the total. Use
  `ConsumerConfig.DestinationPrefetch` for each destination's window;
- the ordering this consumer needs: none, by key, or by partition. Key ordering
  delivers a key's messages in publish order to one consumer of the group at a
  time, which RabbitMQ does with a single active consumer. Messages without a key
  count as one key, and a second consumer of the same group and destination on one
  connection is refused. Partition ordering keeps one message outstanding per
  partition, across the whole group, except while a handler outlives an orderly
  handover. A driver refuses an ordering its capabilities do not offer with a
  fatal error that wraps `ErrUnsupported`;
- start position for a new group only; and
- the same effective capability profile.

Drivers must honor the effective configuration they receive as a ceiling they
may not exceed. They may retain internal connection facts, but must not replace
core-selected behavior with a different capability view. Broker credit, poll
results, and client buffers do not enlarge SDK admission.

A ceiling is not a floor. A driver may hold fewer deliveries than the
configuration allows when its own transport bounds it lower. The Kafka driver
is the shipped case: with `OrderingPartition` it admits one delivery per partition,
and with every ordering it stops handing out records too far above the stored
position. Both can keep a destination below its `PerDestination` allocation.

## Capability reporting

[`Capabilities`](https://github.com/bktrung/brokerkit/blob/main/driver/capability.go) describes native mechanisms and
physical constraints. It does not redefine BrokerKit semantics. The core must produce
the same observable result when a portable capability is forced off; a driver
must therefore report an optimization only when it can actually provide it.

The fields cover per-message settlement, ordering by key and by partition,
fanout, native delay, delivery count, broker DLQ, consumer scaling, physical message
and header limits, and lag queries.

Capability reporting has three stages:

1. `Driver.Capabilities` declares the static pessimistic ceiling.
2. `Conn.Capabilities` reports what the connected broker can actually provide;
   it may reduce the ceiling but never increase it.
3. The core selects `Effective` and passes that profile to producers,
   consumers, and topology administration.

### Strict portability

`Capabilities.Strict` withdraws native optional mechanisms so the core exercises
portable fallbacks. It preserves facts that are not optional optimizations:

- fanout shape;
- key and partition ordering;
- consumer scaling constraints; and
- physical message/header limits.

The strict profile clears native per-message ack, native delay, native delivery
count, native broker DLQ, and lag-query declarations. A driver must branch on
`TopologySpec.Effective`, `ProducerConfig.Effective`, and
`ConsumerConfig.Effective`, not on its own raw connection capability cache.

The strict behavior is tested in
[`driver/driver_test.go`](https://github.com/bktrung/brokerkit/blob/main/driver/driver_test.go) and compared
against the full profile by the conformance suite.

## Errors and classification

Errors crossing the port must preserve enough information for the core to make
portable decisions.

### Sentinel errors

Use the shared sentinels for portable conditions, including:

- `ErrUnsupported` for an unavailable optional operation;
- `ErrAlreadySettled` for a repeated per-delivery settlement;
- `ErrDeliveryLost` for a delivery the broker took back or gave to another consumer;
- `ErrDrainTimeout` when consumer finalization exceeds its context;
- `ErrResourcesOutstanding` when close order is unsafe; and
- `ErrDestinationMissing` when a physical destination is absent.

Drivers may wrap these errors so `errors.Is` remains useful.

### Classified errors

Implement [`ClassifiedError`](https://github.com/bktrung/brokerkit/blob/main/driver/errors.go), or return the standard
[`driver.Error`](https://github.com/bktrung/brokerkit/blob/main/driver/errors.go), for errors where the core needs a
portable class:

- `KindTransient` - retryable network, timeout, or leader-election failure;
- `KindFatal` - authentication, protocol, or unrecoverable resource failure;
- `KindNotFound` - missing destination;
- `KindTooLarge` - physical message or header limit;
- `KindPermission` - authorization failure; and
- `KindNotification` - routine lifecycle notification, not a failure.

`driver.Classify` treats an unclassified error as transient and reports that it
was unclassified. This conservative fallback keeps a transport failure from
being mistaken for success, but drivers should classify known errors at the
boundary and preserve the broker cause through `Unwrap`.

`PublishError` aggregates per-message causes. Its `Kind` is the most severe
classification among the failed indexes, not counting notifications, so it is
`KindTransient` only when every other failure is transient. When every cause is
a notification, `Kind` is `KindNotification`.

The rules are exercised by [`driver/driver_test.go`](https://github.com/bktrung/brokerkit/blob/main/driver/driver_test.go)
and the provider error tests.

## Context cancellation

Every operation that can block accepts a context. A driver must:

- stop waiting when the context is done;
- return a context-aware or port-classified error rather than reporting a
  successful operation that did not complete;
- leave resources in a state the caller can reason about after cancellation;
- keep a canceled `Close` from corrupting the producer/connection state when
  the provider allows the resource to remain usable; and
- preserve the distinction between caller cancellation, drain timeout, and a
  broker failure.

A broker client may ignore the context. RabbitMQ's socket write does, and a broker
under a memory alarm stops reading, so the write can hang. The RabbitMQ driver
runs that write apart from the caller, which leaves when its context ends:

- `Publish` gives the write its own copy of the body, because the write can outlive
  the call. The outcome is unknown, and the message can still arrive.
- `Ack` and `Nack` keep the delivery settled after a timeout. Repeating the same
  call waits for the same write; a different one gets `ErrAlreadySettled`. If the
  write fails, the delivery can be settled again.

`Open` must not return an unusable connection after its context expires.
`Consumer.Stop`, `Drain`, and `Release` must honor their contexts while
preserving their different ownership promises. The conformance drain and
publication groups exercise cancellation and post-cancellation usability.

## Acknowledge, nack, release, and successor publication

These operations are related but must never be conflated:

| Operation | Scope | Meaning | Durability/ownership promise |
| --- | --- | --- | --- |
| `Settler.Ack` | One delivery | The core has completed the intended handling path. | Removes the original only after the driver accepts the ack. |
| `Settler.Nack` | One delivery | Ask the broker to requeue or apply its failure policy. | Uses `NackOptions`; requeue is not a successful handler disposition. |
| `Consumer.Release` | All outstanding deliveries on one consumer | Abandon without settling so the broker can redeliver. | No committed-position durability promise; must preserve redelivery. |
| `Producer.Publish` to a retry/DLQ destination | New successor message | Create a durable replacement copy. | It is not settlement of the source; the core settles the source only after successor success. |

The settle-last rule belongs to the core, but drivers must provide the
semantics that make it possible: a successful producer result must mean durable
acceptance, `Ack` must settle only the named delivery, `Nack` must honor the
requested requeue policy, and `Release` must not commit past unsettled work.
The complete core ordering is documented in
[Consume flow](/development/consume-flow).

## Core independence and implementation boundary

The root package and `internal/**` must not import concrete driver packages or
broker clients. The `driver/` port outside conformance is standard-library-only.
Each concrete driver may import the port, its own broker client, and permitted
shared support, but not another concrete driver. The conformance package tests
the port and never imports a concrete adapter.

These rules are enforced by the `depguard` configuration in
[`.golangci.yml`](https://github.com/bktrung/brokerkit/blob/main/.golangci.yml) and [`make verify-agnostic`](https://github.com/bktrung/brokerkit/blob/main/Makefile).
Do not add a broker convenience path to the core to work around an incomplete
driver; add or correct the port contract when the behavior is genuinely
portable.

## Before declaring a driver complete

Use this checklist as a handoff to the conformance page:

1. `Driver` is stateless, concurrent-safe, and reports a pessimistic static
   capability ceiling.
2. `Open` honors context and returns only a usable `Conn`.
3. Live capabilities never exceed the static declaration.
4. Producer publication and close honor durable acknowledgment and
   cancellation rules.
5. Consumer messages/errors channels, drain, stop, release, pause/resume, and
   lag follow the port distinctions.
6. Every inbound delivery has a valid, exactly-once `Settler` boundary.
7. Topology declare/verify/none policies are implemented without deleting or
   silently skipping requested objects.
8. Driver errors preserve sentinel identity, classification, and broker causes.
9. All core-selected effective capability profiles are honored.
10. The driver passes the shared contract suite and provider-specific tests.

Continue with [Driver conformance](/development/driver-conformance) for the shared
harness, profiles, behavior vectors, provider fixtures, and run commands.
