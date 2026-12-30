# Architecture

BrokerKit keeps its delivery rules in the root package and gives every broker operation
to the driver port and its adapters. This maintainer map explains where
responsibilities live and which boundaries are deliberate. The source and tests
remain authoritative for current behavior; use the links below to inspect the
implementation when a detail matters.

Read this page when you need to locate a change, understand a dependency rule,
or decide whether a behavior belongs in the core SDK or in a driver.

## System shape

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 24, "rankSpacing": 40}}}%%
flowchart TB
    APP[Application]
    CORE[brokerkit]
    CODEC[codec/]
    INTERNAL[internal/]
    PORT[driver/]
    OBS[brokerkit.Observer]
    OTEL[otelkit/]
    INMEM[inmem]
    RABBIT[rabbitmq]
    KAFKA[kafka]
    BROKER[(External broker)]

    APP --> CORE
    CORE --> CODEC
    CORE --> INTERNAL
    CORE --> PORT
    CORE --> OBS
    OBS --> OTEL
    PORT --> INMEM
    PORT --> RABBIT
    PORT --> KAFKA
    RABBIT --> BROKER
    KAFKA --> BROKER
```

| Package | Role |
| --- | --- |
| `brokerkit` (root) | Public API and orchestration |
| `codec/` | Payload codecs |
| `internal/` | Portable runtime primitives |
| `driver/` | Broker-independent port |
| `brokerkit.Observer` | Observer port; `otelkit/` is its OpenTelemetry adapter |
| `drivers/inmem/` (inmem) | Reference driver |
| `drivers/rabbitmq/`, `drivers/kafka/` | Broker adapters |

## Runtime paths at a glance

The public path is the same regardless of the connected driver: the root
package builds the message or handler-facing event, and the driver translates
the port operation into broker work.

### Publish path

```mermaid
%%{init: {"sequence": {"actorMargin": 24, "width": 100}}}%%
sequenceDiagram
    participant App
    participant P as Publisher
    participant C as Codec
    participant E as Envelope
    participant D as Producer
    participant B as Broker

    App->>P: Publish(type, payload)
    P->>C: Encode(payload)
    P->>E: build envelope
    E-->>P: headers
    P->>D: Publish(OutboundMessage)
    D->>B: Write, await confirm
    B-->>D: Confirm or failure
    D-->>P: Result
    P-->>App: Event ID or error
```

See [Publish flow](/development/publish-flow) for the complete path,
including topology, producer admission, and close interaction.

### Consume path

```mermaid
%%{init: {"sequence": {"actorMargin": 24, "width": 100}}}%%
sequenceDiagram
    participant B as Broker
    participant D as Consumer
    participant R as Runner
    participant S as Scheduler
    participant W as Worker
    participant H as Handler
    participant P as Producer

    B->>D: Delivery
    D->>R: message + settler
    R->>S: enqueue in lane
    S->>W: next delivery
    W->>H: Decode and invoke
    alt success or Drop
        W->>D: Ack original
    else retryable failure
        W->>P: Publish retry copy
        W->>D: Ack original
    else dead-letter outcome
        W->>P: Publish DLQ copy
        W->>D: Ack original
    end
```

A dead-letter outcome is a terminal failure, a panic, a decode failure, an expiry, or an unmatched event under the dead-letter policy. Both successor copies are published with a durable confirmation before the original is acked.

See [Consume flow](/development/consume-flow) and
[Lifecycle and shutdown](/advanced-topics/lifecycle-and-shutdown) for
dispatch, settlement, reconnect, and drain behavior.

The verification packages sit beside the runtime and point at what they exercise:

```mermaid
flowchart TB
    CONFORMANCE[driver/conformance/<br/>port contract suite]
    TESTKIT[testkit/<br/>deterministic test client]
    TOOLS[tools/<br/>API and compatibility checks]
    CORE[Root package brokerkit]
    PORT[driver/ port]
    INMEM[drivers/inmem/]

    CONFORMANCE --> PORT
    TESTKIT --> CORE
    TESTKIT --> INMEM
    TOOLS -. verifies .-> CORE
    TOOLS -. verifies .-> PORT
```

The root package owns the SDK contract exposed to an application. It selects
portable behavior from the driver port, while concrete drivers translate that
behavior into broker operations. The root package does not import concrete
drivers or broker clients.

The in-memory driver is both a deterministic reference implementation and the
foundation of `testkit`. RabbitMQ and Kafka provide connected broker adapters;
their broker clients stay inside their respective packages.

Observability follows the same boundary. The core emits lifecycle events through
`brokerkit.Observer` and the optional `TraceInjector`, but never imports OpenTelemetry.
`otelkit` is the built-in adapter in its own package, outside the core. See the
[Observer guide](/basics/observer) for the adapter contract and the
[Observer event reference](/development/observer-events) for the generated event
vocabulary.

## Package ownership

The following map records the real responsibility boundaries. It is intentionally
not a complete file inventory; package documentation and source declarations
own the details.

| Package | Responsibility | Start here |
| --- | --- | --- |
| `.` (`package brokerkit`) | Public API, configuration, client lifecycle, publishing, subscriptions, runners, event/envelope types, observer events, trace injection, routing, errors, and capability limits | [`client.go`](https://github.com/bktrung/brokerkit/blob/main/client.go), [`publisher.go`](https://github.com/bktrung/brokerkit/blob/main/publisher.go), [`observer.go`](https://github.com/bktrung/brokerkit/blob/main/observer.go), [`subscription.go`](https://github.com/bktrung/brokerkit/blob/main/subscription.go), [`runner.go`](https://github.com/bktrung/brokerkit/blob/main/runner.go), [`worker.go`](https://github.com/bktrung/brokerkit/blob/main/worker.go) |
| `codec/` | Broker-independent payload codec interface with JSON and raw-bytes implementations | [`codec/codec.go`](https://github.com/bktrung/brokerkit/blob/main/codec/codec.go) |
| `codec/protobuf/` | Protocol Buffers payload codec, the only SDK package that imports the Protocol Buffers runtime directly | [`codec/protobuf/protobuf.go`](https://github.com/bktrung/brokerkit/blob/main/codec/protobuf/protobuf.go) |
| `driver/` | Broker port: connection, producer, consumer, settlement, administration, topology, capabilities, enqueue time, backlog, messages, and driver errors | [`driver/driver.go`](https://github.com/bktrung/brokerkit/blob/main/driver/driver.go), [`driver/enqueue.go`](https://github.com/bktrung/brokerkit/blob/main/driver/enqueue.go), [`driver/capability.go`](https://github.com/bktrung/brokerkit/blob/main/driver/capability.go), [`driver/topology.go`](https://github.com/bktrung/brokerkit/blob/main/driver/topology.go) |
| `driver/conformance/` | Broker-independent contract suite that exercises a candidate driver through the port | [`driver/conformance/run.go`](https://github.com/bktrung/brokerkit/blob/main/driver/conformance/run.go), [`driver/conformance/manifest.go`](https://github.com/bktrung/brokerkit/blob/main/driver/conformance/manifest.go) |
| `internal/clock/` | Real and manually advanced clocks used to keep timing behavior testable | [`internal/clock/clock.go`](https://github.com/bktrung/brokerkit/blob/main/internal/clock/clock.go) |
| `internal/retry/` | Backoff tiers, delay resolution, and retry sanity checks | [`internal/retry/ladder.go`](https://github.com/bktrung/brokerkit/blob/main/internal/retry/ladder.go) |
| `internal/sched/` | Bounded weighted lanes, deadline promotion, and scheduling fairness | [`internal/sched/scheduler.go`](https://github.com/bktrung/brokerkit/blob/main/internal/sched/scheduler.go) |
| `internal/dispatch/` | In-flight delivery accounting | [`internal/dispatch/registry.go`](https://github.com/bktrung/brokerkit/blob/main/internal/dispatch/registry.go) |
| `internal/lifecycle/` | Runner lifecycle state machine and transition validation | [`internal/lifecycle/state.go`](https://github.com/bktrung/brokerkit/blob/main/internal/lifecycle/state.go) |
| `internal/kafka/` | Standard-library-only Kafka timeout rules shared by core configuration validation and Kafka consumer admission | [`internal/kafka/drain.go`](https://github.com/bktrung/brokerkit/blob/main/internal/kafka/drain.go) |
| `internal/util/` | Small helpers shared by the broker drivers, such as TLS setup and loopback checks | [`internal/util/`](https://github.com/bktrung/brokerkit/tree/main/internal/util) |
| `internal/version/` | The SDK release recorded in the running binary, reported to brokers and telemetry | [`internal/version/version.go`](https://github.com/bktrung/brokerkit/blob/main/internal/version/version.go) |
| `internal/bench/` | Benchmark harness that drives a client through the public API | [`internal/bench/bench.go`](https://github.com/bktrung/brokerkit/blob/main/internal/bench/bench.go) |
| `internal/testhook/`, `internal/testlayout/` | Test support: clock injection for this module's tests, and the check that integration build tags match file names | [`internal/testhook/testhook.go`](https://github.com/bktrung/brokerkit/blob/main/internal/testhook/testhook.go), [`internal/testlayout/layout_test.go`](https://github.com/bktrung/brokerkit/blob/main/internal/testlayout/layout_test.go) |
| `internal/wire/` | Wire header names shared by the envelope codec and the RabbitMQ property mapping | [`internal/wire/headers.go`](https://github.com/bktrung/brokerkit/blob/main/internal/wire/headers.go) |
| `otelkit/` | Application-owned OpenTelemetry metrics, spans, and trace propagation adapter for `brokerkit.Observer` | [`otelkit/doc.go`](https://github.com/bktrung/brokerkit/blob/main/otelkit/doc.go), [`otelkit/observer.go`](https://github.com/bktrung/brokerkit/blob/main/otelkit/observer.go) |
| `drivers/inmem/` | Deterministic in-memory broker, including topology, delivery, settlement, and fault behavior for tests | [`drivers/inmem/inmem.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/inmem/inmem.go) |
| `drivers/rabbitmq/` | RabbitMQ transport, topology, management, settlement, reconnect, and broker-specific tests | [`drivers/rabbitmq/rabbitmq.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/rabbitmq/rabbitmq.go) |
| `drivers/kafka/` | Kafka transport, classic consumer groups, topology, offsets, rebalancing, and broker-specific tests | [`drivers/kafka/kafka.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/kafka.go) |
| `testkit/` | Black-box handler-test client backed by the in-memory driver and a fake clock | [`testkit/testkit.go`](https://github.com/bktrung/brokerkit/blob/main/testkit/testkit.go) |
| `tools/` | API-diff checks for public packages, the observer reference generator, and the test of `otelkit` against OTLP | [`tools/apidiff/normalize.go`](https://github.com/bktrung/brokerkit/blob/main/tools/apidiff/normalize.go), [`tools/observerevents/main.go`](https://github.com/bktrung/brokerkit/blob/main/tools/observerevents/main.go), [`tools/otlpboundary/`](https://github.com/bktrung/brokerkit/tree/main/tools/otlpboundary) |

## Ownership of the runtime

The runtime objects have distinct owners:

| Object | Owns |
| --- | --- |
| `Client` | one live connection, shared producer, runners, lifecycle admission |
| `Publisher` | application publish calls; delegates state to `Client` |
| `Subscription` | handler-facing policy and callbacks |
| `Runner` | one subscription's consumer, fetcher, scheduler, workers, and drain |
| `driver.Conn` | live broker resources |
| `driver.Producer` | durable publish acknowledgement |
| `driver.Consumer` | broker delivery and transport lifecycle |
| `driver.Settler` | broker-specific ack/nack operation for one delivery |

The public root package coordinates the runtime, but each concern has one
primary owner:

- **Client and lifecycle:** `client.go` owns the connected driver, shared
  producer, runner registry, and client close phases. `admission.go` decides
  whether new publishes and consumers may start. `reconnect.go` owns connection replacement and runner
  re-entry. The shutdown semantics are explained in
  [Lifecycle and shutdown](/advanced-topics/lifecycle-and-shutdown).
- **Publishing:** `publisher.go` builds outbound messages from application
  events, codec output, envelope headers, and logical routing options.
  `admission.go` lets the call in, and durable publication belongs to
  `driver.Producer`. See [Message](/basics/message) for the public
  envelope model and [Pub/sub](/basics/pubsub) for application-level use.
- **Consuming:** `subscription.go` resolves and validates subscription policy;
  `runner.go` owns runner generations and drain, `runner_consumer.go` the driver
  consumer, `dispatch.go` fetching and scheduling, `worker.go` and
  `handler_call.go` handler decisions, `successor.go` successor publication, and
  `settlement.go` settlement. The driver owns transport delivery
  and the per-message settler.
- **Scheduling and ordering:** `internal/sched` selects work from bounded
  lanes; `dispatch.go` runs the handler workers, `ordered_dispatch.go` keeps per-key
  order, and `internal/dispatch` counts in-flight deliveries. User-visible behavior is described in
  [Ordering and scheduling](/advanced-topics/ordering-and-scheduling).
- **Settlement and failure routing:** `worker.go` classifies handler errors and
  `internal/retry` resolves tiers and delays;
  `successor.go` publishes retry or dead-letter successors and `settlement.go`
  settles the source delivery. The [Failure handling](/advanced-topics/failure-handling)
  guide describes the application-facing policy.
- **Topology:** the core resolves logical BrokerKit topics, retry lanes, dead-letter
  lanes, and subscription destinations into `driver.TopologySpec`. The driver
  translates that specification into broker objects through `driver.Admin`.
  See [Topology and capabilities](/advanced-topics/topology-and-capabilities).
- **Observability:** `observer.go` defines the public observer port; the core
  emits lifecycle events from publish, consume, settlement, drain, reconnect,
  backlog, and scheduling paths. `otelkit` implements that port for application-owned
  OpenTelemetry providers. See [Observer](/basics/observer) and
  [Observability](/advanced-topics/observability).

The implementation walkthroughs are [Publish flow](/development/publish-flow)
and [Consume flow](/development/consume-flow). The provider guide remains a
useful companion page for adapter-specific notes and broker operations.

## Dependency and import boundaries

These boundaries keep the SDK broker-agnostic and are enforced by the
`depguard` configuration in [`.golangci.yml`](https://github.com/bktrung/brokerkit/blob/main/.golangci.yml) through
[`make verify-agnostic`](https://github.com/bktrung/brokerkit/blob/main/Makefile):

- The root package and `internal/**` may depend on the port and portable
  standard-library code, plus narrow standard-library-only rule helpers shared
  with a driver. For example, `internal/kafka` owns the scalar timeout rule
  shared by core validation and Kafka consumer admission. Neither the root nor
  `internal/**` may import `drivers/**` or a broker client.
- `driver/**` outside `driver/conformance/**` is a standard-library-only port.
- A concrete driver may import the standard library, the shared `driver` port,
  its own broker client, and the few `internal/` helpers its `depguard` rule
  lists. It must not import another concrete driver.
- Only `otelkit` may import OpenTelemetry. The core, `cmd/`, and the examples
  may not.
- `driver/conformance/**` tests the port and must not import a concrete driver.
- `testkit/` may use the SDK, `drivers/inmem`, the shared clock, and test
  support; it is not a second broker abstraction.
- Examples may select a driver, but application code must reach the broker
  through BrokerKit rather than using a broker client directly.

If a change appears to require crossing one of these boundaries, first decide
whether the behavior belongs in the portable port, the core, or the concrete
driver. Do not bypass the boundary to make one provider convenient.

## Non-negotiable invariants

These are design constraints, not a description of every implementation detail.
The linked source and tests are the executable authority.

### Drivers do not leak broker clients into core

The core depends on `driver` interfaces and portable message/configuration
types. Broker syntax, client objects, acknowledgements, offsets, and management
APIs remain inside `drivers/*`. This keeps the application-facing API generic
and lets the same runtime use in-memory, RabbitMQ, or Kafka transports.

Core configuration may validate relationships between driver options, and may
share a standard-library-only scalar rule with the matching adapter. It must
not use broker client types or broker APIs to perform that validation.

The import boundary is checked by `make verify-agnostic`; the port itself is
defined in [`driver/driver.go`](https://github.com/bktrung/brokerkit/blob/main/driver/driver.go).

### Successors are published before the source is acknowledged

Retry and dead-letter handling use successor messages. The worker must complete
the successor publication handoff before acknowledging the original delivery.
This prevents the source from being lost when the replacement was not durably
accepted, while still allowing duplicates if acknowledgement or connection
state is uncertain. While a successor cannot be published, the subscription
starts no new delivery and keeps trying.

The implementation path is in [`successor.go`](https://github.com/bktrung/brokerkit/blob/main/successor.go) and
[`settlement.go`](https://github.com/bktrung/brokerkit/blob/main/settlement.go). The ordering is protected by
[`settlement_test.go`](https://github.com/bktrung/brokerkit/blob/main/settlement_test.go) and the retry
bridge tests in [`successor_test.go`](https://github.com/bktrung/brokerkit/blob/main/successor_test.go).

### Delivery is at least once

BrokerKit provides at-least-once delivery: connection failures, uncertain settlements,
releases, and process restarts may redeliver a message with its stable identity.
BrokerKit does not deduplicate application effects.

See [Failure handling](/advanced-topics/failure-handling) and
[Consume flow](/development/consume-flow#settle-last-ordering) for the
settlement boundaries and failure cases.

### Handlers must be idempotent

Handlers must tolerate the same event more than once because BrokerKit does not own the
application's effect store or deduplication policy.

See [Failure handling](/advanced-topics/failure-handling) and
[Ordering and scheduling](/advanced-topics/ordering-and-scheduling#hot-keys-and-abandoned-handlers)
for equal-key execution limits.

### Capabilities may be reduced at runtime

`driver.Driver` exposes static capabilities, while `driver.Conn` reports the
capabilities available on the live connection. The core can further select a
portable effective profile, including the strict profile, so native features
must be treated as optimizations rather than new semantics.

The core must preserve required behavior when a native capability is absent and
must expose physical limitations instead of silently claiming support. See
[`driver/capability.go`](https://github.com/bktrung/brokerkit/blob/main/driver/capability.go),
[`limits.go`](https://github.com/bktrung/brokerkit/blob/main/limits.go), and
[Topology and capabilities](/advanced-topics/topology-and-capabilities).

### BrokerKit owns logical routing; drivers own physical destinations

The core decides the logical topic, subscription, retry tier, dead-letter
family, and the resulting `driver.TopologySpec`. A driver receives physical
destination names and translates them into exchanges, queues, partitions,
consumer groups, offsets, or equivalent broker objects.

Drivers must not reconstruct BrokerKit routing names or infer application policy from
broker-specific defaults. Topology ownership is split deliberately between
the core's logical model and the driver's physical model; the port types are
defined in [`driver/topology.go`](https://github.com/bktrung/brokerkit/blob/main/driver/topology.go).

## How to use this map

For a user-facing behavior, start with the relevant Guides or Concepts page
in the sidebar, then follow its source links. For a runtime
change, read this page first, trace the owning package, and read the nearest
behavioral tests before modifying a boundary.

The maintainer route is:

1. [Architecture](/development/architecture) for object ownership and flow.
2. [Publish flow](/development/publish-flow) or [Consume flow](/development/consume-flow)
   for the message path.
3. [Driver contract](/development/driver-contract) for port behavior and extension rules.
4. [Driver conformance](/development/driver-conformance) for shared contract tests,
   profiles, and provider fixtures.
5. [Drivers and capabilities](/drivers-and-capabilities) for provider
   differences and the current adapter notes.
6. [Source-reading guide](/development/source-reading-guide) for a staged source and test tour.

The development pages are the maintainer route. The root
`ARCHITECTURE.md` remains a stable entrypoint that points here.

## Go further

- [Publish flow](/development/publish-flow) - the outbound message path;
- [Consume flow](/development/consume-flow) - delivery, settlement, drain, and reconnect;
- [Driver contract](/development/driver-contract) - the broker-independent port.
