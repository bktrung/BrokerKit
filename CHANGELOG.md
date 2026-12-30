# Changelog

BrokerKit's notable changes are recorded here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- `codec/protobuf` publishes and reads Protocol Buffers messages as `application/protobuf`. Handlers built
  with `Typed` can take the generated pointer type, such as `*pb.Order`.
- `codec.Bytes` sends an already encoded payload unchanged, with a content type you choose.
- `WithContentType` selects the codec for one message, so one client can publish several formats.
  Before you publish with a new codec, register it in every service that handles the event. A service that
  has a handler but not the codec dead-letters the message.

### Fixed

- An event with an empty body reaches Kafka as an empty value instead of a null one. On a compacted
  topic, Kafka reads a null value as a request to delete the key. The publisher never sends a null
  value now, even when a codec returns nil.

### Changed

- **Breaking:** the JSON codec refuses to publish a `[]byte` or a Protocol Buffers message. It used to send
  them as a base64 string and as JSON. Use `codec.Bytes`, `json.RawMessage` or `codec/protobuf`.
- **Breaking:** an event that no handler matches follows `UnmatchedPolicy` even when its content type has no
  codec. By default it is acknowledged and no copy is kept. It used to be dead-lettered with the reason
  `decode`. An expired or poison message whose content type has no codec now gets the reason `expired` or
  `poison` instead of `decode`.
- The documentation is published at <https://bktrung.github.io/BrokerKit/>, and the README opens with an animated overview.
- The module download is about 1 MB instead of 5 MB. It no longer contains a slide deck and the documentation.

## [0.5.0] - 2026-12-26

### Added

- BrokerKit is licensed under the Apache License 2.0. Earlier versions were published without a license
  file.
- Drivers can report ordering by partition through `driver.Capabilities.OrderedByPartition`, and can
  implement `driver.Starter` to say that a delivery was lost before its handler started. The error is
  `driver.ErrDeliveryLost`.
- `OrderedByPartition` (`mode: orderedByPartition`) handles one delivery at a time from each partition.
  RabbitMQ has no partitions, so `Subscribe` refuses the mode there.
- A delivery that moved to another consumer before its handler started is skipped, and the new
  `delivery_lost` observer event reports it.
- `broker.kafka.maxUncommittedSpan` limits how many offsets of a partition work may run ahead of the last
  stored position. The default is 2000.

### Changed

- **Breaking:** `driver.ConsumerConfig.Ordering` replaces `Exclusive`. This affects only custom drivers
  and code that opens a driver consumer directly: use `driver.OrderingKey` where `Exclusive` was true.
- **Breaking:** on Kafka, one consumer now handles many records of a partition at once. Before, every mode
  handled one record per partition at a time. What to check when you upgrade:
  - `Unordered`, the default, no longer keeps partition order. If you relied on it, set
    `mode: orderedByPartition`. `OrderedByKey` keeps order per key and runs different keys of a partition
    in parallel.
  - Handlers run in parallel within a partition. Protect state that they share, and expect more load on the
    systems they call.
  - A crash can repeat up to `broker.kafka.maxUncommittedSpan` offsets per partition, 2000 by default.
  - A clean stop, a rebalance or a consumer repair can repeat finished records that sit behind an unfinished
    one. With `OrderedByKey` and a busy key, this can happen at every deploy.
  - Slow records of one partition can now occupy every worker. `orderedByPartition` limits each partition to
    one.
- When a Kafka partition's first unfinished record stands in front of others for 30 seconds, the driver
  reports the partition once, through `WithErrorHandler` or an info log. On topics without `LogAppendTime`, this is the
  only signal that a partition does not move.
- **Breaking:** a retry or dead-letter copy that cannot be published pauses the subscription. It no longer ends
  the subscription, and `Run` no longer returns that error. The subscription starts no new message and tries again until the copy is published.
  `Client.Ready` fails meanwhile and gives the cause; `Client.Health` stays nil. Alert on `Ready`, and see
  "When a copy cannot be published" in the failure handling guide.
- **Breaking:** a failed publish makes the client reconnect only if the connection does not answer a ping either. A short
  deadline on a slow broker therefore no longer replaces the consumers.
- **Breaking:** on Kafka, `Publish` returns when its context ends even if the record may already be written. Publishing
  the message again can then create a duplicate. Messages that other callers send to the same partition at that
  moment can be written twice too.
- **Breaking:** when the ack of a handled message fails, only the ack is repeated. The message is no longer requeued, so
  its handler does not run again because of a failed ack alone. A custom driver may refuse a `Nack` after a
  failed `Ack` with `driver.ErrAlreadySettled`.
- **Breaking:** a dropped message is reported even when none of the ack attempts succeeded, and the drop report says so.
  `OnDiscarded` and the error handler can therefore see the same message again if the broker redelivers it.
- The Kafka warning about fewer partitions than delivery slots appears only with `OrderedByPartition`. The
  other modes no longer leave slots idle.
- The driver conformance suite is stricter. A driver that hands out many messages at once is checked for
  messages finished out of order, and settling a delivery after its partition moved must return an error that
  wraps `driver.ErrDeliveryLost`. A driver that never has more than one message of a partition outstanding
  sets the new `conformance.Suite.OnePerPartition`.

### Fixed

- On Kafka, a client that was refused as a producer, because it could not write to any topic, can publish again
  once it has the permission. Before, only a restart helped. The driver replaces just the client it publishes
  with, so consumers keep running.
- On RabbitMQ, a message whose `time` header cannot be read goes to the dead-letter queue and keeps the
  value of that header as text. Before, its dead-letter copy could never be published.
- On Kafka with static membership, an instance that stops no longer removes a replacement that already
  started with the same instance ID from the consumer group.
- The deferred delivery checks of the driver conformance suite no longer fail a correct driver on a slow
  machine or while its consumer is still joining the group.

## [0.4.0] - 2026-12-23

### Changed

- **Breaking:** `brokerkit.New` refuses `WithTopology(TopologyDeclare)` when `Env` is `prod`, as it
  already refused `topology.policy: declare`. A production service that uses the option fails at
  startup; create the topology beforehand and use `TopologyVerify` or `TopologyNone`. A `Config`
  whose own policy is `declare` is now accepted in `prod` when `WithTopology` selects another policy.
- The project is renamed from F1 to BrokerKit. The module path is now
  `github.com/bktrung/brokerkit`, replacing `github.com/bktrung/edm_sdk`, and the root package is
  `brokerkit`, so imports no longer need an alias. The `f1otel` and `f1test` subpackages are now
  `otelkit` and `testkit`.
- Message headers use the `brokerkit` prefix instead of `f1`: `f1attempt` is now
  `brokerkitattempt`, `f1deathreason` is now `brokerkitdeathreason`, and so on for every header,
  including the `f1detail<key>` detail headers.
- The configuration file's root key is `brokerkit` instead of `f1`, and environment overrides use
  the `BROKERKIT_` prefix instead of `F1_` (for example `BROKERKIT_ENV`, `BROKERKIT_SERVICE` and
  `BROKERKIT_SUBSCRIPTIONS_<NAME>_CONCURRENCY`).
- OpenTelemetry metric, span and attribute names use the `brokerkit.` prefix instead of `f1.`, for
  example `brokerkit.messaging.dead_letters` and `brokerkit.attempt`. Error and log messages begin
  with `brokerkit` instead of `f1`.
- RabbitMQ queues declared for `OrderedByKey` subscriptions now set
  `x-single-active-consumer: true` and consume with `exclusive=false` to support zero-downtime
  rolling deploys.
- `driver.ConsumerConfig.Effective` and `driver.ProducerConfig.Effective` are now
  `*driver.Capabilities` so a `nil` pointer (unset) is distinct from a non-nil pointer to an
  all-zero `driver.Capabilities{}` strict-portability profile.
- `brokerkit.TopologyConfig` replaces the dual booleans `AutoCreate` and `VerifyOnStart` with a
  single `Policy TopologyPolicy` field (`topology.policy: declare | verify | none` in YAML;
  `declare` is refused in `prod`, default is `verify`).
- `driver.Consumer` no longer requires `Pause` and `Resume`; those methods moved to the optional
  `driver.Pauser` interface (implemented by `kafka`, `rabbitmq`, and `inmem`).
- `brokerkit.New` now accepts custom `Broker.Driver` names when matched by `WithDriver`. The core
  checks that each `DriverOptions` key starts with the driver's name, and the driver validates the
  rest in `Open`.
- Removed driver-port items that no built-in driver used: `driver.NackOptions.CountAsFailure`,
  `driver.OutboundMessage.Priority`, `driver.PriorityMode` with its constants,
  `driver.Capabilities.NativePriority` and `NativePriorityLevels`, and the `Retryable` methods on
  `driver.Error` and `driver.PublishError`. Compare `Kind()` with `driver.KindTransient` instead of
  calling `Retryable`.
- A consumer error that the driver did not classify is now repaired like a transient one: the
  subscription reopens its consumer on the same connection up to two times before the client
  replaces the connection. It used to replace the connection at once, which interrupted every
  other subscription. The built-in drivers classify their errors, so this affects custom drivers.
- The core no longer asks drivers to scan for orphaned destinations when it opens a consumer or
  replays topology, because it never used the result. `driver.TopologySpec.Scope` is empty in those
  calls; drivers still scan when a caller sets it.
- RabbitMQ consumer errors arrive in the order they happened instead of most serious first.
- Removed `conformance.Report.Pending`, which was always empty, and the "Pending groups" section of
  the Markdown report.
- The conformance capability group runs 13 checks instead of 23. One check covers what ten separate
  declaration checks did, and the two checks of the suite's own report are gone, along with their
  `Report/completeness` and `Report/vector` rows.
- `conformance.Suite.StabilityWindow` sets how long a check watches for something that must not
  happen. The default stays 250 ms.
- Removed the `make check-api-surface` targets. `make check-api-diff` covers the same packages, and
  `make record-api-diff-baseline` now prints the changes it records.
- `make check-api-diff` and `make record-api-diff-baseline` now cover `testkit` via
  `testdata/api-diff/testkit.export`.

### Fixed

- Mainly for code that calls the RabbitMQ driver directly: a consumer `Stop` that overlaps a failing
  `Release` waits for the consumer's readers and keeps to its deadline. It could close the message
  channel while a reader was still running, or wait on a stuck channel close with no limit. The SDK
  calls `Release` only after `Stop` fails or times out, so it is very unlikely to hit this.
- `LoadConfig` rejects unknown keys under `broker.tls` and `broker.sasl`. A misspelled key such as
  `tls.enable` was ignored, which left TLS off without an error.
- A subscription that is draining no longer makes the client replace its connection when releasing
  the consumer fails, so other subscriptions keep running.
- The Kafka consumer no longer pauses a topic when its prefetch budget is full. The pause made the
  client discard buffered records and fetch them again, 24 to 30 times over in a test with eight
  partitions and a budget of eight. A partition can now buffer up to `max(budget, 100)` records or
  4 MiB, whichever comes first, plus one fetch while its handlers are busy.
- A RabbitMQ publish returns at its deadline when the broker stops reading the connection, for
  example under a memory alarm. It used to block until the broker recovered. The message being
  written at that moment can still arrive later, so its outcome is unknown, like any publish that
  ends before its confirm.
- A RabbitMQ `Ack` or `Nack` also returns at its deadline when the broker stops reading the
  connection, with a transient error. The write continues: repeating the same call returns its
  result, and a different one returns `driver.ErrAlreadySettled` until the write fails.
- The RabbitMQ driver validates `rabbitmq.consumerTimeout` and `rabbitmq.managementPort` before it
  dials, so a bad value is a fatal error even while the broker is unreachable.
- The RabbitMQ consumer's `Lag` and `Backlog` use the connection's capabilities when
  `driver.ConsumerConfig.Effective` is nil, instead of returning `driver.ErrUnsupported`.
- `Drain` and `Close` no longer sometimes return "runner cannot drain from lifecycle state starting"
  when the connection is lost while a subscription opens its first consumer.
- `LoadConfig` rejects a list or mapping inside `priorities`. It was silently read as `medium`.
- Observer events and `otelkit` report the host of an endpoint without a scheme more accurately: a
  user name in it is no longer part of `server.address`, and a path or query no longer hides it.
- The in-memory driver replays retained messages to a late `StartEarliest` group in publish order.
  Messages another group still had queued used to come first.
- A RabbitMQ connection attempt that times out during the handshake is always a transient error. It
  was sometimes reported as wrong credentials.
- The Kafka consumer reports a failed group leave on `Errors` before it closes that channel.
- The driver conformance suite runs its pause and resume checks again. They were skipped for every
  driver after `Pause` and `Resume` moved to `driver.Pauser`.

### Upgrade notes

- Replace every import of `github.com/bktrung/edm_sdk` with `github.com/bktrung/brokerkit`, rename
  the `f1`, `f1otel` and `f1test` identifiers to `brokerkit`, `otelkit` and `testkit`,
  then run `go get github.com/bktrung/brokerkit@latest` and `go mod tidy`.
- Rename the `f1:` root key in configuration files to `brokerkit:`, and every `F1_` environment
  variable to `BROKERKIT_`.
- Drain every queue and topic before upgrading. A message written by 0.3.0 carries `f1` headers,
  which this version does not read, so its attempt count, retry state and identity are lost.
- Update dashboards and alerts that query `f1.messaging.*` metrics, or `f1_messaging_*` in
  Prometheus, to the `brokerkit` names.
- RabbitMQ `OrderedByKey` queue migration: existing queues created without
  `x-single-active-consumer` cannot be updated in place (`406 PRECONDITION_FAILED`). Delete and
  recreate them to enable `x-single-active-consumer` rolling deploys; until then, `TopologyVerify`
  reports argument drift and the driver falls back to `exclusive=true` consumers to preserve ordering.

## [0.3.0] - 2026-11-03

### Added

- `Client.Ready` reports readiness only once the client is healthy and every registered
  subscription's runner is consuming, so a readiness probe withholds traffic until messages
  can actually be handled. `Client.Health` is unchanged.
- The f1otel observer counts poison messages that F1 acknowledges without retaining a copy in
  `f1.messaging.poison_dropped`, separate from the dead-letter counter, so a drop can be alerted
  on instead of showing up only in logs.
- The Kafka driver documentation states a pre-deploy topic policy checklist for main, retry and
  dead-letter topics: replication factor, minimum in-sync replicas, `cleanup.policy=delete`, and
  retention longer than the longest retry delay.

### Changed

- The module path is now `github.com/bktrung/edm_sdk`, replacing
  `fgit.zapps.vn/zatf2026-be-t3/event-driven-messaging-sdk`. The module is public, so `GOPRIVATE`
  and Git credentials are no longer needed to download it.
- RabbitMQ `Open` refuses a `broker.rabbitmq.vhost` that differs from any endpoint's
  parsed vhost, and SASL credentials set without a mechanism, with a fatal error before dialing.
- Documentation qualifies shutdown, scheduling, ordering, and retry timing guarantees,
  reconciles RabbitMQ publishing with shared confirm channels, and removes duplicate
  analysis and standalone JavaScript simulators.
- The RabbitMQ driver publishes on 16 shared confirm channels and waits for each message's own
  confirmation, instead of holding one of 16 channels for a whole `Publish` call. Publish
  throughput now follows the offered rate until the broker or its disk is the limit: 10,000
  msgs/s at a 5.4 ms median latency where the previous producer reached about 2,500. A cancelled
  publish no longer closes its channel.
- A RabbitMQ destination with a delay has one parking queue, `<destination>.park`, instead of a
  ladder of eight rung queues (`<destination>.park.500ms` to `<destination>.park.64s`) or a
  `<destination>.park.fixed-<N>ms` queue. Every message waits the destination's own delay.
  `EnsureTopology` refuses a delay longer than 2,147,483,647 ms.
- Zero or omitted `broker.defaultPrefetch` selects automatic sizing from the resolved lane
  capacities instead of a fixed 64. A zero or omitted subscription prefetch uses a positive
  `broker.defaultPrefetch` when one is set, and automatic sizing otherwise. A positive
  subscription prefetch overrides it, and an environment zero clears a lower-priority
  subscription value before that fallback. A total above the lane-capacity sum is capped without
  shrinking any destination's window.
- A positive subscription prefetch from 1 to 65535 is valid even below the lane count: the total
  cap limits admission without reducing destination windows.
- Consumers enforce both the subscription's total prefetch and each destination's window over
  the deliveries the SDK has admitted and not yet settled. RabbitMQ broker credit and Kafka fetch
  buffering stay separate from that admission, and RabbitMQ's `brokerPrefetch` cannot bypass
  either ceiling.
- A subscription's `fairness.weights` must be at most 65535 per priority; a larger weight fails
  validation. Weights are ratios, and the bound lets automatic prefetch size every lane exactly:
  large weights used to shrink it, for example to 128 where 512 was right.
- The Kafka driver batches offset commits: the commits that arrive while one request is in
  flight go out together in the next. A settlement still returns only after the request carrying
  its offset finished.
- Deferred conformance measures release lateness from a bracket around publication, excluding
  time spent publishing while retaining the never-early and late-delivery checks.
- Breaking, draft observer API: `FinishEvent.Results` is now `[]ObserverMessageResult`
  (`ID`, `ErrorClass`) instead of `[]MessageResult`, so observers no longer receive raw
  per-message errors. An observer that checked `Err == nil` checks `ErrorClass == ""` and
  `ID != ""` instead. `PublishBatch` results and `MessageResult.Err` returned to the application
  are unchanged.
- `f1.New` refuses an f1otel observer that is already attached to another live Client. Create
  one `f1otel.New` per Client and share the OpenTelemetry providers between them. An observer
  opts in through the new optional `f1.ObserverBinder` interface; the binding is released when
  `Close` completes terminal shutdown or when `New` fails.
- Kafka retry and dead-letter topics that F1 creates use `cleanup.policy=delete`, and topology
  setup now refuses to start a subscription whose retry or dead-letter topic compacts: on an
  existing compacting topic the subscription fails with an error naming the topic and the setting
  to change. Reading a topic's effective policy needs the `DescribeConfigs` ACL; without it,
  startup fails with a permission error.
- A subscription fails, and `Health` names it, when the handlers or dead-letter callbacks that
  are still running past their own deadline reach its `Concurrency`. A handler counts once it is
  still running four times past its `HandlerTimeout` (a dead-letter or discard callback, one
  second past its deadline) and stops counting when it returns. The limit is a trigger, not a
  hard cap: work already started can exceed it briefly. Raise `HandlerTimeout` for handlers that
  are slow but finish.
- After eight retired connections or discarded producers fail to close, the next reconnect is
  refused: the client stops publishing, subscriptions stop, and `Health` reports
  `f1: N retired connections failed to close`, so a restart is required. While the client runs,
  a background loop retries a failed close with growing waits; a caller-issued `Close` does not
  start background retries of its own.
- YAML configuration is parsed with `go.yaml.in/yaml/v3`, the maintained continuation of the
  archived parser. The config format and every `f1` config key are unchanged; only the module
  path a dependency audit sees changed.
- Documentation states the poison-quarantine loss exceptions: F1 acknowledges a poison message
  without keeping a copy when it has no dead-letter route, the broker refuses the copy as too
  large, or the copy's headers cannot be encoded, and the guide says how to avoid each case.
- RabbitMQ documentation corrects how the 4.3 delivery limit counts: a graceful shutdown, which
  returns unstarted messages with a requeue nack, does not use up a message's broker retries,
  while losing the channel or connection does.
- Direct dependencies move to their newest releases: `github.com/twmb/franz-go` v1.21.6 to
  v1.22.2, `github.com/twmb/franz-go/pkg/kadm` v1.18.0 to v1.19.0, `github.com/twmb/franz-go/pkg/kmsg`
  v1.13.1 to v1.15.0, `github.com/rabbitmq/amqp091-go` v1.14.0 to v1.16.0, `github.com/stretchr/testify`
  v1.11.1 to v1.12.1, and the `go.opentelemetry.io/otel`, `otel/metric`, `otel/sdk`, `otel/sdk/metric`
  and `otel/trace` modules v1.45.0 to v1.47.0. Indirect dependencies move too: `klauspost/compress`
  v1.18.7 to v1.20.3, `pierrec/lz4/v4` v4.1.26 to v4.1.33, and `golang.org/x/sys` v0.47.0 to
  v0.49.0. `golang.org/x/crypto` is no longer required.
- The root module no longer requires `golang.org/x/sync`, so applications' go.sum files lose it.

### Removed

- `f1.RetryAfter` and `f1.RetryDelay`. A delayed retry always waits its retry step's delay; a
  handler cannot choose its own.
- `driver.DelayAccuracy` and `driver.Capabilities.DelayAccuracy`. The `native_delay` entry of
  `Client.Limits` now says where a delayed message waits instead of rendering a lateness bound.
- `driver.OutboundMessage.DelayUntil` and `driver.DestinationSpec.FixedDelay`. A destination's
  `Delay` applies to every message published to it.
- `conformance.DeferralModel` and `conformance.Suite.DeferralModel`.
- The driver-flip acceptance's redundant same-checkout source-tree comparison and
  business-tree manifest artifacts. Both broker runs still use the same binaries built once.

### Fixed

- A reconnect failure classified by the driver as non-transient is terminal, just like
  exhausted attempts. Publishes, `Client.Health`, and further reconnect requests return
  that error. After any terminal reconnect failure, `Client.Health` joins the reconnect
  error with stopped-subscription errors; match it with `errors.Is`, not `==`.
- Closing a spare producer created by concurrent first publishes is bounded by
  `Lifecycle.CloseTimeout`, so a stuck broker no longer hangs the publish.
- Dead letters for messages whose envelope cannot be decoded respect the header size
  limit. A message whose dead-letter headers can never fit is dropped and reported,
  and consumption continues.
- `Envelope.EncodeHeaders` no longer sheds `datacontenttype` to fit the header size
  limit. Headers that cannot fit with it return `ErrEnvelopeTooLarge`.
- RabbitMQ management uses the AMQP-parsed URI login, including defaults, or the selected
  PLAIN/AMQPLAIN SASL identity. EXTERNAL retains the URI login for management.
- RabbitMQ `Open` bounds TCP connect, TLS and AMQP handshakes by the connect timeout, so a peer
  that accepts TCP but never answers no longer hangs connection setup. A cancelled connect
  closes its socket at once instead of leaking it.
- RabbitMQ consumer `Stop` and `Release` share one teardown. A concurrent or repeated call
  returns success only after the consumer is unregistered from its connection and `Messages`
  and `Errors` are closed, so closing the connection afterwards no longer fails.
- A runner drained while waiting for a connection rebuild completes its terminal
  consumer teardown before `Run` returns, including when reconnect has already
  released the consumer.
- RabbitMQ management 401/403 responses are classified as permission errors and no longer retried.
- Reconnect retains retired resources after close errors or timeouts, preserving
  producer/consumer-before-connection order. `Client.Close` returns an error until every
  retired teardown succeeds, rejoining running attempts or retrying failed retirements
  once per caller-issued close without background retries. Each retirement wait has its
  own `Lifecycle.CloseTimeout` bound.
- Kafka drain and release fence settlement-side handoffs as well as polling, so an in-flight
  handoff cannot send after drain returns.
- The RabbitMQ consumer's `Stop` and `Release` wait for their goroutines only as long as the
  caller's context allows. A `Release` that ends on its context leaves the consumer registered,
  and the next `Release` finishes the teardown instead of the first being reported as done.
- A RabbitMQ consumer `Stop` whose drain succeeded no longer returns `ErrDrainTimeout` when its
  deadline passes just after the drain. It finishes the shutdown and closes the consumer's lanes.
- A RabbitMQ consumer `Stop` that takes over the shutdown of a failed `Release` is bounded by its
  own context, and returns a retryable `ErrDrainTimeout` if that context ends. A `Stop` racing a
  `Release` no longer waits on reader goroutines that only the `Release` could end.
- The Kafka consumer clears a delivered record's slot in its pending queue, so the delivered
  record and its fetch data can be freed sooner.
- f1otel metrics no longer carry `f1.priority=medium` when the priority is unknown: a
  `PublishBatch` of mixed priorities, or an abandoned stage. The new `FinishEvent.PriorityKnown`
  field reports whether `Priority` carries the stage's delivery lane; F1 sets it on every Finish
  that has one. A batch's topic and priority are resolved independently. Metrics and spans name
  the consumer group by the same rule: `ConsumerGroup`, else `Subscription`.
- The Kafka consumer re-arms its head-hold timer after it fires for a held retry whose destination
  is paused, so the next held retry is delivered when its own delay elapses instead of waiting for
  unrelated traffic.
- The RabbitMQ orphan scan folds a parking queue into its parent only when the parent is itself in
  the caller's scope. An out-of-scope parent is no longer reported, and the parking queue is
  reported under its own name with its own count.
- A Kafka backlog read whose context ends while another probe holds the shared backlog client
  returns without waiting for that probe, instead of outliving the deadline the core puts on each
  backlog poll.
- The RabbitMQ driver refuses a message whose correlation ID, message ID, type or content type is
  longer than 255 bytes as too large, before anything is written, instead of letting the AMQP client
  close the whole shared connection.
- A RabbitMQ consumer lane's channel death is reported even when it lands before the lane's
  watcher goroutine runs, and a transient close error survives a full error buffer of consumer
  cancel notices, so the core repairs a lane that used to die silently.
- An in-memory purge resets the destination's dispatch bookkeeping, so a message published right
  after the purge is delivered with its enqueue time and key instead of being skipped.
- RabbitMQ Open classifies a refused login as a permission error and stops retrying once every
  endpoint has kept refusing for about 5 seconds of attempts, and every timeout exit keeps the
  broker's cause. A queue delete refused with 403 during prune is reported as a permission error
  instead of a transient one.
- A Kafka requeue that races a partition revoke no longer frees the same in-flight slot twice, so
  the consumer keeps to its Prefetch limit during rebalances.
- The RabbitMQ driver refuses a message whose custom header name makes its AMQP table key longer
  than 255 bytes as too large, before anything is written, instead of letting the client close the
  whole connection.
- A retry ladder with a multiplier below 1 decays below MaxInterval when its first delay is already
  at or above the cap (30s, 15s, 7.5s instead of 30s, 30s, 30s), and a delay that decays to zero
  stays at zero.
- RabbitMQ subscription validation refuses a handler timeout so large that three times it
  overflows, instead of accepting it.
- RabbitMQ channel opens no longer hold the connection lock: a broker that never answers an open
  no longer freezes shutdown or every other call on that connection, and each caller stops waiting
  when its own deadline ends.
- A RabbitMQ connection close started again after a cancelled one now reports closed only once the
  socket is really shut, instead of reporting success while the close is still in progress.
- A failed RabbitMQ consumer reattach ends the consumer's generation and rebuilds it, so a deleted
  queue that comes back resumes consumption instead of leaving a subscription running with a dead
  lane, and a still-missing queue fails the subscription with the broker's message.
- RabbitMQ publish segment buffers grow with the segment rather than reserving room for the whole
  remaining batch, so a batch of messages without IDs no longer allocates gigabytes.
- A Kafka partition revoke commits every revoked partition's settled offsets in one request bounded
  within the rebalance drain, instead of committing them one at a time with no time limit, so a
  slow broker no longer overruns the rebalance deadline.
- A Kafka static-membership leave stops the consumer's group loop first, so a drained pod no longer
  takes its partitions back while shutting down.
- A runner drain that started is joined on every exit from `Run`, including a failure while waiting
  for a connection rebuild, so teardown always completes before `Run` returns.
- Consumer teardown has one owner between a drain and a reconnect: the first caller performs it and
  every later caller waits for and reports its result, so the driver is asked to tear down a
  consumer exactly once.
- Connections and producers whose cleanup fails stay owned by the client and are closed before the
  client finishes, instead of being forgotten and leaked.

### Security

- The Go toolchain and CI image move to Go 1.26.9, which fixes the standard-library
  vulnerabilities `govulncheck` reported. Callers may still build with any Go 1.26 release, though
  an older patch keeps those holes in their own binary.
- The RabbitMQ driver's `github.com/rabbitmq/amqp091-go` dependency moves from v1.13.0 to v1.14.0,
  which fixes GO-2026-6700 that `govulncheck` reported.

### Upgrade notes

- Replace every import of `fgit.zapps.vn/zatf2026-be-t3/event-driven-messaging-sdk` with
  `github.com/bktrung/edm_sdk`, including its `driver`, `drivers/...`, `codec`, `f1test` and `f1otel`
  subpackages, then run `go get github.com/bktrung/edm_sdk@v0.3.0` and `go mod tidy`. The old path is
  not redirected.
- The module requires Go 1.27 or newer, up from Go 1.26. Builds with Go 1.26 no longer compile
  the module, so callers on Go 1.26 must move their toolchain to 1.27 before upgrading F1.
- RabbitMQ: the parking queues 0.1.0 declared, `<destination>.park.<rung>` and
  `<destination>.park.fixed-<N>ms`, are no longer used. Messages already in them still return to
  their destination when their delay ends. `EnsureTopology` reports those queues as orphaned,
  with their message counts. `Prune` refuses such a queue while it holds messages, but a
  destination's own prune checks only `<destination>.park`, not the old queues. Prune the old
  queues once they are empty, and only then the destination their messages return to.

## [0.1.0] - 2026-09-23

### Added

#### Client and lifecycle

- Clients can be constructed with functional options and manage broker connections through an explicit lifecycle.
- The client reconnects after classified transient broker failures and reports the reconnect cause.
- Graceful shutdown drains accepted work through bounded lifecycle phases instead of dropping in-flight messages.
- Drivers can release deliveries not yet acked during drain and expose capability limits to the client.
- A runner drain releases its consumer after any failed `Stop`, so a consumer left registered cannot keep `Client.Close` from finishing.
- A consumer whose `Release` fails is released again by the next `Client.Close`, or before a reconnect closes the connection it was opened on. `Lifecycle.CloseTimeout` bounds every `Release`, including the reconnect and lane-repair paths.
- `Runner.Drain` returns the drain failure that `Run` returns.
- A reconnect replays subscription topologies up to four at a time.
- `Client.Close` waits up to `Lifecycle.CloseTimeout` for a reconnect in progress to stop, and a reconnect bounds the close of the producer and connection it retires by the same limit.
- Driver errors carry operation, kind, retryability, and the wrapped broker error for deliberate recovery decisions.

#### Publishing

- The publisher provides synchronous confirmed publication with topic validation and canonical topic handling.
- Publisher topology controls resolve publish and subscription destinations without exposing broker concepts to handlers.
- Messages use a versioned envelope wire mapping with stable identity, headers, and body data.
- Codec users can register read-side codecs while retaining the built-in JSON codec.
- Fanout capabilities and topology bindings support publish-time and consume-time fanout.
- Batch publication errors identify the first failed message index.
- A message the driver reports as failed without a cause is still reported as failed.
- `WithCodec` rejects two codecs for one content type or name, which would publish with one and read with the other.
- A batch failure report that names an index outside the batch fails the whole batch instead of reporting it as published.
- The `f1producer` header carries `service/env/instanceID`.
- A `PublishError` whose causes are all notifications reports `KindNotification` and is not retryable.
- A publish started while the client reconnects is refused at once, so callers retrying in a loop cannot hold the reconnect back.

#### Consuming and retries

- Subscriptions validate handler-facing configuration before letting a consumer start.
- Handler middleware composes around the worker pipeline without changing the broker-facing port.
- The worker pool dispatches concurrent deliveries and acks each source message only after its handling path finishes.
- Terminal handler notifications include the original message body.
- Error handlers receive driver failures and failures to publish a retry or dead-letter copy through the configured client path.
- A failed retry or dead-letter copy reaches the error handler as F1's own error wrapping the cause, so `driver.Classify` reports the cause's kind, or no kind for an unclassified cause.
- A not-found, too-large or permission consumer error is reported without ending the generation, and a later fatal error still fails the subscription.
- `driver.ConsumerConfig.DestinationPrefetch` gives each destination's share of the subscription budget, so the Kafka and RabbitMQ adapters split it the way the core counts it.
- A delivery's retry and dead-letter destinations follow the destination it was read from, even when its headers do not decode or name another priority.
- When a retry or dead-letter copy fails to publish and the consumer then refuses to be released, the runner stops instead of fetching on that consumer.
- `driver.Classify` and `*driver.Error` methods accept a typed-nil `*driver.Error` and read it as transient.

#### Dead letters

- Retryable deliveries resolve through destination-specific retry steps before dead-letter routing.
- Handler-attached death details are preserved on the dead-letter copy.
- Fatal consumer errors and undecodable messages are contained as poison outcomes instead of taking down the process.
- When a retry or dead-letter copy fails to publish, the source message is not acked.

#### Priorities and deadlines

- Priority scheduling lets an overdue low-priority lane jump the queue to prevent starvation under sustained higher-priority load.
- The scheduler uses smooth weighted round robin to interleave groups while keeping their configured shares. Each pick scans every group, a small cost that grows with the group count, and in the three-lane benchmark it lowered the medium lane's p95 latency. See [Benchmarks](docs/development/benchmarks.md) for the measurements.
- Deferred deliveries can be held until their due time, with drivers declaring delay accuracy and rounding rules.
- Ordered subscriptions preserve per-key ordering while allowing independent keys to run concurrently.
- Ordered subscriptions reject a `Concurrency x Prefetch` product above 2,097,152 queued entries (64 MiB).
- A delivery's lane wait includes the time it waits for room in a full lane.

#### Kafka driver

- The Kafka driver opens real connections and reports capabilities derived from the broker.
- Kafka provides topology administration, confirmed production, consumer intake, maintenance, and per-message failure reporting.
- Kafka commits each partition's offset past the acked record, skipping offsets Kafka never delivered (compaction, transaction markers, retention), and releases deliveries not yet acked back to the consumer group.
- Kafka endpoints must be `host:port`; `Open` refuses an endpoint containing `://` or `@`, and credentials belong in `broker.sasl`.
- Kafka consumer groups balance ownership by lane and preserve safe ownership transitions across rebalances.
- Kafka rebalances cooperatively by default; `kafka.balancer` selects `cooperative-sticky`, `sticky`, or `range`, and any other value is refused at connection time.
- A Kafka consumer assigned fewer partitions than its subscription's prefetch logs a warning naming the destination, the partitions it holds, the prefetch, and what to scale.
- Kafka can defer fetching records until their due time.
- `lifecycle.rebalanceDrainTimeout` is validated against both `kafka.sessionTimeout` and `kafka.rebalanceTimeout`, and a refusal names the bound it exceeded and both timeout values.
- A Kafka ack or nack that races a draining consumer's partition revoke no longer reads the settler's tracker without its lock.

#### RabbitMQ driver

- The RabbitMQ driver provides connections, per-destination consumers, topology declaration, confirmed publication, and delivery acks and nacks.
- RabbitMQ exposes administrative inspection and conformance support for topology, queue, and consumer state.
- RabbitMQ parks delayed and fixed-delay retry messages in broker-backed delay queues.
- RabbitMQ logs one warning per destination when the quorum queue kind declares a non-durable destination as durable.
- Under `TopologyNone`, RabbitMQ routes retry copies to the fixed-delay parking queue the spec describes, the one an operator provisions.
- RabbitMQ refuses unreadable TLS material at `Open` as a fatal error instead of retrying until the connect timeout.
- The RabbitMQ management client works over TLS when the application replaced `http.DefaultTransport`.
- A failed RabbitMQ consumer re-attach is reported even when a burst of consumer cancels has filled the error buffer.
- RabbitMQ reports no native priority, since it declares no `x-max-priority` queue; the core's per-priority destinations carry priority.
- RabbitMQ detects queue-argument drift and supports management API configuration for topology checks.
- RabbitMQ validates secure remote endpoints and refuses unsafe TLS and plaintext combinations.
- RabbitMQ applies the same endpoint rules whether or not a vhost is present, and refuses a host-less endpoint with a message showing the expected form.
- Kafka and RabbitMQ TLS configuration accepts an explicit server name for certificate verification when an endpoint uses an IP address or alias.
- RabbitMQ verifies each endpoint's certificate against that endpoint's own host name when `TLS.ServerName` is empty, so a failed dial to one node no longer breaks failover to the next.
- A second RabbitMQ consumer `Release` waits for one still in progress instead of reporting success early.

#### In-memory driver and f1test

- The in-memory driver provides a shared broker implementation for deterministic end-to-end SDK behavior.
- f1test provides handler tests with a normal client surface, captured publication and dead-letter output, and an advanceable clock.
- f1test sorts captured messages by the destination kind F1 declared, so a topic with `dlq` in its name counts as published.
- f1test provides an observer recorder for asserting lifecycle event contracts.
- The f1test capture store keeps a pending wakeup when it is drained, so a test waiting on captured output is not stranded by a full buffer.
- `f1test.Client.Advance` reads the release hook under the lock a reconnect writes it under.
- An f1test publish waits at most one second for its destination to be set up, then returns the driver's error, so a publish to a topic nothing declared no longer waits for its context to end.

#### Configuration

- Config and LoadConfig validate startup settings before a client connects to a broker.
- Configuration selects topology policies and validates driver-dependent options against the driver that will run them.
- Broker endpoints, retry settings, lifecycle bounds, and production TLS requirements are validated explicitly.
- A prefetch of zero means unset on every route that can set one, so a file, environment, or explicit zero falls back to the configured default instead of being taken literally.
- The environment and subscription names may use only letters, digits, `-`, and `_`, so two configurations cannot name the same destination and `prod/us` cannot share production's destinations without its checks.
- A retry step longer than 2,147,483,647 ms (about 24.8 days) is rejected at startup.
- Config loading and `Subscribe` run the same subscription checks, so a subscription that loads can subscribe. Both reject two topics that name the same topic, a negative fairness budget, `retryWeightDivisor` or `prefetchFactor`, and an ordered buffer too large to allocate.

#### Observability

- f1.Observer receives events for publish, intake, processing, finishing a message, retry, dead-letter, drain, reconnect, and the driver lifecycle.
- Observer events include backlog samples, enqueue timing, and queue-jump observations.
- f1otel adapts observer events to OpenTelemetry metrics and spans with application-owned providers and configured trace-context propagation.
- f1otel duration metrics carry exemplars linked to the operation span when tracing is enabled and the operation span is sampled.
- f1otel spans carry `server.address` and `server.port` when only tracing is configured.
- Observer events carry logical topic and priority context for publish, receive, finishing a message, retry, dead-letter, backlog, and queue-jump observations.
- Observer events report enqueue timestamps and backlog-head age when the connected driver provides them.
- Per-message log records carry the message's own context, so the lines for a publish, a dispatch, and the finishing of a message can be correlated to that message.
- The user guide documents OpenTelemetry metrics, tracing, enqueue and backlog signals, and PromQL starting points for alerts.
- The user guide documents how the runner's lanes feed prefetch and how queue depth relates to the configured prefetch limit.
- Runnable Go examples cover client publish and consume and f1otel metric setup; the production consumer example adds readiness and signal-driven drain.
- The production consumer example completes its shutdown inside the default grace period and spends part of that time limit flushing telemetry, so the example does not exceed the limit it demonstrates.

#### Tooling

- `make vulncheck` scans the root module and each tools module for known vulnerabilities, stopping on the first failing scan.

### Known limitations

- Delivery is at-least-once; no exactly-once transport or effects, and no SDK deduplication.
- Kafka consumption concurrency is capped by the partition count of the destination.
- On an ordered subscription, a retried message can be delivered after later messages for the same key.
- A delayed retry waits its retry step's fixed delay, and a requested `RetryAfter` rounds to the nearest step, on both brokers.
- Priority scheduling and fairness are tuned for handlers that take roughly 100 ms or longer; at sub-millisecond handler times the scheduler's own cost is visible.
- A handler that ignores cancellation past four times `HandlerTimeout` keeps running after F1 requeues its delivery, so the redelivery can run beside it; handlers must return on context cancellation.
- A dead-letter or discarded callback that ignores its context keeps its goroutine and the event until it returns; the number of such goroutines is not capped.
- RabbitMQ `Purge` and `DescribeTopology` cover only the current parking queues; copies parked under an earlier retry step or delay shape return to the destination when their delay ends.

[Unreleased]: https://github.com/bktrung/brokerkit/compare/v0.5.0...HEAD
[0.5.0]: https://github.com/bktrung/brokerkit/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/bktrung/brokerkit/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/bktrung/edm_sdk/compare/v0.1.0...v0.3.0
[0.1.0]: https://github.com/bktrung/edm_sdk/tree/v0.1.0
