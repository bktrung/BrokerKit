# Troubleshooting BrokerKit

BrokerKit names each failure with a stable error or log message, grouped here by the symptom you see. Start with the symptom, then fix the part that produced it. The messages below preserve the stable BrokerKit error or log text; `%s`, `%d`, `%q`, and `%w` remain where the code formats runtime values.

```mermaid
flowchart TD
    A{Startup error?}
    A -->|yes| B[Startup refuses]
    A -->|no| C{Reconnecting error?}
    C -->|yes| D[Messages redelivered]
    C -->|no| E{Fallback-lane warning?}
    E -->|yes| F[Messages arrive late]
    E -->|no| J{Partition warning?}
    J -->|yes| F[Messages arrive late]
    J -->|no| G{Dead letter?}
    G -->|yes| H[Dead letters]
    G -->|no| I[Messages not delivered]
```

## Startup refuses the configuration

### Drain timeout is rejected

```text
brokerkit: lifecycle.drainTimeout must be positive
```

**Why** `lifecycle.drainTimeout` is negative, so the runner has no valid time limit for a controlled drain. Zero is accepted and selects the 1m default.

**Fix** Set a positive drain timeout, then size handler and broker timeouts around it. See [Run and drain a subscription](/advanced-topics/lifecycle-and-shutdown#run-and-drain-a-subscription).

### Kafka drain time exceeds the session bound

```text
brokerkit: lifecycle.rebalanceDrainTimeout %s exceeds 0.6 x broker.kafka.sessionTimeout %s (broker.kafka.rebalanceTimeout=%s)
brokerkit: lifecycle.rebalanceDrainTimeout %s exceeds 0.6 x broker.kafka.rebalanceTimeout %s (broker.kafka.sessionTimeout=%s)
```

**Why** Kafka must be able to take the partitions away and drain before the coordinator removes the member; BrokerKit rejects a drain bound above 60% of the applicable broker timeout.

**Fix** Lower `lifecycle.rebalanceDrainTimeout`, or raise the Kafka session and rebalance timeouts together. See [Kafka rebalancing](/drivers/kafka#kafka-rebalancing).

### RabbitMQ TLS is rejected

```text
brokerkit: broker.tls.enabled requires an amqps:// endpoint; got %q
rabbitmq: plaintext connection to non-loopback host requires an amqps:// endpoint
```

**Why** RabbitMQ TLS is enabled with a non-AMQPS endpoint, or plaintext AMQP targets a remote host.

**Fix** Use `amqps://` for every remote RabbitMQ endpoint; reserve `amqp://` for loopback development connections. See [RabbitMQ connection and security](/drivers/rabbitmq#rabbitmq-tls).

### Production broker settings are rejected

```text
brokerkit: topology.policy must not be declare in prod
brokerkit: broker.rabbitmq.queueType must be quorum in prod
brokerkit: broker.sasl.mechanism requires broker.tls.enabled in prod
kafka: unsupported SASL mechanism %q
rabbitmq: unsupported SASL mechanism %q; supported mechanisms: PLAIN, AMQPLAIN, EXTERNAL, or empty
brokerkit: broker.rabbitmq.consumerTimeout must be at least subscriptions.%s.handlerTimeout x 3
```

**Why** The production configuration lets BrokerKit create topology, violates a broker-specific safety rule, uses SASL without TLS, selects an unsupported mechanism, or lets RabbitMQ cancel a long-running handler.

**Fix** Set `topology.policy` to `verify` or `none`, use quorum queues, enable TLS before SASL, select a supported mechanism, and set `broker.rabbitmq.consumerTimeout` to at least three times every handler timeout. Recreate queues when their timeout argument is already fixed. See [Production safeguards](/advanced-topics/running-in-production#set-production-configuration).

### RabbitMQ topology inspection cannot reach management

```text
rabbitmq: %s requires the management API at %s (enable the RabbitMQ management plugin, or set rabbitmq.managementPort when management does not listen on the AMQP port plus 10000): %w
```

**Why** Declaring or verifying RabbitMQ topology requires the Management HTTP API, and the configured endpoint is unavailable.

**Fix** Enable the management plugin and make its endpoint reachable, or set `broker.rabbitmq.managementPort` when it uses a non-default port. See [The Management HTTP API is a deployment requirement](/drivers/rabbitmq#the-management-http-api-is-a-deployment-requirement).

## Messages are not delivered

### Ordered mode is rejected

```text
brokerkit: subscriptions.%s: ordered mode needs concurrency x prefetch at most %d, got %d x %d
brokerkit: subscription %s requests ordered_by_key, but feature is unavailable
```

**Why** Ordered delivery either exceeds its bounded buffer or is not provided by the connected driver.

**Fix** Reduce ordered `concurrency` or `prefetch` until the reported product fits, or select a driver and mode that support ordered-by-key delivery. See [Choose the ordering guarantee](/advanced-topics/ordering-and-scheduling#choose-the-ordering-guarantee).

### Prefetch does not provide the expected window

```text
brokerkit configured prefetch exceeds the destination windows
```

**Why** A configured total above the sum of destination windows is effectively capped. A smaller positive total is valid, even below the lane count, and deliberately limits SDK admission.

**Fix** Review the chosen total, concurrency, lane capacities, and driver limits instead of raising prefetch alone. Use automatic sizing when no smaller application backlog budget is needed. See [Configure execution capacity](/advanced-topics/ordering-and-scheduling#configure-execution-capacity).

## Messages arrive late or out of order

### A delivery uses the fallback lane

```text
brokerkit unknown delivery lane; routing to fallback lane
```

**Why** The message could not be mapped to a configured scheduler [lane](/learn/glossary#lane), which indicates a mismatch between subscription inputs, retry topology, or deployed resource names.

**Fix** Compare topics, priorities, [retry steps](/learn/glossary#retry-tier), and [broker queue or topic names](/learn/glossary#physical-destination); repair the configuration or topology rather than relying on fallback routing. See [Dispatch lanes and scheduler](/development/consume-flow#dispatch-lanes-and-scheduler).

### Topology arguments drift from configuration

```text
brokerkit topology argument drift
```

**Why** A broker resource exists, but one or more arguments differ from the requested topology. The broker may therefore apply behavior different from the BrokerKit configuration.

**Fix** Inspect the structured destination, argument, expected value, and actual value; reconcile provisioning or configuration. Recreate immutable broker resources during a planned change. See [Check topology at resource boundaries](/advanced-topics/topology-and-capabilities#check-topology-at-resource-boundaries).

### Kafka has fewer partitions than delivery slots

```text
destination %q has %d partitions, fewer than maxExpectedInstances %d
Kafka consumer holds fewer partitions than the subscription's slot budget; raising the destination's partition count gives this member more of them and re-maps the keys published to it
```

**Why** The first message means that the destination has fewer partitions than the instances you expect, so some instances would receive nothing. The second appears only with `OrderedByPartition`: this consumer owns fewer partitions than it has delivery slots, and each partition runs one delivery, so some slots stay idle.

**Fix** Increase the destination partition count, or review `broker.kafka.maxExpectedInstances` and instance count. If you need order per key and not per partition, use `OrderedByKey`, which has no such limit. Increasing partitions remaps keys, so plan the change. See [Kafka parallelism and partitions](/drivers/kafka#kafka-parallelism-and-partitions).

### A Kafka partition does not move

```text
kafka: partitions do not move past an unfinished record: orders/0 at offset 1204 for 30s with 312 later records fetched
```

**Why** The first unfinished record of the partition has stood in front of others for 30 seconds. Its handler may be slow or stuck, its retry or dead-letter copy may not be publishable, or no worker is free for it. Later records can still finish, but Kafka cannot store that yet: a crash repeats them. Once work is `broker.kafka.maxUncommittedSpan` offsets ahead, the partition stops.

**Fix** Find the record by its topic, partition, and offset, and check its handler. The driver reports each unfinished record once, so a later message about the same partition means that it moved and stopped again. See [How far work may run ahead](/deep-dives/kafka-ack-tracker#how-far-work-may-run-ahead).

### A handler exceeds the stuck thresholds

```text
brokerkit stuck worker
brokerkit worker exceeded stuck threshold
brokerkit: subscription %s leftover goroutine budget exhausted (limit=%d)
```

**Why** A handler remained active through the first stuck phase and then exceeded the cumulative abort threshold, four times `HandlerTimeout`, holding lane capacity while work stops progressing. BrokerKit then gives up on the delivery and requeues it, but Go cannot stop the handler, so it keeps running. The redelivered message can run beside it, repeating its side effects and, on an ordered subscription, overlapping work for the same key. Each such handler also holds its goroutine and the event until it returns. When as many of them are still running as the subscription's `Concurrency`, the subscription fails with the third message; see [Non-cooperative user code](/advanced-topics/failure-handling#non-cooperative-user-code).

**Fix** Inspect the structured subscription and event fields, return promptly on context cancellation, and fix the blocking dependency before increasing the timeout. See [Handler latency near its timeout](/advanced-topics/alerts#handler-latency-near-its-timeout).

### RabbitMQ cancels the consumer

```text
rabbitmq: broker cancelled the consumer for destination %q
```

**Why** RabbitMQ cancelled a consumer, commonly because the queue's consumer-timeout argument expired while a delivery was in progress. BrokerKit then attaches a replacement consumer; when that attach fails because the destination is gone or refuses it, BrokerKit ends the consumer generation and rebuilds the consumer instead, which is the entry below.

**Fix** Compare handler timeout, `broker.rabbitmq.consumerTimeout`, and the queue's existing timeout argument; increase the broker setting and recreate the queue if required. See [RabbitMQ options](/drivers/rabbitmq#rabbitmq-options).

### RabbitMQ cannot reattach to a destination

```text
re-establishing destination %q: ... NOT_FOUND - no queue %q in vhost '/'
brokerkit: subscription %s failed: ... NOT_FOUND - no queue %q in vhost '/'
```

**Why** A lane's consumer was cancelled and its replacement could not attach, because the destination no longer exists or the connected user may not consume from it. BrokerKit ends that consumer generation and rebuilds the consumer, rather than leaving a subscription that reads healthy while one of its destinations silently delivers nothing. A destination that is back by the time the rebuilt consumer opens resumes every lane, including the subscription's other destinations, which pause while the consumer reopens; a destination that is still gone fails the subscription, which `Health` reports.

**Fix** Recreate the destination, or restore the declaration that owns it, and start the subscription again. A destination that returns before the rebuild finishes needs no action, and with `Topology.Policy: TopologyDeclare` the rebuild re-declares it. See [RabbitMQ options](/drivers/rabbitmq#rabbitmq-options).

### RabbitMQ blocks the connection

```text
rabbitmq: connection blocked by broker: %s
```

**Why** RabbitMQ stopped reading from publishing connections, usually because a memory or disk alarm is active. Publishes, acks, and nacks end at their deadlines, and `Health` reports this message.

**Fix** Clear the broker alarm. Treat a publish that ended this way as having an unknown outcome, because the broker can still receive it later. See [When the broker stops reading](/drivers/rabbitmq#when-the-broker-stops-reading).

## Messages are redelivered or duplicated

### The client is reconnecting

```text
brokerkit: client is reconnecting
```

**Why** A transient driver failure is repairing the connection or the runner's [current consumer](/learn/glossary#reconnect-generation). Messages already accepted by the broker may be delivered again once the new consumer starts.

**Fix** Keep handlers idempotent, retry the operation within its caller deadline, and wait for health to recover instead of creating a second subscription. See [Reconnection is not shutdown](/advanced-topics/lifecycle-and-shutdown#reconnection-is-not-shutdown).

### Reconnect attempts are exhausted

```text
brokerkit reconnect attempts exhausted
brokerkit fatal reconnect failure
```

**Why** The reconnect supervisor reached `broker.maxReconnectAttempts` without installing a working connection, or met an error that retrying cannot fix, such as refused credentials. The client keeps that error and does not try again.

**Fix** Restore broker reachability and credentials, then restart the process or create a new client. Inspect the retained health error before treating the process as healthy. See [Reconnection is not shutdown](/advanced-topics/lifecycle-and-shutdown#reconnection-is-not-shutdown).

## Dead letters and drops
### The event codec is unavailable

```text
brokerkit: no codec registered for datacontenttype %q
brokerkit: codec.default %q is not registered
```

**Why** An inbound delivery has a content type with no registered codec, or has an empty content type and the configured default codec is not registered.

**Fix** Register the codec for the published content type, or register the configured default codec for an empty content type. BrokerKit dead-letters the delivery with a copy carrying death reason `decode`; the handler never runs. See [Metadata and the envelope](/basics/message#metadata-and-the-envelope).


### No handler route exists

```text
no handler matched event type
```

**Why** The event reached the unmatched path. With `DeadLetter`, BrokerKit attempts a retained copy; with `Ignore`, it acknowledges without one.

**Fix** Correct the event type or handler registration when the event is valid. Otherwise choose the unmatched policy that matches the intended retention behavior. See [Dead letters and discarded events](/advanced-topics/failure-handling#dead-letters-and-discarded-events).

### A retry or dead-letter copy cannot be published

```text
brokerkit: subscription %s waits to publish a retry or dead-letter copy: %w
brokerkit cannot publish a retry or dead-letter copy; the subscription waits and tries again
brokerkit: %s successor handoff failed: %v
```

**Why** The retry or dead-letter destination does not accept the copy: it is missing, the user may not write to it, or the broker lacks the replicas to confirm it. The cause `publish still running after 5s` means that the broker has not answered yet. The subscription keeps the original message, starts no new one, and tries again at most 30 seconds after each failed attempt. An attempt that gets no answer keeps running until the broker answers, or the subscription drains or reconnects.

**Fix** Repair the destination or its permissions. The subscription continues by itself; do not restart the process, because that repeats finished messages. A missing destination has to be created. A restart does that only with `topology.policy: declare`. On RabbitMQ, check [the broker's own dead-letter queue](/learn/glossary#backstop) after a long wait. See [When a copy cannot be published](/advanced-topics/failure-handling#when-a-copy-cannot-be-published).

### A poison message's copy cannot be kept

```text
brokerkit poison message dropped; no dead-letter route
brokerkit: %s: event_id=%q destination=%q attempt=%d: %s: %w
brokerkit: successor copy cannot be encoded
```

**Why** BrokerKit classified the delivery as poison, lacked a usable dead-letter route, or could not encode the retry or dead-letter copy safely.

**Fix** Repair the dead-letter route or [the broker's own dead-letter queue](/learn/glossary#backstop), validate the codec and content type, and reduce payload or optional header size. Inspect the structured event ID, destination, attempt, reason, and wrapped error. See [Dead letters and discarded events](/advanced-topics/failure-handling#dead-letters-and-discarded-events).

## Shutdown and reconnect

### A shutdown phase times out

```text
brokerkit: shutdown %s phase timed out: %w
```

**Why** A shutdown phase exceeded its lifecycle time limit while waiting for drain, [acks and nacks](/learn/glossary#settlement), publishing, or connection work to finish.

**Fix** Identify the named phase in the structured error, remove the blocking handler or broker dependency, and set a lifecycle time limit that covers the intended work. See [Configure shutdown time limits](/advanced-topics/lifecycle-and-shutdown#configure-shutdown-time-limits).

## Go further

- [Lifecycle and shutdown](/advanced-topics/lifecycle-and-shutdown) - drain, close, and reconnect behavior.
- [Failure handling](/advanced-topics/failure-handling) - retries, dead letters, and poison messages.
- [Drivers and capabilities](/drivers-and-capabilities) - provider limits and production settings.
- [Observability](/advanced-topics/observability) - structured events and backlog signals.
