# Ordering and scheduling

BrokerKit makes two separate delivery decisions: ordering controls whether equal keys overlap, while scheduling controls which ready delivery receives the next handler slot.

Do not use one setting to solve the other. `OrderedByKey` protects a per-key business rule; `FairnessConfig` shares service capacity across topics, priorities, and retry work. Both operate within [at-least-once delivery](/learn/glossary#at-least-once-delivery), so ordering does not remove the need for idempotent effects.

## Choose the ordering guarantee

The default subscription mode is `brokerkit.Unordered`. It allows configured handler concurrency to process deliveries in parallel and makes no ordering promise.

Use `brokerkit.OrderedByKey` when one business entity must be processed serially.

```go
runner, err := client.Subscribe(ctx, brokerkit.Subscription{
	Name:        "order-projector",
	Topics:      []string{"orders.placed"},
	Mode:        brokerkit.OrderedByKey,
	Concurrency: 4,
	Handlers: map[string]brokerkit.Handler{
		"orders.placed.v1": brokerkit.HandlerFunc(handleOrderPlaced),
	},
})
```

Deliveries with the same key run one at a time, in the order they reach the
subscription. That is not always the order they were published: each priority
is a separate broker queue or topic, so a newer high-priority message can arrive
before an older low-priority one with the same key. On Kafka, the partitions of
different topics can belong to different instances. Two instances can therefore
handle the same key at once when one message comes from the main topic and the other
from a retry topic or another priority. BrokerKit does not provide one
global order across topics, priorities, keys, or consumer instances.

A delayed retry can run after a later same-key message. Setting
`RetryConfig{MaxAttempts: 1}` removes delayed retries, but does not create
publish ordering across priorities or prevent transport redelivery. Use
application-owned sequence checks when the business rule requires those
stronger guarantees.

On Kafka, one consumer handles many records of a partition at once in both of these modes. Kafka
stores only one position per partition, so finished records behind an unfinished one can be
delivered again after a crash, a stop, or a rebalance. Handlers must be safe to repeat and safe to
run in parallel. Slow records of one partition can also occupy every worker.

Use `brokerkit.OrderedByPartition` when the partition itself is the unit of order, for
example when another system chose the partition for each record. Each partition runs one
delivery at a time, so one slow handler holds back every key in its partition. RabbitMQ
queues have no partitions, and BrokerKit rejects the mode there. The in-memory driver treats
each destination as one partition.

The connected driver must advertise [`ordered_by_key` or `ordered_by_partition`](/drivers-and-capabilities#capability-report). BrokerKit rejects an ordered subscription when the capability is unavailable. Check `client.Limits()` during startup when deployment portability matters.

## Publish a stable key

Ordering follows the message key, not the event type or idempotency key unless the application deliberately uses that value as a key.

```go
_, err := client.Publisher().Publish(
	ctx,
	"orders.placed.v1",
	OrderPlaced{OrderID: orderID},
	brokerkit.WithKey(orderID),
)
```

`WithKey` sets the routing key explicitly. `WithSubject` supplies a stable default when no explicit key is present. With neither option, BrokerKit falls back to the generated event ID, which is safe but does not create a useful per-order relationship.

## Hot keys and abandoned handlers

In ordered mode each key owns one delivery at a time. Later deliveries for that
key wait behind it in arrival order, and any free worker can take the next key,
so different keys do not hold each other up while workers are free. More
concurrency lets more keys run at once, but cannot split one hot key.

For example, a slow update for order A holds up later updates for A, while
orders B and C keep running on other workers. Waiting deliveries still count
against the subscription's prefetch, so one hot key with a long backlog can use
up the window other keys need.

This serialization depends on handlers honoring cancellation. BrokerKit eventually
stops waiting for a stuck handler and returns its delivery for redelivery, but
Go cannot kill that handler's goroutine. Its worker can start another same-key
delivery while the abandoned handler still runs. See
[Running the handler](/development/consume-flow#running-the-handler) for this
failure boundary.

## See what a retry does to key order

A failed delivery releases its worker after the [retry copy](/learn/glossary#successor-publish) is confirmed and the source settlement path finishes. The next same-key message can therefore run before the retry is eligible again.

```mermaid
sequenceDiagram
    participant B as broker
    participant F as BrokerKit
    participant H as handler
    B->>F: A1 (key k)
    F->>H: deliver A1
    H->>F: fail A1
    F--)B: retry A1
    F->>B: ack A1
    B->>F: A2 (key k)
    F->>H: handle A2
    B->>F: retry A1
    F->>H: handle retry A1
```

The diagram shows why `OrderedByKey` is a per-attempt execution guarantee, not a durable sequence across retries. Use the failure policy to choose whether that trade-off is acceptable.

## Configure execution capacity

`Concurrency`, `Prefetch`, [lane](/learn/glossary#lane) capacity, the partition ceiling of `OrderedByPartition` on Kafka, and the handler workers form one bounded path. Raising one knob cannot exceed a lower ceiling later in the path.

```mermaid
flowchart TB
    B[(broker)] --> P[Prefetch]
    C[Concurrency] --> W[handler workers]
    P --> L[lane capacity]
    K[partitions, OrderedByPartition only] --> L
    L --> W
    W --> H([handler])
```

`Concurrency` is the number of handler workers. `Prefetch` is the SDK-admitted unsettled limit, not a transport-buffer or broker-credit limit. Choose automatic sizing unless the application needs a smaller total backlog budget; see [prefetch resolution](/advanced-topics/configuration#prefetch-resolution) for precedence and validation.

With `OrderedByPartition`, BrokerKit lets in one delivery per partition owned by a consumer. Its effective parallelism is the smaller of `Concurrency` and the assigned partition count. Raising `Prefetch` or priority weights above that count does not raise the ceiling. The other modes have no such ceiling, but on a driver whose [scaling is bound to partitions](/learn/glossary#partition-bound-scaling), a consumer without a partition stays idle. See [Kafka driver](/drivers/kafka#kafka-parallelism-and-partitions) for the warning and the `broker.kafka.maxExpectedInstances` setting.
The same total admission contract applies to every driver. Destination lane windows remain independent ceilings; a larger total does not let a hot lane borrow unused capacity from another lane.

Use `Concurrency` that matches safe handler parallelism and downstream capacity. Set `Prefetch` high enough to keep those workers supplied, but not so high that a slow dependency creates an unnecessarily large in-flight backlog. Tune one setting at a time while watching handler latency, dependency saturation, redelivery, and drain time. [Why lane capacity stays small](/deep-dives/scheduler#why-lane-capacity-stays-small) explains what a deeper buffer costs.

A positive `Prefetch` may be smaller than the lane count: it limits total admitted work without shrinking lane windows. The explicit budget `32` below is an application backlog choice, not a lane-count requirement. Leave it zero or omitted to use the broker fallback or automatic sizing.

```go
runner, err := client.Subscribe(ctx, brokerkit.Subscription{
	Name:        "order-projector",
	Topics:      []string{"orders.placed"},
	Priorities:  []brokerkit.Priority{brokerkit.PriorityHigh, brokerkit.PriorityMedium, brokerkit.PriorityLow},
	Concurrency: 4,
	Prefetch:    32,
	Handlers:    orderHandlers,
})
```

A larger value cannot make a hot ordered key concurrent or make a blocked dependency complete faster. Increasing broker credit through `broker.rabbitmq.brokerPrefetch` also increases memory pressure and can return a redelivery burst during close or revoke. Held deliveries can age toward RabbitMQ's `consumer_timeout` setting; configure that broker setting with its [acknowledgement timeout](https://www.rabbitmq.com/docs/consumers#acknowledgement-timeout) in mind.

## Use priorities as fair lanes

`Priority` selects a delivery lane. `high`, `medium`, and `low` are labels for the scheduling policy, not strict execution precedence.

```go
_, err := client.Publisher().Publish(
	ctx,
	"orders.placed.v1",
	OrderPlaced{OrderID: orderID},
	brokerkit.WithKey(orderID),
	brokerkit.WithPriority(brokerkit.PriorityHigh),
)
```

A subscription chooses its priority lanes with `Subscription.Priorities`. `FairnessConfig` then assigns relative opportunity across topics, priorities, and retry steps. Weights prevent sustained high-priority traffic from starving lower lanes.

```go
fairness := brokerkit.FairnessConfig{
	Weights: map[brokerkit.Priority]int{
		brokerkit.PriorityHigh:   8,
		brokerkit.PriorityMedium: 4,
		brokerkit.PriorityLow:    1,
	},
	Budgets: map[brokerkit.Priority]time.Duration{
		brokerkit.PriorityHigh:   5 * time.Second,
		brokerkit.PriorityMedium: 30 * time.Second,
		brokerkit.PriorityLow:    2 * time.Minute,
	},
	RetryWeightDivisor: 2,
	PrefetchFactor:     2,
}
```

`Weights` controls relative share. `Budgets` sets each priority's [wait limit](/learn/glossary#lane-budget): a lane whose oldest message waits longer can [jump the queue](/learn/glossary#deadline-promotion). `RetryWeightDivisor` reduces retry pressure, and `PrefetchFactor` scales bounded lane capacity. `DisableDeadlinePromotion` turns queue jumping off; its zero value leaves it on.

The scheduler deep dive explains weighted selection, score traces, empty-lane reset, and how an overdue lane jumps the queue. This page keeps the application decisions and their limits; read [How BrokerKit picks the next message](/deep-dives/scheduler) for the algorithm.

## Keep retries from taking all capacity

Retry timing and ready-work scheduling are separate decisions:

1. `RetryConfig` decides when a failed event becomes eligible.
2. `FairnessConfig` decides how that ready retry competes with fresh work.

BrokerKit gives retry lanes their own scheduling groups and normally reduces their weight with `RetryWeightDivisor`. A retry storm therefore does not consume all handler capacity, while a retry lane that has waited past its wait limit can still jump the queue.

## Tune in this order

When a subscription is slow or unfair, identify the needed guarantee first.

1. Use `OrderedByKey` and a stable `WithKey` for serial state transitions. Do not use `Concurrency: 1` unless the whole subscription needs global serialization.
2. If handlers are idle while work exists, check `Prefetch`, lane capacity, distinct keys, and assigned partitions before increasing concurrency.
3. If fresh work is delayed by retries, lower retry share with `RetryWeightDivisor` instead of discarding transient failures.
4. If a lane waits too long, turn queue jumping back on or adjust its wait limit after checking downstream capacity. A wait limit is an escape hatch, not a latency guarantee.
5. If high priority dominates, reduce its weight or split the workload into subscriptions with independent capacity.

Every handler must remain safe under redelivery. Changing concurrency, key distribution, or retry timing can expose duplicate effects and races that at-least-once delivery already permits.

## Go further

- [Failure handling](/advanced-topics/failure-handling) - retry classification and idempotent effects;
- [Lifecycle and shutdown](/advanced-topics/lifecycle-and-shutdown) - drain, close, and in-flight work;
- [Drivers and capabilities](/drivers-and-capabilities) - provider limits and portability; and
- [Message](/basics/message) - keys, priority metadata, and delivery identity.
