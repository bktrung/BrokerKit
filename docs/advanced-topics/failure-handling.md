# Failure handling

BrokerKit turns a handler result into a delivery outcome: it decides what the result means, publishes any [retry or dead-letter copy](/learn/glossary#successor-publish), and then [finishes the original](/learn/glossary#settlement) with an ack or a nack.

A handler does not acknowledge, reject, or requeue a driver message directly. BrokerKit provides [at-least-once delivery](/learn/glossary#at-least-once-delivery), so a process or connection failure can repeat a business effect after the handler has returned. Use `Event.IdempotencyKey()` when an effect must be safe to apply twice. See [Message](/basics/message) and [Publisher and subscriber](/basics/pubsub).

## Choose the outcome

Return the result that matches the business meaning of the failure.

| Outcome | Trigger and delivery result |
| --- | --- |
| Retryable | An ordinary error publishes a retry copy, then acks the original, until the attempt limit is reached. |
| Terminal | `brokerkit.Terminal` or the last allowed attempt publishes a dead-letter copy, then acks the original. |
| Dropped | `brokerkit.Drop` acknowledges without applying the effect or retaining a dead-letter copy. |
| Unmatched | No handler matches; `brokerkit.Ignore` acknowledges it, while `brokerkit.DeadLetter` publishes a dead-letter copy. |
| Unpublishable | A copy that can never be encoded or accepted: a retry copy is dead-lettered instead; when no dead-letter copy can be made, BrokerKit drops the message and reports it as an observer event and through `WithErrorHandler`, or an error log when no handler is set. |

A temporary dependency outage should remain retryable. A payload that cannot be decoded cannot become valid on a later attempt, so return `brokerkit.Terminal` for that case.

```go
func handleOrder(ctx context.Context, event *brokerkit.Event) error {
	var order Order
	if err := event.Decode(&order); err != nil {
		return brokerkit.Terminal(fmt.Errorf("decode order: %w", err))
	}
	if err := reserveInventory(ctx, order); err != nil {
		return fmt.Errorf("reserve inventory: %w", err)
	}
	return nil
}
```

Returning `nil` after logging a failure acknowledges the delivery. Return the error instead.

## Keep classification through context

Classification helpers work through wrapped errors. Add context with `%w` so BrokerKit can still find `Terminal` or `Drop` in the error chain.

```go
if err := validateOrder(order); err != nil {
	return brokerkit.WithDetails(
		brokerkit.Terminal(fmt.Errorf("validate order: %w", err)),
		map[string]string{"validation": "order"},
	)
}
```

`brokerkit.WithDetails` adds diagnostics to a terminal or max-attempts dead-letter copy. Details do not affect routing, retries, acks, or ordering. Keys are lowercase alphanumeric; BrokerKit accepts at most 16 keys and 1 KiB of encoded detail data. Invalid or excess details are discarded and reported when the message is dead-lettered. See [`WithDetails`](https://github.com/bktrung/brokerkit/blob/main/errors.go).

## Configure the retry delays

`RetryConfig` defines [the list of retry delays](/learn/glossary#retry-ladder): when an ordinary error gets another attempt, and how long it waits first.

```go
runner, err := client.Subscribe(ctx, brokerkit.Subscription{
	Name:  "orders-worker",
	Topics: []string{"orders.created"},
	Retry: brokerkit.RetryConfig{
		MaxAttempts:     5,
		InitialInterval: time.Second,
		Multiplier:      2,
		MaxInterval:     time.Minute,
	},
	Handlers: map[string]brokerkit.Handler{
		"orders.created.v1": brokerkit.HandlerFunc(handleOrder),
	},
})
```

The effective attempt limit is the smaller of the event's `WithMaxAttempts` value and the subscription policy. `MaxAttempts` includes the first delivery, and `Event.Attempt()` is one-based. Once the current attempt reaches that cap, an ordinary error follows the dead-letter path with `ReasonMaxAttempts`.

When `Tiers` is not set, BrokerKit works out the [retry steps](/learn/glossary#retry-tier) from `InitialInterval`, `Multiplier`, and `MaxInterval`. A handler cannot choose its own delay: every retry waits the delay of the step for its attempt. No retry step may be longer than 2,147,483,647 ms (about 24.8 days), the longest delay a RabbitMQ message can carry; a longer step is rejected at startup rather than released early.

## Follow a failed delivery

Except for the acknowledged-without-copy cases below, a retry or dead-letter copy is published before BrokerKit acks the original delivery. Until the broker confirms the copy, the original remains unsettled.

![A failed message is retried in six steps. Attempt 1 is delivered and not acked. The handler returns an error. BrokerKit publishes a separate copy as attempt 2. The broker confirms the copy. Only then does BrokerKit ack attempt 1. Attempt 2 is delivered after its delay.](./images/retry-handoff.svg)

If the process stops between steps 4 and 5, both messages exist and both can be delivered, so [handler effects must be idempotent](#make-effects-idempotent).

The other outcomes follow the same rule: a copy, when there is one, is confirmed before the ack.

```mermaid
sequenceDiagram
    participant B as Broker
    participant K as BrokerKit
    participant H as Handler

    B->>K: Deliver original
    K->>H: Handle
    H-->>K: Result
    alt Retryable, attempts left
        K->>B: Publish retry copy
        B-->>K: Confirm copy
    else Terminal or last attempt
        K->>B: Publish dead-letter copy
        B-->>K: Confirm copy
    else Success or drop
        Note over K: No copy
    end
    K->>B: Ack original
```

Outside the deliberate-drop cases below, BrokerKit waits for the broker to confirm the copy before acking the original. When a retry or dead-letter copy cannot be published, the subscription waits and tries again.

### When a copy cannot be published

The wait starts when a first round of three quick attempts fails, or when that round is still running after 5 seconds. During the wait:

- BrokerKit keeps the original unacked and tries again after 1 second, then after twice as long each time, up to 30 seconds.
- The subscription starts no new message, on any of its topics. Handlers that already run can finish.
- `Client.Ready` returns an error that names the subscription and the cause. `Client.Health` stays nil, because a restart does not help and repeats finished work.
- On Kafka, a rebalance that takes the message's partition waits up to `lifecycle.rebalanceDrainTimeout` for it. The next owner then handles the message again, but this instance stays paused until its own copy is published. Both can publish a copy.
- `WithErrorHandler` is called once, when the wait starts. Without a handler, BrokerKit logs an error. It logs once more when the subscription continues.

The wait ends in one of three ways:

| What happens | Result |
| --- | --- |
| The copy is published | BrokerKit acks the original and continues. |
| The broker now says that the copy can never be accepted | A retry copy moves on to the dead-letter path. If the dead-letter copy can never be accepted either, BrokerKit drops the message, as described below. |
| The subscription drains, reconnects, or replaces its consumer | BrokerKit hands the original back to the broker, which delivers it again. The interrupted copy may have been written, so a second copy is possible. A copy on its way in the first 5 seconds may still finish. |

Fix the destination or its permissions; no restart is needed. One exception: a destination that does not exist is created only at startup, and only with `topology.policy: declare`. Alert on `Ready`. On RabbitMQ, a wait longer than the broker's consumer timeout returns every message the consumer holds to its queue. That can raise their delivery counts, and a message that reaches the delivery limit goes to [the broker's own dead-letter queue](/learn/glossary#backstop) without a handler seeing it. Check that queue after a long wait.

### Copies that are dropped

Dead-letter containment has three acknowledged-without-copy exceptions in [`deadLetterAndSettle`](https://github.com/bktrung/brokerkit/blob/main/successor.go): a poison message (`ReasonPoison`) has no dead-letter route; the broker refuses the dead-letter copy as too large; or the copy's headers cannot be encoded. To avoid the missing-route drop, create the dead-letter destinations and routes before deployment. To avoid the broker-size drop, keep message size below the broker limit minus room for retry and dead-letter headers. To avoid the encoding drop, keep headers within the effective header cap and reserve room for death metadata. BrokerKit acknowledges the original without retaining a copy in these cases so the subscription can keep consuming. After trying to ack, BrokerKit emits `ObserverPoisonRejected` and reports the drop through `WithErrorHandler`, or an error log when no handler is configured; `otelkit` records the [`brokerkit.messaging.poison_dropped` counter](/advanced-topics/observability#opentelemetry-metrics), which has a [drop alert](/advanced-topics/alerts#poison-messages-dropped-without-a-retained-copy). A retry copy that is too large goes through the dead-letter path first; if that copy is also unpublishable, the same drop applies. If no ack attempt succeeded, the report says that the acknowledgement is not confirmed, and the same message can be delivered and reported again. This happens for example when the RabbitMQ connection is lost between the drop and its ack. Notifications and metrics are not retained copies.

## Dead letters and discarded events

A dead-letter copy keeps the original body and envelope metadata, then adds a death reason and the last error. Automatic reasons include `terminal`, `max_attempts`, `panic`, `decode`, `expired`, `unmatched`, and `poison`.

`Subscription.OnDeadLetter` receives a confirmed dead-letter outcome. `Subscription.OnDiscarded` receives an unmatched or explicitly dropped event after the attempts to ack it; if none succeeded, the same event can be delivered and reported again. These callbacks are for logs, metrics, and alerts, not correctness-critical workflow steps. They run asynchronously with bounded notification contexts, so a slow or panicking callback must not stall delivery or shutdown. Their one-second deadline is measured on the runner's clock, so a client built with a test clock also decides when it expires.

Use `brokerkit.Drop` only when the event is intentionally handled without applying an effect and should not be retained. The default `UnmatchedPolicy` is `brokerkit.Ignore`, which acknowledges an event without a matching handler and reports `DiscardUnmatched`. Use `brokerkit.DeadLetter` when unmatched events must be retained.

## Non-cooperative user code

Honor the context in handlers and terminal callbacks. BrokerKit cannot force-stop a
user goroutine. A handler abandoned after 4x `HandlerTimeout`, or an
`OnDeadLetter`/`OnDiscarded` callback still running when its own one-second
deadline passes, counts as a leftover until the user function returns. Both are
counted by the deadline they outlived, never by a cancellation: a callback whose
context a parent cancelled, and which then returns, is not a leftover.

Handlers and terminal callbacks share a failure threshold equal to the
subscription's resolved `Concurrency`. Reaching it stops new user-work admission:
`Run` returns an error classified as `driver.KindFatal`, and `Health` names the
failed subscription. A later return does not resume intake. Already-admitted
work may become leftover too, so this threshold is not a strict goroutine cap.

Counting stops once the runner is draining or has stopped. A handler the drain
itself abandons cannot fail a subscription that is already ending, so a shutdown
with a non-cooperative handler still completes without error. Drain and Close stay
bounded and do not wait for these goroutines.

Work already handed over when the threshold is reached is not run: it is
requeued for another consumer, never acknowledged and never dropped, until the
runner's own generation stops.

If a handler legitimately runs longer than 4x its timeout, increase
`HandlerTimeout`; otherwise fix the blocking code before replacing the failed
runner. Restarting a runner does not terminate goroutines left in the process.

## Make effects idempotent

BrokerKit publishes a copy before acking the current delivery, but a process can still stop after a handler's side effect and before the copy or the ack completes. The original or its copy may therefore be seen more than once.

Use [`Event.IdempotencyKey()`](/basics/message#delivery-identity-and-redelivery) as the input to application-owned deduplication. A producer can set the key with `WithIdempotencyKey`; otherwise BrokerKit falls back to the event ID. `Event.Attempt()` is useful for diagnostics and policy decisions, but it is not an identity.

## Read runtime failures

The notification surfaces have different meanings.

| Surface | Receives | Does not receive |
| --- | --- | --- |
| `Subscription.OnDeadLetter` | A confirmed dead-letter outcome and its reason | A dead-letter copy the broker has not confirmed |
| `Subscription.OnDiscarded` | An unmatched or explicitly dropped event | Retried or dead-lettered handler errors |
| `brokerkit.WithErrorHandler` | Driver errors, the start of a wait to publish a retry or dead-letter copy, and a dropped copy that can never be published | Ordinary handler errors already covered by retry or dead-letter policy |

The event passed to `WithErrorHandler` identifies the affected delivery when there is one. It is `nil` for a connection-level error. The callback runs asynchronously with a bounded context and must remain safe to drop or repeat.

## Go further

- [Ordering and scheduling](/advanced-topics/ordering-and-scheduling) - retry lanes, fairness, and per-key order;
- [Lifecycle and shutdown](/advanced-topics/lifecycle-and-shutdown) - drain and the ack-last close order; and
- [Message](/basics/message) - envelope identity and idempotent effects.
