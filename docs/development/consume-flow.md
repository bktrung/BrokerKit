# Consume flow

BrokerKit carries each delivery from the driver through scheduling and the handler to
settlement. This page states the rules that path must keep and names the file that owns
each stage. The code and its tests decide exact behavior, so function-level detail stays
there.

## End-to-end path

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 24, "rankSpacing": 32, "padding": 10, "subGraphTitleMargin": {"top": 6, "bottom": 10}}}}%%
flowchart TB
    subgraph S1[Subscribe]
        direction LR
        SUB[Client.Subscribe] --> RES[Resolve and validate<br/>subscription] --> RUNNER[Create and<br/>register Runner]
    end
    subgraph S2[Start a generation]
        direction LR
        RUN[Runner.Run] --> TOPO[Prepare subscription<br/>topology] --> CONSUMER[Create<br/>driver.Consumer]
    end
    subgraph S3[Intake]
        direction LR
        FETCH[Read<br/>Consumer.Messages] --> REGISTER[Register in-flight<br/>delivery] --> CHANNEL[Bounded dispatch<br/>channel]
    end
    subgraph S4[Dispatch]
        direction LR
        SCHED[Select dispatch<br/>lane] --> POOL[Worker] --> PROCESS[processDelivery]
    end
    subgraph S5[Handle]
        direction LR
        DECODE[Decode and validate<br/>envelope] --> MIDDLEWARE[Middleware chain] --> HANDLER[Invoke handler]
    end
    subgraph S6[Settle]
        direction LR
        OUTCOME{Settlement decision} --> ACK[Ack original]
        OUTCOME --> SUCCESSOR[Publish retry or<br/>DLQ successor] --> ACK
        OUTCOME --> REQUEUE[Nack or release<br/>for redelivery]
        ACK --> LEFT[Delivery leaves the<br/>in-flight registry]
        REQUEUE --> LEFT
    end
    RUNNER --> RUN
    CONSUMER --> FETCH
    CHANNEL --> SCHED
    PROCESS --> DECODE
    HANDLER --> OUTCOME
```

Each row is one stage, read left to right; the stages run top to bottom.

| Stage | Owner |
| --- | --- |
| Subscription resolution and validation | [`subscription.go`](https://github.com/bktrung/brokerkit/blob/main/subscription.go) |
| Runner generations, drain, and shutdown | [`runner.go`](https://github.com/bktrung/brokerkit/blob/main/runner.go) |
| Consumer opening, errors, and teardown | [`runner_consumer.go`](https://github.com/bktrung/brokerkit/blob/main/runner_consumer.go) |
| Topology and destination names | [`subscription_topology.go`](https://github.com/bktrung/brokerkit/blob/main/subscription_topology.go) |
| Fetch, lanes, and workers | [`dispatch.go`](https://github.com/bktrung/brokerkit/blob/main/dispatch.go), [`ordered_dispatch.go`](https://github.com/bktrung/brokerkit/blob/main/ordered_dispatch.go), [`internal/sched/scheduler.go`](https://github.com/bktrung/brokerkit/blob/main/internal/sched/scheduler.go) |
| Decoding and classification | [`worker.go`](https://github.com/bktrung/brokerkit/blob/main/worker.go) |
| Handler invocation | [`handler_call.go`](https://github.com/bktrung/brokerkit/blob/main/handler_call.go) |
| Retry and dead-letter copies | [`successor.go`](https://github.com/bktrung/brokerkit/blob/main/successor.go) |
| Ack and nack | [`settlement.go`](https://github.com/bktrung/brokerkit/blob/main/settlement.go) |
| Connection replacement | [`reconnect.go`](https://github.com/bktrung/brokerkit/blob/main/reconnect.go) |

## Subscribe and run

`Client.Subscribe` validates the subscription and registers a `Runner`; it opens nothing.
`Runner.Run` starts once and owns one loop. Every other goroutine reports to that loop, and
the loop never waits on the broker itself
([one owner per runner](/deep-dives/runner-owner-loop)).

A generation is one consumer with its fetch, dispatch, and error-reading goroutines, tied
to the connection it was opened on. A repair or a reconnect ends the generation and starts
another on the same runner.

A delivery is counted as in flight before it enters the dispatch channel, so shutdown
accounts for it even when dispatch is full.

## Dispatch lanes and scheduler

Each topic, priority, and [retry step](/learn/glossary#retry-tier) has its own bounded lane.
Weights share picks between non-empty groups. A lane past its deadline budget is picked
ahead of them, starting with the one furthest past its budget. That clock starts when a
delivery leaves the fetch channel, so broker backlog is not part of it. The reasons are in
[how BrokerKit schedules deliveries](/deep-dives/scheduler).

`Subscription.Concurrency` workers run handlers, and the scheduler is asked for an item only
when one of them is free. A full lane holds back intake instead of growing a queue.

In ordered mode each key owns one delivery at a time, and later deliveries for that key
wait in arrival order. Different keys still run concurrently.

## Running the handler

The handler runs on its own goroutine. Its timeout cancels its context, but
cancellation does not itself choose a delivery outcome: a handler that returns
nil after cancellation can still be acknowledged.

If the handler ignores cancellation, the worker eventually stops waiting and requeues the
delivery without incrementing the attempt. Go cannot stop the application goroutine, so the
worker can accept another delivery while that goroutine still runs. This can exceed
configured handler concurrency and overlap equal-key effects even in ordered mode.

When the number of abandoned handlers still running reaches `Subscription.Concurrency`, the
subscription fails instead of piling up more.

Cancellation must reach downstream work. Neither a worker slot nor an
idempotency key can undo an effect still executing after its delivery was
abandoned.

Classification and settlement stay outside middleware, so middleware cannot acknowledge or
requeue a delivery by accident.

## Delivery decisions

| Condition | Core action | Original delivery |
| --- | --- | --- |
| Handler succeeds | Mark the generation handled | Ack |
| Handler explicitly drops | Notify `OnDiscarded` | Ack without successor |
| No handler, unmatched policy `Ignore` | Notify discarded | Ack without successor |
| No handler, unmatched policy `DeadLetter` | Build DLQ successor | Ack after successor publication |
| Retryable error with attempts remaining | Build retry successor with next attempt and due time | Ack after successor publication |
| Retryable error at maximum attempts | Build DLQ successor | Ack after successor publication |
| Terminal error or panic | Build DLQ successor | Ack after successor publication |
| Decode, no codec for a handled event, poison, or expired message | Build DLQ successor when possible | Ack after successor publication |
| Dead-letter copy can never be published (cannot be encoded, too large, or poison with no dead-letter destination) | Report the drop | Ack without successor |
| Successor publication fails, but may succeed later | Hold the subscription and publish again | Ack after successor publication; requeue if the subscription drains, reconnects, or replaces its consumer first |
| Handler or settlement remains incomplete during shutdown | Preserve broker ownership where possible | Requeue, release, unknown, or abandoned outcome |

The interactive figure illustrates the outcome branches, not scheduler timing
or broker behavior:

<BrokerKitDeliveryPath />

A declared destination, not the event type, decides which topic family a retry or
dead-letter copy belongs to. A producer controls the headers, so they must not steer a copy
to another family.

## Settle-last ordering

```mermaid
%%{init: {"sequence": {"actorMargin": 24, "width": 110}}}%%
sequenceDiagram
    participant W as Worker
    participant P as Shared producer
    participant B as Broker
    participant S as Original settler

    W->>P: Publish retry or DLQ successor
    P->>B: Write successor
    B-->>P: Durable confirmation
    P-->>W: Successor confirmed
    W->>S: Ack original
    S->>B: Remove original delivery
```

BrokerKit confirms the copy before acknowledging the source. If the process
stops between the two, the source can be redelivered
while the confirmed copy also exists. This deliberately prefers duplicates to
loss; handler effects must be idempotent.

If the copy cannot be published, the worker keeps the source and tries again, and the
dispatch loop starts nothing new until it succeeds. A drain, a reconnect or a consumer
repair ends the wait: the worker then nacks the source with requeue. See
[`successor_hold.go`](https://github.com/bktrung/brokerkit/blob/main/successor_hold.go).

## Drain and shutdown

```mermaid
stateDiagram-v2
    [*] --> Starting
    Starting --> Ready
    Ready --> Reconnecting
    Ready --> Draining
    Reconnecting --> Ready
    Reconnecting --> Draining
    Draining --> Closed
    Draining --> Aborted
    Aborted --> Draining: drain retried
    Starting --> Failed
    Ready --> Failed
    Reconnecting --> Failed
    Draining --> Failed
```

Any state except `Closed` can also move to `Aborted`; the diagram shows the usual one.

A drain stops intake, settles accepted work under `Lifecycle.DrainTimeout`, and then stops the
consumer under `Lifecycle.CloseTimeout`. If the driver refuses to stop, the consumer is
released, which returns unsettled messages to the broker. Handlers that ignore cancellation
are never waited on without a bound.

Each consumer is torn down once. Whoever asks later waits for that teardown and reports its
result. A release that failed is kept with its connection and tried again before the
connection closes.

User-visible behavior is in [Lifecycle and shutdown](/advanced-topics/lifecycle-and-shutdown).

## Reconnect behavior

The runner reads `Consumer.Errors` separately from messages:

| Error | Effect |
| --- | --- |
| Notification | Reported only. |
| Too large | Reported; the consumer keeps running. |
| Transient or unclassified | The runner reopens its consumer on the same connection, up to two times without a handled delivery, then asks for a new connection. |
| Fatal, not found, or permission | The subscription fails and client health records it. |

When a generation ends, the runner also reads the errors still queued, so a fatal error behind
a transient one still fails the subscription instead of starting another repair.

During a connection replacement, unsettled deliveries go back to the broker and are not
counted as application retries. A consumer opened on the old connection is never admitted
afterwards. See [reconnect and generations](/deep-dives/reconnect-and-generations).

## Go further

- [Publish flow](/development/publish-flow) - the outbound message path;
- [Failure handling](/advanced-topics/failure-handling) - retry and dead-letter policy;
- [Retries and dead letters](/deep-dives/retries-and-dead-letters) - copy-before-ack reasoning and failed publication.
