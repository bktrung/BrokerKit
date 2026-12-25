# Many records in flight, one committed offset

*By trungbk.*

Suppose records 10, 11, and 12 of one partition are handled at the same time, and the handler for 12 finishes first. Committing 13 for it would let a restart skip records 10 and 11. Kafka stores a group position per partition, not an ack per record. BrokerKit's safety rule is therefore about records it delivered: a commit must not pass an earlier delivery that is still unfinished.

## Background

A Kafka topic is split into append-only partitions. A consumer group stores one committed position per partition. That position means "the next offset to read", so a restart or rebalance resumes there.

Handling one record at a time would make the rule simple, but a slow record would hold up its whole partition. BrokerKit handles many records of a partition at once instead, and keeps a list of every record it fetched and has not committed past. `OrderedByPartition` still handles one record at a time.

## The committed offset

The commit point is the first unfinished record. Records may finish in any order, but the point moves only when that first record finishes. It then jumps over every finished record behind it.

| Step | What happens | Finished, but not covered | Committed position |
| ---: | --- | --- | ---: |
| 1 | 10, 11, and 12 are handed out | none | 10 |
| 2 | 12 is acked | 12 | 10 |
| 3 | 11 is requeued: it is still unfinished, and is handed out again | 12 | 10 |
| 4 | 10 is acked | 12 | 11 |
| 5 | 11 is acked | none | 13 |

A nack without requeue finishes a record, like an ack. Offsets that Kafka never delivered are not unfinished: a gap after compaction, or a transaction marker, does not mean that BrokerKit owes a handler for a missing record.

A successful ack does not always mean that Kafka stored it. In step 2, the ack for 12 succeeds although the stored position is still 10. A crash at that moment delivers all three records again. This is the [at-least-once](/learn/glossary#at-least-once-delivery) boundary, and handler effects must be idempotent.

The [offset tracker](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/ownership.go) is the executable owner of these rules.

## How far work may run ahead

Without a limit, one stuck record would let finished work pile up behind it, and a crash would repeat all of it. BrokerKit hands out a record only when its offset is less than `broker.kafka.maxUncommittedSpan` above the stored position, 2000 by default. When a slow record reaches that limit, its partition waits for it and the others continue.

The limit counts from the position Kafka stored, not from the first unfinished record. While commits fail, only the stored position shows how much a crash would repeat.

A second limit concerns memory. BrokerKit pauses fetching a partition when 100 of its records are waiting to be handed out, or as many as the destination's window when that is larger, or 4 MiB of them. With `OrderedByKey`, a busy key usually reaches this limit first, because its waiting records fill the list while its first one runs. See [Kafka parallelism and partitions](/drivers/kafka#kafka-parallelism-and-partitions) for how to choose the span.

## Why commits stay ordered

BrokerKit sends one commit request at a time. Without that, commits can arrive out of order. One ack could begin `commit(11)` and a second `commit(12)`. If Kafka receives 12 before 11, its position moves backwards.

```mermaid
sequenceDiagram
    participant A as ack offset 10
    participant B as ack offset 11
    participant K as Kafka
    Note over A,K: Without ordering
    A->>K: commit(11) sent
    B->>K: commit(12) sent
    Note over K: 12 arrives first, then 11
    Note over K: position moves back to 11
    Note over A,K: BrokerKit: one request at a time
    A->>K: commit(11)
    K-->>A: committed
    B->>K: commit(12)
    K-->>B: committed
```

Acks that wait while a request is running share the next one, and whichever caller sends it commits for all of them, across partitions. The [commit owner](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/committer.go) records a new position only after Kafka confirms it.

An ambiguous error does not prove whether Kafka stored the request. BrokerKit then keeps the old position and commits again later, which favors replay over skipping work.

## Requeue keeps the original record

A retry creates another record; a requeue keeps the original offset unfinished. Confusing the two would advance the group position before the original was done. If ownership moves first, Kafka's stored position, rather than the old consumer's local list, determines redelivery.

See [Consume flow](/development/consume-flow) for the distinction between retry publication and finishing the original.

## When the partition moves

A rebalance can take a partition away while its handlers run. Waiting indefinitely would prevent the group from making progress; accepting every late ack would let the old assignment change the new one's position. The bounded revoke wait trades possible duplicate work for a finite ownership transfer.

```mermaid
sequenceDiagram
    participant O as old member
    participant K as Kafka group
    participant N as new member
    K->>O: revoke partition
    Note over O: hand out nothing more
    Note over O: wait up to rebalanceDrainTimeout for running handlers
    O->>K: commit up to the first unfinished record
    Note over O: end the ownership
    K->>N: assign partition
    N->>K: read from committed position
    Note over O: late ack is rejected
```

A record that was handed out, but whose handler has not started when the partition leaves, is not handled at all. BrokerKit skips it and reports `delivery_lost`, and the next owner handles it.

A late ack or discard is rejected once the ownership has ended, whether another member now owns the partition or this same consumer gets it back. Otherwise a late ack could pass a different record that the new assignment has not finished. Each assignment gets a new tracker, and the old one stays ended. The [ack path](https://github.com/bktrung/brokerkit/blob/main/drivers/kafka/settler.go) makes that check.

Even a clean handover can repeat work. If the first unfinished record is still running when the wait ends, every finished record behind it is delivered again. The new owner resumes from Kafka's stored position, which can also differ from the old owner's local state after an uncertain commit. Cooperative rebalancing reduces how much ownership changes; it does not remove the duplicate window.

## Limits and trade-offs

- A crash repeats up to `maxUncommittedSpan` offsets per partition.
- One stuck record eventually stops its partition. BrokerKit [reports it](/advanced-topics/troubleshooting#a-kafka-partition-does-not-move) after 30 seconds.
- Kafka's lag counts every record above the stored position, including finished ones.
- Lost ownership or an uncertain commit requires idempotent effects, even when a handler completed successfully.

## Go further

- [Driver contract](/development/driver-contract) - the ack and ownership contract every driver implements.
- [Kafka lane balancer](/deep-dives/kafka-lane-balancer) - how partition ownership changes during a rebalance.
- [Drivers and capabilities](/drivers-and-capabilities) - Kafka configuration and limits.
- [Source-reading guide](/development/source-reading-guide) - the maintainer route through the implementation.
