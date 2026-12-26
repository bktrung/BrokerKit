# Benchmarks

The same workload runs through BrokerKit and through the broker's own Go client (franz-go for Kafka,
amqp091-go for RabbitMQ), with the same delivery guarantees, on the same machine. Every cell reads
"BrokerKit / raw".

## Setup

| | |
| --- | --- |
| Machine | Intel Core Ultra 5 235U laptop, 15 GB RAM, Linux 7.0, Go 1.26.6 |
| BrokerKit | v0.2.1, unless a table names another version |
| Client | pinned to 4 cores, `GOMAXPROCS=4` |
| Broker | Docker, pinned to 4 other cores, fsync on |
| Kafka | 4.2.1, one broker |
| RabbitMQ | 4.3.4, quorum queue |
| Message | 1 KiB body |
| Runs | median of 3 per cell |

CPU is the client process's CPU in percent of one core. Memory is the client process's peak RSS.

## Publish

Messages are sent at a fixed rate, and each is timed from the moment it was scheduled to the
broker's ack. No consumer is attached.

### Kafka

| Offered msgs/s | p50 ms | p99 ms | CPU % | Memory MB |
| ---: | ---: | ---: | ---: | ---: |
| 500 | 0.71 / 0.71 | 2.0 / 1.6 | 7 / 6 | 22 / 20 |
| 1,000 | 0.66 / 0.68 | 1.9 / 2.5 | 11 / 11 | 25 / 23 |
| 2,000 | 0.60 / 0.59 | 3.2 / 2.3 | 15 / 12 | 32 / 29 |
| 5,000 | 0.63 / 0.62 | 4.2 / 4.3 | 30 / 23 | 50 / 45 |
| 10,000 | 0.15 / 0.25 | 4.5 / 4.6 | 70 / 45 | 82 / 72 |
| 20,000 | 0.15 / 0.14 | 6.0 / 6.2 | 112 / 87 | 144 / 125 |
| 50,000 | 0.33 / 0.28 | 8.9 / 6.8 | 151 / 112 | 286 / 267 |
| 100,000 | 1.3 / 0.73 | 31 / 9.0 | 201 / 117 | 523 / 497 |
| 200,000 | 14 / 2.4 | 220 / 13 | 322 / 174 | 1,048 / 974 |

### RabbitMQ

RabbitMQ's p99 follows the disk's sync time, so only p50 is shown.

| Offered msgs/s | p50 ms | CPU % | Memory MB |
| ---: | ---: | ---: | ---: |
| 1,000 | 4.5 / 4.9 | 8 / 4 | 22 / 18 |
| 5,000 | 4.9 / 4.8 | 29 / 15 | 42 / 34 |
| 10,000 | 6.0 / 5.3 | 49 / 25 | 94 / 75 |
| 20,000 | 7.9 / 6.6 | 96 / 40 | 124 / 90 |

Highest rate reached with 100,000 msgs/s offered: 45,600 / 64,200 msgs/s, at 171 / 92 percent
CPU and 225 / 183 MB.

## Consume

A pre-loaded backlog is drained by a handler that holds each message for 20 ms. Ideal is workers
divided by 20 ms.

### Kafka, 64 partitions, v0.2.1

| Workers | Ideal msgs/s | msgs/s | CPU % | Memory MB |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 50 | 47 / 49 | 2 / 1 | 22 / 20 |
| 4 | 200 | 188 / 196 | 4 / 1 | 29 / 23 |
| 16 | 800 | 746 / 783 | 6 / 1 | 59 / 36 |
| 64 | 3,200 | 3,052 / 3,110 | 13 / 2 | 182 / 90 |
| 128 | 6,400 | 3,048 / 3,106 | 14 / 2 | 175 / 91 |
| 256 | 12,800 | 3,057 / 3,103 | 14 / 2 | 188 / 91 |

Both clients handled one message per partition at a time, so 64 partitions capped them at
3,200 msgs/s. Later versions of BrokerKit do not have that limit in the default mode. This table has
not been measured again on that laptop.

### Kafka, many records of a partition at once

This compares BrokerKit v0.4.0 with the version after it, on another machine and without a real
broker. Do not compare it with the tables above.

| | |
| --- | --- |
| Machine | Apple M1, 8 cores, 16 GB RAM, macOS, Go 1.27.5 |
| Broker | franz-go's in-process fake, no network or disk |
| Load | 64 workers, 10 ms handler, one consumer, 5 seconds per run |
| Runs | median of 3 per cell |

| Partitions | Mode | v0.4.0 msgs/s | After v0.4.0 msgs/s | Ideal msgs/s |
| ---: | --- | ---: | ---: | ---: |
| 8 | `Unordered` | 702 | 5,811 | 6,400 |
| 8 | `OrderedByKey` | 707 | 5,819 | 6,400 |
| 64 | `Unordered` | 5,568 | 5,446 | 6,400 |
| 64 | `OrderedByKey` | 5,496 | 5,491 | 6,400 |

These runs leave `Prefetch` unset. With 64 partitions and `Prefetch` set to the worker count of 64,
the later version is about 9% slower than v0.4.0: about 5,050 against 5,530 msgs/s.

Run it with `BROKERKIT_RATE=1 make kafka-stress`.

### RabbitMQ

| Workers | Ideal msgs/s | msgs/s | CPU % | Memory MB |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 50 | 49 / 49 | 1 / 1 | 19 / 17 |
| 4 | 200 | 194 / 194 | 2 / 2 | 20 / 19 |
| 16 | 800 | 777 / 777 | 7 / 4 | 21 / 19 |
| 64 | 3,200 | 3,104 / 3,088 | 21 / 10 | 29 / 24 |
| 128 | 6,400 | 6,180 / 6,202 | 36 / 16 | 41 / 33 |
| 256 | 12,800 | 11,923 / 12,244 | 64 / 28 | 62 / 48 |

## Sizing a subscription

A consume rate is the smallest of three limits. Find which one binds before you change anything.

| Limit | Rate ceiling | Raise it with |
| --- | --- | --- |
| Handler time | `Concurrency` / handler duration | More `Concurrency`, if the downstream can take it |
| Kafka partitions, with `OrderedByPartition` only | assigned partitions / handler duration | More partitions, which re-maps keys and cannot be undone |
| Fetch from the broker | Lane capacity per destination, refilled once per broker round trip | `broker.rabbitmq.brokerPrefetch` on RabbitMQ |

Most real handlers are bound by the first row. A handler that takes 5 ms at the default concurrency
of 16 cannot exceed 16 / 0.005 s = 3,200 messages/s, whatever the broker does. A slow downstream
call lowers it further: at 50 ms the same subscription tops out at 320 messages/s, and the fix is
more concurrency or a faster dependency, not a bigger buffer.

With `OrderedByPartition`, a subscription with 3 assigned partitions runs at most 3 handlers, even at
concurrency 16. In every mode, a group cannot use more instances than the topic has partitions. Plan
the partition count before the first deploy.
See [Kafka parallelism and partitions](/drivers/kafka#kafka-parallelism-and-partitions).

Only a fast handler reaches the fetch limit. On RabbitMQ each destination may have only its lane's
capacity unacknowledged, so a handler that finishes in microseconds waits for the broker to send
the next batch. `broker.rabbitmq.brokerPrefetch` lets the broker send more ahead. It pays only above
the lane capacity and only while the handler is fast, and it costs:

- more memory, because every extra delivery is held in the process;
- a larger redelivery burst after a crash, reconnect, or close;
- a longer wait toward RabbitMQ's `consumer_timeout` for the deliveries it holds;
- a stall across priorities: when one lane fills, intake stops for every lane of the subscription
  until that lane has room ([why](/deep-dives/scheduler#why-lane-capacity-stays-small)).

Raise it when handlers are fast and priorities are roughly balanced. Leave it unset when one
priority can back up while the others must keep flowing.

## Reproduce

The program that produced these tables is not in this repository, so they cannot be re-run from a
checkout. The repository's own benchmark is:

```sh
make bench
```

It starts both brokers and measures BrokerKit's publish, consume, latency, and retry paths. It does
not run the raw clients or pin cores, so do not compare its numbers with the tables above.

## Go further

- [Testing](/development/testing) - the `make bench` target and what each cell reports.
- [How BrokerKit picks the next message](/deep-dives/scheduler) - why lane capacity stays small.
- [Kafka partitions and rebalances](/deep-dives/kafka-lane-balancer) - how partitions move between instances.
