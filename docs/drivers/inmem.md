# In-memory driver

BrokerKit's in-memory driver runs a broker inside your process, so tests and local runs need no RabbitMQ or Kafka and behave the same on every run.

For shared configuration and security, see [Drivers and capabilities](/drivers-and-capabilities).

## How the driver works

The in-memory adapter is the deterministic reference implementation used by
integration tests and [`testkit`](https://github.com/bktrung/brokerkit/tree/main/testkit). It supports isolated or shared
state (`inmem.New` gives each client its own broker, `inmem.NewShared` one
broker for all), delayed delivery on the fake clock `testkit` supplies, [consumer groups](/learn/glossary#consumer-group),
delivery counters, redelivery, topology administration, and injectable test
failures. Messages with the same key go to the same consumer within a group.

Do not use the in-memory adapter to model broker delay lateness or durable
retention. Its fake-clock delays are deterministic, and its replay history is
bounded, evicting the oldest entries at the cap. A consumer group that starts late
from the earliest position gets the retained messages in publish order. History
stays when the last consumer leaves; only `Purge` and `Prune` clear it.

[`inmem.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/inmem/inmem.go),
at `maxDestinationHistory`, `recordHistoryLocked`, and `replayHistoryLocked`,
owns the replay cap and selection.

Start with [`drivers/inmem/inmem.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/inmem/inmem.go), then read its
producer, consumer, admin, ack, and conformance tests. It is the best
adapter to read when diagnosing a port or core semantic before introducing
broker-specific timing or management behavior.

## Go further

- [Drivers and capabilities](/drivers-and-capabilities) - shared configuration, security, and the feature list.
- [Driver contract](/development/driver-contract) - implement the broker-neutral port.
- [Driver conformance](/development/driver-conformance) - validate portability across adapters and capability profiles.
