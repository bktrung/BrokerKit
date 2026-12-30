# Testing strategy

BrokerKit uses several test layers because the repository owns two different kinds of
behavior: the public SDK contract and the broker adapter contract. Choose the
lowest layer that can prove the behavior, then add a higher-level test when
the behavior crosses a package or broker boundary.

The practical default is:

- use [`testkit`](https://github.com/bktrung/brokerkit/blob/main/testkit/testkit.go) for handler behavior;
- use the in-memory driver for end-to-end BrokerKit semantics;
- use [driver conformance](/development/driver-conformance) for adapter portability;
- use broker-backed suites for provider-specific behavior; and
- use the repository gates in the [Makefile](https://github.com/bktrung/brokerkit/blob/main/Makefile) before handing off
  a change.

## Formatting

Use `make format` to format Go source with the repository-pinned `gofumpt`, and
`make format-check` to verify that the tree is clean. The Makefile pins
`gofumpt` and `golangci-lint` together, so the standalone formatter target and
`make lint` apply the same formatting rules. A `gofumpt` installed on `PATH` is not the repository's
formatter. Running a newer `gofumpt` from `PATH` once is not always
idempotent: on some inputs it leaves the tree in a state that neither
formatter accepts until a second pass. `make format` avoids this by using the
pinned version.

```mermaid
flowchart TB
    PURE[Pure package and internal tests]
    ROOT[Root-package behavior tests]
    TESTKIT[testkit handler tests]
    INMEM[In-memory integration]
    CONF[Driver conformance]
    BROKER[RabbitMQ and Kafka suites]
    GATES[API, import, and self-contained gates]

    PURE --> ROOT
    ROOT --> TESTKIT
    ROOT --> INMEM
    INMEM --> CONF
    CONF --> BROKER
    ROOT --> GATES
    CONF --> GATES
    BROKER --> GATES
```

The layers are complementary. A broker test is not a substitute for a
deterministic handler test, and a passing in-memory test is not evidence that a
RabbitMQ or Kafka translation is correct.

## Unit tests for pure packages and internal primitives

Use unit tests when the behavior is an algorithm or a small, broker-independent
contract. These tests should be fast, deterministic, and independent of
network services.

The main pure areas are:

- [`codec/`](https://github.com/bktrung/brokerkit/tree/main/codec) for payload and codec behavior;
- [`internal/clock/`](https://github.com/bktrung/brokerkit/tree/main/internal/clock) for real and fake time;
- [`internal/retry/`](https://github.com/bktrung/brokerkit/tree/main/internal/retry) for backoff ladders and
  retry sanity checks;
- [`internal/sched/`](https://github.com/bktrung/brokerkit/tree/main/internal/sched) for weighted lanes, deadline promotion, and
  fairness;
- [`internal/dispatch/`](https://github.com/bktrung/brokerkit/tree/main/internal/dispatch) for the in-flight
  count; and
- [`internal/lifecycle/`](https://github.com/bktrung/brokerkit/tree/main/internal/lifecycle) for drain state and
  shutdown phases.

An internal test should name the invariant it protects and use the smallest
public surface of that package. It should not reproduce the entire client or
broker setup just to exercise a queue, clock, retry decision, or drain
transition.

These tests are the first place to look when a failure is isolated to timing,
scheduling, dispatch admission, retry decisions, or drain state.
The package-local `*_test.go` files are the authority for the exact fixtures and
invariants.

## Root-package behavior tests

Root tests prove behavior owned by the public `brokerkit` package: client construction,
publishing, subscriptions, workers, routing, settlement, retries, topology,
reconnection, and shutdown. They should test through exported objects whenever
the behavior is visible to an application.

A test file is named after the production file it covers: `publisher_test.go` covers `publisher.go`.
Add a test to that file instead of creating a new one. The exceptions cover several production files:

- [`client_close_test.go`](https://github.com/bktrung/brokerkit/blob/main/client_close_test.go) for the order of a client shutdown;
- [`behavior_test.go`](https://github.com/bktrung/brokerkit/blob/main/behavior_test.go) for whole flows through the public API, such as settle-last ordering;
- [`scheduling_test.go`](https://github.com/bktrung/brokerkit/blob/main/scheduling_test.go) for priorities, fairness, and ordered keys through a running client;
- [`observer_contract_test.go`](https://github.com/bktrung/brokerkit/blob/main/observer_contract_test.go) for the events an observer receives; and
- [`test_harness_test.go`](https://github.com/bktrung/brokerkit/blob/main/test_harness_test.go) for the shared stubs and wait helpers. Look there before writing
  another one.

Root tests may use the in-memory driver as a transport, but the assertion should
be about BrokerKit behavior rather than an in-memory implementation detail. If the
test needs to inspect a broker queue, offset, or provider-specific error, move
it to the appropriate driver suite.

## `testkit` deterministic handler tests

Prefer [`testkit.Client`](https://github.com/bktrung/brokerkit/blob/main/testkit/testkit.go) for application handler tests.
It exposes the normal client, subscription, runner, and handler APIs while
providing deterministic helpers for publishing and observing accepted output.
It is backed by the in-memory driver and a manually advanced clock; the client
is cleaned up through `t.Cleanup`.

### Minimal handler test

A handler test can use the normal subscription and runner APIs while the
in-memory client supplies deterministic delivery:

```go
func TestOrderHandler(t *testing.T) {
	client := testkit.NewClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handled := make(chan struct{})
	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name:   "orders-worker",
		Topics: []string{"orders.created"},
		Handlers: map[string]brokerkit.Handler{
			"orders.created.v1": brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
				close(handled)
				return nil
			}),
		},
	})
	require.NoError(t, err)

	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()
	defer func() {
		cancel()
		require.NoError(t, <-runDone)
	}()

	client.Deliver(t, "orders.created.v1", map[string]string{"id": "order-1"})
	select {
	case <-handled:
	case <-time.After(time.Second):
		t.Fatal("handler did not run")
	}
}
```

The timeout is only a failure bound. For retry tests, wait for the helper's
publication signal before calling `Advance`, rather than sleeping.

Use it to prove decisions such as:

- a handler succeeds and produces the expected application-visible effect;
- a retryable, terminal, or dropped handler result follows the documented
  route;
- retry and dead-letter copies preserve the event identity and relevant
  headers; and
- ordered keys, fanout, and handler concurrency have the expected public
  behavior.

`Deliver`, `Published`, `DLQ`, and `Advance` are observation and timing tools,
not alternate production APIs; they live in
[`testkit/testkit.go`](https://github.com/bktrung/brokerkit/blob/main/testkit/testkit.go).

A publish waits up to one second for its destination to be set up, because a
runner sets up its topics when `Run` starts. When the handler under test
publishes to a topic that no subscription in the test consumes, pass that topic
to `brokerkit.WithPublishTopics` in `NewClient`. Otherwise the publish fails with the
driver's not-found error after that second, and `Published` does not show it.

For the intended test shape, read the package's own tests in `testkit_test.go`.

When testing a retry path, wait until the retry publication is observable
before advancing the fake clock. The helper's capture signal and explicit
channels are preferable to a real-time sleep.

### Recording observer events

When a test needs to inspect observer traffic, use
[`testkit.NewRecorder`](https://github.com/bktrung/brokerkit/blob/main/testkit/observer_recorder.go)
rather than writing a collector observer. It implements `brokerkit.Observer` and keeps
every call:

```go
recorder := testkit.NewRecorder()
client := testkit.NewClient(t, brokerkit.WithObserver(recorder))

// ... run the scenario ...

waitCtx, cancel := context.WithTimeout(context.Background(), time.Second)
defer cancel()

err := recorder.Wait(waitCtx, func(calls []testkit.ObserverCall) bool {
	for _, call := range calls {
		if call.Op == testkit.ObserverOpRecord && call.Kind == brokerkit.ObserverRetryScheduled {
			return true
		}
	}
	return false
})
require.NoError(t, err)
```

`Wait` snapshots the recorded calls, runs the predicate outside the recorder
lock, and re-runs it when another call arrives. It returns `nil` once the
predicate accepts, or `ctx.Err()` when the context ends. Give it a bounded
context so a missing event fails with a clear timeout instead of hanging.

Each recorded call is an `ObserverCall` with an `Op` of `start`, `finish`, or
`record`, the `Kind`, and a `Token` where one applies. Exactly one of its
`Start`, `Finish`, or `Point` fields carries the event; the other two are zero.
Which event fields are populated for a given kind is a property of the SDK, not
the recorder: see [Observer events](/development/observer-events).

Three properties matter when writing assertions:

- **Concurrency safe.** The observer methods, `Calls`, and `Wait` can all be
  used concurrently.
- **Copied on read.** `Calls` returns a copy of the slice and copies
  `Finish.Results`, so mutating what you get back cannot corrupt the recorder.
- **Capture order, not SDK order.** Calls appear in the order the recorder
  serialized them. BrokerKit guarantees only that one message's `Start` precedes its
  own `Finish`; calls for different messages interleave freely, so do not assert
  on the relative order of unrelated events.

Always build one with `NewRecorder`; the zero value cannot wait.

Reach for a custom observer only when the test needs behavior beyond capture,
such as forwarding events onward or triggering a side effect. A wrapper can
delegate to both, as
[`observer_contract_test.go`](https://github.com/bktrung/brokerkit/blob/main/observer_contract_test.go)
shows. A hand-rolled observer that only stores calls is reimplementing the
recorder's locking and copying.

## Kafka stress test

Run `make kafka-stress` when a change touches the Kafka consumer, its commits, or how the core
settles a delivery. It needs no broker and takes about a minute.

[`tools/kafkastress`](https://github.com/bktrung/brokerkit/tree/main/tools/kafkastress) runs the driver
through its port against an in-process fake broker while members join, leave, and crash, handlers hang,
and commits fail. A ledger kept apart from the driver records what handlers finished, and judges every
offset commit as the broker receives it. The run fails on a lost record, a commit past unfinished work,
a commit by a member that does not own the partition, broken ordering, or a stored offset that never
catches up. A second test runs members that misuse the port, to prove that the ledger notices.

`BROKERKIT_RATE=1 make kafka-stress` also measures throughput through the public API. Use an idle
machine, and compare only with runs from the same one.

## OTLP metric export boundary tests

Use the OTLP boundary test when a change crosses from observer events, through
`otelkit`, into the exported metric wire format. Everything below that boundary
is covered by ordinary unit tests; this one exists because exporter setup can
look correct while the bytes on the wire are wrong.

[`tools/otlpboundary/otlp_boundary_test.go`](https://github.com/bktrung/brokerkit/blob/main/tools/otlpboundary/otlp_boundary_test.go)
runs an in-process `httptest` collector, points the OTLP HTTP exporter at it
with gzip compression, and captures the request. It then decompresses the body,
unmarshals the protobuf `ExportMetricsServiceRequest`, and asserts on metric
count, metric names, data-point attribute keys, and resource attribute keys.
The assertions run against the decoded payload, so the test covers the real
compressed request rather than the exporter configuration.

The scenarios drive an in-memory client on a fake clock through deadline
promotion, backlog sampling with a known head age, retry scheduling, and
dead-letter publication. A forwarding observer feeds both `otelkit.Observer` and
a recorder, and the recorder waits synchronize on the observer events before
the provider is flushed.

The tool is its own Go module, so it does not run under the root `go test
./...`. Run it with:

```sh
make otlp-boundary
```

## In-memory integration tests

Use the in-memory adapter when the test needs the complete BrokerKit path but does not
need a real broker. This is the right layer for interactions among client
configuration, topology preparation, publishing, consumption, dispatch,
settlement, retry routing, ordering, drain, and reconnect behavior.

The adapter is deterministic and provides the reference implementation for the
port. Its integration tests live under
[`drivers/inmem/`](https://github.com/bktrung/brokerkit/tree/main/drivers/inmem), including settlement, drain,
successor-family, topology, and reconnect cases. The in-memory suite is also
the transport used by `testkit`, but direct adapter tests can inspect port-level
state more closely when that is the behavior under test.

Keep the distinction clear:

- `testkit` asks whether a service author sees the right handler-facing result;
- root-package tests ask whether BrokerKit orchestration produces that result; and
- in-memory driver tests ask whether the reference adapter fulfills the port
  while supporting that orchestration.

Do not use the in-memory adapter to make a claim about RabbitMQ queue
semantics, Kafka offsets, partition ownership, management APIs, or broker
durability.

## Driver conformance tests

Use [driver conformance](/development/driver-conformance) when implementing or changing
an adapter's implementation of the broker-independent port. The shared suite
checks the same publish, consume, settlement, deferred delivery, topology,
lifecycle, capability, fault, ordering, drain, lag, rebalance, and enqueue
time/backlog contract against each candidate.

The provider test supplies an inspector and any deterministic fault or deadline
fixtures. The shared package must not import a concrete driver. A conformance
pass proves portability through the port; it does not prove provider-specific
features or production broker configuration.

Read [`driver/driver.go`](https://github.com/bktrung/brokerkit/blob/main/driver/driver.go) and
[`driver/conformance/`](https://github.com/bktrung/brokerkit/tree/main/driver/conformance) together when a port test
fails. The conformance page explains full and strict profiles, behavior vectors,
skipped checks, fixture registration, and provider run paths.

## Broker-backed RabbitMQ and Kafka tests

These tests live in `_integration_test.go` files behind the `//go:build
integration` tag. A test file is an integration file, and is named
`_integration_test.go`, if and only if it requires a process this repository did
not start; the commands for both sides of that line are under "Which targets
contact a broker" below.

Use live broker tests only when the behavior depends on the provider or its
client library. Examples include:

- RabbitMQ acknowledgement, exchange and queue declarations, management
  inspection, deferred queues, ordering, reconnect, TLS, and broker-specific
  admission behavior under [`drivers/rabbitmq/`](https://github.com/bktrung/brokerkit/tree/main/drivers/rabbitmq);
- Kafka producer confirmation, offsets, partitions, classic consumer groups,
  rebalancing, deferred records, lag, TLS, and Kafka error mapping under
  [`drivers/kafka/`](https://github.com/bktrung/brokerkit/tree/main/drivers/kafka); and
- provider-specific fault injectors and inspectors used by the shared
  conformance suite.

The [Makefile](https://github.com/bktrung/brokerkit/blob/main/Makefile) owns the broker lifecycle and suite targets.
Use its `test-rabbitmq`, `test-kafka`, `test-kafka-conformance`,
`test-infra`, and `test-driver-flip` targets instead of copying fixture setup
into documentation or test scripts. Each passes `-tags integration` and an
explicit endpoint, so an unreachable fixture fails the run rather than turning
that suite into a skip.

`bench` measures the same public API through both drivers: publish throughput
at one, four and sixteen concurrent publishers, consume-and-settle throughput
on one lane at several handler concurrencies and handler hold times, and also
on an ordered subscription, end-to-end latency, and retry-path throughput
beside its tier delay. The comment on the `bench` entry in the
[Makefile](https://github.com/bktrung/brokerkit/blob/main/Makefile) names the cells and says what each shape measures,
and it is the enumeration to read rather than a copy here that a moved cell
leaves silently wrong.

Each broker-backed cell prints `dups`, the deliveries it saw beyond what its shape expects,
and a bench cell fails on a duplicate rather than absorb one into its rate, so
`dups` prints zero on a passing run. The in-memory scheduler fairness benchmark
reports per-priority percentiles instead. The ordinary publish and consume
benchmarks in `bench_integration_test.go` report `goroutines-delta`, the
goroutines the run left behind; the consume sweep does not report it.

Only the ordinary consume cells report `lag-max`, the largest backlog the
consumer reported. Those cells also report `heap-max`, the largest live heap
the process held. The consume sweep reports `heap-max-B` and no lag, and
`-benchmem` adds the allocations and the bytes each corpus cost, so a cell can
show pending work as well as a rate.

A Kafka run creates its destinations with `BROKERKIT_KAFKA_PARTITIONS` partitions
through the driver's partition-count option, so the count its output reports
is the one the run asked for rather than one the broker chose, and the
fixture's own count stands in when the variable is unset or unusable.

It starts both fixtures, creates only its own namespaced destinations, and
asks each driver's maintenance port to delete them afterwards. The harness
prunes its destinations and its `brokerkit.bench.*` exchanges, retrying a few times;
RabbitMQ's maintenance port deletes an exchange once nothing is bound to it.
An exchange that still cannot be removed is reported by `Close` without
failing the run.

The run joins no gate, because a throughput number describes the machine it
ran on and a gate that fails on a busy one is a gate people learn to ignore.
Run it on a quiet machine and read its output as a comparison between the two
drivers, never as a threshold.

`test-driver-flip` is the driver-flip acceptance: it builds the two
`examples/acceptance` services once, runs the identical binaries against Kafka
and RabbitMQ with one corpus, and diffs the behaviour vectors. It needs both
brokers, takes a few minutes, and writes its artifacts to `.cache/driver-flip`.
Artifacts include binary digests in the test log, service logs, behaviour vectors,
arrival order, and reported limits; the harness does not emit source-tree manifests.
Size the corpus with `BROKERKIT_DRIVER_FLIP_CORPUS` (default 10 000). It is not a
required gate; run it deliberately. Each broker run has a 60-second
no-progress detector, so a stall fails the run with the count consumed so far
and that consumer's output; read a stall failure alongside that output.

### Which targets contact a broker

A test file is an integration file, and is named `_integration_test.go`, if and
only if it requires a process this repository did not start. Scope is irrelevant:
a single-unit test that needs a broker is an integration file, and an untagged
file may cross three packages. The file carries `//go:build integration` for the
same reason, and the guard in `internal/testlayout` fails when the tag and the
name disagree in either direction.

That makes the split a compile-time one, so a run never decides at run time
whether infrastructure is reachable. `make test-fast` and `make test` run every
test that needs no broker; the integration files are not compiled into them at
all, so no test in either run connects to a broker. Those two targets are the
default gate and they stay runnable with nothing listening.

`make test-infra` compiles the integration half, `go test -count=1 -p 1 -tags integration
-timeout 20m ./...`, with Kafka and RabbitMQ started first. An unreachable fixture fails the run.
It includes Kafka conformance, which runs under the integration tag and takes about 2 minutes.
It leaves the driver flip, gated by `BROKERKIT_DRIVER_FLIP`, out; run it with `make test-driver-flip`. Packages run one at a time because the broker-backed suites share both
fixtures and the machine.

The per-driver targets are the same tag with a narrower package list:
`test-kafka`, `test-rabbitmq`, `test-rabbitmq-driver`,
`test-rabbitmq-conformance`, `test-kafka-conformance`, and `test-driver-flip`.
Each starts the fixtures it needs and passes `-tags integration`, so each one
keeps running the tests it names.

`bench` is the same tag as well: it contacts both brokers and starts the
fixtures it needs. Its package also holds the in-memory harness test, which
needs no broker and is untagged, so the target passes `-run '^$'` beside
`-bench` to select the benchmarks and leave that test out. An integration test
pointed at an unreachable broker fails rather than skips. The benchmarks in
`examples/bench` are the exception: they probe their endpoint first and skip
with a reason when the broker is unreachable.

`BROKERKIT_KAFKA_ENDPOINT` and `BROKERKIT_RABBITMQ_ENDPOINT` say *where* a fixture is. Unset
means the documented default address. Point a run at your own fixture with
`BROKERKIT_KAFKA_ENDPOINT` (for example `localhost:19131`) and
`BROKERKIT_RABBITMQ_ENDPOINT` (for example
`amqp://guest:guest@localhost:15131/`); the broker-backed targets honour both,
falling back to the port their own `KAFKA_PORT` or `RABBITMQ_PORT` variable
selects. The acceptance run remains env-gated and fails when its required
brokers are unavailable, because a comparison that never ran is not a
benchmark result.

Tests that build a `kgo` client only to inspect its resolved options, or to drive
a path whose network calls are stubbed out, pass `noDialKafkaOption`. franz-go
dials a seed broker from a background metadata fetch, so a client built from a
compiled-in endpoint reaches whatever happens to be listening on that port, from
a test that never needs a broker.

Keep provider tests isolated from one another. Use the fixture cleanup helpers,
remove queues, topics, and groups created by the test, and do not reset a
shared broker that the test did not start.

## Failure injection and reconnect testing

Failure tests should exercise the recovery contract, not just prove that an
error was returned. A useful failure sequence is:

1. publish or receive a control message;
2. inject a transient connection, lane, delivery, or publication failure;
3. assert the error classification and channel liveness;
4. assert that unsettled work is redelivered and settled exactly once after
   recovery; and
5. assert that a later publish or delivery succeeds without a phantom duplicate
   or lost message.

The shared fault contract is implemented in
[`driver/conformance/failure.go`](https://github.com/bktrung/brokerkit/blob/main/driver/conformance/failure.go). Coverage
splits by layer:

- **Core reconnect and lane repair:** [`reconnect_test.go`](https://github.com/bktrung/brokerkit/blob/main/reconnect_test.go)
  and [`runner_consumer_test.go`](https://github.com/bktrung/brokerkit/blob/main/runner_consumer_test.go).
- **Provider-specific recovery:** [`drivers/rabbitmq/rabbitmq_integration_test.go`](https://github.com/bktrung/brokerkit/blob/main/drivers/rabbitmq/rabbitmq_integration_test.go),
  the RabbitMQ fault injector, and the matching Kafka or in-memory tests.

Delivery is at least once. Duplicate delivery, uncertain acknowledgement, and
redelivery after a connection or process failure are expected contract paths.
Tests for handlers and side effects must therefore include retry and duplicate
delivery cases and make the effect idempotent, rather than treating a second
delivery as an impossible test artifact.

## Shutdown and settlement testing

Shutdown tests must distinguish admission, drain, settlement, release, and
connection close. The expected behavior is not simply that a goroutine
returns. Assert the public lifecycle result:

- no new delivery is admitted after drain starts;
- already delivered work remains settleable during drain;
- successor publication completes before the original delivery is
  acknowledged;
- an unsettled stop reports the documented refusal or drain timeout;
- release abandons outstanding deliveries for redelivery; and
- successful stop closes the driver message channel at the documented point.

Core lifecycle coverage starts with [`client_close_test.go`](https://github.com/bktrung/brokerkit/blob/main/client_close_test.go), [`runner_test.go`](https://github.com/bktrung/brokerkit/blob/main/runner_test.go), and
[`settlement_test.go`](https://github.com/bktrung/brokerkit/blob/main/settlement_test.go). Driver-level
drain, stop, release, and reconnect behavior is covered by the adapter suites
and the conformance drain group.

Do not make shutdown tests pass by adding a longer sleep. Arrange an explicit
settlement signal, use the lifecycle API under test, and assert the resulting
state or error.

## Fake time

A unit test never waits in real time. `make lint` rejects `time.Sleep` in every test file that does not
need a broker. Take the first row that matches:

| The test | Use |
| --- | --- |
| Talks to a broker, a TCP listener, or an `httptest` server | Real time, and a bounded wait for a condition |
| Tests a handler through `testkit` | `testkit.Client.Advance` |
| Calls time-dependent code directly, without goroutines | `clock.Fake` from [`internal/clock`](https://github.com/bktrung/brokerkit/tree/main/internal/clock) |
| Checks which timers the code asked for, or jumps past several deadlines at once | `clock.Fake` |
| Is a benchmark | `clock.Fake`, because `synctest.Test` needs a `*testing.T` |
| Has goroutines, timeouts, backoff, or must show that nothing happens | [`testing/synctest`](https://pkg.go.dev/testing/synctest), with the client on its default clock |

`clock.Fake` moves only code that asks it for the time. The handler timeout, the settlement window, the
dispatch drain, and the backlog call use `context.WithTimeout`, which it does not move. Inside
`synctest.Test` all of them run on fake time.

To show that nothing happens, call `synctest.Wait` and then assert. It returns once every goroutine of
the test is blocked, so there is no window to guess. `synctest.Sleep` moves time forward and then does the
same.

Rules for a test inside `synctest.Test`:

- Keep `t.Run` and `t.Parallel` outside it, with one `synctest.Test` per subtest.
- Create the client and its channels inside it, and close the client before it ends.
- Only one goroutine may call `synctest.Sleep` or `synctest.Wait` at a time. A handler that simulates work
  waits on `<-time.After(d)` instead.
- A goroutine that waits for a mutex does not count as blocked, so fake time stops until it gets the mutex.
- With `clock.Fake` in the same test, the two clocks move separately. While the code waits for
  `clock.Fake`, the standard clock jumps to its next deadline, so a handler timeout can pass first.

Use channels, runner completion, and publication capture signals for events that are not about time. In a
broker test, a deadline only limits how long a broken test runs. Make it long enough for a busy machine,
and keep it apart from a deadline that the test expects to pass.

## Public behavior versus internal mocking

Assert through the public API when the behavior is visible to a service author,
is part of the driver contract, or is an invariant shared by multiple
implementations. This keeps tests resilient to changes in worker structure,
lane names, helper functions, and broker client choice.

Use a lower-level or fake boundary only when it makes a real invariant
deterministic:

- test a scheduler, retry ladder, clock, or drain transition directly in
  its package;
- use the in-memory driver or `testkit` for BrokerKit behavior instead of mocking the
  worker's internal queues;
- use a driver conformance fixture to inject a port-level failure instead of
  reaching into core goroutines; and
- use a broker-backed test when the claim is about a broker client or broker
  state that the port intentionally hides.

A mock that only mirrors the implementation can pass while the public behavior
is broken. Prefer a test that publishes, consumes, settles, drains, or observes
the result through the same boundary a caller uses.

## API and repository boundary checks

Tests protect runtime behavior, but repository gates protect the surfaces that
make those tests meaningful:

- API-diff checks compare the current root, driver, codec, `codec/protobuf`, `testkit`, and `otelkit`
  surfaces with their committed baselines in
  [`testdata/api-diff/`](https://github.com/bktrung/brokerkit/tree/main/testdata/api-diff); the
  `otelkit` baseline is
  [`otelkit.export`](https://github.com/bktrung/brokerkit/blob/main/testdata/api-diff/otelkit.export).
  An incompatible change fails the check and is a release decision, not a
  baseline-maintenance detail; record it only through the Makefile's explicitly
  approved baseline workflow. An addition fails too, until the same commit
  records it in the baseline with
  `make record-api-diff-baseline`, which prints the recorded
  changes. The baselines are binary, so copy that output into the commit message. Either half can be turned off for one local run:
  `API_DIFF_ENFORCE=0` for incompatible changes and `API_DIFF_ADDITIONS_ENFORCE=0`
  for additions.
- See [API compatibility](/development/api-compatibility) for the public
  release promise and the surface these checks protect.
- `verify-agnostic` runs the `depguard` rules in
  [`.golangci.yml`](https://github.com/bktrung/brokerkit/blob/main/.golangci.yml). It prevents core code from importing
  concrete drivers or broker clients and prevents the conformance package from
  importing a driver.
- `verify-self-contained` checks that repository documentation does not rely on
  unresolved design-record identifiers or paths. Its implementation and
  rationale are in the [Makefile](https://github.com/bktrung/brokerkit/blob/main/Makefile).
- `check-doc-source-links` fails when a page under `docs/` cites a Go file by line
  number, because those lines move.
- `check-observer-events` fails when the generated
  [observer event reference](/development/observer-events) no longer matches
  [`observer.go`](https://github.com/bktrung/brokerkit/blob/main/observer.go).
- `check-fixture` runs the tests that need no broker, then the API-diff,
  source-link, and observer-event checks.
- `vulncheck` runs the pinned `govulncheck` scanner against the root module and
  every `tools/*` module. Run it as a release and dependency-change gate with
  `make vulncheck`; it is network-dependent and is not part of `test-fast` or
  `check-fixture`.

These are repository contract checks, not substitutes for a handler or broker
test. Run them when changing exported symbols, package boundaries, driver
interfaces, or maintainer documentation.

## Choosing a test before changing code

Ask where the claimed behavior lives:

| Change | First test layer | Add when needed |
| --- | --- | --- |
| Handler result, retry policy, dead letter, event payload | `testkit` | Root or in-memory integration for orchestration boundaries |
| Root publish, subscribe, dispatch, settlement, topology, lifecycle | Root-package behavior tests | In-memory integration and failure/reconnect cases |
| Clock, retry ladder, scheduler, dispatch, lifecycle state | Pure package tests | Root behavior test if the public contract is also at risk |
| Port behavior or driver capability | Shared conformance | Provider-specific broker tests |
| RabbitMQ or Kafka client/broker behavior | Provider suite | Conformance if the port contract changed |
| Exported API or import boundary | Makefile API/boundary gates | Runtime tests when behavior also changed |

When in doubt, begin with a public behavior test that fails without the
change, then add the narrow unit or provider test that explains the underlying
invariant. Keep both only when they protect different boundaries.

## Maintainer route

Read [Architecture](/development/architecture) for package ownership, [Publish flow](/development/publish-flow)
and [Consume flow](/development/consume-flow) for runtime paths, then
[Driver conformance](/development/driver-conformance) for adapter portability. This page
explains where to place and how to shape the tests that protect those paths.

The [Makefile](https://github.com/bktrung/brokerkit/blob/main/Makefile), test source, API fixtures, and CI definition in
[`.github/workflows/ci.yml`](https://github.com/bktrung/brokerkit/blob/main/.github/workflows/ci.yml) own the current commands and gate
composition. This page records the strategy and decision rules, not a second
copy of those command implementations.

## Go further

- [Architecture](/development/architecture) - package ownership and import boundaries.
- [Driver conformance](/development/driver-conformance) - the shared suite every adapter runs.
- [Benchmarks](/development/benchmarks) - the benchmark harness and how to reproduce its numbers.
