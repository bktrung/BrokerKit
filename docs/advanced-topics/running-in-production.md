# Running in production

A production service should use a real broker driver, provision topology separately, expose readiness, and shut down through `Client.Close`.

For a runnable composition, see [`examples/consumer/main.go`](https://github.com/bktrung/brokerkit/blob/main/examples/consumer/main.go).

## Set production configuration

Use `brokerkit.env: prod`. Only that exact value turns on the production checks; `production`, `prd`, and other spellings such as `PROD` are rejected at startup. Every environment name may use only letters, digits, `-`, and `_`, so a value such as `prod/us` is rejected instead of sharing production's destinations without its checks. `BROKERKIT_ENV` overrides the file value; see [Environment overrides](/drivers-and-capabilities#environment-overrides).

When `env: prod` is validated, BrokerKit enforces these rules:

| Rule | Applies to |
| --- | --- |
| The in-memory driver is not allowed. | Every driver selection |
| SASL requires TLS. | Kafka and RabbitMQ configurations that select SASL |
| Insecure server-certificate verification is not allowed. | Kafka and RabbitMQ |
| Topology auto-creation is not allowed. | Every driver |
| RabbitMQ queues must use quorum type. | RabbitMQ |

Set `topology.policy: verify` (or `none`) and provision destinations before startup. Use a CA file and normal certificate verification. Keep credentials and driver-specific settings in the service configuration layer, not in handler code. See [Security](/drivers-and-capabilities#security) for the transport fields.

## Use readiness and liveness probes

Use `Client.Ready` for readiness. It is nil only while `Client.Health` is nil and
every registered subscription's runner has admitted a consumer, so a process that
has not attached its consumer yet, or one rebuilding a connection, stays out of
the traffic pool. It also fails while a subscription
[waits to publish a retry or dead-letter copy](/advanced-topics/failure-handling#when-a-copy-cannot-be-published).
Alert on that: the subscription handles nothing new until someone fixes the
destination. `Client.Health` is the liveness-side check: it reports a client
that no longer takes work and any subscription that stopped, and it pings the
current broker connection. It stays nil during such a wait, because a restart
would only repeat finished work.

```go
func probeHandler(client *brokerkit.Client) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", probe(client.Health))
	mux.HandleFunc("/readyz", probe(client.Ready))
	return mux
}

func probe(check func(context.Context) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		if err := check(ctx); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}
```

The two-second deadline is an example probe time limit, not a BrokerKit default.
`Health` pings the broker, so a liveness probe wired to it restarts the process
through a broker outage; point liveness at the process's own serving loop when a
restart there would interrupt recovery and create a restart loop. Keep readiness
on `Client.Ready`, which removes the instance from traffic while BrokerKit reconnects.

## Shut down on SIGTERM

Observe `SIGTERM` with `signal.NotifyContext`, then call `Client.Close` with a fresh timeout context. The timeout must finish before the orchestrator's termination grace period.

The runnable consumer reserves 5 seconds for readiness shutdown, 15 seconds for draining, 5 seconds for close, and 2 seconds for telemetry shutdown, 27 seconds total. That example is sized for Kubernetes' default `terminationGracePeriodSeconds` of 30 seconds. These are deployment choices, not SDK defaults; configure lifecycle time limits for the service.

`Client.Close` drains every registered runner, waits for in-flight publishing, closes the shared producer, and then closes the driver connection. A timed-out phase can continue in the background, and a later close rejoins it instead of starting a duplicate driver call. Use the [Close sequence](/advanced-topics/lifecycle-and-shutdown#close-in-ack-last-order) as the process shutdown contract.

## RabbitMQ's own dead-letter queue

RabbitMQ production queues must use quorum type. BrokerKit's main and retry quorum queue declarations carry `x-dead-letter-strategy=at-least-once` and `x-overflow=reject-publish` and dead-letter to [the broker's own dead-letter queue](/learn/glossary#backstop) `brokerkit.<environment>.<topic>.dlq.<subscription>.backstop`. When topology is provisioned outside BrokerKit, those arguments must match. BrokerKit does not consume this queue or invoke `OnDeadLetter` for entries that reach it.

The broker's delivery limit is the retry policy's `MaxAttempts` plus 5, so about `MaxAttempts + 5` consecutive crash restarts can move a message no handler saw to that queue; stop the crash loop rather than raise the limit.

On a quorum queue, a graceful `Close` returns deliveries that RabbitMQ handed out but no handler had started. BrokerKit returns each one with a requeue nack, which on RabbitMQ 4.3 advances only the broker's `x-acquired-count` and not the `x-delivery-count` the delivery limit is measured on, so it does not count against the broker's delivery limit above. It does not use a BrokerKit retry attempt.

RabbitMQ [parking queues](/learn/glossary#parking-queue) have no length cap. A parked retry leaves when its delay has passed, so a step's queue holds about its retry rate times its delay. A parking queue that keeps growing means handlers fail faster than retries drain; alert on its depth rather than expecting the broker to refuse new retries.

::: warning
Treat a non-empty broker dead-letter queue as an operational incident. Inspect and drain it with broker tooling; it is not the normal BrokerKit dead-letter path.
:::

## Kafka topic policy before deploy

Kafka destinations carry settings BrokerKit mostly does not check. A retry or
dead-letter topic that compacts fails startup, but the replication factor,
`min.insync.replicas`, retention, and the main topic's cleanup policy are
verified by the operator. Confirm the values in the
[Kafka topic policy checklist](/drivers/kafka#pre-deploy-topic-policy-checklist)
on every main, retry, and dead-letter topic before deploying. Read the effective
value and its source, because a topic takes the broker's default for any key
nobody set:

```sh
kafka-topics.sh --bootstrap-server <bootstrap> --describe --topic <topic>
kafka-configs.sh --bootstrap-server <bootstrap> --entity-type topics --entity-name <topic> --describe --all
kafka-configs.sh --bootstrap-server <bootstrap> --entity-type brokers --entity-default --describe
```

The first command prints the topic's replication factor and its topic-level
overrides. The second prints each setting's effective value with the source that
supplied it (`TOPIC_CONFIG`, `DYNAMIC_DEFAULT_BROKER_CONFIG`, or
`DEFAULT_CONFIG`), so an inherited default is visible rather than missing. The
third prints the cluster default a topic inherits when neither the topic nor BrokerKit
sets the key.

## Add observability

Install `otelkit` with `brokerkit.WithObserver` and use the [observability guide](/advanced-topics/observability) for metrics, tracing, provider ownership, and timestamp prerequisites. Use [Alerts](/advanced-topics/alerts) for starting PromQL and keep service-specific thresholds with the service or platform team.

## Pre-launch checklist

- [ ] Set `brokerkit.env` to exactly `prod`; confirm any `BROKERKIT_ENV` override in [Environment overrides](/drivers-and-capabilities#environment-overrides).
- [ ] Select Kafka or RabbitMQ for production; do not select the in-memory driver.
- [ ] Review endpoint TLS, CA, client certificate, and SASL settings in [Security](/drivers-and-capabilities#security).
- [ ] Confirm `broker.tls.insecureSkipVerify` is false and production SASL has TLS enabled.
- [ ] Provision destinations before startup and leave topology auto-creation disabled.
- [ ] Use RabbitMQ quorum queues when the RabbitMQ driver is selected.
- [ ] Confirm the Kafka topic policy on every main, retry, and dead-letter topic when the Kafka driver is selected; the [checklist](/drivers/kafka#pre-deploy-topic-policy-checklist) lists the required values.
- [ ] Expose `Client.Ready` as readiness and `Client.Health` as the liveness-side check, each with a short request deadline.
- [ ] Keep liveness from restarting the process for a broker outage BrokerKit is reconnecting through.
- [ ] Handle `SIGTERM` with a fresh shutdown context and a deadline shorter than the orchestrator grace period.
- [ ] Set lifecycle time limits from handler and broker behavior.
- [ ] Install `otelkit` and review its timestamp and provider shutdown requirements.

## Go further

- [Lifecycle and shutdown](/advanced-topics/lifecycle-and-shutdown) - runner drain and client close;
- [Observability](/advanced-topics/observability) - metrics, tracing, and provider ownership;
- [Alerts](/advanced-topics/alerts) - operational signals and triage; and
- [Drivers and capabilities](/drivers-and-capabilities) - security and provider configuration.
