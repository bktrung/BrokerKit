# Message

BrokerKit carries an event from a publisher to a handler through a broker-neutral
message model. The model separates the application contract, the wire
metadata, and the driver transport so application code does not need to know
which messaging system is underneath it.

New to a term? See the [glossary](/learn/glossary).

If you are new to BrokerKit, read [Getting started](/learn/getting-started) first. This
page explains what the message-related types mean and how to use them safely.

A message travels this path:

```mermaid
flowchart TB
    Payload[Typed payload] --> Wire[Envelope and body] --> Transport[Driver message] --> Event[Event] --> H([handler])
```

## Start with the right type

BrokerKit has several types with "message" in their role. They are not interchangeable:

| You need to... | Use | Owned by |
| --- | --- | --- |
| Handle one delivered event | [`brokerkit.Event`](https://github.com/bktrung/brokerkit/blob/main/event.go) | Application handler |
| Describe one item in a publish batch | [`brokerkit.Message`](https://github.com/bktrung/brokerkit/blob/main/publisher.go) | Publisher API |
| Carry canonical metadata | [`brokerkit.Envelope`](https://github.com/bktrung/brokerkit/blob/main/envelope.go) | BrokerKit wire contract |
| Adapt to a transport | [`driver.InboundMessage`](https://github.com/bktrung/brokerkit/blob/main/driver/message.go) and `driver.OutboundMessage` | Driver implementation |

The usual application path is:

1. `Publisher.Publish` or `Publisher.PublishBatch` accepts a typed payload.
2. BrokerKit encodes the payload and builds an envelope.
3. The selected driver transports the encoded body and headers.
4. BrokerKit reconstructs an `Event` for the matching handler.
5. The handler returns an outcome, and BrokerKit acks or nacks the delivery from that
   outcome.

Application handlers should work with `Event`. Driver implementations work
with `driver.InboundMessage` and `driver.OutboundMessage`. Most application
code never needs to construct either driver type.

## Publish a message

`Publisher.Publish` takes an event type, a payload, and optional message
metadata. The payload is encoded by the client's configured codec; a new client
uses JSON by default. [Payload formats](#payload-formats) covers Protocol Buffers and
raw bytes.

```go
type OrderPlaced struct {
	OrderID string `json:"orderId"`
}

id, err := client.Publisher().Publish(
	ctx,
	"orders.placed.v1",
	OrderPlaced{OrderID: "order-123"},
	brokerkit.WithKey("order-123"),
	brokerkit.WithSubject("order:order-123"),
	brokerkit.WithIdempotencyKey("order-placed:order-123"),
	brokerkit.WithHeader("x-request-id", "request-123"),
)
if err != nil {
	return fmt.Errorf("publish order: %w", err)
}
log.Printf("published event %s", id)
```

`Publish` returns after the selected driver reports durable acknowledgement. It
returns the generated event ID, not the idempotency key. These identifiers have
different jobs:

- **[Event ID](/learn/glossary#event-id)** identifies this published event instance and is available from
  `Event.ID()`.
- **[Idempotency key](/learn/glossary#idempotency-key)** identifies the business operation that a handler should
  apply at most once. `Event.IdempotencyKey()` returns the producer-provided
  key, or the event ID when no key was provided.

The most common metadata options are:

- `WithKey` - sets the partition/routing key and takes precedence over the
  subject and generated event ID;
- `WithSubject` - records the business subject and supplies the default key
  when no key is provided;
- `WithIdempotencyKey` - carries the stable application deduplication key;
- `WithHeader` - adds a user-defined extension header (see the size note below); the
  publish fails when the key is one BrokerKit or the broker reserves, such as one
  starting with `brokerkit`, `ce_`, or `ce-`;
- `WithCorrelationID` and `WithCausedBy` - connect events in one workflow;
- `WithContentType` - selects the codec for this message; see
  [Payload formats](#payload-formats); and
- `WithExpiry` and `WithMaxAttempts` - constrain delivery lifetime and retry
  attempts.

See [`PublishOption`](https://github.com/bktrung/brokerkit/blob/main/publisher.go) for the complete option contract.

Headers have a size cap: `codec.maxHeaderBytes`, 8 KiB by default, or less when
the broker allows less. When the encoded envelope is over the cap, BrokerKit drops
your `WithHeader` headers first, then optional descriptive fields such as the
subject and trace state. The fields BrokerKit needs to deliver, retry, and deduplicate
are never dropped; if the envelope is still too large, the publish fails. Keep
extension headers small and do not rely on them arriving when the envelope is
near the cap.
The full order, and what happens to a dead-letter copy that grows past the cap,
is in [Header size cap](/deep-dives/header-budget).

## Publish a batch

`brokerkit.Message` is the input descriptor for `PublishBatch`; it is not the object
passed to a handler. Each item contains an event type, a payload, and options
for that item:

```go
result, err := client.Publisher().PublishBatch(ctx, []brokerkit.Message{
	{
		EventType: "orders.placed.v1",
		Payload:   OrderPlaced{OrderID: "order-123"},
		Opts: []brokerkit.PublishOption{
			brokerkit.WithKey("order-123"),
			brokerkit.WithIdempotencyKey("order-placed:order-123"),
		},
	},
	{
		EventType: "orders.audit.v1",
		Payload:   map[string]string{"orderId": "order-123"},
	},
})
if err != nil {
	return fmt.Errorf("publish batch: %w", err)
}
for index, item := range result.Results {
	if item.Err != nil {
		log.Printf("message %d failed: %v", index, item.Err)
		continue
	}
	log.Printf("message %d published as %s", index, item.ID)
}
```

Batch publishing preserves input order in `BatchResult.Results` and makes no
all-or-nothing promise. A transport-wide failure is returned as the method error; an
individual item failure is reported in its `MessageResult`.

## Consume a message

Handlers receive `*brokerkit.Event`, which gives access to the decoded message view
without exposing the driver's [ack and nack](/learn/glossary#settlement) mechanism:

```go
func handleOrder(ctx context.Context, event *brokerkit.Event) error {
	var placed OrderPlaced
	if err := event.Decode(&placed); err != nil {
		return brokerkit.Terminal(fmt.Errorf("decode %s: %w", event.Type(), err))
	}

	// Make the application side effect idempotent with this key.
	if err := applyOrder(ctx, event.IdempotencyKey(), placed); err != nil {
		return err
	}
	return nil
}
```

`Event.Decode` uses the codec selected for that event. Decode into a typed
payload that matches the event contract instead of making handlers depend on
raw transport bytes. `Event.Raw()` is available when an application genuinely
needs the undecoded body, and returns an independent copy.

On consume, BrokerKit picks the [codec](/learn/glossary#codec) whose content type
matches the event's `datacontenttype`, and uses the `codec.default` codec when the
event has none. See [Payload formats](#payload-formats).

The event type is the handler-routing key. Register the same versioned type
that the publisher emits:

```go
runner, err := client.Subscribe(ctx, brokerkit.Subscription{
	Name:   "order-projector",
	Topics: []string{"orders.placed"},
	Handlers: map[string]brokerkit.Handler{
		"orders.placed.v1": brokerkit.HandlerFunc(handleOrder),
	},
})
```

BrokerKit derives the [topic](/learn/glossary#logical-topic) `orders.placed` from the versioned event type
`orders.placed.v1` by removing the trailing `.v1` segment. Use
`brokerkit.WithTopic` when publishing only if the application intentionally uses a
different topic.

## Payload formats

| Codec | Content type | Payload |
| --- | --- | --- |
| `codec.JSON{}` | `application/json` | Any value `encoding/json` accepts, except a `[]byte` or a Protocol Buffers message. Always registered. |
| `protobuf.Codec{}` from `codec/protobuf` | `application/protobuf` | A generated Protocol Buffers message. |
| `codec.Bytes{MediaType: "application/avro"}` | The `MediaType`, or `application/octet-stream` when empty | A `[]byte` that is already encoded. It is sent unchanged. |

The JSON codec checks only the payload itself, and only for the exact type `[]byte`. It
still sends a named byte-slice type as base64, except `json.RawMessage`, and still sends a
Protocol Buffers message inside a struct as JSON. `codec.Bytes` accepts only `[]byte`, so convert a
named type first.

Register the formats a client publishes or reads, and choose one per message:

```go
client, err := brokerkit.New(ctx, cfg,
	brokerkit.WithDriver(kafka.Driver{}),
	brokerkit.WithCodec(codec.JSON{}, protobuf.Codec{}),
)

id, err := client.Publisher().Publish(ctx, "orders.placed.v2", orderPB,
	brokerkit.WithContentType("application/protobuf"))
```

To read the event, use the generated pointer type in the handler:

```go
brokerkit.Typed(func(ctx context.Context, event *brokerkit.Event, order *pb.Order) error {
	return save(ctx, order)
})
```

The first codec given to `WithCodec` publishes every message that has no
`WithContentType`. Keep `codec.JSON{}` first to keep JSON as the default. If you then
forget the option, a Protocol Buffers message or a `[]byte` fails to publish instead of
being sent as JSON.

`WithContentType` fails the publish when no codec is registered for the value. In a
batch, that stops every message before any is sent.

The Protocol Buffers format does not record the message type, and decoding into the
wrong type can succeed with wrong values. Use one message type for each event type, and
publish a different message under a new event type.

For any other format, implement `codec.Codec` (a name, a content type, `Encode`, and
`Decode`).

### Move an event to another format

A delivery that has a handler but no registered codec is dead-lettered with the reason
`decode`, without a retry. A delivery with no handler needs no codec: it follows
`UnmatchedPolicy`, which by default acknowledges and discards it. Change consumers first:

1. In every service that handles the event, register the new codec and add a handler for
   the new event type, such as `orders.placed.v2`. Deploy all of these services. Services
   that do not handle the event need no change, unless they set `UnmatchedPolicy` to
   `DeadLetter`.
   Do not publish before this step is complete. A service that handles only the old event
   type acknowledges the new one by default and keeps no copy, so it loses those events. A
   handler for `orders.*` also matches the new type, so that service needs the codec too.
2. Publish the new format under the new event type.
3. Remove the old handler when no old messages remain, including in retry topics and
   the dead-letter queue.

A codec does not let BrokerKit read messages from other tools. Every message needs the
[envelope](#metadata-and-the-envelope) headers, whatever its payload format.

## Metadata and the envelope

An `Envelope` is the canonical metadata BrokerKit serializes as
message headers. It is separate from the payload body. The envelope carries
several kinds of information:

| Category | Examples | Handler access |
| --- | --- | --- |
| Identity | `ID`, `Type`, `Source`, `Time` | `ID()`, `Type()`, `Source()`, `Time()` |
| Business context | `Subject`, `DataSchema` | `Subject()` or `Header()` |
| Delivery | `Priority`, `Attempt`, `MaxAttempts`, `Expiry` | `Priority()`, `Attempt()`, `MaxAttempts()` |
| Workflow | `CorrelationID`, `CausationID` | `CorrelationID()`, `CausationID()` |
| Reliability | `IdempotencyKey`, `OriginalDest`, `DueTime` | `IdempotencyKey()` or `Header()` |
| Diagnostics | dead-letter reason, error, time, and details | dead-letter callback payload |
| Tracing and extensions | trace context and user headers | `Header()` |

Use the `Event` accessors in application code. Use `Envelope.EncodeHeaders` and
`DecodeHeaders` only when implementing or testing a wire boundary. The driver
is responsible for moving the encoded headers and body; it must not reinterpret
BrokerKit's destination or envelope fields.

### Read a header

`Event.Header` reads a canonical header or an extension header without exposing
the internal header map:

```go
requestID, ok := event.Header("x-request-id")
if ok {
	log.Printf("handling request %s", requestID)
}
```

Headers are useful for small routing, tracing, and diagnostic values. Put the
business payload in the typed body so it can be versioned and decoded as a
contract.

## Context belongs to the operation

BrokerKit does not store a `context.Context` inside `Event`. Instead:

- publishing accepts a context that controls encoding, transport, and
  acknowledgement;
- handlers receive a context that carries cancellation and deadlines for the
  current delivery; and
- a [drain](/learn/glossary#drain) lets running handlers finish and cancels their context only near
  the end of its time limit.

Pass the handler context to downstream calls:

```go
func handleOrder(ctx context.Context, event *brokerkit.Event) error {
	var placed OrderPlaced
	if err := event.Decode(&placed); err != nil {
		return brokerkit.Terminal(err)
	}
	return applyOrder(ctx, event.IdempotencyKey(), placed)
}
```

Return when the context is done. At the handler timeout BrokerKit cancels it; the
handler's return value still chooses ack or retry. BrokerKit can stop waiting for a
handler, but it cannot stop one: a handler that ignores its context can keep
running while a redelivered copy executes, so the same work can overlap
([what happens to a stuck handler](/development/consume-flow#running-the-handler)).

Do not save the handler context for later work. Start asynchronous work only
when the application owns its lifecycle and can define what delivery
completion means for that work.

## The handler result decides the ack

BrokerKit intentionally does not expose explicit `Ack()` and `Nack()` methods
on `Event`. The handler's return value is the application-level ack or nack
decision:

| Handler result | BrokerKit behavior |
| --- | --- |
| `nil` | Acknowledge the delivery as handled. |
| Ordinary error | Apply the subscription retry policy. |
| `brokerkit.Terminal(err)` | Stop retrying and dead-letter the event. |
| `brokerkit.Drop(err)` | Acknowledge the event without applying its effect or retaining a copy. |

Malformed payloads and permanent validation failures should normally be
terminal. Transient downstream failures should return their ordinary error so
the configured retry policy can decide when to try again. Successful handlers
must return `nil` only after their idempotent side effect has completed.

## Delivery identity and redelivery

BrokerKit provides at-least-once delivery. The same event can be delivered again after
a retry, reconnect, or process restart. Design handlers around stable identity:

- use `Event.ID()` to identify the event instance in logs and traces;
- use `Event.IdempotencyKey()` to deduplicate the business effect;
- use `Event.Attempt()` to understand the current delivery attempt, not as a
  deduplication key; and
- treat `Event.Type()` as the schema/handler contract version.

If the application needs to retain a dead-lettered message, use the
subscription's `OnDeadLetter` callback. Its `brokerkit.DeadLettered` value contains a
copy of the envelope and body plus the failure reason and last error. A message
that is dropped, or unmatched under the default `Ignore` policy, is not dead-lettered;
`OnDiscarded` receives its copy instead.

## Go further

- [Publisher and subscriber](/basics/pubsub) - map handlers to event types and decide each ack.
- [Failure handling](/advanced-topics/failure-handling) - choose retry, terminal, drop, or dead-letter outcomes.
- [Publish flow](/development/publish-flow) - follow envelope construction and broker acknowledgement.
