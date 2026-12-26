# Publish flow

BrokerKit validates and encodes each application message, builds its envelope, and hands a
broker-neutral message to the driver's producer. This page states the rules that path must
keep and names the file that owns each step. The code and its tests decide exact behavior.

## End-to-end path

```mermaid
flowchart TB
    CALL[Publisher.Publish] --> BATCH[Publisher.PublishBatch]
    BATCH --> ADMIT[Client admission]
    ADMIT --> BUILD[buildOutbound per message]
    BUILD --> VALIDATE[Validate event and options]
    VALIDATE --> CODEC[Configured codec.Encode]
    CODEC --> ENVELOPE[Build Envelope]
    ENVELOPE --> HEADERS[Envelope.EncodeHeaders]
    HEADERS --> ROUTE[Resolve topic and entry point]
    ROUTE --> PRODUCER[Shared driver.Producer]
    PRODUCER --> DURABLE[Durable broker result]
    DURABLE --> RESULT[BatchResult or event ID]
```

| Step | Owner |
| --- | --- |
| Entry points, options, routing, and publisher topology | [`publisher.go`](https://github.com/bktrung/brokerkit/blob/main/publisher.go) |
| Payload encoding | [`codec/codec.go`](https://github.com/bktrung/brokerkit/blob/main/codec/codec.go) |
| Envelope and header limits | [`envelope.go`](https://github.com/bktrung/brokerkit/blob/main/envelope.go) |
| Client admission, shared producer, and close | [`client.go`](https://github.com/bktrung/brokerkit/blob/main/client.go), [`admission.go`](https://github.com/bktrung/brokerkit/blob/main/admission.go) |
| Connection replacement | [`reconnect.go`](https://github.com/bktrung/brokerkit/blob/main/reconnect.go) |
| Durable publication contract | [`driver/driver.go`](https://github.com/bktrung/brokerkit/blob/main/driver/driver.go), [`driver/errors.go`](https://github.com/bktrung/brokerkit/blob/main/driver/errors.go) |

## Building a message

- The logical topic comes from `WithTopic`, or from the event type without its trailing
  `.v<N>`. `WithPublishTopics` is checked against that topic before any driver call.
- The core derives the physical name, `brokerkit.<environment>.<topic>.<priority>`. A driver
  never rebuilds it.
- `codec.maxBodyBytes` applies only to application publishes. Retry and dead-letter copies
  carry a body that was already accepted, and refusing them would lose the message.
- Under header pressure optional headers are dropped first; an envelope that still does not
  fit is an error.

Publisher topology is declared or verified in `Client.New`, not on the first publish, so a
topology error fails construction.

## Admission and close

A publish is admitted as a whole before its first message is encoded, because codec work is
caller code of unknown length. From that moment `Client.Close` waits for it. The producer is
checked again before use, so a publish admitted on a replaced connection fails instead of
crossing over.

Retry and dead-letter copies use the same producer but not the application entry gate. They
are still accepted while the client drains, which lets a delivery in progress finish.

## Results

`Producer.Publish` returns nil only after every message has a durable acknowledgement.

| Driver result | `PublishBatch` returns |
| --- | --- |
| nil | An ID for every message. |
| `*driver.PublishError` | An ID or an error per message, and a nil method error. |
| Any other error | That error for every message and as the method error. |

BrokerKit never replays a failed application publish: the broker may have accepted the
message before the error became visible. After a transient failure the
client pings the broker in the background and reconnects only if the ping fails too. The
caller decides whether to publish again.

## Go further

- [Pub/sub](/basics/pubsub) - the application view of publishing;
- [Consume flow](/development/consume-flow) - how retry and dead-letter copies are created;
- [Driver contract](/development/driver-contract) - what a producer must guarantee.
