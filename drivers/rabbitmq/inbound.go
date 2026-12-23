package rabbitmq

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/wire"
)

// partitionKeyHeader carries OutboundMessage.Key outside cloudEvents: because fanout ignores routing keys.
const partitionKeyHeader = "x-brokerkit-partition-key"

func (c *consumer) inboundMessage(destination string, delivery amqp.Delivery, settler *settler, nativeCount, trustBrokerTimestamp bool) driver.InboundMessage {
	return inboundMessageAt(destination, delivery, settler, nativeCount, trustBrokerTimestamp, c.clock.Now())
}

func inboundMessageAt(destination string, delivery amqp.Delivery, settler *settler, nativeCount, trustBrokerTimestamp bool, receivedAt time.Time) driver.InboundMessage {
	headers := amqpHeaders(delivery)
	enqueuedAt, enqueuedAtSource := inboundEnqueueTime(delivery, trustBrokerTimestamp)
	return driver.InboundMessage{
		Destination:      destination,
		Key:              headerValue(delivery.Headers[partitionKeyHeader]),
		Headers:          headers,
		Body:             delivery.Body,
		DeliveryCount:    deliveryCount(delivery, nativeCount),
		ReceivedAt:       receivedAt,
		EnqueuedAt:       enqueuedAt,
		EnqueuedAtSource: enqueuedAtSource,
		Ref:              driver.BrokerRef{Tag: delivery.DeliveryTag},
		Settle:           settler,
	}
}

// inboundEnqueueTime trusts timestamp_in_ms only when the operator says the broker sets it, since a
// producer can send that header too. The CloudEvents header comes before the AMQP Timestamp
// property because the property carries whole seconds only.
func inboundEnqueueTime(delivery amqp.Delivery, trustBrokerTimestamp bool) (time.Time, driver.EnqueueSource) {
	if trustBrokerTimestamp {
		if timestamp, ok := timestampInMilliseconds(delivery.Headers["timestamp_in_ms"]); ok {
			return time.UnixMilli(timestamp), driver.EnqueueSourceBroker
		}
	}
	if value, ok := delivery.Headers["cloudEvents:time"]; ok {
		raw, isString := value.(string)
		if !isString {
			raw = string(headerValue(value))
		}
		if timestamp, err := time.Parse(time.RFC3339Nano, raw); err == nil {
			return timestamp, driver.EnqueueSourceProducer
		}
	}
	if !delivery.Timestamp.IsZero() {
		return time.Unix(delivery.Timestamp.Unix(), 0), driver.EnqueueSourceProducer
	}
	return time.Time{}, driver.EnqueueSourceUnknown
}

func timestampInMilliseconds(value any) (int64, bool) {
	switch value := value.(type) {
	case string, []byte:
		timestamp, err := strconv.ParseInt(strings.TrimSpace(string(headerValue(value))), 10, 64)
		return timestamp, err == nil
	default:
		return integerValue(value)
	}
}

// integerValue covers every integer type amqp091-go decodes from a field table.
func integerValue(value any) (int64, bool) {
	switch value := value.(type) {
	case int8:
		return int64(value), true
	case uint8:
		return int64(value), true
	case int16:
		return int64(value), true
	case uint16:
		return int64(value), true
	case int32:
		return int64(value), true
	case uint32:
		return int64(value), true
	case int64:
		return value, true
	default:
		return 0, false
	}
}

// deliveryCount checks x-acquired-count (RabbitMQ 4.x) and x-delivery-count (pre-4.0).
func deliveryCount(delivery amqp.Delivery, nativeCount bool) int {
	if !nativeCount {
		return -1
	}
	for _, name := range []string{"x-acquired-count", "x-delivery-count"} {
		if count, ok := integerValue(delivery.Headers[name]); ok {
			return int(min(count, math.MaxInt))
		}
	}
	if delivery.Redelivered {
		// The broker redelivered but gave no count. -1 is the port's value for an unknown count; 1 would
		// be a guess the caller could not tell from a real one.
		return -1
	}
	// Quorum queues omit the header on a first delivery, so this is a real count of zero.
	return 0
}

func headerValue(value any) []byte {
	switch value := value.(type) {
	case nil:
		return nil
	case []byte:
		return append([]byte(nil), value...)
	case string:
		return []byte(value)
	default:
		return fmt.Append(nil, value)
	}
}

func amqpHeaders(delivery amqp.Delivery) []driver.Header {
	headers := make([]driver.Header, 0, len(delivery.Headers)+5)
	for key, value := range delivery.Headers {
		// Other headers belong to the broker or this driver (x-delivery-count, x-death, the
		// partition key). Match the prefix before trimming it, so an attribute that is itself
		// named x-something survives.
		name, prefixed := strings.CutPrefix(key, "cloudEvents:")
		if !prefixed {
			continue
		}
		headers = append(headers, driver.Header{Key: name, Value: headerValue(value)})
	}
	explicit := len(headers)
	hasHeader := func(key string) bool {
		for i := range explicit {
			if headers[i].Key == key {
				return true
			}
		}
		return false
	}
	// AMQP properties only fill in for a missing attribute header. They are a lossy copy: the
	// timestamp property would silently truncate a sub-second time.
	setProperty := func(key, value string) {
		if value == "" || hasHeader(key) {
			return
		}
		headers = append(headers, driver.Header{Key: key, Value: []byte(value)})
	}
	setProperty(wire.ID, delivery.MessageId)
	setProperty(wire.Type, delivery.Type)
	setProperty(wire.DataContentType, delivery.ContentType)
	setProperty(wire.CorrelationID, delivery.CorrelationId)
	if !delivery.Timestamp.IsZero() && !hasHeader(wire.Time) {
		headers = append(headers, driver.Header{Key: wire.Time, Value: []byte(delivery.Timestamp.Format(time.RFC3339Nano))})
	}
	slices.SortFunc(headers, func(a, b driver.Header) int {
		return strings.Compare(a.Key, b.Key)
	})
	return headers
}
