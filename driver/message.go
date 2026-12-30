package driver

import (
	"context"
	"time"
)

// OutboundMessage is a message the driver sends to a broker.
type OutboundMessage struct {
	// Destination is the broker destination already selected by the core.
	// Drivers must use it as provided and must not build or parse its name.
	Destination string
	// EntryPoint is true when Destination is a publish entry point that the
	// broker fans out to subscriber destinations. False means Destination is
	// one concrete destination. The core sets this from the selected
	// capability; drivers must not infer it from the name or their own cache.
	EntryPoint bool
	// Key is the message routing or partition key.
	Key []byte
	// Headers are metadata sent with the message.
	Headers []Header
	// Body contains the message payload bytes. A driver whose broker tells a
	// missing payload from an empty one sends nil as missing and a non-nil empty
	// slice as empty.
	Body []byte
}

// InboundMessage is a message received from a broker.
type InboundMessage struct {
	// Destination is the broker destination from which the message was received.
	Destination string
	// Key is the message routing or partition key.
	Key []byte
	// Headers are metadata received with the message.
	Headers []Header
	// Body contains the message payload bytes.
	Body []byte
	// DeliveryCount is the number of previous broker redeliveries, or -1 when
	// the broker does not provide this information.
	DeliveryCount int
	// ReceivedAt is the time the driver received the message.
	ReceivedAt time.Time
	// EnqueuedAt is the time the broker or producer enqueued the event. Its zero
	// value means the enqueue time is unknown.
	EnqueuedAt time.Time
	// EnqueuedAtSource identifies the source of EnqueuedAt. Its zero value means
	// the source is unknown. source=producer is the event's creation time; on a retry or DLQ copy it includes all earlier attempts.
	EnqueuedAtSource EnqueueSource
	// Ref is the broker-specific identity of this delivery.
	Ref BrokerRef
	// Settle provides operations to finish this delivery.
	Settle Settler
}

// Header is one key/value metadata item sent with a broker message.
type Header struct {
	// Key is the metadata item name.
	Key string
	// Value is the metadata item value.
	Value []byte
}

// BrokerRef stores the broker-specific identity of a delivery. The zero value
// means no broker reference was provided. A valid delivery must populate at
// least one field even when its numeric identity is zero.
type BrokerRef struct {
	// Partition is the broker partition, when the broker uses partitions.
	Partition int32
	// Offset is the broker offset, when the broker uses offsets.
	Offset int64
	// Tag is the broker delivery tag, when the broker uses delivery tags.
	Tag uint64
	// Raw is the broker's string identity, when it has no numeric identity.
	Raw string
}

// Settler provides operations to finish one broker delivery. A delivery must
// not be settled more than once, and implementations must support concurrent
// use.
//
// After a failed call the caller may only repeat the same call. After a failed Ack
// in particular the message is handled, and the driver may still store that by
// itself, so it may refuse a Nack with [ErrAlreadySettled]. An error that wraps
// [ErrDeliveryLost] or [ErrAlreadySettled] is final: no further call helps.
type Settler interface {
	// Ack marks the message as successfully handled. A nil error means this
	// consumer will not deliver the message again while it keeps the partition or
	// queue the message came from.
	//
	// It does not always mean the broker has stored the acknowledgement. A broker
	// that stores one position per partition cannot record a message while an
	// earlier one is unfinished, and Ack then returns without waiting for it. A
	// crash or a rebalance before that point delivers the message again, possibly
	// to this same consumer. Consumer.Stop returns an error if a position it could
	// store was not stored.
	Ack(ctx context.Context) error

	// Nack asks the broker to redeliver the message or to discard/dead-letter it
	// according to broker policy. Under [OrderingKey] and [OrderingPartition], a
	// requeued message comes back before any later message it is ordered with that
	// has not been handed out yet.
	Nack(ctx context.Context, opt NackOptions) error
}

// Starter is an optional Settler interface for a driver that can lose a
// delivery after handing it over, for example when a partition moves to another
// consumer.
type Starter interface {
	// Start claims the delivery. The core calls it once, before it does any work
	// for the message. It fails only with an error that wraps [ErrDeliveryLost],
	// when the message already belongs to the broker or to another consumer: the
	// caller must not handle it, and does not settle it. A lost delivery must
	// therefore not keep its prefetch slot once Start has failed, and must not
	// make Consumer.Stop refuse.
	//
	// Start decides atomically between the caller and the loss. When a driver hands
	// a partition over in an orderly way, it gives a started delivery time to
	// finish first, and does not wait for one that was never started. A lost
	// connection or a Release leaves no such time.
	Start() error
}

// NackOptions controls what the broker should do after Nack.
type NackOptions struct {
	// Requeue asks the broker to deliver the message again. False means let the
	// broker discard or dead-letter it according to policy.
	Requeue bool
}
