package brokerkit

import (
	"cmp"
	"fmt"
	"time"

	"github.com/bktrung/brokerkit/codec"
)

// Event is a read-only view of one message delivered to a Handler. Getters on a
// nil Event return zero values; Decode returns an error when the event or its
// codec is unavailable.
type Event struct {
	envelope Envelope
	raw      []byte
	codec    codec.Codec
	headers  map[string]string
}

var zeroEvent Event

// view makes every getter safe on a nil Event, which reads as a zero one.
func (e *Event) view() *Event {
	if e == nil {
		return &zeroEvent
	}
	return e
}

// ID returns the stable event identifier from the envelope.
func (e *Event) ID() string {
	return e.view().envelope.ID
}

// Type returns the event type used for handler routing.
func (e *Event) Type() string {
	return e.view().envelope.Type
}

// Subject returns the optional business subject.
func (e *Event) Subject() string {
	return e.view().envelope.Subject
}

// Source returns the producer source URI.
func (e *Event) Source() string {
	return e.view().envelope.Source
}

// Time returns the event creation time.
func (e *Event) Time() time.Time {
	return e.view().envelope.Time
}

// Priority returns the event's scheduling lane.
func (e *Event) Priority() Priority {
	return e.view().envelope.Priority
}

// Attempt returns the one-based handler attempt.
func (e *Event) Attempt() int {
	return e.view().envelope.Attempt
}

// MaxAttempts returns the effective attempt cap carried by the event.
func (e *Event) MaxAttempts() int {
	return e.view().envelope.MaxAttempts
}

// CorrelationID returns the workflow correlation identifier.
func (e *Event) CorrelationID() string {
	return e.view().envelope.CorrelationID
}

// CausationID returns the identifier of the event that caused this event.
func (e *Event) CausationID() string {
	return e.view().envelope.CausationID
}

// Header returns one canonical or extension header.
func (e *Event) Header(key string) (string, bool) {
	value, ok := e.view().headers[key]
	return value, ok
}

// Raw returns a copy of the undecoded payload.
func (e *Event) Raw() []byte {
	return append([]byte(nil), e.view().raw...)
}

// Decode unmarshals the payload using the codec selected for this event.
func (e *Event) Decode(value any) error {
	if e == nil || e.codec == nil {
		return fmt.Errorf("brokerkit: event codec is unavailable")
	}
	return e.codec.Decode(e.raw, value)
}

// IdempotencyKey returns the producer key, falling back to the event ID.
func (e *Event) IdempotencyKey() string {
	return cmp.Or(e.view().envelope.IdempotencyKey, e.view().envelope.ID)
}
