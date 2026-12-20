package brokerkit

import (
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/bktrung/brokerkit/internal/wire"
)

// Envelope carries the CloudEvents and BrokerKit metadata serialized as message
// headers. Use EncodeHeaders and DecodeHeaders to cross the wire boundary. Its
// zero Priority is PriorityMedium.
type Envelope struct {
	// CloudEvents attributes.
	SpecVersion     string
	ID              string
	Source          string
	Type            string
	Time            time.Time
	DataContentType string
	Subject         string
	DataSchema      string

	// BrokerKit attributes.
	IdempotencyKey string
	Priority       Priority // encoded as a string on the wire
	Attempt        int
	MaxAttempts    int // positive producer cap; the subscription policy is the ceiling when consumed
	DueTime        *time.Time
	OriginalDest   string
	CorrelationID  string
	CausationID    string
	Producer       string // "service/env/instanceID" of the client that published
	PartitionKey   string // the WithKey value; empty when the broker key fell back to the subject or the event ID
	Expiry         *time.Time

	// Dead-letter metadata.
	DeathError  string
	DeathReason DeathReason // empty when live or no SDK-recorded reason
	DeathTime   *time.Time
	// DeathDetails holds handler-supplied diagnostic keys, written as one
	// brokerkitdetail<key> header each and read back from them. A map rather than a
	// nested object because the whole point is that each key is addressable on
	// the wire. Populated only on a dead-letter copy whose reason is terminal or
	// max_attempts, and cleared on a retry copy: details that rode the retry
	// ladder would accumulate the same way forwarded death records do.
	DeathDetails map[string]string `json:"-"`

	// Trace context is preserved separately from free-form extensions.
	TraceParent string
	TraceState  string

	// Forwarded holds unknown reserved attributes received from the wire.
	Forwarded map[string]string

	// Extensions holds user-defined attributes. Reserved names are rejected
	// when the envelope is encoded.
	Extensions map[string]string
}

// timeLayout preserves sub-second precision while accepting RFC3339 values.
const timeLayout = time.RFC3339Nano

// CoreMaxHeaderBytes is the largest encoded header set the SDK permits. A
// configured or broker-specific limit may lower the effective cap.
const CoreMaxHeaderBytes = 8 * 1024

// EncodeHeaders serializes e as canonical wire headers. A positive
// maxHeaderBytes below CoreMaxHeaderBytes lowers the cap; non-positive or larger
// values use CoreMaxHeaderBytes.
//
// When headers exceed the cap, EncodeHeaders drops Extensions, shrinks
// DeathError to a 512-byte floor, drops DeathDetails, drops unknown Forwarded
// fields, then removes tracestate, dataschema, subject, and traceparent in that
// order. It then truncates DeathError without a floor. datacontenttype is never
// removed because the consumer selects its decoder from it.
// Required CloudEvents and BrokerKit protocol headers are never removed. If the
// remaining headers still exceed the cap, EncodeHeaders returns
// ErrEnvelopeTooLarge. Invalid priorities and reserved extension keys return
// errors.
func (e Envelope) EncodeHeaders(maxHeaderBytes int) (map[string]string, error) {
	if !e.Priority.Valid() {
		return nil, ErrInvalidPriority
	}
	for k := range e.Extensions {
		if isReservedExtensionKey(k) || isBrokerReserved(k) {
			return nil, ErrReservedExtension
		}
	}

	limit := CoreMaxHeaderBytes
	if maxHeaderBytes > 0 && maxHeaderBytes < limit {
		limit = maxHeaderBytes
	}

	h := make(map[string]string, len(e.Forwarded)+len(e.Extensions)+len(e.DeathDetails)+16)
	hasForwarded := len(e.Forwarded) > 0
	if hasForwarded {
		maps.Copy(h, e.Forwarded)
	}
	size := 0
	setHeader(h, &size, wire.SpecVersion, e.SpecVersion)
	setHeader(h, &size, wire.ID, e.ID)
	setHeader(h, &size, wire.Source, e.Source)
	setHeader(h, &size, wire.Type, e.Type)
	setHeader(h, &size, wire.Time, e.Time.Format(timeLayout))
	setHeader(h, &size, wire.IdempotencyKey, e.IdempotencyKey)
	setHeader(h, &size, wire.Priority, e.Priority.String())
	setHeader(h, &size, wire.Attempt, strconv.Itoa(e.Attempt))
	setOpt(h, &size, wire.DataContentType, e.DataContentType)
	setOpt(h, &size, wire.Subject, e.Subject)
	setOpt(h, &size, wire.DataSchema, e.DataSchema)
	if e.MaxAttempts != 0 {
		setHeader(h, &size, wire.MaxAttempts, strconv.Itoa(e.MaxAttempts))
	}
	setOptTime(h, &size, wire.DueTime, e.DueTime)
	setOpt(h, &size, wire.OriginalDest, e.OriginalDest)
	if e.CorrelationID != "" {
		setHeader(h, &size, wire.CorrelationID, e.CorrelationID)
	} else {
		setHeader(h, &size, wire.CorrelationID, e.ID) // Root events use their ID as the correlation ID.
	}
	setOpt(h, &size, wire.CausationID, e.CausationID)
	setOpt(h, &size, wire.Producer, e.Producer)
	setOpt(h, &size, wire.PartitionKey, e.PartitionKey)
	setOptTime(h, &size, wire.Expiry, e.Expiry)
	setOpt(h, &size, wire.DeathError, e.DeathError)
	if e.DeathReason != ReasonUnspecified {
		setHeader(h, &size, wire.DeathReason, e.DeathReason.String())
	}
	setOptTime(h, &size, wire.DeathTime, e.DeathTime)
	for key, value := range e.DeathDetails {
		if !validDeathDetailKey(key) {
			// This final wire guard has no logger; discarded keys are reported when the dead-letter copy is built.
			continue
		}
		setHeader(h, &size, wire.DetailPrefix+key, value)
	}
	setOpt(h, &size, wire.TraceParent, e.TraceParent)
	setOpt(h, &size, wire.TraceState, e.TraceState)

	for k, v := range e.Extensions {
		setHeader(h, &size, k, v)
	}

	if hasForwarded {
		size = headerBytes(h)
	}
	if size <= limit {
		return h, nil
	}
	for k := range e.Extensions {
		deleteHeader(h, &size, k)
	}
	if size <= limit {
		return h, nil
	}
	shrinkDeathErrorTo(h, &size, limit, deathErrorFloor)
	if size <= limit {
		return h, nil
	}
	for k := range h {
		if strings.HasPrefix(k, wire.DetailPrefix) {
			deleteHeader(h, &size, k)
		}
	}
	if size <= limit {
		return h, nil
	}
	for k := range e.Forwarded {
		if !knownHeaders[k] {
			deleteHeader(h, &size, k)
		}
	}
	if size <= limit {
		return h, nil
	}
	optionalHeaders := [...]string{wire.TraceState, wire.DataSchema, wire.Subject, wire.TraceParent}
	for _, k := range optionalHeaders {
		deleteHeader(h, &size, k)
		if size <= limit {
			return h, nil
		}
	}
	shrinkDeathErrorTo(h, &size, limit, 0)
	if size > limit {
		return nil, fmt.Errorf("brokerkit: envelope headers exceed cap for id=%q source=%q type=%q: %w", e.ID, e.Source, e.Type, ErrEnvelopeTooLarge)
	}
	return h, nil
}

func setHeader(h map[string]string, size *int, key, v string) {
	h[key] = v
	*size += len(key) + len(v)
}

func deleteHeader(h map[string]string, size *int, key string) {
	if prev, ok := h[key]; ok {
		*size -= len(key) + len(prev)
		delete(h, key)
	}
}

func setOpt(h map[string]string, size *int, key, v string) {
	if v != "" {
		setHeader(h, size, key, v)
	}
}

func setOptTime(h map[string]string, size *int, key string, v *time.Time) {
	if v != nil {
		setHeader(h, size, key, v.Format(timeLayout))
	}
}

func headerBytes(h map[string]string) int {
	n := 0
	for k, v := range h {
		n += len(k) + len(v)
	}
	return n
}

const deathErrorFloor = 512

// shrinkDeathErrorTo trims brokerkitdeatherror until *size fits limit or its
// value cannot be trimmed below floor; a floor of zero means no lower bound.
func shrinkDeathErrorTo(h map[string]string, size *int, limit, floor int) {
	if *size <= limit {
		return
	}
	v, ok := h[wire.DeathError]
	if !ok || v == "" {
		return // There is no remaining field to shrink.
	}
	previousLen := len(v)
	over := *size - limit
	cut := max(previousLen-over, floor)
	if cut >= previousLen {
		return // The floor prevents further shrinking.
	}
	for cut > 0 && cut < previousLen && !utf8.RuneStart(v[cut]) {
		cut--
	}
	if cut < floor {
		cut = floor
		for cut < previousLen && !utf8.RuneStart(v[cut]) {
			cut++
		}
	}
	if cut >= previousLen {
		return // The floor falls inside the final rune.
	}
	h[wire.DeathError] = v[:cut]
	*size -= previousLen - cut
}

func validDeathDetailKey(key string) bool {
	if key == "" {
		return false
	}
	for i := range len(key) {
		c := key[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

// DecodeHeaders parses canonical wire headers into an Envelope. It requires
// specversion "1.0", id, source, and type, and returns errors for malformed
// values or an invalid priority. Unknown broker-internal headers are dropped;
// brokerkitdetail headers populate DeathDetails, other reserved-prefix headers are
// kept in Forwarded, and other unknown headers are stored in Extensions.
// DeathReason is preserved as received.
func DecodeHeaders(h map[string]string) (Envelope, error) {
	var e Envelope
	e.SpecVersion = h[wire.SpecVersion]
	e.ID = h[wire.ID]
	e.Source = h[wire.Source]
	e.Type = h[wire.Type]
	if e.SpecVersion == "" {
		return Envelope{}, fmt.Errorf("brokerkit: header specversion must not be empty")
	}
	if e.SpecVersion != "1.0" {
		return Envelope{}, fmt.Errorf("brokerkit: header specversion must be \"1.0\", got %q", e.SpecVersion)
	}
	if e.ID == "" {
		return Envelope{}, fmt.Errorf("brokerkit: header id must not be empty")
	}
	if e.Source == "" {
		return Envelope{}, fmt.Errorf("brokerkit: header source must not be empty")
	}
	if e.Type == "" {
		return Envelope{}, fmt.Errorf("brokerkit: header type must not be empty")
	}
	if v, ok := h[wire.Time]; ok {
		t, err := time.Parse(timeLayout, v)
		if err != nil {
			return Envelope{}, fmt.Errorf("brokerkit: header time: %w", err)
		}
		e.Time = t
	}
	e.DataContentType = h[wire.DataContentType]
	e.Subject = h[wire.Subject]
	e.DataSchema = h[wire.DataSchema]
	e.IdempotencyKey = h[wire.IdempotencyKey]

	if v, ok := h[wire.Priority]; ok {
		p, err := ParsePriority(v)
		if err != nil {
			return Envelope{}, err
		}
		e.Priority = p
	}
	if v, ok := h[wire.Attempt]; ok {
		n, err := strconv.Atoi(v)
		if err != nil {
			return Envelope{}, fmt.Errorf("brokerkit: header brokerkitattempt: %w", err)
		}
		e.Attempt = n
	}
	if v, ok := h[wire.MaxAttempts]; ok {
		n, err := strconv.Atoi(v)
		if err != nil {
			return Envelope{}, fmt.Errorf("brokerkit: header brokerkitmaxattempts: %w", err)
		}
		if n < 0 {
			return Envelope{}, fmt.Errorf("brokerkit: header brokerkitmaxattempts: value must not be negative")
		}
		e.MaxAttempts = n
	}
	var err error
	if e.DueTime, err = parseOptTime(h, wire.DueTime); err != nil {
		return Envelope{}, err
	}
	e.OriginalDest = h[wire.OriginalDest]
	e.CorrelationID = h[wire.CorrelationID]
	e.CausationID = h[wire.CausationID]
	e.Producer = h[wire.Producer]
	e.PartitionKey = h[wire.PartitionKey]
	if e.Expiry, err = parseOptTime(h, wire.Expiry); err != nil {
		return Envelope{}, err
	}
	e.DeathError = h[wire.DeathError]
	e.DeathReason = DeathReason(h[wire.DeathReason])
	if e.DeathTime, err = parseOptTime(h, wire.DeathTime); err != nil {
		return Envelope{}, err
	}
	e.TraceParent = h[wire.TraceParent]
	e.TraceState = h[wire.TraceState]

	for k, v := range h {
		if knownHeaders[k] {
			continue
		}
		if strings.HasPrefix(k, wire.DetailPrefix) {
			if e.DeathDetails == nil {
				e.DeathDetails = map[string]string{}
			}
			e.DeathDetails[strings.TrimPrefix(k, wire.DetailPrefix)] = v
			continue
		}
		if isBrokerReserved(k) {
			continue // Broker-internal headers are not propagated.
		}
		if isReservedExtensionKey(k) {
			if e.Forwarded == nil {
				e.Forwarded = map[string]string{}
			}
			e.Forwarded[k] = v
			continue
		}
		if e.Extensions == nil {
			e.Extensions = map[string]string{}
		}
		e.Extensions[k] = v
	}
	return e, nil
}

// isBrokerReserved reports whether k is a broker death-history header.
func isBrokerReserved(k string) bool {
	return k == "x-death" || strings.HasPrefix(k, "x-first-death-")
}

// isReservedExtensionKey reports whether k is a known header or uses a
// reserved extension prefix.
func isReservedExtensionKey(k string) bool {
	return knownHeaders[k] || strings.HasPrefix(k, wire.Prefix) || strings.HasPrefix(k, "ce_") || strings.HasPrefix(k, "ce-")
}

func parseOptTime(h map[string]string, key string) (*time.Time, error) {
	v, ok := h[key]
	if !ok {
		return nil, nil
	}
	t, err := time.Parse(timeLayout, v)
	if err != nil {
		return nil, fmt.Errorf("brokerkit: header %s: %w", key, err)
	}
	return &t, nil
}

var knownHeaders = map[string]bool{
	wire.SpecVersion: true, wire.ID: true, wire.Source: true, wire.Type: true, wire.Time: true,
	wire.DataContentType: true, wire.Subject: true, wire.DataSchema: true,
	wire.IdempotencyKey: true, wire.Priority: true, wire.Attempt: true,
	wire.MaxAttempts: true, wire.DueTime: true,
	wire.OriginalDest: true, wire.CorrelationID: true, wire.CausationID: true,
	wire.Producer: true, wire.PartitionKey: true, wire.Expiry: true,
	wire.DeathError: true, wire.DeathReason: true, wire.DeathTime: true,
	wire.TraceParent: true, wire.TraceState: true,
}
