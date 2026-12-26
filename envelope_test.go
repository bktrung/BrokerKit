package brokerkit_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
)

func fullEnvelope() brokerkit.Envelope {
	due := time.Date(2026, 8, 5, 12, 0, 0, 0, time.UTC)
	death := time.Date(2026, 8, 5, 13, 0, 0, 0, time.UTC)
	expiry := time.Date(2026, 8, 6, 0, 0, 0, 0, time.UTC)
	return brokerkit.Envelope{
		SpecVersion:    "1.0",
		ID:             "evt-1",
		Source:         "/prod/ingest-api",
		Type:           "com.za.order.created.v1",
		Time:           time.Date(2026, 8, 5, 11, 0, 0, 0, time.UTC),
		IdempotencyKey: "evt-1",
		Priority:       brokerkit.PriorityHigh,
		Attempt:        1,
		MaxAttempts:    5,
		DueTime:        &due,
		OriginalDest:   "com.za.order.created",
		CorrelationID:  "corr-1",
		CausationID:    "cause-1",
		Producer:       "ingest-api/1.0/pod-7",
		PartitionKey:   "ORD-88213",
		Expiry:         &expiry,
		DeathError:     "boom",
		DeathReason:    brokerkit.ReasonMaxAttempts,
		DeathTime:      &death,
		TraceParent:    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		TraceState:     "congo=t61rcWkgMzE",
	}
}

func headerBytesOf(headers map[string]string) int {
	n := 0
	for k, v := range headers {
		n += len(k) + len(v)
	}
	return n
}

func withHeader(headers map[string]string, key, value string) map[string]string {
	headers = maps.Clone(headers)
	headers[key] = value
	return headers
}

// TestEncodeHeadersShedsInDocumentedOrder lowers the cap one step at a time to exactly the size of
// the headers that step must leave. Every step compares the whole set, so it also shows that the
// protocol headers and datacontenttype are never shed.
func TestEncodeHeadersShedsInDocumentedOrder(t *testing.T) {
	t.Parallel()
	e := fullEnvelope()
	e.DataContentType = "application/test-alt"
	e.Subject = "ORD-88213"
	e.DataSchema = "https://schemas.example/order.v1.json"
	e.Extensions = map[string]string{"x-ext-a": "a", "x-ext-b": "b"}
	e.Forwarded = map[string]string{"brokerkitfuture": "future"}
	e.DeathError = strings.Repeat("e", 2048)
	e.DeathDetails = map[string]string{"tenant": "acme", "step": "charge"}
	want, err := e.EncodeHeaders(0)
	require.NoError(t, err)

	drop := func(keys ...string) func() {
		return func() {
			for _, key := range keys {
				require.Contains(t, want, key)
				delete(want, key)
			}
		}
	}
	trimError := func(size int) func() {
		return func() { want["brokerkitdeatherror"] = want["brokerkitdeatherror"][:size] }
	}
	for _, step := range []struct {
		name string
		shed func()
	}{
		{"nothing at the exact size", func() {}},
		{"extensions", drop("x-ext-a", "x-ext-b")},
		{"death error partly", trimError(1000)},
		{"death error to its floor", trimError(512)},
		{"death details", drop("brokerkitdetailtenant", "brokerkitdetailstep")},
		{"forwarded", drop("brokerkitfuture")},
		{"tracestate", drop("tracestate")},
		{"dataschema", drop("dataschema")},
		{"subject", drop("subject")},
		{"traceparent", drop("traceparent")},
		{"death error below its floor", trimError(10)},
		{"death error entirely", trimError(0)},
	} {
		step.shed()
		got, err := e.EncodeHeaders(headerBytesOf(want))
		require.NoError(t, err, step.name)
		require.Equal(t, want, got, step.name)
	}

	got, err := e.EncodeHeaders(headerBytesOf(want) - 1)
	require.ErrorIs(t, err, brokerkit.ErrEnvelopeTooLarge)
	require.Nil(t, got)

	// An error already under the floor stays whole while the headers after it are shed.
	e.DeathError = "boom"
	want["brokerkitdeatherror"] = "boom"
	got, err = e.EncodeHeaders(headerBytesOf(want))
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestEncodeHeadersCutsDeathErrorBetweenRunes(t *testing.T) {
	t.Parallel()
	e := fullEnvelope()
	e.DeathError = ""
	e.DeathDetails = map[string]string{"tenant": "acme"}
	base, err := e.EncodeHeaders(0)
	require.NoError(t, err)
	const boom = "\U0001F4A5" // four bytes
	for _, tc := range []struct {
		name, deathError string
		room, want       int // bytes for the error value
	}{
		{"floor on a boundary", strings.Repeat(boom, 400), 512, 512},
		{"floor inside a rune rounds up", "é" + strings.Repeat(boom, 400), 513, 514},
		{"above the floor rounds down", strings.Repeat(boom, 400), 603, 600},
		{"floor inside the last rune", strings.Repeat("e", 510) + boom, 514, 514},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := e
			e.DeathError = tc.deathError
			limit := headerBytesOf(base) + len("brokerkitdeatherror") + tc.room
			headers, err := e.EncodeHeaders(limit)
			require.NoError(t, err)
			require.LessOrEqual(t, headerBytesOf(headers), limit)
			require.True(t, utf8.ValidString(headers["brokerkitdeatherror"]))
			require.Equal(t, tc.deathError[:tc.want], headers["brokerkitdeatherror"])
			if tc.want > tc.room {
				require.NotContains(t, headers, "brokerkitdetailtenant", "the details make room for the rest of the rune")
			} else {
				require.Equal(t, "acme", headers["brokerkitdetailtenant"])
			}
		})
	}
	t.Run("below the floor", func(t *testing.T) {
		e := e
		e.DeathError, e.DeathDetails = strings.Repeat(boom, 200), nil
		e.TraceParent, e.TraceState = "", ""
		base, err := e.EncodeHeaders(0)
		require.NoError(t, err)
		limit := headerBytesOf(base) - len(e.DeathError) + 11
		headers, err := e.EncodeHeaders(limit)
		require.NoError(t, err)
		require.Equal(t, boom+boom, headers["brokerkitdeatherror"])
	})
}

// TestEnvelopeMatchesAttributeFixture compares both ways: every documented attribute is written
// with its documented type, and every brokerkit header written is documented.
func TestEnvelopeMatchesAttributeFixture(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("testdata/envelope-attributes.json")
	require.NoError(t, err)
	var fixture struct {
		Attributes []struct {
			Attribute, Type string
			Enum            []string
		}
	}
	require.NoError(t, json.Unmarshal(data, &fixture))
	headers, err := fullEnvelope().EncodeHeaders(0)
	require.NoError(t, err)

	enums := map[string][]string{
		"brokerkitpriority": {brokerkit.PriorityHigh.String(), brokerkit.PriorityMedium.String(), brokerkit.PriorityLow.String()},
		"brokerkitdeathreason": {
			brokerkit.ReasonMaxAttempts.String(), brokerkit.ReasonTerminal.String(), brokerkit.ReasonPanic.String(),
			brokerkit.ReasonDecode.String(), brokerkit.ReasonExpired.String(), brokerkit.ReasonPoison.String(),
			brokerkit.ReasonUnmatched.String(),
		},
	}
	documented := map[string]bool{}
	for _, attr := range fixture.Attributes {
		documented[attr.Attribute] = true
		value, ok := headers[attr.Attribute]
		require.True(t, ok, "%s is documented but never written", attr.Attribute)
		switch attr.Type {
		case "int":
			require.Regexp(t, `^-?\d+$`, value, attr.Attribute)
		case "RFC3339":
			_, err := time.Parse(time.RFC3339Nano, value)
			require.NoError(t, err, attr.Attribute)
		case "enum (string)":
			require.Contains(t, attr.Enum, value, attr.Attribute)
			require.ElementsMatch(t, attr.Enum, enums[attr.Attribute], attr.Attribute)
		case "string":
		default:
			t.Fatalf("%s: unrecognised fixture type %q", attr.Attribute, attr.Type)
		}
	}
	for key := range headers {
		if strings.HasPrefix(key, "brokerkit") {
			require.True(t, documented[key], "%s is written but not documented", key)
		}
	}
}

func TestEnvelopeRoundTripIsLossless(t *testing.T) {
	t.Parallel()
	e := fullEnvelope()
	e.DataContentType = "application/json"
	e.Subject = "ORD-88213"
	e.DataSchema = "https://schemas.example/order.v1.json"
	e.Extensions = map[string]string{"x-custom-ext": "value"}
	headers, err := e.EncodeHeaders(0)
	require.NoError(t, err)
	// The names outside the attribute fixture, which other CloudEvents tools read.
	for key, want := range map[string]string{
		"specversion": "1.0", "id": e.ID, "source": e.Source, "type": e.Type, "time": "2026-08-05T11:00:00Z",
		"datacontenttype": e.DataContentType, "subject": e.Subject, "dataschema": e.DataSchema,
		"traceparent": e.TraceParent, "tracestate": e.TraceState, "x-custom-ext": "value",
	} {
		require.Equal(t, want, headers[key], key)
	}

	got, err := brokerkit.DecodeHeaders(headers)
	require.NoError(t, err)
	require.Equal(t, e, got)
}

func TestEnvelopeKeepsValuesFromOtherVersions(t *testing.T) {
	t.Parallel()
	headers, err := fullEnvelope().EncodeHeaders(0)
	require.NoError(t, err)
	headers["brokerkitdeathreason"] = "dependency_unavailable" // a reason written by an older version
	headers["brokerkitfuturething"] = "future-value"
	headers["brokerkitmaxattempts"] = "1000000"

	e, err := brokerkit.DecodeHeaders(headers)
	require.NoError(t, err)
	require.Equal(t, brokerkit.DeathReason("dependency_unavailable"), e.DeathReason)
	require.Equal(t, map[string]string{"brokerkitfuturething": "future-value"}, e.Forwarded)
	require.Empty(t, e.Extensions)
	require.Equal(t, 1000000, e.MaxAttempts)
	replayed, err := e.EncodeHeaders(0)
	require.NoError(t, err)
	require.Equal(t, headers, replayed)

	e.Forwarded["brokerkitpriority"] = "low"
	encoded, err := e.EncodeHeaders(0)
	require.NoError(t, err)
	require.Equal(t, "high", encoded["brokerkitpriority"], "a forwarded header replaced a canonical one")
}

func TestEnvelopeDeathDetailsDropInvalidKeysSilently(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	e := fullEnvelope()
	e.DeathDetails = map[string]string{"tenant": "acme", "step2": "charge", "with_underscore": "x", "Capital": "x", "bad-key": "x", "": "x"}
	headers, err := e.EncodeHeaders(0)
	require.NoError(t, err)
	maps.DeleteFunc(headers, func(key, _ string) bool { return !strings.HasPrefix(key, "brokerkitdetail") })
	require.Equal(t, map[string]string{"brokerkitdetailtenant": "acme", "brokerkitdetailstep2": "charge"}, headers)
	require.Empty(t, logs.String())

	e.DeathDetails = map[string]string{"tenant": "acme", "step2": "charge"}
	headers, err = e.EncodeHeaders(0)
	require.NoError(t, err)
	got, err := brokerkit.DecodeHeaders(headers)
	require.NoError(t, err)
	require.Equal(t, e, got)
}

func TestEncodeHeadersDefaults(t *testing.T) {
	t.Parallel()
	e := brokerkit.Envelope{ID: "evt-root"}
	headers, err := e.EncodeHeaders(0)
	require.NoError(t, err)
	require.Equal(t, "evt-root", headers["brokerkitcorrelationid"])
	require.NotContains(t, headers, "brokerkitmaxattempts")

	e.CorrelationID, e.MaxAttempts = "saga-42", 3
	headers, err = e.EncodeHeaders(0)
	require.NoError(t, err)
	require.Equal(t, "saga-42", headers["brokerkitcorrelationid"])
	require.Equal(t, "3", headers["brokerkitmaxattempts"])
}

func TestDecodeHeadersRejectsMalformedValues(t *testing.T) {
	t.Parallel()
	base, err := fullEnvelope().EncodeHeaders(0)
	require.NoError(t, err)
	for _, tc := range []struct{ key, value string }{
		{"specversion", ""},
		{"id", ""},
		{"source", ""},
		{"type", ""},
		{"time", "not-a-time"},
		{"brokerkitattempt", "not-an-int"},
		{"brokerkitmaxattempts", "not-an-int"},
		{"brokerkitmaxattempts", "-1"},
		{"brokerkitduetime", "not-a-time"},
		{"brokerkitexpiry", "not-a-time"},
		{"brokerkitdeathtime", "not-a-time"},
		{"brokerkitpriority", "urgent"},
	} {
		_, err := brokerkit.DecodeHeaders(withHeader(base, tc.key, tc.value))
		require.ErrorContains(t, err, tc.key, "%s=%q", tc.key, tc.value)
	}
	for _, key := range []string{"specversion", "id", "source", "type"} {
		headers := maps.Clone(base)
		delete(headers, key)
		_, err := brokerkit.DecodeHeaders(headers)
		require.ErrorContains(t, err, key, "missing %s", key)
	}
	_, err = brokerkit.DecodeHeaders(withHeader(base, "specversion", "0.3"))
	require.EqualError(t, err, `brokerkit: header specversion must be "1.0", got "0.3"`)
}

func TestUndeclaredPriorityIsRejected(t *testing.T) {
	t.Parallel()
	_, err := brokerkit.ParsePriority("normal")
	var valueErr *brokerkit.UnrecognisedValueError
	require.ErrorAs(t, err, &valueErr)
	require.Equal(t, brokerkit.UnrecognisedValueError{Attribute: "brokerkitpriority", Value: "normal"}, *valueErr)
	require.EqualError(t, err, `brokerkit: unrecognised brokerkitpriority value "normal"`)

	for _, declared := range []brokerkit.Priority{brokerkit.PriorityHigh, brokerkit.PriorityMedium, brokerkit.PriorityLow} {
		require.True(t, declared.Valid(), declared.String())
	}
	undeclared := brokerkit.Priority(99)
	require.False(t, undeclared.Valid())
	require.Equal(t, "invalid", undeclared.String())
	_, err = brokerkit.Envelope{Priority: undeclared}.EncodeHeaders(0)
	require.ErrorIs(t, err, brokerkit.ErrInvalidPriority)
}

func TestEncodeHeadersReservedExtensionKeys(t *testing.T) {
	t.Parallel()
	encode := func(key string) error {
		e := fullEnvelope()
		e.Extensions = map[string]string{key: "x"}
		_, err := e.EncodeHeaders(0)
		return err
	}
	for _, key := range []string{
		"id", "traceparent", "tracestate", "brokerkitpriority", "brokerkitdetailtenant",
		"brokerkit", "brokerkitbogus", "ce_type", "ce-type", "x-death", "x-first-death-queue",
	} {
		require.ErrorIs(t, encode(key), brokerkit.ErrReservedExtension, key)
	}
	for _, key := range []string{"x-custom-ext", "celery-task-id", "census-id", "cell", "certificate"} {
		require.NoError(t, encode(key), key)
	}
}

// FuzzDecodeHeaders checks that headers that decode still say the same after one more encode.
func FuzzDecodeHeaders(f *testing.F) {
	e := fullEnvelope()
	e.DataContentType = "application/json"
	e.Subject = "ORD-88213"
	e.DataSchema = "https://schemas.example/order.v1.json"
	e.Extensions = map[string]string{"x-custom-ext": "value"}
	e.DeathDetails = map[string]string{"tenant": "acme", "step": "charge"}
	e.Forwarded = map[string]string{"brokerkitfuture": "future-value"}
	full, err := e.EncodeHeaders(0)
	require.NoError(f, err)
	minimal := map[string]string{"specversion": "1.0", "id": "evt-1", "source": "/prod/orders", "type": "orders.created.v1"}
	seeds := []map[string]string{full, minimal}
	for _, change := range [][2]string{
		{"brokerkitdeathreason", "a_reason_this_build_predates"},
		{"brokerkitmaxattempts", "1000000"},
		{"brokerkitmaxattempts", "-1"},
		{"brokerkitattempt", "not-an-int"},
		{"brokerkitpriority", "urgent"},
		{"brokerkitdetailBAD_KEY", "x"},
		{"time", "not-a-time"},
		{"time", "2026-08-05T11:00:00.5+07:00"},
		{"brokerkitduetime", "2026-08-05T11:00:00-00:00"},
		{"brokerkitexpiry", "not-a-time"},
	} {
		seeds = append(seeds, withHeader(full, change[0], change[1]))
	}
	for _, seed := range seeds {
		var encoded strings.Builder
		for _, key := range slices.Sorted(maps.Keys(seed)) {
			encoded.WriteString(key + "=" + seed[key] + "\n")
		}
		f.Add(encoded.String())
	}

	f.Fuzz(func(t *testing.T, encoded string) {
		headers := make(map[string]string)
		for line := range strings.SplitSeq(encoded, "\n") {
			if key, value, ok := strings.Cut(line, "="); ok {
				headers[key] = value
			}
		}
		decoded, err := brokerkit.DecodeHeaders(headers)
		if err != nil {
			return
		}
		reencoded, err := decoded.EncodeHeaders(0)
		if err != nil {
			return
		}
		replayed, err := brokerkit.DecodeHeaders(reencoded)
		require.NoError(t, err)
		require.Equal(t, afterOneEncode(decoded), afterOneEncode(replayed))
	})
}

var validDetailKey = regexp.MustCompile(`^[a-z0-9]+$`)

// afterOneEncode applies what encoding changes on purpose: a missing correlation ID becomes the
// event ID, and invalid detail keys are dropped. Times compare as instants.
func afterOneEncode(e brokerkit.Envelope) brokerkit.Envelope {
	if e.CorrelationID == "" {
		e.CorrelationID = e.ID
	}
	maps.DeleteFunc(e.DeathDetails, func(key, _ string) bool { return !validDetailKey.MatchString(key) })
	if len(e.DeathDetails) == 0 {
		e.DeathDetails = nil
	}
	e.Time = e.Time.UTC()
	for _, at := range []**time.Time{&e.DueTime, &e.Expiry, &e.DeathTime} {
		if *at != nil {
			*at = new((*at).UTC())
		}
	}
	return e
}
