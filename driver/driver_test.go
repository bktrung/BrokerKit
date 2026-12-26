package driver

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
)

func TestBrokerInfo_DisplayComposesKindAndVersion(t *testing.T) {
	t.Parallel()

	if got := (BrokerInfo{
		Kind: "rabbitmq", Version: "4.3.0",
	}).Display(); got != "rabbitmq 4.3.0" {
		t.Fatalf("Display() = %q", got)
	}
	if got := (BrokerInfo{Kind: "rabbitmq"}).Display(); got != "rabbitmq" {
		t.Fatalf("Display() = %q", got)
	}
	if got := (BrokerInfo{Version: "4.3.0"}).Display(); got != "4.3.0" {
		t.Fatalf("Display() = %q", got)
	}
}

func TestConsumerConfigDestinationPrefetchSplitsTheBudget(t *testing.T) {
	cfg := ConsumerConfig{
		Destinations:   []string{"a", "b", "c", "d"},
		Prefetch:       10,
		PerDestination: map[string]int{"d": 7},
	}
	for index, want := range []int{3, 3, 2, 7} {
		if got := cfg.DestinationPrefetch(index); got != want {
			t.Fatalf("DestinationPrefetch(%d) = %d, want %d", index, got, want)
		}
	}
	if got := (ConsumerConfig{Destinations: []string{"a", "b"}, Prefetch: 1}).DestinationPrefetch(1); got != 1 {
		t.Fatalf("DestinationPrefetch below one share = %d, want 1", got)
	}
}

// Strict keeps the facts that hold for a broker under either profile and
// withdraws everything else.
func TestStrictKeepsOnlyBrokerConstraints(t *testing.T) {
	t.Parallel()

	all := Capabilities{
		PerMessageAck:       true,
		OrderedByKey:        true,
		OrderedByPartition:  true,
		Fanout:              FanoutAtPublish,
		NativeDelay:         true,
		NativeDeliveryCount: true,
		NativeDLQ:           true,
		ConsumerScaling:     ScalingFree,
		MaxMessageBytes:     100,
		MaxHeaderBytes:      20,
		LagQueryable:        true,
	}
	// A new field has to be set here, and then either kept below or withdrawn.
	value := reflect.ValueOf(all)
	for i := range value.NumField() {
		if value.Field(i).IsZero() {
			t.Fatalf("test input leaves %s unset", value.Type().Field(i).Name)
		}
	}
	want := Capabilities{
		OrderedByKey:       true,
		OrderedByPartition: true,
		Fanout:             FanoutAtPublish,
		ConsumerScaling:    ScalingFree,
		MaxMessageBytes:    100,
		MaxHeaderBytes:     20,
	}
	if got := all.Strict(); !reflect.DeepEqual(got, want) {
		t.Fatalf("Strict() = %+v, want %+v", got, want)
	}
}

func TestEnumStrings(t *testing.T) {
	t.Parallel()

	for value, want := range map[fmt.Stringer]string{
		ScalingPartitionBound: "partition-bound",
		ScalingFree:           "free",
		EnqueueSourceUnknown:  "unknown",
		EnqueueSourceProducer: "producer",
		EnqueueSourceBroker:   "broker",
		EnqueueSource(99):     "unknown",
		KindTransient:         "transient",
		KindFatal:             "fatal",
		KindNotFound:          "not_found",
		KindTooLarge:          "too_large",
		KindPermission:        "permission",
		KindNotification:      "notification",
	} {
		if got := value.String(); got != want {
			t.Errorf("%T(%d).String() = %q, want %q", value, value, got, want)
		}
	}
}

func TestPublishErrorKind(t *testing.T) {
	t.Parallel()

	cause := func(kind Kind) error { return &Error{K: kind, Err: errors.New("cause")} }
	for name, test := range map[string]struct {
		failed map[int]error
		want   Kind
	}{
		"fatal outranks every other kind":    {failed: map[int]error{0: cause(KindNotFound), 1: cause(KindFatal), 2: cause(KindPermission)}, want: KindFatal},
		"only notifications":                 {failed: map[int]error{0: cause(KindNotification), 1: cause(KindNotification)}, want: KindNotification},
		"transient outranks notification":    {failed: map[int]error{0: cause(KindNotification), 1: cause(KindTransient)}, want: KindTransient},
		"a nil cause is transient":           {failed: map[int]error{0: nil}, want: KindTransient},
		"no failed message is a driver flaw": {want: KindFatal},
	} {
		if got := (&PublishError{Failed: test.failed}).Kind(); got != test.want {
			t.Errorf("%s: Kind() = %v, want %v", name, got, test.want)
		}
	}
}

func TestPublishErrorNamesTheCauseAtTheLowestIndex(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		failed map[int]error
		want   string
	}{
		"one failure": {
			failed: map[int]error{0: errors.New("connection reset")},
			want:   "brokerkit/driver: 1 of the published messages failed; first at index 0: connection reset",
		},
		"first cause at a non-zero index": {
			failed: map[int]error{
				2: errors.New("missing destination"),
				3: errors.New("too large"),
				4: errors.New("connection reset"),
				5: errors.New("denied"),
			},
			want: "brokerkit/driver: 4 of the published messages failed; first at index 2: missing destination",
		},
		"nil entry below the first cause": {
			failed: map[int]error{0: nil, 1: errors.New("connection reset"), 4: errors.New("too large")},
			want:   "brokerkit/driver: 3 of the published messages failed; first at index 1: connection reset",
		},
		"no entry": {want: "brokerkit/driver: publish error has no failed messages"},
		"every entry nil": {
			failed: map[int]error{0: nil, 3: nil},
			want:   "brokerkit/driver: 2 of the published messages failed",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := &PublishError{Failed: test.failed}
			if got := err.Error(); got != test.want {
				t.Fatalf("PublishError.Error() = %q, want %q", got, test.want)
			}
		})
	}
}

// A partial publish keeps every cause reachable, and stays readable inside the
// driver Error a refused retry copy is reported with.
func TestErrorFormatsAndUnwrapsAPartialPublish(t *testing.T) {
	t.Parallel()

	first, second := errors.New(`parking destination "orders" is missing`), errors.New("second")
	err := &Error{Driver: "rabbitmq", Op: "retry", K: KindNotFound, Err: &PublishError{Failed: map[int]error{0: first, 1: second}}}
	want := `brokerkit/rabbitmq: retry: brokerkit/driver: 2 of the published messages failed; ` +
		`first at index 0: parking destination "orders" is missing (not_found)`
	if got := err.Error(); got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	if !errors.Is(err, first) || !errors.Is(err, second) {
		t.Fatal("a per-message cause cannot be reached through the error")
	}
}

func TestClassify(t *testing.T) {
	t.Parallel()

	if got, classified := Classify(errors.New("network")); got != KindTransient || classified {
		t.Fatalf("Classify(unclassified) = (%v, %t), want (%v, false)", got, classified, KindTransient)
	}
	for _, kind := range []Kind{KindTransient, KindFatal, KindNotFound, KindTooLarge, KindPermission, KindNotification} {
		err := fmt.Errorf("wrap: %w", &Error{K: kind, Err: errors.New("cause")})
		if got, classified := Classify(err); got != kind || !classified {
			t.Errorf("Classify(%v error) = (%v, %t), want (%v, true)", kind, got, classified, kind)
		}
	}
}

// TestClassifyToleratesATypedNilError pins that a typed-nil *Error, which a
// driver can return by mistake, classifies as transient instead of panicking
// in the core goroutine that reads it.
func TestClassifyToleratesATypedNilError(t *testing.T) {
	var typed *Error
	err := fmt.Errorf("wrap: %w", typed)
	kind, classified := Classify(err)
	if !classified || kind != KindTransient {
		t.Fatalf("Classify(typed nil) = %v, %t, want transient, true", kind, classified)
	}
	if errors.Is(err, ErrDestinationMissing) {
		t.Fatal("a typed nil matched an unrelated sentinel")
	}
	if typed.Kind() != KindTransient || typed.Error() == "" {
		t.Fatal("a typed nil must read as a transient error with text")
	}
}
