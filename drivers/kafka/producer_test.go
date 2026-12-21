package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

func TestPublishFailedIndexesUseRecordIdentity(t *testing.T) {
	t.Parallel()

	records := []*kgo.Record{
		{Topic: "first"},
		{Topic: "second"},
		{Topic: "third"},
	}
	cause := errors.New("record failed")
	results := kgo.ProduceResults{
		{Record: records[0]},
		{Record: records[2], Err: cause},
		{Record: records[1]},
	}

	failed, err := failedPublishIndexes(records, results)
	if err != nil {
		t.Fatalf("failedPublishIndexes() error = %v", err)
	}
	if len(failed) != 1 {
		t.Fatalf("failedPublishIndexes() = %#v, want one failed message", failed)
	}
	got, ok := failed[2]
	if !ok {
		t.Fatalf("failedPublishIndexes() = %#v, want failure at input index 2", failed)
	}
	if !errors.Is(got, cause) {
		t.Fatalf("failedPublishIndexes()[2] = %v, want cause %v", got, cause)
	}
	if _, ok := failed[1]; ok {
		t.Fatalf("failedPublishIndexes() = %#v, used result position instead of input index", failed)
	}
}

func TestFailedPublishIndexesRejectsUnaccountedResults(t *testing.T) {
	t.Parallel()

	records := []*kgo.Record{
		{Topic: "first"},
		{Topic: "second"},
	}
	tests := []struct {
		name      string
		results   kgo.ProduceResults
		wantError string
	}{
		{
			name: "unknown record with omitted results",
			results: kgo.ProduceResults{{
				Record: &kgo.Record{Topic: "unknown"},
				Err:    errors.New("record failed"),
			}},
		},
		{
			name:    "missing result",
			results: kgo.ProduceResults{{Record: records[0]}},
		},
		{
			name:    "duplicate result with omitted results",
			results: kgo.ProduceResults{{Record: records[0]}, {Record: records[0]}},
		},
		{
			name: "unknown record alongside complete results",
			results: kgo.ProduceResults{
				{Record: records[0]},
				{Record: records[1]},
				{Record: &kgo.Record{Topic: "ghost"}, Err: errors.New("record failed")},
			},
			wantError: "produce result references an unknown record",
		},
		{
			name: "duplicate result alongside complete results",
			results: kgo.ProduceResults{
				{Record: records[0]},
				{Record: records[0]},
				{Record: records[1]},
			},
			wantError: "duplicate produce result for input record",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			failed, err := failedPublishIndexes(records, tc.results)
			if err == nil {
				t.Fatalf("failedPublishIndexes() error = nil, want accounting error")
			}
			if tc.wantError != "" && !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("failedPublishIndexes() error = %v, want %q", err, tc.wantError)
			}
			if failed != nil {
				t.Fatalf("failedPublishIndexes() failed = %#v, want nil", failed)
			}
		})
	}
}

func TestPublishRejectsEntryPoint(t *testing.T) {
	t.Parallel()

	p := &producer{cfg: driver.ProducerConfig{Effective: &driver.Capabilities{MaxMessageBytes: 1}}}
	err := p.Publish(context.Background(), driver.OutboundMessage{
		Destination: "topic",
		Body:        []byte("oversized"),
		EntryPoint:  true,
	})
	if err == nil {
		t.Fatal("Publish() error = nil, want unsupported entry-point error")
	}
	kind, classified := driver.Classify(err)
	if !classified || kind != driver.KindFatal {
		t.Fatalf("Publish() classification = (%v, %t), want (fatal, true)", kind, classified)
	}
}

func TestOversizeClassifiesTooLarge(t *testing.T) {
	t.Parallel()

	wrapped := fmt.Errorf("client rejected record: %w", kerr.MessageTooLarge)
	err := classify("publish", kafkaErrorKind(wrapped), wrapped)
	kind, classified := driver.Classify(err)
	if !classified {
		t.Fatalf("driver.Classify(%v) classified = false, want true", err)
	}
	if kind != driver.KindTooLarge {
		t.Fatalf("driver.Classify(%v) kind = %v, want too_large", err, kind)
	}
}
