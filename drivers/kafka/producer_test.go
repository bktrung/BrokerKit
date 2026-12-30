package kafka

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

// The client may return results in another order than the records.
func TestPublishFailedIndexesUseRecordIdentity(t *testing.T) {
	records := []*kgo.Record{{Topic: "first"}, {Topic: "second"}, {Topic: "third"}}
	cause := errors.New("record failed")
	failed, err := failedPublishIndexes(records, kgo.ProduceResults{
		{Record: records[0]}, {Record: records[2], Err: cause}, {Record: records[1]},
	})
	require.NoError(t, err)
	require.Len(t, failed, 1)
	require.ErrorIs(t, failed[2], cause)
}

func TestFailedPublishIndexesRejectsUnaccountedResults(t *testing.T) {
	records := []*kgo.Record{{Topic: "first"}, {Topic: "second"}}
	first, second := kgo.ProduceResult{Record: records[0]}, kgo.ProduceResult{Record: records[1]}
	unknown := kgo.ProduceResult{Record: &kgo.Record{Topic: "unknown"}, Err: errors.New("record failed")}
	for want, results := range map[string]kgo.ProduceResults{
		"produce results omitted an input record":     {first},
		"produce result references an unknown record": {first, second, unknown},
		"duplicate produce result for input record":   {first, first, second},
	} {
		failed, err := failedPublishIndexes(records, results)
		require.ErrorContains(t, err, want)
		require.Nil(t, failed, want)
	}
}

func TestPublishRejectsEntryPoint(t *testing.T) {
	p := &producer{cfg: driver.ProducerConfig{Effective: &driver.Capabilities{MaxMessageBytes: 1}}}
	err := p.Publish(context.Background(), driver.OutboundMessage{Destination: "topic", Body: []byte("oversized"), EntryPoint: true})
	require.ErrorContains(t, err, "entry-point publishing is unsupported")
	requireKind(t, driver.KindFatal, err)
}

func TestOnlyAProducerRefusedForGoodIsReplaced(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"kept refusal":                    {kerr.ClusterAuthorizationFailed, true},
		"kept unknown error":              {kerr.UnknownServerError, true},
		"attempt that will be repeated":   {fmt.Errorf("load: %w", kerr.SaslAuthenticationFailed), false},
		"error that the client retries":   {kerr.NotCoordinator, false},
		"no answer before the time limit": {context.DeadlineExceeded, false},
	} {
		t.Run(name, func(t *testing.T) { require.Equal(t, tc.want, refusedForGood(tc.err)) })
	}
}

func TestPublishReportsEveryOversizedMessage(t *testing.T) {
	p := &producer{cfg: driver.ProducerConfig{Effective: &driver.Capabilities{MaxMessageBytes: 4}}}
	large := driver.OutboundMessage{Destination: "topic", Body: []byte("too large")}
	var failure *driver.PublishError
	require.ErrorAs(t, p.Publish(context.Background(), large, large), &failure)
	require.Len(t, failure.Failed, 2)
	for _, err := range failure.Failed {
		requireKind(t, driver.KindTooLarge, err)
	}
}

// Kafka reads a null value as a delete marker on a compacted topic, so an empty
// body has to stay distinct from a missing one in both directions.
func TestEmptyBodyIsNotATombstone(t *testing.T) {
	now := time.Unix(1, 0)
	require.NotNil(t, recordForMessage(driver.OutboundMessage{Body: []byte{}}, now).Value)
	require.Nil(t, recordForMessage(driver.OutboundMessage{}, now).Value)
	require.NotNil(t, inboundMessage(&kgo.Record{Value: []byte{}}, nil, now).Body)
	require.Nil(t, inboundMessage(&kgo.Record{}, nil, now).Body)
}
