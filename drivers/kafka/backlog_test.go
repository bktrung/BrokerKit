package kafka

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestKafkaBacklogHeadSelection(t *testing.T) {
	t.Parallel()
	oldest := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	newer := oldest.Add(time.Second)

	for _, tc := range []struct {
		name       string
		fetches    kgo.Fetches
		partitions []backlogPartitionProbe
		wantAt     time.Time
		wantSource driver.EnqueueSource
		wantKnown  bool
	}{
		{
			name: "skip below committed",
			fetches: kafkaTestFetches(t, "orders", 0, 5,
				kafkaTestRecord(t, "orders", 0, 4, oldest.Add(-time.Second), 0, false),
				kafkaTestRecord(t, "orders", 0, 5, oldest.Add(-500*time.Millisecond), 0, true),
				kafkaTestRecord(t, "orders", 0, 6, oldest, 0, false)),
			partitions: []backlogPartitionProbe{{destination: "orders", partition: 0, lag: 2, committed: 5}},
			wantAt:     oldest, wantSource: driver.EnqueueSourceProducer, wantKnown: true,
		},
		{
			name: "oldest across partitions",
			fetches: append(
				kafkaTestFetches(t, "orders", 0, 0, kafkaTestRecord(t, "orders", 0, 0, newer, 0, false)),
				kafkaTestFetches(t, "orders", 1, 0, kafkaTestRecord(t, "orders", 1, 0, oldest, 1, false))...),
			partitions: []backlogPartitionProbe{
				{destination: "orders", partition: 0, lag: 1},
				{destination: "orders", partition: 1, lag: 1},
			},
			wantAt: oldest, wantSource: driver.EnqueueSourceBroker, wantKnown: true,
		},
		{
			name: "shared batch across destinations",
			fetches: append(
				kafkaTestFetches(t, "orders", 0, 0, kafkaTestRecord(t, "orders", 0, 0, newer, 0, false)),
				kafkaTestFetches(t, "events", 0, 0, kafkaTestRecord(t, "events", 0, 0, oldest, 1, false))...),
			partitions: []backlogPartitionProbe{
				{destination: "orders", partition: 0, lag: 1},
				{destination: "events", partition: 0, lag: 1},
			},
			wantAt: oldest, wantSource: driver.EnqueueSourceBroker, wantKnown: true,
		},
		{
			name: "first partition entry wins",
			fetches: append(
				kafkaTestFetches(t, "orders", 0, 0, kafkaTestRecord(t, "orders", 0, 0, oldest, 0, false)),
				kafkaTestFetches(t, "orders", 0, 0, kafkaTestRecord(t, "orders", 0, 0, newer, 0, false))...),
			partitions: []backlogPartitionProbe{{destination: "orders", partition: 0, lag: 1}},
			wantAt:     oldest, wantSource: driver.EnqueueSourceProducer, wantKnown: true,
		},
		{
			name: "unreadable partition unknown",
			fetches: append(
				kafkaTestFetches(t, "orders", 0, 0, kafkaTestRecord(t, "orders", 0, 0, oldest, 0, false)),
				kafkaTestFetchError("orders", 1, errKafkaBacklogProbe)...),
			partitions: []backlogPartitionProbe{
				{destination: "orders", partition: 0, lag: 1},
				{destination: "orders", partition: 1, lag: 1},
			},
		},
		{
			name:       "zero lag skips probe",
			partitions: []backlogPartitionProbe{{destination: "orders", partition: 0}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at, src, known := selectKafkaBacklogHead(indexBacklogFetches(tc.fetches), tc.partitions)
			if known != tc.wantKnown || (!known && (!at.IsZero() || src != driver.EnqueueSourceUnknown)) {
				t.Fatalf("got (%v, %v, %t), want (%v, %v, %t)", at, src, known, tc.wantAt, tc.wantSource, tc.wantKnown)
			}
			if known && (!at.Equal(tc.wantAt) || src != tc.wantSource) {
				t.Fatalf("got (%v, %v), want (%v, %v)", at, src, tc.wantAt, tc.wantSource)
			}
		})
	}
}

func TestKafkaOffsetSnapshotLagAndProbesClampsToStart(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name               string
		start, end, commit int64
		wantLag, wantComm  int64
		wantProbe          bool
	}{
		{"retained only", 100, 110, 10, 10, 100, true},
		{"fully purged", 110, 110, 10, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap := kafkaOffsetSnapshot{
				destinations: []string{"orders"},
				starts:       kadm.ListedOffsets{"orders": {0: {Offset: tc.start}}},
				ends:         kadm.ListedOffsets{"orders": {0: {Offset: tc.end}}},
				committed:    kadm.OffsetResponses{"orders": {0: {Offset: kadm.Offset{At: tc.commit}}}},
			}
			lag, probes, err := snap.lagAndProbes("test")
			if err != nil || lag["orders"] != tc.wantLag || (len(probes["orders"]) > 0) != tc.wantProbe {
				t.Fatalf("lag=%v probes=%v err=%v", lag, probes, err)
			}
			if tc.wantProbe && probes["orders"][0].committed != tc.wantComm {
				t.Fatalf("committed = %d, want %d", probes["orders"][0].committed, tc.wantComm)
			}
		})
	}
}

func TestPollKafkaBacklogErrorHandling(t *testing.T) {
	t.Parallel()
	t.Run("stops on partition error", func(t *testing.T) {
		cl := &kafkaBacklogPoller{batches: []kgo.Fetches{kafkaTestFetchError("orders", 1, errKafkaBacklogProbe), nil}}
		fetches := pollKafkaBacklog(context.Background(), cl, map[partitionKey]struct{}{{destination: "orders", partition: 1}: {}})
		if cl.polls != 1 {
			t.Fatalf("polls = %d, want 1", cl.polls)
		}
		if _, _, known := selectKafkaBacklogHead(indexBacklogFetches(fetches), []backlogPartitionProbe{{destination: "orders", partition: 1, lag: 1}}); known {
			t.Fatal("partition error produced known head")
		}
	})
	t.Run("isolates error across destinations", func(t *testing.T) {
		ts := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
		cl := &kafkaBacklogPoller{batches: []kgo.Fetches{
			kafkaTestFetchError("bad", 0, errKafkaBacklogProbe),
			kafkaTestFetches(t, "healthy", 0, 0, kafkaTestRecord(t, "healthy", 0, 0, ts, 0, false)),
		}}
		fetches := pollKafkaBacklog(context.Background(), cl, map[partitionKey]struct{}{
			{destination: "bad"}: {}, {destination: "healthy"}: {},
		})
		idx := indexBacklogFetches(fetches)
		if _, _, badKnown := selectKafkaBacklogHead(idx, []backlogPartitionProbe{{destination: "bad", lag: 1}}); badKnown || cl.polls != 2 {
			t.Fatalf("badKnown=%t polls=%d", badKnown, cl.polls)
		}
		if at, _, ok := selectKafkaBacklogHead(idx, []backlogPartitionProbe{{destination: "healthy", lag: 1}}); !ok || !at.Equal(ts) {
			t.Fatalf("healthy = (%v, %t), want (%v, true)", at, ok, ts)
		}
	})
	t.Run("nil conn and invalid options", func(t *testing.T) {
		if _, err := (&consumer{}).readKafkaOffsetSnapshot(context.Background(), "backlog"); err == nil {
			t.Fatal("expected error for nil conn")
		} else if k, ok := driver.Classify(err); !ok || k != driver.KindFatal {
			t.Fatalf("kind = (%v, %t), want fatal", k, ok)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c := &consumer{
			conn:              &conn{clientOpts: []kgo.Opt{noDialKafkaOption(), kgo.ConsumerGroup("bad")}},
			pollCtx:           t.Context(),
			backlogProbeToken: make(chan struct{}, 1),
		}
		t.Cleanup(c.closeBacklogClient)
		if _, err := c.probeBacklog(ctx, kafkaTestBacklogProbes()); err == nil {
			t.Fatal("expected error for invalid opts")
		} else if k, ok := driver.Classify(err); !ok || k != driver.KindFatal {
			t.Fatalf("kind = (%v, %t), want fatal", k, ok)
		}
	})
	t.Run("bounds missing topic retry", func(t *testing.T) {
		start := time.Now()
		_, err := listKafkaOffsetsWithTimeout(context.Background(), clock.NewReal(), 120*time.Millisecond, func(context.Context) (kadm.ListedOffsets, error) {
			return nil, kerr.UnknownTopicOrPartition
		})
		if !errors.Is(err, kerr.UnknownTopicOrPartition) || time.Since(start) > 2*time.Second {
			t.Fatalf("err=%v elapsed=%s", err, time.Since(start))
		}
	})
}

func TestKafkaBacklogProbeOwnership(t *testing.T) {
	t.Parallel()
	probes := kafkaTestBacklogProbes()
	// A read whose context ends must not wait for the probe that owns the client. That owner may
	// be stuck on an unreachable partition for much longer than the caller allows.
	t.Run("gives up while held", func(t *testing.T) {
		c := &consumer{conn: &conn{clientOpts: []kgo.Opt{noDialKafkaOption()}}, pollCtx: t.Context(), backlogProbeToken: make(chan struct{}, 1)}
		c.backlogProbeToken <- struct{}{}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan kgo.Fetches, 1)
		go func() { f, _ := c.probeBacklog(ctx, probes); done <- f }()
		cancel()
		select {
		case f := <-done:
			if f != nil || c.backlogClient != nil {
				t.Fatalf("f=%v client=%v", f, c.backlogClient)
			}
		case <-time.After(time.Second):
			t.Fatal("probeBacklog waited on held token")
		}
	})
	t.Run("returns token when already canceled", func(t *testing.T) {
		c := &consumer{conn: &conn{clientOpts: []kgo.Opt{noDialKafkaOption()}}, pollCtx: t.Context(), backlogProbeToken: make(chan struct{}, 1)}
		// The token is free and the context has ended, so select picks a branch at random. The
		// loop covers the branch that takes the token, which must give it back without probing.
		for i := range 50 {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if f, err := c.probeBacklog(ctx, probes); f != nil || err != nil || c.backlogClient != nil {
				t.Fatalf("iter %d: f=%v err=%v client=%v", i, f, err, c.backlogClient)
			}
			select {
			case c.backlogProbeToken <- struct{}{}:
				<-c.backlogProbeToken
			default:
				t.Fatal("token not returned")
			}
		}
	})
	t.Run("takes ownership after release", func(t *testing.T) {
		created := make(chan struct{}, 1)
		c := &consumer{
			conn:              &conn{clientOpts: []kgo.Opt{noDialKafkaOption(), kgo.WithHooks(kafkaTestNewClientHook{created: created})}},
			pollCtx:           t.Context(),
			backlogProbeToken: make(chan struct{}, 1),
		}
		c.backlogProbeToken <- struct{}{}
		<-c.backlogProbeToken
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan struct{})
		go func() { defer close(done); _, _ = c.probeBacklog(ctx, probes) }()
		select {
		// A new client shows that the probe took the token and started.
		case <-created:
		case <-time.After(time.Second):
			t.Fatal("probe client not created")
		}
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("probe did not stop")
		}
		c.closeBacklogClient()
		if c.backlogClient != nil || c.backlogPartitions != nil {
			t.Fatal("closeBacklogClient left state")
		}
	})
}

type kafkaBacklogPoller struct {
	batches []kgo.Fetches
	polls   int
	removed []map[string][]int32
}

func (p *kafkaBacklogPoller) PollFetches(context.Context) kgo.Fetches {
	p.polls++
	if len(p.batches) == 0 {
		return nil
	}
	b := p.batches[0]
	p.batches = p.batches[1:]
	return b
}

func (p *kafkaBacklogPoller) RemoveConsumePartitions(partitions map[string][]int32) {
	p.removed = append(p.removed, partitions)
}

func TestPollKafkaBacklogBoundsRetainedFetches(t *testing.T) {
	t.Parallel()
	firstAt := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	batches := make([]kgo.Fetches, 100)
	for i := range batches {
		batch := append(
			kafkaTestFetches(t, "orders", 0, 0, kafkaTestRecord(t, "orders", 0, int64(i), firstAt.Add(time.Duration(i)*time.Second), 0, false)),
			kafkaTestFetches(t, "unwanted", 0, 0, kafkaTestRecord(t, "unwanted", 0, int64(i), firstAt, 0, false))...,
		)
		batches[i] = batch
	}
	poller := &kafkaBacklogPoller{batches: batches}
	wanted := map[partitionKey]struct{}{
		{destination: "orders", partition: 0}: {},
		{destination: "orders", partition: 1}: {},
	}
	fetches := pollKafkaBacklog(context.Background(), poller, wanted)
	if poller.polls != 101 {
		t.Fatalf("polls = %d, want 101", poller.polls)
	}
	retained := 0
	for _, fetch := range fetches {
		for _, topic := range fetch.Topics {
			retained += len(topic.Partitions)
			if topic.Topic != "orders" {
				t.Fatalf("retained unwanted topic %q", topic.Topic)
			}
		}
	}
	if retained != 1 {
		t.Fatalf("retained partition entries = %d, want 1", retained)
	}
	at, src, ok := selectKafkaBacklogHead(indexBacklogFetches(fetches), []backlogPartitionProbe{{destination: "orders", partition: 0, lag: 1}})
	if !ok || !at.Equal(firstAt) || src != driver.EnqueueSourceProducer {
		t.Fatalf("head = (%v, %v, %t), want (%v, producer, true)", at, src, ok, firstAt)
	}
	if len(poller.removed) != 1 || len(poller.removed[0]["orders"]) != 1 || poller.removed[0]["orders"][0] != 0 {
		t.Fatalf("RemoveConsumePartitions calls = %v, want single removal of orders[0]", poller.removed)
	}
}

func TestKafkaOffsetSnapshotPartitionGrowthIsTransient(t *testing.T) {
	t.Parallel()
	snap := kafkaOffsetSnapshot{
		destinations: []string{"orders"},
		starts:       kadm.ListedOffsets{"orders": {0: {Offset: 0}}},
		ends:         kadm.ListedOffsets{"orders": {0: {Offset: 5}, 1: {Offset: 3}}},
	}
	_, _, err := snap.lagAndProbes("backlog")
	if kind, ok := driver.Classify(err); !ok || kind != driver.KindTransient || !errors.Is(err, errOffsetSnapshotMismatch) {
		t.Fatalf("lagAndProbes = %v (kind=%v ok=%t), want transient snapshot mismatch", err, kind, ok)
	}

	missingSnap := kafkaOffsetSnapshot{
		destinations: []string{"orders"},
		starts:       kadm.ListedOffsets{},
		ends:         kadm.ListedOffsets{"orders": {0: {Offset: 5}}},
	}
	_, _, err = missingSnap.lagAndProbes("backlog")
	if kind, ok := driver.Classify(err); !ok || kind != driver.KindNotFound {
		t.Fatalf("lagAndProbes(missing start) = %v (kind=%v ok=%t), want not_found", err, kind, ok)
	}
}

func kafkaTestBacklogProbes() map[string][]backlogPartitionProbe {
	return map[string][]backlogPartitionProbe{"orders": {{destination: "orders", partition: 0, lag: 1}}}
}

type kafkaTestNewClientHook struct{ created chan struct{} }

func (h kafkaTestNewClientHook) OnNewClient(*kgo.Client) {
	select {
	case h.created <- struct{}{}:
	default:
	}
}

var errKafkaBacklogProbe = errors.New("backlog probe failed")

func kafkaTestFetches(t *testing.T, topic string, partition int32, _ int64, records ...*kgo.Record) kgo.Fetches {
	t.Helper()
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: []kgo.FetchPartition{{Partition: partition, Records: records}}}}}}
}

func kafkaTestFetchError(topic string, partition int32, err error) kgo.Fetches {
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: []kgo.FetchPartition{{Partition: partition, Err: err}}}}}}
}

func kafkaTestRecord(t *testing.T, topic string, partition int32, offset int64, timestamp time.Time, timestampType int8, control bool) *kgo.Record {
	t.Helper()
	attrs := int16(timestampType << 3)
	if control {
		attrs |= 1 << 5
	}
	wireRec := kmsg.Record{Value: []byte("value")}
	wireRec.Length = int32(len(wireRec.AppendTo(nil)[1:])) //nolint:gosec // bounded fixture record
	batch := kmsg.RecordBatch{
		FirstOffset: offset, Magic: 2, Attributes: attrs,
		FirstTimestamp: timestamp.UnixMilli(), MaxTimestamp: timestamp.UnixMilli(),
		ProducerID: -1, ProducerEpoch: -1, FirstSequence: -1, NumRecords: 1, Records: wireRec.AppendTo(nil),
	}
	raw := batch.AppendTo(nil)
	binary.BigEndian.PutUint32(raw[8:], uint32(len(raw)-12)) //nolint:gosec // bounded fixture batch
	binary.BigEndian.PutUint32(raw[17:], crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli)))
	fp, _ := kgo.ProcessFetchPartition(
		kgo.ProcessFetchPartitionOpts{KeepControlRecords: true, Offset: offset, Topic: topic, Partition: partition},
		&kmsg.FetchResponseTopicPartition{Partition: partition, HighWatermark: offset + 1, RecordBatches: raw},
		kgo.DefaultDecompressor(), nil,
	)
	if fp.Err != nil || len(fp.Records) != 1 {
		t.Fatalf("ProcessFetchPartition err=%v len=%d", fp.Err, len(fp.Records))
	}
	return fp.Records[0]
}
