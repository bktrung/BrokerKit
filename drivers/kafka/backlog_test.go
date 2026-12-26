package kafka

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestKafkaBacklogHeadSelection(t *testing.T) {
	oldest := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	newer := oldest.Add(time.Second)
	orders := backlogPartitionProbe{destination: "orders", lag: 1}
	secondPartition := backlogPartitionProbe{destination: "orders", partition: 1, lag: 1}
	events := backlogPartitionProbe{destination: "events", lag: 1}
	record := func(probe backlogPartitionProbe, at time.Time, timestampType int8) kgo.Fetches {
		return kafkaTestFetches(probe.destination, probe.partition, kafkaTestRecord(t, probe.destination, probe.partition, 0, at, timestampType, false))
	}
	for _, tc := range []struct {
		name       string
		fetches    kgo.Fetches
		probes     []backlogPartitionProbe
		wantAt     time.Time
		wantSource driver.EnqueueSource
		wantKnown  bool
	}{
		{
			"skips below the committed offset, and control records",
			kafkaTestFetches("orders", 0,
				kafkaTestRecord(t, "orders", 0, 4, oldest.Add(-time.Second), 0, false),
				kafkaTestRecord(t, "orders", 0, 5, oldest.Add(-500*time.Millisecond), 0, true),
				kafkaTestRecord(t, "orders", 0, 6, oldest, 0, false)),
			[]backlogPartitionProbe{{destination: "orders", lag: 2, committed: 5}},
			oldest, driver.EnqueueSourceProducer, true,
		},
		{
			"oldest across partitions",
			append(record(orders, newer, 0), record(secondPartition, oldest, 1)...),
			[]backlogPartitionProbe{orders, secondPartition},
			oldest, driver.EnqueueSourceBroker, true,
		},
		{
			"oldest across destinations",
			append(record(orders, newer, 0), record(events, oldest, 1)...),
			[]backlogPartitionProbe{orders, events},
			oldest, driver.EnqueueSourceBroker, true,
		},
		{
			"first entry of a partition wins",
			append(record(orders, oldest, 0), record(orders, newer, 0)...),
			[]backlogPartitionProbe{orders},
			oldest, driver.EnqueueSourceProducer, true,
		},
		{
			"unreadable partition",
			append(record(orders, oldest, 0), kafkaTestFetchError("orders", 1, errKafkaBacklogProbe)...),
			[]backlogPartitionProbe{orders, secondPartition},
			time.Time{},
			driver.EnqueueSourceUnknown, false,
		},
		{"no lag", nil, []backlogPartitionProbe{{destination: "orders"}}, time.Time{}, driver.EnqueueSourceUnknown, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at, source, known := selectKafkaBacklogHead(indexBacklogFetches(tc.fetches), tc.probes)
			require.Equal(t, tc.wantKnown, known)
			require.True(t, at.Equal(tc.wantAt), "head at %v, want %v", at, tc.wantAt)
			require.Equal(t, tc.wantSource, source)
		})
	}
}

func TestKafkaOffsetSnapshotLagAndProbes(t *testing.T) {
	offsets := func(partitions ...int64) kadm.ListedOffsets {
		listed := make(map[int32]kadm.ListedOffset)
		for partition, offset := range partitions {
			listed[int32(partition)] = kadm.ListedOffset{Offset: offset}
		}
		return kadm.ListedOffsets{"orders": listed}
	}
	// The group committed offset 10.
	read := func(starts, ends kadm.ListedOffsets) (int64, []backlogPartitionProbe, error) {
		lag, probes, err := kafkaOffsetSnapshot{
			destinations: []string{"orders"}, starts: starts, ends: ends,
			committed: kadm.OffsetResponses{"orders": {0: {Offset: kadm.Offset{At: 10}}}},
		}.lagAndProbes("backlog")
		return lag["orders"], probes["orders"], err
	}
	t.Run("the next records are gone", func(t *testing.T) {
		lag, probes, err := read(offsets(100), offsets(110))
		require.NoError(t, err)
		require.EqualValues(t, 10, lag)
		require.Equal(t, []backlogPartitionProbe{{destination: "orders", lag: 10, committed: 100}}, probes)
	})
	t.Run("every record is gone", func(t *testing.T) {
		lag, probes, err := read(offsets(110), offsets(110))
		require.NoError(t, err)
		require.Zero(t, lag)
		require.Empty(t, probes)
	})
	t.Run("a partition was added between the two reads", func(t *testing.T) {
		_, _, err := read(offsets(0), offsets(5, 3))
		require.ErrorIs(t, err, errOffsetSnapshotMismatch)
		requireKind(t, driver.KindTransient, err)
	})
	t.Run("no start offsets", func(t *testing.T) {
		_, _, err := read(nil, offsets(5))
		requireKind(t, driver.KindNotFound, err)
	})
}

func TestPollKafkaBacklogErrorHandling(t *testing.T) {
	t.Run("stops on partition error", func(t *testing.T) {
		poller := &kafkaBacklogPoller{batches: []kgo.Fetches{kafkaTestFetchError("orders", 1, errKafkaBacklogProbe), nil}}
		fetches := pollKafkaBacklog(context.Background(), poller, map[partitionKey]struct{}{{destination: "orders", partition: 1}: {}})
		require.Equal(t, 1, poller.polls)
		_, _, known := selectKafkaBacklogHead(indexBacklogFetches(fetches), []backlogPartitionProbe{{destination: "orders", partition: 1, lag: 1}})
		require.False(t, known)
	})
	t.Run("isolates error across destinations", func(t *testing.T) {
		at := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
		poller := &kafkaBacklogPoller{batches: []kgo.Fetches{
			kafkaTestFetchError("bad", 0, errKafkaBacklogProbe),
			kafkaTestFetches("healthy", 0, kafkaTestRecord(t, "healthy", 0, 0, at, 0, false)),
		}}
		index := indexBacklogFetches(pollKafkaBacklog(context.Background(), poller, map[partitionKey]struct{}{
			{destination: "bad"}: {}, {destination: "healthy"}: {},
		}))
		require.Equal(t, 2, poller.polls)
		_, _, known := selectKafkaBacklogHead(index, []backlogPartitionProbe{{destination: "bad", lag: 1}})
		require.False(t, known)
		head, _, known := selectKafkaBacklogHead(index, []backlogPartitionProbe{{destination: "healthy", lag: 1}})
		require.True(t, known)
		require.True(t, head.Equal(at), "head at %v", head)
	})
	t.Run("nil conn", func(t *testing.T) {
		_, err := (&consumer{}).readKafkaOffsetSnapshot(context.Background(), "backlog")
		requireKind(t, driver.KindFatal, err)
	})
	t.Run("invalid client options", func(t *testing.T) {
		c := newBacklogConsumer(t, kgo.ConsumerGroup("a group cannot read chosen partitions"))
		_, err := c.probeBacklog(context.Background(), kafkaTestBacklogProbes())
		requireKind(t, driver.KindFatal, err)
	})
	timed(t, "bounds missing topic retry", func(t *testing.T) {
		const limit = 120 * time.Millisecond
		within(t, limit, func() {
			_, err := listKafkaOffsetsWithTimeout(context.Background(), clock.NewReal(), limit, func(context.Context) (kadm.ListedOffsets, error) {
				return nil, kerr.UnknownTopicOrPartition
			})
			require.ErrorIs(t, err, kerr.UnknownTopicOrPartition)
		})
	})
}

// newBacklogConsumer returns a consumer that has only what a backlog probe needs.
func newBacklogConsumer(t *testing.T, opts ...kgo.Opt) *consumer {
	c := &consumer{
		conn:              &conn{clientOpts: append(opts, noDialKafkaOption())},
		pollCtx:           t.Context(),
		backlogProbeToken: make(chan struct{}, 1),
	}
	t.Cleanup(c.closeBacklogClient)
	return c
}

func TestKafkaBacklogProbeOwnership(t *testing.T) {
	// A read whose context ends must not wait for the probe that owns the client. That owner may
	// be stuck on an unreachable partition for much longer than the caller allows.
	timed(t, "gives up while held", func(t *testing.T) {
		c := newBacklogConsumer(t)
		c.backlogProbeToken <- struct{}{}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		within(t, time.Second, func() {
			fetches, err := c.probeBacklog(ctx, kafkaTestBacklogProbes())
			require.NoError(t, err)
			require.Nil(t, fetches)
		})
		require.Nil(t, c.backlogClient)
		<-c.backlogProbeToken
	})
	t.Run("returns token when already canceled", func(t *testing.T) {
		c := newBacklogConsumer(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		// The token is free and the context has ended, so select picks a branch at random. The
		// loop covers the branch that takes the token, which must give it back without probing.
		for range 50 {
			fetches, err := c.probeBacklog(ctx, kafkaTestBacklogProbes())
			require.NoError(t, err)
			require.Nil(t, fetches)
			require.Nil(t, c.backlogClient)
			require.Empty(t, c.backlogProbeToken, "token not returned")
		}
	})
	timed(t, "holds the token while it polls", func(t *testing.T) {
		c := newBacklogConsumer(t)
		ctx, cancel := context.WithCancel(context.Background())
		probed := inBackground(func() error { _, err := c.probeBacklog(ctx, kafkaTestBacklogProbes()); return err })
		requireBlocked(t, probed)
		require.Len(t, c.backlogProbeToken, 1)
		cancel()
		require.NoError(t, <-probed)
		require.Empty(t, c.backlogProbeToken)
		require.NotNil(t, c.backlogClient)
		c.closeBacklogClient()
		require.Nil(t, c.backlogClient)
		require.Nil(t, c.backlogPartitions)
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
	firstAt := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	batches := make([]kgo.Fetches, 100)
	for i := range batches {
		batches[i] = append(
			kafkaTestFetches("orders", 0, kafkaTestRecord(t, "orders", 0, int64(i), firstAt.Add(time.Duration(i)*time.Second), 0, false)),
			kafkaTestFetches("unwanted", 0, kafkaTestRecord(t, "unwanted", 0, int64(i), firstAt, 0, false))...,
		)
	}
	poller := &kafkaBacklogPoller{batches: batches}
	fetches := pollKafkaBacklog(context.Background(), poller, map[partitionKey]struct{}{
		{destination: "orders"}:               {},
		{destination: "orders", partition: 1}: {},
	})
	require.Equal(t, 101, poller.polls)
	var retained []string
	for _, fetch := range fetches {
		for _, topic := range fetch.Topics {
			for _, partition := range topic.Partitions {
				retained = append(retained, fmt.Sprint(topic.Topic, "/", partition.Partition))
			}
		}
	}
	require.Equal(t, []string{"orders/0"}, retained)
	at, source, known := selectKafkaBacklogHead(indexBacklogFetches(fetches), []backlogPartitionProbe{{destination: "orders", lag: 1}})
	require.True(t, known)
	require.True(t, at.Equal(firstAt), "head at %v", at)
	require.Equal(t, driver.EnqueueSourceProducer, source)
	require.Equal(t, []map[string][]int32{{"orders": {0}}}, poller.removed)
}

func kafkaTestBacklogProbes() map[string][]backlogPartitionProbe {
	return map[string][]backlogPartitionProbe{"orders": {{destination: "orders", partition: 0, lag: 1}}}
}

var errKafkaBacklogProbe = errors.New("backlog probe failed")

func kafkaTestFetches(topic string, partition int32, records ...*kgo.Record) kgo.Fetches {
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
