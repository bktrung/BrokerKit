package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

var _ driver.BacklogReader = (*consumer)(nil)

type kafkaOffsetSnapshot struct {
	destinations []string
	starts       kadm.ListedOffsets
	ends         kadm.ListedOffsets
	committed    kadm.OffsetResponses
}

type backlogPartitionProbe struct {
	destination string
	partition   int32
	lag         int64
	committed   int64
}

const backlogOffsetLookupTimeout = 500 * time.Millisecond

func (c *consumer) readKafkaOffsetSnapshot(ctx context.Context, operation string) (kafkaOffsetSnapshot, error) {
	if c.conn == nil || c.conn.client == nil {
		return kafkaOffsetSnapshot{}, classify(operation, driver.KindFatal, errors.New("kafka: consumer has no connection"))
	}
	if err := c.conn.admissionError(operation); err != nil {
		return kafkaOffsetSnapshot{}, err
	}
	c.mu.Lock()
	destinations := append([]string(nil), c.destinations...)
	group := c.group
	c.mu.Unlock()

	adm := kadm.NewClient(c.conn.client)
	starts, err := listKafkaOffsetsWithTimeout(ctx, c.clock, backlogOffsetLookupTimeout, func(listCtx context.Context) (kadm.ListedOffsets, error) {
		return adm.ListStartOffsets(listCtx, destinations...)
	})
	if err != nil {
		return kafkaOffsetSnapshot{}, classifyKafkaOffsetError(operation, err)
	}
	ends, err := listKafkaOffsetsWithTimeout(ctx, c.clock, backlogOffsetLookupTimeout, func(listCtx context.Context) (kadm.ListedOffsets, error) {
		return adm.ListEndOffsets(listCtx, destinations...)
	})
	if err != nil {
		return kafkaOffsetSnapshot{}, classifyKafkaOffsetError(operation, err)
	}
	committed, err := adm.FetchOffsets(ctx, group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return kafkaOffsetSnapshot{}, classify(operation, kafkaErrorKind(err), err)
	}
	return kafkaOffsetSnapshot{destinations: destinations, starts: starts, ends: ends, committed: committed}, nil
}

func (s kafkaOffsetSnapshot) lagAndProbes(operation string) (map[string]int64, map[string][]backlogPartitionProbe, error) {
	lag := make(map[string]int64, len(s.destinations))
	probes := make(map[string][]backlogPartitionProbe, len(s.destinations))
	for _, destination := range s.destinations {
		partitions, ok := s.ends[destination]
		if !ok {
			return nil, nil, classify(operation, driver.KindNotFound, fmt.Errorf("destination %q is missing: %w", destination, driver.ErrDestinationMissing))
		}
		startPartitions := s.starts[destination]
		var total int64
		for partition, end := range partitions {
			start, ok := s.starts.Lookup(destination, partition)
			if !ok {
				if len(startPartitions) > 0 {
					return nil, nil, classify(operation, driver.KindTransient, fmt.Errorf("destination %q partition %d: %w", destination, partition, errOffsetSnapshotMismatch))
				}
				return nil, nil, classify(operation, driver.KindNotFound, fmt.Errorf("destination %q partition %d has no start offset", destination, partition))
			}
			committedOffset := start.Offset
			if response, exists := s.committed.Lookup(destination, partition); exists {
				if response.Err != nil {
					return nil, nil, classifyKafkaOffsetError(operation, response.Err)
				}
				if response.At >= 0 {
					committedOffset = response.At
				}
			}
			committedOffset = max(committedOffset, start.Offset)
			if delta := end.Offset - committedOffset; delta > 0 {
				total += delta
				probes[destination] = append(probes[destination], backlogPartitionProbe{
					destination: destination,
					partition:   partition,
					lag:         delta,
					committed:   committedOffset,
				})
			}
		}
		lag[destination] = total
	}
	return lag, probes, nil
}

// indexBacklogFetches keeps the first entry per partition across fetches.
func indexBacklogFetches(fetches kgo.Fetches) map[partitionKey]*kgo.FetchPartition {
	if len(fetches) == 0 {
		return nil
	}
	index := make(map[partitionKey]*kgo.FetchPartition)
	for i := range fetches {
		for j := range fetches[i].Topics {
			topic := &fetches[i].Topics[j]
			for k := range topic.Partitions {
				fp := &topic.Partitions[k]
				key := partitionKey{destination: topic.Topic, partition: fp.Partition}
				if _, exists := index[key]; !exists {
					index[key] = fp
				}
			}
		}
	}
	return index
}

func selectKafkaBacklogHead(index map[partitionKey]*kgo.FetchPartition, partitions []backlogPartitionProbe) (time.Time, driver.EnqueueSource, bool) {
	var (
		head       time.Time
		headSource driver.EnqueueSource
		found      bool
	)
	for _, probe := range partitions {
		if probe.lag == 0 {
			continue
		}
		fp, ok := index[partitionKey{destination: probe.destination, partition: probe.partition}]
		if !ok || fp.Err != nil {
			return time.Time{}, driver.EnqueueSourceUnknown, false
		}
		var record *kgo.Record
		for _, r := range fp.Records {
			if r.Offset >= probe.committed && !r.Attrs.IsControl() {
				record = r
				break
			}
		}
		if record == nil {
			return time.Time{}, driver.EnqueueSourceUnknown, false
		}
		enqueuedAt, source := kafkaEnqueueFields(record.Timestamp, record.Attrs.TimestampType())
		if enqueuedAt.IsZero() {
			return time.Time{}, driver.EnqueueSourceUnknown, false
		}
		if !found || enqueuedAt.Before(head) {
			head, headSource, found = enqueuedAt, source, true
		}
	}
	return head, headSource, found
}

// Backlog returns lag and, when available, the enqueue time of the oldest unread record per subscribed topic.
func (c *consumer) Backlog(ctx context.Context) (map[string]driver.BacklogSample, error) {
	if err := ctx.Err(); err != nil {
		return nil, classify("backlog", driver.KindTransient, err)
	}
	if !c.effectiveCapabilities().LagQueryable {
		return nil, classify("backlog", driver.KindFatal, driver.ErrUnsupported)
	}
	snapshot, err := c.readKafkaOffsetSnapshot(ctx, "backlog")
	if err != nil {
		return nil, err
	}
	lag, probes, err := snapshot.lagAndProbes("backlog")
	if err != nil {
		return nil, err
	}
	fetches, err := c.probeBacklog(ctx, probes)
	if err != nil {
		return nil, err
	}
	index := indexBacklogFetches(fetches)
	out := make(map[string]driver.BacklogSample, len(lag))
	for _, destination := range snapshot.destinations {
		sample := driver.BacklogSample{Lag: lag[destination]}
		if sample.Lag > 0 {
			sample.HeadEnqueuedAt, sample.HeadSource, _ = selectKafkaBacklogHead(index, probes[destination])
		}
		out[destination] = sample
	}
	return out, nil
}

func (c *consumer) probeBacklog(ctx context.Context, probes map[string][]backlogPartitionProbe) (kgo.Fetches, error) {
	partitions := make(map[string]map[int32]kgo.Offset)
	wanted := make(map[partitionKey]struct{})
	for destination, destinationProbes := range probes {
		for _, probe := range destinationProbes {
			if partitions[destination] == nil {
				partitions[destination] = make(map[int32]kgo.Offset)
			}
			partitions[destination][probe.partition] = kgo.NewOffset().At(probe.committed)
			wanted[partitionKey{destination: destination, partition: probe.partition}] = struct{}{}
		}
	}
	if len(partitions) == 0 {
		return nil, nil
	}
	probeCtx, cancelProbe := context.WithCancel(ctx)
	stopOnConsumerClose := context.AfterFunc(c.pollCtx, cancelProbe) //nolint:contextcheck // consumer-owned context interrupts probes on teardown
	defer func() {
		stopOnConsumerClose()
		cancelProbe()
	}()

	select {
	// The token gives one probe at a time the shared backlog client. It is a channel and not a
	// mutex so a sampler with a deadline can give up waiting.
	case c.backlogProbeToken <- struct{}{}:
	case <-probeCtx.Done():
		return nil, nil
	}
	defer func() { <-c.backlogProbeToken }()
	// select picks at random when the token and the context are ready together. Recheck, so a
	// caller that has given up never starts a probe.
	if probeCtx.Err() != nil {
		return nil, nil
	}
	c.mu.Lock()
	stopped := c.stopped
	c.mu.Unlock()
	if stopped {
		return nil, nil
	}

	c.backlogMu.Lock()
	if c.backlogClient == nil {
		opts := append([]kgo.Opt(nil), c.conn.clientOpts...)
		opts = append(opts, kgo.ConsumePartitions(partitions), kgo.KeepControlRecords(), kgo.MaxConcurrentFetches(0))
		client, err := kgo.NewClient(opts...)
		if err != nil {
			c.backlogMu.Unlock()
			return nil, classify("backlog", driver.KindFatal, err)
		}
		c.backlogClient = client
	} else {
		c.backlogClient.RemoveConsumePartitions(c.backlogPartitions)
		c.backlogClient.AddConsumePartitions(partitions)
	}
	c.backlogPartitions = make(map[string][]int32, len(partitions))
	for destination, destinationPartitions := range partitions {
		for partition := range destinationPartitions {
			c.backlogPartitions[destination] = append(c.backlogPartitions[destination], partition)
		}
	}
	client := c.backlogClient
	c.backlogMu.Unlock()

	return pollKafkaBacklog(probeCtx, client, wanted), nil
}

type kafkaBacklogFetcher interface {
	PollFetches(context.Context) kgo.Fetches
}

type kafkaBacklogPartitionRemover interface {
	RemoveConsumePartitions(map[string][]int32)
}

func pollKafkaBacklog(ctx context.Context, client kafkaBacklogFetcher, wanted map[partitionKey]struct{}) kgo.Fetches {
	var fetches kgo.Fetches
	seen := make(map[partitionKey]struct{}, len(wanted))
	remover, canRemove := client.(kafkaBacklogPartitionRemover)
	for len(seen) < len(wanted) && ctx.Err() == nil {
		batch := client.PollFetches(ctx)
		if len(batch) == 0 {
			break
		}
		prevSeen := len(seen)
		var toRemove map[string][]int32
		for i := range batch {
			var keptTopics []kgo.FetchTopic
			for j := range batch[i].Topics {
				topic := &batch[i].Topics[j]
				var keptPartitions []kgo.FetchPartition
				for k := range topic.Partitions {
					fp := topic.Partitions[k]
					key := partitionKey{destination: topic.Topic, partition: fp.Partition}
					if _, ok := wanted[key]; !ok {
						continue
					}
					if _, alreadySeen := seen[key]; alreadySeen {
						continue
					}
					seen[key] = struct{}{}
					keptPartitions = append(keptPartitions, fp)
					if canRemove {
						if toRemove == nil {
							toRemove = make(map[string][]int32)
						}
						toRemove[topic.Topic] = append(toRemove[topic.Topic], fp.Partition)
					}
				}
				if len(keptPartitions) > 0 {
					keptTopics = append(keptTopics, kgo.FetchTopic{
						Topic:      topic.Topic,
						Partitions: keptPartitions,
					})
				}
			}
			if len(keptTopics) > 0 {
				fetches = append(fetches, kgo.Fetch{Topics: keptTopics})
			}
		}
		if canRemove && len(toRemove) > 0 {
			remover.RemoveConsumePartitions(toRemove)
		}
		hasUnscopedError := false
		for _, fetchErr := range batch.Errors() {
			if fetchErr.Topic == "" {
				hasUnscopedError = true
				break
			}
			if _, ok := wanted[partitionKey{destination: fetchErr.Topic, partition: fetchErr.Partition}]; !ok {
				hasUnscopedError = true
				break
			}
		}
		// A partition that keeps failing makes every poll return non-empty, so polling on after
		// an error without progress could loop forever.
		if hasUnscopedError || (len(seen) == prevSeen && len(batch.Errors()) != 0) {
			break
		}
	}
	return fetches
}

func (c *consumer) closeBacklogClient() {
	if token := c.backlogProbeToken; token != nil {
		// This send needs no context: Stop and Release cancel pollCtx before teardown, which
		// ends any active probe and makes it return the token.
		token <- struct{}{}
		defer func() { <-token }()
	}
	c.backlogMu.Lock()
	client := c.backlogClient
	c.backlogClient = nil
	c.backlogPartitions = nil
	c.backlogMu.Unlock()
	if client != nil {
		client.Close()
	}
}
