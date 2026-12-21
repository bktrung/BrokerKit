package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/bktrung/brokerkit/driver"
)

type admin struct {
	client *kadm.Client
	conn   *conn
}

var (
	_ driver.Admin       = (*admin)(nil)
	_ driver.Maintenance = (*admin)(nil)
)

func (a *admin) admission(ctx context.Context, operation string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, classify(operation, driver.KindTransient, err)
	}
	if a.conn == nil {
		return func() {}, nil
	}
	if err := a.conn.acquireLifecycle(ctx); err != nil {
		return nil, classify(operation, driver.KindTransient, err)
	}
	if err := a.conn.admissionError(operation); err != nil {
		a.conn.releaseLifecycle()
		return nil, err
	}
	return a.conn.releaseLifecycle, nil
}

func missingPurgeDestinationError(destination string, cause error) error {
	if cause == nil {
		cause = driver.ErrDestinationMissing
	} else {
		cause = errors.Join(driver.ErrDestinationMissing, cause)
	}
	return classify("purge", driver.KindNotFound, fmt.Errorf("destination %q is missing: %w", destination, cause))
}

func (a *admin) beginMaintenance(ctx context.Context, operation string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, classify(operation, driver.KindTransient, err)
	}
	if a.conn != nil {
		if err := a.conn.acquireMaintenance(ctx); err != nil {
			return nil, classify(operation, driver.KindTransient, err)
		}
	}
	release, err := a.admission(ctx, operation)
	if err != nil {
		if a.conn != nil {
			a.conn.releaseMaintenance()
		}
		return nil, err
	}
	return func() {
		release()
		if a.conn != nil {
			a.conn.releaseMaintenance()
		}
	}, nil
}

// Purge advances every partition's low watermark to its current end offset
// and returns the number of records removed. The destination remains present.
func (a *admin) Purge(ctx context.Context, destination string) (int64, error) {
	release, err := a.beginMaintenance(ctx, "purge")
	if err != nil {
		return 0, err
	}
	defer release()
	starts, ends, err := a.listTopicOffsets(ctx, "purge", destination)
	if err != nil {
		if errors.Is(err, kerr.UnknownTopicOrPartition) || errors.Is(err, kerr.UnknownTopicID) {
			return 0, missingPurgeDestinationError(destination, err)
		}
		return 0, err
	}
	startPartitions, ok := starts[destination]
	if !ok {
		return 0, missingPurgeDestinationError(destination, nil)
	}
	endPartitions, ok := ends[destination]
	if !ok {
		return 0, missingPurgeDestinationError(destination, nil)
	}

	offsets := make(kadm.Offsets)
	for partition, end := range endPartitions {
		if end.Err != nil {
			if errors.Is(end.Err, kerr.UnknownTopicOrPartition) || errors.Is(end.Err, kerr.UnknownTopicID) {
				return 0, missingPurgeDestinationError(destination, end.Err)
			}
			return 0, classifyAdminError("purge", end.Err)
		}
		start, ok := startPartitions[partition]
		if !ok {
			return 0, classify("purge", driver.KindFatal, fmt.Errorf("kafka: start offset missing for %s[%d]", destination, partition))
		}
		if start.Err != nil {
			if errors.Is(start.Err, kerr.UnknownTopicOrPartition) || errors.Is(start.Err, kerr.UnknownTopicID) {
				return 0, missingPurgeDestinationError(destination, start.Err)
			}
			return 0, classifyAdminError("purge", start.Err)
		}
		offsets.AddOffset(destination, partition, end.Offset, end.LeaderEpoch)
	}

	responses, err := a.client.DeleteRecords(ctx, offsets)
	if err != nil {
		return 0, classifyAdminError("purge", err)
	}
	var removed int64
	for partition := range endPartitions {
		response, ok := responses.Lookup(destination, partition)
		if !ok {
			return 0, classify("purge", driver.KindFatal, fmt.Errorf("kafka: delete records response missing for %s[%d]", destination, partition))
		}
		if response.Err != nil {
			return 0, classifyAdminError("purge", response.Err)
		}
		removed += response.LowWatermark - startPartitions[partition].Offset
	}
	return removed, nil
}

// Prune deletes empty, unattached destinations and reports a reason for each
// destination that is missing, non-empty, or still assigned to a consumer.
func (a *admin) Prune(ctx context.Context, names []string) ([]driver.PruneResult, error) {
	release, err := a.beginMaintenance(ctx, "prune")
	if err != nil {
		return nil, err
	}
	defer release()
	results := make([]driver.PruneResult, len(names))
	if len(names) == 0 {
		return results, nil
	}

	uniqueNames := uniqueStrings(names)
	localAttached := a.localAttachedTopics()
	candidates := make([]int, 0, len(names))
	for attempt := range 2 {
		starts, ends, err := a.listTopicOffsets(ctx, "prune", uniqueNames...)
		if err != nil {
			return nil, err
		}
		clear(results)
		candidates = candidates[:0]
		retry := false
		for i, name := range names {
			depth, present, depthErr := topicDepth(name, starts, ends)
			if depthErr != nil {
				if attempt == 0 && errors.Is(depthErr, errOffsetSnapshotMismatch) {
					retry = true
					break
				}
				return nil, classifyAdminError("prune", depthErr)
			}
			if !present {
				results[i] = driver.PruneResult{Name: name, Reason: "destination does not exist"}
				continue
			}
			if depth != 0 {
				results[i] = driver.PruneResult{Name: name, Reason: fmt.Sprintf("destination holds %d records", depth)}
				continue
			}
			if _, attached := localAttached[name]; attached {
				results[i] = driver.PruneResult{Name: name, Reason: "consumer attached"}
				continue
			}
			candidates = append(candidates, i)
		}
		if !retry {
			break
		}
	}
	if len(candidates) == 0 {
		return results, nil
	}

	groupAttached, err := a.attachedGroupTopics(ctx)
	if err != nil {
		return nil, err
	}
	toDelete := make([]string, 0, len(candidates))
	deleteIndices := make([]int, 0, len(candidates))
	queuedDelete := make(map[string]struct{}, len(candidates))
	for _, idx := range candidates {
		name := names[idx]
		if _, attached := groupAttached[name]; attached {
			results[idx] = driver.PruneResult{Name: name, Reason: "consumer attached"}
			continue
		}
		if _, dup := queuedDelete[name]; dup {
			results[idx] = driver.PruneResult{Name: name, Reason: "destination does not exist"}
			continue
		}
		queuedDelete[name] = struct{}{}
		toDelete = append(toDelete, name)
		deleteIndices = append(deleteIndices, idx)
	}
	if len(toDelete) == 0 {
		return results, nil
	}

	// Kafka has no conditional delete; a consumer could attach between check and delete.
	responses, err := a.client.DeleteTopics(ctx, toDelete...)
	if err != nil {
		return nil, classifyAdminError("prune", err)
	}
	deleted := make([]string, 0, len(toDelete))
	for _, idx := range deleteIndices {
		name := names[idx]
		response, ok := responses[name]
		if !ok {
			return nil, classify("prune", driver.KindFatal, fmt.Errorf("kafka: delete topic response missing %q", name))
		}
		if response.Err != nil {
			if errors.Is(response.Err, kerr.UnknownTopicOrPartition) || errors.Is(response.Err, kerr.UnknownTopicID) {
				results[idx] = driver.PruneResult{Name: name, Reason: "destination does not exist"}
				continue
			}
			return nil, classifyAdminError("prune", response.Err)
		}
		deleted = append(deleted, name)
		results[idx] = driver.PruneResult{Name: name, Deleted: true}
	}
	if err := a.waitForTopicState(ctx, "prune", deleted, topicMustBeAbsent); err != nil {
		return nil, err
	}
	return results, nil
}

func uniqueStrings(names []string) []string {
	seen := make(map[string]struct{}, len(names))
	unique := make([]string, 0, len(names))
	for _, name := range names {
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		unique = append(unique, name)
	}
	return unique
}

func (a *admin) localAttachedTopics() map[string]struct{} {
	if a.conn == nil {
		return nil
	}
	a.conn.mu.RLock()
	defer a.conn.mu.RUnlock()
	if len(a.conn.consumers) == 0 {
		return nil
	}
	attached := make(map[string]struct{})
	for csm := range a.conn.consumers {
		for _, dest := range csm.destinations {
			attached[dest] = struct{}{}
		}
	}
	return attached
}

func (a *admin) attachedGroupTopics(ctx context.Context) (map[string]struct{}, error) {
	groups, err := a.client.ListGroups(ctx)
	if err != nil {
		return nil, classifyAdminError("prune", err)
	}
	if len(groups) == 0 {
		return nil, nil
	}
	described, err := a.client.DescribeGroups(ctx, groups.Groups()...)
	if err != nil {
		return nil, classifyAdminError("prune", err)
	}
	attached := make(map[string]struct{})
	for _, group := range described {
		if group.Err != nil && !errors.Is(group.Err, kerr.GroupIDNotFound) {
			return nil, classifyAdminError("prune", group.Err)
		}
		for _, member := range group.Members {
			if joinConsumer, ok := member.Join.AsConsumer(); ok {
				for _, topic := range joinConsumer.Topics {
					attached[topic] = struct{}{}
				}
			}
			if assignConsumer, ok := member.Assigned.AsConsumer(); ok {
				for _, topic := range assignConsumer.Topics {
					attached[topic.Topic] = struct{}{}
				}
			}
		}
	}
	return attached, nil
}

// EnsureTopology applies the requested topology policy. Retry and DLQ topics
// require cleanup.policy=delete; existing topic settings are never altered.
func (a *admin) EnsureTopology(ctx context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	release, err := a.admission(ctx, "ensure_topology")
	if err != nil {
		return driver.TopologyDiff{}, err
	}
	defer release()
	return a.ensureTopology(ctx, spec)
}

// DescribeTopology returns the current topology state for the requested names.
func (a *admin) DescribeTopology(ctx context.Context, names []string) (driver.TopologyState, error) {
	release, err := a.admission(ctx, "describe_topology")
	if err != nil {
		return driver.TopologyState{}, err
	}
	defer release()
	return a.describeTopology(ctx, names)
}

type createTopicBatchKey struct {
	partitions        int32
	replicationFactor int16
	deletePolicy      bool
}

func (a *admin) createTopics(ctx context.Context, topics []kafkaTopicSpec) (kadm.CreateTopicResponses, error) {
	if len(topics) == 0 {
		return nil, nil
	}
	type topicBatch struct {
		key   createTopicBatchKey
		names []string
	}
	batchIndex := make(map[createTopicBatchKey]int, len(topics))
	batches := make([]topicBatch, 0, len(topics))
	seen := make(map[string]struct{}, len(topics))
	for _, topic := range topics {
		if _, dup := seen[topic.name]; dup {
			continue
		}
		seen[topic.name] = struct{}{}
		key := createTopicBatchKey{
			partitions:        topic.partitions,
			replicationFactor: topic.replicationFactor,
			deletePolicy:      requiresDeletePolicy(topic.kind),
		}
		idx, exists := batchIndex[key]
		if !exists {
			idx = len(batches)
			batchIndex[key] = idx
			batches = append(batches, topicBatch{key: key})
		}
		batches[idx].names = append(batches[idx].names, topic.name)
	}
	results := make(kadm.CreateTopicResponses, len(seen))
	for _, batch := range batches {
		if err := ctx.Err(); err != nil {
			return nil, classify("ensure_topology", driver.KindTransient, err)
		}
		var configs map[string]*string
		if batch.key.deletePolicy {
			configs = map[string]*string{"cleanup.policy": new("delete")}
		}
		responses, err := a.client.CreateTopics(ctx, batch.key.partitions, batch.key.replicationFactor, configs, batch.names...)
		if err != nil {
			return nil, classifyAdminError("ensure_topology", err)
		}
		for _, name := range batch.names {
			response, ok := responses[name]
			if !ok {
				return nil, classify("ensure_topology", driver.KindFatal, fmt.Errorf("kafka: create topic response missing %q", name))
			}
			results[name] = response
		}
	}
	return results, nil
}

func (a *admin) describeTopicConfigs(ctx context.Context, names ...string) (kadm.ResourceConfigs, error) {
	configs, err := a.client.DescribeTopicConfigs(ctx, names...)
	if err != nil {
		return nil, classifyAdminError("ensure_topology", err)
	}
	return configs, nil
}

func (a *admin) listTopics(ctx context.Context, operation string, names ...string) (kadm.TopicDetails, error) {
	topics, err := a.client.ListTopics(kadm.WithAuthorizedOps(ctx), names...)
	if err != nil {
		return nil, classifyAdminError(operation, err)
	}
	return topics, nil
}

// listTopicOffsets must observe topic creation and deletion performed through
// this admin, so both offset lookups bypass cached metadata.
func (a *admin) listTopicOffsets(ctx context.Context, operation string, names ...string) (kadm.ListedOffsets, kadm.ListedOffsets, error) {
	starts, err := a.client.ListStartOffsets(kadm.WithAuthorizedOps(ctx), names...)
	if err != nil {
		return nil, nil, classifyAdminError(operation, err)
	}
	ends, err := a.client.ListEndOffsets(kadm.WithAuthorizedOps(ctx), names...)
	if err != nil {
		return nil, nil, classifyAdminError(operation, err)
	}
	return starts, ends, nil
}

func classifyAdminError(operation string, err error) error {
	if err == nil {
		return nil
	}
	kind := kafkaErrorKind(err)
	switch {
	case errors.Is(err, kerr.UnknownTopicOrPartition), errors.Is(err, kerr.UnknownTopicID):
		kind = driver.KindNotFound
		err = errors.Join(driver.ErrDestinationMissing, err)
	case errors.Is(err, kerr.InvalidTopicException),
		errors.Is(err, kerr.InvalidPartitions),
		errors.Is(err, kerr.InvalidReplicationFactor),
		errors.Is(err, kerr.InvalidConfig),
		errors.Is(err, kerr.TopicDeletionDisabled):
		kind = driver.KindFatal
	}
	return classify(operation, kind, err)
}
