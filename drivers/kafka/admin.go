package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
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

// Purge advances every partition's low watermark to its current end offset
// and returns the number of records removed. The destination remains present.
func (a *admin) Purge(ctx context.Context, destination string) (int64, error) {
	release, err := a.admission(ctx, "purge")
	if err != nil {
		return 0, err
	}
	release()
	if err := a.conn.acquireMaintenance(ctx); err != nil {
		return 0, classify("purge", driver.KindTransient, err)
	}
	defer a.conn.releaseMaintenance()
	release, err = a.admission(ctx, "purge")
	if err != nil {
		return 0, err
	}
	defer release()
	starts, ends, err := a.listTopicOffsets(ctx, "purge", destination)
	if err != nil {
		if errors.Is(err, kerr.UnknownTopicOrPartition) {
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
			if errors.Is(end.Err, kerr.UnknownTopicOrPartition) {
				return 0, missingPurgeDestinationError(destination, end.Err)
			}
			return 0, classifyAdminError("purge", end.Err)
		}
		start, ok := startPartitions[partition]
		if !ok {
			return 0, classify("purge", driver.KindFatal, fmt.Errorf("kafka: start offset missing for %s[%d]", destination, partition))
		}
		if start.Err != nil {
			if errors.Is(start.Err, kerr.UnknownTopicOrPartition) {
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
	release, err := a.admission(ctx, "prune")
	if err != nil {
		return nil, err
	}
	release()
	if err := a.conn.acquireMaintenance(ctx); err != nil {
		return nil, classify("prune", driver.KindTransient, err)
	}
	defer a.conn.releaseMaintenance()
	release, err = a.admission(ctx, "prune")
	if err != nil {
		return nil, err
	}
	defer release()
	results := make([]driver.PruneResult, 0, len(names))
	deleted := make([]string, 0, len(names))
	recordRefusal := func(name, reason string) {
		if reason == "destination does not exist" {
			a.clearDestinationDelay(name)
		}
		results = append(results, driver.PruneResult{Name: name, Reason: reason})
	}
	for _, name := range names {
		reason, err := a.pruneGuard(ctx, name)
		if err != nil {
			return nil, err
		}
		if reason != "" {
			recordRefusal(name, reason)
			continue
		}

		// Kafka has no conditional delete. A consumer can attach after the
		// guard and before DeleteTopics, so this check-then-delete window can
		// still destroy a newly attached destination; the port has no atomic
		// compare-and-delete operation with which to close it.
		responses, err := a.client.DeleteTopics(ctx, name)
		if err != nil {
			return nil, classifyAdminError("prune", err)
		}
		response, ok := responses[name]
		if !ok {
			return nil, classify("prune", driver.KindFatal, fmt.Errorf("kafka: delete topic response missing %q", name))
		}
		if response.Err != nil {
			if errors.Is(response.Err, kerr.UnknownTopicOrPartition) {
				recordRefusal(name, "destination does not exist")
				continue
			}
			return nil, classifyAdminError("prune", response.Err)
		}
		a.clearDestinationDelay(name)
		deleted = append(deleted, name)
		results = append(results, driver.PruneResult{Name: name, Deleted: true})
	}
	if err := a.waitForTopicState(ctx, "prune", deleted, topicMustBeAbsent); err != nil {
		return nil, err
	}
	return results, nil
}

func (a *admin) pruneGuard(ctx context.Context, name string) (string, error) {
	starts, ends, err := a.listTopicOffsets(ctx, "prune", name)
	if err != nil {
		return "", err
	}
	depth, present, err := topicDepth(name, starts, ends)
	if err != nil {
		return "", classifyAdminError("prune", err)
	}
	if !present {
		return "destination does not exist", nil
	}
	if depth != 0 {
		return fmt.Sprintf("destination holds %d records", depth), nil
	}
	if a.conn != nil {
		a.conn.mu.RLock()
		for csm := range a.conn.consumers {
			if slices.Contains(csm.destinations, name) {
				a.conn.mu.RUnlock()
				return "consumer attached", nil
			}
		}
		a.conn.mu.RUnlock()
	}

	groups, err := a.client.ListGroups(ctx)
	if err != nil {
		return "", classifyAdminError("prune", err)
	}
	if len(groups) == 0 {
		return "", nil
	}
	described, err := a.client.DescribeGroups(ctx, groups.Groups()...)
	if err != nil {
		return "", classifyAdminError("prune", err)
	}
	for _, group := range described {
		if group.Err != nil && !errors.Is(group.Err, kerr.GroupIDNotFound) {
			return "", classifyAdminError("prune", group.Err)
		}
		for _, member := range group.Members {
			if joinConsumer, ok := member.Join.AsConsumer(); ok {
				if slices.Contains(joinConsumer.Topics, name) {
					return "consumer attached", nil
				}
			}
			if assignConsumer, ok := member.Assigned.AsConsumer(); ok {
				for _, t := range assignConsumer.Topics {
					if t.Topic == name {
						return "consumer attached", nil
					}
				}
			}
		}
	}
	return "", nil
}

// EnsureTopology applies the requested topology policy and returns a topology
// diff. Kafka uses topics as destinations and does not create exchanges or
// bindings; routing uses fanout at consume time. The driver does not advertise
// native dead-letter queue or delay support. Retry and dead-letter topics are
// created with cleanup.policy=delete; declaration and verification refuse those
// roles when their effective policy includes compact. Existing topic settings
// are never changed. Under TopologyNone, it makes no broker request.
func (a *admin) EnsureTopology(ctx context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	release, err := a.admission(ctx, "ensure_topology")
	if err != nil {
		return driver.TopologyDiff{}, err
	}
	defer release()
	diff, err := a.ensureTopology(ctx, spec)
	if err != nil {
		return diff, err
	}
	a.recordDestinationDelays(spec.Destinations)
	return diff, nil
}

func (a *admin) recordDestinationDelays(destinations []driver.DestinationSpec) {
	if a.conn == nil {
		return
	}
	a.conn.mu.Lock()
	defer a.conn.mu.Unlock()
	// The instant is read under the lock, not before it, because the history is
	// read as ordered: two EnsureTopology calls that interleave would otherwise
	// append their declarations in the order they took the clock rather than the
	// order they appended, and a reader walks the history forward and stops at
	// the first declaration later than the record it is asked about.
	now := clock.NewReal().Now()
	for _, destination := range destinations {
		history := a.conn.delays[destination.Name]
		if len(history) > 0 && history[len(history)-1].delay == destination.Delay {
			continue
		}
		a.conn.delays[destination.Name] = append(history, delayDeclaration{at: now, delay: destination.Delay})
	}
}

func (a *admin) clearDestinationDelay(destination string) {
	if a.conn == nil {
		return
	}
	a.conn.mu.Lock()
	defer a.conn.mu.Unlock()
	delete(a.conn.delays, destination)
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

func (a *admin) createTopic(ctx context.Context, topic kafkaTopicSpec) (kadm.CreateTopicResponse, error) {
	var configs map[string]*string
	if requiresDeletePolicy(topic.kind) {
		configs = map[string]*string{"cleanup.policy": new("delete")}
	}
	responses, err := a.client.CreateTopics(ctx, topic.partitions, topic.replicationFactor, configs, topic.name)
	if err != nil {
		return kadm.CreateTopicResponse{}, classifyAdminError("ensure_topology", err)
	}
	response, ok := responses[topic.name]
	if !ok {
		return kadm.CreateTopicResponse{}, classify("ensure_topology", driver.KindFatal, fmt.Errorf("kafka: create topic response missing %q", topic.name))
	}
	return response, nil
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
