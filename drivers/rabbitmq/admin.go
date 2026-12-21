package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"strings"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

type admin struct {
	conn                  *conn
	pruneBeforeDeleteHook func(string) // test-only seam; nil in production
	exchangeExistsHook    func(context.Context, driver.ExchangeSpec) (bool, error)
	queueExistsHook       func(context.Context, string, bool, amqp.Table) (bool, error)
	declareQueueHook      func(context.Context, string, bool, amqp.Table) error
	bindQueueHook         func(context.Context, driver.BindingSpec) error
}

var (
	_ driver.Admin       = (*admin)(nil)
	_ driver.Maintenance = (*admin)(nil)
)

var errQueueNotPrunable = errors.New("rabbitmq: queue is no longer prunable")

type queuePruneGuardError struct {
	reason string
}

func (e *queuePruneGuardError) Error() string { return e.reason }
func (e *queuePruneGuardError) Unwrap() error { return errQueueNotPrunable }

func (a *admin) admission(ctx context.Context, operation string) error {
	if err := ctx.Err(); err != nil {
		return classify(operation, driver.KindTransient, err)
	}
	a.conn.mu.RLock()
	closed := a.conn.closed || a.conn.closing || a.conn.amqp.IsClosed()
	a.conn.mu.RUnlock()
	if closed {
		return classify(operation, driver.KindTransient, amqp.ErrClosed)
	}
	return nil
}

// EnsureTopology applies the requested topology policy and returns the resulting diff.
func (a *admin) EnsureTopology(ctx context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	if err := a.admission(ctx, "ensure_topology"); err != nil {
		return driver.TopologyDiff{}, err
	}
	return a.ensureTopology(ctx, spec)
}

// DescribeTopology returns the current topology state for the requested names.
func (a *admin) DescribeTopology(ctx context.Context, names []string) (driver.TopologyState, error) {
	if err := a.admission(ctx, "describe_topology"); err != nil {
		return driver.TopologyState{}, err
	}
	ch := adminChannel{admin: a}
	defer ch.close()
	depth := make(map[string]int64, len(names))
	for _, name := range names {
		ready, err := a.inspectQueueOn(ctx, &ch, name)
		if err != nil {
			if isNotFound(err) {
				return driver.TopologyState{}, classify("describe_topology", driver.KindNotFound, errors.Join(driver.ErrDestinationMissing, fmt.Errorf("destination %q is missing", name)))
			}
			return driver.TopologyState{}, classifyAMQP("describe_topology", driver.KindTransient, err)
		}
		depth[name] = ready
		if parkName, isDeferred := a.conn.parkingOf(name); isDeferred {
			parked, parkErr := a.inspectQueueOn(ctx, &ch, parkName)
			if parkErr != nil && !isNotFound(parkErr) {
				return driver.TopologyState{}, classifyAMQP("describe_topology", driver.KindTransient, parkErr)
			}
			depth[name] += parked
		}
	}
	return driver.TopologyState{Depth: depth}, nil
}

// Purge removes messages from a destination and its parking queue, and returns the number removed.
func (a *admin) Purge(ctx context.Context, destination string) (int64, error) {
	if err := a.admission(ctx, "purge"); err != nil {
		return 0, err
	}
	channel, err := a.openChannel(ctx)
	if err != nil {
		return 0, err
	}
	defer channel.Close()
	count, err := channel.QueuePurge(destination, false)
	if err != nil {
		if isNotFound(err) {
			return 0, classify("purge", driver.KindNotFound, errors.Join(driver.ErrDestinationMissing, err))
		}
		return 0, classifyAMQP("purge", driver.KindTransient, err)
	}
	parkName, isDeferred := a.conn.parkingOf(destination)
	if !isDeferred {
		return int64(count), nil
	}
	purged, err := channel.QueuePurge(parkName, false)
	if err != nil {
		// Under TopologyNone the parking queue may not be provisioned yet.
		if isNotFound(err) {
			return int64(count), nil
		}
		return int64(count), classifyAMQP("purge", driver.KindTransient, err)
	}
	return int64(count) + int64(purged), nil
}

// Prune processes each requested name and reports whether it was deleted or why it was retained.
func (a *admin) Prune(ctx context.Context, names []string) ([]driver.PruneResult, error) {
	if err := a.admission(ctx, "prune"); err != nil {
		return nil, err
	}
	queues, err := a.conn.management.listQueues(ctx)
	if err != nil {
		return nil, classifyManagement("prune", err)
	}
	queueSet := make(map[string]struct{}, len(queues))
	for _, queue := range queues {
		queueSet[queue.Name] = struct{}{}
	}
	ch := adminChannel{admin: a}
	defer ch.close()

	results := make([]driver.PruneResult, 0, len(names))
	var (
		exchangeListLoaded bool
		exchanges          []managementExchange
	)
	for _, name := range names {
		result := driver.PruneResult{Name: name}
		if _, exists := queueSet[name]; !exists {
			if !exchangeListLoaded {
				exchanges, err = a.conn.management.listExchanges(ctx)
				if err != nil {
					return nil, classifyManagement("prune", err)
				}
				exchangeListLoaded = true
			}
			if _, exists = findExchange(exchanges, name); !exists {
				result.Reason = "destination does not exist"
				results = append(results, result)
				continue
			}
			if isBuiltInExchange(name) {
				result.Reason = fmt.Sprintf("exchange %q is built-in and cannot be deleted", name)
				results = append(results, result)
				continue
			}
			bindings, bindErr := a.conn.management.listBindings(ctx)
			if bindErr != nil {
				return nil, classifyManagement("prune", bindErr)
			}
			for _, binding := range bindings {
				if binding.Source == name {
					result.Reason = fmt.Sprintf("exchange %q has binding to destination %q", name, binding.Destination)
					break
				}
				if binding.DestinationType == "exchange" && binding.Destination == name {
					result.Reason = fmt.Sprintf("exchange %q has incoming binding from exchange %q", name, binding.Source)
					break
				}
			}
			if result.Reason != "" {
				results = append(results, result)
				continue
			}
			deleted, deleteErr := a.conn.management.deleteExchange(ctx, name)
			if errors.Is(deleteErr, errExchangeInUse) {
				result.Reason = "exchange is in use"
				results = append(results, result)
				continue
			}
			if deleteErr != nil {
				return nil, classifyManagement("prune", deleteErr)
			}
			if !deleted {
				result.Reason = "exchange disappeared before deletion"
			} else {
				result.Deleted = true
			}
			results = append(results, result)
			continue
		}

		parking := existingParkQueuesInSet(queueSet, name)
		if reason, guardErr := a.pruneGuardOn(ctx, &ch, name, parking); guardErr != nil {
			return nil, classifyAMQP("prune", driver.KindTransient, guardErr)
		} else if reason != "" {
			result.Reason = reason
			results = append(results, result)
			continue
		}
		if len(parking) > 0 {
			deletedAll := true
			for _, parkName := range parking {
				if a.pruneBeforeDeleteHook != nil {
					a.pruneBeforeDeleteHook(parkName)
				}
				deleted, deleteErr := a.deleteQueueOn(ctx, &ch, parkName, true)
				if errors.Is(deleteErr, errQueueNotPrunable) {
					result.Reason = pruneDeleteReason(deleteErr, "parking destination is no longer prunable")
					deletedAll = false
					break
				}
				if deleteErr != nil {
					return nil, classifyAMQP("prune", driver.KindTransient, deleteErr)
				}
				delete(queueSet, parkName)
				if !deleted {
					result.Reason = "parking destination disappeared before deletion"
					deletedAll = false
					break
				}
			}
			if !deletedAll {
				results = append(results, result)
				continue
			}
			if reason, guardErr := a.pruneGuardOn(ctx, &ch, name, nil); guardErr != nil {
				return nil, classifyAMQP("prune", driver.KindTransient, guardErr)
			} else if reason != "" {
				result.Reason = reason
				results = append(results, result)
				continue
			}
		}
		if a.pruneBeforeDeleteHook != nil {
			a.pruneBeforeDeleteHook(name)
		}
		deleted, deleteErr := a.deleteQueueOn(ctx, &ch, name, false)
		if errors.Is(deleteErr, errQueueNotPrunable) {
			result.Reason = pruneDeleteReason(deleteErr, "destination is no longer prunable")
			results = append(results, result)
			continue
		}
		if deleteErr != nil {
			return nil, classifyAMQP("prune", driver.KindTransient, deleteErr)
		}
		delete(queueSet, name)
		if !deleted {
			result.Reason = "destination disappeared before deletion"
		} else {
			result.Deleted = true
		}
		results = append(results, result)
	}
	return results, nil
}

func findExchange(exchanges []managementExchange, name string) (managementExchange, bool) {
	for _, exchange := range exchanges {
		if exchange.Name == name {
			return exchange, true
		}
	}
	return managementExchange{}, false
}

func isBuiltInExchange(name string) bool {
	return name == "" || strings.HasPrefix(name, "amq.")
}

func (a *admin) pruneReason(name string, mainConsumers, mainReady int64, auxiliary string, auxiliaryReady int64) string {
	if mainConsumers > 0 || a.consumerCount(name) > 0 {
		return fmt.Sprintf("destination %q has consumers attached", name)
	}
	if mainReady > 0 {
		return fmt.Sprintf("destination %q holds %d ready message(s)", name, mainReady)
	}
	if auxiliary != "" && auxiliaryReady > 0 {
		return fmt.Sprintf("auxiliary %q holds %d ready message(s)", auxiliary, auxiliaryReady)
	}
	return ""
}

func (a *admin) pruneGuard(ctx context.Context, destination string, auxiliary []string) (string, error) {
	ch := adminChannel{admin: a}
	defer ch.close()
	return a.pruneGuardOn(ctx, &ch, destination, auxiliary)
}

func (a *admin) pruneGuardOn(ctx context.Context, ch *adminChannel, destination string, auxiliary []string) (string, error) {
	mainReady, mainConsumers, err := a.inspectQueueWithConsumersOn(ctx, ch, destination)
	if err != nil {
		if isNotFound(err) {
			return "destination disappeared before deletion", nil
		}
		return "", err
	}
	if reason := a.pruneReason(destination, mainConsumers, mainReady, "", 0); reason != "" {
		return reason, nil
	}
	for _, parkName := range auxiliary {
		parkReady, parkErr := a.inspectQueueOn(ctx, ch, parkName)
		if parkErr != nil {
			if isNotFound(parkErr) {
				return "parking destination disappeared before deletion", nil
			}
			return "", parkErr
		}
		if reason := a.pruneReason(destination, mainConsumers, mainReady, parkName, parkReady); reason != "" {
			return reason, nil
		}
	}
	return "", nil
}

func existingParkQueuesInSet(queues map[string]struct{}, destination string) []string {
	parkName := parkQueueName(destination)
	if _, found := queues[parkName]; found {
		return []string{parkName}
	}
	return nil
}

func (a *admin) consumerCount(destination string) int64 {
	a.conn.mu.RLock()
	defer a.conn.mu.RUnlock()
	var count int64
	for consumer := range a.conn.active {
		if _, ok := consumer.byName[destination]; ok {
			count++
		}
	}
	return count
}

func pruneDeleteReason(err error, fallback string) string {
	if guardErr, ok := errors.AsType[*queuePruneGuardError](err); ok {
		return guardErr.reason
	}
	return fallback
}

func queuePruneReason(name string, ready, consumers int64, auxiliary bool) string {
	label := "destination"
	if auxiliary {
		label = "auxiliary"
	}
	if consumers > 0 {
		return fmt.Sprintf("%s %q has consumers attached", label, name)
	}
	if ready > 0 {
		return fmt.Sprintf("%s %q holds %d ready message(s)", label, name, ready)
	}
	return ""
}

// deleteQueueOn relies on broker preconditions for classic queues. Quorum queues lack
// conditional delete, so the passive-declare recheck only narrows the race window.
func (a *admin) deleteQueueOn(ctx context.Context, ch *adminChannel, name string, auxiliary bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	channel, err := ch.get(ctx)
	if err != nil {
		return false, err
	}
	if a.conn.queueKind == queueKindQuorum {
		ready, consumers, inspectErr := inspectQueueOnChannel(channel, name)
		if inspectErr != nil {
			ch.reset()
			if isNotFound(inspectErr) {
				return false, nil
			}
			return false, inspectErr
		}
		if reason := queuePruneReason(name, ready, consumers, auxiliary); reason != "" {
			return false, &queuePruneGuardError{reason: reason}
		}
		_, err = channel.QueueDelete(name, false, false, false)
	} else {
		_, err = channel.QueueDelete(name, true, true, false)
	}
	if err != nil {
		ch.reset()
		if isNotFound(err) {
			return false, nil
		}
		if isPreconditionFailed(err) {
			return false, errQueueNotPrunable
		}
		return false, err
	}
	a.conn.mu.Lock()
	delete(a.conn.deferred, name)
	a.conn.mu.Unlock()
	return true, nil
}

func isPreconditionFailed(err error) bool {
	amqpErr, ok := errors.AsType[*amqp.Error](err)
	return ok && amqpErr.Code == 406
}

func (a *admin) inspectQueue(ctx context.Context, name string) (int64, error) {
	ch := adminChannel{admin: a}
	defer ch.close()
	return a.inspectQueueOn(ctx, &ch, name)
}

func (a *admin) inspectQueueOn(ctx context.Context, ch *adminChannel, name string) (int64, error) {
	ready, _, err := a.inspectQueueWithConsumersOn(ctx, ch, name)
	return ready, err
}

func (a *admin) inspectQueueWithConsumersOn(ctx context.Context, ch *adminChannel, name string) (int64, int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	channel, err := ch.get(ctx)
	if err != nil {
		return 0, 0, err
	}
	ready, consumers, err := inspectQueueOnChannel(channel, name)
	if err != nil {
		ch.reset()
		return 0, 0, err
	}
	return ready, consumers, nil
}

func inspectQueueOnChannel(channel *amqp.Channel, name string) (int64, int64, error) {
	queue, err := channel.QueueDeclarePassive(name, true, false, false, false, nil)
	if err != nil {
		return 0, 0, err
	}
	return int64(queue.Messages), int64(queue.Consumers), nil
}
