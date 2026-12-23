package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"slices"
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

// admission refuses an operation on a closed connection up front, including the operations that go
// to the management API and never open a channel.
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
	var exchanges []managementExchange
	for _, name := range names {
		var reason string
		if _, exists := queueSet[name]; exists {
			reason, err = a.pruneQueue(ctx, &ch, queueSet, name)
		} else {
			if exchanges == nil {
				if exchanges, err = a.conn.management.listExchanges(ctx); err != nil {
					return nil, classifyManagement("prune", err)
				}
			}
			reason, err = a.pruneExchange(ctx, exchanges, name)
		}
		if err != nil {
			return nil, err
		}
		results = append(results, driver.PruneResult{Name: name, Deleted: reason == "", Reason: reason})
	}
	return results, nil
}

// pruneExchange returns why the exchange was kept, or "" once it is deleted.
func (a *admin) pruneExchange(ctx context.Context, exchanges []managementExchange, name string) (string, error) {
	if !slices.ContainsFunc(exchanges, func(exchange managementExchange) bool { return exchange.Name == name }) {
		return "destination does not exist", nil
	}
	if isBuiltInExchange(name) {
		return fmt.Sprintf("exchange %q is built-in and cannot be deleted", name), nil
	}
	bindings, err := a.conn.management.listBindings(ctx)
	if err != nil {
		return "", classifyManagement("prune", err)
	}
	for _, binding := range bindings {
		if binding.Source == name {
			return fmt.Sprintf("exchange %q has binding to destination %q", name, binding.Destination), nil
		}
		if binding.DestinationType == "exchange" && binding.Destination == name {
			return fmt.Sprintf("exchange %q has incoming binding from exchange %q", name, binding.Source), nil
		}
	}
	deleted, err := a.conn.management.deleteExchange(ctx, name)
	switch {
	case errors.Is(err, errExchangeInUse):
		return "exchange is in use", nil
	case err != nil:
		return "", classifyManagement("prune", err)
	case !deleted:
		return "exchange disappeared before deletion", nil
	}
	return "", nil
}

// pruneQueue checks the destination and its parking queue before deleting either, and returns why
// the destination was kept, or "" once both are deleted. The parking queue is looked up by name,
// whether or not this connection declared a delay, so messages parked by an earlier declaration
// still guard the destination.
func (a *admin) pruneQueue(ctx context.Context, ch *adminChannel, queues map[string]struct{}, name string) (string, error) {
	if reason, err := a.pruneGuard(ctx, ch, name, false); reason != "" || err != nil {
		return reason, err
	}
	park := parkQueueName(name)
	if _, parked := queues[park]; parked {
		if reason, err := a.pruneGuard(ctx, ch, park, true); reason != "" || err != nil {
			return reason, err
		}
		if reason, err := a.deleteQueue(ctx, ch, queues, park, true); reason != "" || err != nil {
			return reason, err
		}
		// The destination may have gained work while its parking queue was deleted.
		if reason, err := a.pruneGuard(ctx, ch, name, false); reason != "" || err != nil {
			return reason, err
		}
	}
	return a.deleteQueue(ctx, ch, queues, name, false)
}

func isBuiltInExchange(name string) bool {
	return name == "" || strings.HasPrefix(name, "amq.")
}

// pruneGuard returns why the queue cannot be deleted now, or "" when it is idle.
func (a *admin) pruneGuard(ctx context.Context, ch *adminChannel, name string, parking bool) (string, error) {
	ready, consumers, err := a.inspectQueueWithConsumersOn(ctx, ch, name)
	if isNotFound(err) {
		return pruneLabel(parking) + " disappeared before deletion", nil
	}
	if err != nil {
		return "", classifyAMQP("prune", driver.KindTransient, err)
	}
	return queuePruneReason(name, ready, consumers+a.consumerCount(name), parking), nil
}

func pruneLabel(parking bool) string {
	if parking {
		return "parking destination"
	}
	return "destination"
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

// deleteQueue relies on broker preconditions for classic queues. Quorum queues lack
// conditional delete, so repeating the guard only narrows the race window: a message published or a
// consumer attached between the guard and the delete is lost with the queue. Using one channel for
// both does not help, because it orders nothing against other channels.
func (a *admin) deleteQueue(ctx context.Context, ch *adminChannel, queues map[string]struct{}, name string, parking bool) (string, error) {
	if a.pruneBeforeDeleteHook != nil {
		a.pruneBeforeDeleteHook(name)
	}
	conditional := a.conn.queueKind != queueKindQuorum
	if !conditional {
		if reason, err := a.pruneGuard(ctx, ch, name, parking); reason != "" || err != nil {
			return reason, err
		}
	}
	// get reuses an open channel without looking at ctx, and a cancelled caller
	// must not have a queue deleted.
	if err := ctx.Err(); err != nil {
		return "", classifyAMQP("prune", driver.KindTransient, err)
	}
	channel, err := ch.get(ctx)
	if err != nil {
		return "", classifyAMQP("prune", driver.KindTransient, err)
	}
	if _, err := channel.QueueDelete(name, conditional, conditional, false); err != nil {
		ch.reset()
		switch {
		case isPreconditionFailed(err):
			return pruneLabel(parking) + " is no longer prunable", nil
		case isNotFound(err):
			delete(queues, name)
			return pruneLabel(parking) + " disappeared before deletion", nil
		}
		return "", classifyAMQP("prune", driver.KindTransient, err)
	}
	delete(queues, name)
	a.conn.mu.Lock()
	delete(a.conn.deferred, name)
	a.conn.mu.Unlock()
	return "", nil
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
