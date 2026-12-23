package inmem

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/util"
)

type admin struct {
	conn *conn
	// handle is the shared handle this surface came from, or nil for an isolated connection.
	handle *sharedConn
}

var (
	_ driver.Admin       = (*admin)(nil)
	_ driver.Maintenance = (*admin)(nil)
)

// begin gates admin operations and holds conn.mu until the caller releases it.
func (a *admin) begin(ctx context.Context, operation string) error {
	if err := ctx.Err(); err != nil {
		return classify(operation, driver.KindTransient, err)
	}
	// Checked before conn.mu to match the handle.mu -> conn.mu lock order in sharedConn.Close.
	if a.handle != nil && a.handle.isClosed() {
		return classify(operation, driver.KindTransient, errors.New("connection closed"))
	}
	a.conn.mu.Lock()
	if a.conn.closed || a.conn.closing {
		a.conn.mu.Unlock()
		return classify(operation, driver.KindTransient, errors.New("connection closed"))
	}
	return nil
}

// EnsureTopology applies the requested topology policy and returns the resulting diff.
func (a *admin) EnsureTopology(ctx context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	if err := a.begin(ctx, "ensure_topology"); err != nil {
		return driver.TopologyDiff{}, err
	}
	defer a.conn.mu.Unlock()
	if spec.Policy == driver.TopologyNone {
		return driver.TopologyDiff{}, nil
	}
	var diff driver.TopologyDiff
	if spec.Policy == driver.TopologyVerify {
		for _, item := range spec.Destinations {
			stored, ok := a.conn.destinations[item.Name]
			if !ok {
				return diff, classify("ensure_topology", driver.KindNotFound, fmt.Errorf("%s: %w", item.Name, driver.ErrDestinationMissing))
			}
			diff.ExistingDestinations = append(diff.ExistingDestinations, item.Name)
			diff.Drifted = append(diff.Drifted, destinationArgumentDrift(item, stored.spec)...)
		}
		a.scanOrphans(spec, &diff)
		return diff, nil
	}
	for _, item := range spec.Destinations {
		if stored, ok := a.conn.destinations[item.Name]; ok {
			// Redeclared delays apply to subsequent publishes; already-queued messages keep their due time.
			stored.delayChanged = stored.delayChanged || stored.spec.Delay != item.Delay
			stored.spec.Delay = item.Delay
			diff.ExistingDestinations = append(diff.ExistingDestinations, item.Name)
			continue
		}
		a.conn.destinations[item.Name] = &destination{
			spec:      item,
			consumers: make(map[*consumer]struct{}),
			affinity:  make(map[affinityKey]*consumer),
			next:      make(map[string]int),
		}
		diff.CreatedDestinations = append(diff.CreatedDestinations, item.Name)
	}
	a.scanOrphans(spec, &diff)
	return diff, nil
}

func (a *admin) scanOrphans(spec driver.TopologySpec, diff *driver.TopologyDiff) {
	if len(spec.Scope) == 0 {
		diff.OrphanScanError = "TopologySpec.Scope is empty: not scanning for orphans"
		return
	}
	wanted := make(map[string]struct{}, len(spec.Destinations))
	for _, item := range spec.Destinations {
		wanted[item.Name] = struct{}{}
	}
	names := make([]string, 0, len(a.conn.destinations))
	for name := range a.conn.destinations {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		item := a.conn.destinations[name]
		if !util.MatchesScope(name, spec.Scope) {
			continue
		}
		if _, ok := wanted[name]; !ok {
			diff.Orphaned = append(diff.Orphaned, driver.OrphanedDestination{Name: name, Messages: int64(len(item.messages))})
		}
	}
}

func destinationArgumentDrift(want, got driver.DestinationSpec) []driver.ArgumentDrift {
	var drifted []driver.ArgumentDrift
	if want.Delay > 0 && want.Delay != got.Delay {
		drifted = append(drifted, driver.ArgumentDrift{
			Name: want.Name, Argument: "delay", Want: want.Delay.String(), Got: got.Delay.String(),
		})
	}
	if want.DeliveryLimit > 0 && want.DeliveryLimit != got.DeliveryLimit {
		gotValue := "<absent>"
		if got.DeliveryLimit > 0 {
			gotValue = fmt.Sprint(got.DeliveryLimit)
		}
		drifted = append(drifted, driver.ArgumentDrift{
			Name: want.Name, Argument: "x-delivery-limit", Want: fmt.Sprint(want.DeliveryLimit), Got: gotValue,
		})
	}
	if want.DeadLetter != nil {
		gotExchange, gotKey := "<absent>", "<absent>"
		if got.DeadLetter != nil {
			gotExchange, gotKey = got.DeadLetter.Exchange, got.DeadLetter.Key
		}
		if want.DeadLetter.Exchange != gotExchange {
			drifted = append(drifted, driver.ArgumentDrift{
				Name: want.Name, Argument: "x-dead-letter-exchange", Want: want.DeadLetter.Exchange, Got: gotExchange,
			})
		}
		if want.DeadLetter.Key != gotKey {
			drifted = append(drifted, driver.ArgumentDrift{
				Name: want.Name, Argument: "x-dead-letter-routing-key", Want: want.DeadLetter.Key, Got: gotKey,
			})
		}
	}
	return drifted
}

// DescribeTopology returns the current queued depth for each requested destination.
func (a *admin) DescribeTopology(ctx context.Context, names []string) (driver.TopologyState, error) {
	if err := a.begin(ctx, "describe_topology"); err != nil {
		return driver.TopologyState{}, err
	}
	defer a.conn.mu.Unlock()
	a.conn.dispatchLocked()
	state := driver.TopologyState{Depth: make(map[string]int64, len(names))}
	for _, name := range names {
		item, ok := a.conn.destinations[name]
		if !ok {
			return state, classify("describe_topology", driver.KindNotFound, driver.ErrDestinationMissing)
		}
		state.Depth[name] = int64(len(item.messages))
	}
	return state, nil
}

// Purge removes queued messages from name and returns the count removed. The destination remains present.
func (a *admin) Purge(ctx context.Context, name string) (int64, error) {
	if err := a.begin(ctx, "purge"); err != nil {
		return 0, err
	}
	defer a.conn.mu.Unlock()
	item, ok := a.conn.destinations[name]
	if !ok {
		return 0, classify("purge", driver.KindNotFound, driver.ErrDestinationMissing)
	}
	n := int64(len(item.messages))
	item.messages = nil
	// A group that joins later from earliest is served from history, so keeping it
	// would bring every purged message back.
	delete(a.conn.history, name)
	return n, nil
}

// Prune deletes requested destinations that are empty and have no attached consumer.
func (a *admin) Prune(ctx context.Context, names []string) ([]driver.PruneResult, error) {
	if err := a.begin(ctx, "prune"); err != nil {
		return nil, err
	}
	defer a.conn.mu.Unlock()
	results := make([]driver.PruneResult, 0, len(names))
	for _, name := range names {
		item, ok := a.conn.destinations[name]
		if !ok {
			results = append(results, driver.PruneResult{Name: name, Reason: "destination does not exist"})
			continue
		}
		if len(item.messages) > 0 {
			count := len(item.messages)
			noun := "messages"
			if count == 1 {
				noun = "message"
			}
			results = append(results, driver.PruneResult{Name: name, Reason: fmt.Sprintf("holds %d %s", count, noun)})
			continue
		}
		if len(item.consumers) > 0 {
			results = append(results, driver.PruneResult{Name: name, Reason: "consumer attached"})
			continue
		}
		delete(a.conn.destinations, name)
		delete(a.conn.history, name)
		// Membership ends with the destination. A name left behind would make a recreated
		// destination wait for a group that is not attached to it.
		for _, group := range a.conn.groups {
			delete(group.members, name)
			delete(group.positions, name)
		}
		results = append(results, driver.PruneResult{Name: name, Deleted: true})
	}
	return results, nil
}
