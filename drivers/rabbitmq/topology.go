package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/util"
)

type bindingKey struct {
	source      string
	destination string
}

// recordDelays updates delayed destination routing only after TopologyDeclare succeeds or under
// TopologyNone; never on read-only TopologyVerify or failed declares. Under TopologyNone the
// operator provisions the parking queues, but publishes still have to be routed to them. The first
// spec for a name wins, as it does when the queues are declared.
func (c *conn) recordDelays(destinations []driver.DestinationSpec) {
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := make(map[string]struct{}, len(destinations))
	for _, destination := range destinations {
		if destination.Name == "" {
			continue
		}
		if _, ok := seen[destination.Name]; ok {
			continue
		}
		seen[destination.Name] = struct{}{}
		if destination.Delay > 0 {
			c.deferred[destination.Name] = destination.Delay
		} else {
			delete(c.deferred, destination.Name)
		}
	}
}

func (c *conn) applySingleActive(updates map[string]bool) {
	if len(updates) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.singleActive == nil {
		c.singleActive = make(map[string]struct{}, len(updates))
	}
	for name, active := range updates {
		if active {
			c.singleActive[name] = struct{}{}
		} else {
			delete(c.singleActive, name)
		}
	}
}

func (c *conn) isSingleActiveConsumer(destination string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, ok := c.singleActive[destination]
	return ok
}

func hasDriftedArgument(drifted []driver.ArgumentDrift, name string) bool {
	for _, d := range drifted {
		if d.Argument == name {
			return true
		}
	}
	return false
}

func (a *admin) ensureTopology(ctx context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	// Refuse such a delay before recording anything, under every policy. No message expiration can
	// carry it, so the message would be released early.
	for _, destination := range spec.Destinations {
		if destination.Delay > 0 && !parkDelayFits(destination.Delay) {
			return driver.TopologyDiff{}, classify("ensure_topology", driver.KindFatal,
				fmt.Errorf("destination %q delay %s exceeds the longest message expiration, %dms", destination.Name, destination.Delay, maxParkDelayMillis))
		}
	}
	if spec.Policy == driver.TopologyNone {
		a.conn.recordDelays(spec.Destinations)
		// Never mark destinations as single-active under TopologyNone: the broker
		// queue arguments were neither declared nor verified, so consumeExclusive
		// must fall back to exclusive=true.
		sac := make(map[string]bool, len(spec.Destinations))
		for _, destination := range spec.Destinations {
			if destination.Name != "" {
				sac[destination.Name] = false
			}
		}
		a.conn.applySingleActive(sac)
		return driver.TopologyDiff{}, nil
	}
	return a.applyTopology(ctx, spec, spec.Policy == driver.TopologyVerify)
}

func (a *admin) verifyTopology(ctx context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	return a.applyTopology(ctx, spec, true)
}

func (a *admin) applyTopology(ctx context.Context, spec driver.TopologySpec, verifyOnly bool) (driver.TopologyDiff, error) {
	a.conn.topologyMu.Lock()
	defer a.conn.topologyMu.Unlock()

	ch := adminChannel{admin: a}
	defer ch.close()

	var diff driver.TopologyDiff
	seenExchanges := make(map[string]struct{}, len(spec.Exchanges))
	for _, exchange := range spec.Exchanges {
		if err := ctx.Err(); err != nil {
			return driver.TopologyDiff{}, classify("ensure_topology", driver.KindTransient, err)
		}
		if _, seen := seenExchanges[exchange.Name]; seen {
			continue
		}
		seenExchanges[exchange.Name] = struct{}{}
		if err := validateExchange(exchange); err != nil {
			return driver.TopologyDiff{}, classify("ensure_topology", driver.KindFatal, err)
		}
		exists, err := a.exchangeExistsOn(ctx, &ch, exchange)
		if err != nil {
			return driver.TopologyDiff{}, err
		}
		if exists {
			diff.ExistingExchanges = append(diff.ExistingExchanges, exchange.Name)
			continue
		}
		if verifyOnly {
			return driver.TopologyDiff{}, classify("ensure_topology", driver.KindNotFound, fmt.Errorf("exchange %q is missing: %w", exchange.Name, driver.ErrDestinationMissing))
		}
		if err := a.declareExchangeOn(ctx, &ch, exchange); err != nil {
			return driver.TopologyDiff{}, err
		}
		diff.CreatedExchanges = append(diff.CreatedExchanges, exchange.Name)
	}

	seenDestinations := make(map[string]struct{}, len(spec.Destinations))
	sacUpdates := make(map[string]bool, len(spec.Destinations))
	for _, destination := range spec.Destinations {
		if err := ctx.Err(); err != nil {
			return driver.TopologyDiff{}, classify("ensure_topology", driver.KindTransient, err)
		}
		if destination.Name == "" {
			return driver.TopologyDiff{}, classify("ensure_topology", driver.KindFatal, errors.New("destination name is empty"))
		}
		if _, seen := seenDestinations[destination.Name]; seen {
			continue
		}
		seenDestinations[destination.Name] = struct{}{}
		args := queueArguments(destination, a.conn.queueKind, a.conn.consumerTimeout)
		created, drifted, err := a.applyQueue(ctx, &ch, &diff, "destination", destination.Name, destination.Durable, args, verifyOnly)
		if err != nil {
			return driver.TopologyDiff{}, err
		}
		switch {
		case !destination.SingleActiveConsumer:
			sacUpdates[destination.Name] = false
		case created:
			sacUpdates[destination.Name] = true
		case verifyOnly:
			sacUpdates[destination.Name] = !hasDriftedArgument(drifted, "x-single-active-consumer")
		case a.conn.management != nil:
			if queue, qErr := a.conn.management.getQueue(ctx, destination.Name); qErr == nil {
				sacUpdates[destination.Name] = argumentValuesEqual(true, queue.Arguments["x-single-active-consumer"])
			} else {
				sacUpdates[destination.Name] = false
			}
		default:
			sacUpdates[destination.Name] = false
		}
		if destination.Delay > 0 {
			parkName := parkQueueName(destination.Name)
			parkArgs := parkArguments(destination.Name, a.conn.queueKind)
			if _, _, err := a.applyQueue(ctx, &ch, &diff, "parking destination", parkName, true, parkArgs, verifyOnly); err != nil {
				return driver.TopologyDiff{}, err
			}
		}
	}

	var actualBindings map[bindingKey]struct{}
	if len(spec.Bindings) > 0 {
		var err error
		actualBindings, err = a.currentBindings(ctx)
		if err != nil {
			return driver.TopologyDiff{}, classifyManagement("ensure_topology", err)
		}
	}
	seenBindings := make(map[bindingKey]struct{}, len(spec.Bindings))
	for _, binding := range spec.Bindings {
		if err := ctx.Err(); err != nil {
			return driver.TopologyDiff{}, classify("ensure_topology", driver.KindTransient, err)
		}
		if err := validateBinding(binding); err != nil {
			return driver.TopologyDiff{}, classify("ensure_topology", driver.KindFatal, err)
		}
		key := bindingKey{source: binding.Source, destination: binding.Destination}
		if _, seen := seenBindings[key]; seen {
			continue
		}
		seenBindings[key] = struct{}{}
		if _, known := actualBindings[key]; known {
			diff.ExistingBindings = append(diff.ExistingBindings, binding)
			continue
		}
		if verifyOnly {
			return driver.TopologyDiff{}, classify("ensure_topology", driver.KindNotFound, fmt.Errorf("binding %q -> %q is missing: %w", binding.Source, binding.Destination, driver.ErrDestinationMissing))
		}
		if err := a.bindQueueOn(ctx, &ch, binding); err != nil {
			return driver.TopologyDiff{}, err
		}
		diff.CreatedBindings = append(diff.CreatedBindings, binding)
	}
	if !verifyOnly {
		a.conn.recordDelays(spec.Destinations)
	}
	a.conn.applySingleActive(sacUpdates)
	a.scanOrphansOn(ctx, &ch, spec, &diff)
	return diff, nil
}

func (a *admin) applyQueue(ctx context.Context, ch *adminChannel, diff *driver.TopologyDiff, label, name string, durable bool, args amqp.Table, verifyOnly bool) (bool, []driver.ArgumentDrift, error) {
	exists, err := a.queueExistsOn(ctx, ch, name, durable, args)
	if err != nil {
		return false, nil, err
	}
	if !exists {
		if verifyOnly {
			return false, nil, classify("ensure_topology", driver.KindNotFound, fmt.Errorf("%s %q is missing: %w", label, name, driver.ErrDestinationMissing))
		}
		if err := a.declareQueueOn(ctx, ch, name, durable, args); err != nil {
			return false, nil, err
		}
		diff.CreatedDestinations = append(diff.CreatedDestinations, name)
		return true, nil, nil
	}
	diff.ExistingDestinations = append(diff.ExistingDestinations, name)
	if !verifyOnly {
		return false, nil, nil
	}
	drifted, err := a.argumentDrift(ctx, name, args)
	if err != nil {
		purpose := fmt.Sprintf("argument drift verification for %s %q", label, name)
		return false, nil, classifyManagement("ensure_topology", a.managementUnavailable(purpose, err))
	}
	diff.Drifted = append(diff.Drifted, drifted...)
	return false, drifted, nil
}

func (a *admin) currentBindings(ctx context.Context) (map[bindingKey]struct{}, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	bindings, err := a.conn.management.listBindings(ctx)
	if err != nil {
		return nil, a.managementUnavailable("binding verification", err)
	}
	actual := make(map[bindingKey]struct{}, len(bindings))
	for _, binding := range bindings {
		if binding.DestinationType != "queue" || binding.RoutingKey != "" {
			continue
		}
		actual[bindingKey{source: binding.Source, destination: binding.Destination}] = struct{}{}
	}
	return actual, nil
}

// managementUnavailable names the endpoint it tried, because that address is usually derived and
// not configured. Without it, a disabled plugin, a firewall or another port looks like a broker
// that is down.
func (a *admin) managementUnavailable(purpose string, err error) error {
	return fmt.Errorf("rabbitmq: %s requires the management API at %s (enable the RabbitMQ management plugin, or set rabbitmq.managementPort when management does not listen on the AMQP port plus 10000): %w", purpose, a.conn.management.baseURL, err)
}

// argumentDrift compares declared arguments against the management API snapshot because
// QueueDeclarePassive ignores argument differences. Only keys present in want are checked, so
// arguments the broker adds are not drift. A failed read is an error, never an empty result:
// TopologyVerify must not report a clean diff for something it did not check.
func (a *admin) argumentDrift(ctx context.Context, name string, want amqp.Table) ([]driver.ArgumentDrift, error) {
	if len(want) == 0 {
		return nil, nil
	}
	queue, err := a.conn.management.getQueue(ctx, name)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(want))
	for key := range want {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var drifted []driver.ArgumentDrift
	for _, key := range keys {
		wantValue := want[key]
		gotValue, present := queue.Arguments[key]
		if present && argumentValuesEqual(wantValue, gotValue) {
			continue
		}
		got := "<absent>"
		if present {
			got = fmt.Sprint(gotValue)
		}
		drifted = append(drifted, driver.ArgumentDrift{
			Name:     name,
			Argument: key,
			Want:     fmt.Sprint(wantValue),
			Got:      got,
		})
	}
	return drifted, nil
}

// argumentValuesEqual compares numeric values across Go integer types and JSON float64. A plain
// equality check would report every integer argument as drifted.
func argumentValuesEqual(want, got any) bool {
	wantNumber, wantIsNumber := toFloat64(want)
	gotNumber, gotIsNumber := toFloat64(got)
	if wantIsNumber || gotIsNumber {
		return wantIsNumber && gotIsNumber && wantNumber == gotNumber
	}
	return fmt.Sprint(want) == fmt.Sprint(got)
}

func toFloat64(value any) (float64, bool) {
	switch v := value.(type) {
	case float64:
		return v, true
	case float32:
		return float64(v), true
	case int:
		return float64(v), true
	case int32:
		return float64(v), true
	case int64:
		return float64(v), true
	default:
		return 0, false
	}
}

func validateBinding(binding driver.BindingSpec) error {
	if binding.Source == "" || binding.Destination == "" {
		return errors.New("binding source and destination are required")
	}
	return nil
}

func (a *admin) scanOrphans(ctx context.Context, spec driver.TopologySpec, diff *driver.TopologyDiff) {
	ch := adminChannel{admin: a}
	defer ch.close()
	a.scanOrphansOn(ctx, &ch, spec, diff)
}

func (a *admin) scanOrphansOn(ctx context.Context, ch *adminChannel, spec driver.TopologySpec, diff *driver.TopologyDiff) {
	if len(spec.Scope) == 0 {
		diff.OrphanScanError = "orphan scan disabled because no scope was supplied"
		return
	}
	queues, err := a.freshQueueListOn(ctx, ch, spec.Scope)
	if err != nil {
		diff.OrphanScanError = err.Error()
		return
	}
	known := make(map[string]struct{}, len(spec.Destinations))
	expectedPark := make(map[string]struct{})
	for _, destination := range spec.Destinations {
		known[destination.Name] = struct{}{}
		if destination.Delay > 0 {
			expectedPark[parkQueueName(destination.Name)] = struct{}{}
		}
	}
	byName := make(map[string]managementQueue, len(queues))
	for _, queue := range queues {
		byName[queue.Name] = queue
	}
	orphans := make(map[string]int64)
	var order []string
	add := func(name string, messages int64) {
		if _, exists := orphans[name]; !exists {
			order = append(order, name)
		}
		orphans[name] += messages
	}
	for _, queue := range queues {
		if !util.MatchesScope(queue.Name, spec.Scope) {
			continue
		}
		if _, exists := known[queue.Name]; exists {
			continue
		}
		if parent, ok := parkQueueParts(queue.Name); ok {
			if _, parentKnown := known[parent]; parentKnown {
				if _, expected := expectedPark[queue.Name]; !expected {
					add(queue.Name, queue.totalMessages())
					continue
				}
			}
			if _, parentExists := byName[parent]; parentExists {
				if _, parentKnown := known[parent]; !parentKnown {
					if util.MatchesScope(parent, spec.Scope) {
						add(parent, queue.totalMessages())
					} else {
						// The parent is outside the caller's scope, so report the parking queue under
						// its own name rather than name a queue the caller excluded.
						add(queue.Name, queue.totalMessages())
					}
				}
				continue
			}
		}
		add(queue.Name, queue.totalMessages())
	}
	for _, name := range order {
		diff.Orphaned = append(diff.Orphaned, driver.OrphanedDestination{Name: name, Messages: orphans[name]})
	}
}

func (a *admin) freshQueueListOn(ctx context.Context, ch *adminChannel, scopes []string) ([]managementQueue, error) {
	queues, err := a.conn.management.listQueues(ctx)
	if err != nil {
		return nil, err
	}
	for index := range queues {
		queue := &queues[index]
		if !util.MatchesScope(queue.Name, scopes) || queue.totalMessages() > 0 {
			continue
		}
		ready, inspectErr := a.inspectQueueOn(ctx, ch, queue.Name)
		if inspectErr == nil && ready > 0 {
			queue.MessagesReady = max(queue.MessagesReady, ready)
			queue.Messages = max(queue.Messages, ready)
		}
	}
	return queues, nil
}

func validateExchange(exchange driver.ExchangeSpec) error {
	if exchange.Name == "" {
		return errors.New("exchange name is empty")
	}
	switch exchange.Kind {
	case "direct", "topic", "fanout":
		return nil
	default:
		return fmt.Errorf("unsupported exchange kind %q", exchange.Kind)
	}
}

const consumerTimeoutOption = "rabbitmq.consumerTimeout"

// resolveConsumerTimeout returns zero for an absent option. The driver then declares no
// x-consumer-timeout and the broker's own timeout stays in force.
func resolveConsumerTimeout(options map[string]string) (time.Duration, error) {
	configured, present := options[consumerTimeoutOption]
	if !present {
		return 0, nil
	}
	timeout, err := time.ParseDuration(configured)
	if err != nil {
		return 0, fmt.Errorf("rabbitmq: invalid %s %q: %w", consumerTimeoutOption, configured, err)
	}
	if timeout < time.Millisecond {
		return 0, fmt.Errorf("rabbitmq: invalid %s %q: want at least 1ms, because the broker reads x-consumer-timeout in whole milliseconds and zero cancels every consumer immediately", consumerTimeoutOption, configured)
	}
	return timeout, nil
}

// queueArguments requires x-dead-letter-strategy and x-overflow together with DLX/DLRK on
// quorum queues for at-least-once dead-lettering; omitting either silently downgrades to
// at-most-once. x-consumer-timeout is quorum-only (classic returns 406).
func queueArguments(spec driver.DestinationSpec, kind queueKind, consumerTimeout time.Duration) amqp.Table {
	args := amqp.Table{"x-queue-type": string(kind)}
	if spec.SingleActiveConsumer {
		args["x-single-active-consumer"] = true
	}
	if kind == queueKindQuorum && consumerTimeout > 0 {
		args["x-consumer-timeout"] = consumerTimeout.Milliseconds()
	}
	if spec.DeliveryLimit > 0 {
		if spec.DeliveryLimit > 2147483647 {
			spec.DeliveryLimit = 2147483647
		}
		args["x-delivery-limit"] = int32(spec.DeliveryLimit) //nolint:gosec // bounded above before conversion
	}
	if spec.DeadLetter != nil {
		args["x-dead-letter-exchange"] = spec.DeadLetter.Exchange
		args["x-dead-letter-routing-key"] = spec.DeadLetter.Key
		if kind == queueKindQuorum {
			args["x-dead-letter-strategy"] = "at-least-once"
			args["x-overflow"] = "reject-publish"
		}
	}
	return args
}

func parkDelayFits(delay time.Duration) bool {
	millis := parkDelayMillis(delay)
	return millis >= 1 && millis <= maxParkDelayMillis
}

// parkDelayMillis rounds up to whole milliseconds and adds 1ms to absorb
// RabbitMQ's Erlang integer-millisecond enqueue timestamp floor truncation
// (otherwise a message published at e.g. .769ms can expire ~1ms early).
func parkDelayMillis(delay time.Duration) int64 {
	if delay <= 0 {
		return 0
	}
	millis := int64(delay / time.Millisecond)
	if delay%time.Millisecond != 0 {
		millis++
	}
	return millis + 1
}

func parkQueueName(destination string) string {
	return destination + parkingSuffix
}

func parkQueueParts(name string) (destination string, ok bool) {
	destination, ok = strings.CutSuffix(name, parkingSuffix)
	return destination, ok && destination != ""
}

// parkingOf takes c.mu for reading, so the caller must not hold it.
func (c *conn) parkingOf(destination string) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if _, isDeferred := c.deferred[destination]; !isDeferred {
		return "", false
	}
	return parkQueueName(destination), true
}

// Quorum queues require x-dead-letter-strategy and x-overflow together for at-least-once
// dead-lettering. Dropping either loses retries silently here, because dead-lettering is how a
// parked message comes back. Classic queues do not support it, so the delay path is at-most-once
// there. parkArguments uses per-message expiration rather than a queue TTL so delay changes reuse
// the queue. A queue's arguments are fixed at declare, so a TTL could not follow a changed delay.
//
// RabbitMQ expires a message only at the head of its queue. Messages on one destination normally
// carry the same delay, so none waits behind a message that is due later. Right after a delay is
// lowered, or while a rolling deploy publishes both delays, a new message can wait behind an old
// one, for at most the old delay.
func parkArguments(destination string, kind queueKind) amqp.Table {
	args := amqp.Table{
		"x-queue-type":              string(kind),
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": destination,
	}
	if kind == queueKindQuorum {
		args["x-dead-letter-strategy"] = "at-least-once"
		args["x-overflow"] = "reject-publish"
	}
	return args
}

// adminChannel lazily opens and reuses one AMQP channel; channel-closing errors reset it.
type adminChannel struct {
	admin   *admin
	channel *amqp.Channel
}

func (c *adminChannel) get(ctx context.Context) (*amqp.Channel, error) {
	if c.channel != nil && !c.channel.IsClosed() {
		return c.channel, nil
	}
	c.reset()
	channel, err := c.admin.openChannel(ctx)
	if err != nil {
		return nil, err
	}
	c.channel = channel
	return channel, nil
}

func (c *adminChannel) reset() {
	if c.channel != nil {
		_ = c.channel.Close()
		c.channel = nil
	}
}

func (c *adminChannel) close() {
	c.reset()
}

func (a *admin) exchangeExistsOn(ctx context.Context, ch *adminChannel, spec driver.ExchangeSpec) (bool, error) {
	if a.exchangeExistsHook != nil {
		return a.exchangeExistsHook(ctx, spec)
	}
	channel, err := ch.get(ctx)
	if err != nil {
		return false, err
	}
	err = channel.ExchangeDeclarePassive(spec.Name, spec.Kind, spec.Durable, false, false, false, nil)
	if err == nil {
		return true, nil
	}
	ch.reset()
	if isNotFound(err) {
		return false, nil
	}
	return false, classifyAMQP("ensure_topology", driver.KindFatal, err)
}

func (a *admin) declareExchangeOn(ctx context.Context, ch *adminChannel, spec driver.ExchangeSpec) error {
	channel, err := ch.get(ctx)
	if err != nil {
		return err
	}
	if err := channel.ExchangeDeclare(spec.Name, spec.Kind, spec.Durable, false, false, false, nil); err != nil {
		ch.reset()
		return classifyAMQP("ensure_topology", driver.KindFatal, err)
	}
	return nil
}

func (a *admin) queueExistsOn(ctx context.Context, ch *adminChannel, name string, durable bool, args amqp.Table) (bool, error) {
	if a.queueExistsHook != nil {
		return a.queueExistsHook(ctx, name, durable, args)
	}
	channel, err := ch.get(ctx)
	if err != nil {
		return false, err
	}
	declaredDurable, autoDelete, exclusive := queueFlags(durable, a.conn.queueKind)
	_, err = channel.QueueDeclarePassive(name, declaredDurable, autoDelete, exclusive, false, args)
	if err == nil {
		return true, nil
	}
	ch.reset()
	if isNotFound(err) {
		return false, nil
	}
	return false, classifyAMQP("ensure_topology", driver.KindFatal, err)
}

func (a *admin) declareQueueOn(ctx context.Context, ch *adminChannel, name string, durable bool, args amqp.Table) error {
	if a.declareQueueHook != nil {
		return a.declareQueueHook(ctx, name, durable, args)
	}
	channel, err := ch.get(ctx)
	if err != nil {
		return err
	}
	declaredDurable, autoDelete, exclusive := queueFlags(durable, a.conn.queueKind)
	if _, err := channel.QueueDeclare(name, declaredDurable, autoDelete, exclusive, false, args); err != nil {
		ch.reset()
		return classifyAMQP("ensure_topology", driver.KindFatal, err)
	}
	if declaredDurable != durable {
		a.conn.reportDurabilityUpgrade(name)
	}
	return nil
}

// queueFlags returns the durable, autoDelete and exclusive declare flags. A quorum queue is always
// durable and the broker refuses a non-durable one, so kind overrides the request; declareQueueOn
// reports that upgrade.
func queueFlags(durable bool, kind queueKind) (bool, bool, bool) {
	if kind == queueKindQuorum || durable {
		return true, false, false
	}
	return false, false, true
}

func (a *admin) bindQueueOn(ctx context.Context, ch *adminChannel, binding driver.BindingSpec) error {
	if a.bindQueueHook != nil {
		return a.bindQueueHook(ctx, binding)
	}
	channel, err := ch.get(ctx)
	if err != nil {
		return err
	}
	if err := channel.QueueBind(binding.Destination, "", binding.Source, false, nil); err != nil {
		ch.reset()
		return classifyAMQP("ensure_topology", driver.KindFatal, err)
	}
	return nil
}

func (a *admin) openChannel(ctx context.Context) (*amqp.Channel, error) {
	channel, err := a.conn.openChannel(ctx)
	if err != nil {
		return nil, classifyAMQP("ensure_topology", driver.KindTransient, err)
	}
	return channel, nil
}

func isNotFound(err error) bool {
	amqpErr, ok := errors.AsType[*amqp.Error](err)
	return ok && amqpErr.Code == 404
}

func isPermission(err error) bool {
	amqpErr, ok := errors.AsType[*amqp.Error](err)
	return ok && amqpErr.Code == 403
}
