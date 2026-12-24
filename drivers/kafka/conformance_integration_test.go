//go:build integration

package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/driver/conformance"
	"github.com/bktrung/brokerkit/internal/clock"
)

func TestConformance(t *testing.T) {
	requireBroker(t)
	// RebalanceDrainTimeout must cover a retried leave. A leave right after an assignment can
	// cancel the session while its offset fetch is in flight. The client then closes that
	// connection and sends the leave again after its first retry backoff, about 250ms.
	report := conformance.Run(t, conformance.Suite{
		Driver: delayRecordingDriver{},
		Config: driver.Config{
			Endpoints:             []string{kafkaEndpoint},
			ClientID:              "brokerkit-kafka-conformance",
			RebalanceDrainTimeout: time.Second,
		},
		NewInspector: kafkaInspector,
		NewFaultInjector: func(raw driver.Conn) (conformance.FaultInjector, error) {
			if wrapped, ok := raw.(*delayRecordingConn); ok {
				raw = wrapped.conn
			}
			return kafkaFaultInjector(raw)
		},
		NewDeadlineFixture: func(raw driver.Conn) (conformance.DeadlineFixture, error) {
			if wrapped, ok := raw.(*delayRecordingConn); ok {
				raw = wrapped.conn
			}
			return newDeadlineFixture(raw)
		},
	})
	// The window checks skip themselves for a driver that never holds several records of a
	// partition. This one does, so a skip means that they stopped testing it.
	for _, profile := range report.Profiles {
		for _, group := range profile.Groups {
			if group.Name == "window" && len(group.Skipped) > 0 {
				t.Errorf("%s profile skipped window checks: %+v", profile.Profile, group.Skipped)
			}
		}
	}
}

type delayDeclaration struct {
	at    time.Time
	delay time.Duration
}

type delayRecordingDriver struct {
	Driver
}

func (d delayRecordingDriver) Open(ctx context.Context, cfg driver.Config) (driver.Conn, error) {
	opened, err := d.Driver.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	base, ok := opened.(*conn)
	if !ok {
		return opened, nil
	}
	return &delayRecordingConn{
		conn:   base,
		delays: make(map[string][]delayDeclaration),
	}, nil
}

type delayRecordingConn struct {
	*conn
	mu     sync.RWMutex
	delays map[string][]delayDeclaration
}

func (c *delayRecordingConn) Admin() driver.Admin {
	return &delayRecordingAdmin{
		inner: c.conn.Admin().(*admin),
		owner: c,
	}
}

func (c *delayRecordingConn) recordDestinationDelays(destinations []driver.DestinationSpec) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := clock.NewReal().Now()
	for _, destination := range destinations {
		history := c.delays[destination.Name]
		if len(history) > 0 && history[len(history)-1].delay == destination.Delay {
			continue
		}
		c.delays[destination.Name] = append(history, delayDeclaration{at: now, delay: destination.Delay})
	}
}

func (c *delayRecordingConn) clearDestinationDelay(destination string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.delays, destination)
}

type delayRecordingAdmin struct {
	inner *admin
	owner *delayRecordingConn
}

var (
	_ driver.Admin       = (*delayRecordingAdmin)(nil)
	_ driver.Maintenance = (*delayRecordingAdmin)(nil)
)

func (a *delayRecordingAdmin) EnsureTopology(ctx context.Context, spec driver.TopologySpec) (driver.TopologyDiff, error) {
	diff, err := a.inner.EnsureTopology(ctx, spec)
	if err != nil {
		return diff, err
	}
	a.owner.recordDestinationDelays(spec.Destinations)
	return diff, nil
}

func (a *delayRecordingAdmin) DescribeTopology(ctx context.Context, names []string) (driver.TopologyState, error) {
	return a.inner.DescribeTopology(ctx, names)
}

func (a *delayRecordingAdmin) Purge(ctx context.Context, destination string) (int64, error) {
	return a.inner.Purge(ctx, destination)
}

func (a *delayRecordingAdmin) Prune(ctx context.Context, names []string) ([]driver.PruneResult, error) {
	results, err := a.inner.Prune(ctx, names)
	if err != nil {
		return results, err
	}
	for _, result := range results {
		if result.Deleted || result.Reason == "destination does not exist" {
			a.owner.clearDestinationDelay(result.Name)
		}
	}
	return results, nil
}

func kafkaInspector(raw driver.Conn) (conformance.Inspect, error) {
	var (
		base     *conn
		recorder *delayRecordingConn
	)
	switch typed := raw.(type) {
	case *delayRecordingConn:
		recorder = typed
		base = typed.conn
	case *conn:
		base = typed
	default:
		return nil, errors.New("Kafka inspector received a different connection")
	}
	admin := kadm.NewClient(base.client)
	return func(ctx context.Context, destination string) (conformance.BrokerView, error) {
		if err := ctx.Err(); err != nil {
			return conformance.BrokerView{}, err
		}

		var active []*consumer
		base.mu.RLock()
		for consumer := range base.consumers {
			active = append(active, consumer)
		}
		base.mu.RUnlock()

		var (
			sharedGroup string
			unsettled   int64
			finished    int64 // settled behind an earlier record, so the stored position has not passed them
		)
		matches := 0
		for _, consumer := range active {
			consumer.mu.Lock()
			_, subscribed := consumer.budgets[destination]
			if subscribed && !consumer.stopped {
				if matches == 0 {
					sharedGroup = consumer.group
				} else if consumer.group == "" || consumer.group != sharedGroup {
					consumer.mu.Unlock()
					return conformance.BrokerView{}, fmt.Errorf("kafka inspector: destination %q has multiple live consumers with different groups (%q vs %q)", destination, sharedGroup, consumer.group)
				}
				matches++
				unsettled += int64(consumer.unsettled[destination])
				for key, o := range consumer.owned {
					if key.destination != destination {
						continue
					}
					for _, e := range o.entries {
						if e.state == entrySettled {
							finished++
						}
					}
				}
			}
			consumer.mu.Unlock()
		}
		starts, err := listKafkaOffsets(ctx, clock.NewReal(), func(listCtx context.Context) (kadm.ListedOffsets, error) {
			return admin.ListStartOffsets(listCtx, destination)
		})
		if err != nil {
			return conformance.BrokerView{}, classifyKafkaOffsetError("inspect", err)
		}
		ends, err := listKafkaOffsets(ctx, clock.NewReal(), func(listCtx context.Context) (kadm.ListedOffsets, error) {
			return admin.ListEndOffsets(listCtx, destination)
		})
		if err != nil {
			return conformance.BrokerView{}, classifyKafkaOffsetError("inspect", err)
		}
		endPartitions, ok := ends[destination]
		if !ok {
			return conformance.BrokerView{}, classify("inspect", driver.KindNotFound, fmt.Errorf("destination %q is missing: %w", destination, driver.ErrDestinationMissing))
		}

		var committed kadm.OffsetResponses
		if matches > 0 && sharedGroup != "" {
			committed, err = admin.FetchOffsets(ctx, sharedGroup)
			if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
				return conformance.BrokerView{}, classifyKafkaOffsetError("inspect", err)
			}
		}

		var ready int64
		committedOffsets := make(map[int32]int64)
		for partition, end := range endPartitions {
			start, ok := starts.Lookup(destination, partition)
			if !ok {
				return conformance.BrokerView{}, fmt.Errorf("kafka inspector: destination %q partition %d has no start offset", destination, partition)
			}
			committedOffset := start.Offset
			if matches > 0 && sharedGroup != "" {
				if response, exists := committed.Lookup(destination, partition); exists {
					if response.Err != nil {
						return conformance.BrokerView{}, classifyKafkaOffsetError("inspect", response.Err)
					}
					if response.At >= 0 {
						committedOffset = response.At
					}
				}
			}
			if end.Offset > committedOffset {
				ready += end.Offset - committedOffset
				committedOffsets[partition] = committedOffset
			}
		}
		auxiliary, err := countDeferredRecords(ctx, base, recorder, destination, committedOffsets)
		if err != nil {
			return conformance.BrokerView{}, err
		}
		// Kafka reports committed and retained offsets, not deliveries already
		// handed to Messages. Keep those driver-held deliveries in Unsettled and
		// subtract the not-yet-due records counted as Auxiliary, so Ready is the
		// count a caller can still ask for.
		ready -= unsettled
		ready -= finished
		ready -= auxiliary
		if ready < 0 {
			ready = 0
		}
		return conformance.BrokerView{Ready: ready, Unsettled: unsettled, Auxiliary: auxiliary}, nil
	}, nil
}

// inspectorConsumerDelay returns the delay of a live consumer that subscribed to
// the destination, for a record the connection has no declaration for at all.
// The topology that declares a destination declares its delay with it, so this
// is the exception rather than the rule.
func inspectorConsumerDelay(connection *conn, destination string) (time.Duration, bool) {
	connection.mu.RLock()
	active := make([]*consumer, 0, len(connection.consumers))
	for consumer := range connection.consumers {
		active = append(active, consumer)
	}
	connection.mu.RUnlock()
	for _, consumer := range active {
		consumer.mu.Lock()
		delay, known := consumer.cfg.Delays[destination]
		subscribed := !consumer.stopped
		if _, ok := consumer.budgets[destination]; !ok {
			subscribed = false
		}
		consumer.mu.Unlock()
		if subscribed && known {
			return delay, true
		}
	}
	return 0, false
}

func countDeferredRecords(ctx context.Context, base *conn, recorder *delayRecordingConn, destination string, offsets map[int32]int64) (int64, error) {
	if len(offsets) == 0 {
		return 0, nil
	}
	fallback, hasFallback := inspectorConsumerDelay(base, destination)
	partitions := map[string]map[int32]kgo.Offset{destination: {}}
	var expected int64
	for partition, offset := range offsets {
		partitions[destination][partition] = kgo.NewOffset().At(offset)
	}
	ends, err := kadm.NewClient(base.client).ListEndOffsets(ctx, destination)
	if err != nil {
		return 0, classifyKafkaOffsetError("inspect", err)
	}
	for partition, end := range ends[destination] {
		if offset, ok := offsets[partition]; ok && end.Offset > offset {
			expected += end.Offset - offset
		}
	}
	if expected == 0 {
		return 0, nil
	}

	opts := append([]kgo.Opt(nil), base.clientOpts...)
	opts = append(opts,
		kgo.ConsumePartitions(partitions),
		kgo.FetchMaxWait(50*time.Millisecond),
	)
	probe, err := kgo.NewClient(opts...)
	if err != nil {
		return 0, classify("inspect", driver.KindFatal, err)
	}
	defer probe.Close()

	var (
		fetched   int64
		auxiliary int64
	)
	for fetched < expected {
		fetches := probe.PollRecords(ctx, int(expected-fetched))
		for _, fetchErr := range fetches.Errors() {
			if errors.Is(fetchErr.Err, context.Canceled) || errors.Is(fetchErr.Err, context.DeadlineExceeded) {
				if ctx.Err() != nil {
					return 0, ctx.Err()
				}
				continue
			}
			return 0, classifyKafkaOffsetError("inspect", fetchErr.Err)
		}
		records := fetches.Records()
		if len(records) == 0 {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			continue
		}
		for _, record := range records {
			// A record's own publish instant decides which delay deferred it:
			// a destination defers a record by the delay it declares, and a
			// destination that declared none until after this record was
			// published did not defer it. A record the connection has no
			// declaration for falls back to a live consumer's config, and one
			// with neither is ready as it stands.
			var (
				delay time.Duration
				known bool
			)
			if recorder != nil {
				delay, known = recorder.destinationDelayAt(destination, record.Timestamp)
			}
			if !known {
				delay, known = fallback, hasFallback
			}
			if !known || delay <= 0 || record.Timestamp.IsZero() {
				continue
			}
			// The same due time the consumer derives, including the rounding to
			// the resolution the broker stores a timestamp at: a record this
			// count calls ready is one the consumer would admit now.
			due := record.Timestamp.Truncate(kafkaTimestampPrecision).Add(kafkaTimestampPrecision).Add(delay)
			if due.After(clock.NewReal().Now()) {
				auxiliary++
			}
		}
		fetched += int64(len(records))
	}
	return auxiliary, nil
}

// destinationDelayAt reports the delay the destination had declared for a
// record published at instant at, and whether it had declared one at all. A
// record published before the destination's first declaration was not deferred
// by it, which a caller reads as a zero delay and reports as ready.
//
// A record's timestamp is the publish instant rounded down to the millisecond
// the broker stores, so a declaration anywhere inside that millisecond is in
// force for the record. This history lives strictly in the integration test
// wrapper so production connections never retain unbounded destination state.
func (c *delayRecordingConn) destinationDelayAt(destination string, at time.Time) (time.Duration, bool) {
	latest := at.Truncate(kafkaTimestampPrecision).Add(kafkaTimestampPrecision)
	c.mu.RLock()
	defer c.mu.RUnlock()
	var (
		delay time.Duration
		known bool
	)
	for _, declared := range c.delays[destination] {
		if declared.at.After(latest) {
			break
		}
		delay, known = declared.delay, true
	}
	return delay, known
}
