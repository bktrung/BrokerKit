package kafka

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
	kafkarules "github.com/bktrung/brokerkit/internal/kafka"
)

func consumerClientOpts(connection *conn, cfg driver.ConsumerConfig, group string, c *consumer) ([]kgo.Opt, error) {
	parsedOpts, err := connection.effectiveOptions()
	if err != nil {
		return nil, err
	}
	return buildConsumerClientOpts(connection, parsedOpts, cfg, group, c), nil
}

func buildConsumerClientOpts(connection *conn, parsedOpts parsedOptions, cfg driver.ConsumerConfig, group string, c *consumer) []kgo.Opt {
	balancer := parsedOpts.balancer
	if balancer == nil {
		balancer = kgo.CooperativeStickyBalancer()
	}
	opts := append([]kgo.Opt(nil), connection.clientOpts...)
	opts = append(opts,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(cfg.Destinations...),
		kgo.DisableAutoCommit(),
		consumerStartOffset(cfg.StartAt),
		kgo.Balancers(balancer),
		// A partition that becomes fetchable can wait this long behind an empty fetch already in
		// flight to the same broker. franz-go defaults to 5s, too long for a client that
		// multiplexes destinations.
		kgo.FetchMaxWait(parsedOpts.fetchMaxWait),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(func(ctx context.Context, cl *kgo.Client, partitions map[string][]int32) {
			c.onPartitionsAssigned(ctx, cl, partitions)
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, cl *kgo.Client, partitions map[string][]int32) {
			c.onPartitionsRevoked(ctx, cl, partitions)
		}),
		kgo.OnPartitionsLost(func(ctx context.Context, cl *kgo.Client, partitions map[string][]int32) {
			c.onPartitionsLost(ctx, cl, partitions)
		}),
	)
	if parsedOpts.staticMembership && connection.instanceID != "" {
		opts = append(opts, kgo.InstanceID(connection.instanceID))
	}
	return opts
}

const (
	// These are passed to franz-go explicitly so the values in force are the driver's.
	// defaultKafkaSessionTimeout must match the fallback in the root config validation, which
	// checks lifecycle.rebalanceDrainTimeout against it.
	defaultKafkaFetchMaxWait                = 50 * time.Millisecond
	maxKafkaFetchMaxWait                    = time.Duration(math.MaxInt32) * time.Millisecond
	defaultKafkaFetchMaxBytes         int32 = 50 << 20
	defaultKafkaSessionTimeout              = 45 * time.Second
	defaultKafkaRebalanceTimeout            = 60 * time.Second
	defaultKafkaRebalanceDrainTimeout       = 25 * time.Second
	fetchMaxWaitOption                      = "kafka.fetchMaxWait"
	// defaultKafkaMaxUncommittedSpan is how much finished work a crash may repeat per partition.
	defaultKafkaMaxUncommittedSpan int64 = 2000
	maxKafkaMaxUncommittedSpan     int64 = 1_000_000
	maxUncommittedSpanOption             = "kafka.maxUncommittedSpan"
)

// resolveFetchMaxBytes refuses values above 32 bits because the wire field is an int32 and would
// wrap to a negative limit.
func resolveFetchMaxBytes(options map[string]string) (int32, error) {
	value, ok := options["kafka.fetchMaxBytes"]
	if !ok {
		return defaultKafkaFetchMaxBytes, nil
	}
	bytes, err := strconv.ParseInt(value, 10, 32)
	if err != nil || bytes <= 0 {
		return 0, fmt.Errorf("kafka: invalid kafka.fetchMaxBytes %q; must be an integer between 1 and %d", value, math.MaxInt32)
	}
	return int32(bytes), nil
}

// resolveFetchMaxWait accepts whole milliseconds in the int32 wire range, so a bad value cannot
// silently become zero or wrap.
func resolveFetchMaxWait(options map[string]string) (time.Duration, error) {
	value, ok := options[fetchMaxWaitOption]
	if !ok {
		return defaultKafkaFetchMaxWait, nil
	}
	wait, err := time.ParseDuration(value)
	if err != nil || wait < time.Millisecond || wait > maxKafkaFetchMaxWait || wait%time.Millisecond != 0 {
		return 0, fmt.Errorf(
			"kafka: invalid %s %q; must be a whole-millisecond duration from 1ms to %s",
			fetchMaxWaitOption, value, maxKafkaFetchMaxWait,
		)
	}
	return wait, nil
}

func resolveMaxUncommittedSpan(options map[string]string) (int64, error) {
	value, ok := options[maxUncommittedSpanOption]
	if !ok {
		return defaultKafkaMaxUncommittedSpan, nil
	}
	span, err := strconv.ParseInt(value, 10, 64)
	if err != nil || span < 1 || span > maxKafkaMaxUncommittedSpan {
		return 0, fmt.Errorf(
			"kafka: invalid %s %q; must be a whole number from 1 to %d",
			maxUncommittedSpanOption, value, maxKafkaMaxUncommittedSpan,
		)
	}
	return span, nil
}

func resolveSessionTimeout(options map[string]string) (time.Duration, error) {
	value, ok := options["kafka.sessionTimeout"]
	if !ok {
		return defaultKafkaSessionTimeout, nil
	}
	timeout, err := time.ParseDuration(value)
	if err != nil || timeout <= 0 {
		return 0, fmt.Errorf("kafka: invalid kafka.sessionTimeout %q; must be a positive duration", value)
	}
	return timeout, nil
}

// validateDrainTimeout rejects a revoke wait that could outlive either group timeout. Callers
// that use the driver directly need the check the root configuration also makes.
func validateDrainTimeout(opts parsedOptions, drainTimeout time.Duration) error {
	if kafkarules.ExceedsKafkaDrainBound(drainTimeout, opts.sessionTimeout) {
		return fmt.Errorf(
			"kafka: revoke wait bound %s exceeds 0.6 x kafka.sessionTimeout %s (kafka.rebalanceTimeout=%s)",
			drainTimeout, opts.sessionTimeout, opts.rebalanceTimeout,
		)
	}
	if kafkarules.ExceedsKafkaDrainBound(drainTimeout, opts.rebalanceTimeout) {
		return fmt.Errorf(
			"kafka: revoke wait bound %s exceeds 0.6 x kafka.rebalanceTimeout %s (kafka.sessionTimeout=%s)",
			drainTimeout, opts.rebalanceTimeout, opts.sessionTimeout,
		)
	}
	return nil
}

func validateKafkaDrainTimeout(options map[string]string, drainTimeout time.Duration) error {
	sessionTimeout, err := resolveSessionTimeout(options)
	if err != nil {
		return err
	}
	rebalanceTimeout, err := resolveRebalanceTimeoutOption(options)
	if err != nil {
		return err
	}
	return validateDrainTimeout(parsedOptions{sessionTimeout: sessionTimeout, rebalanceTimeout: rebalanceTimeout}, drainTimeout)
}

func resolveRebalanceTimeout(options map[string]string, drainTimeout time.Duration) (time.Duration, error) {
	timeout, err := resolveRebalanceTimeoutOption(options)
	if err != nil {
		return 0, err
	}
	if drainTimeout > 0 && timeout <= drainTimeout {
		return 0, fmt.Errorf(
			"kafka: kafka.rebalanceTimeout %s must be above the revoke wait bound %s; a rebalance callback that outlives the timeout loses the assignment",
			timeout, drainTimeout,
		)
	}
	return timeout, nil
}

func resolveRebalanceTimeoutOption(options map[string]string) (time.Duration, error) {
	value, ok := options["kafka.rebalanceTimeout"]
	if !ok {
		return defaultKafkaRebalanceTimeout, nil
	}
	timeout, err := time.ParseDuration(value)
	if err != nil || timeout <= 0 {
		return 0, fmt.Errorf("kafka: invalid kafka.rebalanceTimeout %q; must be a positive duration", value)
	}
	return timeout, nil
}

func newConsumerGroup() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("kafka: generate consumer group id: %w", err)
	}
	return "brokerkit-kafka-consumer-" + hex.EncodeToString(raw[:]), nil
}

func consumerStartOffset(start driver.StartPosition) kgo.ConsumerOpt {
	if start == driver.StartLatest {
		return kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd())
	}
	return kgo.ConsumeResetOffset(kgo.NewOffset().AtStart())
}

func totalPrefetch(cfg driver.ConsumerConfig) int {
	total := 0
	for index := range cfg.Destinations {
		total += cfg.DestinationPrefetch(index)
	}
	if cfg.Prefetch > 0 && total > cfg.Prefetch {
		total = cfg.Prefetch
	}
	return max(total, 1)
}
