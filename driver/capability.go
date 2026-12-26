package driver

// Capabilities describes a driver's native features and physical limits.
//
// Capabilities describe optimizations, not semantics. The core must produce
// identical observable results when any capability is disabled.
type Capabilities struct {
	PerMessageAck       bool       // PerMessageAck reports whether individual deliveries can be settled.
	OrderedByKey        bool       // OrderedByKey reports whether messages with the same key retain publish order.
	OrderedByPartition  bool       // OrderedByPartition reports whether the driver can keep one message outstanding per partition.
	Fanout              FanoutMode // Fanout describes when a published message is copied for each subscription.
	NativeDelay         bool       // NativeDelay reports whether the broker supports delayed delivery.
	NativeDeliveryCount bool       // NativeDeliveryCount reports whether the broker supplies redelivery counts.
	NativeDLQ           bool       // NativeDLQ reports whether the broker routes messages to a dead-letter destination at its delivery limit.
	ConsumerScaling     Scaling    // ConsumerScaling describes how consumer count relates to broker parallelism.
	MaxMessageBytes     int        // MaxMessageBytes is the physical broker message-size limit.
	MaxHeaderBytes      int        // MaxHeaderBytes is the physical broker header-size limit.
	LagQueryable        bool       // LagQueryable reports whether consumers can query broker backlog.
}

// FanoutMode describes when a published message becomes one copy per subscription.
type FanoutMode int

const (
	// FanoutAtConsume means subscriptions share a destination and consume independently.
	FanoutAtConsume FanoutMode = iota
	// FanoutAtPublish means the broker copies messages to per-subscription destinations.
	FanoutAtPublish
)

// Scaling describes how consumer count relates to broker parallelism.
type Scaling int

const (
	// ScalingPartitionBound limits how many consumers of a group get work to the
	// number of partitions. It does not limit how many records of a partition one
	// consumer handles at once: ConsumerConfig.Ordering decides that.
	ScalingPartitionBound Scaling = iota
	// ScalingFree allows consumers to scale independently of partitions.
	ScalingFree
)

// String returns the wire name of the scaling mode. Unknown values return
// "partition-bound".
func (s Scaling) String() string {
	if s == ScalingFree {
		return "free"
	}
	return "partition-bound"
}

// Strict returns c with native optimizations disabled while retaining fanout,
// ordering, consumer scaling, and physical message and header limits.
//
// The returned value preserves Fanout, OrderedByKey, OrderedByPartition,
// ConsumerScaling, MaxMessageBytes, and MaxHeaderBytes from c. Every other field is zero.
func (c Capabilities) Strict() Capabilities {
	return Capabilities{
		Fanout:             c.Fanout,
		ConsumerScaling:    c.ConsumerScaling,
		OrderedByKey:       c.OrderedByKey,
		OrderedByPartition: c.OrderedByPartition,
		MaxMessageBytes:    c.MaxMessageBytes,
		MaxHeaderBytes:     c.MaxHeaderBytes,
	}
}
