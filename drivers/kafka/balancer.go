package kafka

import (
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// defaultBalancerName is cooperative because that protocol moves only the partitions a
// membership change has to move. An eager protocol revokes every partition on every rebalance,
// so each one is fetched again from its committed offset even when its owner did not change.
const defaultBalancerName = "cooperative-sticky"

// resolveBalancer returns the franz-go group balancer for kafka.balancer. It accepts only stock
// balancers, because every member of a classic group must support the same protocol. An empty
// value is refused, not defaulted: it is a config that meant to choose and did not.
//
// A group that runs cooperative-sticky cannot be rolled back member by member to an eager
// protocol.
func resolveBalancer(options map[string]string) (kgo.GroupBalancer, error) {
	value, set := options["kafka.balancer"]
	if !set {
		value = defaultBalancerName
	}
	switch value {
	case "cooperative-sticky":
		return kgo.CooperativeStickyBalancer(), nil
	case "sticky":
		return kgo.StickyBalancer(), nil
	case "range":
		return kgo.RangeBalancer(), nil
	default:
		return nil, fmt.Errorf("kafka: invalid kafka.balancer %q; supported values are cooperative-sticky, sticky, range", value)
	}
}
