package kafka

import (
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

const defaultBalancerName = "cooperative-sticky"

// resolveBalancer returns the franz-go group balancer for kafka.balancer.
// Empty values are rejected rather than defaulted.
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
