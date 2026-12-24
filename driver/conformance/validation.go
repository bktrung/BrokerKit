package conformance

import "fmt"

func validateInspectorFactory(inspect Inspect, factoryErr error) error {
	if factoryErr != nil {
		return factoryErr
	}
	if inspect == nil {
		return fmt.Errorf("NewInspector returned a nil Inspect")
	}
	return nil
}

// validateInspectorDelta checks the views around n records that are published, received, and settled
// from the second on. afterSecond is the view while only the first is unsettled.
func validateInspectorDelta(before, afterPublish, afterReceive, afterSecond, afterSettle BrokerView, n int) error {
	if afterPublish.Ready-before.Ready != int64(n) {
		return fmt.Errorf("ready delta: before=%+v after_publish=%+v", before, afterPublish)
	}
	if afterReceive.Ready != before.Ready || afterReceive.Unsettled-before.Unsettled != int64(n) {
		return fmt.Errorf("receive delta: before=%+v after_receive=%+v", before, afterReceive)
	}
	if afterSecond.Ready != before.Ready || afterSecond.Unsettled-before.Unsettled != int64(n)-1 {
		return fmt.Errorf("out-of-order settle delta: before=%+v after_second=%+v", before, afterSecond)
	}
	if afterSettle != before {
		return fmt.Errorf("settle delta: before=%+v after_settle=%+v", before, afterSettle)
	}
	return nil
}
