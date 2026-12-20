package conformance

import "github.com/bktrung/brokerkit/driver"

func effectiveCapabilities(caps driver.Capabilities, profile Profile) driver.Capabilities {
	if profile == ProfileStrictPortability {
		return caps.Strict()
	}
	return caps
}
