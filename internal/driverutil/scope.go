package driverutil

import (
	"maps"
	"strings"

	"github.com/bktrung/brokerkit/driver"
)

// MatchesScope reports whether name starts with any prefix in scopes.
func MatchesScope(name string, scopes []string) bool {
	for _, scope := range scopes {
		if strings.HasPrefix(name, scope) {
			return true
		}
	}
	return false
}

// CopyBrokerInfo returns a copy of info with its Nodes slice and Extra map cloned.
func CopyBrokerInfo(info driver.BrokerInfo) driver.BrokerInfo {
	info.Nodes = append([]string(nil), info.Nodes...)
	info.Extra = maps.Clone(info.Extra)
	return info
}
