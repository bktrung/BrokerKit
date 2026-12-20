package driverutil

import "net"

// IsTestEndpoint reports whether every endpoint satisfies isLoopback.
// An empty slice or a nil predicate returns false.
func IsTestEndpoint(endpoints []string, isLoopback func(string) bool) bool {
	if len(endpoints) == 0 || isLoopback == nil {
		return false
	}
	for _, endpoint := range endpoints {
		if !isLoopback(endpoint) {
			return false
		}
	}
	return true
}

// IsLoopbackHost reports whether host is literally "localhost" or an IP address
// for which net.IP.IsLoopback is true.
func IsLoopbackHost(host string) bool {
	if host == "" {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
