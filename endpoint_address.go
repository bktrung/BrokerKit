package brokerkit

import (
	"net/url"
	"strconv"
	"strings"
)

// endpointAddress parses the first configured endpoint into its host and port,
// so userinfo, path and query never reach the result. Empty or unparsable input
// gives "", 0, and a missing port gives 0.
func endpointAddress(endpoint string) (string, int) {
	if !strings.Contains(endpoint, "://") {
		endpoint = "//" + endpoint
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Hostname() == "" {
		return "", 0
	}
	// url.Parse splits an unbracketed IPv6 address or a joined endpoint list at
	// its last colon, which would report a host that does not exist.
	if !strings.HasPrefix(parsed.Host, "[") && strings.Count(parsed.Host, ":") > 1 {
		return "", 0
	}
	port, err := strconv.Atoi(parsed.Port())
	if err != nil && parsed.Port() != "" {
		return "", 0
	}
	return parsed.Hostname(), port
}
