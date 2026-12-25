package power

import "strings"

// IsNetworkOfflineError reports whether err indicates the local host has no
// usable network connectivity (e.g. Wi-Fi off, cable unplugged, no route to
// network), rather than a failure of a specific proxy node.
func IsNetworkOfflineError(err error) bool {
	if err == nil {
		return false
	}
	if isOSNetworkOfflineError(err) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "network is unreachable") ||
		strings.Contains(msg, "network is down")
}

// ShouldIgnoreHealthCheckError reports whether a failed health check or dial
// error should be ignored without marking proxies dead or accumulating failure
// counts (due to power suspension, wake grace period, or local network offline).
func ShouldIgnoreHealthCheckError(err error) bool {
	if err == nil {
		return false
	}
	return ShouldPauseHealthCheck() || IsNetworkOfflineError(err)
}
