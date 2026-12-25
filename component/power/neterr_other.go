//go:build !unix && !windows

package power

func isOSNetworkOfflineError(error) bool {
	return false
}
