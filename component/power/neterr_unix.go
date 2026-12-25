//go:build unix

package power

import (
	"errors"
	"syscall"
)

func isOSNetworkOfflineError(err error) bool {
	return errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.ENETDOWN)
}
