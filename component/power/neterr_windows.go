//go:build windows

package power

import (
	"errors"
	"syscall"
)

const (
	wsaENetDown    syscall.Errno = 10050
	wsaENetUnreach syscall.Errno = 10051
)

func isOSNetworkOfflineError(err error) bool {
	return errors.Is(err, wsaENetUnreach) || errors.Is(err, wsaENetDown)
}
