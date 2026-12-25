//go:build unix

package power

import (
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
	"testing"
)

func TestNetworkOfflineErrorDetection(t *testing.T) {
	defer ResetForTest()
	SetStateForTest(StateActive)

	if IsNetworkOfflineError(nil) {
		t.Fatal("nil error should not be offline")
	}
	if ShouldIgnoreHealthCheckError(nil) {
		t.Fatal("nil error should not be ignored")
	}

	cases := []struct {
		name    string
		err     error
		offline bool
	}{
		{"raw ENETUNREACH", syscall.ENETUNREACH, true},
		{"raw ENETDOWN", syscall.ENETDOWN, true},
		{"wrapped net.OpError ENETUNREACH", &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.ENETUNREACH)}, true},
		{"formatted ENETDOWN", fmt.Errorf("dial tcp: %w", syscall.ENETDOWN), true},
		{"string network is unreachable", errors.New("dial udp 8.8.8.8:53: connect: network is unreachable"), true},
		{"string network is down", errors.New("connect: Network is Down"), true},
		{"timeout error", errors.New("i/o timeout"), false},
		{"connection refused", errors.New("dial tcp: connection refused"), false},
		{"host unreachable (single proxy may be dead)", syscall.EHOSTUNREACH, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsNetworkOfflineError(tc.err); got != tc.offline {
				t.Fatalf("IsNetworkOfflineError(%v) = %v, want %v", tc.err, got, tc.offline)
			}
			if got := ShouldIgnoreHealthCheckError(tc.err); got != tc.offline {
				t.Fatalf("ShouldIgnoreHealthCheckError(%v) = %v, want %v", tc.err, got, tc.offline)
			}
		})
	}
}
