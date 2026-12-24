package listener

import (
	"fmt"
	"net"
	"testing"
	"time"
)

func getFreePorts(t *testing.T, count int) []int {
	t.Helper()
	ports := make([]int, 0, count)
	listeners := make([]net.Listener, 0, count)
	for i := 0; i < count; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("failed to allocate free port: %v", err)
		}
		listeners = append(listeners, l)
		ports = append(ports, l.Addr().(*net.TCPAddr).Port)
	}
	for _, l := range listeners {
		_ = l.Close()
	}
	return ports
}

func assertTCPReachable(t *testing.T, port int, wantReachable bool) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 300*time.Millisecond)
	if wantReachable {
		if err != nil {
			t.Fatalf("expected port %d to be reachable, got error: %v", port, err)
		}
		_ = conn.Close()
	} else {
		if err == nil {
			_ = conn.Close()
			t.Fatalf("expected port %d to be closed, but connection succeeded", port)
		}
	}
}

func resetMultiPortListeners() {
	ReCreateHTTP(0, nil)
	ReCreateSocks(0, nil)
	ReCreateMixed(0, nil)
	ReCreateExtraPorts(ExtraPorts{}, nil)
	SetAllowLan(false)
	SetBindAddress("*")
}

func TestReCreateExtraPortsIncrementalAndReleaseConflict(t *testing.T) {
	t.Cleanup(resetMultiPortListeners)
	resetMultiPortListeners()

	ports := getFreePorts(t, 7)
	http1, http2 := ports[0], ports[1]
	socks1, socks2 := ports[2], ports[3]
	mixed1, mixed2, mixed3 := ports[4], ports[5], ports[6]

	// Start primary + extra ports.
	ReCreateHTTP(http1, nil)
	ReCreateSocks(socks1, nil)
	ReCreateMixed(mixed1, nil)
	ReCreateExtraPorts(ExtraPorts{
		HTTP:  []int{http2},
		Socks: []int{socks2},
		Mixed: []int{mixed2},
	}, nil)

	for _, p := range []int{http1, http2, socks1, socks2, mixed1, mixed2} {
		assertTCPReachable(t, p, true)
	}

	// Keep mixed2 pointer to verify incremental update does not recreate unchanged listeners.
	mixed2Addr := genAddr(bindAddress, mixed2, allowLan)
	extraMixedMux.Lock()
	origMixed2Listener := extraMixedListeners[mixed2Addr]
	extraMixedMux.Unlock()
	if origMixed2Listener == nil {
		t.Fatalf("expected extra mixed listener for %s", mixed2Addr)
	}

	// Incremental update: keep mixed2, add mixed3, drop http2 and socks2.
	ReCreateExtraPorts(ExtraPorts{
		Mixed: []int{mixed2, mixed3},
	}, nil)

	assertTCPReachable(t, http2, false)
	assertTCPReachable(t, socks2, false)
	assertTCPReachable(t, mixed2, true)
	assertTCPReachable(t, mixed3, true)

	extraMixedMux.Lock()
	afterMixed2Listener := extraMixedListeners[mixed2Addr]
	extraMixedMux.Unlock()
	if afterMixed2Listener != origMixed2Listener {
		t.Fatalf("expected unchanged extra mixed listener on %s to be preserved", mixed2Addr)
	}

	// Simulate PATCH /configs changing primary mixed-port to mixed2 (which is currently an extra port).
	ReleaseConflictingExtraPorts(http1, socks1, mixed2)
	ReCreateMixed(mixed2, nil)
	ReCreateExtraPorts(GetExtraPorts(), nil)

	assertTCPReachable(t, mixed1, false)
	assertTCPReachable(t, mixed2, true)
	assertTCPReachable(t, mixed3, true)

	if got := GetPorts().MixedPort; got != mixed2 {
		t.Fatalf("primary mixed port = %d, want %d", got, mixed2)
	}
	if extra := GetExtraPorts().Mixed; len(extra) != 1 || extra[0] != mixed3 {
		t.Fatalf("extra mixed ports = %v, want [%d]", extra, mixed3)
	}

	// Simulate cross-protocol migration: add socks2 as extra socks port, then migrate it to primary mixed port.
	ReCreateExtraPorts(ExtraPorts{
		Socks: []int{socks2},
		Mixed: []int{mixed3},
	}, nil)
	assertTCPReachable(t, socks2, true)

	ReleaseConflictingExtraPorts(http1, socks1, socks2)
	ReCreateMixed(socks2, nil)
	ReCreateExtraPorts(GetExtraPorts(), nil)

	assertTCPReachable(t, mixed2, false)
	assertTCPReachable(t, socks2, true)
	assertTCPReachable(t, mixed3, true)
	if got := GetPorts().MixedPort; got != socks2 {
		t.Fatalf("primary mixed port after cross-protocol migration = %d, want %d", got, socks2)
	}
	if extra := GetExtraPorts().Socks; len(extra) != 0 {
		t.Fatalf("extra socks ports after cross-protocol migration = %v, want empty", extra)
	}
}
