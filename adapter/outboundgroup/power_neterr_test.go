//go:build unix

package outboundgroup

import (
	"context"
	"errors"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/power"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

func TestPhysicalNetworkOfflineIgnoredWhileActive(t *testing.T) {
	defer power.ResetForTest()
	power.SetWakeGracePeriod(0)
	power.SetStateForTest(power.StateActive)

	testURL := "https://www.gstatic.com/generate_204"
	dialErr := errors.New("i/o timeout")
	netUnreachErr := errors.New("dial tcp 1.2.3.4:443: connect: network is unreachable")

	p1 := newFailingDialProxy("offline-node", syscall.ENETUNREACH)
	prov := &mockFallbackProvider{name: "offline-prov", proxies: []C.Proxy{p1}}
	gb := NewGroupBase(GroupBaseOption{
		Name:           "offline-gb",
		Type:           C.Fallback,
		MaxFailedTimes: 2,
		TestTimeout:    5000,
		EmptyFallback:  p1,
		Providers:      []P.ProxyProvider{prov},
	})

	var hcCalls atomic.Int32
	trigger := func() { hcCalls.Add(1) }

	// Accumulate 1 normal failure first.
	gb.onDialFailed(C.Shadowsocks, dialErr, trigger)
	waitForCondition(t, time.Second, func() bool {
		gb.failedTestMux.Lock()
		defer gb.failedTestMux.Unlock()
		return gb.failedTimes == 1
	})

	// Physical disconnect errors must NOT accumulate or trigger health check, and reset stale count.
	gb.onDialFailed(C.Shadowsocks, syscall.ENETUNREACH, trigger)
	gb.onDialFailed(C.Shadowsocks, netUnreachErr, trigger)
	gb.onDialFailed(C.Shadowsocks, syscall.ENETDOWN, trigger)
	time.Sleep(50 * time.Millisecond)

	gb.failedTestMux.Lock()
	failed := gb.failedTimes
	gb.failedTestMux.Unlock()
	if failed != 0 {
		t.Fatalf("expected failedTimes reset to 0 on offline error, got %d", failed)
	}
	if hcCalls.Load() != 0 {
		t.Fatalf("expected 0 health check triggers on offline error, got %d", hcCalls.Load())
	}

	// Proxy.URLTest failing with ENETUNREACH while active must NOT mark proxy dead.
	errAdapter := &stubErrorAdapter{
		Base: outbound.NewBase(outbound.BaseOption{Name: "offline-urltest", Type: C.Shadowsocks}),
		err:  syscall.ENETUNREACH,
	}
	proxy := adapter.NewProxy(errAdapter)
	expected, _ := utils.NewUnsignedRanges[uint16]("*")
	_, err := proxy.URLTest(context.Background(), testURL, expected)
	if err == nil {
		t.Fatal("expected ENETUNREACH error")
	}
	if !proxy.AliveForTestUrl(testURL) {
		t.Fatal("expected proxy to stay alive when URLTest fails due to physical network offline")
	}
}
