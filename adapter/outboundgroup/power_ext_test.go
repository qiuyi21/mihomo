package outboundgroup

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/adapter/provider"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/power"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type failingDialProxy struct {
	*mockFallbackProxy
	dialErr error
}

func (p *failingDialProxy) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	return nil, p.dialErr
}

func newFailingDialProxy(name string, dialErr error) *failingDialProxy {
	return &failingDialProxy{
		mockFallbackProxy: newMockFallbackProxy(name, true),
		dialErr:           dialErr,
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", timeout)
}

func TestAllModesPauseDialFailureAndHealthCheckWhenSuspended(t *testing.T) {
	defer power.ResetForTest()
	power.SetWakeGracePeriod(0)

	testURL := "https://www.gstatic.com/generate_204"
	dialErr := errors.New("i/o timeout")
	refusedErr := errors.New("dial tcp: connection refused")

	t.Run("GroupBase resets stale count and skips onDialFailed when sleeping or lid closed", func(t *testing.T) {
		power.SetStateForTest(power.StateActive)

		p1 := newFailingDialProxy("node-1", dialErr)
		prov := &mockFallbackProvider{name: "prov", proxies: []C.Proxy{p1}}
		gb := NewGroupBase(GroupBaseOption{
			Name:           "gb-test",
			Type:           C.URLTest,
			MaxFailedTimes: 3,
			TestTimeout:    5000,
			EmptyFallback:  p1,
			Providers:      []P.ProxyProvider{prov},
		})

		var hcCalls atomic.Int32
		trigger := func() { hcCalls.Add(1) }

		// Accumulate 2 pre-sleep failures (below threshold of 3).
		gb.onDialFailed(C.Shadowsocks, dialErr, trigger)
		gb.onDialFailed(C.Shadowsocks, dialErr, trigger)
		waitForCondition(t, time.Second, func() bool {
			gb.failedTestMux.Lock()
			defer gb.failedTestMux.Unlock()
			return gb.failedTimes == 2
		})

		// Lid closes -> failures must not accumulate and stale count must reset.
		power.SetStateForTest(power.StateLidClosed)
		gb.onDialFailed(C.Shadowsocks, dialErr, trigger)
		gb.onDialFailed(C.Shadowsocks, refusedErr, trigger)
		gb.onDialFailed(C.Shadowsocks, dialErr, trigger)
		time.Sleep(50 * time.Millisecond)

		gb.failedTestMux.Lock()
		failed := gb.failedTimes
		gb.failedTestMux.Unlock()
		if failed != 0 {
			t.Fatalf("expected stale failedTimes reset to 0 when lid closed, got %d", failed)
		}
		if hcCalls.Load() != 0 {
			t.Fatalf("expected 0 health check triggers while lid closed, got %d", hcCalls.Load())
		}

		// Direct healthCheck() must also be skipped while sleeping.
		power.SetStateForTest(power.StateSleeping)
		gb.healthCheck()
		if prov.healthCheckCalls.Load() != 0 {
			t.Fatalf("expected 0 provider HealthCheck calls while sleeping, got %d", prov.healthCheckCalls.Load())
		}

		// Wake up -> failure counting and health check resume cleanly (fresh count from 0).
		power.SetStateForTest(power.StateActive)
		gb.onDialFailed(C.Shadowsocks, dialErr, trigger)
		gb.onDialFailed(C.Shadowsocks, dialErr, trigger)
		time.Sleep(50 * time.Millisecond)
		if hcCalls.Load() != 0 {
			t.Fatalf("expected 0 triggers after only 2 post-wake failures (pre-sleep count was cleared), got %d", hcCalls.Load())
		}

		gb.onDialFailed(C.Shadowsocks, dialErr, trigger)
		waitForCondition(t, time.Second, func() bool {
			return hcCalls.Load() == 1
		})
	})

	t.Run("URLTest mode skips dial failures and health checks when suspended", func(t *testing.T) {
		power.SetStateForTest(power.StateSleeping)

		p1 := newFailingDialProxy("ut-1", refusedErr)
		p2 := newFailingDialProxy("ut-2", dialErr)
		prov := &mockFallbackProvider{name: "ut-prov", proxies: []C.Proxy{p1, p2}}

		ut, err := NewURLTest(GroupCommonOption{
			Name:           "ut-group",
			Type:           "url-test",
			URL:            testURL,
			MaxFailedTimes: 2,
			TestTimeout:    5000,
		}, URLTestOption{}, p1, []P.ProxyProvider{prov})
		if err != nil {
			t.Fatalf("NewURLTest error: %v", err)
		}

		for i := 0; i < 5; i++ {
			_, _ = ut.DialContext(context.Background(), &C.Metadata{})
		}
		time.Sleep(50 * time.Millisecond)
		if prov.healthCheckCalls.Load() != 0 {
			t.Fatalf("URLTest should not trigger health check while sleeping, got %d", prov.healthCheckCalls.Load())
		}
		if ut.Now() != "ut-1" {
			t.Fatalf("URLTest should not switch node while sleeping, got %s", ut.Now())
		}

		// Resume -> connection refused triggers health check.
		power.SetStateForTest(power.StateActive)
		_, _ = ut.DialContext(context.Background(), &C.Metadata{})
		waitForCondition(t, time.Second, func() bool {
			return prov.healthCheckCalls.Load() >= 1
		})
	})

	t.Run("LoadBalance mode skips dial failures and health checks when suspended", func(t *testing.T) {
		power.SetStateForTest(power.StateLidClosed)

		p1 := newFailingDialProxy("lb-1", refusedErr)
		p2 := newFailingDialProxy("lb-2", refusedErr)
		prov := &mockFallbackProvider{name: "lb-prov", proxies: []C.Proxy{p1, p2}}

		lb, err := NewLoadBalance(GroupCommonOption{
			Name:           "lb-group",
			Type:           "load-balance",
			URL:            testURL,
			MaxFailedTimes: 2,
			TestTimeout:    5000,
		}, LoadBalanceOption{Strategy: "round-robin"}, p1, []P.ProxyProvider{prov})
		if err != nil {
			t.Fatalf("NewLoadBalance error: %v", err)
		}

		for i := 0; i < 5; i++ {
			_, _ = lb.DialContext(context.Background(), &C.Metadata{})
		}
		time.Sleep(50 * time.Millisecond)
		if prov.healthCheckCalls.Load() != 0 {
			t.Fatalf("LoadBalance should not trigger health check while lid closed, got %d", prov.healthCheckCalls.Load())
		}

		power.SetStateForTest(power.StateActive)
		_, _ = lb.DialContext(context.Background(), &C.Metadata{})
		waitForCondition(t, time.Second, func() bool {
			return prov.healthCheckCalls.Load() >= 1
		})
	})

	t.Run("Fallback mode pauses passive, active, and primary-watch checks when suspended", func(t *testing.T) {
		power.SetStateForTest(power.StateLidClosed)

		pPrimary := newFailingDialProxy("fb-primary", refusedErr)
		pBackup := newFailingDialProxy("fb-backup", dialErr)
		prov := &mockFallbackProvider{name: "fb-prov", proxies: []C.Proxy{pPrimary, pBackup}}

		fb, err := NewFallbackExt(GroupCommonOption{
			Name:           "fb-group",
			Type:           "fallback",
			URL:            testURL,
			Interval:       0,
			MaxFailedTimes: 2,
			TestTimeout:    5000,
		}, FallbackOption{PrimaryCheckInterval: 1}, pPrimary, []P.ProxyProvider{prov})
		if err != nil {
			t.Fatalf("NewFallbackExt error: %v", err)
		}
		defer func() { _ = fb.Close() }()

		// Dial failures while lid closed must not trigger fallbackHealthCheck.
		for i := 0; i < 5; i++ {
			_, _ = fb.DialContext(context.Background(), &C.Metadata{})
		}
		time.Sleep(50 * time.Millisecond)
		if pPrimary.urlTests.Load() != 0 || pBackup.urlTests.Load() != 0 {
			t.Fatalf("Fallback should not run URLTest while lid closed, got primary=%d backup=%d",
				pPrimary.urlTests.Load(), pBackup.urlTests.Load())
		}

		// Simulate primary already down and switched to backup -> primary watcher runs,
		// but ticks while lid closed must NOT probe primary.
		pPrimary.alive.Store(false)
		pPrimary.nextAlive.Store(true)
		fb.ext.core.primaryCheckInterval = 25 * time.Millisecond
		if got := fb.Now(); got != "fb-backup" {
			t.Fatalf("expected fb-backup, got %s", got)
		}
		time.Sleep(90 * time.Millisecond)
		if pPrimary.urlTests.Load() != 0 {
			t.Fatalf("Fallback primary watch should pause while lid closed, got %d calls", pPrimary.urlTests.Load())
		}

		// Open lid -> primary watch resumes and recovers primary without needing restart.
		power.SetStateForTest(power.StateActive)
		waitForCondition(t, time.Second, func() bool {
			return pPrimary.urlTests.Load() >= 1 && fb.Now() == "fb-primary"
		})
	})

	t.Run("Provider HealthCheck pauses when suspended", func(t *testing.T) {
		power.SetStateForTest(power.StateSleeping)

		p1 := newMockFallbackProxy("prov-node-1", true)
		hc := provider.NewHealthCheck([]C.Proxy{p1}, testURL, 1000, 0, false, nil)
		cp, err := provider.NewCompatibleProvider("compat-test", []C.Proxy{p1}, hc)
		if err != nil {
			t.Fatalf("NewCompatibleProvider error: %v", err)
		}

		cp.HealthCheck()
		if p1.urlTests.Load() != 0 {
			t.Fatalf("expected provider HealthCheck skipped while sleeping, got %d", p1.urlTests.Load())
		}

		power.SetStateForTest(power.StateActive)
		cp.HealthCheck()
		if p1.urlTests.Load() != 1 {
			t.Fatalf("expected provider HealthCheck to run after wake, got %d", p1.urlTests.Load())
		}
	})

	t.Run("In-flight Proxy.URLTest error during sleep does not poison alive state", func(t *testing.T) {
		power.SetStateForTest(power.StateSleeping)

		errAdapter := &stubErrorAdapter{
			Base: outbound.NewBase(outbound.BaseOption{Name: "inflight-node", Type: C.Shadowsocks}),
			err:  dialErr,
		}
		proxy := adapter.NewProxy(errAdapter)
		if !proxy.AliveForTestUrl(testURL) {
			t.Fatal("expected newly created proxy to be alive")
		}

		expected, _ := utils.NewUnsignedRanges[uint16]("*")
		_, err := proxy.URLTest(context.Background(), testURL, expected)
		if err == nil {
			t.Fatal("expected error from stubErrorAdapter")
		}
		if !proxy.AliveForTestUrl(testURL) {
			t.Fatal("expected proxy alive state to remain true when URLTest fails during power suspension")
		}

		// After wake, a real error should mark proxy dead as usual.
		power.SetStateForTest(power.StateActive)
		_, _ = proxy.URLTest(context.Background(), testURL, expected)
		if proxy.AliveForTestUrl(testURL) {
			t.Fatal("expected proxy alive state to become false when URLTest fails while active")
		}
	})
}

type stubErrorAdapter struct {
	*outbound.Base
	err error
}

func (s *stubErrorAdapter) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	return nil, s.err
}
