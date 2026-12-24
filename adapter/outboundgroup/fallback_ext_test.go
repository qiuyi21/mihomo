package outboundgroup

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type mockFallbackProxy struct {
	name      string
	alive     atomic.Bool
	nextAlive atomic.Bool
	urlTests  atomic.Int32
	testDelay time.Duration
	seqMu     sync.Mutex
	resultSeq []bool
}

func newMockFallbackProxy(name string, alive bool) *mockFallbackProxy {
	p := &mockFallbackProxy{name: name}
	p.alive.Store(alive)
	p.nextAlive.Store(alive)
	return p
}

func (m *mockFallbackProxy) Name() string        { return m.name }
func (m *mockFallbackProxy) Type() C.AdapterType { return C.Shadowsocks }
func (m *mockFallbackProxy) Addr() string        { return "127.0.0.1:443" }
func (m *mockFallbackProxy) SupportUDP() bool    { return true }
func (m *mockFallbackProxy) ProxyInfo() C.ProxyInfo {
	return C.ProxyInfo{}
}
func (m *mockFallbackProxy) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]any{"name": m.name})
}
func (m *mockFallbackProxy) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	return nil, errors.New("mock dial error")
}
func (m *mockFallbackProxy) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	return nil, errors.New("mock packet error")
}
func (m *mockFallbackProxy) SupportUOT() bool                      { return false }
func (m *mockFallbackProxy) SupportWithDialer(C.NetWork) C.NetWork { return C.ALLNet }
func (m *mockFallbackProxy) IsL3Protocol(*C.Metadata) bool         { return false }
func (m *mockFallbackProxy) Unwrap(*C.Metadata, bool) C.Proxy      { return nil }
func (m *mockFallbackProxy) Close() error                          { return nil }
func (m *mockFallbackProxy) AliveForTestUrl(url string) bool       { return m.alive.Load() }
func (m *mockFallbackProxy) DelayHistory() []C.DelayHistory        { return nil }
func (m *mockFallbackProxy) ExtraDelayHistories() map[string]C.ProxyState {
	return nil
}
func (m *mockFallbackProxy) LastDelayForTestUrl(url string) uint16 {
	if m.alive.Load() {
		return 10
	}
	return 0xffff
}
func (m *mockFallbackProxy) URLTest(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16]) (uint16, error) {
	if m.testDelay > 0 {
		select {
		case <-time.After(m.testDelay):
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	m.urlTests.Add(1)
	next := m.nextAlive.Load()
	m.seqMu.Lock()
	if len(m.resultSeq) > 0 {
		next = m.resultSeq[0]
		m.resultSeq = m.resultSeq[1:]
	}
	m.seqMu.Unlock()
	m.alive.Store(next)
	if !next {
		return 0, errors.New("unhealthy")
	}
	return 10, nil
}
func (m *mockFallbackProxy) Adapter() C.ProxyAdapter { return m }

type mockFallbackProvider struct {
	name             string
	proxies          []C.Proxy
	healthCheckCalls atomic.Int32
}

func (p *mockFallbackProvider) Name() string               { return p.name }
func (p *mockFallbackProvider) VehicleType() P.VehicleType { return P.HTTP }
func (p *mockFallbackProvider) Type() P.ProviderType       { return P.Proxy }
func (p *mockFallbackProvider) Initial() error             { return nil }
func (p *mockFallbackProvider) Update() error              { return nil }
func (p *mockFallbackProvider) Proxies() []C.Proxy         { return p.proxies }
func (p *mockFallbackProvider) Count() int                 { return len(p.proxies) }
func (p *mockFallbackProvider) Touch()                     {}
func (p *mockFallbackProvider) HealthCheck()               { p.healthCheckCalls.Add(1) }
func (p *mockFallbackProvider) Version() uint32            { return 1 }
func (p *mockFallbackProvider) HealthCheckURL() string     { return "https://www.gstatic.com/generate_204" }
func (p *mockFallbackProvider) RegisterHealthCheckTask(string, utils.IntRanges[uint16], string, uint) {
}

func TestFallbackHealthCheckRespectsFilterAndExcludeFilter(t *testing.T) {
	pPrimary := newMockFallbackProxy("KR-1", true)
	pBackup := newMockFallbackProxy("US-1", true)
	pExcluded := newMockFallbackProxy("KR-exclude", true)
	pUnmatched := newMockFallbackProxy("JP-1", true)

	pd := &mockFallbackProvider{
		name:    "sub",
		proxies: []C.Proxy{pUnmatched, pExcluded, pBackup, pPrimary},
	}

	fb, err := NewFallbackExt(
		GroupCommonOption{
			Name:          "fb",
			Type:          "fallback",
			URL:           "https://www.gstatic.com/generate_204",
			Filter:        "^KR-`^US-",
			ExcludeFilter: "exclude",
			Interval:      0,
			TestTimeout:   1000,
		},
		FallbackOption{},
		pPrimary,
		[]P.ProxyProvider{pd},
	)
	if err != nil {
		t.Fatalf("NewFallback failed: %v", err)
	}
	defer func() { _ = fb.Close() }()

	// Passive/scoped health check must only test filtered proxies, never provider.HealthCheck()
	fb.fallbackHealthCheck()

	if pd.healthCheckCalls.Load() != 0 {
		t.Fatalf("expected provider.HealthCheck not to be called, got %d", pd.healthCheckCalls.Load())
	}
	if pPrimary.urlTests.Load() != 1 || pBackup.urlTests.Load() != 1 {
		t.Fatalf("expected filtered proxies to be tested once, got primary=%d backup=%d",
			pPrimary.urlTests.Load(), pBackup.urlTests.Load())
	}
	if pExcluded.urlTests.Load() != 0 || pUnmatched.urlTests.Load() != 0 {
		t.Fatalf("expected excluded/unmatched proxies not to be tested, got excluded=%d unmatched=%d",
			pExcluded.urlTests.Load(), pUnmatched.urlTests.Load())
	}
}

func TestFallbackPrimaryWatchStartsOnBackupAndStopsOnRecovery(t *testing.T) {
	pPrimary := newMockFallbackProxy("KR-1", false)
	pBackup := newMockFallbackProxy("US-1", true)
	pOther := newMockFallbackProxy("JP-1", true)

	pd := &mockFallbackProvider{
		name:    "sub",
		proxies: []C.Proxy{pOther, pBackup, pPrimary},
	}

	fb, err := NewFallbackExt(
		GroupCommonOption{
			Name:        "fb",
			Type:        "fallback",
			URL:         "https://www.gstatic.com/generate_204",
			Filter:      "^KR-1$`^US-1$",
			Interval:    0, // automatic periodic health check disabled
			TestTimeout: 1000,
		},
		FallbackOption{},
		pPrimary,
		[]P.ProxyProvider{pd},
	)
	if err != nil {
		t.Fatalf("NewFallback failed: %v", err)
	}
	defer func() { _ = fb.Close() }()

	// Speed up primary check interval for unit testing.
	fb.ext.core.primaryCheckInterval = 25 * time.Millisecond

	// Primary is dead, so Now() routes to backup and starts watching primary only.
	if got := fb.Now(); got != "US-1" {
		t.Fatalf("expected backup US-1, got %s", got)
	}

	// Wait for at least one probe on primary while it is still dead.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && pPrimary.urlTests.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if pPrimary.urlTests.Load() == 0 {
		t.Fatalf("expected primary watcher to probe primary proxy")
	}
	if pBackup.urlTests.Load() != 0 || pOther.urlTests.Load() != 0 {
		t.Fatalf("expected primary watcher to probe ONLY primary, got backup=%d other=%d",
			pBackup.urlTests.Load(), pOther.urlTests.Load())
	}

	// Simulate primary recovery: next probe succeeds, watcher must stop automatically.
	pPrimary.nextAlive.Store(true)

	deadline = time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && !pPrimary.AliveForTestUrl(fb.testUrl) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := fb.Now(); got != "KR-1" {
		t.Fatalf("expected switch back to primary KR-1, got %s", got)
	}

	// Confirm watcher stops probing after recovery.
	time.Sleep(80 * time.Millisecond)
	countAfterStop := pPrimary.urlTests.Load()
	time.Sleep(80 * time.Millisecond)
	if pPrimary.urlTests.Load() != countAfterStop {
		t.Fatalf("expected primary watcher to stop after recovery, count grew from %d to %d",
			countAfterStop, pPrimary.urlTests.Load())
	}
}

func TestFallbackActiveHealthCheckOnlyTestsFilteredProxies(t *testing.T) {
	pPrimary := newMockFallbackProxy("KR-1", true)
	pExcluded := newMockFallbackProxy("KR-bad", true)

	pd := &mockFallbackProvider{
		name:    "sub",
		proxies: []C.Proxy{pPrimary, pExcluded},
	}

	fb, err := NewFallbackExt(
		GroupCommonOption{
			Name:          "fb",
			Type:          "fallback",
			URL:           "https://www.gstatic.com/generate_204",
			Filter:        "^KR-",
			ExcludeFilter: "bad",
			Interval:      1, // automatic periodic health check enabled
			Lazy:          false,
			TestTimeout:   1000,
		},
		FallbackOption{},
		pPrimary,
		[]P.ProxyProvider{pd},
	)
	if err != nil {
		t.Fatalf("NewFallback failed: %v", err)
	}
	defer func() { _ = fb.Close() }()

	fb.ext.core.interval = 25 * time.Millisecond
	// First touch starts active periodic health check.
	_ = fb.findAliveProxy(true)

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && pPrimary.urlTests.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if pPrimary.urlTests.Load() == 0 {
		t.Fatalf("expected active health check to probe filtered primary proxy")
	}
	if pExcluded.urlTests.Load() != 0 {
		t.Fatalf("expected excluded proxy not to be probed, got %d", pExcluded.urlTests.Load())
	}
}

func TestFallbackExtFinalizerStopsBackgroundGoroutines(t *testing.T) {
	pPrimary := newMockFallbackProxy("KR-1", false)
	pBackup := newMockFallbackProxy("US-1", true)
	pd := &mockFallbackProvider{
		name:    "sub",
		proxies: []C.Proxy{pPrimary, pBackup},
	}

	var coreCtx context.Context
	func() {
		fb, err := NewFallbackExt(
			GroupCommonOption{
				Name:        "fb-gc",
				Type:        "fallback",
				URL:         "https://www.gstatic.com/generate_204",
				Interval:    0,
				TestTimeout: 1000,
			},
			FallbackOption{},
			pPrimary,
			[]P.ProxyProvider{pd},
		)
		if err != nil {
			t.Fatalf("NewFallback failed: %v", err)
		}
		fb.ext.core.primaryCheckInterval = 20 * time.Millisecond
		coreCtx = fb.ext.core.ctx

		if got := fb.Now(); got != "US-1" {
			t.Fatalf("expected backup US-1, got %s", got)
		}

		// Ensure watcher is actively running before fb goes out of scope.
		deadline := time.Now().Add(500 * time.Millisecond)
		for time.Now().Before(deadline) && pPrimary.urlTests.Load() == 0 {
			time.Sleep(10 * time.Millisecond)
		}
		if pPrimary.urlTests.Load() == 0 {
			t.Fatalf("expected primary watcher to start before GC")
		}
	}()

	// Trigger GC cycles; outer fallbackExt must be collected and cancel coreCtx.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		select {
		case <-coreCtx.Done():
			return
		default:
			time.Sleep(10 * time.Millisecond)
		}
	}
	t.Fatalf("expected fallbackExt finalizer to cancel background goroutines after Fallback becomes unreachable")
}

func TestFallbackSelectedConcurrentAccessNoRace(t *testing.T) {
	pPrimary := newMockFallbackProxy("KR-1", false)
	pBackup := newMockFallbackProxy("US-1", true)
	pd := &mockFallbackProvider{
		name:    "sub",
		proxies: []C.Proxy{pPrimary, pBackup},
	}

	fb, err := NewFallbackExt(
		GroupCommonOption{
			Name:        "fb-race",
			Type:        "fallback",
			URL:         "https://www.gstatic.com/generate_204",
			Interval:    0,
			TestTimeout: 1000,
		},
		FallbackOption{},
		pPrimary,
		[]P.ProxyProvider{pd},
	)
	if err != nil {
		t.Fatalf("NewFallback failed: %v", err)
	}
	defer func() { _ = fb.Close() }()

	fb.ext.core.primaryCheckInterval = 5 * time.Millisecond

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if id%2 == 0 {
						_ = fb.Set("US-1")
						fb.ForceSet("")
					} else {
						_ = fb.Now()
						_, _ = fb.MarshalJSON()
					}
				}
			}
		}(i)
	}

	time.Sleep(150 * time.Millisecond)
	close(stop)
	wg.Wait()
}

func TestParseProxyGroupFallbackWithProxiesRespectsIntervalZero(t *testing.T) {
	pCompat := newMockFallbackProxy("COMPATIBLE", true)
	pPrimary := newMockFallbackProxy("KR-1", false)
	pBackup := newMockFallbackProxy("US-1", true)

	proxyMap := map[string]C.Proxy{
		"COMPATIBLE": pCompat,
		"KR-1":       pPrimary,
		"US-1":       pBackup,
	}
	providersMap := map[string]P.ProxyProvider{}

	group, err := ParseProxyGroup(
		map[string]any{
			"name":     "fb-proxies",
			"type":     "fallback",
			"proxies":  []string{"KR-1", "US-1"},
			"url":      "https://www.gstatic.com/generate_204",
			"interval": 0,
		},
		proxyMap,
		providersMap,
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("ParseProxyGroup failed: %v", err)
	}

	fb, ok := group.(*Fallback)
	if !ok {
		t.Fatalf("expected *Fallback, got %T", group)
	}
	defer func() { _ = fb.Close() }()

	if fb.ext.core.autoHealthCheck() {
		t.Fatalf("expected autoHealthCheck to be false when interval is 0, got interval=%s", fb.ext.core.interval)
	}
	if err := providersMap["fb-proxies"].Initial(); err != nil {
		t.Fatalf("CompatibleProvider.Initial failed: %v", err)
	}
	// CompatibleProvider must NOT start an immediate background check for fallback.
	time.Sleep(50 * time.Millisecond)
	if pPrimary.urlTests.Load() != 0 || pBackup.urlTests.Load() != 0 {
		t.Fatalf("expected CompatibleProvider not to auto-probe fallback proxies, got primary=%d backup=%d",
			pPrimary.urlTests.Load(), pBackup.urlTests.Load())
	}
}

func TestFallbackHealthCheckDeduplicatesConcurrentChecks(t *testing.T) {
	pPrimary := newMockFallbackProxy("KR-1", true)
	pPrimary.testDelay = 60 * time.Millisecond
	pBackup := newMockFallbackProxy("US-1", true)
	pBackup.testDelay = 60 * time.Millisecond

	pd := &mockFallbackProvider{
		name:    "sub",
		proxies: []C.Proxy{pPrimary, pBackup},
	}

	fb, err := NewFallbackExt(
		GroupCommonOption{
			Name:        "fb-dedup",
			Type:        "fallback",
			URL:         "https://www.gstatic.com/generate_204",
			Interval:    1,
			TestTimeout: 1000,
		},
		FallbackOption{},
		pPrimary,
		[]P.ProxyProvider{pd},
	)
	if err != nil {
		t.Fatalf("NewFallback failed: %v", err)
	}
	defer func() { _ = fb.Close() }()

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fb.ext.core.checkFilteredProxies()
		}()
	}
	wg.Wait()

	if pPrimary.urlTests.Load() != 1 || pBackup.urlTests.Load() != 1 {
		t.Fatalf("expected concurrent health checks to be deduplicated to 1 run, got primary=%d backup=%d",
			pPrimary.urlTests.Load(), pBackup.urlTests.Load())
	}
}

func TestFallbackHealthCheckConfirmsPrimaryAliveDoesNotSwitch(t *testing.T) {
	pPrimary := newMockFallbackProxy("KR-1", true)
	// 1st probe fails transiently, 2nd confirmation probe succeeds.
	pPrimary.resultSeq = []bool{false, true}
	pPrimary.testDelay = 30 * time.Millisecond
	pBackup := newMockFallbackProxy("US-1", true)

	pd := &mockFallbackProvider{
		name:    "sub",
		proxies: []C.Proxy{pPrimary, pBackup},
	}

	fb, err := NewFallbackExt(
		GroupCommonOption{
			Name:        "fb-confirm-alive",
			Type:        "fallback",
			URL:         "https://www.gstatic.com/generate_204",
			Interval:    0,
			TestTimeout: 1000,
		},
		FallbackOption{},
		pPrimary,
		[]P.ProxyProvider{pd},
	)
	if err != nil {
		t.Fatalf("NewFallbackExt failed: %v", err)
	}
	defer func() { _ = fb.Close() }()

	done := make(chan struct{})
	go func() {
		defer close(done)
		fb.fallbackHealthCheck()
	}()

	// Even during the confirmation window after the 1st probe fails, Now() must stay on primary.
	for {
		select {
		case <-done:
			goto finished
		default:
			if got := fb.Now(); got != "KR-1" {
				t.Fatalf("expected fallback to stay on primary KR-1 during confirmation window, got %s", got)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

finished:
	if pPrimary.urlTests.Load() != 2 {
		t.Fatalf("expected primary to be probed twice (initial + confirm), got %d", pPrimary.urlTests.Load())
	}
	if pBackup.urlTests.Load() != 1 {
		t.Fatalf("expected backup to be probed once, got %d", pBackup.urlTests.Load())
	}
	if got := fb.Now(); got != "KR-1" {
		t.Fatalf("expected fallback to stay on primary KR-1 after confirmation succeeded, got %s", got)
	}
}

func TestFallbackHealthCheckConfirmsPrimaryDeadSwitchesToBackup(t *testing.T) {
	pPrimary := newMockFallbackProxy("KR-1", true)
	pPrimary.resultSeq = []bool{false, false}
	pPrimary.nextAlive.Store(false)
	pBackup := newMockFallbackProxy("US-1", true)

	pd := &mockFallbackProvider{
		name:    "sub",
		proxies: []C.Proxy{pPrimary, pBackup},
	}

	fb, err := NewFallbackExt(
		GroupCommonOption{
			Name:        "fb-confirm-dead",
			Type:        "fallback",
			URL:         "https://www.gstatic.com/generate_204",
			Interval:    0,
			TestTimeout: 1000,
		},
		FallbackOption{},
		pPrimary,
		[]P.ProxyProvider{pd},
	)
	if err != nil {
		t.Fatalf("NewFallbackExt failed: %v", err)
	}
	defer func() { _ = fb.Close() }()

	fb.ext.core.primaryCheckInterval = 25 * time.Millisecond
	fb.fallbackHealthCheck()

	if pPrimary.urlTests.Load() != 2 {
		t.Fatalf("expected primary to be probed twice (initial + confirm), got %d", pPrimary.urlTests.Load())
	}

	// Without any subsequent traffic/Now() call, primaryWatch must already be running.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && pPrimary.urlTests.Load() < 3 {
		time.Sleep(10 * time.Millisecond)
	}
	if pPrimary.urlTests.Load() < 3 {
		t.Fatalf("expected primaryWatch to start immediately after primary confirmed dead, got urlTests=%d", pPrimary.urlTests.Load())
	}

	if got := fb.Now(); got != "US-1" {
		t.Fatalf("expected fallback to switch to backup US-1 after primary confirmed dead, got %s", got)
	}
}
