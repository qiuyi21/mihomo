package outboundgroup

import (
	"context"
	"runtime"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/singledo"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/power"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/log"

	"golang.org/x/sync/errgroup"
)

const defaultPrimaryCheckInterval = 60 * time.Second

// fallbackExt is an outer GC-tracked handle whose finalizer stops background
// goroutines when Fallback is replaced (e.g. during config reload).
// Background goroutines only reference fallbackExtCore and never hold a
// reference back to fallbackExt or Fallback, preventing GC cycles.
type fallbackExt struct {
	core *fallbackExtCore
}

// fallbackExtCore encapsulates isolated health-check extensions for Fallback:
//  1. Active and passive health checks only test proxies remaining after filter / exclude-filter,
//     with singledo deduplication when active and passive checks overlap.
//  2. When automatic periodic health checks are disabled (interval == 0) and a backup proxy is
//     active (not manually fixed), a dedicated periodic watcher probes only the primary proxy
//     and stops once it recovers.
type fallbackExtCore struct {
	gb                   *GroupBase
	selected             *atomic.TypedValue[string]
	testUrl              string
	ctx                  context.Context
	cancel               context.CancelFunc
	expectedStatus       utils.IntRanges[uint16]
	interval             time.Duration
	lazy                 bool
	primaryCheckInterval time.Duration
	lastTouch            atomic.TypedValue[time.Time]
	lastBackup           atomic.TypedValue[string]
	singleDo             *singledo.Single[struct{}]
	confirmingPrimary    atomic.Bool

	activeOnce sync.Once

	primaryMu     sync.Mutex
	primaryCancel context.CancelFunc
	primaryGen    uint64
}

func NewFallbackExt(option GroupCommonOption, fallbackOption FallbackOption, emptyFallback C.Proxy, providers []P.ProxyProvider) (*Fallback, error) {
	fb, err := NewFallback(option, fallbackOption, emptyFallback, providers)
	if err != nil {
		return nil, err
	}
	fb.ext = newFallbackExt(fb.GroupBase, fb.selected, option, fallbackOption)
	return fb, nil
}

func newFallbackExt(gb *GroupBase, selected *atomic.TypedValue[string], option GroupCommonOption, fallbackOption FallbackOption) *fallbackExt {
	ctx, cancel := context.WithCancel(context.Background())
	expectedStatus, _ := utils.NewUnsignedRanges[uint16](option.ExpectedStatus)

	primaryInterval := time.Duration(fallbackOption.PrimaryCheckInterval) * time.Second
	if primaryInterval <= 0 {
		primaryInterval = defaultPrimaryCheckInterval
	}

	core := &fallbackExtCore{
		gb:                   gb,
		selected:             selected,
		testUrl:              option.URL,
		ctx:                  ctx,
		cancel:               cancel,
		expectedStatus:       expectedStatus,
		interval:             time.Duration(option.Interval) * time.Second,
		lazy:                 option.Lazy,
		primaryCheckInterval: primaryInterval,
		singleDo:             singledo.NewSingle[struct{}](time.Second),
	}
	ext := &fallbackExt{core: core}
	runtime.SetFinalizer(ext, (*fallbackExt).close)
	return ext
}

func (e *fallbackExt) close() {
	if e == nil {
		return
	}
	runtime.SetFinalizer(e, nil)
	if e.core != nil {
		e.core.close()
	}
}

func (c *fallbackExtCore) close() {
	if c == nil {
		return
	}
	c.stopPrimaryWatch()
	c.cancel()
}

func (c *fallbackExtCore) autoHealthCheck() bool {
	return c != nil && c.interval > 0
}

// Close releases background health-check goroutines owned by Fallback.
func (f *Fallback) Close() error {
	if f.ext != nil {
		f.ext.close()
	}
	return nil
}

// fallbackHealthCheck runs a passive/scoped health check ONLY on filtered proxies
// (respecting filter, exclude-filter, and exclude-type) instead of all provider proxies.
func (f *Fallback) fallbackHealthCheck() {
	if f.ext == nil || f.ext.core == nil {
		f.GroupBase.healthCheck()
		return
	}
	if f.shouldSkipHealthCheck() {
		return
	}
	if f.failedTesting.Load() {
		return
	}

	f.failedTesting.Store(true)
	defer func() {
		f.failedTesting.Store(false)
		f.failedTimes = 0
	}()

	f.ext.core.checkFilteredProxies()
}

func (c *fallbackExtCore) checkFilteredProxies() {
	if c == nil || c.gb == nil || c.testUrl == "" {
		return
	}
	if power.ShouldPauseHealthCheck() {
		log.Debugln("Fallback [%s] skip filtered health check while power suspended (%s)", c.gb.Name(), power.GetState())
		return
	}
	_, _, _ = c.singleDo.Do(func() (struct{}, error) {
		proxies := c.gb.GetProxies(false)
		if len(proxies) == 0 {
			return struct{}{}, nil
		}

		timeout := time.Duration(c.gb.testTimeout) * time.Millisecond
		if timeout <= 0 {
			timeout = 5 * time.Second
		}

		primary := proxies[0]
		primaryWasAlive := len(proxies) > 1 && primary.AliveForTestUrl(c.testUrl)
		if primaryWasAlive {
			c.confirmingPrimary.Store(true)
			defer c.confirmingPrimary.Store(false)
		}

		eg := new(errgroup.Group)
		eg.SetLimit(10)
		for _, proxy := range proxies {
			p := proxy
			eg.Go(func() error {
				ctx, cancel := context.WithTimeout(c.ctx, timeout)
				defer cancel()
				_, _ = p.URLTest(ctx, c.testUrl, c.expectedStatus)
				return nil
			})
		}
		_ = eg.Wait()

		// 若主节点在本轮过滤探测中失活，再次单独探测主节点确认是否真的失活；
		// 若二次确认仍存活则保持主节点不切换，避免偶发抖动导致误切备节点。
		if primaryWasAlive && !primary.AliveForTestUrl(c.testUrl) && c.ctx.Err() == nil && !power.ShouldPauseHealthCheck() {
			log.Debugln("Fallback [%s] primary proxy [%s] failed initial check, re-probing to confirm", c.gb.Name(), primary.Name())
			ctx, cancel := context.WithTimeout(c.ctx, timeout)
			_, _ = primary.URLTest(ctx, c.testUrl, c.expectedStatus)
			cancel()
			// 先释放 confirmingPrimary，再启动 primaryWatch，避免并发 findAliveProxy
			// 读到 confirmingPrimary==true 选中主节点并误触发 stopPrimaryWatch。
			c.confirmingPrimary.Store(false)
			if primary.AliveForTestUrl(c.testUrl) {
				c.stopPrimaryWatch()
				log.Debugln("Fallback [%s] primary proxy [%s] confirmed alive, stay on primary", c.gb.Name(), primary.Name())
			} else if !c.autoHealthCheck() && len(c.selected.Load()) == 0 && c.hasAliveBackup(proxies) {
				c.ensurePrimaryWatch()
			}
		}
		return struct{}{}, nil
	})
}

func (f *Fallback) isConfirmingPrimary() bool {
	return f.ext != nil && f.ext.core != nil && f.ext.core.confirmingPrimary.Load()
}

func (c *fallbackExtCore) hasAliveBackup(proxies []C.Proxy) bool {
	for _, p := range proxies[1:] {
		if p.AliveForTestUrl(c.testUrl) {
			return true
		}
	}
	return false
}

func (f *Fallback) onSelectProxy(proxies []C.Proxy, selected C.Proxy, touch bool) {
	if f.ext == nil || f.ext.core == nil {
		return
	}
	c := f.ext.core
	if touch {
		c.lastTouch.Store(time.Now())
		if c.autoHealthCheck() {
			c.ensureActiveHealthCheck()
		}
	}

	// Treat as fallback to a backup proxy only when not manually fixed on a node
	// and currently routed to a non-primary proxy.
	if len(proxies) > 1 && len(c.selected.Load()) == 0 && selected != nil && selected.Name() != proxies[0].Name() {
		if !c.confirmingPrimary.Load() {
			backupName := selected.Name()
			if c.lastBackup.Load() != backupName && c.lastBackup.Swap(backupName) != backupName {
				log.Infoln("Fallback [%s] switched to backup proxy [%s] (primary: [%s])", c.gb.Name(), backupName, proxies[0].Name())
			}
			if !c.autoHealthCheck() {
				c.ensurePrimaryWatch()
			}
		}
		return
	}

	if c.lastBackup.Load() != "" {
		prevBackup := c.lastBackup.Swap("")
		if prevBackup != "" && len(proxies) > 0 && len(c.selected.Load()) == 0 && selected != nil && selected.Name() == proxies[0].Name() && proxies[0].AliveForTestUrl(c.testUrl) {
			log.Infoln("Fallback [%s] switched back to primary proxy [%s] (from backup: [%s])", c.gb.Name(), proxies[0].Name(), prevBackup)
		}
	}
	if !c.autoHealthCheck() && len(proxies) > 0 && selected != nil && selected.Name() == proxies[0].Name() {
		c.stopPrimaryWatch()
	}
}

func (c *fallbackExtCore) ensureActiveHealthCheck() {
	c.activeOnce.Do(func() {
		go func() {
			ticker := time.NewTicker(c.interval)
			defer ticker.Stop()

			for {
				select {
				case <-ticker.C:
					lastTouch := c.lastTouch.Load()
					if !c.lazy || time.Since(lastTouch) < c.interval {
						c.checkFilteredProxies()
					}
				case <-c.ctx.Done():
					return
				}
			}
		}()
	})
}

func (c *fallbackExtCore) ensurePrimaryWatch() {
	c.primaryMu.Lock()
	if c.primaryCancel != nil {
		c.primaryMu.Unlock()
		return
	}
	watchCtx, cancel := context.WithCancel(c.ctx)
	c.primaryGen++
	gen := c.primaryGen
	c.primaryCancel = cancel
	c.primaryMu.Unlock()

	log.Debugln("Fallback [%s] start periodic health check on primary proxy (interval: %s)", c.gb.Name(), c.primaryCheckInterval)

	go func() {
		ticker := time.NewTicker(c.primaryCheckInterval)
		defer func() {
			ticker.Stop()
			c.clearPrimaryWatch(gen, cancel)
		}()

		for {
			select {
			case <-ticker.C:
				if power.ShouldPauseHealthCheck() {
					log.Debugln("Fallback [%s] skip primary proxy health check while power suspended (%s)", c.gb.Name(), power.GetState())
					continue
				}
				proxies := c.gb.GetProxies(false)
				if len(proxies) == 0 || len(c.selected.Load()) != 0 {
					return
				}
				primary := proxies[0]
				if primary.AliveForTestUrl(c.testUrl) {
					return
				}

				timeout := time.Duration(c.gb.testTimeout) * time.Millisecond
				if timeout <= 0 {
					timeout = 5 * time.Second
				}
				testCtx, testCancel := context.WithTimeout(watchCtx, timeout)
				_, _ = primary.URLTest(testCtx, c.testUrl, c.expectedStatus)
				testCancel()

				if primary.AliveForTestUrl(c.testUrl) {
					log.Debugln("Fallback [%s] primary proxy [%s] recovered, stop primary health check", c.gb.Name(), primary.Name())
					return
				}
			case <-watchCtx.Done():
				return
			}
		}
	}()
}

func (c *fallbackExtCore) stopPrimaryWatch() {
	if c == nil {
		return
	}
	c.primaryMu.Lock()
	cancel := c.primaryCancel
	c.primaryCancel = nil
	c.primaryMu.Unlock()

	if cancel != nil {
		cancel()
	}
}

func (c *fallbackExtCore) clearPrimaryWatch(gen uint64, cancel context.CancelFunc) {
	c.primaryMu.Lock()
	if c.primaryGen == gen {
		c.primaryCancel = nil
	}
	c.primaryMu.Unlock()
	cancel()
}
