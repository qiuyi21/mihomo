package outboundgroup

import (
	"time"

	"github.com/metacubex/mihomo/component/power"
	"github.com/metacubex/mihomo/log"
)

// shouldSkipDialFailed reports whether dial failures should be ignored due to
// system sleep, lid closure, post-wake grace period, or local network offline.
// When skipped, any stale failure count is cleared so transient pre-sleep or
// pre-disconnect errors cannot combine with later errors into a false failover.
func (gb *GroupBase) shouldSkipDialFailed(err error) bool {
	if !power.ShouldPauseHealthCheck() && !power.IsNetworkOfflineError(err) {
		return false
	}

	gb.failedTestMux.Lock()
	if gb.failedTimes != 0 {
		log.Debugln("ProxyGroup: %s reset failed count (%d -> 0) while power suspended or network offline", gb.Name(), gb.failedTimes)
		gb.failedTimes = 0
		gb.failedTime = time.Time{}
	}
	gb.failedTestMux.Unlock()
	return true
}

// shouldSkipHealthCheck reports whether group health checks should be paused.
func (gb *GroupBase) shouldSkipHealthCheck() bool {
	if !power.ShouldPauseHealthCheck() {
		return false
	}
	log.Debugln("ProxyGroup: %s skip health check while power suspended (%s)", gb.Name(), power.GetState())
	return true
}
