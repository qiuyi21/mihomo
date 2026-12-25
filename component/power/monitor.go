package power

import (
	"strings"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/log"
)

// State represents the OS power and lid state as a bitmask.
type State uint32

const (
	StateActive    State = 0
	StateSleeping  State = 1 << 0
	StateLidClosed State = 1 << 1
)

func (s State) IsSleeping() bool {
	return s&StateSleeping != 0
}

func (s State) IsLidClosed() bool {
	return s&StateLidClosed != 0
}

func (s State) IsSuspended() bool {
	return s&(StateSleeping|StateLidClosed) != 0
}

func (s State) String() string {
	if !s.IsSuspended() {
		return "active"
	}
	var parts []string
	if s.IsSleeping() {
		parts = append(parts, "sleeping")
	}
	if s.IsLidClosed() {
		parts = append(parts, "lid-closed")
	}
	return strings.Join(parts, "|")
}

const defaultWakeGracePeriod = 5 * time.Second

var (
	wakeGracePeriodNanos atomic.Int64
	resumeUntil          atomic.Pointer[time.Time]

	// Test override hooks (0 = disabled, uses real OS state).
	testStateOverride atomic.Uint32
	testOverrideOn    atomic.Bool
	nowFunc           atomic.Pointer[func() time.Time]
)

func init() {
	wakeGracePeriodNanos.Store(int64(defaultWakeGracePeriod))
	fn := time.Now
	nowFunc.Store(&fn)
}

func currentTime() time.Time {
	if fn := nowFunc.Load(); fn != nil && *fn != nil {
		return (*fn)()
	}
	return time.Now()
}

// GetState returns the current OS power/lid state (or test override state).
func GetState() State {
	if testOverrideOn.Load() {
		return State(testStateOverride.Load())
	}
	return getOSState()
}

// ShouldPauseHealthCheck reports whether health checks and dial-failure
// accumulation should be paused (system sleeping, lid closed, or within
// the post-wake network stabilization grace period).
func ShouldPauseHealthCheck() bool {
	if GetState().IsSuspended() {
		return true
	}
	if until := resumeUntil.Load(); until != nil && currentTime().Before(*until) {
		return true
	}
	return false
}

// StartMonitor starts listening to OS power/lid events (idempotent).
func StartMonitor() {
	startOSMonitor()
}

// StopMonitor stops listening to OS power/lid events (idempotent).
func StopMonitor() {
	stopOSMonitor()
}

// SetWakeGracePeriod configures the post-wake stabilization window.
// Non-positive values disable the grace period.
func SetWakeGracePeriod(d time.Duration) {
	if d < 0 {
		d = 0
	}
	wakeGracePeriodNanos.Store(int64(d))
}

// onStateTransition updates wake grace timing and logs meaningful transitions.
func onStateTransition(prev, curr State) {
	if prev == curr {
		return
	}
	if curr.IsSuspended() {
		resumeUntil.Store(nil)
		log.Debugln("[Power] system state changed: %s -> %s, pause health checks and dial error counting", prev, curr)
		return
	}
	if prev.IsSuspended() && !curr.IsSuspended() {
		grace := time.Duration(wakeGracePeriodNanos.Load())
		if grace > 0 {
			until := currentTime().Add(grace)
			resumeUntil.Store(&until)
			log.Debugln("[Power] system state changed: %s -> %s, resume health checks after %s grace period", prev, curr, grace)
		} else {
			resumeUntil.Store(nil)
			log.Debugln("[Power] system state changed: %s -> %s, resume health checks immediately", prev, curr)
		}
	}
}

// SetStateForTest overrides the power state in tests and triggers transition logic.
func SetStateForTest(curr State) {
	prev := GetState()
	testStateOverride.Store(uint32(curr))
	testOverrideOn.Store(true)
	onStateTransition(prev, curr)
}

// ResetForTest clears test state overrides and resets the wake grace period.
func ResetForTest() {
	testOverrideOn.Store(false)
	testStateOverride.Store(0)
	resumeUntil.Store(nil)
	wakeGracePeriodNanos.Store(int64(defaultWakeGracePeriod))
	fn := time.Now
	nowFunc.Store(&fn)
}
