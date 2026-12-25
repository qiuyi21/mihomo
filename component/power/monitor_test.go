package power

import (
	"sync"
	"testing"
	"time"
)

func TestStateBitmaskAndString(t *testing.T) {
	if StateActive.IsSleeping() || StateActive.IsLidClosed() || StateActive.IsSuspended() {
		t.Fatalf("expected StateActive not suspended, got %v", StateActive)
	}
	if got := StateActive.String(); got != "active" {
		t.Fatalf("expected active, got %q", got)
	}

	if !StateSleeping.IsSleeping() || StateSleeping.IsLidClosed() || !StateSleeping.IsSuspended() {
		t.Fatalf("unexpected flags for StateSleeping")
	}
	if got := StateSleeping.String(); got != "sleeping" {
		t.Fatalf("expected sleeping, got %q", got)
	}

	if StateLidClosed.IsSleeping() || !StateLidClosed.IsLidClosed() || !StateLidClosed.IsSuspended() {
		t.Fatalf("unexpected flags for StateLidClosed")
	}
	if got := StateLidClosed.String(); got != "lid-closed" {
		t.Fatalf("expected lid-closed, got %q", got)
	}

	both := StateSleeping | StateLidClosed
	if !both.IsSleeping() || !both.IsLidClosed() || !both.IsSuspended() {
		t.Fatalf("unexpected flags for combined state")
	}
	if got := both.String(); got != "sleeping|lid-closed" {
		t.Fatalf("expected sleeping|lid-closed, got %q", got)
	}
}

func TestWakeGracePeriodLifecycle(t *testing.T) {
	defer ResetForTest()

	now := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	nowFunc.Store(&clock)
	SetWakeGracePeriod(5 * time.Second)

	SetStateForTest(StateActive)
	if ShouldPauseHealthCheck() {
		t.Fatal("expected active state not paused")
	}

	// Enter sleep -> paused immediately.
	SetStateForTest(StateSleeping | StateLidClosed)
	if !ShouldPauseHealthCheck() {
		t.Fatal("expected paused while sleeping and lid closed")
	}

	// Dark wake while lid still closed -> still paused.
	SetStateForTest(StateLidClosed)
	if !ShouldPauseHealthCheck() {
		t.Fatal("expected still paused while lid closed after dark wake")
	}

	// Open lid -> enters wake grace period (5s).
	SetStateForTest(StateActive)
	if !ShouldPauseHealthCheck() {
		t.Fatal("expected paused during post-wake grace period")
	}

	// Advance 4s -> still inside grace period.
	mu.Lock()
	now = now.Add(4 * time.Second)
	mu.Unlock()
	if !ShouldPauseHealthCheck() {
		t.Fatal("expected still paused at 4s into 5s grace period")
	}

	// Advance another 1s -> grace period expired, resumed.
	mu.Lock()
	now = now.Add(1 * time.Second)
	mu.Unlock()
	if ShouldPauseHealthCheck() {
		t.Fatal("expected resumed after 5s grace period")
	}

	// Re-enter lid closed during grace period and wake again -> fresh grace window.
	SetStateForTest(StateLidClosed)
	SetStateForTest(StateActive)
	mu.Lock()
	now = now.Add(2 * time.Second)
	mu.Unlock()
	if !ShouldPauseHealthCheck() {
		t.Fatal("expected paused during second grace window")
	}
	SetStateForTest(StateSleeping)
	if !ShouldPauseHealthCheck() {
		t.Fatal("expected paused when re-sleeping during grace period")
	}
	SetStateForTest(StateActive)
	mu.Lock()
	now = now.Add(4 * time.Second)
	mu.Unlock()
	if !ShouldPauseHealthCheck() {
		t.Fatal("expected refreshed grace period after second wake")
	}
	mu.Lock()
	now = now.Add(2 * time.Second)
	mu.Unlock()
	if ShouldPauseHealthCheck() {
		t.Fatal("expected resumed after refreshed grace period")
	}
}

func TestMonitorStartStopLifecycleStress(t *testing.T) {
	// Idempotent stop before start.
	StopMonitor()

	// Immediate start/stop stress test to verify zero deadlock or race.
	for i := 0; i < 10; i++ {
		StartMonitor()
		StartMonitor() // idempotent
		StopMonitor()
		StopMonitor() // idempotent
	}

	// Start, let runloop actually enter, then concurrently stop from multiple goroutines.
	StartMonitor()
	time.Sleep(30 * time.Millisecond)

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			StopMonitor()
		}()
	}
	wg.Wait()
}
