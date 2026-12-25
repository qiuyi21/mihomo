//go:build darwin && cgo

package power

/*
#cgo LDFLAGS: -framework IOKit -framework CoreFoundation
#include <stdint.h>

uint32_t power_monitor_get_state(void);
void power_monitor_prepare(void);
void power_monitor_listen(void);
void power_monitor_stop(void);
*/
import "C"

import (
	"runtime"
	"sync"

	"github.com/metacubex/mihomo/log"
)

var osMonitor struct {
	lifecycleMu sync.Mutex // serializes StartMonitor and StopMonitor
	stateMu     sync.Mutex // guards running and doneCh
	running     bool
	doneCh      chan struct{}
}

//export powerMonitorLog
func powerMonitorLog(level C.int, msg *C.char) {
	text := C.GoString(msg)
	switch log.LogLevel(level) {
	case log.DEBUG:
		log.Debugln("%s", text)
	case log.INFO:
		log.Infoln("%s", text)
	case log.WARNING:
		log.Warnln("%s", text)
	case log.ERROR:
		log.Errorln("%s", text)
	}
}

//export powerMonitorStateChanged
func powerMonitorStateChanged(prev C.uint32_t, curr C.uint32_t) {
	onStateTransition(State(prev), State(curr))
}

func startOSMonitor() {
	osMonitor.lifecycleMu.Lock()
	defer osMonitor.lifecycleMu.Unlock()

	osMonitor.stateMu.Lock()
	if osMonitor.running {
		osMonitor.stateMu.Unlock()
		return
	}

	doneCh := make(chan struct{})
	osMonitor.doneCh = doneCh
	osMonitor.running = true
	C.power_monitor_prepare()
	osMonitor.stateMu.Unlock()

	go func() {
		defer func() {
			osMonitor.stateMu.Lock()
			if osMonitor.doneCh == doneCh {
				osMonitor.running = false
			}
			osMonitor.stateMu.Unlock()
			close(doneCh)
		}()

		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		C.power_monitor_listen()
	}()
}

func stopOSMonitor() {
	osMonitor.lifecycleMu.Lock()
	defer osMonitor.lifecycleMu.Unlock()

	osMonitor.stateMu.Lock()
	if !osMonitor.running {
		osMonitor.stateMu.Unlock()
		return
	}
	doneCh := osMonitor.doneCh
	osMonitor.stateMu.Unlock()

	C.power_monitor_stop()
	<-doneCh
}

func getOSState() State {
	return State(C.power_monitor_get_state())
}
