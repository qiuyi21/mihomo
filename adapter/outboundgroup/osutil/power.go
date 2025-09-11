//go:build darwin

package osutil

/*
#cgo LDFLAGS: -framework IOKit
int get_power_state();
void listen_power_event();
void stop_listen_power_event();
*/
import "C"

import (
	"github.com/metacubex/mihomo/log"
	"runtime"
	"sync"
	"sync/atomic"
)

var _runonce struct {
	done  atomic.Uint32
	m     sync.Mutex
	endCh chan struct{}
}

//export printGoLog
func printGoLog(typ int32, msg *C.char) {
	switch log.LogLevel(typ) {
	case log.DEBUG:
		log.Debugln("%s", C.GoString(msg))
	case log.INFO:
		log.Infoln("%s", C.GoString(msg))
	case log.WARNING:
		log.Warnln("%s", C.GoString(msg))
	case log.ERROR:
		log.Errorln("%s", C.GoString(msg))
	default:
	}
}

func ListenPowerEvent() {
	if _runonce.done.Load() != 0 {
		return
	}
	_runonce.m.Lock()
	defer _runonce.m.Unlock()
	if _runonce.done.Load() == 0 {
		_runonce.endCh = make(chan struct{})
		defer _runonce.done.Store(1)
		go func() {
			defer close(_runonce.endCh)
			runtime.LockOSThread()
			C.listen_power_event()
			runtime.UnlockOSThread()
		}()
	}
}

func StopListenPowerEvent() {
	C.stop_listen_power_event()

	_runonce.m.Lock()
	done := _runonce.done.Load()
	_runonce.m.Unlock()
	if done != 0 {
		<-_runonce.endCh
	}
}

func GetPowerState() PowerState { return PowerState(C.get_power_state()) }
