package outboundgroup

import "github.com/metacubex/mihomo/adapter/outboundgroup/osutil"

func Shutdown() {
	osutil.StopListenPowerEvent()
}
