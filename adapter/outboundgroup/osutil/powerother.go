//go:build !darwin

package osutil

func ListenPowerEvent() {}

func StopListenPowerEvent() {}

func GetPowerState() PowerState { return 0 }
