//go:build !darwin || !cgo

package power

func startOSMonitor() {}

func stopOSMonitor() {}

func getOSState() State { return StateActive }
