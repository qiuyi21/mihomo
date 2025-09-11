package osutil

type PowerState int32

func (s PowerState) IsSlept() bool { return s&1 != 0 }

func (s PowerState) IsClamClosed() bool { return s&2 != 0 }
