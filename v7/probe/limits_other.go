//go:build !linux

package probe

import "runtime"

type resourceLimits struct{}

func (*resourceLimits) read(string) resources { return resources{cores: runtime.NumCPU()} }
