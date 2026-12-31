//go:build !linux

package probe

import (
	"runtime"

	"mycelium/v7/contract"
)

type resourceLimits struct{}

func (*resourceLimits) read(_ string, ram contract.Pool, _ bool) resources {
	return resources{ram: ram, cores: runtime.NumCPU()}
}
