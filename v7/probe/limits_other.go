//go:build !linux

package probe

import (
	"runtime"

	"mycelium/v7/contract"
)

func resourcesFor(_ string, ram contract.Pool, _ bool) resources {
	return resources{ram: ram, cores: runtime.NumCPU()}
}
