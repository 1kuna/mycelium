//go:build !linux

package probe

import (
	"runtime"

	"mycelium/v7/contract"
)

func localCPU(string) (cpuSource, error) { return cpuSource{cores: runtime.NumCPU()}, nil }

func jobRAM(string) (uint64, error) { return totalRAM() }

func (s cpuSource) ticks() (uint64, uint64, error) { return readCPU() }

func scopedMemory(string) (contract.Pool, string, error) {
	p, err := hostMemory()
	return p, "", err
}

func (*pressureReading) use(string) {}
