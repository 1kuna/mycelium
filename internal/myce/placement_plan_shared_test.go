package myce

import (
	"fmt"
)

func sharedSpec(priority string, gb float64) Spec {
	s := spec(priority)
	s.Needs.MemoryGB, s.Needs.HostMemoryGB = gb, 1
	s.Name = fmt.Sprintf("batch-%g-gib", gb)
	return s
}

// A unified CUDA host whose one GPU draws from the host pool (#538). The 40 GiB
// device budget (56 GiB less its 16 GiB reserve) holds a 17 GiB and a 13 GiB job, but not a 25 GiB third beside them.
func sharedUnifiedMachine() Machine {
	m := cpuMachine("unified", "unified-host", "cuda", 16, 101)
	m.CapabilityProfile.Arch, m.CapabilityProfile.MemoryLayout = "arm64", "unified"
	m.CapabilityProfile.SystemMemoryBytes = 128 << 30
	m.MemoryObservation = &HostMemoryObservation{TotalGB: 128}
	m.Devices = []MachineDevice{{ID: "0", Platform: "cuda", Identity: "synthetic-unified", Selector: "0", MemoryMode: "unified", ReserveMemoryGB: 16, TotalMemoryGB: 56, BudgetGB: 40, FreeMemoryGB: 40, UnifiedMemory: true, MemoryMeasured: true}}
	return m
}

func sharedDiscreteMachine(platform string) Machine {
	m := m3Machine()
	m.Devices = m.Devices[:1]
	m.GPU, m.Devices[0].Platform = platform, platform
	m.CapabilityProfile.Accelerators[0].Type = platform
	return m
}
