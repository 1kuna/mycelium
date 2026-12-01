package myce

func unifiedCUDAAdmissionMachine() Machine {
	m := machine("unified", "cuda", "unified-host")
	m.UnifiedMemory, m.HostMemoryMeasured = true, true
	m.CapabilityProfile.MemoryLayout = "unified"
	m.CapabilityProfile.SystemMemoryBytes = 121 << 30
	m.FreeMemoryGB, m.TotalMemoryGB = 96, 96
	m.HostMemoryBudgetGB, m.HostAvailableMemoryGB = 96, 90
	m.ReservedMemoryGB = 25 // The physical floor is the reserve; the allowance caps charges.
	m.MemoryCeilingSlackGB = .125
	m.MemoryObservation = &HostMemoryObservation{TotalGB: 121, UsedGB: 15}
	return m
}
