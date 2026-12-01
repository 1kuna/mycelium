package myce

func cpuSpec(cores int, ram float64) Spec {
	return Spec{Name: "cpu", Project: "cpu-project", Priority: "experiment", Run: RunSpec{Command: []string{"echo", "done"}}, Needs: ResourceNeeds{CPUCores: cores, MemoryGB: ram}}
}
func cpuMachine(id, host, backend string, cores int, ram float64) Machine {
	m := machine(id, backend, host)
	m.CapabilityProfile.OS, m.CapabilityProfile.Arch = "linux", "amd64"
	m.CapabilityProfile.LogicalCPUs = cores
	m.HostMemoryMeasured, m.HostAvailableMemoryGB = true, ram
	if backend == "cpu" {
		m.CapabilityProfile.Accelerators = nil
		m.FreeMemoryGB = 0
	}
	return m
}
