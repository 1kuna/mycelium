package myce

func valueMachine(id, backend string, ram float64) Machine {
	m := cpuMachine(id, id, backend, 4, ram)
	m.CapabilityProfile.SystemMemoryBytes = uint64(ram * (1 << 30))
	m.TotalMemoryGB = 8
	if backend == "cpu" {
		m.CapabilityProfile.Accelerators = nil
	} else {
		m.CapabilityProfile.Accelerators = []AcceleratorProfile{{Type: backend, MemoryBytes: 8 << 30}}
	}
	return m
}
