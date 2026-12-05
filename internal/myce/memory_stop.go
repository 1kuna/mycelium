package myce

const memoryStopHeader = "X-Myce-Memory-Stop"
const memoryStopProtocol = "memory-stop-v1"
const memoryStopSampleAgeHeader = "X-Myce-Memory-Stop-Sample-Age"

// MY-60 probe 0b-1 (#2204) qualified the unified CUDA footprint across
// device, pinned, managed, malloc and shared CUDA IPC allocations.
const unifiedStopAttributionQualified = true

func usesAttemptStopForecast(m *Machine, pool string) bool {
	return m.MemoryShadow != nil && m.MemoryShadow.stopForecast &&
		(pool != "ram" || !hostHasUnifiedCUDA(m) || unifiedStopAttributionQualified)
}
