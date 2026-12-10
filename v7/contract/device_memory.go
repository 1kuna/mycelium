package contract

import "slices"

const DeviceMemorySystemSlice = "mycejobs.slice"

// DeviceWidth finds the smallest number of compatible cards that can hold
// a balanced device footprint. The caller supplies nominal capacity for a
// first placement and usable reach after holder release for a memory retry.
func DeviceWidth(capacities []uint64, total uint64, shardable bool) (width int, perCard uint64) {
	for _, capacity := range capacities {
		if capacity >= total {
			return 1, total
		}
	}
	if !shardable {
		return 0, 0
	}
	sorted := slices.Clone(capacities)
	slices.Sort(sorted)
	for n := 2; n <= len(sorted); n++ {
		part := (total-1)/uint64(n) + 1
		if sorted[len(sorted)-n] >= part {
			return n, part
		}
	}
	return 0, 0
}

// DeclaredMemory gives the first-run charge before learned evidence. A
// unified accelerator and its host allocate from the same RAM pool.
func (v Variant) DeclaredMemory(layout string) (host, device uint64) {
	host = v.FirstRunHost
	if v.Cards > 0 {
		device = max(v.FirstRunDevice, v.MinDeviceBytes)
		if layout == "unified" {
			host += min(device, ^uint64(0)-host)
			device = v.MinDeviceBytes // physical compatibility only
		}
	}
	return max(host, v.MinHostBytes), device
}

// DeviceFor reports whether the lane can use this accelerator.
func (l ExecutionLane) DeviceFor(v Variant, d Device, pin string) bool {
	return d.Platform == v.Target.Platform && d.Guest == (l.RAMPool != "") && (pin == "" || d.ID == pin)
}

// BalancedDeviceBudget is the maximum total memory at an even card split.
func BalancedDeviceBudget(sizes []uint64, shardable bool) uint64 {
	slices.Sort(sizes)
	var budget uint64
	for i, bytes := range slices.Backward(sizes) {
		width := uint64(len(sizes) - i)
		budget = max(budget, min(bytes, ^uint64(0)/width)*width)
		if !shardable {
			break
		}
	}
	return budget
}

// Reach gives live available bytes if the currently sampled managed
// footprints were released. Capped pools account for the unmanaged peak
// independently of the attempts' allocation samples.
func (p Pool) Reach(readings []AttemptReading) uint64 {
	if p.DeviceMemoryEnforced {
		return p.Ceiling()
	}
	free := p.FreeBytes
	for _, a := range readings {
		free += min(a.Footprint[p.Name], ^uint64(0)-free)
	}
	return min(free-min(free, p.ReserveBytes), p.Ceiling())
}
