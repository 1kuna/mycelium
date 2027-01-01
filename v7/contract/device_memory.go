package contract

import "slices"

// DeviceWidth finds the smallest number of compatible cards that can hold
// a balanced device footprint. Capacity alone chooses the width. Current
// occupancy can delay a grant but cannot turn a single-card job into a shard.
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

// OnTarget is v as its author would first declare it for another kind of
// machine: the same width, and without a GPU its bytes come out of RAM.
func (v Variant) OnTarget(t ExecutionTarget) Variant {
	v.Target = t
	if t.Platform == "cpu" {
		v.FirstRunHost = AddBytes(v.FirstRunHost, max(v.FirstRunDevice, v.MinDeviceBytes))
		v.Exclusive = v.Exclusive && v.Cards == 0
		v.Cards, v.MinDeviceBytes, v.FirstRunDevice = 0, 0, 0
	} else {
		v.Cards = max(1, v.Cards)
	}
	return v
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

// DeviceMemoryCeiling is the largest balanced footprint the variant
// could get on this machine with no other work running.
func (i Inventory) DeviceMemoryCeiling(v Variant, pin string) uint64 {
	lane, _ := i.Lane(v.Target)
	var capacities []uint64
	for _, d := range i.Devices {
		if lane.DeviceFor(v, d, pin) && !d.Unified {
			capacities = append(capacities, d.MemoryBytes)
		}
	}
	slices.Sort(capacities)
	var ceiling uint64
	for index, capacity := range slices.Backward(capacities) {
		width := uint64(len(capacities) - index)
		ceiling = max(ceiling, min(capacity, ^uint64(0)/width)*width)
		if !v.Shardable {
			break
		}
	}
	return ceiling
}

// Reach gives live available bytes if the currently sampled managed
// footprints were released. The static pool ceiling still applies.
func (p Pool) Reach(readings []AttemptReading) uint64 {
	free := p.FreeBytes
	for _, a := range readings {
		free += min(a.Footprint[p.Name], ^uint64(0)-free)
	}
	return min(free-min(free, p.AdmissionReserve()), p.Ceiling())
}
