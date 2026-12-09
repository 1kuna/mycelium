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

// Reach gives live available bytes if the currently sampled managed
// footprints were released. The static pool ceiling still applies.
func (p Pool) Reach(readings []AttemptReading) uint64 {
	free := p.FreeBytes
	for _, a := range readings {
		free += min(a.Footprint[p.Name], ^uint64(0)-free)
	}
	return min(free-min(free, p.ReserveBytes), p.Ceiling())
}

// SingleCardReach is the largest reachable amount on one compatible card.
// A card lacking a sample can be sized, but waits for that sample to launch.
func (m MachineView) SingleCardReach(v Variant, pin string) uint64 {
	lane, _ := m.Inventory.Lane(v.Target)
	var reach uint64
	for _, d := range m.Inventory.Devices {
		if d.Unified || !lane.DeviceFor(v, d, pin) {
			continue
		}
		bytes := d.MemoryBytes
		for _, p := range m.Sample.Pools {
			if p.Name == d.ID {
				bytes = min(bytes, p.Reach(m.Sample.Attempts))
				break
			}
		}
		reach = max(reach, bytes)
	}
	return reach
}
