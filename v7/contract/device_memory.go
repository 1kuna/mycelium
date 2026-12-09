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
