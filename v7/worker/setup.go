package worker

import (
	"slices"

	"mycelium/v7/contract"
)

// setupLimitLocked sizes concurrent staging from the last resource reading.
// It only controls how many starts can be in setup together. The planner and
// launch path still reserve each attempt's actual CPU, RAM and disk demand.
func (w *worker) setupLimitLocked() int {
	if cap := w.cfg.Node.SetupPermits; cap > 0 {
		return cap
	}
	s := w.sample
	ram := slices.IndexFunc(s.Pools, func(p contract.Pool) bool { return p.Name == "ram" })
	if w.memoryFailed || w.diskFailed || s.MemoryStale || s.DiskStale ||
		ram >= 0 && s.Pools[ram].BlocksStart() ||
		slices.ContainsFunc(s.Disk, func(v contract.DiskVolume) bool {
			return v.StateRoot && (v.WritesUnpaired || v.RoomBytes == 0)
		}) {
		// One is the smallest limit understood by older queues. The resource
		// gates still decide whether even one attempt can start.
		return 1
	}
	if ram < 0 || !s.HasVolumeLedger() || w.inventory.LogicalCPUs <= 0 {
		return contract.SetupLimit(0)
	}
	cores := float64(w.inventory.LogicalCPUs)
	if w.cfg.Node.Role == "interactive" && w.cfg.Node.SliceCores > 0 {
		cores = min(cores, w.cfg.Node.SliceCores)
	}
	// The cores used by launches that were in setup at the reading are missing
	// from FreeCPUs, and each of those launches also counts against this limit.
	seen := min(w.setupsSampled, w.setupUsedLocked())
	return max(1, int(min(cores, float64(seen)+s.FreeCPUs)))
}
