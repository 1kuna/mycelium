package worker

import (
	"slices"

	"mycelium/v7/contract"
)

// setupLimitLocked is how many starts and builds can be in setup together: one
// for each core, busy or not. The planner and launch path still reserve each
// attempt's actual CPU, RAM and disk demand, and a build shares the processors
// at the priority of the job it is for.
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
	return max(1, int(cores))
}
