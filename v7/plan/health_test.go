package plan

import (
	"slices"
	"testing"

	"mycelium/v7/contract"
)

func TestCapacityActionsUseOtherwiseRunnableRoutes(t *testing.T) {
	memory := node("personal", 8, 32)
	memory.Inventory.Personal = true
	memory.Sample.Owner.Personal = true
	memory.Sample.Pools[0].FreeBytes = 3 * gb
	memory.Sample.Pools[0].ReserveBytes = 2 * gb
	memory.Sample.Pools[0].OwnersPeakBytes = 20 * gb
	disk := node("disk", 8, 32)
	disk.Sample.Disk[0].FreeBytes = 42 * gb
	port := node("port", 8, 32, card{"xpu:0", "xpu", 24})
	owner := node("off", 8, 32)
	owner.Sample.Owner.Personal, owner.Lending = true, false
	memJob := cpuJob("memory-job", 1, 16)
	memJob.PinHost = memory.ID
	diskJob := cpuJob("disk-job", 1, 4)
	diskJob.PinHost = disk.ID
	diskJob.Variants[0].MinScratch = 5 * gb
	portJob := cardJob("port-job", "cuda", 1, 1, 2, 4)
	ownerJob := cpuJob("owner-job", 1, 4)
	ownerJob.PinHost = owner.ID
	blocked := cpuJob("also-needs-cpu", 9, 16)
	blocked.PinHost = memory.ID
	p := planChecked(t, snapshot([]contract.MachineView{memory, disk, port, owner}, memJob, diskJob, portJob, ownerJob, blocked))
	for _, want := range []struct {
		machine, job, cause string
		bytes               uint64
	}{
		{"personal", "memory-job", "memory", 15 * gb},
		{"disk", "disk-job", "storage_floor", 3 * gb},
		{"port", "port-job", "missing_variant", 0},
		{"off", "owner-job", "owner_busy", 0},
	} {
		if !slices.ContainsFunc(p.Capacity, func(a contract.CapacityAction) bool {
			return a.Machine == want.machine && a.Job == want.job && a.Cause == want.cause && a.Bytes == want.bytes
		}) {
			t.Errorf("missing %+v in %+v", want, p.Capacity)
		}
	}
	if slices.ContainsFunc(p.Capacity, func(a contract.CapacityAction) bool { return a.Job == blocked.ID }) {
		t.Errorf("an action that leaves a CPU blocker was counted: %+v", p.Capacity)
	}
}
