package pour

import (
	"fmt"
	"slices"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/room"
)

// StaticFit says why m could not hold j as v as it was declared, with nothing
// else running there: "" means it could. It also returns the most RAM m
// lends. What j has used, and what is broken or missing there now, is left out.
func StaticFit(j *contract.JobView, v *contract.Variant, m *contract.MachineView) (uint64, string) {
	if v.Form != nil && v.Form.Check {
		return 0, "it was not written for this GPU" // rebuilt for it, it may run there, but nobody can count on that
	}
	if why, _ := j.Never(v, m, true); why != "" {
		return 0, why
	}
	lane, _ := m.Inventory.Lane(v.Target)
	unified := lane.Kind.MemoryLayout == "unified"
	host, card := v.DeclaredMemory(lane.Kind.MemoryLayout)
	ram := m.Inventory.RAMBytes
	for _, pool := range m.Sample.Pools {
		if pool.CapacityBytes != 0 && (pool.Name == "ram" || pool.Name == lane.RAMPool) {
			ram = min(ram, pool.Ceiling())
		}
	}
	var lacks []string
	if host > ram {
		scope := "RAM"
		if unified && v.Cards > 0 {
			scope = "combined RAM because one " + v.Target.Platform + " card uses unified RAM"
		}
		lacks = append(lacks, fmt.Sprintf("needs %s %s, exceeds %s after reserve; add a larger target", gib(clamp(host)), scope, gib(clamp(ram))))
	}
	if lends, _ := room.Cores(&m.Inventory, 0); float64(max(v.MinCPUCores, v.CPUCores)) > lends {
		lacks = append(lacks, "too few cores")
	}
	built := v.ForInventory(m.Inventory)
	if room := newDisk(m); len(room.vols) > 0 && !room.fits(writesOf(j, &built, m, nil, 0), true) {
		lacks = append(lacks, "storage reservation too small")
	}
	if v.Cards > 0 {
		if unified {
			card = 0 // it is part of RAM
		}
		if why := lacksCards(j, v, m, lane, max(card, v.MinDeviceBytes), v.Shardable && !unified); why != "" {
			lacks = append(lacks, why)
		}
	}
	return ram, strings.Join(lacks, ". ")
}

// lacksCards says why no cards of m hold total bytes for j, and what would help.
func lacksCards(j *contract.JobView, v *contract.Variant, m *contract.MachineView, lane contract.ExecutionLane, total uint64, shards bool) string {
	var caps []uint64
	unnamed := false
	for _, d := range m.Inventory.Devices {
		switch {
		case !lane.DeviceFor(*v, d, j.PinDevice):
		case j.ResidentStage && (d.Identity == "" || d.Fingerprint == ""):
			unnamed = true
		default:
			caps = append(caps, d.MemoryBytes)
		}
	}
	switch {
	case len(caps) == 0 && unnamed:
		return "resident stage needs a device identity and fingerprint"
	case len(caps) == 0:
		return "no " + v.Target.Platform + " GPU"
	}
	if n, _ := contract.DeviceWidth(caps, total, shards); n > 0 {
		return ""
	}
	why := fmt.Sprintf("%s device memory exceeds the largest compatible %s card (%s)", gib(clamp(total)), v.Target.Platform, gib(clamp(slices.Max(caps))))
	split, _ := contract.DeviceWidth(caps, total, true)
	switch {
	case lane.Kind.MemoryLayout == "unified":
		return why + "; this host has one unified GPU"
	case !v.Shardable && split > 0:
		return why + "; the command does not support sharding; set needs.gpu.shardable: true if it can shard"
	case !v.Shardable:
		return why + "; the command does not support sharding; add a larger target"
	case j.PinDevice != "":
		return why + "; the job pins one card"
	}
	return why + "; too few compatible cards can hold an even split on one host"
}
