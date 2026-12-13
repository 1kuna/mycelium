package plan

import (
	"maps"

	"mycelium/v7/contract"
)

type capacityKey struct{ machine, job, cause, action string }

func (p *pass) capacity(j *job, m *machine, cause, action string, bytes uint64) *contract.CapacityAction {
	key := capacityKey{m.v.ID, j.v.ID, cause, action}
	if i, ok := p.capacityIndex[key]; ok {
		p.out.Capacity[i].Bytes = min(p.out.Capacity[i].Bytes, bytes)
		return &p.out.Capacity[i]
	}
	if p.capacityIndex == nil {
		p.capacityIndex = map[capacityKey]int{}
	}
	p.capacityIndex[key] = len(p.out.Capacity)
	p.out.Capacity = append(p.out.Capacity, contract.CapacityAction{
		Machine: m.v.ID, Job: j.v.ID, Project: j.v.Project, Cause: cause, Action: action, Bytes: bytes,
	})
	return &p.out.Capacity[len(p.out.Capacity)-1]
}

// Test one change at a time against the same room, fences, and eligibility
// used for placement. The copies cannot change the plan's placements.
func (p *pass) capacityRoutes(j *job, m *machine) {
	for vi := range j.v.Variants {
		if ruleOut(j.v, &j.v.Variants[vi], m) != "" {
			continue
		}
		scratch := clampBytes(m.claims.Need(j.v.DiskBudget(j.v.Variants[vi].ForInventory(m.v.Inventory), m.v)))
		switch {
		case m.block == nil && m.jobSlots < 1 && len(m.v.Sample.DarwinJobsUnavailable) > 0 && m.v.DarwinCleanupNext() != "" &&
			m.usesDarwinJobSlot(j, &j.v.Variants[vi]):
			on := *m
			on.jobSlots++
			if p.routeNow(j, vi, &on).startable() {
				p.capacity(j, m, contract.CapacityDarwinCleanup, m.v.DarwinCleanupNext(), 0)
			}
		case m.block != nil && m.block.Code == contract.ReasonOwnerBusy && !m.startHeld:
			on := *m
			on.block = nil
			if p.routeNow(j, vi, &on).startable() {
				p.capacity(j, m, contract.CapacityOwner, "Switch lending on when the owner is ready", 0)
			}
		case m.block == nil && m.disk < scratch:
			on := *m
			on.disk = scratch
			if p.routeNow(j, vi, &on).startable() {
				p.capacity(j, m, contract.CapacityDisk, "", uint64(scratch-m.disk))
			}
		case m.block == nil || m.startHeld && m.block.Code == contract.ReasonWaitingForRoom &&
			!m.v.AwaitingRAM && !m.released:
			p.capacityRAM(j, vi, m)
		}
	}
}

func (p *pass) capacityRAM(j *job, vi int, m *machine) {
	pl := m.pools["ram"]
	v := &j.v.Variants[vi]
	if pl == nil || m.disk < clampBytes(m.claims.Need(j.v.DiskBudget(v.ForInventory(m.v.Inventory), m.v))) {
		return
	}
	e := p.estimate(j, vi, m)
	need := clampBytes(e.PeakHost)
	if need <= pl.slack && !m.startHeld {
		return
	}
	var ram contract.Pool
	for _, pool := range m.v.Sample.Pools {
		if pool.Name == "ram" {
			ram = pool
			break
		}
	}
	// Recover the two independent limits before the minimum: sampled free
	// minus reserve/holds, and the owner-adjusted ceiling minus commitments.
	raw := clampBytes(ram.FreeBytes) - clampBytes(ram.AdmissionReserve())
	committed := clampBytes(m.v.BuildRAM)
	held := committed
	for _, h := range m.holders {
		committed += h.commit["ram"]
		held += h.ramHold
	}
	raw -= held
	peakDrop := max(0, need-(pl.ceil-committed))
	delta := max(0, need-raw, peakDrop)
	if ram.AtReserve() || ram.InteractiveReserveBytes > 0 && ram.FreeBytes <= ram.InteractiveReserveBytes {
		delta = max(delta, clampBytes(ram.AdmissionReserve())-clampBytes(ram.FreeBytes)+1)
	}
	if delta == 0 && !ram.Pressure || uint64(delta) > ram.CapacityBytes-min(ram.CapacityBytes, ram.FreeBytes) {
		return
	}
	ceil := clampBytes(ram.AdmissionCapacity())
	after := min(ceil, pl.ceil+delta)
	on := *m
	on.block = nil
	on.pools = maps.Clone(m.pools)
	on.pools["ram"] = &pool{ceil: after, slack: min(raw+delta, after-committed)}
	if p.variantNow(j, vi, &on, v, e).startable() {
		action := ""
		if ram.Pressure {
			action = "clear OS memory pressure"
		}
		if peakDrop > 0 {
			if action != "" {
				action += " and "
			}
			action += "keep owner memory use lower until the recorded peak falls"
		}
		p.capacity(j, m, contract.CapacityMemory, action, uint64(delta))
	}
}
