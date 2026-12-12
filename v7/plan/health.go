package plan

import (
	"maps"
	"slices"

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
	allow, restricted := p.s.Policy.Allow[j.v.Project]
	if restricted && !slices.Contains(allow, m.v.ID) {
		return
	}
	var ram contract.Pool
	for _, pool := range m.v.Sample.Pools {
		if pool.Name == "ram" {
			ram = pool
			break
		}
	}
	for vi := range j.v.Variants {
		on := *m
		e := p.estimate(j, vi, m)
		v := &j.v.Variants[vi]
		if ruleOut(j.v, v, m) != "" {
			continue
		}
		switch {
		case m.block != nil && m.block.Code == contract.ReasonOwnerBusy:
			if m.startHeld {
				continue
			}
			on.block = nil
			if p.evaluateVariant(j, vi, &on, v, e).startable() {
				p.capacity(j, m, contract.CapacityOwner, "Switch lending on when the owner is ready", 0)
			}
		case m.block == nil && m.disk < clampBytes(v.MinScratch):
			on.disk = clampBytes(v.MinScratch)
			if on.disk <= on.diskCeil && p.evaluateVariant(j, vi, &on, v, e).startable() {
				p.capacity(j, m, contract.CapacityDisk, "", uint64(on.disk-m.disk))
			}
		case m.block == nil || m.startHeld && m.block.Code == contract.ReasonWaitingForRoom &&
			!m.v.AwaitingRAM && !m.released:
			p.capacityRAM(j, vi, m, &on, v, e, ram)
		}
	}
}

func (p *pass) capacityRAM(j *job, vi int, m, on *machine, v *contract.Variant, e contract.Estimate, ram contract.Pool) {
	pl := m.pools["ram"]
	if pl == nil || m.disk < clampBytes(v.MinScratch) {
		return
	}
	// Recover the two independent limits before the minimum: sampled free
	// minus reserve/holds, and the owner-adjusted ceiling minus commitments.
	need := clampBytes(e.PeakHost)
	raw := clampBytes(ram.FreeBytes) - clampBytes(ram.ReserveBytes)
	var committed, held int64
	for _, h := range m.holders {
		committed += h.commit["ram"]
		held += h.ramHold
	}
	raw -= held
	peakDrop := max(0, need-(pl.ceil-committed))
	delta := max(0, need-raw, peakDrop)
	if ram.AtReserve() {
		delta = max(delta, clampBytes(ram.ReserveBytes)-clampBytes(ram.FreeBytes)+1)
	}
	if delta == 0 && !ram.Pressure || uint64(delta) > ram.CapacityBytes-min(ram.CapacityBytes, ram.FreeBytes) {
		return
	}
	ceil := clampBytes(ram.CapacityBytes - min(ram.CapacityBytes, ram.ReserveBytes))
	after := min(ceil, pl.ceil+delta)
	on.block = nil
	on.pools = maps.Clone(m.pools)
	on.pools["ram"] = &pool{ceil: after, slack: min(raw+delta, after-committed)}
	if p.evaluateVariant(j, vi, on, v, e).startable() {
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
