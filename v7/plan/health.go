package plan

import (
	"maps"
	"slices"

	"mycelium/v7/contract"
)

type capacityKey struct {
	machine, job, cause, action string
	bytes                       uint64
}

func (p *pass) capacity(j *job, m *machine, cause, action string, bytes uint64) *contract.CapacityAction {
	key := capacityKey{m.v.ID, j.v.ID, cause, action, bytes}
	if i, ok := p.capacityIndex[key]; ok {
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
func (p *pass) testCapacityRoute(j *job, vi int, m, on *machine, cause, action string, bytes uint64) {
	// Keep the machine identity that existing openings and forecasts use.
	old := *m
	*m = *on
	defer func() { *m = old }()
	r := p.variantNow(j, vi, m, &j.v.Variants[vi], p.estimate(j, vi, m))
	if !r.startable() {
		return
	}
	a := p.capacity(r.j, r.m, cause, action, bytes)
	if r.width == 0 {
		if !slices.Contains(a.Slots, "cpu") {
			a.Slots = append(a.Slots, "cpu")
		}
		return
	}
	for _, d := range p.opportunityCards(r) {
		if !slices.Contains(a.Slots, d.d.ID) {
			a.Slots = append(a.Slots, d.d.ID)
		}
	}
}

func (p *pass) capacityRoutes(j *job, m *machine) {
	if p.limit(j) != "" {
		return
	}
	for vi := range j.v.Variants {
		if p.template(j, vi, m).ruled != "" {
			continue
		}
		withDisk, shortage := m.withDiskRoom(j.v, j.v.Variants[vi])
		switch {
		case m.block == nil && m.jobSlots < 1 && len(m.v.Sample.DarwinJobsUnavailable) > 0 && m.v.DarwinCleanupNext() != "" &&
			m.usesDarwinJobSlot(j, &j.v.Variants[vi]):
			on := *m
			on.jobSlots++
			p.testCapacityRoute(j, vi, m, &on, contract.CapacityDarwinCleanup, m.v.DarwinCleanupNext(), 0)
		case m.block != nil && m.block.Code == contract.ReasonOwnerBusy && !m.startHeld:
			on := *m
			on.block = nil
			p.testCapacityRoute(j, vi, m, &on, contract.CapacityOwner, "Switch lending on when the owner is ready", 0)
		case m.block == nil && withDisk != m:
			p.testCapacityRoute(j, vi, m, withDisk, contract.CapacityDisk, "", shortage)
		case m.block == nil || m.startHeld && m.block.Code == contract.ReasonWaitingForRoom &&
			!m.v.AwaitingRAM && !m.released:
			p.capacityRAM(j, vi, m)
		}
	}
}

func (p *pass) capacityRAM(j *job, vi int, m *machine) {
	pl := m.pools["ram"]
	v := &j.v.Variants[vi]
	if pl == nil || m.volumes.space == nil && m.disk < clampBytes(j.v.DiskDemand(*v, m.v, true)) {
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
	p.testCapacityRoute(j, vi, m, &on, contract.CapacityMemory, action, uint64(delta))
}
