package plan

import (
	"cmp"

	"mycelium/v7/contract"
)

const setupDeficit = "waiting for a setup permit"

func (r *route) startDeficit() string {
	switch {
	case !r.diskFits():
		return diskDeficit
	case r.m.setupFree <= 0 && r.missing == nil:
		return setupDeficit
	}
	return ""
}

// First offers have a fixed route. Charge a feasible grant once and
// leave its room available to the next offer if an opening refuses it.
func (p *pass) admitStart(r *route) string {
	m := r.m
	if m.block != nil {
		return cmp.Or(m.block.Detail, m.block.Code)
	}
	if deficit := r.startDeficit(); deficit != "" {
		return deficit
	}
	cards, fits := m.fit(r, nil)
	if !fits {
		return short(r)
	}
	if limit := p.limit(r.j); limit != "" {
		return limit
	}
	spent := p.hold(r, cards, &holder{}, true)
	if f := p.withOpenings(nil); f != nil {
		p.restore(spent)
		return "behind " + f.head.v.ID
	}
	return ""
}

func (p *pass) admitPreparation(m *machine, key string, bytes uint64, commit bool) string {
	if m.block != nil {
		return cmp.Or(m.block.Detail, m.block.Code)
	}
	prior := m.machineRoom
	if !prior.preparationHeld && prior.setupFree <= 0 {
		return setupDeficit
	}
	var deficit string
	disk := clampBytes(bytes)
	if !prior.preparationHeld {
		m.setupFree--
	}
	m.preparationHeld, m.preparationKey = true, key
	// A live build is already in the reading. Shared recipes charge
	// the largest staging request once.
	if m.volumes.space != nil {
		demand := diskDemand{}
		demand.share("env/"+key, uint64(disk))
		if !m.volumes.fits(demand, false) {
			deficit = diskDeficit
		}
		m.volumes = m.volumes.charge(demand)
	}
	if m.v.Environments[key].State != contract.EnvironmentBuilding && m.v.BuildRAM == 0 {
		m.preparationDisk = max(prior.preparationDisk, disk)
		if m.volumes.space == nil {
			m.disk -= m.preparationDisk - prior.preparationDisk
		}
		// A replacement first asks the active builder to yield. Its
		// core is already occupied until a fresh reading confirms exit.
		if prior.preparationKey == "" && contract.OtherPreparation(m.v.Environments, key) == "" {
			m.cpu--
		}
		switch {
		case m.volumes.space == nil && m.disk < 0:
			deficit = diskDeficit
		case m.cpu < 0:
			deficit = "waiting for a builder core"
		}
	}
	if m.v.Environments[key].State != contract.EnvironmentBuilding && m.v.BuildRAM == 0 && !m.builderRoom(key) {
		deficit = "waiting for builder memory"
	}
	if deficit == "" {
		if f := p.withOpenings(nil); f != nil {
			deficit = "behind " + f.head.v.ID
		}
	}
	if !commit || deficit != "" {
		m.machineRoom = prior
	}
	return deficit
}
