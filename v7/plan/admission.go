package plan

import (
	"cmp"

	"mycelium/v7/contract"
)

const setupDeficit = "waiting for a setup permit"

// ResourceWait reports a current obstruction without ranking a hypothetical
// submission, reserving a slot, or promising that it can start. An empty
// result says only that this reading shows no resource deficit.
func ResourceWait(view *contract.View, mv contract.MachineView, j contract.JobView, v contract.Variant, e contract.Estimate) string {
	var held []contract.JobView
	if view.Commitments != nil {
		held = view.Commitments()[mv.ID]
	}
	d := NewDelivery(view.At, view.Policy, mv, held)
	if b := d.m.block; b != nil {
		return cmp.Or(b.Detail, b.Code)
	}
	if view.Estimator == nil {
		e = coldEstimate(&j, v, d.m)
	} else {
		e = limitEstimate(&j, v, d.m, e)
	}
	// Preparation checks (notably a new command's PATH probe) are
	// independent of capacity. They still gate every actual grant.
	r := d.p.admit(*d.p.routeTemplate(&job{v: &j}, 0, d.m, &v, e))
	switch {
	case r.ruled != "":
		return r.ruled
	case r.block != nil && r.block.Code != contract.ReasonPreparing:
		return cmp.Or(r.block.Detail, r.block.Code)
	}
	if why := r.startDeficit(); why != "" {
		return why
	}
	if _, fits := d.m.fit(r, nil); !fits {
		detail := short(r)
		if ram := d.m.pools["ram"]; ram != nil && ram.ceil < r.host && ram.ceil < d.m.ramCapacity() {
			detail += " (owner usage limits the worker to " + gib(ram.ceil) + ")"
		}
		return detail
	}
	return ""
}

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
