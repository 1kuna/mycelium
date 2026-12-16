package plan

import (
	"cmp"

	"mycelium/v7/contract"
)

// An admission is either a start on a specific route or the incremental
// cost of selecting a recipe on that worker. Both use the same residual
// allocation, including every earlier decision in rank order.
type admission struct {
	m     *machine
	start *route
	key   string
	disk  int64
}

func builder(m *machine, key string, disk uint64) admission {
	return admission{m: m, key: key, disk: clampBytes(disk)}
}

type verdict struct {
	fits     bool
	cards    []string
	deficit  string
	conflict *fence
}

// admit probes the live allocation, charges the candidate once, then checks
// the entire ordered prefix of openings jointly. A refusal or preview
// restores the allocation. A successful commit leaves the charge in place.
func (p *pass) admit(a admission, commit bool) verdict {
	m, r := a.m, a.start
	free, held, key := m.setupFree, m.preparationHeld, m.preparationKey
	prior := m.volumes
	cpu, disk, staging := m.cpu, m.disk, m.preparationDisk
	var result verdict
	if m.block != nil {
		return verdict{deficit: cmp.Or(m.block.Detail, m.block.Code)}
	}
	if r != nil {
		if !r.diskFits() {
			return verdict{deficit: diskDeficit}
		}
		if m.setupFree <= 0 && r.missing == nil {
			return verdict{deficit: "waiting for a setup permit"}
		}
		result.cards, result.fits = m.fit(r, nil)
		if !result.fits {
			if commit {
				result.deficit = short(r)
			}
			return result
		}
		// Placement still needs the physical route when a project is at
		// its limit: it can become an opening on a finite holder's exit.
		result.deficit = p.limit(r.j)
		if result.deficit != "" {
			return result
		}
		if !commit && len(p.claims) == 0 {
			return result
		}
		p.chargeStart(r, result.cards)
	} else {
		if !held && free <= 0 {
			return verdict{deficit: "waiting for a setup permit"}
		}
		if !held {
			m.setupFree--
		}
		m.preparationHeld, m.preparationKey = true, a.key
		// A live build is already in the reading. Shared recipes charge
		// the largest staging request once.
		if m.volumes.space != nil {
			demand := diskDemand{}
			demand.share("env/"+a.key, uint64(a.disk))
			if !m.volumes.fits(demand, false) {
				result.deficit = diskDeficit
			}
			m.volumes = m.volumes.charge(demand)
		}
		if m.v.Environments[a.key].State != contract.EnvironmentBuilding && m.v.BuildRAM == 0 {
			m.preparationDisk = max(staging, a.disk)
			if m.volumes.space == nil {
				m.disk -= m.preparationDisk - staging
			}
			// A replacement first asks the active builder to yield. Its
			// core is already occupied until a fresh reading confirms exit.
			if key == "" && contract.OtherPreparation(m.v.Environments, a.key) == "" {
				m.cpu--
			}
			switch {
			case m.volumes.space == nil && m.disk < 0:
				result.deficit = diskDeficit
			case m.cpu < 0:
				result.deficit = "waiting for a builder core"
			}
		}
		if m.v.Environments[a.key].State != contract.EnvironmentBuilding && m.v.BuildRAM == 0 && !m.builderRoom(a.key) {
			result.deficit = "waiting for builder memory"
		}
	}
	if result.deficit == "" {
		if f := p.withOpenings(nil); f != nil {
			result.conflict = f
			result.deficit = "behind " + f.head.v.ID
		}
	}
	if !commit || result.deficit != "" {
		if r != nil {
			p.unhold(r, m.holders[len(m.holders)-1])
		}
		m.setupFree, m.preparationHeld, m.preparationKey = free, held, key
		m.cpu, m.disk, m.preparationDisk = cpu, disk, staging
		m.volumes = prior
	}
	return result
}
