package plan

import (
	"cmp"
	"slices"

	"mycelium/v7/contract"
)

// Each set has identical pieces. Inspect one representative against the
// room left by this pass, including starts and still-charged drains.
func (p *pass) replicaDevices() {
	seen := map[string]bool{}
	for i := range p.s.Jobs {
		v := &p.s.Jobs[i]
		if !v.Replica || seen[v.Group] {
			continue
		}
		seen[v.Group] = true
		if p.out.ReplicaReasons == nil {
			p.out.ReplicaReasons = map[contract.ReplicaLocation]string{}
		}
		j := p.jobs[v.ID]
		for _, m := range p.machines {
			p.replicaRoom(j, m)
		}
	}
}

func (p *pass) replicaRoom(j *job, m *machine) {
	key := contract.ReplicaLocation{Parent: j.v.Group, Machine: m.v.ID}
	for i, variant := range j.v.Variants {
		lane, ok := m.v.Inventory.Lane(variant.Target)
		if !ok || variant.Cards == 0 {
			continue
		}
		// Evaluate the whole shape first. A card can contribute to a
		// sharded placement even when it can't hold the replica alone.
		r := p.routeNow(j, i, m)
		var available []*device
		if r.startable() {
			available = p.opportunityCards(r)
		}
		for _, d := range m.devices {
			key.Device = d.d.ID
			if !lane.DeviceFor(variant, *d.d, j.v.PinDevice) {
				continue
			}
			if slices.Contains(available, d) {
				why := "available after placement"
				if limit := p.limit(j); limit != "" {
					why = "concurrency limit: " + limit
				}
				p.out.ReplicaReasons[key] = why
			} else if p.out.ReplicaReasons[key] == "" {
				p.out.ReplicaReasons[key] = replicaConstraint(r, d)
			}
		}
	}
	for _, d := range m.devices {
		key.Device = d.d.ID
		if p.out.ReplicaReasons[key] == "" {
			p.out.ReplicaReasons[key] = "no compatible variant"
		}
	}
}

func replicaConstraint(r *route, d *device) string {
	switch {
	case d.off != "":
		return "device off: " + d.off
	case r.ruled != "":
		return r.ruled
	case r.block != nil:
		return cmp.Or(r.block.Detail, r.block.Code)
	case !d.d.Unified && d.pool == nil && d.ceil >= r.card:
		return "needs a current memory reading"
	case !slices.Contains(r.cands, d):
		return "device cannot provide " + gib(r.card) + " for this placement"
	case r.missing != nil:
		return "environment needs preparation"
	case !r.fits || !r.m.cardFree(d, r, nil):
		why := short(r)
		for _, h := range r.m.holders {
			if h.class() == "production" && slices.Contains(h.devices, d.d.ID) {
				return "production holds device: " + why
			}
		}
		return why
	default:
		return "reserved for higher-ranked work"
	}
}
