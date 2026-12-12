package plan

import (
	"cmp"
	"fmt"
	"slices"

	"mycelium/v7/contract"
)

// Each set has identical pieces. Inspect one representative against the
// room left by this pass, including starts and still-charged drains.
func (p *pass) replicaDevices() {
	seen := map[string]bool{}
	for i := range p.s.Jobs {
		v := &p.s.Jobs[i]
		if v.ReplicaName == "" || seen[v.Group] {
			continue
		}
		seen[v.Group] = true
		for _, m := range p.machines {
			for _, d := range m.devices {
				row := contract.ReplicaDevice{Parent: v.Group, Name: v.ReplicaName, Machine: m.v.ID, Device: d.d.ID}
				for _, h := range m.holders {
					if h.job == nil || h.job.v.Group != v.Group || !slices.Contains(h.devices, d.d.ID) {
						continue
					}
					switch {
					case h.stopping:
						row.Draining++
					case h.a == nil || h.a.Launching:
						row.Starting++
					default:
						row.Running++
					}
				}
				if row.Running+row.Draining+row.Starting == 0 {
					row.Reason = p.emptyDevice(*v, m, d)
				}
				p.out.Replicas = append(p.out.Replicas, row)
			}
		}
	}
}

func (p *pass) emptyDevice(v contract.JobView, m *machine, d *device) string {
	if v.PinDevice != "" && v.PinDevice != d.d.ID {
		return "pinned to another device"
	}
	if d.off != "" {
		return "device off: " + d.off
	}
	if m.block != nil {
		return cmp.Or(m.block.Detail, m.block.Code)
	}
	v.PinDevice = d.d.ID
	j := &job{v: &v, rank: p.rankOf(&v)}
	why := "no compatible variant"
	for i, variant := range v.Variants {
		lane, ok := m.v.Inventory.Lane(variant.Target)
		if !ok || !lane.DeviceFor(variant, *d.d, v.PinDevice) {
			continue
		}
		r := p.routeNow(j, i, m)
		switch {
		case r.ruled != "":
			why = r.ruled
		case r.block != nil:
			why = cmp.Or(r.block.Detail, r.block.Code)
		case r.missing != nil:
			why = "environment needs preparation"
		case !r.fits:
			why = short(r)
			if d.pool != nil && d.pool.slack < r.cardNeed(d) {
				why = fmt.Sprintf("device memory needs %s, %s available", gib(r.cardNeed(d)), gib(max(0, d.pool.slack)))
			}
			for _, h := range m.holders {
				if h.class() == "production" && slices.Contains(h.devices, d.d.ID) {
					return "production holds device: " + why
				}
			}
		case r.fence != nil:
			why = "reserved for higher-ranked work"
		default:
			if limit := p.limit(j); limit != "" {
				return "concurrency limit: " + limit
			}
			return "available after placement"
		}
	}
	return why
}
