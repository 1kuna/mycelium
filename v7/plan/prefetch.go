package plan

import (
	"slices"

	"mycelium/v7/contract"
)

// prefetch names, for each worker, the highest-ranked waiting job the plan
// expects there, fenced or most likely, whose cached inputs the worker
// lacks. The worker stages them while the job waits, so it starts with
// nothing left to fetch (#3378).
func (p *pass) prefetch() {
	starting := map[string]bool{}
	for _, s := range p.out.Starts {
		starting[s.Job] = true
	}
	cached := map[*machine]map[string]bool{}
	for _, j := range p.order {
		if len(p.out.Prefetch) == len(p.machines) {
			return
		}
		r, ok := p.out.Reasons[j.v.ID]
		m := p.byID[r.Machine]
		if !ok || m == nil || starting[j.v.ID] || p.out.Prefetch[m.v.ID] != "" ||
			j.v.Ephemeral || j.v.SetupDisk == nil || !m.v.Inventory.RetainsData(0) {
			continue
		}
		// During retry cleanup the reason names the previous custodian,
		// which may no longer be eligible to stage this job.
		if m.v.Holds.Blocking(j.v.Project, j.v.Class) != nil || p.s.Policy.MachineRestriction(j.v.Project, j.v.Class, m.v.ID) != "" {
			continue
		}
		if j.v.ParityKinds != nil && !slices.ContainsFunc(j.v.Variants, func(v contract.Variant) bool {
			_, missing := missingApproval(j.v, &v, m)
			return !missing
		}) {
			continue
		}
		have := cached[m]
		if have == nil {
			have = make(map[string]bool, len(m.v.Cached))
			for _, key := range m.v.Cached {
				have[key] = true
			}
			cached[m] = have
		}
		for key := range j.v.SetupDisk.Cache {
			if !have[key] {
				if p.out.Prefetch == nil {
					p.out.Prefetch = map[string]string{}
				}
				p.out.Prefetch[m.v.ID] = j.v.ID
				break
			}
		}
	}
}
