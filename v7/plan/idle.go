package plan

import (
	"slices"

	"mycelium/v7/contract"
)

// idle is the idle-while-waiting ledger (spec §2.4 item 9): every slot (a
// card or a machine's CPU pool) with room for a ready job that doesn't start
// there, under the code that blocks that job on that machine. It is
// legitimate only under another owner's reason, or a Mycelium reason still
// inside its By. An authoring opportunity can use a slot under a legitimate
// hold, while a scheduler defect remains visible. Stale readings prove no room.
func (p *pass) idle(opportunities map[*machine]map[string]contract.IdleSlot) []contract.IdleSlot {
	var out []contract.IdleSlot
	for _, m := range p.machines {
		if m.block != nil && m.block.Code == contract.ReasonMachineSilent {
			continue
		}
		for _, d := range m.devices {
			if d.off == "" && d.d.Platform != "cpu" {
				out = p.slot(out, m, d, opportunities[m][d.d.ID])
			}
		}
		out = p.slot(out, m, nil, opportunities[m]["cpu"])
	}
	return out
}

// slot lists one slot against the highest-ranked ready job that could use
// it: a card job whose card E fits that card, or a CPU job whose cores and
// RAM E fit the machine now.
func (p *pass) slot(out []contract.IdleSlot, m *machine, d *device, opportunity contract.IdleSlot) []contract.IdleSlot {
	for _, j := range p.order {
		if j.started != nil || j.v.Reason != nil || !j.v.Ready {
			continue
		}
		for vi := range j.v.Variants {
			v := &j.v.Variants[vi]
			if d == nil && v.Cards > 0 || d != nil && (v.Cards == 0 || v.Target.Platform != d.d.Platform) ||
				ruleOut(j.v, v, m) != "" || !p.slotFits(j, vi, m, d) {
				continue
			}
			r, ok := j.here[m.v.ID]
			if !ok {
				r = p.out.Reasons[j.v.ID]
			}
			name := "cpu"
			if d != nil {
				name = d.d.ID
			}
			legit := r.Owner != contract.OwnerMycelium || r.By != nil && r.By.After(p.now)
			if legit && opportunity.Opportunity {
				return append(out, opportunity)
			}
			return append(out, contract.IdleSlot{Machine: m.v.ID, Slot: name, Job: j.v.ID, Code: r.Code, Legitimate: legit})
		}
	}
	if opportunity.Opportunity {
		return append(out, opportunity)
	}
	return out
}

func (p *pass) slotFits(j *job, vi int, m *machine, d *device) bool {
	v := &j.v.Variants[vi]
	e := p.estimate(j, vi, m)
	r := &route{j: j, m: m, vi: vi, v: v, est: e, host: clampBytes(e.PeakHost), cores: e.Cores, wholeHost: v.Exclusive && v.Cards == 0}
	if r.cores <= 0 {
		r.cores = float64(v.CPUCores)
	}
	if m.pools["ram"] == nil || m.slack("ram", nil) < r.host || m.cpu+1e-9 < r.cores {
		return false
	}
	if d == nil {
		_, ok := m.fit(r, nil)
		return ok
	}
	if r.sizeDevices() != "" || !slices.Contains(r.cands, d) || !m.cardFree(d, r, nil) {
		return false
	}
	r.cands = slices.DeleteFunc(r.cands, func(x *device) bool { return x.off != "" || !x.d.Unified && x.pool == nil })
	_, ok := m.fit(r, nil)
	return ok
}
