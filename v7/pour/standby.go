package pour

import (
	"cmp"
	"slices"
)

// standby names the machine where each copied job would go on if its own were
// lost now: one with room, or else one where lower-ranked work can leave
// before the loss could be made good anyway. Keep a destination that still
// fits: a worker reports a large file only once it has all of it. The
// jobs of one machine would come together, so each leaves the next its room
// taken; two machines are not expected to go at once. This keeps no room and
// stops nothing: the job queues like any other when the time comes.
func (p *pass) standby() {
	for _, lost := range p.machines {
		var hs []*hold
		for _, h := range lost.holds {
			if h.j != nil && h.j.on == h && h.j.v.Copy != nil && !h.leaves && !h.a.Exited {
				hs = append(hs, h)
			}
		}
		if len(hs) == 0 {
			continue
		}
		slices.SortFunc(hs, func(a, b *hold) int { return compareRank(a.j, b.j) })
		var came []*hold
		disks := map[*machine]disk{}
		left := map[*hold]bool{}
		removed := func(h *hold) bool { return h.leaves || left[h] }
		for _, h := range hs {
			var best choice
			var outs []*hold
			v := *h.j.v
			v.CutOff, v.Running = true, nil
			j := *h.j
			j.v, j.routes, j.on = &v, nil, nil
			for _, r := range p.roomy(&j) {
				lacks, wakes := h.j.v.Copy.Missing[r.m.v.ID]
				if !wakes || r.m == lost || r.vi != h.a.Variant || !r.open() || r.worse || !r.m.v.Inventory.RetainsData(0) || r.m.tight || r.m.noServer(r) {
					continue
				}
				c, out, ok := p.takesOver(&j, r, removed)
				if !ok {
					continue
				}
				if r.m.v.ID == v.Copy.Standby {
					best, outs = c, out
					break
				}
				if best.r == nil || cmp.Or(falseFirst(len(out) > 0, len(outs) > 0), cmp.Compare(lacks, h.j.v.Copy.Missing[best.r.m.v.ID]), prefer(&c, &best)) < 0 {
					best, outs = c, out
				}
			}
			if best.r == nil {
				continue
			}
			for _, o := range outs {
				left[o] = true
			}
			m := best.r.m
			if _, ok := disks[m]; !ok {
				disks[m] = m.disk
			}
			came = append(came, m.add(best.r, best.devs, p.now))
			m.disk = m.disk.spend(best.r.writes)
			m.setups--
			if p.out.Standby == nil {
				p.out.Standby = map[string]string{}
			}
			p.out.Standby[h.j.v.ID] = best.r.m.v.ID
		}
		for _, h := range came {
			h.r.m.drop(h)
			h.r.m.disk = disks[h.r.m]
			h.r.m.setups++
		}
	}
}

// takesOver says whether j would have r's room once the work that removed marks
// is gone, and which lower-ranked work would have to follow it.
func (p *pass) takesOver(j *job, r *route, removed gone) (c choice, out []*hold, ok bool) {
	if c, ok = p.afterDepartures(r, removed); ok {
		return c, nil, true
	}
	if j.v.Spare || !j.v.Refusals.Press(r.m.v.ID, p.now) || r.m.breaks(r) != nil {
		return choice{}, nil, false
	}
	gone := func(h *hold) bool { return removed(h) || slices.Contains(out, h) }
	for _, l := range p.leavers(j, r) {
		if h := l.h; h.a == nil || h.tier <= j.tier || removed(h) || p.leaves(h)+r.m.v.Allowance > j.v.Copy.Takeover {
			continue
		}
		out = append(out, l.h)
		if c, ok = p.afterDepartures(r, gone); ok {
			return c, out, true
		}
	}
	return choice{}, nil, false
}
