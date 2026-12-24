package pour

import (
	"cmp"
	"slices"
)

// standby names the machine where each copied job would go on if its own were
// lost now: one with room, or else one where lower-ranked work can leave
// before the loss could be made good anyway. Among those it is the one that
// lacks least of the copy, so it stays the same as long as it will do. The
// jobs of one machine would come together, so each leaves the next its room
// taken; two machines are not expected to go at once. This keeps no room and
// stops nothing: the job queues like any other when the time comes.
func (p *pass) standby() {
	for _, lost := range p.machines {
		var hs []*hold
		for _, h := range lost.holds {
			if h.a != nil && h.j != nil && h.j.v.Copy != nil && !h.leaves && !h.a.Exited {
				hs = append(hs, h)
			}
		}
		slices.SortFunc(hs, func(a, b *hold) int { return compareRank(a.j, b.j) })
		var came []*hold
		left := map[*hold]bool{}
		removed := func(h *hold) bool { return h.leaves || left[h] }
		for _, h := range hs {
			var best choice
			var outs []*hold
			for _, r := range p.roomy(h.j) {
				lacks, wakes := h.j.v.Copy.Missing[r.m.v.ID]
				if !wakes || r.m == lost || r.vi != h.a.Variant || r.never != "" || r.trial || r.block != nil || r.m.tight || r.m.noServer(r) {
					continue
				}
				c, out, ok := p.takesOver(h.j, r, removed)
				if !ok {
					continue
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
			came = append(came, best.r.m.add(best.r, best.devs, p.now))
			if p.out.Standby == nil {
				p.out.Standby = map[string]string{}
			}
			p.out.Standby[h.j.v.ID] = best.r.m.v.ID
		}
		for _, h := range came {
			h.r.m.drop(h)
		}
	}
}

// takesOver says whether j would have r's room once the work that removed marks
// is gone, and which lower-ranked work would have to follow it.
func (p *pass) takesOver(j *job, r *route, removed gone) (c choice, out []*hold, ok bool) {
	if c, ok = p.fits(r, removed); ok {
		return c, nil, true
	}
	gone := func(h *hold) bool { return removed(h) || slices.Contains(out, h) }
	for _, l := range p.leavers(j, r) {
		if h := l.h; h.a == nil || h.tier <= j.tier || removed(h) || p.leaves(h)+r.m.v.Allowance > j.v.Copy.Takeover {
			continue
		}
		out = append(out, l.h)
		if c, ok = p.fits(r, gone); ok {
			return c, out, true
		}
	}
	return choice{}, nil, false
}
