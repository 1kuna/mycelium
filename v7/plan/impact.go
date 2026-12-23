package plan

import "slices"

// fill reports which later jobs can also start now once first does, in rank
// order. full means no other route could start more of them. It stops early
// once it falls behind most.
func (p *pass) fill(first *route, later []*job, most []uint8) (bits []uint8, full bool) {
	left := -1 // first takes a permit too
	for _, m := range p.machines {
		left += max(0, m.setupFree)
	}
	defer p.restore(p.hold(first, first.devices, &holder{}, true))
	a := assignment{p: p}
	defer func() { p.restore(a.spent...) }()
	bits, full = make([]uint8, len(later)), true
	var failed []*route
	for i, j := range later {
		if len(a.seats) == left {
			break
		}
		if p.limit(j) != "" {
			continue
		}
		// Work that needs at least as much as a job that just failed
		// fails too. This keeps a long queue of similar jobs cheap.
		hopeless := !slices.ContainsFunc(j.candidates, func(r *route) bool {
			return !slices.ContainsFunc(failed, r.needsAtLeast)
		})
		if !hopeless && a.place(j, nil, map[*job]bool{}) {
			bits[i] = 1
		} else {
			full = false
			if !hopeless {
				failed = append(failed, j.candidates...)
			}
		}
		if most != nil && slices.Compare(bits[:i+1], most[:i+1]) < 0 {
			break
		}
	}
	return bits, full
}

// startable lists the jobs ranked after j that have a route with room now.
// Room only shrinks during a pass, so a route without room is dropped.
func (p *pass) startable(j *job) []*job {
	var out []*job
	for _, o := range p.order[j.position+1:] {
		if !o.v.Ready || o.v.Reason != nil {
			continue
		}
		if !o.listed {
			o.listed = true
			for _, m := range p.machines {
				for vi := range o.v.Variants {
					if m.block != nil {
						continue
					}
					r := p.routeTemplate(o, vi, m, &o.v.Variants[vi], p.estimate(o, vi, m), false)
					if r.open() && r.missing == nil {
						r.prepare = !r.v.Prepared(o.v.PrivateSetup(), m.v)
						o.candidates = append(o.candidates, r)
					}
				}
			}
		}
		o.candidates = slices.DeleteFunc(o.candidates, func(r *route) bool {
			return r.startDeficit() != "" || !r.m.fitsHost(r, nil) || !r.m.hasCards(r, nil)
		})
		if len(o.candidates) > 0 {
			out = append(out, o)
		}
	}
	return out
}

// needsAtLeast reports that r can't have room where o has none.
func (r *route) needsAtLeast(o *route) bool {
	return r.m == o.m && r.host >= o.host && r.cores >= o.cores && r.width >= o.width && r.card >= o.card && r.scratch >= o.scratch &&
		r.guestRAM == o.guestRAM && (r.wholeDev || !o.wholeDev) && (r.wholeHost || !o.wholeHost) && (r.jobSlot || !o.jobSlot) &&
		!slices.ContainsFunc(r.cands, func(d *device) bool { return !slices.Contains(o.cands, d) })
}

// assignment holds the starts one fill has chosen so far.
type assignment struct {
	p     *pass
	seats []*seat
	spent []placement
}

type seat struct {
	r *route
	h *holder
}

func (a *assignment) charge(s *seat) {
	a.seats = append(a.seats, s)
	a.spent = append(a.spent, a.p.hold(s.r, s.r.devices, s.h, true))
}

func (a *assignment) reset(seats []*seat) {
	a.p.restore(a.spent...)
	a.seats, a.spent = nil, nil
	for _, s := range seats {
		a.charge(s)
	}
}

// place starts j beside the jobs already seated, moving some of them
// elsewhere if that is what it takes. Each job moves at most once per call,
// which bounds the search by the number of seats. A moved job never leaves
// was for a clearly slower route: at its own turn, best would not pay that
// for lower-ranked work unless sharing costs are measured.
func (a *assignment) place(j *job, was *route, moved map[*job]bool) bool {
	if a.seat(j, func(r *route) bool {
		return was == nil || was.est.DeviceTiming.Shared > 0 || !clearlyBetter(a.p.cost(was), a.p.cost(r))
	}) {
		return true
	}
	moved[j] = true
	for _, base := range j.candidates {
		var hs []*holder
		on := map[*holder]*route{}
		for _, s := range slices.Backward(a.seats) {
			// A job with a single route could only return to the same room.
			if o := s.r.j; s.r.m == base.m && !moved[o] && (len(o.candidates) > 1 || len(o.candidates[0].cands) > s.r.width) {
				hs, on[s.h] = append(hs, s.h), s.r
			}
		}
		if len(hs) == 0 {
			continue
		}
		victims, ok := base.m.release(base, nil, hs)
		if !ok {
			continue
		}
		if len(victims) == 0 {
			victims = hs[:1] // only short of a setup permit or scratch
		}
		before := a.seats
		a.reset(slices.DeleteFunc(slices.Clone(before), func(s *seat) bool { return slices.Contains(victims, s.h) }))
		if a.seat(j, func(r *route) bool { return r.m == base.m }) &&
			!slices.ContainsFunc(victims, func(h *holder) bool { return !a.place(on[h].j, on[h], moved) }) {
			return true
		}
		a.reset(before)
	}
	return false
}

// seat starts j on the pick of its allowed routes with room now.
func (a *assignment) seat(j *job, allowed func(*route) bool) bool {
	r, _ := a.p.pick(slices.DeleteFunc(a.p.immediateRoutes(j), func(r *route) bool { return !allowed(r) }))
	if r == nil {
		return false
	}
	a.charge(&seat{r: r, h: &holder{}})
	return true
}

// immediateRoutes lists where j can start now, under the same eligibility,
// room and fences as a real placement.
func (p *pass) immediateRoutes(j *job) []*route {
	if j.v.YieldTo != "" {
		j.yield = p.yieldFence(p.jobs[j.v.YieldTo])
		defer func() { j.yield = nil }()
	}
	var routes []*route
	for _, base := range j.candidates {
		if base.startDeficit() != "" {
			continue
		}
		probe := *base
		if len(probe.cands) > 1 && len(probe.m.fences) > 0 {
			probe.cands = probe.m.uncontestedFirst(j, slices.Clone(probe.cands))
		}
		if r := p.fitRoute(&probe); r.startable() {
			routes = append(routes, p.startOptions(r)...)
		}
	}
	return gateShared(preferIsolatedRoutes(routes))
}
