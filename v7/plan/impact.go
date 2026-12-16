package plan

import "slices"

// Compare the work that can start after either placement. The first rank
// that can start in only one replay decides. Counting lost routes equates
// one blocked urgent job with one blocked low job and misses contention
// between jobs which can individually fit on the same remaining machine.
func (p *pass) compareFill(a, b *route) int {
	return slices.Compare(p.fillAfter(b, true), p.fillAfter(a, true))
}

// The shadow pass prefers the route that leaves the next affected rank a
// legal start. Unlike a shadow pass that just picks by machine ID, this
// can see that the remaining portable job should leave a contested route.
func (p *pass) availabilityTie(a, b *route) (int, string) {
	if a.backfill == b.backfill {
		if c := slices.Compare(p.fillAfter(b, false), p.fillAfter(a, false)); c != 0 {
			return c, "leaves room for the next affected rank"
		}
	}
	return p.placementTie(a, b)
}

func (p *pass) fillAfter(first *route, allocate bool) []uint8 {
	score := &first.fill
	if !allocate {
		score = &first.available
	}
	if *score != nil {
		return *score
	}
	charged := []*route{first}
	p.chargeStart(first, first.devices)
	bits := make([]uint8, len(p.order))
	*score = bits
	permits := 0
	for _, m := range p.machines {
		if m.block == nil {
			permits += max(0, m.setupFree)
		}
	}
	for i, j := range p.order {
		if permits == 0 {
			break
		}
		if j.rank.compare(first.j.rank) <= 0 || !j.v.Ready || j.v.Reason != nil || p.limit(j) != "" {
			continue
		}
		routes := p.immediateRoutes(j, !allocate)
		if len(routes) != 0 {
			bits[i] = 1
			if allocate {
				r, _ := p.pick(routes, p.availabilityTie)
				p.chargeStart(r, r.devices)
				charged = append(charged, r)
				permits--
			}
		}
	}
	for i := len(charged) - 1; i >= 0; i-- {
		r := charged[i]
		p.unhold(r, r.m.holders[len(r.m.holders)-1])
		r.m.setupFree++
	}
	return *score
}

// A replay considers immediate placements with the same eligibility, cost
// comparison, room and fences. Tie breaking in the replay avoids recursing
// through combinations of future choices.
func (p *pass) immediateRoutes(j *job, firstFit bool) []*route {
	if j.v.YieldTo != "" {
		j.yield = p.yieldFence(p.jobs[j.v.YieldTo])
		defer func() { j.yield = nil }()
	}
	var routes []*route
	for _, m := range p.machines {
		if m.block != nil || m.setupFree < 1 {
			continue
		}
		for vi := range j.v.Variants {
			r := p.routeNow(j, vi, m)
			if r.startable() {
				if firstFit {
					return []*route{r}
				}
				routes = append(routes, p.startOptions(r)...)
			}
		}
	}
	return gateShared(preferIsolatedRoutes(routes))
}
