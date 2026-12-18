package plan

import (
	"mycelium/v7/contract"
	"slices"
)

// Compare the work that can start after either placement. The first rank
// that can start in only one replay decides. Counting lost routes equates
// one blocked urgent job with one blocked low job and misses contention
// between jobs which can individually fit on the same remaining machine.
func (p *pass) compareFill(a, b *route) int {
	if p.shadowRoom == nil {
		p.indexShadow()
	}
	order, _ := p.placementTie(a, b)
	switch {
	case order < 0 && p.greedyFillsPrefix(a), order > 0 && p.greedyFillsPrefix(b):
		return 0
	}
	p.greedyFillsPrefix(a)
	p.greedyFillsPrefix(b)
	return slices.Compare(p.fillAfter(b, true), p.fillAfter(a, true))
}

// Starting each available rank up to the bound on concurrent starts
// proves optimal fill. Use the bound before choosing any route because
// charges can consume several slots' worth of capacity at once.
func (p *pass) greedyFillsPrefix(first *route) bool {
	if first.greedy != nil {
		return *first.greedy
	}
	upper := p.shadowPermits() - 1
	spent := []placement{p.hold(first, first.devices, &holder{}, true)}
	defer func() { p.restore(spent...) }()
	complete := true
	bits := make([]uint8, len(p.order))
	for _, j := range p.order[first.j.position+1:] {
		if len(spent)-1 == upper {
			break
		}
		if len(j.shadow) == 0 || p.limit(j) != "" {
			continue
		}
		routes := p.immediateRoutes(j, false)
		r, _ := p.pick(routes, p.placementTie)
		if r == nil {
			complete = false
			break
		}
		bits[j.position] = 1
		spent = append(spent, p.hold(r, r.devices, &holder{}, true))
	}
	if complete {
		first.fill = bits
	}
	first.greedy = &complete
	return complete
}

// Preserve the best prefix found so far. When a rank cannot fit, replay
// the assigned jobs together with that rank. Moving just one job misses
// a whole-card request behind several partial grants.
func (p *pass) assignedFill(first *route) []uint8 {
	defer p.restore(p.hold(first, first.devices, &holder{}, true))
	a := shadowAssignments{p: p, used: make(map[*machine]int), budget: len(first.j.shadow)}
	defer func() { p.restore(a.spent...) }()
	bits := make([]uint8, len(p.order))
	// Later exchanges can recover fragmented room. Only the bound before
	// these provisional assignments can rule out another start.
	upper := p.shadowPermits()
	for _, j := range p.order[first.j.position+1:] {
		if len(a.routes) == upper {
			break
		}
		if len(j.shadow) == 0 || p.limit(j) != "" {
			continue
		}
		if r, _ := p.pick(p.immediateRoutes(j, false), p.placementTie); r != nil {
			a.charge(r)
		} else if !a.repack(j) {
			continue
		}
		// Every candidate host can explore the assigned routes once.
		// An impossible request on another host cannot spend its retries.
		a.budget += len(j.shadow)
		bits[j.position] = 1
	}
	return bits
}

type shadowAssignments struct {
	p      *pass
	routes []*route
	spent  []placement
	used   map[*machine]int
	budget int
}

func (a *shadowAssignments) charge(r *route) {
	a.routes = append(a.routes, r)
	a.spent = append(a.spent, a.p.hold(r, r.devices, &holder{}, true))
}

func (a *shadowAssignments) repack(j *job) bool {
	// Keep fixed grants charged. Moving a portable CPU job can free a
	// setup slot, but cannot make two fixed GPU reservations fit.
	movable := func(h *holder) bool {
		for i, c := range a.spent {
			if c.h == h {
				r := a.routes[i]
				return len(r.j.shadow) > 1 || len(r.j.shadow[0].cands) > r.width
			}
		}
		return false
	}
	var target *machine
	for _, r := range j.shadow {
		m := r.m
		if a.used[m] < a.budget && (target == nil || a.used[m] < a.used[target]) && m.fitsHost(r, movable) && m.hasCards(r, movable) {
			target = m
		}
	}
	if target == nil {
		return false
	}
	alternatives := a.budget - a.used[target] - 1
	before := a.routes
	a.p.restore(a.spent...)
	a.spent, a.routes = nil, nil
	if len(a.p.immediateRoutes(j, true)) > 0 {
		jobs := make([]*job, 0, len(before)+1)
		for _, r := range before {
			jobs = append(jobs, r.j)
		}
		jobs = append(jobs, j)
		slices.SortStableFunc(jobs, func(a, b *job) int { return len(a.shadow) - len(b.shadow) })
		if a.assign(jobs, &alternatives) {
			a.used[target] = a.budget - alternatives
			return true
		}
	}
	// Restoring the old assignment also costs one charge per job.
	a.used[target] = a.budget - max(0, alternatives-len(before))
	for _, r := range before {
		a.charge(r)
	}
	return false
}

// All jobs here must fit together. Try the most constrained jobs first
// so a pinned request fails before we explore unrelated portable routes.
func (a *shadowAssignments) assign(jobs []*job, alternatives *int) bool {
	if len(jobs) == 0 {
		return true
	}
	if len(jobs) > a.p.shadowPermits() {
		return false
	}
	routes := a.p.immediateRoutes(jobs[0], false)
	preferred, _ := a.p.pick(routes, a.p.placementTie)
	if preferred == nil {
		return false
	}
	i := slices.Index(routes, preferred)
	routes[0], routes[i] = routes[i], routes[0]
	for i, r := range routes {
		if i > 0 {
			if *alternatives == 0 {
				return false
			}
			*alternatives--
		}
		a.charge(r)
		if a.assign(jobs[1:], alternatives) {
			return true
		}
		last := len(a.spent) - 1
		a.p.restore(a.spent[last])
		a.spent, a.routes = a.spent[:last], a.routes[:last]
	}
	return false
}

type shadowRoom struct {
	hostOnly bool
	cards    map[*device]shadowCard
	minCores float64
	minRAM   int64
}

type shadowCard struct {
	shared, whole *route // least demand of either sharing mode
}

// Index the resource shapes available to the whole ready queue. A bound
// may count room for jobs already considered or ignore host limits, but
// cannot skip a rank that still has a route. In particular, unused setup
// permits cannot start GPU jobs after the last compatible card fills.
func (p *pass) indexShadow() {
	p.shadowRoom = make(map[*machine]*shadowRoom, len(p.machines))
	for _, j := range p.order {
		if !j.v.Ready || j.v.Reason != nil {
			continue
		}
		for _, m := range p.machines {
			if m.block != nil {
				continue
			}
			for vi := range j.v.Variants {
				r := p.routeTemplate(j, vi, m, &j.v.Variants[vi], p.estimate(j, vi, m), false)
				if !r.open() || r.missing != nil {
					continue
				}
				r.prepare = !contract.Prepared(*r.v, m.v.Ready)
				j.shadow = append(j.shadow, r)
				room := p.shadowRoom[m]
				if room == nil {
					room = &shadowRoom{minCores: r.cores, minRAM: r.host}
					p.shadowRoom[m] = room
				}
				room.minCores = min(room.minCores, r.cores)
				room.minRAM = min(room.minRAM, r.host)
				if r.width == 0 {
					room.hostOnly = true
					continue
				}
				if room.hostOnly {
					continue
				}
				if room.cards == nil {
					room.cards = map[*device]shadowCard{}
				}
				for _, d := range r.cands {
					card := room.cards[d]
					best := &card.shared
					if r.wholeDev {
						best = &card.whole
					}
					if *best == nil || r.cardPeak(d.pool) < (*best).cardPeak(d.pool) {
						*best = r
					}
					room.cards[d] = card
				}
			}
		}
	}
}

func (p *pass) shadowPermits() int {
	permits := 0
	for m, room := range p.shadowRoom {
		if m.setupFree <= 0 {
			continue
		}
		permits += room.permits(m)
	}
	return permits
}

func (room *shadowRoom) permits(m *machine) int {
	permits := m.setupFree
	if room.minCores > 0 {
		permits = int(min(float64(permits), max(0, (m.cpu+1e-9)/room.minCores)))
	}
	if room.minRAM > 0 {
		permits = min(permits, int(max(0, m.slack("ram", nil))/room.minRAM))
	}
	if room.hostOnly || permits == 0 {
		return permits
	}
	var possible int64
	for d, card := range room.cards {
		switch {
		case card.shared != nil && m.cardFree(d, card.shared, nil):
			need := card.shared.cardPeak(d.pool)
			if d.d.Unified || d.pool == nil || need == 0 {
				return permits
			}
			possible += min(int64(permits), m.slack(d.d.ID, nil)/need)
		case card.whole != nil && m.cardFree(d, card.whole, nil):
			possible++
		}
		if possible >= int64(permits) {
			return permits
		}
	}
	return int(possible)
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
	spent := []placement{p.hold(first, first.devices, &holder{}, true)}
	defer func() { p.restore(spent...) }()
	bits := make([]uint8, len(p.order))
	*score = bits
	permits := p.shadowPermits()
	for _, j := range p.order[first.j.position+1:] {
		if permits == 0 {
			break
		}
		if len(j.shadow) == 0 || p.limit(j) != "" {
			continue
		}
		routes := p.immediateRoutes(j, !allocate)
		if len(routes) != 0 {
			bits[j.position] = 1
			if allocate {
				r, _ := p.pick(routes, p.availabilityTie)
				spent = append(spent, p.hold(r, r.devices, &holder{}, true))
				permits = p.shadowPermits()
			}
		}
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
	for _, base := range j.shadow {
		if base.startDeficit() != "" {
			continue
		}
		probe := *base
		if len(probe.cands) > 1 && len(probe.m.fences) > 0 {
			probe.cands = probe.m.uncontestedFirst(j, slices.Clone(probe.cands))
		}
		if r := p.fitRoute(&probe); r.startable() {
			if firstFit {
				return []*route{r}
			}
			routes = append(routes, p.startOptions(r)...)
		}
	}
	return gateShared(preferIsolatedRoutes(routes))
}
