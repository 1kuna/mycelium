package plan

// A job counts once on each machine, even when several variants fit.
// Build the index only for a real tie. Recheck a machine after a start,
// preparation, forecast fence or replica preview changes its room.
type fitIndex struct {
	machines map[*machine]fitSet
	count    map[*job]int
}

type fitSet struct {
	jobs  []*job
	stamp fitStamp
}

type fitStamp struct {
	holders, permits, fences, claims int
	recipe                           string
	staging                          int64
}

func (p *pass) refreshFits(current *job) {
	if p.fits.machines == nil {
		p.fits = fitIndex{machines: map[*machine]fitSet{}, count: map[*job]int{}}
	}
	for _, m := range p.machines {
		if m.block != nil {
			continue
		}
		prev, ok := p.fits.machines[m]
		stamp := fitStamp{holders: len(m.holders), permits: m.setupFree, fences: len(m.fences),
			claims: len(p.claims), recipe: m.preparationKey, staging: m.preparationDisk}
		if ok && stamp == prev.stamp {
			continue
		}
		for _, j := range prev.jobs {
			p.fits.count[j]--
		}
		next := fitSet{stamp: stamp, jobs: prev.jobs[:0]}
		for _, j := range p.order {
			if j.rank.compare(current.rank) <= 0 || !j.v.Ready || j.v.Reason != nil || p.limit(j) != "" {
				continue
			}
			if p.fitsNow(j, m) {
				next.jobs = append(next.jobs, j)
				p.fits.count[j]++
			}
		}
		p.fits.machines[m] = next
	}
}

func (p *pass) fitsNow(j *job, m *machine) bool {
	for vi := range j.v.Variants {
		if p.routeNow(j, vi, m).startable() {
			return true
		}
	}
	return false
}

// Project and group slots disappear equally on every tied route. Count
// only losses caused by this particular allocation, including its permit.
func (p *pass) losses(r *route) int {
	if r.lossKnown {
		return r.losses
	}
	r.lossKnown = true
	p.refreshFits(r.j)
	h := p.chargeStart(r, r.devices)
	for _, j := range p.fits.machines[r.m].jobs {
		if p.fits.count[j] == 1 && j.rank.compare(r.j.rank) > 0 && p.limit(j) == "" && !p.fitsNow(j, r.m) {
			r.losses++
		}
	}
	p.unhold(r, h)
	r.m.setupFree++
	return r.losses
}
