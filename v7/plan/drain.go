package plan

import (
	"cmp"
	"slices"

	"mycelium/v7/contract"
)

// IdleRelease follows real placement up to the first head for which the
// gateway can help. Never spend a voluntary release in this plan.
func IdleRelease(s contract.Snapshot, engines []contract.IdleEngine) contract.IdleRelease {
	d := &drainSearch{cost: map[contract.AttemptRef]int64{}, probes: 4096}
	for _, e := range engines {
		if e.ReloadMS > 0 && e.ReloadMS <= 86400000 {
			d.cost[e.AttemptRef] = e.ReloadMS
		}
	}
	p := newPass(&s)
	p.drain = d
	p.placeRanked()
	if d.probes < 0 {
		return contract.IdleRelease{} // no proven minimum
	}
	return contract.IdleRelease{Head: d.head, Engines: d.best}
}

type drainSearch struct {
	head   string
	cost   map[contract.AttemptRef]int64
	best   []contract.AttemptRef
	price  int64
	probes int
}

func (p *pass) considerDrain(j *job, routes []*route) {
	d := p.drain
	for _, r := range routes {
		if !(r.open() || r.residentBlock) || r.prepare || r.missing != nil || r.fence != nil {
			continue
		}
		leaving, ok := p.openingReleases(r, p.releasesFor(r))
		if !ok {
			continue
		}
		if _, ok := r.m.fit(r, leaving); ok {
			d.best = nil // a one-shot exit on a peer is enough
			return
		}
		var idle []*holder
		deviceOnly := r.m.fitsHost(r, leaving)
		for _, h := range r.m.holders {
			if deviceOnly && !r.usesCandidateDevice(h) {
				continue
			}
			a := h.a
			if a == nil || d.cost[a.Ref] == 0 || h.stopping || a.Launching || a.Exited || a.Inactive || a.UnconfirmedCustody ||
				h.job == nil || !h.job.v.Replica || h.job.v.ReplicaDrain <= 0 || h.job.v.Running == nil || h.job.v.Running.Ref != a.Ref {
				continue
			}
			idle = append(idle, h)
		}
		slices.SortFunc(idle, func(a, b *holder) int {
			return cmp.Or(cmp.Compare(d.cost[a.a.Ref], d.cost[b.a.Ref]), cmp.Compare(a.a.Ref.Job, b.a.Ref.Job))
		})
		var search func(int, int64, []contract.AttemptRef)
		search = func(start int, cost int64, set []contract.AttemptRef) {
			for i := start; i < len(idle); i++ {
				h := idle[i]
				price := cost + d.cost[h.a.Ref]
				if d.best != nil && price >= d.price || d.probes < 0 {
					return
				}
				d.probes--
				// Keep the engine's cores, exclusive devices and concurrency
				// slots charged. Only its memory may change the verdict.
				for name, n := range h.commit {
					if pool := r.m.pools[name]; pool != nil {
						pool.slack += n
					}
				}
				next := append(set, h.a.Ref)
				if _, ok := r.m.fit(r, leaving); ok {
					d.best, d.price = slices.Clone(next), price
				} else {
					search(i+1, price, next)
				}
				for name, n := range h.commit {
					if pool := r.m.pools[name]; pool != nil {
						pool.slack -= n
					}
				}
			}
		}
		search(0, 0, nil)
	}
}
