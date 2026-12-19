package plan

import (
	"cmp"
	"maps"
	"math/big"
	"slices"

	"mycelium/v7/contract"
)

// IdleRelease follows real placement up to the first head for which the
// gateway can help. Never spend a voluntary release in this plan.
// current must stay false once the request ends or the snapshot changes.
// An interrupted search cannot establish minimum cost.
func IdleRelease(s contract.Snapshot, engines []contract.IdleEngine, current func() bool) contract.IdleRelease {
	d := &drainSearch{cost: map[contract.AttemptRef]int64{}, current: current}
	for _, e := range engines {
		if e.ReloadMS > 0 {
			d.cost[e.AttemptRef] = e.ReloadMS
		}
	}
	p := newPass(&s)
	p.drain = d
	p.placeRanked()
	if !current() {
		return contract.IdleRelease{} // no proven minimum
	}
	return contract.IdleRelease{Head: d.head, Engines: d.best}
}

type drainSearch struct {
	head    string
	cost    map[contract.AttemptRef]int64
	best    []contract.AttemptRef
	price   big.Int
	current func() bool
}

func (p *pass) considerDrain(j *job, routes []*route) {
	d := p.drain
	for _, r := range routes {
		if !d.current() {
			return
		}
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
		// Memory alone must suffice. Keep cores, exclusive devices and
		// concurrency slots charged even in this optimistic check.
		credit := func(h *holder, sign int64) {
			for name, n := range h.commit {
				if pool := r.m.pools[name]; pool != nil {
					pool.slack += sign * n
				}
			}
		}
		for _, h := range idle {
			credit(h, 1)
		}
		_, possible := r.m.fit(r, leaving)
		for _, h := range idle {
			credit(h, -1)
		}
		if !possible {
			continue
		}

		// Equal memory commitments are interchangeable. Require the
		// cheapest prefix of each profile, with job ID breaking ties.
		previous := make([]int, len(idle))
		selected := make([]bool, len(idle))
		for i, h := range idle {
			if !d.current() {
				return
			}
			previous[i] = -1
			for k := i - 1; k >= 0; k-- {
				if maps.Equal(h.commit, idle[k].commit) {
					previous[i] = k
					break
				}
			}
		}
		// Valid individual int64 measurements can overflow when summed.
		var search func(int, *big.Int, []contract.AttemptRef)
		search = func(start int, cost *big.Int, set []contract.AttemptRef) {
			var price big.Int
			for i := start; i < len(idle); i++ {
				if !d.current() {
					return
				}
				if k := previous[i]; k >= 0 && !selected[k] {
					continue
				}
				h := idle[i]
				price.SetInt64(d.cost[h.a.Ref])
				price.Add(&price, cost)
				if d.best != nil && price.Cmp(&d.price) >= 0 {
					return
				}
				credit(h, 1)
				selected[i] = true
				next := append(set, h.a.Ref)
				if _, ok := r.m.fit(r, leaving); ok {
					d.best = slices.Clone(next)
					d.price.Set(&price)
				} else {
					search(i+1, &price, next)
				}
				selected[i] = false
				credit(h, -1)
			}
		}
		search(0, new(big.Int), nil)
	}
}
