package plan

import (
	"cmp"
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
	return contract.IdleRelease{Head: d.head, Engines: d.best, DeviceOnly: d.deviceOnly && len(d.best) > 0}
}

type drainSearch struct {
	head       string
	cost       map[contract.AttemptRef]int64
	best       []contract.AttemptRef
	deviceOnly bool
	price      big.Int
	current    func() bool
}

func (p *pass) considerDrain(j *job, routes []*route) {
	d := p.drain
	for _, r := range routes {
		if !d.current() {
			return
		}
		if !(r.open() || r.residentBlock) || r.prepare || r.missing != nil || r.fence != nil || !j.v.Refusals.Disk(r.m.v.ID).Presses(p.now) {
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
		d.search(r, leaving, idle, new(big.Int), nil, deviceOnly)
	}
}

// Credit memory alone. Cores, exclusive devices and slots remain charged.
func (m *machine) creditMemory(commit map[string]int64, sign int64) {
	for name, n := range commit {
		if pool := m.pools[name]; pool != nil {
			pool.slack += sign * n
		}
	}
}

// The cheapest k remaining engines bound how many can improve the best
// price. Give each pool its largest k credits independently. Even if
// those credits require different engines, failure rules out the entire
// branch. Only an actual subset can become the answer.
func (d *drainSearch) possible(r *route, leaving gone, idle []*holder, cost *big.Int) bool {
	k := len(idle)
	if d.best != nil {
		var price big.Int
		price.Set(cost)
		for i, h := range idle {
			price.Add(&price, big.NewInt(d.cost[h.a.Ref]))
			if price.Cmp(&d.price) >= 0 {
				k = i
				break
			}
		}
	}
	if k == 0 {
		return false
	}
	// A host-only release cannot also fund a card. Even if all
	// device holders return their RAM, reserve enough of the k choices
	// for the remaining host shortfall before pricing any device.
	free := r.m.slack("ram", leaving)
	var hostOnly []int64
	credits := make(map[string][]int64)
	for _, h := range idle {
		if len(h.commit) == 1 && h.commit["ram"] > 0 {
			hostOnly = append(hostOnly, h.commit["ram"])
		} else {
			free += h.commit["ram"]
		}
		for name, n := range h.commit {
			credits[name] = append(credits[name], n)
		}
	}
	deviceSlots := k
	if r.width > 0 && free < r.host {
		slices.Sort(hostOnly)
		for i := len(hostOnly) - 1; i >= 0 && free < r.host; i-- {
			free += hostOnly[i]
			deviceSlots--
		}
		if deviceSlots < 0 || free < r.host {
			return false
		}
	}
	upper := make(map[string]int64, len(credits))
	for name, values := range credits {
		limit := k
		if name != "ram" {
			limit = deviceSlots
		}
		if len(values) > limit {
			slices.Sort(values)
			values = values[len(values)-limit:]
		}
		for _, n := range values {
			upper[name] += n
		}
	}
	r.m.creditMemory(upper, 1)
	_, ok := r.m.fit(r, leaving)
	r.m.creditMemory(upper, -1)
	return ok
}

func (d *drainSearch) search(r *route, leaving gone, idle []*holder, cost *big.Int, set []contract.AttemptRef, deviceOnly bool) {
	// Valid individual int64 measurements can overflow when summed.
	var price big.Int
	for i, h := range idle {
		if !d.current() || !d.possible(r, leaving, idle[i:], cost) {
			return
		}
		price.SetInt64(d.cost[h.a.Ref])
		price.Add(&price, cost)
		r.m.creditMemory(h.commit, 1)
		next := append(set, h.a.Ref)
		if _, ok := r.m.fit(r, leaving); ok {
			d.best = slices.Clone(next)
			d.deviceOnly = deviceOnly
			d.price.Set(&price)
		} else {
			d.search(r, leaving, idle[i+1:], &price, next, deviceOnly)
		}
		r.m.creditMemory(h.commit, -1)
	}
}
