package plan

import (
	"cmp"
	"maps"
	"slices"

	"mycelium/v7/contract"
)

// A forecast is not an exit contract. Only a known command can finish on
// its own. A new placement in this pass has no committed identity yet.
func (p *pass) oneShot(j *job, a *contract.RunningAttempt) bool {
	if a == nil || j == nil || j.v.Running == nil || j.v.Running.Ref != a.Ref ||
		j.v.Replica || j.v.Class == "interactive" || a.Class == "interactive" ||
		a.UnconfirmedCustody || a.Inactive {
		return false
	}
	if m := p.byID[a.Machine]; m != nil {
		if m.live == nil {
			m.live = map[contract.AttemptRef]*holder{}
			for _, h := range m.holders {
				if h.a != nil {
					m.live[h.a.Ref] = h
				}
			}
		}
		h := m.live[a.Ref]
		return h != nil && !h.stopOverdue && !h.a.UnconfirmedCustody && !h.a.Inactive &&
			(!h.a.Stopping || !h.releaseBy.IsZero() && p.now.Before(h.releaseBy))
	}
	return !a.Stopping || !a.ReleaseBy.IsZero() && p.now.Before(a.ReleaseBy)
}

func (p *pass) releasesFor(r *route) []contract.AttemptRef {
	var refs []contract.AttemptRef
	_, limited := p.s.Policy.Limits[r.j.v.Project]
	for _, m := range p.machines {
		if m != r.m && !limited && r.j.v.GroupLimit == 0 {
			continue
		}
		for _, h := range m.holders {
			if !p.oneShot(h.job, h.a) || h.stopOverdue {
				continue
			}
			if m == r.m || limited && h.job.v.Project == r.j.v.Project ||
				r.j.v.GroupLimit > 0 && h.job.v.Group == r.j.v.Group {
				refs = append(refs, h.a.Ref)
			}
		}
	}
	slices.SortFunc(refs, func(a, b contract.AttemptRef) int {
		return cmp.Or(cmp.Compare(a.Job, b.Job), cmp.Compare(a.Attempt, b.Attempt))
	})
	return refs
}

// fitsOpening checks the head against the recorded exits only. A returned
// project slot counts once, and only while that exact attempt owns it.
func (p *pass) fitsOpening(r *route, refs []contract.AttemptRef) ([]string, bool) {
	leaving := make(map[contract.AttemptRef]bool, len(refs))
	project, group := p.running[r.j.v.Project], p.group[r.j.v.Group]
	for _, ref := range refs {
		j := p.jobs[ref.Job]
		if j == nil || !p.oneShot(j, j.v.Running) || j.v.Running.Ref != ref || leaving[ref] {
			continue
		}
		leaving[ref] = true
		if j.v.Project == r.j.v.Project {
			project--
		}
		if j.v.Group == r.j.v.Group {
			group--
		}
	}
	if limit, ok := p.s.Policy.Limits[r.j.v.Project]; ok && project >= limit {
		return nil, false
	}
	if r.j.v.GroupLimit > 0 && group >= r.j.v.GroupLimit {
		return nil, false
	}
	if r.m == nil {
		return nil, true // a peer competes only for the shared concurrency slots
	}
	if !r.diskFits() || r.m.setupFree < 1 {
		return nil, false
	}
	return r.m.fit(r, func(h *holder) bool {
		return h.a != nil && !h.stopOverdue && leaving[h.a.Ref]
	})
}

// Probe claims together in rank order. Each earlier virtual placement
// charges the same pools, cards and slots as a grant. Scratch and setup
// permits are charged until the temporary placements are unwound.
func (p *pass) withOpenings(visit func()) *fence {
	var conflict *fence
	held := 0
	for _, f := range p.claims {
		if _, ok := p.fitsOpening(f.r, f.opening.Releases); !ok {
			conflict = f
			break
		}
		if f.r.m == nil {
			p.countRunning(f.head.v, 1)
		} else {
			p.chargeStart(f.r, f.opening.Devices)
		}
		held++
	}
	if conflict == nil && visit != nil {
		visit()
	}
	for i := held - 1; i >= 0; i-- {
		r := p.claims[i].r
		if r.m == nil {
			p.countRunning(r.j.v, -1)
		} else {
			p.unhold(r, r.m.holders[len(r.m.holders)-1])
			r.m.setupFree++
		}
	}
	return conflict
}

func pinnedRoute(r *route, ids []string) *route {
	fixed := *r
	fixed.devices = ids
	fixed.cands = nil
	for _, d := range r.cands {
		if slices.Contains(ids, d.d.ID) {
			fixed.cands = append(fixed.cands, d)
		}
	}
	return &fixed
}

// Preserve a viable route even if rolling completion estimates change.
// Only an actual opening or loss of viability frees the choice.
func (p *pass) chooseOpening(j *job, routes []*route) (*route, *contract.Opening) {
	old := j.v.Opening
	var choices []*route
	candidates := map[*route]*contract.Opening{}
	for _, r := range routes {
		if !r.open() || r.prepare || r.missing != nil || r.fence != nil || r.m.setupFree < 1 || !r.diskFits() {
			continue
		}
		if old != nil && old.Machine == r.m.v.ID && old.Variant == r.vi && old.Cores == r.cores &&
			old.GroupLimit == j.v.GroupLimit && old.PeakCard == r.est.PeakCard && old.CardSource == r.est.CardSource &&
			old.Whole == r.wholeDev && len(old.Devices) == r.width && old.Scratch == uint64(r.scratch) &&
			maps.Equal(old.Expected, openingDemand(r, old.Devices)) {
			fixed := pinnedRoute(r, old.Devices)
			if _, ok := p.fitsOpening(fixed, old.Releases); ok {
				return fixed, old
			}
		}
		refs := p.releasesFor(r)
		if len(refs) == 0 {
			continue
		}
		cards, ok := p.fitsOpening(r, refs)
		if !ok {
			continue
		}
		o := &contract.Opening{GroupLimit: j.v.GroupLimit, PeakCard: r.est.PeakCard, CardSource: r.est.CardSource, Since: p.now, Generation: 1, Machine: r.m.v.ID, Variant: r.vi, Devices: cards, Whole: r.wholeDev,
			Cores: r.cores, Expected: openingDemand(r, cards), Scratch: uint64(r.scratch), Releases: refs}
		if old != nil {
			o.Generation, o.Since = old.Generation+1, old.Since
		}
		choices = append(choices, r)
		candidates[r] = o
	}
	if len(choices) == 0 {
		return nil, nil
	}
	best, _ := p.best(choices)
	o := candidates[best]
	return pinnedRoute(best, o.Devices), o
}

func openingDemand(r *route, cards []string) map[string]uint64 {
	demand := map[string]uint64{}
	for pool, n := range r.need(cards) {
		demand[pool] = uint64(n)
	}
	return demand
}

func (p *pass) precedingOpenings() []string {
	// The prefix is transitive: a slot on another machine can change
	// whether an intervening local head still has a viable opening.
	var prior []string
	for _, f := range p.claims {
		prior = append(prior, f.head.v.ID)
	}
	return prior
}

func (p *pass) saveOpening(j *job, routes []*route) bool {
	var r *route
	var o *contract.Opening
	p.withOpenings(func() { r, o = p.chooseOpening(j, routes) })
	if o == nil {
		return false
	}
	if p.out.Openings == nil {
		p.out.Openings = map[string]*contract.Opening{}
	}
	p.out.Openings[j.v.ID] = o
	f := &fence{opening: o, head: j, r: r, until: p.soon(r.m), need: r.need(o.Devices), cores: o.Cores}
	p.claims = append(p.claims, f)
	p.out.Fences = append(p.out.Fences, outFences(r.m, f)...)
	p.readyEnvironment(j, r)
	p.out.Reasons[j.v.ID] = p.reason(contract.ReasonWaitingForRoom, r.m.v.ID, &f.until, short(r))
	return true
}
