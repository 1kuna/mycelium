package plan

import (
	"cmp"
	"slices"
	"time"

	"mycelium/v7/contract"
)

// Project the room left after all pending claims, once per change in
// the named jobs. Use the normal sizing and packing rules on a private copy so
// these holds never trigger pressure stops or consume project limits.
func (p *pass) reserve(m *machine) {
	spare := *m
	spare.spare, spare.fences = nil, nil
	spare.holders = slices.Clone(m.holders)
	spare.pools = make(map[string]*pool, len(m.pools))
	for name, pl := range m.pools {
		available := *pl
		spare.pools[name] = &available
	}
	for _, id := range m.v.Reservation.Jobs {
		j := p.jobs[id]
		if j == nil || j.v.State != contract.StateQueued || j.v.Running != nil || j.started != nil {
			continue
		}
		j.reservedOn = m
		var routes []*route
		for vi := range j.v.Variants {
			r := p.routeNow(j, vi, &spare)
			if r.ruled == "" {
				routes = append(routes, r)
			}
		}
		r, _ := p.best(routes)
		if r == nil {
			continue
		}
		// RAM may be short while cards are free. When even the cards
		// are busy, take those with most room after earlier claims.
		if r.width > 0 {
			cards := spare.freeCards(r, nil)
			if len(cards) < r.width {
				slices.SortStableFunc(r.cands, func(a, b *device) int {
					return cmp.Compare(spare.slack(b.d.ID, nil), spare.slack(a.d.ID, nil))
				})
				for _, d := range r.cands {
					if !slices.Contains(cards, d) {
						cards = append(cards, d)
					}
				}
			}
			r.devices = cardIDs(cards[:min(len(cards), r.width)])
		}
		spare.charge(r, r.devices, &holder{})
	}
	m.spare = nil
	if len(spare.holders) > len(m.holders) {
		m.spare = &spare
	}
}

// Only the first named job can draw on the reservation. Other work keeps
// ordinary rank on what is left, including disjoint cards and other hosts.
// Probe before forecasting or moving anything: even short backfill cannot
// borrow this room. Never charge both a grant and its pending claim.
func (p *pass) protect(r *route) {
	m := r.m
	c := m.v.Reservation
	if r.j.v.ID == c.Jobs[0] {
		return
	}
	// A new environment build can claim all available RAM.
	if r.missing == nil && !slices.Contains(c.Jobs, r.j.v.ID) && m.spare.fitsHost(r, nil) {
		r.cands = slices.DeleteFunc(r.cands, func(d *device) bool { return !m.spare.cardFree(d, r, nil) })
		if len(r.cands) >= r.width {
			return
		}
	}
	detail := "held by reservation " + c.ID + " until " + c.Until.Format(time.RFC3339Nano)
	reason := p.reason(contract.ReasonBehindHigher, m.v.ID, &c.Until, detail)
	reason.Clears = "the reserved jobs start or the reservation ends"
	reason.Next = "Mycelium retries when room opens"
	r.block = &reason
}
