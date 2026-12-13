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
	m.claimant = nil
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
		if j == nil {
			continue
		}
		// A grant already holds real room. Keep its place until the
		// worker confirms the start or returns the grant.
		if j.v.Running != nil || j.started != nil {
			m.claimant = cmp.Or(m.claimant, j)
			continue
		}
		if j.v.State != contract.StateQueued || !j.v.Ready || j.v.Reason != nil {
			continue
		}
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
		j.reservedOn = m
		m.claimant = cmp.Or(m.claimant, j)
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

// Only the first eligible job can draw on the reservation. Other work keeps
// ordinary rank on what is left, including disjoint cards and other hosts.
// Probe before forecasting or moving anything: even short backfill cannot
// borrow this room. Never charge both a grant and its pending claim.
func (p *pass) protect(r *route) {
	m := r.m
	if r.j == m.claimant {
		return
	}
	// A new environment build can claim all available RAM.
	if r.missing == nil && r.j.reservedOn != m {
		// A job that fits now must fit beside the claims now. Otherwise
		// leave busy capacity in contention for normal rank and reclaim.
		// makeRoom checks the actual release set before ordering any stops.
		var g gone
		if _, fits := m.fit(r, nil); !fits {
			g = func(h *holder) bool { return h.a != nil }
		}
		if m.spare.fitsHost(r, g) {
			r.cands = slices.DeleteFunc(r.cands, func(d *device) bool { return !m.spare.cardFree(d, r, g) })
			if len(r.cands) >= r.width {
				return
			}
		}
	}
	reason := p.reservationWait(m)
	r.block = &reason
}

// A move or forecast can only spend the same release it would have
// used without a reservation. Projected claims never count as releases.
func (r *route) fitsBesideClaims(g gone) bool {
	if r.m.spare == nil || r.j == r.m.claimant {
		return true
	}
	_, fits := r.m.spare.fit(r, func(h *holder) bool { return h.a != nil && g(h) })
	return fits
}

func (p *pass) reservationWait(m *machine) contract.Reason {
	c := m.v.Reservation
	detail := "held by reservation " + c.ID + " until " + c.Until.Format(time.RFC3339Nano)
	reason := p.reason(contract.ReasonBehindHigher, m.v.ID, &c.Until, detail)
	reason.Clears = "the reserved jobs start or the reservation ends"
	reason.Next = "Mycelium retries when room opens"
	return reason
}
