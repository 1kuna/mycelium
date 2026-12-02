package placement

import (
	"cmp"
	"slices"
)

// victim is one live attempt's use of one short pool.
type victim struct {
	h                   *holder
	footprint, expected float64
}

// memoryStops stops one attempt per short pool (memory v2 R4). A pool is
// short when its fresh sample is inside its keep, or its forecast falls
// below zero. A forecast alone stops only work over its expected size: work
// loading inside its own hold, with room for it, is never stopped.
// Nonresumable production is left to the kernel, which prefers it as a
// victim (MY-59). Each pool waits for one stop to release before the next.
func (p *pass) memoryStops(plan *Plan) {
	for _, r := range p.rooms {
		pools := []struct {
			name string
			pool *Pool
			use  func(*holder) (float64, float64, bool)
		}{{"ram", &r.m.RAM, func(h *holder) (float64, float64, bool) { return h.footprint, h.expected, true }}}
		for _, c := range r.cards {
			if c.Unified {
				continue
			}
			pools = append(pools, struct {
				name string
				pool *Pool
				use  func(*holder) (float64, float64, bool)
			}{"card/" + c.ID, &c.Pool, func(h *holder) (float64, float64, bool) {
				if _, ok := h.cards[c.ID]; !ok {
					return 0, 0, false
				}
				a := h.job.live()
				return c.Usage[AttemptKey{h.job.ID, h.attempt}].Footprint, a.Card, true
			}})
		}
		for _, pool := range pools {
			pl := pool.pool
			forecast := pl.Forecast != nil && *pl.Forecast < 0
			if pl.Stale || pl.Free >= 0 && !forecast {
				continue
			}
			var candidates []victim
			pending := false
			for _, h := range r.holders {
				fp, e, on := pool.use(h)
				if !on || h.pass {
					continue
				}
				if h.stopping {
					pending = pending || h.job.live().StopCause == "memory"
					continue
				}
				if h.job.Class == "production" && !h.job.Resumable || pl.Free >= 0 && fp <= e {
					continue
				}
				candidates = append(candidates, victim{h, fp, e})
			}
			if pending || len(candidates) == 0 {
				continue
			}
			slices.SortFunc(candidates, func(a, b victim) int {
				return cmp.Or(cmp.Compare(b.h.tier, a.h.tier), cmp.Compare(b.footprint-b.expected, a.footprint-a.expected),
					prefer(a.h.job.Resumable, b.h.job.Resumable), b.h.started().Compare(a.h.started()))
			})
			v := candidates[0]
			s := Stop{Job: v.h.job.ID, Attempt: v.h.attempt, Machine: r.m.ID, Cause: "memory", Pool: pool.name,
				Save: v.h.job.Resumable, Grace: stopGrace, Free: pl.Free, Overshoot: max(0, v.footprint-v.expected)}
			if pl.Forecast != nil {
				s.Forecast, s.ForecastUsed = *pl.Forecast, true
			}
			plan.Stops = append(plan.Stops, s)
		}
	}
}
