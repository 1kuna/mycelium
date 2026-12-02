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

// pool is one memory pool on a machine and how a holder uses it.
type pool struct {
	name string
	*Pool
	card *cardRoom // nil for RAM
}

func (pl pool) use(h *holder) (footprint, expected float64, sampled, on bool) {
	key := AttemptKey{h.job.ID, h.attempt}
	u, ok := pl.Usage[key]
	footprint, expected = h.footprint, h.expected
	if pl.card != nil {
		if _, held := h.cards[pl.card.ID]; !held {
			return 0, 0, false, false
		}
		footprint, expected = u.Footprint, h.job.live().Card
	}
	if u.Expected > 0 {
		expected = u.Expected
	}
	return footprint, expected, ok && u.Sampled, true
}

// trigger is what makes the pool short, if anything: the OS's pressure
// warning, free memory inside keep, or the forecast crossing it. A card's
// forecast leaves out unattributed growth, which its separate sampling
// cadences can't establish.
func (pl pool) trigger() string {
	switch {
	case pl.Stale || pl.Unknown:
		return ""
	case pl.Pressure && pl.card == nil:
		return "host_pressure"
	case pl.Free < 0:
		return "below_reserve"
	case pl.Forecast != nil && *pl.Forecast+pl.cardGrowth() < 0:
		return "attempt_forecast"
	}
	return ""
}

func (pl pool) cardGrowth() float64 {
	if pl.card == nil {
		return 0
	}
	return pl.OwnersGrowth
}

// memoryStops stops at most one attempt per machine in a pass, and none
// while any attempt there is still stopping, so each stop's release is
// measured before the next (memory v2 R4, and the queue's one stop per host
// sample). RAM is checked before cards.
func (p *pass) memoryStops(plan *Plan) {
	for _, r := range p.rooms {
		if slices.ContainsFunc(r.holders, func(h *holder) bool { return h.stopping }) {
			continue
		}
		pools := []pool{{"ram", &r.m.RAM, nil}}
		for _, c := range r.cards {
			if !c.Unified {
				pools = append(pools, pool{"card/" + c.ID, &c.Pool, c})
			}
		}
		for _, pl := range pools {
			trigger := pl.trigger()
			if trigger == "" {
				continue
			}
			v, ok := p.victim(r, pl, trigger)
			if !ok {
				continue
			}
			u := pl.Usage[AttemptKey{v.h.job.ID, v.h.attempt}]
			s := Stop{Cause: "memory", Pool: pl.name, Trigger: trigger, Free: pl.Free, Keep: pl.Keep, Expected: v.expected,
				Peak: max(u.HighWater, v.footprint), Overshoot: max(0, v.footprint-v.expected)}
			if pl.Forecast != nil {
				s.Forecast, s.ForecastUsed = *pl.Forecast, true
			}
			p.stop(plan, r, v.h, s)
			break
		}
	}
}

// victim picks the attempt a short pool stops.
//
// Production is a victim only beside other production, and never when it
// can't resume: the kernel prefers it otherwise (MY-59).
//
// A forecast alone stops only where it is a reliable signal:
//   - XPU keeps the queue's guards: a forecast stop needs a sampled attempt
//     measurably more than keep over its expected size, and owners' growth
//     alone stops nothing there.
//   - Unified CUDA keeps the queue's existing protection: any forecast
//     crossing stops, until a bounded forecast, the owners' hold and a
//     measured stop-to-free time are proven together (#2468).
//   - A dedicated Mac's only attempt is guarded by the worker's own stop.
//   - Elsewhere work loading inside its expected size, whose remaining
//     growth fits, isn't stopped on its own extrapolation; owners' growth
//     that crosses keep still stops (memory v2 R4, R5).
//
// Order: on unified CUDA RAM the newest attempt first, as the queue does;
// otherwise the lowest tier, then the largest overage (zero within the
// expected size), then resumable, then newest. Job and attempt break ties.
func (p *pass) victim(r *room, pl pool, trigger string) (victim, bool) {
	m := r.m
	xpu := slices.ContainsFunc(r.cards, func(c *cardRoom) bool { return c.Backend == "xpu" }) && (pl.card == nil || pl.card.Backend == "xpu")
	unifiedCUDA := pl.card == nil && slices.ContainsFunc(r.cards, func(c *cardRoom) bool { return c.Unified && c.Backend == "cuda" })
	forecast := trigger == "attempt_forecast"
	production, attempts, remaining := 0, 0, 0.0
	for _, h := range r.holders {
		if fp, e, _, on := pl.use(h); on && !h.pass {
			attempts++
			if h.job.Class == "production" {
				production++
			}
			remaining += max(0, e-fp)
		}
	}
	growth := 0.0
	if pl.card == nil {
		growth = pl.OwnersGrowth
	}
	narrow := forecast && !xpu && !unifiedCUDA && pl.Free-growth >= 0 && remaining <= pl.Free-growth
	var candidates []victim
	for _, h := range r.holders {
		fp, e, sampled, on := pl.use(h)
		// Only a sampled footprint can show which attempt to stop.
		if !on || !sampled || h.pass || h.stopping || h.job.Class == "production" && (!h.job.Resumable || production < 2) {
			continue
		}
		if forecast {
			switch {
			case xpu:
				ownerOnly := pl.card == nil && *pl.Forecast+pl.OwnersGrowth >= 0
				if ownerOnly || e <= minimumRAM || fp-e <= pl.Keep {
					continue
				}
			case unifiedCUDA:
			case pl.card == nil && m.OS == "darwin" && m.Dedicated && attempts == 1:
				continue
			case narrow && fp <= e:
				continue
			}
		}
		candidates = append(candidates, victim{h, fp, e})
	}
	if len(candidates) == 0 {
		return victim{}, false
	}
	slices.SortFunc(candidates, func(a, b victim) int {
		newest := 0
		if unifiedCUDA {
			newest = b.h.start.Compare(a.h.start)
		}
		return cmp.Or(newest, cmp.Compare(b.h.tier, a.h.tier),
			cmp.Compare(max(0, b.footprint-b.expected), max(0, a.footprint-a.expected)),
			prefer(a.h.job.Resumable, b.h.job.Resumable), b.h.start.Compare(a.h.start),
			cmp.Compare(a.h.job.ID, b.h.job.ID), cmp.Compare(a.h.attempt, b.h.attempt))
	})
	return candidates[0], true
}
