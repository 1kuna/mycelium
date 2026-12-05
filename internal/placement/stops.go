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

// use is the holder's sample in the pool: on is whether it holds the pool,
// listed whether the sample names it, sampled whether it has a footprint.
// Only the current worker session's sample describes an attempt.
func (pl pool) use(r *room, h *holder) (footprint, expected float64, listed, sampled, on bool) {
	if h.prep != nil {
		return 0, 0, false, false, false
	}
	u, ok := pl.Usage[AttemptKey{h.job.ID, h.attempt}]
	ok = ok && h.session == r.m.Session
	footprint, expected = h.footprint, h.expected
	if pl.card != nil {
		if _, held := h.cards[pl.card.ID]; !held {
			return 0, 0, false, false, false
		}
		footprint = u.Footprint
		if h.execution != nil {
			expected = h.execution.Card
		}
	}
	// A worker may report zero for an unsized card. Its admission charge
	// reserves room but provides no evidence for a forecast stop.
	if ok && (u.Expected > 0 || pl.card != nil && u.ExpectedKnown) {
		expected = u.Expected
	}
	return footprint, expected, ok, ok && u.Sampled, true
}

// trigger is what makes the pool short, if anything: the OS's pressure
// warning, free memory inside keep, or the forecast crossing it. A card's
// forecast leaves out unattributed growth, which its separate sampling
// cadences can't establish. A stale sample, or one no newer than the
// machine's last memory stop, stops nothing: one stop per sample.
func (pl pool) trigger(m *Machine) string {
	switch {
	case pl.Stale || pl.Unknown || !m.LastMemoryStop.IsZero() && !pl.SampledAt.After(m.LastMemoryStop):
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

// memoryStops is the queue's stopShortMemoryPool: at most one attempt per
// machine in a pass, none while any attempt there is still stopping, RAM
// before cards and cards in ID order, so each stop's release is measured
// before the next (memory v2 R4).
func (p *pass) memoryStops(plan *Plan) {
	for _, r := range p.rooms {
		// A departed or silent worker's sample stops nothing
		// (stopShortMemoryPool requires a fresh, current worker).
		if r.m.Gone || r.m.Silent || slices.ContainsFunc(r.holders, func(h *holder) bool { return h.prep == nil && h.stopping }) {
			continue
		}
		pools := []pool{{"ram", &r.m.RAM, nil}}
		for _, c := range r.cards {
			if !c.Unified {
				pools = append(pools, pool{"card/" + c.ID, &c.Pool, c})
			}
		}
		slices.SortStableFunc(pools[1:], func(a, b pool) int { return cmp.Compare(a.card.ID, b.card.ID) })
		for _, pl := range pools {
			trigger := pl.trigger(r.m)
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

// victim picks the attempt a short pool stops, as the queue does.
//
// Candidates are started attempts the sample names with a footprint.
// Production is a victim only beside another started production attempt in
// the sample, and never when it can't resume: the kernel prefers it
// otherwise (MY-59).
//
// A forecast alone keeps two guards: on XPU it needs a sampled attempt
// measurably more than keep over its expected size, and owners' growth
// alone stops nothing there; a dedicated Mac's only attempt is guarded by
// the worker's own stop.
//
// Order: on unified CUDA RAM the newest attempt first; otherwise the lowest
// tier, then the largest overage (zero within the expected size), then
// resumable, then newest. Job and attempt break ties.
func (p *pass) victim(r *room, pl pool, trigger string) (victim, bool) {
	m := r.m
	xpu := slices.ContainsFunc(r.cards, func(c *cardRoom) bool { return c.Backend == "xpu" }) && (pl.card == nil || pl.card.Backend == "xpu")
	unifiedCUDA := pl.card == nil && slices.ContainsFunc(r.cards, func(c *cardRoom) bool { return c.Unified && c.Backend == "cuda" })
	forecast := trigger == "attempt_forecast"
	production, attempts := 0, 0
	for _, h := range r.holders {
		if _, _, listed, _, on := pl.use(r, h); on && listed && !h.pass {
			attempts++
			if h.job.Class == "production" && !h.started.IsZero() {
				production++
			}
		}
	}
	var candidates []victim
	for _, h := range r.holders {
		fp, e, _, sampled, on := pl.use(r, h)
		if !on || !sampled || h.pass || h.stopping || h.started.IsZero() || h.job.Class == "production" && (!h.job.Resumable || production < 2) {
			continue
		}
		if forecast {
			switch {
			case xpu:
				ownerOnly := pl.card == nil && *pl.Forecast+pl.OwnersGrowth >= 0
				if ownerOnly || e <= minimumRAM || fp-e <= pl.Keep {
					continue
				}
			case pl.card == nil && m.OS == "darwin" && m.Dedicated && attempts == 1:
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
			newest = b.h.started.Compare(a.h.started)
		}
		return cmp.Or(newest, cmp.Compare(b.h.tier, a.h.tier),
			cmp.Compare(max(0, b.footprint-b.expected), max(0, a.footprint-a.expected)),
			prefer(a.h.job.Resumable, b.h.job.Resumable), b.h.started.Compare(a.h.started),
			cmp.Compare(a.h.job.ID, b.h.job.ID), cmp.Compare(a.h.attempt, b.h.attempt))
	})
	return candidates[0], true
}
