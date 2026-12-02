package placement

import (
	"cmp"
	"slices"
	"time"
)

// fence keeps a waiting job's room on one machine from lower-ranked starts
// (MY-70). A strict fence admits none of them; otherwise a lower-ranked job
// starts only if it ends before the head's earliest start, or leaves the
// head's need free at that time (memory v2 R3, EASY backfill).
type fence struct {
	job    *Job
	strict bool
	tstar  time.Time
	need   demand
}

type demand struct {
	ram          float64
	cores, slots int
	cards        int
	cardE        float64
	coldCards    bool
	whole        bool
}

func (p *pass) demand(j *Job, rt *route) demand {
	d := demand{cores: rt.cores, slots: 1, whole: j.Needs.Exclusive == "host"}
	d.ram = max(j.Needs.MinRAM, rt.size.prior, rt.r.reach())
	if rt.size.ramKnown {
		d.ram = max(rt.size.ram, j.Needs.MinRAM)
	}
	if !rt.unified && rt.backend != "cpu" {
		d.cards, d.cardE, d.coldCards = rt.cardN, max(rt.size.card, j.Needs.MinCard), !rt.size.cardKnown
	}
	return d
}

// covers reports whether the machine can hold need at time t, once every
// holder expected to end by then has ended, with minus started beside it.
func (p *pass) covers(r *room, t time.Time, minus *route, need demand) bool {
	ram, cores, slots := r.capped(), r.cores, r.slots
	cardSlack := make(map[string]float64)
	cardHolders := make(map[string]int)
	for _, c := range r.cards {
		cardSlack[c.ID], cardHolders[c.ID] = c.slack, c.holders
	}
	busy := false
	for _, h := range r.holders {
		if h.end.IsZero() || h.end.After(t) {
			busy = true
			continue
		}
		ram, cores, slots = ram+h.ram, cores+h.cores, slots+1
		for id, e := range h.cards {
			cardSlack[id] += e
			cardHolders[id]--
		}
	}
	if minus != nil {
		busy = true
		ram, cores, slots = ram-minus.ram, cores-minus.cores, slots-1
		for _, c := range minus.cards {
			cardSlack[c.ID] -= minus.cardE
			cardHolders[c.ID]++
		}
	}
	if need.whole {
		return !busy
	}
	if ram < need.ram || r.m.Cores > 0 && cores < need.cores || r.m.Slots > 0 && slots < need.slots {
		return false
	}
	free := 0
	for _, c := range r.cards {
		if !c.Off && (need.coldCards && cardHolders[c.ID] == 0 || !need.coldCards && cardSlack[c.ID] >= need.cardE) {
			free++
		}
	}
	return free >= need.cards
}

// tstar is the earliest time the head's need fits on the machine.
func (p *pass) tstar(r *room, need demand) time.Time {
	var ends []time.Time
	for _, h := range r.holders {
		if !h.end.IsZero() {
			ends = append(ends, h.end)
		}
	}
	slices.SortFunc(ends, func(a, b time.Time) int { return a.Compare(b) })
	for _, t := range ends {
		if p.covers(r, t, nil, need) {
			return t
		}
	}
	return never
}

func (p *pass) allows(f fence, j *Job, rt *route) bool {
	if f.strict || rt.prepare {
		return false
	}
	if rt.size.durationKnow && !p.now.Add(rt.size.duration).After(f.tstar) {
		return true
	}
	return p.covers(rt.r, f.tstar, rt, f.need)
}

// fence picks the one machine where the waiting job would start soonest and
// keeps it. A whole-host job takes a machine no other whole-host job keeps
// when it can.
func (p *pass) fence(j *Job, routes map[*room]*route, reasons map[*room]Reason) {
	var best *room
	var bestT time.Time
	var bestNeed demand
	whole := j.Needs.Exclusive == "host"
	for _, r := range p.rooms {
		rt, reason := routes[r], reasons[r]
		if rt == nil || !freedByStops(reason) && reason.Code != "ranked_ahead" {
			continue
		}
		need := p.demand(j, rt)
		t := p.tstar(r, need)
		if best == nil || cmp.Or(prefer(!whole || !r.keptWhole(), !whole || !best.keptWhole()), t.Compare(bestT),
			cmp.Compare(len(r.holders), len(best.holders)), cmp.Compare(r.m.ID, best.m.ID)) < 0 {
			best, bestT, bestNeed = r, t, need
		}
	}
	if best != nil {
		best.fences = append(best.fences, fence{job: j, strict: whole, tstar: bestT, need: bestNeed})
	}
}

func (r *room) keptWhole() bool {
	return slices.ContainsFunc(r.fences, func(f fence) bool { return f.need.whole })
}

// release plans production's claim on lower tiers (MY-56, memory v2 R2): on
// the machine needing the fewest stops, stop lower-tier attempts in stop
// order until the job would fit, and keep that machine for it. Attempts
// already stopping count as released; nothing starts until they confirm.
func (p *pass) release(j *Job, routes map[*room]*route, reasons map[*room]Reason, plan *Plan) *room {
	if j.Class != "production" {
		return nil
	}
	tier := p.tiers[j.ID]
	var best *room
	var bestVictims []*holder
	for _, r := range p.rooms {
		rt, reason := routes[r], reasons[r]
		if rt == nil || !freedByStops(reason) {
			continue
		}
		var lower []*holder
		for _, h := range r.holders {
			if !h.pass && h.tier > tier {
				lower = append(lower, h)
			}
		}
		slices.SortFunc(lower, func(a, b *holder) int {
			return cmp.Or(prefer(a.stopping, b.stopping), cmp.Compare(b.tier, a.tier), prefer(a.job.Resumable, b.job.Resumable),
				b.started().Compare(a.started()))
		})
		for k := 1; k <= len(lower); k++ {
			if p.fitsWithout(j, r, lower[:k]) {
				fresh := lower[:k]
				if best == nil || stops(fresh) < stops(bestVictims) {
					best, bestVictims = r, fresh
				}
				break
			}
		}
	}
	if best == nil {
		return nil
	}
	for _, h := range bestVictims {
		if !h.stopping {
			plan.Stops = append(plan.Stops, Stop{Job: h.job.ID, Attempt: h.attempt, Machine: best.m.ID, Cause: "priority",
				For: j.ID, Save: h.job.Resumable, Grace: stopGrace})
		}
	}
	best.fences = append(best.fences, fence{job: j, strict: true, tstar: never})
	return best
}

// yield moves portable work off the only machine a waiting job can use
// (MY-26): resumable attempts there save and continue on a machine where
// they fit now, until the job would fit. Nothing moves unless that frees
// enough room.
func (p *pass) yield(j *Job, routes map[*room]*route, reasons map[*room]Reason, plan *Plan) *room {
	var only *room
	for _, r := range p.rooms {
		if routes[r] == nil || reasons[r].Kind == NeedsOwner {
			continue
		}
		if only != nil {
			return nil
		}
		only = r
	}
	if only == nil || !freedByStops(reasons[only]) {
		return nil
	}
	var movers []*holder
	for _, h := range only.holders {
		if h.pass || h.stopping || !h.job.Resumable || h.whole {
			continue
		}
		for _, r := range p.rooms {
			if r == only {
				continue
			}
			if _, reason := p.fit(h.job, r); reason.Kind == "" {
				movers = append(movers, h)
				break
			}
		}
	}
	for k := 1; k <= len(movers); k++ {
		if p.fitsWithout(j, only, movers[:k]) {
			for _, h := range movers[:k] {
				plan.Stops = append(plan.Stops, Stop{Job: h.job.ID, Attempt: h.attempt, Machine: only.m.ID, Cause: "move", For: j.ID, Save: true, Grace: stopGrace})
			}
			only.fences = append(only.fences, fence{job: j, strict: true, tstar: never})
			return only
		}
	}
	return nil
}

// freedByStops reports whether stopping attempts there could clear the wait.
func freedByStops(r Reason) bool {
	switch r.Code {
	case "memory", "cores", "slots", "card", "whole_host":
		return true
	}
	return false
}

func stops(hs []*holder) int {
	n := 0
	for _, h := range hs {
		if !h.stopping {
			n++
		}
	}
	return n
}

func (h *holder) started() time.Time {
	if a := h.job.live(); a != nil {
		return a.Started
	}
	return time.Time{}
}

// fitsWithout rebuilds the machine's room without the given holders.
func (p *pass) fitsWithout(j *Job, r *room, gone []*holder) bool {
	trial := newRoom(r.m)
	for _, h := range r.holders {
		switch {
		case slices.Contains(gone, h):
		case h.pass:
			trial.ram -= h.ram
			for _, c := range trial.cards {
				if e, ok := h.cards[c.ID]; ok {
					c.slack -= e
					c.holders++
				}
			}
			trial.debit(h)
		default:
			trial.hold(h.job, h.job.live(), h.tier, p.now)
		}
	}
	trial.fences = nil
	_, reason := p.fit(j, trial)
	return reason.Kind == ""
}
