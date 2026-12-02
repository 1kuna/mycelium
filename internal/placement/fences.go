package placement

import (
	"cmp"
	"slices"
	"strings"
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
	cardIDs      []string // The cards it may use; a pinned waiter's card isn't helped by another.
	whole        bool     // It needs the machine to itself.
}

func (p *pass) demand(j *Job, rt *route) demand {
	if rt.prepare {
		d := demand{cores: 1}
		if rt.setup != nil {
			d.cards, d.coldCards, d.cardIDs = 1, true, []string{rt.setup.ID}
		}
		return d
	}
	d := demand{cores: rt.cores, slots: 1, whole: rt.alone}
	switch {
	case rt.size.ramKnown:
		d.ram = max(rt.size.ram, j.Needs.MinRAM)
	case rt.r.m.RAM.Declared:
		d.ram = declared(j, rt)
	default:
		d.ram = max(j.Needs.MinRAM, rt.size.prior, rt.r.reach())
	}
	if !rt.unified && rt.backend != "cpu" {
		d.cards, d.cardE, d.coldCards = rt.cardN, max(rt.size.card, j.Needs.MinCard), !rt.size.cardKnown
		for _, c := range rt.usable {
			d.cardIDs = append(d.cardIDs, c.ID)
		}
	}
	return d
}

// covers reports whether the machine can hold need at time t, with minus
// started beside it. By then every holder expected to end has ended and
// every stopping holder has released. A holder offered after late is left
// out too: the head's original window doesn't move for work admitted
// after it started waiting.
func (p *pass) covers(r *room, t time.Time, minus *route, need demand, late time.Time) bool {
	ram, cores, slots := r.capped(), r.cores, r.slots
	cardSlack := make(map[string]float64)
	cardHolders := make(map[string]int)
	for _, c := range r.cards {
		cardSlack[c.ID], cardHolders[c.ID] = c.slack, c.holders
	}
	busy := false
	for _, h := range r.holders {
		gone := h.stopping || !late.IsZero() && h.start.After(late) || !h.end.IsZero() && !h.end.After(t)
		if !gone {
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
		ram, cores = ram-minus.ram, cores-minus.cores
		if !minus.prepare {
			slots--
		}
		for _, c := range minus.cards {
			if !c.Unified {
				cardSlack[c.ID] -= minus.cardE
				cardHolders[c.ID]++
			}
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
		if !c.Off && slices.Contains(need.cardIDs, c.ID) &&
			(need.coldCards && cardHolders[c.ID] == 0 || !need.coldCards && cardSlack[c.ID] >= need.cardE) {
			free++
		}
	}
	return free >= need.cards
}

// tstar is the earliest time the head's need fits on the machine, measured
// in its original window: without work admitted after it started waiting.
func (p *pass) tstar(r *room, need demand, late time.Time) time.Time {
	ends := []time.Time{p.now}
	for _, h := range r.holders {
		if !h.end.IsZero() && !h.start.After(late) {
			ends = append(ends, h.end)
		}
	}
	slices.SortFunc(ends, func(a, b time.Time) int { return a.Compare(b) })
	for _, t := range ends {
		if p.covers(r, t, nil, need, late) {
			return t
		}
	}
	return never
}

// allows reports whether a lower-ranked route may start past a fence: it
// ends before the head's earliest start, or it leaves the head's need free
// then. Work admitted after the head started waiting still counts as
// present at that time, at no less than the charge it started with, so an
// overrun never earns another backfill a fresh budget.
func (p *pass) allows(f fence, j *Job, rt *route) bool {
	if f.strict {
		return false
	}
	if !rt.prepare && f.tstar.Before(never) && rt.size.durationKnow && !p.now.Add(rt.size.duration).After(f.tstar) {
		return true
	}
	return p.covers(rt.r, f.tstar, rt, f.need, time.Time{})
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
		t := p.tstar(r, need, j.waitingSince())
		if best == nil || cmp.Or(prefer(!whole || !r.keptWhole(), !whole || !best.keptWhole()), t.Compare(bestT),
			cmp.Compare(len(r.holders), len(best.holders)), cmp.Compare(r.m.ID, best.m.ID)) < 0 {
			best, bestT, bestNeed = r, t, need
		}
	}
	if best != nil {
		best.fences = append(best.fences, fence{job: j, strict: whole, tstar: bestT, need: bestNeed})
	}
}

// claim keeps a machine for a job that released, moved or reclaimed room
// there: lower-ranked work may start beside it only if it leaves the job's
// own need free once the stopping work has released (MY-30, MY-50).
func (p *pass) claim(j *Job, r *room, rt *route) {
	r.fences = append(r.fences, fence{job: j, strict: j.Needs.Exclusive == "host", tstar: p.now, need: p.demand(j, rt)})
}

func setupID(rt *route) string {
	if rt.setup == nil {
		return ""
	}
	return rt.setup.ID
}

func (r *room) keptWhole() bool {
	return slices.ContainsFunc(r.fences, func(f fence) bool { return f.need.whole })
}

// release plans production's claim on lower tiers (MY-56, memory v2 R2): on
// the machine needing the fewest stops, stop the fewest lower-tier attempts,
// in stop order, that free what the job itself needs. A preparation needs
// one core, or for a device setup its card; unrelated CPU and sibling-card
// work keeps running (MY-30, MY-50). Attempts already stopping count as
// released; nothing starts until they confirm.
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
		sibling := false
		for _, h := range r.holders {
			_, onSetup := h.cards[setupID(rt)]
			if rt.setup != nil && len(h.cards) > 0 && !onSetup {
				sibling = true // The worker runs a device setup alone.
			}
			if !h.pass && h.tier > tier && (rt.setup == nil || onSetup || len(h.cards) == 0) {
				lower = append(lower, h)
			}
		}
		if sibling {
			continue
		}
		slices.SortFunc(lower, func(a, b *holder) int {
			return cmp.Or(prefer(a.stopping, b.stopping), cmp.Compare(b.tier, a.tier), prefer(a.job.Resumable, b.job.Resumable),
				b.start.Compare(a.start), cmp.Compare(a.job.ID, b.job.ID))
		})
		if victims := p.fewest(j, r, lower); victims != nil && (best == nil || stops(victims) < stops(bestVictims)) {
			best, bestVictims = r, victims
		}
	}
	if best == nil {
		return nil
	}
	for _, h := range bestVictims {
		p.stop(plan, best, h, Stop{Cause: "priority", For: j.ID})
	}
	p.claim(j, best, routes[best])
	return best
}

// yield moves portable work off the only machine a waiting job can ever use
// (MY-26). Scarcity is hard: the job has a reasoned requirement and only one
// machine can run it at permanent capacity, counting busy, off and
// disabled ones. A mover is same-tier work (never production for a batch
// job) with a verified portable checkpoint proven to resume on its
// destination, and every mover gets a destination that needs no
// preparation and admits it now, chosen jointly so two movers never count
// the same room. Nothing moves unless that frees what the job needs.
func (p *pass) yield(j *Job, routes map[*room]*route, reasons map[*room]Reason, plan *Plan) *room {
	n := j.Needs
	if n.Pin == (Pin{}) && len(n.Targets) == 0 && (len(n.Backends) == 0 || slices.Contains(n.Backends, "any")) {
		return nil
	}
	var only *room
	for _, r := range p.rooms {
		if routes[r] == nil && reasons[r].Code != "card_off" {
			continue
		}
		if only != nil {
			return nil
		}
		only = r
	}
	if only == nil || routes[only] == nil || !freedByStops(reasons[only]) {
		return nil
	}
	tier := p.tiers[j.ID]
	var movers []*holder
	for _, h := range only.holders {
		if h.pass || h.stopping || h.whole || !h.job.Resumable || !h.job.Saved || h.tier < tier ||
			h.job.Class == "production" && j.Class != "production" || p.destination(h, only) == nil {
			continue
		}
		movers = append(movers, h)
	}
	slices.SortFunc(movers, func(a, b *holder) int { return cmp.Or(b.start.Compare(a.start), cmp.Compare(a.job.ID, b.job.ID)) })
	set := p.fewest(j, only, movers)
	if set == nil {
		return nil
	}
	var undo []func()
	dest := make(map[*holder]string)
	for _, h := range set {
		rt := p.destination(h, only)
		if rt == nil {
			for i := len(undo) - 1; i >= 0; i-- {
				undo[i]()
			}
			return nil
		}
		undo = append(undo, rt.r.save())
		c := *h.job
		p.take(&c, rt)
		dest[h] = rt.r.m.ID
	}
	for _, h := range set {
		p.stop(plan, only, h, Stop{Cause: "move", For: j.ID, Save: true, Destination: dest[h]})
	}
	p.claim(j, only, routes[only])
	return only
}

// destination is where a mover would resume now, off the machine it leaves.
func (p *pass) destination(h *holder, from *room) *route {
	c := *h.job
	c.Attempts = slices.DeleteFunc(slices.Clone(c.Attempts), func(a Attempt) bool { return a.Live })
	var best *route
	for _, r := range p.rooms {
		if r == from {
			continue
		}
		if rt, reason := p.fit(&c, r); reason.Kind == "" && !rt.prepare && resumes(c.Resume, rt.platform) && (best == nil || p.better(&c, rt, best)) {
			best = rt
		}
	}
	return best
}

// Rank reclaim (#2660, MY-68). A higher-weight job that has waited at least
// one production start window, and at least what the move costs its
// victims, takes room from same-tier, lower-weight resumable work, which
// saves and moves. Production and XPU work are never victims (an XPU stop
// has no safe kill deadline), nor is work inside its starvation guard. Only
// as many move as the room needs, and one reclaim per machine is in flight
// at a time.
const (
	reclaimWait     = 150 * time.Second // The queue's ProductionStartTimeout.
	reclaimMinGuard = 30 * time.Minute  // At most two rank interruptions an hour.
	reclaimMaxGuard = 2 * time.Hour     // Bounds a higher-ranked wait (MY-70).
)

func (p *pass) reclaim(j *Job, routes map[*room]*route, reasons map[*room]Reason, plan *Plan) *room {
	since := j.waitingSince()
	if p.now.Before(since.Add(reclaimWait)) {
		return nil
	}
	tier, w := p.tiers[j.ID], p.weight(j.Project)
	var best *room
	var bestVictims []*holder
	for _, r := range p.rooms {
		rt, reason := routes[r], reasons[r]
		if rt == nil || !freedByStops(reason) {
			continue
		}
		var credit, victims []*holder
		promised := false
		for _, h := range r.holders {
			switch {
			case h.stopping && h.stopCause == "rank" && h.stopFor == j.ID:
				credit = append(credit, h)
			case h.stopping && h.stopCause == "rank" && p.waiting[h.stopFor]:
				promised = true // That room is already promised.
			case !h.pass && !h.stopping && h.job.Resumable && h.job.Class != "production" && h.tier == tier &&
				p.weight(h.job.Project) < w && !h.xpu() && !h.guarded(p.now) && !p.now.Before(since.Add(max(reclaimWait, h.job.MoveCost))):
				victims = append(victims, h)
			}
		}
		if promised || len(victims) == 0 {
			continue
		}
		slices.SortFunc(victims, func(a, b *holder) int { return cmp.Or(b.start.Compare(a.start), cmp.Compare(a.job.ID, b.job.ID)) })
		if set := p.fewest(j, r, append(credit, victims...)); set != nil && (best == nil || stops(set) < stops(bestVictims)) {
			best, bestVictims = r, set
		}
	}
	if best == nil {
		return nil
	}
	for _, h := range bestVictims {
		ran := time.Duration(0)
		if a := h.job.live(); a != nil {
			ran = max(0, p.now.Sub(a.Started))
		}
		p.stop(plan, best, h, Stop{Cause: "rank", For: j.ID, Save: true, Guard: min(reclaimMaxGuard, max(reclaimMinGuard, ran))})
	}
	p.claim(j, best, routes[best])
	return best
}

func (h *holder) xpu() bool {
	a := h.job.live()
	return a != nil && slices.Contains(strings.Split(a.Platform, "/"), "xpu")
}

// guarded applies the starvation guard, counted from the current offer.
func (h *holder) guarded(now time.Time) bool {
	return h.job.Guard > 0 && now.Before(h.start.Add(min(h.job.Guard, reclaimMaxGuard)))
}

// fewest is the smallest set of candidates, taken in order, whose release
// lets the job fit; candidates that turn out not to be needed stay. It
// returns nil when even all of them aren't enough.
func (p *pass) fewest(j *Job, r *room, candidates []*holder) []*holder {
	for k := 1; k <= len(candidates); k++ {
		if !p.fitsWithout(j, r, candidates[:k]) {
			continue
		}
		set := slices.Clone(candidates[:k])
		for i := len(set) - 1; i >= 0; i-- {
			if set[i].stopping {
				continue
			}
			if trial := slices.Delete(slices.Clone(set), i, i+1); p.fitsWithout(j, r, trial) {
				set = trial
			}
		}
		return set
	}
	return nil
}

// stop emits one stop for a holder. A holder gets at most one stop: one
// already stopping, by this pass or earlier, is left alone.
func (p *pass) stop(plan *Plan, r *room, h *holder, s Stop) {
	if h.stopping {
		return
	}
	h.stopping, h.stopCause, h.stopFor = true, s.Cause, s.For
	s.Job, s.Attempt, s.Machine, s.Save, s.Grace = h.job.ID, h.attempt, r.m.ID, s.Save || h.job.Resumable, stopGrace
	s.Fence = Fence{Revision: p.rev, Machine: r.m.ID, Session: h.session, Job: h.job.ID, Attempt: h.attempt}
	plan.Stops = append(plan.Stops, s)
}

// freedByStops reports whether stopping attempts there could clear the wait.
func freedByStops(r Reason) bool {
	switch r.Code {
	case "memory", "cores", "slots", "card", "whole_host", "solitary":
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

// fitsWithout rebuilds the machine's room without the given holders. A gone
// holder returns both its hold and what it has resident now.
func (p *pass) fitsWithout(j *Job, r *room, gone []*holder) bool {
	trial := newRoom(r.m)
	for _, h := range r.holders {
		switch {
		case slices.Contains(gone, h):
			trial.ram += h.footprint
			for _, c := range trial.cards {
				c.slack += h.cardUse[c.ID]
			}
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
