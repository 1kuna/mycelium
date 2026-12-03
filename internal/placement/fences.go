package placement

import (
	"cmp"
	"slices"
	"strings"
	"time"
)

// fence keeps a waiting job's room on one machine from lower-ranked starts
// (MY-70). One waiting head holds a machine, as in the queue
// (addPoolBackfillHeads). A claim keeps room a release, move or reclaim is
// freeing for its job.
type fence struct {
	job    *Job
	strict bool      // Nothing lower-ranked starts beside it.
	claim  bool      // Room being freed for it now.
	since  time.Time // When it started waiting: work admitted from then on is outside its window.
	tstar  time.Time // Its earliest start, in that window.
	need   demand
}

type demand struct {
	ram          float64 // What it needs free.
	charge       float64 // What it will be charged: the backfill budget's head.
	cores, slots int
	cards        int
	cardE        float64
	wholeCards   bool     // Each card free of holders: a first card run or a device-exclusive job.
	cardIDs      []string // The cards it may use; a pinned waiter's card isn't helped by another.
	whole        bool     // It needs the machine to itself.
}

func (p *pass) demand(j *Job, rt *route) demand {
	if rt.prepare {
		d := demand{cores: 1}
		if rt.setup != nil {
			d.cards, d.wholeCards, d.cardIDs = 1, true, []string{rt.setup.ID}
		}
		return d
	}
	d := demand{cores: rt.cores, slots: 1, whole: rt.alone}
	switch {
	case rt.size.ramKnown:
		d.ram = max(rt.size.ram, j.Needs.MinRAM)
	case rt.measured:
		d.ram = max(j.Needs.MinRAM, rt.size.prior, minimumRAM)
	case rt.r.m.RAM.Declared:
		d.ram = declared(j, rt)
	default:
		// A first run needs its floor free and is charged all the room it
		// finds (the queue's cold charge).
		d.ram = max(j.Needs.MinRAM, rt.size.prior, minimumRAM)
		d.charge = max(d.ram, rt.r.capped())
	}
	d.charge = max(d.charge, d.ram)
	if !rt.unified && rt.backend != "cpu" {
		d.cards, d.cardE, d.wholeCards = rt.cardN, max(rt.size.card, rt.cardMin), !rt.size.cardKnown || j.Needs.Exclusive == "device"
		for _, c := range rt.usable {
			d.cardIDs = append(d.cardIDs, c.ID)
		}
	}
	return d
}

// view is a machine projected to a time: what is free once work has
// released.
type view struct {
	ram          float64
	cores, slots int
	cardSlack    map[string]float64
	cardHolders  map[string]int
	busy         bool // Some holder still runs.
}

// project is the machine at time t. For RAM it is the queue's release
// forecast (poolRAMStart): a holder admitted at or after since is left out
// of the window, others release at their known ends, and stopping work is
// credited only when releasing (a claim's own stops). For cores, slots and
// cards stopping work has released. A zero since leaves every holder in the
// window.
func (p *pass) project(r *room, t, since time.Time, releasing bool) view {
	v := view{ram: r.capped(), cores: r.cores, slots: r.slots, cardSlack: make(map[string]float64), cardHolders: make(map[string]int)}
	for _, c := range r.cards {
		v.cardSlack[c.ID], v.cardHolders[c.ID] = c.slack, c.holders
	}
	for _, h := range r.holders {
		late := !since.IsZero() && !h.start.Before(since)
		ended := !h.end.IsZero() && !h.end.After(t)
		if late || ended && !h.stopping || releasing && h.stopping {
			v.ram += h.ram
		}
		if !late && !ended && !h.stopping {
			v.busy = true
			continue
		}
		v.cores, v.slots = v.cores+h.cores, v.slots+1
		for id, e := range h.cards {
			v.cardSlack[id] += e
			v.cardHolders[id]--
		}
	}
	return v
}

// take subtracts a route from a projection.
func (v *view) take(rt *route) {
	v.busy = true
	v.ram, v.cores = v.ram-rt.ram, v.cores-rt.cores
	if !rt.prepare {
		v.slots--
	}
	for _, c := range rt.cards {
		if !c.Unified {
			v.cardSlack[c.ID] -= rt.cardE
			v.cardHolders[c.ID]++
		}
	}
}

// freeCards counts the cards the demand may use that are free for it.
func (v view) freeCards(r *room, need demand) int {
	n := 0
	for _, c := range r.cards {
		if !c.Off && !c.exclusive && slices.Contains(need.cardIDs, c.ID) &&
			(need.wholeCards && v.cardHolders[c.ID] == 0 || !need.wholeCards && v.cardSlack[c.ID] >= need.cardE) {
			n++
		}
	}
	return n
}

// fits reports whether the demand fits the projection.
func (v view) fits(r *room, need demand) bool {
	if need.whole {
		return !v.busy
	}
	return v.ram >= need.ram && (r.m.Cores == 0 || v.cores >= need.cores) && (r.m.Slots == 0 || v.slots >= need.slots) &&
		v.freeCards(r, need) >= need.cards
}

// tstar is the earliest time the head's need fits on the machine, in its
// original window.
func (p *pass) tstar(r *room, need demand, since time.Time) time.Time {
	ends := []time.Time{p.now}
	for _, h := range r.holders {
		if !h.end.IsZero() && (since.IsZero() || h.start.Before(since)) {
			ends = append(ends, h.end)
		}
	}
	slices.SortFunc(ends, func(a, b time.Time) int { return a.Compare(b) })
	for _, t := range ends {
		if p.project(r, t, since, false).fits(r, need) {
			return t
		}
	}
	return never
}

// leaves reports whether a route, started now, leaves the need free in each
// dimension the route uses that is checked, in the projection v. Dimensions
// the route doesn't touch can't delay the head.
func (p *pass) leaves(r *room, v view, rt *route, need demand, ram, cards bool) bool {
	cards = cards && slices.ContainsFunc(rt.cards, func(c *cardRoom) bool { return slices.Contains(need.cardIDs, c.ID) })
	before := v.freeCards(r, need)
	v.take(rt)
	return (!ram || rt.prepare || v.ram >= need.ram) && (r.m.Cores == 0 || rt.cores == 0 || v.cores >= need.cores) &&
		(r.m.Slots == 0 || rt.prepare || v.slots >= need.slots) && (!cards || v.freeCards(r, need) >= min(before, need.cards))
}

// allows reports whether a lower-ranked route may start past a fence. A
// claim is kept whole once its stopping work releases. A head's room is
// kept the queue's way (poolBackfillFits): work that ends before the head's
// earliest start may start; otherwise RAM must fit the backfill budget, and
// cores and slots must leave the head's need free when it starts.
//
// Its cards are kept once its start is known. With no known end, a held
// card a higher-ranked head needs is still not spare room (MY-70; Sol,
// round 3): joining it would keep the head waiting the moment its holder
// releases, so that is checked with the holders projected released. Equal
// ranks share it as the queue does. An idle card is concurrent room, so
// group work waits while disjoint work runs, and a flexible job takes an
// idle sibling first (see view).
func (p *pass) allows(f fence, j *Job, rt *route) bool {
	switch {
	case f.strict:
		return false
	case f.claim:
		return p.leaves(rt.r, p.project(rt.r, p.now, time.Time{}, true), rt, f.need, true, true)
	case p.endsBefore(j, rt, f.tstar):
		return true
	}
	v := p.project(rt.r, f.tstar, time.Time{}, false)
	cards := f.tstar.Before(never)
	if !cards && p.outranks(f.job, j) && slices.ContainsFunc(rt.cards, func(c *cardRoom) bool { return c.holders > 0 && slices.Contains(f.need.cardIDs, c.ID) }) {
		// It joins a held card the head needs: project those holders
		// released, as they must be before the head starts.
		cards = true
		for _, h := range rt.r.holders {
			if h.end.IsZero() && !h.stopping && !h.pass {
				for id, e := range h.cards {
					v.cardSlack[id] += e
					v.cardHolders[id]--
				}
			}
		}
	}
	return p.budget(f, rt) && p.leaves(rt.r, v, rt, f.need, false, cards)
}

// outranks is MY-70's rank: a higher tier, or the same tier and a higher
// project weight.
func (p *pass) outranks(a, b *Job) bool {
	ta, tb := p.tiers[a.ID], p.tiers[b.ID]
	return ta < tb || ta == tb && p.weight(a.Project) > p.weight(b.Project)
}

// endsBefore is timed backfill (finishesBeforePoolStart): finite work with a
// measured duration that ends by the head's start. A resumed job's remaining
// time isn't known.
func (p *pass) endsBefore(j *Job, rt *route, t time.Time) bool {
	return !rt.prepare && !j.Unbounded && !(j.Resumable && len(j.Attempts) > 0) && rt.size.durationKnow &&
		t.After(p.now) && t.Before(never) && !p.now.Add(rt.size.duration).After(t)
}

// budget is the queue's RAM backfill budget beside a waiting head: the
// allowance less the head's charge and every holder admitted after the head
// started waiting, at its commitment so growth earns no budget. A late
// holder whose own charge exceeded the head's surplus must release before the
// head anyway; then the budget is also bounded by the surplus and by the
// room projected once it and the earlier holders release. A measured route
// has no such ledger: there only timed backfill passes.
func (p *pass) budget(f fence, rt *route) bool {
	r := rt.r
	if rt.prepare {
		return true
	}
	if r.m.RAM.Measured || !r.known {
		return false
	}
	allowance := r.m.RAM.Capacity
	surplus := allowance - f.need.charge
	budget, projected := surplus, r.capped()-f.need.charge
	oversized := false
	for _, h := range r.holders {
		before := h.start.Before(f.since)
		over := !before && allowance > 0 && h.charge > surplus
		if before || over {
			oversized = oversized || over
			projected += h.ram
			continue
		}
		budget -= h.ram
	}
	if oversized {
		budget = min(budget, surplus, projected)
	}
	return rt.ram <= budget
}

// fence makes the waiting job the head on the machine where it would start
// soonest, among machines no higher-ranked head holds.
func (p *pass) fence(j *Job, routes map[*room]*route, reasons map[*room]Reason) {
	var best *room
	var bestT time.Time
	var bestNeed demand
	for _, r := range p.rooms {
		rt, reason := routes[r], reasons[r]
		if rt == nil || len(r.fences) > 0 || !freedByStops(reason) && reason.Code != "ranked_ahead" {
			continue
		}
		need := p.demand(j, rt)
		t := p.tstar(r, need, j.waitingSince())
		if best == nil || cmp.Or(t.Compare(bestT), cmp.Compare(len(r.holders), len(best.holders)), cmp.Compare(r.m.ID, best.m.ID)) < 0 {
			best, bestT, bestNeed = r, t, need
		}
	}
	if best != nil {
		best.fences = append(best.fences, fence{job: j, strict: bestNeed.whole, since: j.waitingSince(), tstar: bestT, need: bestNeed})
	}
}

// claim keeps a machine for a job that released, moved or reclaimed room
// there: lower-ranked work may start beside it only if it leaves the job's
// own need free once the stopping work has released (MY-30, MY-50).
func (p *pass) claim(j *Job, r *room, rt *route) {
	r.fences = append(r.fences, fence{job: j, strict: j.Needs.Exclusive == "host", claim: true, tstar: p.now, need: p.demand(j, rt)})
}

func setupID(rt *route) string {
	if rt.setup == nil {
		return ""
	}
	return rt.setup.ID
}

// release plans production's claim on lower tiers (MY-56, memory v2 R2) on
// the machine needing the fewest new stops. A preparation needs one core, or
// for a device setup its card; unrelated CPU and sibling-card work keeps
// running (MY-30, MY-50). Attempts already stopping count as released, and a
// higher-ranked job's claim on that room still holds, so its release is
// never spent twice. Nothing starts until the stops confirm.
func (p *pass) release(j *Job, routes map[*room]*route, reasons map[*room]Reason, plan *Plan) *room {
	if j.Class != "production" {
		return nil
	}
	tier := p.tiers[j.ID]
	var best *room
	var bestSet []*holder
	for _, r := range p.rooms {
		rt, reason := routes[r], reasons[r]
		if rt == nil || !freedByStops(reason) {
			continue
		}
		var credit, lower []*holder
		for _, h := range r.holders {
			// A device setup runs alone on the worker: it may stop work on its
			// own card, never on a sibling card.
			_, onSetup := h.cards[setupID(rt)]
			switch {
			case h.pass || h.tier <= tier && h.stopFor != j.ID || rt.setup != nil && !onSetup && len(h.cards) > 0:
			case !h.stopping && p.protected(h):
				// Repeat-stop grace (batchPreemptible): work production has
				// stopped twice gets one stop grace from its new start.
			case h.stopping:
				credit = append(credit, h)
			case !h.stopping:
				lower = append(lower, h)
			}
		}
		if set := p.choose(j, r, credit, lower); set != nil && (best == nil || stops(set) < stops(bestSet)) {
			best, bestSet = r, set
		}
	}
	if best == nil {
		return nil
	}
	for _, h := range bestSet {
		p.stop(plan, best, h, Stop{Cause: "priority", For: j.ID})
	}
	p.claim(j, best, routes[best])
	return best
}

// choose is the queue's release selection (hostReleases) over the credited
// releases: one victim when one is enough, the lowest tier with the least
// excess; otherwise the lowest tiers first in job order, each taken only
// while it frees what is still short, then any a later pick made redundant
// is dropped. Nil when even all of them aren't enough.
func (p *pass) choose(j *Job, r *room, credit, candidates []*holder) []*holder {
	if p.without(j, r, credit).Kind == "" {
		return credit
	}
	var single *holder
	var excess float64
	for _, h := range candidates {
		if p.without(j, r, append(slices.Clone(credit), h)).Kind != "" {
			continue
		}
		over := p.excess(j, r, h)
		if single == nil || cmp.Or(cmp.Compare(single.tier, h.tier), cmp.Compare(over, excess), cmp.Compare(h.job.ID, single.job.ID)) < 0 {
			single, excess = h, over
		}
	}
	if single != nil {
		return append(credit, single)
	}
	order := slices.Clone(candidates)
	slices.SortFunc(order, func(a, b *holder) int { return cmp.Or(cmp.Compare(b.tier, a.tier), cmp.Compare(a.job.ID, b.job.ID)) })
	chosen := slices.Clone(credit)
	for _, h := range order {
		short := p.without(j, r, chosen).Code
		if short == "" {
			break
		}
		if frees(h, short) {
			chosen = append(chosen, h)
		}
	}
	if p.without(j, r, chosen).Kind != "" {
		return nil
	}
	for i := len(chosen) - 1; i >= len(credit); i-- {
		if trial := slices.Delete(slices.Clone(chosen), i, i+1); p.without(j, r, trial).Kind == "" {
			chosen = trial
		}
	}
	return chosen
}

// excess is how much more than needed one release frees, as shares of the
// machine's RAM and cores.
func (p *pass) excess(j *Job, r *room, h *holder) float64 {
	rt, _ := p.fit(j, newRoom(r.m))
	need := demand{}
	if rt != nil {
		need = p.demand(j, rt)
	}
	free := r.capped()
	capacity := max(1, r.m.RAM.Allowance, r.m.RAM.Capacity)
	deficit := max(0, need.cores-r.cores)
	return max(0, free+h.ram-max(free, need.ram))/capacity + float64(max(0, h.cores-deficit))/float64(max(1, r.m.Cores))
}

// frees reports whether releasing h can help the dimension that is short.
func frees(h *holder, short string) bool {
	switch short {
	case "memory":
		return h.ram > 0
	case "cores":
		return h.cores > 0
	case "card":
		return len(h.cards) > 0
	}
	return true
}

// yield moves portable work off the only machine a waiting job can ever use
// (MY-26). Scarcity is hard: the submitter recorded a hard reason for the
// requirement, and only one machine can run it at permanent capacity,
// counting busy, off and disabled ones; a target label without an OS or
// architecture reason excludes no machine (the queue's scarceDemandHost). A
// mover is same-tier work (never production for a batch job) with a
// verified portable checkpoint proven to resume on its destination, and
// every mover gets a destination that needs no preparation and admits it
// now, chosen jointly so two movers never count the same room. Nothing
// moves unless that frees what the job needs.
func (p *pass) yield(j *Job, routes map[*room]*route, reasons map[*room]Reason, plan *Plan) *room {
	hard, labels := j.hardReasons()
	if !hard || j.Unbounded {
		return nil
	}
	scan := *j
	scan.Needs.Targets = labels
	var only *room
	for _, r := range p.rooms {
		if rt, reason := p.fit(&scan, r); rt == nil && reason.Code != "card_off" {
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

// hardReasons reports whether the job has a recorded hard requirement, and
// the OS and architecture labels its reasons restrict it to. A pin is
// accepted only with a hard reason.
func (j *Job) hardReasons() (bool, []Target) {
	hard := j.Needs.Pin != (Pin{})
	var labels []Target
	for k, v := range j.Needs.Reasons {
		if strings.TrimSpace(v) == "" {
			continue
		}
		if os, ok := strings.CutPrefix(k, "os:"); ok {
			labels, hard = append(labels, Target{OS: os}), true
		} else if arch, ok := strings.CutPrefix(k, "arch:"); ok {
			labels, hard = append(labels, Target{Arch: arch}), true
		} else if k == "host" || k == "device" || strings.HasPrefix(k, "backend:") {
			hard = true
		}
	}
	return hard, labels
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

// Rank reclaim (#2660, MY-68). A finite higher-weight job that has waited at
// least one production start window from a recorded wait, and at least what
// the move costs its victims, takes room from same-tier, lower-weight,
// finite resumable work, which saves and moves. Production and XPU work are
// never victims (an XPU stop has no safe kill deadline), nor is work inside
// its starvation guard or just restarted after repeated production stops.
// Only as many move as the room needs, and one reclaim per machine is in
// flight at a time.
const (
	reclaimWait     = 150 * time.Second // The queue's ProductionStartTimeout.
	reclaimMinGuard = 30 * time.Minute  // At most two rank interruptions an hour.
	reclaimMaxGuard = 2 * time.Hour     // Bounds a higher-ranked wait (MY-70).
)

func (p *pass) reclaim(j *Job, routes map[*room]*route, reasons map[*room]Reason, plan *Plan) *room {
	since := j.waitingSince()
	if j.Unbounded || since.IsZero() || p.now.Before(since.Add(reclaimWait)) {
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
			case !h.pass && !h.stopping && !h.job.Unbounded && h.job.Resumable && h.job.Class != "production" && h.tier == tier &&
				p.weight(h.job.Project) < w && !h.xpu() && !h.guarded(p.now) && !p.protected(h) &&
				!p.now.Before(since.Add(max(reclaimWait, h.job.MoveCost))):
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
		// The guard is the attempt's acknowledged run, within its bounds; an
		// attempt never started earns the floor.
		ran := time.Duration(0)
		if !h.started.IsZero() {
			ran = max(0, p.now.Sub(h.started))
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

// protected is the queue's repeated-preemption protection
// (preemptionProtected): work stopped twice by production isn't stopped
// again within the stop grace of its new start.
func (p *pass) protected(h *holder) bool {
	return h.job.PreemptionCount >= 2 && !h.started.IsZero() && p.now.Before(h.started.Add(stopGrace))
}

// fewest is the smallest set of candidates, taken in order, whose release
// lets the job fit; candidates that turn out not to be needed stay. It
// returns nil when even all of them aren't enough.
func (p *pass) fewest(j *Job, r *room, candidates []*holder) []*holder {
	for k := 1; k <= len(candidates); k++ {
		if p.without(j, r, candidates[:k]).Kind != "" {
			continue
		}
		set := slices.Clone(candidates[:k])
		for i := len(set) - 1; i >= 0; i-- {
			if set[i].stopping {
				continue
			}
			if trial := slices.Delete(slices.Clone(set), i, i+1); p.without(j, r, trial).Kind == "" {
				set = trial
			}
		}
		return set
	}
	return nil
}

// stop emits one stop for a holder. A holder gets at most one stop: one
// already stopping, by this pass or earlier, is left alone. The fence names
// the victim attempt's own worker session, as the queue's release moves do,
// so a stop for an old process's attempt never lands on its successor.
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

// without is why the job would still wait on the machine with the given
// holders released, or no reason when it would fit. A gone holder returns
// both its hold and what it has resident now. Other jobs' claims still hold.
func (p *pass) without(j *Job, r *room, gone []*holder) Reason {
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
	if r.setup != "" && trial.setup == "" {
		trial.reserveSetup(r.setup)
	}
	for _, f := range r.fences {
		if f.claim && f.job != j {
			trial.fences = append(trial.fences, f)
		}
	}
	_, reason := p.fit(j, trial)
	return reason
}
