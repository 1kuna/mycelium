package placement

import (
	"cmp"
	"slices"
	"strings"
	"time"
)

// fence keeps a waiting job's room on one machine from lower-ranked starts
// (MY-70). Heads are made in rank order, several to a machine, and each
// head's start counts the room the heads above it will take, so two heads
// never count one release. A claim keeps room a release, move or reclaim is
// freeing for its job.
type fence struct {
	job    *Job
	strict bool // Nothing lower-ranked starts beside it.
	claim  bool // Room being freed for it now.
	// pending protects an earlier turn if claims leave while their stops are
	// still pending. It does not consume room in other heads' forecasts.
	pending bool
	// at is its earliest start behind the heads that outrank it; late, when
	// later, its start behind every head above it, equal ranks included, which
	// fair share and age may still reorder. Either is never when it is the
	// release of work with no known end.
	at, late  time.Time
	notBefore time.Time // A host cooldown still applies when stops change the forecast.
	need      demand
	cards     []string // The cards it will take at its start.
	held      int      // The machine's holders when it was made: the work it waits for.
	// stuck: it fits behind the heads above it only once one of them ends,
	// so it takes no room in another head's forecast (seed 349: two heads on
	// one card held whole both took the cores at the unknown moment).
	stuck bool
}

type demand struct {
	ram          float64 // What it needs free.
	cold         bool    // A first run charged all the room it finds.
	cores, slots int
	tier         int
	cards        int
	cardE        float64
	accel        bool     // Accelerator work: a device setup's lane keeps it out.
	recipe       string   // The recipe that would take the worker's one build turn.
	setup        bool     // Preparation that needs the accelerator lane.
	afterBuild   *holder  // The preparation whose custody hands off to this payload.
	wholeCards   bool     // Each card free of holders: a first card run or a device-exclusive job.
	cardIDs      []string // The cards it may use; a pinned waiter's card isn't helped by another.
	whole        bool     // It needs the machine to itself.
	duration     time.Duration
	durationKnow bool
}

func (p *pass) demand(j *Job, rt *route) demand {
	if rt.prepare {
		d := demand{cores: rt.cores, tier: p.tiers[j.ID], recipe: rt.recipe, whole: rt.r.m.SharedHost}
		if rt.setup != nil {
			d.cards, d.wholeCards, d.cardIDs, d.setup = 1, true, []string{rt.setup.ID}, true
		}
		return d
	}
	return p.payloadDemand(j, rt)
}

func (p *pass) payloadDemand(j *Job, rt *route) demand {
	d := demand{cores: max(1, rt.needs.Cores), slots: 1, tier: p.tiers[j.ID], whole: rt.alone, accel: rt.backend != "cpu", duration: rt.size.duration, durationKnow: rt.size.durationKnow}
	switch {
	case rt.size.ramKnown:
		d.ram = max(rt.size.ram, rt.minRAM)
	case rt.measured || rt.probe:
		d.ram = max(rt.minRAM, rt.size.prior, minimumRAM)
	case rt.r.m.RAM.Declared:
		d.ram = declared(rt)
	default:
		// As room charges it (R6 without runs): the platform's median first
		// run, else a declared size, else it needs its floor free and is
		// charged all the room it finds (the queue's cold charge).
		need := max(rt.minRAM, rt.size.prior, minimumRAM)
		hint := rt.needs.HostRAM
		if rt.unified {
			hint += rt.needs.CardHint
		}
		switch first := p.first[sizing(rt.platform)]; {
		case len(first) > 0:
			d.ram = max(need, median(first))
		case hint > 0:
			d.ram = max(need, hint)
		default:
			d.ram, d.cold = need, true
		}
	}
	if rt.backend != "cpu" {
		d.cards, d.cardE, d.wholeCards = rt.cardN, max(rt.size.card, rt.cardMin), holdsCardsWhole(j, rt.platform, rt.cardN, rt.measured)
		if rt.unified {
			d.cards, d.cardE, d.wholeCards = 1, 0, j.Needs.Exclusive == "device"
		}
		for _, c := range rt.usable {
			d.cardIDs = append(d.cardIDs, c.ID)
		}
	}
	return d
}

// view is a machine projected to a time: what is free once work has
// released, less what the heads above have taken.
type view struct {
	ram          float64
	cores, slots int
	cardSlack    map[string]float64
	cardHolders  map[string]int
	cardWhole    map[string]int // Holders that have the card to themselves, or are stopping on it.
	cardTiers    map[string][]int
	busy         bool // Some holder still runs.
	taken        bool // A holder or a head above has the machine to itself.
	preparing    bool // A build turn is occupied.
	setup        bool // A device setup holds the worker's accelerator lane.
	eventual     bool // The unknown moment the work waited for releases.
}

// project is the machine at time t, as the heads above the given fence
// index will have it. A holder releases at its measured end, and work
// stopping now by its stop's deadline, one stop grace away; with releasing,
// at once (a claim's own stops). From then on each claim made before takes
// its need. At never, the unknown moment the work the head waits for
// releases, that work has released: the first held holders that rank at or
// above the head or began by the time it began waiting. So has every earlier
// attempt with a measured end and all work stopping, while lower-ranked
// backfill begun beside the head still runs, including later backfill from
// the same project. Each head above (with outranking, only those that outrank
// the head) takes its need from its own start on (fence.start).
func (p *pass) project(r *room, t time.Time, head *Job, releasing, outranking bool, afterBuild *holder, above, held int) view {
	claimsReleased := releasing || !t.Before(p.now.Add(stopGrace))
	v := view{ram: r.capped(), cores: r.cores, slots: r.slots, cardSlack: make(map[string]float64, len(r.cards)),
		cardHolders: make(map[string]int, len(r.cards)), cardWhole: make(map[string]int, len(r.cards)), cardTiers: make(map[string][]int, len(r.cards)),
		eventual: t.Equal(never)}
	for _, c := range r.cards {
		v.cardSlack[c.ID], v.cardHolders[c.ID] = c.slack, c.holders
	}
	for i, h := range r.holders {
		known := !h.end.IsZero()
		released := known && !h.end.After(t) || h.stopping && (releasing || !t.Before(p.stopDeadline(h)))
		if t.Equal(never) {
			rank := p.holderRank(h)
			ahead := p.rank(head).compare(rank) >= 0 && (h.job.Project != head.Project || rank.tier < p.tiers[head.ID] || compareQueueOrder(h.job, head) < 0)
			released = known && !h.pass || h.stopping || i < held && !h.job.Unbounded && (h.pass || ahead || !h.start.After(head.waitingSince()))
		}
		// The payload takes over from its build. Both still have to fit
		// beside whatever else is running at the handoff.
		released = released || h == afterBuild
		if !released || h.overdue {
			v.busy = true
			v.taken = v.taken || h.whole || h.alone
			v.preparing = v.preparing || h.prep != nil
			v.setup = v.setup || h.prep != nil && h.prep.Device != ""
			for id := range h.cards {
				if h.exclusive || h.stopping {
					v.cardWhole[id]++
				}
				v.cardTiers[id] = append(v.cardTiers[id], h.tier)
			}
			continue
		}
		v.ram += h.ram
		v.cores += h.cores
		if h.prep == nil {
			v.slots++
		}
		for id, e := range h.cards {
			v.cardSlack[id] += e
			v.cardHolders[id]--
		}
	}
	claimed := map[*Job]bool{}
	for _, f := range r.fences[:above] {
		// Once stops release, each claim made before takes its need first,
		// and its job's head is that same need; so is the head's own claim.
		switch {
		case f.claim && claimsReleased && f.job != head:
			claimed[f.job] = true
			v.add(r, f)
		case !f.claim && !f.pending && !f.stuck && !claimed[f.job] && !f.start().After(t) && !f.ended(t) && (!outranking || p.outranks(f.job, head)):
			v.add(r, f)
		}
	}
	return v
}

// start is when a head takes its room in another head's forecast: behind
// every head above it, equal ranks included, when that is known (seed 12516:
// equal-rank heads forecast at their own earliest starts all took the same
// cores at once), or else its earliest start.
func (f fence) start() time.Time {
	if !f.late.IsZero() {
		return f.late
	}
	return f.at
}

// ended reports whether a head started at a known moment with a measured run
// has finished by t, as a holder with a measured end has: by then, or at
// never (seed 12516: heads above a first run that needs the machine alone
// kept it forever, so it had no head and lower work started past it).
func (f fence) ended(t time.Time) bool {
	start := f.start()
	if !f.need.durationKnow || start.Equal(never) {
		return false
	}
	return t.Equal(never) || !start.Add(f.need.duration).After(t)
}

// add takes a head's need from the projection.
func (v *view) add(r *room, f fence) {
	v.busy = true
	v.preparing = v.preparing || f.need.recipe != ""
	v.setup = v.setup || f.need.setup
	v.taken = v.taken || f.need.whole
	v.ram -= f.need.ram
	if f.need.cold {
		v.ram = min(v.ram, 0)
	}
	v.cores, v.slots = v.cores-f.need.cores, v.slots-f.need.slots
	for _, id := range f.cards {
		v.cardHolders[id]++
		v.cardSlack[id] -= f.need.cardE
		v.cardTiers[id] = append(v.cardTiers[id], f.need.tier)
		if f.need.wholeCards {
			v.cardWhole[id]++
		}
	}
}

// occupy subtracts a route from a projection, with the custody it takes: a
// route that needs the machine alone takes all of it, and a device setup its
// card and the worker's accelerator lane.
func (p *pass) occupy(v *view, j *Job, rt *route) {
	v.busy = true
	v.taken = v.taken || rt.alone || rt.prepare && rt.r.m.SharedHost
	v.preparing = v.preparing || rt.prepare
	v.setup = v.setup || rt.setup != nil
	v.ram, v.cores = v.ram-rt.ram, v.cores-rt.cores
	if !rt.prepare {
		v.slots--
	}
	whole := rt.setup != nil || holdsCardsWhole(j, rt.platform, len(rt.cards), rt.measured)
	for _, c := range rt.cards {
		v.cardSlack[c.ID] -= rt.cardE
		v.cardHolders[c.ID]++
		v.cardTiers[c.ID] = append(v.cardTiers[c.ID], p.tiers[j.ID])
		if whole {
			v.cardWhole[c.ID]++
		}
	}
}

// freeCards lists the cards the demand may use that are free for it, in ID
// order.
func (v view) freeCards(r *room, need demand) []string {
	var out []string
	for _, c := range r.cards {
		// Tier isolation (isolatesTiers): nothing joins a different tier there.
		mixed := isolatesTiers(c.Backend) && slices.ContainsFunc(v.cardTiers[c.ID], func(t int) bool { return t != need.tier })
		if c.known && !c.Off && !mixed && v.cardWhole[c.ID] == 0 && slices.Contains(need.cardIDs, c.ID) &&
			(!need.wholeCards || v.cardHolders[c.ID] == 0 && v.cardSlack[c.ID] > 0) && v.cardSlack[c.ID] >= need.cardE {
			out = append(out, c.ID)
		}
	}
	return out
}

// fits reports whether the demand fits the projection. A pool with no
// fresh reading admits nothing, as now.
func (v view) fits(r *room, need demand) bool {
	if v.taken || !r.known && need.ram > 0 || v.setup && need.accel || v.preparing && need.recipe != "" {
		return false
	}
	if need.setup {
		for _, count := range v.cardHolders {
			if count > 0 {
				return false
			}
		}
	}
	if need.whole {
		// It needs the machine to itself, and at a known moment the room too;
		// at the unknown one an idle machine keeps its turn, however short
		// its owners leave it now (the queue's RAM turn).
		if v.busy || v.eventual {
			return !v.busy
		}
	}
	return v.ram >= need.ram && (!need.cold || v.ram > 0) && (r.m.Cores == 0 || v.cores >= need.cores) && (r.m.Slots == 0 || v.slots >= need.slots) &&
		len(v.freeCards(r, need)) >= need.cards
}

func (p *pass) stopDeadline(h *holder) time.Time {
	if h.stopAt.IsZero() {
		return p.now.Add(stopGrace)
	}
	return h.stopAt
}

// earliest is the soonest a head fits on the machine below the heads already
// there (with outranking, those that outrank it), and the cards it takes
// then: now, a holder's measured end, or the release of the work it waits
// for, and never before from. Started then, it must leave each of those
// heads its need as it arrives. It reports false when it can't fit even
// then.
func (p *pass) earliest(r *room, need demand, head *Job, outranking, pending bool, from time.Time) (time.Time, []string, bool) {
	from = later(from, p.now)
	moments := []time.Time{from}
	for _, h := range r.holders {
		if h.end.After(from) {
			moments = append(moments, h.end)
		}
		if deadline := p.stopDeadline(h); h.stopping && !h.overdue && deadline.After(from) {
			moments = append(moments, deadline)
		}
	}
	slices.SortFunc(moments, func(a, b time.Time) int { return a.Compare(b) })
	moments = append(slices.Compact(moments), never)
	for _, t := range moments {
		if pending && !t.Before(p.now.Add(stopGrace)) {
			break
		}
		var cards []string
		if !p.keepsAt(r, t, head, outranking, pending, need.afterBuild, len(r.fences), len(r.holders), func(v view) bool {
			d := need
			// Each forecast names one card set. Keep cards usable both while
			// stops are pending and once the claims have taken their room.
			if cards != nil {
				d.cardIDs = cards
			}
			if !v.fits(r, d) {
				return false
			}
			cards = v.freeCards(r, d)
			return true
		}) {
			continue
		}
		for group := range cardGroups(cards, need.cards) {
			own := fence{need: need, cards: group}
			ok := true
			for i, f := range r.fences {
				// Started then, it must leave each head above that arrives while it
				// still runs that head's need. A head waiting on a release with no
				// known moment may arrive at any time (seed 349).
				at := f.start()
				if !f.claim && !f.pending && !f.stuck && at.After(t) && (!outranking || p.outranks(f.job, head)) && (!need.durationKnow || t.Equal(never) || at.Equal(never) || at.Before(t.Add(need.duration))) {
					if !p.keepsAt(r, at, f.job, outranking, pending, f.need.afterBuild, i, f.held, func(v view) bool {
						v.add(r, own)
						return v.fits(r, f.need)
					}) {
						ok = false
						break
					}
				}
			}
			if ok {
				return t, group, true
			}
		}
	}
	return time.Time{}, nil, false
}

// keepsAt checks the projected room at t. Before the deadline it also checks
// the room once earlier claims settle, since a stop can confirm sooner.
func (p *pass) keepsAt(r *room, t time.Time, head *Job, outranking, pending bool, afterBuild *holder, above, held int, fits func(view) bool) bool {
	if !fits(p.project(r, t, head, false, outranking, afterBuild, above, held)) {
		return false
	}
	if !pending && hasClaims(r.fences[:above]) {
		p.expires(t.Add(-stopGrace).Add(time.Nanosecond))
		if t.Before(p.now.Add(stopGrace)) {
			return fits(p.project(r, t, head, true, outranking, afterBuild, above, held))
		}
	}
	return true
}

func hasClaims(fences []fence) bool {
	return slices.ContainsFunc(fences, func(f fence) bool { return f.claim })
}

// allows reports whether a lower-ranked route may start past a fence (MY-70).
// A claim is kept whole once its stopping work releases. A head's room is
// kept from its start on, at each of its two starts: work that ends before
// then may start; otherwise, running then, it must leave the head's need
// free beside the heads above. A first run on a measured pool, charged only
// its floor, can't show that for memory.
func (p *pass) allows(i int, j *Job, rt *route) bool {
	r := rt.r
	f := r.fences[i]
	guardUntil := f.job.waitingSince().Add(equalGuard)
	equalRank := !f.claim && !p.outranks(f.job, j)
	if equalRank {
		p.expires(guardUntil)
	}
	if equalRank && p.now.Before(guardUntil) {
		// An equal rank's head keeps its RAM, cores and slots from work
		// queued after it at once, as the queue does, and its cards only once
		// it has waited equalGuard.
		f.need.cards, f.need.wholeCards, f.cards = 0, false, nil
	}
	switch {
	case f.strict:
		return false
	case f.claim:
		v := p.project(r, p.now, f.job, true, false, f.need.afterBuild, i, 0)
		p.occupy(&v, j, rt)
		return v.fits(r, f.need)
	}
	keeps := func(t time.Time, outranking bool) bool {
		if !t.Equal(never) && p.endsBefore(j, rt, t) {
			return true
		}
		if !rt.prepare && rt.measured && !rt.size.ramKnown && f.need.ram > minimumRAM {
			return false
		}
		return p.keepsAt(r, t, f.job, outranking, f.pending, f.need.afterBuild, i, f.held, func(v view) bool {
			p.occupy(&v, j, rt)
			// Claims made after the head run beside it once their stops have
			// released. Lower work leaves its need beside them too (seed 8508).
			if !t.Before(p.now.Add(stopGrace)) {
				for _, c := range r.fences[i+1:] {
					if c.claim && c.job != j {
						v.add(r, c)
					}
				}
			}
			return v.fits(r, f.need)
		})
	}
	// Behind every head above, equal ranks included, it starts at its later
	// start, or at its earliest when that is the same (seed 4537: equal heads
	// each kept their own room but not all of theirs together).
	return keeps(f.at, true) && (f.stuck || keeps(f.start(), false))
}

// outranks is MY-70's rank: a higher tier, or the same tier and a higher
// project weight.
func (p *pass) outranks(a, b *Job) bool {
	return p.rank(a).compare(p.rank(b)) < 0
}

// endsBefore is timed backfill: finite work with a measured duration that
// ends by the head's start. A resumed job's remaining time isn't known.
func (p *pass) endsBefore(j *Job, rt *route, t time.Time) bool {
	if rt.size.durationKnow && t != never {
		p.expires(t.Add(-rt.size.duration).Add(time.Nanosecond))
	}
	return !rt.prepare && !j.Unbounded && !(j.Resumable && len(j.Attempts) > 0) && rt.size.durationKnow &&
		t.After(p.now) && !p.now.Add(rt.size.duration).After(t)
}

// fence makes the waiting job a head on the machine, and with the backend,
// where it would start soonest behind the heads that outrank it; among equal
// starts, where it also fits behind every head above it, soonest, then the
// route it would take.
func (p *pass) fence(j *Job) Reason {
	type option struct {
		rt        *route
		reason    Reason
		need      demand
		at, late  time.Time
		cards     []string
		lateCards []string
		behind    bool // It fits behind every head above.
	}
	preferOption := func(o, best *option) bool {
		return best == nil || cmp.Or(o.at.Compare(best.at), prefer(o.behind, best.behind), cmp.Compare(o.late.Sub(o.at), best.late.Sub(best.at))) < 0 ||
			o.at.Equal(best.at) && o.behind == best.behind && o.late.Sub(o.at) == best.late.Sub(best.at) && p.better(j, o.rt, best.rt, true)
	}
	var best, pending *option
	for _, r := range p.rooms {
		rts, whys, _ := p.views(j, r, nil)
		for i, rt := range rts {
			why := whys[i]
			if rt == nil || why.Kind != Preparing && why.Code != "host_cooldown" && !freedByStops(why) && why.Code != "ranked_ahead" {
				continue
			}
			need := p.demand(j, rt)
			if rt.sharesBuild() {
				// A matching build may finish any time. Keep the payload's room
				// at the handoff, bounded by any cooldown on the route.
				need = p.payloadDemand(j, rt)
				need.afterBuild = rt.build
			}
			for _, onlyPending := range []bool{false, true} {
				if onlyPending && !hasClaims(r.fences) {
					continue
				}
				o := option{rt: rt, reason: why, need: need}
				var ok bool
				if o.at, o.cards, ok = p.earliest(r, need, j, true, onlyPending, why.Until); !ok {
					continue
				}
				o.late, o.lateCards, o.behind = p.earliest(r, need, j, false, onlyPending, why.Until)
				turn := &best
				if onlyPending {
					turn = &pending
				}
				if preferOption(&o, *turn) {
					*turn = &o
				}
			}
		}
	}
	add := func(o *option, pending bool) {
		r := o.rt.r
		f := fence{job: j, strict: o.need.whole, pending: pending, at: o.at, notBefore: o.reason.Until, need: o.need, cards: o.cards, held: len(r.holders), stuck: !o.behind}
		if o.behind && o.late.After(o.at) {
			f.late, f.cards = o.late, o.lateCards
		}
		r.fences = append(r.fences, f)
	}
	if best != nil {
		add(best, false)
	}
	// A claimant can start on another machine while its stops are still
	// pending. Keep any earlier turn here that would then be available.
	if pending != nil && (best == nil || pending.at.Before(best.at)) {
		add(pending, true)
	}
	if best != nil {
		return best.reason
	}
	return Reason{}
}

// claim keeps a machine for a job that released, moved or reclaimed room
// there: lower-ranked work may start beside it, and a later claim may count
// that room, only if it leaves the job's own need free once the stopping work
// has released (MY-30, MY-50). Two claims never count one release.
func (p *pass) claim(j *Job, r *room, rt *route) {
	need := p.demand(j, rt)
	f := fence{job: j, strict: need.whole, claim: true, at: p.now, need: need}
	for _, c := range rt.cards {
		f.cards = append(f.cards, c.ID)
	}
	r.fences = append(r.fences, f)
}

func setupID(rt *route) string {
	if rt.setup == nil {
		return ""
	}
	return rt.setup.ID
}

// release plans a higher tier's claim on lower tiers (MY-56, memory v2 R2) on
// the machine needing the fewest new stops. A preparation needs one core, or
// for a device setup its card; unrelated CPU and sibling-card work keeps
// running (MY-30, MY-50). Attempts already stopping count as released, and a
// higher-ranked job's claim on that room still holds, so its release is
// never spent twice. Nothing starts until the stops confirm.
func (p *pass) release(j *Job, routes map[*room]*route, reasons map[*room]Reason, plan *Plan) *room {
	tier := p.tiers[j.ID]
	var best *room
	var bestSet []*holder
	for _, r := range p.rooms {
		rt := routes[r]
		if rt == nil || !p.stoppable(j, r, reasons[r]) {
			continue
		}
		var credit, lower []*holder
		for _, h := range r.holders {
			// A device setup runs alone on the worker: it may stop work on its
			// own card, never on a sibling card.
			_, onSetup := h.cards[setupID(rt)]
			switch {
			case h.pass || h.prep != nil && h.prep.Launch == "" || p.holderRank(h).tier <= tier && h.stopFor != j.ID || rt.setup != nil && h.prep == nil && !onSetup && len(h.cards) > 0:
			case !h.stopping && (p.protected(h) || j.Class == "deadline" && h.prep == nil && !h.job.Resumable):
				// Repeat-stop grace (batchPreemptible): work production has
				// stopped twice gets one stop grace from its new start.
			case h.stopping && !h.overdue:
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
	rt, _ := p.freed(j, best, bestSet)
	for _, h := range bestSet {
		p.stop(plan, best, h, Stop{Cause: "priority", For: j.ID})
	}
	p.claim(j, best, rt)
	p.prune(best, plan)
	return best
}

// prune drops a release made earlier in this pass on the machine that a
// later one made redundant: every claim there still fits without it (seed
// 4588: production stopped 1 GiB for its own need, then the next claim
// stopped 10 GiB that covered both).
func (p *pass) prune(r *room, plan *Plan) {
	for k := len(plan.Stops) - 1; k >= 0; k-- {
		st := plan.Stops[k]
		if st.Cause != "priority" || st.Machine != r.m.ID {
			continue
		}
		i := slices.IndexFunc(r.holders, func(h *holder) bool {
			return h.job.ID == st.Job && h.attempt == st.Attempt && h.preparationLaunch() == st.Preparation
		})
		if i < 0 {
			continue
		}
		h := r.holders[i]
		h.stopping, h.stopCause, h.stopFor = false, "", ""
		needed := false
		for _, f := range r.fences {
			if !f.claim {
				continue
			}
			var gone []*holder
			for _, g := range r.holders {
				if g.stopping && !g.pass {
					gone = append(gone, g)
				}
			}
			if p.without(f.job, r, gone).Kind != "" {
				needed = true
				break
			}
		}
		if needed {
			h.stopping, h.stopCause, h.stopFor = true, st.Cause, st.For
			continue
		}
		plan.Stops = slices.Delete(plan.Stops, k, k+1)
	}
}

// choose is the queue's release selection (hostReleases) over the credited
// releases: one victim when one is enough, the lowest tier with the least
// excess; otherwise the lowest tiers first in job order, each taken only
// while it frees what is still short (or, when that isn't enough, while
// anything is), then any a later pick made redundant is dropped. Nil when
// even all of them aren't enough.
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
		if single == nil || cmp.Or(cmp.Compare(p.holderRank(single).tier, p.holderRank(h).tier), cmp.Compare(over, excess), cmp.Compare(h.job.ID, single.job.ID)) < 0 {
			single, excess = h, over
		}
	}
	if single != nil {
		return append(credit, single)
	}
	order := slices.Clone(candidates)
	slices.SortFunc(order, func(a, b *holder) int {
		return cmp.Or(cmp.Compare(p.holderRank(b).tier, p.holderRank(a).tier), cmp.Compare(a.job.ID, b.job.ID))
	})
	// The reported shortfall is one route's; when taking only what frees it
	// isn't enough, another route may need another dimension, so take every
	// candidate in order and drop the redundant ones below.
	var chosen []*holder
	for _, all := range []bool{false, true} {
		chosen = slices.Clone(credit)
		for _, h := range order {
			short := p.without(j, r, chosen).Code
			if short == "" {
				break
			}
			if all || frees(h, short) {
				chosen = append(chosen, h)
			}
		}
		if p.without(j, r, chosen).Kind == "" {
			break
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
	hard, scan := j.hardReasons()
	if !hard || j.Unbounded {
		return nil
	}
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
	if only == nil || routes[only] == nil || !p.stoppable(j, only, reasons[only]) {
		return nil
	}
	tier := p.tiers[j.ID]
	var movers []*holder
	for _, h := range only.holders {
		if h.prep != nil || h.pass || h.stopping || h.whole || !h.job.Resumable || !h.job.Saved || h.tier < tier || p.protected(h) ||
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
	rt, _ := p.freed(j, only, set)
	for _, h := range set {
		p.stop(plan, only, h, Stop{Cause: "move", For: j.ID, Save: true, Destination: dest[h]})
	}
	p.claim(j, only, rt)
	return only
}

// hardReasons reports whether the job has a recorded hard requirement, and
// the job as its recorded reasons restrict it: target labels become the OS
// and architecture its reasons name, and each part of a pin binds only with
// its own recorded reason ("host", "device"); a target pin never does, as
// target labels don't. A pin alone proves no scarcity (MY-26, the queue's
// scarceDemandHost).
func (j *Job) hardReasons() (bool, Job) {
	reason := func(k string) bool { return strings.TrimSpace(j.Needs.Reasons[k]) != "" }
	hard := false
	scan := *j
	scan.Needs.Targets = nil
	for k := range j.Needs.Reasons {
		if !reason(k) {
			continue
		}
		if os, ok := strings.CutPrefix(k, "os:"); ok {
			scan.Needs.Targets, hard = append(scan.Needs.Targets, Target{OS: os}), true
		} else if arch, ok := strings.CutPrefix(k, "arch:"); ok {
			scan.Needs.Targets, hard = append(scan.Needs.Targets, Target{Arch: arch}), true
		} else if k == "host" || k == "device" || strings.HasPrefix(k, "backend:") {
			hard = true
		}
	}
	slices.SortFunc(scan.Needs.Targets, func(a, b Target) int { return cmp.Or(cmp.Compare(a.OS, b.OS), cmp.Compare(a.Arch, b.Arch)) })
	pin := &scan.Needs.Pin
	if !reason("host") {
		pin.Machine = ""
	}
	if !reason("device") {
		pin.Device = ""
	}
	pin.Target = ""
	return hard, scan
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
		if rt, reason := p.fit(&c, r); reason.Kind == "" && !rt.prepare && resumes(c.Resume, rt.platform) && (best == nil || p.better(&c, rt, best, false)) {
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
// Only as many move as the room needs, one reclaim per machine is in flight
// at a time, and a demand whose reclaim is releasing room it needs waits for
// that release rather than taking another machine's work too.
const (
	reclaimWait     = 150 * time.Second // The queue's ProductionStartTimeout.
	reclaimMinGuard = 30 * time.Minute  // At most two rank interruptions an hour.
	reclaimMaxGuard = 2 * time.Hour     // Bounds a higher-ranked wait (MY-70).
)

func (p *pass) reclaim(j *Job, routes map[*room]*route, reasons map[*room]Reason, plan *Plan) *room {
	since := j.waitingSince()
	if !j.Unbounded && !since.IsZero() {
		p.expires(since.Add(reclaimWait))
	}
	if j.Unbounded || since.IsZero() || p.now.Before(since.Add(reclaimWait)) {
		return nil
	}
	tier, w := p.tiers[j.ID], p.weight(j.Project)
	var best *room
	var bestVictims []*holder
	for _, r := range p.rooms {
		if routes[r] == nil || !p.stoppable(j, r, reasons[r]) {
			continue
		}
		var credit, victims []*holder
		promised := false
		for _, h := range r.holders {
			p.expires(since.Add(max(reclaimWait, h.job.MoveCost)))
			if h.job.Guard > 0 && !h.start.IsZero() {
				p.expires(h.start.Add(min(h.job.Guard, reclaimMaxGuard)))
			}
			switch {
			case h.stopping && !h.overdue && h.stopCause == "rank" && h.stopFor == j.ID:
				credit = append(credit, h)
			case h.stopping && !h.overdue && h.stopCause == "rank" && p.waiting[h.stopFor]:
				promised = true // That room is already promised.
			case h.prep == nil && !h.pass && !h.stopping && !h.job.Unbounded && h.job.Resumable && h.job.Class != "production" && h.tier == tier &&
				p.weight(h.job.Project) < w && !h.xpu() && !h.guarded(p.now) && !p.protected(h) &&
				!p.now.Before(since.Add(max(reclaimWait, h.job.MoveCost))):
				victims = append(victims, h)
			}
		}
		if promised || len(credit)+len(victims) == 0 {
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
	rt, _ := p.freed(j, best, bestVictims)
	for _, h := range bestVictims {
		// The guard is the attempt's acknowledged run, within its bounds; an
		// attempt never started earns the floor.
		ran := time.Duration(0)
		if !h.started.IsZero() {
			ran = max(0, p.now.Sub(h.started))
		}
		p.stop(plan, best, h, Stop{Cause: "rank", For: j.ID, Save: true, Guard: min(reclaimMaxGuard, max(reclaimMinGuard, ran))})
	}
	p.claim(j, best, rt)
	return best
}

func (h *holder) xpu() bool {
	a := h.execution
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
	if h.job.PreemptionCount < 2 || h.started.IsZero() {
		return false
	}
	until := h.started.Add(stopGrace)
	p.expires(until)
	return p.now.Before(until)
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
	s.Preparation = h.preparationLaunch()
	s.Fence = Fence{Revision: p.rev, Machine: r.m.ID, Session: h.session, Job: h.job.ID, Attempt: h.attempt}
	plan.Stops = append(plan.Stops, s)
}

// stoppable reports whether stopping attempts on the machine could clear the
// job's wait there: it waits for room, or is kept by claims or heads above
// it, which stops can make room beside (seed 8508: production kept only by an
// equal-rank head's room starts once lower-tier work releases enough for
// both). Which stops, if any, do is the release's choice.
func (p *pass) stoppable(j *Job, r *room, reason Reason) bool {
	if j.NoPreempt {
		return false
	}
	if freedByStops(reason) {
		return true
	}
	if reason.Code != "ranked_ahead" {
		return false
	}
	w := p.without(j, r, nil)
	return w.Kind == "" || w.Code == "ranked_ahead" || freedByStops(w)
}

// freedByStops reports whether stopping attempts there could clear the wait.
func freedByStops(r Reason) bool {
	switch r.Code {
	case "memory", "cores", "slots", "card", "whole_host", "solitary", "build_turn", "device_setup":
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
// both its hold and what it has resident now. Other jobs' claims take their
// need first. Waiting heads are forecast again with the holders stopping.
func (p *pass) without(j *Job, r *room, gone []*holder) Reason {
	_, reason := p.freed(j, r, gone)
	return reason
}

// freed is without with the route the job takes once the holders release:
// the one its claim keeps.
func (p *pass) freed(j *Job, r *room, gone []*holder) (*route, Reason) {
	build := func(gone []*holder) *room {
		trial := newRoom(r.m)
		trial.batchOffered = r.batchOffered
		for _, h := range r.holders {
			switch {
			case slices.Contains(gone, h):
				trial.ram += h.footprint
				if j.Class == "production" && h.execution != nil {
					trial.ram += h.execution.UnifiedReleaseRAM
				}
				for _, c := range trial.cards {
					c.slack += h.cardUse[c.ID]
				}
			case h.prep != nil:
				trial.holdPreparation(h.job, h.prep, p.holderRank(h).tier, h.pass)
			case h.pass:
				// A start made earlier in this pass keeps its custody and tier.
				trial.ram -= h.ram
				for _, c := range trial.cards {
					if e, ok := h.cards[c.ID]; ok {
						c.join(e, h.tier, h.exclusive)
					}
				}
				trial.debit(h)
			default:
				trial.hold(h.job, h.execution, h.tier, p.now)
			}
		}
		return trial
	}
	// A claim made before starts first, once the work already stopping has
	// released and before these stops do: that room sets its charge.
	settled := build(slices.DeleteFunc(slices.Clone(gone), func(h *holder) bool { return !h.stopping }))
	charges := make([]float64, len(r.fences))
	for i, f := range r.fences {
		if f.claim && f.job != j {
			charges[i] = settled.reserve(f, -1)
		}
	}
	trial := build(gone)
	for i, f := range r.fences {
		if f.claim && f.job != j {
			trial.reserve(f, charges[i])
		}
	}
	return p.fitKeeping(j, trial, func(rt *route) Reason {
		if f, ok := p.passes(j, r, rt, gone); !ok {
			return keptFor(r, f)
		}
		return Reason{}
	}, false)
}

func keptFor(r *room, f fence) Reason {
	return Reason{Kind: WaitingForRoom, Code: "ranked_ahead", Machine: r.m.ID, Detail: "kept for higher-ranked " + f.job.ID}
}

// claims reports whether the job has claimed room on any machine this pass.
func (p *pass) claims(j *Job) bool {
	return slices.ContainsFunc(p.rooms, func(r *room) bool {
		return slices.ContainsFunc(r.fences, func(f fence) bool { return f.claim && f.job == j })
	})
}

// passes reports whether the job, started on the route once the given
// holders release at their stops' deadline, leaves each head above it on the
// machine its need, as the pass after those stops checks when it starts the
// job (seeds 1076, 8508). The heads were forecast with the holders running,
// so each is forecast again with them stopping (seed 2499), behind the heads
// above it, and checked from the deadline on. An equal-rank head that has
// its turn before then does not block the release. The next pass gives it
// its turn and checks admission against whatever is still running. A higher
// rank still keeps its room from the claim. It returns the head it doesn't pass.
func (p *pass) passes(j *Job, r *room, rt *route, gone []*holder) (fence, bool) {
	for _, h := range gone {
		if !h.stopping {
			h.stopping = true
			defer func() { h.stopping = false }()
		}
	}
	deadline := p.now.Add(stopGrace)
	there := *rt
	there.r = r
	// It starts at the deadline, not now: whether it ends before a head's
	// start counts from then (seed 8550), so allows sees it running.
	there.size.durationKnow = false
	ends := func(t time.Time) bool {
		return rt.size.durationKnow && !j.Unbounded && !(j.Resumable && len(j.Attempts) > 0) && !t.Equal(never) && !deadline.Add(rt.size.duration).After(t)
	}
	fences := r.fences
	for i, f := range fences {
		// A job that claimed room starts in it once its stops release; the
		// trial room already holds a claim here (seeds 305, 9355).
		if f.claim || f.pending || f.job == j || p.claims(f.job) {
			continue
		}
		r.fences = fences[:i]
		at, _, ok := p.earliest(r, f.need, f.job, true, false, f.notBefore)
		if !ok {
			r.fences = fences
			continue // It can't start here even then.
		}
		late, _, behind := p.earliest(r, f.need, f.job, false, false, f.notBefore)
		r.fences = fences
		if !p.outranks(f.job, j) && at.Before(deadline) && (!behind || late.Before(deadline)) {
			continue
		}
		g := f
		g.at, g.late, g.stuck = later(at, deadline), time.Time{}, !behind
		if behind && late.After(at) {
			g.late = later(late, deadline)
		}
		if ends(g.at) && (g.late.IsZero() || ends(g.late)) {
			continue // It has ended by then.
		}
		r.fences = slices.Clone(fences)
		r.fences[i] = g
		ok = p.allows(i, j, &there)
		r.fences = fences
		if !ok {
			return f, false
		}
	}
	return fence{}, true
}

// reserve debits a claim's need from the room, as the start it will be, and
// returns its RAM charge: the given one, or when that is negative its need,
// all the room it finds for a first run (the cold charge).
func (r *room) reserve(f fence, charge float64) float64 {
	if f.need.recipe != "" {
		prep := &Preparation{Job: f.job.ID, Environment: f.need.recipe, Cores: f.need.cores, Whole: f.need.whole}
		if len(f.cards) > 0 {
			prep.Device = f.cards[0]
		}
		r.holdPreparation(f.job, prep, f.need.tier, true)
		return 0
	}
	if charge < 0 {
		charge = f.need.ram
		if f.need.cold {
			charge = max(charge, r.capped())
		}
	}
	h := &holder{job: f.job, tier: f.need.tier, cores: f.need.cores, charge: charge, ram: charge, alone: f.need.whole,
		cards: make(map[string]float64), cardUse: make(map[string]float64), pass: true}
	r.ram -= charge
	for _, c := range r.cards {
		if slices.Contains(f.cards, c.ID) {
			c.join(f.need.cardE, f.need.tier, f.need.wholeCards)
			h.exclusive = f.need.wholeCards
			h.cards[c.ID] = f.need.cardE
		}
	}
	r.debit(h)
	return charge
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
