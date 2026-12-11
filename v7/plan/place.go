package plan

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// place decides one job, in rank order: start it on its best route, wait
// for a clearly faster one, make room, fence the room it waits for, or name
// what withholds it.
func (p *pass) place(j *job) {
	if j.only != nil {
		j.only.openings--
		j.only = nil
	}
	id := j.v.ID
	switch {
	case j.v.Reason != nil:
		p.out.Reasons[id] = *j.v.Reason
		return
	case !j.v.Ready:
		by := p.upstreamBy(j)
		p.out.Reasons[id] = p.reason(contract.ReasonUpstream, "", &by, j.v.Upstream)
		return
	}
	routes := p.routes(j)
	if detail, all := ruledEverywhere(routes); all {
		p.out.Reasons[id] = p.reason(contract.ReasonCantRunAnywhere, "", nil, detail)
		return
	}
	p.blockedHere(j, routes)
	open := gateShared(routes)
	var cold []*route
	for _, r := range routes {
		if r.missing != nil && r.ruled == "" && r.m.block == nil && (r.open() || r.block.Code == contract.ReasonWaitingForRoom) {
			cold = append(cold, r)
		}
	}
	open = slices.DeleteFunc(open, func(r *route) bool { return r.missing != nil })
	if len(open) > 0 && len(cold) > 0 {
		// A warm worker that already failed should not spend the remaining
		// retries while an eligible peer can build the recipe.
		leastWarm, leastCold := math.MaxInt, math.MaxInt
		for _, r := range open {
			if r.startable() {
				leastWarm = min(leastWarm, j.v.Refused[r.m.v.ID])
			}
		}
		for _, r := range cold {
			if p.canChoosePreparation(r) {
				leastCold = min(leastCold, j.v.Refused[r.m.v.ID])
			}
		}
		if leastWarm < math.MaxInt && leastCold < leastWarm {
			cold = slices.DeleteFunc(cold, func(r *route) bool {
				return !p.canChoosePreparation(r) || j.v.Refused[r.m.v.ID] != leastCold
			})
			open = slices.DeleteFunc(open, func(r *route) bool { return j.v.Refused[r.m.v.ID] > leastCold })
		}
	}
	var preparing *route
	if len(cold) > 0 && !slices.ContainsFunc(open, (*route).startable) {
		preparing = p.prewarm(j, cold)
	}
	if limit, ok := p.s.Policy.Limits[j.v.Project]; ok && p.running[j.v.Project] >= limit {
		p.out.Reasons[id] = p.reason(contract.ReasonProjectLimit, "", nil, fmt.Sprintf("%d running", limit))
		return
	}
	if limit := j.v.GroupLimit; limit > 0 && p.group[j.v.Group] >= limit {
		p.out.Reasons[id] = p.reason(contract.ReasonProjectLimit, "", nil, fmt.Sprintf("fan-out max_concurrency %d", limit))
		return
	}
	var now, wait, fenced []*route
	for _, r := range open {
		switch {
		case r.fence != nil:
			fenced = append(fenced, r)
		case r.startable():
			now = append(now, r)
		default:
			wait = append(wait, r)
		}
	}
	if len(now) > 0 {
		b, why := p.best(append(now, wait...))
		if !b.startable() {
			f, fwhy := p.best(now)
			if !j.v.HadReleaseClaim && j.v.AlternateYield == nil && !p.waitingForStop(b) && p.worthWaiting(j, b, f) {
				p.head(j, b, contract.ReasonFasterElsewhere, b.start, true, p.releasedBy(b, b.start), "waiting is expected to finish sooner")
				p.adviseEarlierGPU(b, open)
				return
			}
			b, why = f, fwhy
		}
		p.start(j, b, why)
		return
	}
	if p.makeRoom(j, open, wait) {
		return
	}
	if len(wait) > 0 {
		b, _ := p.best(wait)
		until, g := b.start, p.releasedBy(b, b.start)
		if !b.known {
			until, g = p.soon(b.m), p.awaited(b)
		}
		if _, ok := b.m.fit(b, g); !ok {
			p.out.Reasons[id] = p.reason(contract.ReasonReleasing, b.m.v.ID, nil, short(b))
			return
		}
		p.head(j, b, contract.ReasonWaitingForRoom, until, b.known, g, short(b))
		p.adviseEarlierGPU(b, open)
		return
	}
	if len(fenced) > 0 {
		b, _ := p.best(fenced)
		p.readyEnvironment(j, b)
		f := b.fence
		by := p.soon(b.m)
		if f.known && f.dur != contract.Unknown {
			by = f.until.Add(f.dur)
		}
		detail := "behind " + f.head.v.ID
		if placement := b.placement(endedBy(b.start)); placement != "" {
			detail = placement + ". " + detail
		}
		if !b.fits {
			detail += ". Also waiting for " + short(b)
		}
		p.out.Reasons[id] = p.reason(contract.ReasonBehindHigher, b.m.v.ID, &by, detail)
		return
	}
	if preparing != nil {
		p.waitForEnvironment(j, preparing)
		return
	}
	var nearest *contract.Reason
	for _, r := range routes {
		if r.block != nil && (nearest == nil || nearer(*r.block, *nearest)) {
			nearest = r.block
		}
	}
	p.out.Reasons[id] = *nearest
	for _, r := range routes {
		if r.block == nearest {
			p.readyEnvironment(j, r)
			if !r.diskBlocked {
				continue
			}
			machine := r.m.v.ID
			p.out.DiskNeed[machine] = max(p.out.DiskNeed[machine], uint64(r.scratch))
			break
		}
	}
}

// ruledEverywhere reports a job every machine rules out, with what rules it
// out ("can't run anywhere" is never scoped to one machine).
func ruledEverywhere(routes []*route) (string, bool) {
	var why []string
	for _, r := range routes {
		if r.ruled == "" {
			return "", false
		}
		if !slices.Contains(why, r.ruled) {
			why = append(why, r.ruled)
		}
	}
	slices.Sort(why)
	return strings.Join(why, "; "), true
}

// blockedHere records, for each machine where every route is withheld,
// the nearest of those blocks: the idle-slot ledger names it.
func (p *pass) blockedHere(j *job, routes []*route) {
	for _, m := range p.machines {
		var near *contract.Reason
		for _, r := range routes {
			if r.m != m || r.ruled != "" {
				continue
			}
			if r.block == nil {
				near = nil
				break
			}
			if near == nil || nearer(*r.block, *near) {
				near = r.block
			}
		}
		if near != nil {
			j.here[m.v.ID] = *near
		} else {
			delete(j.here, m.v.ID)
		}
	}
}

// gateShared keeps a shared interactive host for work no ordinary host can
// take now (MY-62, MY-45).
func gateShared(routes []*route) []*route {
	ordinary := false
	for _, r := range routes {
		ordinary = ordinary || r.startable() && r.m.v.Role != "interactive"
	}
	var out []*route
	for _, r := range routes {
		if r.open() && !(ordinary && r.m.v.Role == "interactive") {
			out = append(out, r)
		}
	}
	return out
}

// worthWaiting is the tail rule: a slower route that can start now takes
// the job unless the faster route is clearly expected to finish it, and the
// comparable backlog behind it, first.
func (p *pass) worthWaiting(j *job, fast, slow *route) bool {
	c := p.cost(fast)
	if c.dur == contract.Unknown || !c.fixedKnown || c.s <= 0 {
		return false
	}
	n := float64(1 + p.backlog(j))
	c.t = c.fixed + time.Duration(n*float64(c.dur)/c.s)
	if c.spread != contract.Unknown {
		c.spread = time.Duration(n * float64(c.spread))
	}
	return clearlyBetter(c, p.cost(slow))
}

// backlog counts ready jobs of the same work ranked after j and not yet
// placed.
func (p *pass) backlog(j *job) int {
	n, after := 0, false
	for _, o := range p.order {
		if o == j {
			after = true
			continue
		}
		if after && o.v.Work == j.v.Work && o.v.Ready && o.v.Reason == nil {
			n++
		}
	}
	return n
}

func (p *pass) start(j *job, r *route, why string) {
	delete(p.out.Environments, j.v.ID)
	cards := r.devices
	if placement := r.placement(nil); placement != "" {
		why = placement + "; " + why
	}
	p.take(j, r, cards)
	expected := map[string]uint64{}
	sources := map[string]contract.MemorySource{}
	for name, n := range r.need(cards) {
		expected[name] = uint64(n)
		source := r.est.CardSource
		switch {
		case name == "ram" || name == r.guestRAM:
			source = r.est.HostSource
		case r.wholeDev:
			source = contract.MemoryWhole
		case r.v.MinDeviceBytes > r.est.PeakCard:
			source = contract.MemoryMinimum
		}
		if source != "" {
			sources[name] = source
		}
	}
	p.out.Starts = append(p.out.Starts, contract.Start{Job: j.v.ID, Machine: r.m.v.ID, Variant: r.vi, Devices: cards, Whole: r.wholeDev,
		Backfill: r.backfill, Cores: r.cores, Expected: expected, MemorySources: sources, Prepare: r.prepare, Why: why})
	code, by := contract.ReasonStarting, p.soon(r.m)
	if r.prepare {
		code = contract.ReasonPreparing
		if r.est.Setup != contract.Unknown {
			by = by.Add(r.est.Setup)
		}
	}
	p.out.Reasons[j.v.ID] = p.reason(code, r.m.v.ID, &by, why)
}

// head makes j the head of r's room: its fence keeps that room until its
// earliest start, and its reason is bounded by that start.
func (p *pass) head(j *job, r *route, code string, until time.Time, known bool, g gone, detail string) *fence {
	p.readyEnvironment(j, r)
	f := r.m.fenceFor(r, until, known, g)
	r.m.fences = append(r.m.fences, f)
	p.out.Fences = append(p.out.Fences, outFences(r.m, f)...)
	if placement := r.placement(g); placement != "" {
		if detail != "" {
			detail = placement + "; " + detail
		} else {
			detail = placement
		}
	}
	p.out.Reasons[j.v.ID] = p.reason(code, r.m.v.ID, &until, detail)
	return f
}

func outFences(m *machine, f *fence) []contract.Fence {
	var out []contract.Fence
	for _, name := range sortedKeys(f.need) {
		out = append(out, contract.Fence{Machine: m.v.ID, Pool: name, Bytes: uint64(f.need[name]), Head: f.head.v.ID, Until: f.until})
	}
	return append(out, contract.Fence{Machine: m.v.ID, Pool: "cpu", Cores: f.cores, Head: f.head.v.ID, Until: f.until})
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// short names what a head waits for on its route.
func short(r *route) string {
	m := r.m
	switch {
	case m.slack("ram", nil) < r.host:
		detail := fmt.Sprintf("memory: needs %s, %s allocatable RAM", gib(r.host), gib(max(0, m.slack("ram", nil))))
		if m.slack("ram", every) > m.slack("ram", nil) {
			detail += " after commitments from running attempts"
		}
		return detail
	case m.cpu+1e-9 < r.cores:
		return fmt.Sprintf("cores: needs %.1f, %.1f free", r.cores, max(0, m.cpu))
	case r.jobSlot && m.jobSlots < 1:
		return "plain macOS job accounts are in use or awaiting cleanup"
	case slices.ContainsFunc(m.holders, func(h *holder) bool { return h.wholeHost || r.wholeHost }):
		return "exclusive use of the host"
	case r.width > 0:
		if r.m.unified {
			return "exclusive use of the " + r.v.Target.Platform + " device"
		}
		cards := "cards"
		if r.width == 1 {
			cards = "card"
		}
		return fmt.Sprintf("%d free %s %s", r.width, r.v.Target.Platform, cards)
	}
	return "the whole host"
}

// placement describes the selected shape. With a future release set, only
// attempts still present at that start count as sharing.
func (r *route) placement(g gone) string {
	if r.width > 1 {
		return fmt.Sprintf("%d %s cards sharded, %s device memory per card", r.width, r.v.Target.Platform, gib(r.card))
	}
	if r.width == 0 {
		return ""
	}
	card := "one " + r.v.Target.Platform + " card"
	if r.m.unified {
		return card + " with unified RAM"
	}
	if slices.ContainsFunc(r.m.holders, func(h *holder) bool {
		return (g == nil || !g(h)) && slices.ContainsFunc(h.devices, func(id string) bool { return slices.Contains(r.devices, id) })
	}) {
		card = "one shared " + r.v.Target.Platform + " card"
	}
	if r.wholeDev {
		card += " reserved whole"
	} else if len(r.devices) > 0 {
		card += " with " + gib(r.cardPeak(r.m.pools[r.devices[0]])) + " device memory"
	} else if r.est.CardSource != contract.MemoryCapacity {
		card += " with " + gib(r.card) + " device memory"
	}
	return card
}

func gib(b int64) string { return fmt.Sprintf("%.1f GiB", float64(b)/(1<<30)) }

// makeRoom prefers a fitting route with credible stops already in progress.
// Once a route must go around a stopped holder, it orders one alternate at
// a time. Every stop and every claim uses the same fit calculation.
func (p *pass) makeRoom(j *job, open, wait []*route) bool {
	onlyOne := p.machinesFor(j) == 1
	type option struct {
		r       *route
		victims []*holder
		causes  map[*holder]contract.StopCause
		claimed map[*holder]bool
		until   time.Time
		cost    time.Duration
	}
	var best *option
	alternate := j.v.HadReleaseClaim || j.v.AlternateYield != nil
	pending := func(h *holder) bool { return h.releasing(j) }
	admit := func(r *route, g gone) bool {
		f, _ := p.refusingFence(r, r.startOr(p.soon(r.m)), g)
		return f == nil
	}
	for _, candidate := range open {
		if candidate.startable() {
			continue
		}
		r := *candidate
		var cands []*holder
		causes := map[*holder]contract.StopCause{}
		for _, h := range r.m.holders {
			if c, ok := p.cause(j, h, onlyOne); ok {
				cands = append(cands, h)
				causes[h] = c
			}
		}
		cands = stopOrder(cands)
		rp, ok := r.m.planRelease(&r, pending, cands, admit)
		if !alternate && (!ok || len(rp.victims) > 0) &&
			slices.ContainsFunc(r.m.holders, func(h *holder) bool {
				return !pending(h) && h.stopping && h.a != nil && !h.a.ReleaseBy.IsZero() && !h.a.Inactive
			}) {
			firstWindow := func(h *holder) bool {
				return pending(h) || h.stopping && h.a != nil && !h.a.ReleaseBy.IsZero() && !h.a.Inactive
			}
			if old, fits := r.m.planRelease(&r, firstWindow, cands, admit); fits && (!ok || len(old.victims) < len(rp.victims)) {
				alternate = true
			}
		}
		if !ok {
			continue
		}
		r.devices = rp.cards
		o := &option{r: &r, victims: rp.victims, causes: causes, claimed: rp.claimed, until: rp.until}
		immediate := len(rp.victims) > 0
		for _, h := range rp.victims {
			o.cost += p.moveCost(h)
			immediate = immediate && h.backfill
		}
		if !preemptsLower(j.v.Class) && len(rp.victims) > 0 && !immediate && !p.worthMoving(j, wait, o.cost) {
			continue
		}
		if best == nil || cmp.Or(cmp.Compare(o.cost, best.cost), o.until.Compare(best.until), p.tie(o.r, best.r)) < 0 {
			best = o
		}
	}
	if best == nil {
		return false
	}

	r := best.r
	victims := best.victims
	inFlight := p.pendingAlternate(j)
	switch {
	case !inFlight.IsZero():
		victims = nil
	case alternate && len(victims) > 1:
		victims = victims[:1]
	}
	for _, h := range victims {
		p.stop(h, best.causes[h], j.v.ID, alternate)
	}
	// The selected set can include additional holders that will be asked
	// to yield after the current alternate settles. Their cards, and any
	// partial releases, stay available to this waiter in the meantime.
	if r.width > 0 {
		r.cands = slices.DeleteFunc(slices.Clone(r.cands), func(d *device) bool {
			return !slices.Contains(r.devices, d.d.ID)
		})
	}
	claimed := func(h *holder) bool { return best.claimed[h] }
	var until time.Time
	if len(victims) < len(best.victims) {
		until = inFlight
	}
	for _, h := range r.m.holders {
		if h.stopping && claimed(h) && h.ends {
			until = later(until, h.end)
		}
	}
	f := p.head(j, r, contract.ReasonReleasing, until, false, claimed, "")
	f.releaseClaim, f.realBlocker = true, false
	claim := contract.ReleaseClaim{Devices: r.devices}
	for _, h := range r.m.holders {
		if claimed(h) {
			claim.Holders = append(claim.Holders, h.a.Ref)
		}
	}
	p.out.ReleaseClaims[j.v.ID] = claim
	return true
}

func (p *pass) pendingAlternate(j *job) time.Time {
	if j.v.AlternateYield != nil {
		for _, m := range p.machines {
			for _, h := range m.holders {
				if h.a != nil && h.a.Ref == *j.v.AlternateYield && p.now.Before(h.a.ReleaseBy) {
					return h.a.ReleaseBy
				}
			}
		}
	}
	return time.Time{}
}

func (p *pass) waitingForStop(r *route) bool {
	withoutStops := func(h *holder) bool {
		return !h.stopping && h.ends && !h.end.After(r.start) || p.reclaimable(r, h)
	}
	_, fits := r.m.fit(r, withoutStops)
	return !fits
}

// worthMoving: a move must cost less than waiting. Production never waits
// for lower tiers (MY-56); everything else moves running work only after it
// has waited at least the move's cost and when no route opens sooner.
func (p *pass) worthMoving(j *job, wait []*route, cost time.Duration) bool {
	if p.now.Sub(j.v.Queued) < cost {
		return false
	}
	for _, r := range wait {
		if r.fence == nil && r.known && r.start.Sub(p.now) <= cost {
			return false
		}
	}
	return true
}

// machinesFor counts the machines that don't rule a job out.
func (p *pass) machinesFor(j *job) int {
	n := 0
	for _, m := range p.machines {
		for vi := range j.v.Variants {
			if ruleOut(j.v, &j.v.Variants[vi], m) == "" {
				n++
				break
			}
		}
	}
	return n
}

// preemptsLower reports classes whose tier immediately makes room over lower
// tiers without waiting for worthMoving (MY-56 production, MY-76 interactive).
func preemptsLower(class string) bool {
	return class == "production" || class == "interactive"
}

// cause says whether a running attempt may be stopped for j, and why.
// Production yields only to production, and interactive yields only to higher
// rank. Preemptive tiers and reclaimable backfill can make room immediately.
// The repeat-stop guard gives displaced jobs time to recoup their move cost.
func (p *pass) cause(j *job, h *holder, onlyOne bool) (contract.StopCause, bool) {
	if h.stopping || h.a == nil || h.job == nil {
		return "", false
	}
	if h.a.Class == "production" && j.v.Class != "production" || p.guarded(h) {
		return "", false
	}
	hr, jr := h.job.rank, j.rank
	if h.a.Class == "interactive" && jr.compare(hr) >= 0 {
		return "", false
	}
	switch {
	case preemptsLower(j.v.Class) && h.a.Class != j.v.Class && hr.tier > jr.tier:
		return contract.StopPreempt, true
	case h.backfill && jr.compare(hr) < 0:
		return contract.StopRank, true
	case h.a.Resumable && below(hr, jr):
		return contract.StopRank, true
	case onlyOne && hr.tier >= jr.tier && (h.a.Resumable && !h.a.LastSave.IsZero() || h.job.v.Preemptible) && p.elsewhere(h):
		return contract.StopYield, true
	}
	return "", false
}

// guarded is the one guard: after two planned stops a job runs at least its
// measured move cost before another priority stop.
func (p *pass) guarded(h *holder) bool {
	return h.job.v.PlannedStops >= 2 && p.now.Sub(h.a.StartedAt) < p.moveCost(h)
}

// routeMoveCost is the save plus cheapest known setup elsewhere for a route
// considering movable backfill.
func (p *pass) routeMoveCost(r *route) time.Duration {
	save := p.saveTime(r.j.v, r.m.v.ID)
	if save == contract.Unknown {
		save = firstSave
	}
	setup := time.Duration(math.MaxInt64)
	for k, e := range r.j.v.Estimates {
		if k.Machine != r.m.v.ID && e.Setup != contract.Unknown {
			setup = min(setup, e.Setup)
		}
	}
	if setup == math.MaxInt64 {
		setup = 0
	}
	return save + setup
}

// moveCost is the measured save plus the cheapest known setup elsewhere.
func (p *pass) moveCost(h *holder) time.Duration {
	if h.job == nil || h.a == nil {
		return firstSave
	}
	save := p.saveTime(h.job.v, h.a.Machine)
	if save == contract.Unknown {
		save = firstSave
	}
	setup := time.Duration(math.MaxInt64)
	for k, e := range h.job.v.Estimates {
		if k.Machine != h.a.Machine && e.Setup != contract.Unknown {
			setup = min(setup, e.Setup)
		}
	}
	if setup == math.MaxInt64 {
		setup = 0
	}
	return save + setup
}

// elsewhere reports that a running job could run on another machine.
func (p *pass) elsewhere(h *holder) bool {
	for _, m := range p.machines {
		if m.v.ID == h.a.Machine || m.block != nil {
			continue
		}
		for vi := range h.job.v.Variants {
			if ruleOut(h.job.v, &h.job.v.Variants[vi], m) == "" {
				return true
			}
		}
	}
	return false
}

// stopOrder is memory v2's: the lowest tier first, then attempts over
// their E (largest overshoot first), movable backfill before regular work,
// resumable before non-resumable, then the newest.
func stopOrder(hs []*holder) []*holder {
	out := slices.Clone(hs)
	slices.SortStableFunc(out, func(a, b *holder) int {
		return cmp.Or(cmp.Compare(b.tier, a.tier), cmp.Compare(b.over, a.over), compareBool(!a.backfill, !b.backfill),
			compareBool(!a.a.Resumable, !b.a.Resumable),
			b.a.StartedAt.Compare(a.a.StartedAt), compareStrings(a.a.Ref.Job, b.a.Ref.Job))
	})
	return out
}

// stop orders a move and fixes this pass's forecast from the same
// delivery, shutdown and release-report windows the queue commits.
func (p *pass) stop(h *holder, cause contract.StopCause, forJob string, alternate bool) {
	h.stopping = true
	grace := contract.StopGrace(h.a.Resumable, 0, p.allowance(h.a.Machine))
	if h.job != nil {
		grace = p.grace(h.job.v, h.a.Machine)
	}
	p.forecastStop(h, grace)
	p.out.Stops = append(p.out.Stops, contract.Stop{Ref: h.a.Ref, Cause: cause, Save: h.a.Resumable, Grace: grace, For: forJob, Alternate: alternate})
}

func (p *pass) forecastStop(h *holder, grace time.Duration) {
	m := p.byID[h.a.Machine]
	h.stopping = true
	h.end, h.ends = p.now.Add(grace+2*m.v.Allowance), true
	m.sortHolders()
}

// stopForMemory moves one started attempt at the RAM reserve when the
// host can no longer cover its commitments or an attempt exceeded its E.
func (p *pass) stopForMemory() {
	for _, m := range p.machines {
		if !m.atReserve || m.released || m.v.AwaitingRAM || m.memoryUnavailable() {
			continue
		}
		deficit := m.slack("ram", nil) < 0
		var on []*holder
		for _, h := range m.holders {
			if h.stopping {
				on = nil
				break
			}
			if h.a != nil && !h.a.Launching && (deficit || h.over > 0) {
				on = append(on, h)
			}
		}
		if len(on) > 0 {
			p.stop(stopOrder(on)[0], contract.StopMemory, "", false)
		}
	}
}
