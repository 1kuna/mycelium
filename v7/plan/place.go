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
	only := onlyCapableMachine(routes)
	routes = preferIsolatedRoutes(routes)
	open := gateShared(routes)
	var cold []*route
	for _, r := range routes {
		if r.missing != nil && r.allowsPreparation() {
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
	if limit := p.limit(j); limit != "" {
		if p.s.ProtectOpenings {
			p.saveOpening(j, open)
		}
		p.out.Reasons[id] = p.reason(contract.ReasonProjectLimit, "", nil, limit)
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
			if j.v.Opening == nil && p.worthWaiting(j, b, f) {
				p.head(j, b, contract.ReasonFasterElsewhere, b.start, true, p.releasedBy(b, b.start), "waiting is expected to finish sooner")
				p.adviseEarlierGPU(b, open)
				return
			}
			b, why = f, fwhy
		}
		p.start(j, b, why)
		return
	}
	if p.makeRoom(j, routes, wait, only) {
		return
	}
	if j.v.Replica && preparing != nil && preparing.fits && preparing.fence == nil && p.canChoosePreparation(preparing) {
		p.waitForEnvironment(j, preparing)
		return
	}
	// A nearest reason describes one wait. Every otherwise viable peer
	// may have the idle cache that can clear it.
	if !p.s.LegacyDisk && (preparing == nil || !slices.Contains(p.out.PrewarmJobs[preparing.m.v.ID], id)) {
		for _, r := range routes {
			if r.diskBlocked || r.missing != nil && r.m.v.Prewarm && r.allowsPreparation() && p.preparationDiskBlocked(r) {
				p.reclaim(r)
			}
		}
	}
	if len(wait) > 0 {
		if p.s.ProtectOpenings && p.saveOpening(j, wait) {
			return
		}
		b, _ := p.best(wait)
		if p.s.ProtectOpenings || j.v.Replica && !p.replicaOpening(b) {
			by := p.soon(b.m)
			reason := p.reason(contract.ReasonWaitingForRoom, b.m.v.ID, &by, short(b))
			reason.Next = "Mycelium rechecks capacity while other work can use the remaining room"
			p.out.Reasons[id] = reason
			return
		}
		until, g := b.start, p.releasedBy(b, b.start)
		if !b.known {
			until, g = p.soon(b.m), p.awaited(b)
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
			if p.s.LegacyDisk && r.diskBlocked {
				p.reclaim(r)
			}
			break
		}
	}
}

func (p *pass) limit(j *job) string {
	if limit, ok := p.s.Policy.Limits[j.v.Project]; ok && p.running[j.v.Project] >= limit {
		return fmt.Sprintf("%d running", limit)
	}
	if limit := j.v.GroupLimit; limit > 0 && p.group[j.v.Group] >= limit {
		return fmt.Sprintf("fan-out max_concurrency %d", limit)
	}
	return ""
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
	h := p.take(r, cards)
	expected := map[string]uint64{}
	sources := map[string]contract.MemorySource{}
	var peaks map[string]uint64
	for name, n := range h.commit {
		expected[name] = uint64(n)
		source := r.est.CardSource
		switch {
		case name == "ram" || name == r.guestRAM:
			source = r.est.HostSource
		case r.wholeDev:
			source = contract.MemoryWhole
			if peaks == nil {
				peaks = map[string]uint64{}
			}
			peaks[name] = uint64(r.cardPeak(r.m.pools[name]))
		case r.v.MinDeviceBytes > r.est.PeakCard:
			source = contract.MemoryMinimum
		}
		if source != "" {
			sources[name] = source
		}
	}
	p.out.Starts = append(p.out.Starts, contract.Start{AfterOpenings: p.precedingOpenings(), Job: j.v.ID, Machine: r.m.v.ID, Variant: r.vi, Devices: cards, Whole: r.wholeDev,
		AfterPrewarm: r.m.preparationKey, Backfill: r.backfill, Cores: r.cores, Expected: expected, MemorySources: sources, WholePeaks: peaks, Prepare: r.prepare, Why: why})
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
func (p *pass) head(j *job, r *route, code string, until time.Time, known bool, g gone, detail string) {
	p.readyEnvironment(j, r)
	p.fenceRoom(r, until, known, g)
	if placement := r.placement(g); placement != "" {
		if detail != "" {
			detail = placement + "; " + detail
		} else {
			detail = placement
		}
	}
	p.out.Reasons[j.v.ID] = p.reason(code, r.m.v.ID, &until, detail)
}

// Wait at most one first-save window for a natural opening. A forecast
// based on a launch that hasn't started would slide forward on every pass.
// Ordered stops have their own fixed release deadline in makeRoom.
func (p *pass) replicaOpening(r *route) bool {
	if !r.known || r.start.After(p.now.Add(firstSave)) {
		return false
	}
	ended := endedBy(r.start)
	_, fits := r.m.fit(r, func(h *holder) bool {
		return h.a != nil && !h.a.Launching && !h.a.StartedAt.IsZero() && ended(h)
	})
	return fits
}

func (p *pass) fenceRoom(r *route, until time.Time, known bool, g gone) {
	f := r.m.fenceFor(r, until, known, g)
	p.installFence(f)
	p.out.Fences = append(p.out.Fences, outFences(r.m, f)...)
}

func (p *pass) installFence(f *fence) {
	r := f.r
	if r.j.v.Replica && r.missing != nil {
		// Each preparing copy needs its own opening now. Forecast fences
		// alone can promise the same card to several successive waiters.
		p.hold(r, r.devices, &holder{})
		return
	}
	r.m.fences = append(r.m.fences, f)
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
		return cmp.Or(m.v.DarwinCleanupDetail(), "plain macOS job accounts are in use")
	case r.guestRAM != "" && (m.pools[r.guestRAM] == nil || m.slack(r.guestRAM, nil) < r.host):
		return fmt.Sprintf("guest memory: needs %s, %s free", gib(r.host), gib(max(0, m.slack(r.guestRAM, nil))))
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

// makeRoom moves running work through the one move path (spec §2.4 item 7):
// production releases lower-tier attempts on one chosen host when releasing
// them would make it fit (memory v2 R2); higher-ranked work moves resumable
// lower-ranked work; and portable work leaves the one machine that can run
// a waiting job (MY-18, MY-26). It prefers the host whose release costs
// least, and counts attempts still within their release forecast as room on its way.
func (p *pass) makeRoom(j *job, routes, wait []*route, only *machine) bool {
	type option struct {
		r       *route
		victims []*holder
		causes  []contract.StopCause
		cost    time.Duration
	}
	var best *option
	pending := (*holder).releasing
	admitting := p.s.AdmitReplicas != "" && j.v.Group == p.s.AdmitReplicas
	if admitting {
		// Other stops can be overdue or already owed to another set.
		pending = func(h *holder) bool { return h.forAdmission && h.releasing() }
	}
	var on *machine
	var cands []*holder
	var causes []contract.StopCause
	for _, r := range wait {
		// Variants on a machine share the same prospective victims.
		if on != r.m {
			on, cands, causes = r.m, nil, nil
			for _, h := range on.holders {
				if c, ok := p.cause(j, h, on == only); ok && (!admitting || c == contract.StopPreempt) {
					cands, causes = append(cands, h), append(causes, c)
				}
			}
		}
		var victims []*holder
		var ok bool
		if len(cands) == 0 {
			_, ok = r.m.fit(r, pending)
		} else {
			victims, ok = r.m.release(r, pending, stopOrder(cands))
		}
		if !ok {
			continue
		}
		o := &option{r: r, victims: victims}
		for _, h := range victims {
			o.causes = append(o.causes, causes[slices.Index(cands, h)])
			o.cost += p.moveCost(h.job.v, h.a.Machine)
		}
		if !preemptsLower(j.v.Class) && slices.ContainsFunc(o.victims, func(h *holder) bool { return !h.backfill }) && !p.worthMoving(j, wait, o.cost) {
			continue
		}
		if best == nil || o.cost < best.cost || o.cost == best.cost && p.tie(o.r, best.r) < 0 {
			best = o
		}
	}
	if best == nil {
		return false
	}
	replacing := len(best.victims) > 0 && j.v.Class == "production" &&
		(!j.v.ReplacementUntil.IsZero() || slices.ContainsFunc(routes, overdueRoute))
	if replacing && len(best.victims) > 1 {
		best.victims = best.victims[:1]
	}
	for i, h := range best.victims {
		p.stop(h, best.causes[i], j.v.ID, replacing)
		h.forAdmission = admitting
	}
	r := best.r
	cards, fits := r.m.fit(r, pending)
	if !fits {
		return false // the rest of this route still needs room
	}
	r.devices = cards
	var by time.Time
	for _, h := range r.m.holders {
		if !h.releasing() {
			continue
		}
		forecast := h.releaseBy
		if forecast.IsZero() {
			forecast = p.soon(r.m)
			if h.job != nil {
				forecast = p.releaseBy(h.a, h.job.v, r.m.v.Allowance)
			}
		}
		by = maxTime(by, forecast)
	}
	if admitting {
		// A forecast fence can be shared by successive waiters. Here every
		// copy must fit concurrently. Charge its cards, RAM, cores and limits
		// in this preview only. Actual starts still require measured release.
		h := &holder{}
		p.hold(r, cards, h)
		p.trackStart(r, h)
		p.out.Reasons[j.v.ID] = p.reason(contract.ReasonReleasing, r.m.v.ID, &by, "")
	} else {
		p.head(j, r, contract.ReasonReleasing, by, false, pending, "")
	}
	return true
}

// overdueRoute identifies a replacement even while the original host is
// short on RAM. Admission and reclaim still require measured fit on the
// selected route.
func overdueRoute(r *route) bool {
	m := r.m
	if !m.overdueStops || r.ruled != "" || r.fence != nil || r.missing != nil || !r.diskFits() ||
		r.block != nil && r.block.Code != contract.ReasonWaitingForRoom {
		return false
	}
	if m.block != nil && m.block.Code != contract.ReasonWaitingForRoom {
		return false
	}
	g := func(h *holder) bool {
		return h.releasing() || h.stopOverdue && !h.unconfirmedCustody()
	}
	if m.block != nil || m.slack("ram", g) < r.host {
		live := 0
		for _, d := range r.cands {
			if d.off == "" && (d.pool != nil || d.d.Unified) {
				live++
			}
		}
		if live < r.width {
			return false
		}
		return m.fitsAfterHostRAM(r, g) && m.hasCards(r, g)
	}
	_, ok := m.fit(r, g)
	return ok
}

// worthMoving: a move must cost less than waiting. Production never waits
// for lower tiers (MY-56); everything else moves running work only after it
// has waited at least the move's cost and when no route opens sooner.
func (p *pass) worthMoving(j *job, wait []*route, cost time.Duration) bool {
	if p.now.Sub(j.v.Queued) < cost {
		return false
	}
	for _, r := range wait {
		if r.known && r.start.Sub(p.now) <= cost {
			return false
		}
	}
	return true
}

// A scarce machine is the only one that can fit the job's requirements.
// Temporary holds and recipe preferences do not make a machine unique.
func onlyCapableMachine(routes []*route) *machine {
	var only *machine
	for _, r := range routes {
		if r.ruled != "" {
			continue
		}
		if only != nil && only != r.m {
			return nil
		}
		only = r.m
	}
	return only
}

// Only the displaced job owes room to the waiter. Keep their ordinary
// rank everywhere else and let them share the machine if both fit.
func (p *pass) yieldFence(waiter *job) *fence {
	if waiter == nil || waiter.v.State != contract.StateQueued || waiter.v.Running != nil || waiter.started != nil ||
		!waiter.v.Ready || waiter.v.Reason != nil || p.limit(waiter) != "" {
		return nil
	}
	options := p.placementRoutes(waiter)
	only := onlyCapableMachine(options)
	for _, next := range options {
		if next.m != only || !next.open() || next.missing != nil || next.fence != nil {
			continue
		}
		// Other holders from the same move can still be releasing.
		if !only.fitsHost(next, (*holder).releasing) || !only.hasCards(next, (*holder).releasing) {
			continue
		}
		return only.fenceFor(next, p.now, false, (*holder).releasing)
	}
	return nil
}

// preemptsLower reports classes whose tier immediately makes room over lower
// tiers without waiting for worthMoving (MY-56 production, MY-76 interactive).
func preemptsLower(class string) bool {
	return class == "production" || class == "interactive"
}

// Interactive work can restart a batch only with its permission. Legacy
// engine sets require a checkpoint even when the batch permits a restart.
func permitsRestart(waiter, batch *contract.JobView) bool {
	return batch.Preemptible && (!waiter.Replica || waiter.ReplicaDrain > 0)
}

// cause says whether a running attempt may be stopped for j, and why.
// Production yields only to production, and interactive yields only to higher
// rank. Preemptive tiers and reclaimable backfill can make room immediately.
// The repeat-stop guard gives displaced jobs time to recoup their move cost.
func (p *pass) cause(j *job, h *holder, onlyOne bool) (contract.StopCause, bool) {
	if h.stopping || h.a == nil || h.job == nil || p.now.Before(j.v.ReplacementUntil) {
		return "", false
	}
	if j.v.Class == "interactive" && !h.a.Resumable && !permitsRestart(j.v, h.job.v) {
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
	return h.job.v.PlannedStops >= 2 && p.now.Sub(h.a.StartedAt) < p.moveCost(h.job.v, h.a.Machine)
}

// Backfill, displacement and the repeat-stop guard all use the same cost:
// the save on this machine plus the cheapest known setup elsewhere.
func (p *pass) moveCost(j *contract.JobView, machine string) time.Duration {
	save := p.saveTime(j, machine)
	if save == contract.Unknown {
		save = firstSave
	}
	setup := contract.Unknown
	for k, e := range j.Estimates {
		if k.Machine != machine {
			setup = min(setup, e.Setup)
		}
	}
	if setup == contract.Unknown {
		return save
	}
	return save + setup
}

// A peer can be occupied, but the displaced job must fit there once room
// frees. Use the same estimates, devices and blockers as queued work.
func (p *pass) elsewhere(h *holder) bool {
	j := h.job
	for _, m := range p.machines {
		if m.v.ID == h.a.Machine || m.block != nil {
			continue
		}
		for vi := range j.v.Variants {
			r := p.eligibleRoute(j, vi, m, &j.v.Variants[vi], p.estimate(j, vi, m))
			if !r.open() {
				continue
			}
			if _, ok := m.fit(r, p.releasable(r)); ok {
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

// stop sends an attempt down the move path.
func (p *pass) stop(h *holder, cause contract.StopCause, forJob string, replacement bool) {
	h.stopping = true
	var jv *contract.JobView
	if h.job != nil {
		jv = h.job.v
	}
	grace := p.grace(h.a, jv)
	if cause == contract.StopMemory && !h.a.Resumable {
		grace = 0
	}
	h.releaseBy = p.now.Add(grace + p.allowance(h.a.Machine))
	p.out.Stops = append(p.out.Stops, contract.Stop{Ref: h.a.Ref, Cause: cause, Save: h.a.Resumable,
		Grace: grace, For: forJob, Replacement: replacement})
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
