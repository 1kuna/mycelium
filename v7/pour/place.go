package pour

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// serverTries is how long a machine may find no GPU server before that counts:
// work goes elsewhere or, where it can't, other work is stopped once. Its
// worker tries at least every ten seconds, and on a real machine without one
// free block of RAM the longest wait was twenty.
const serverTries = time.Minute

// claim is room a waiting job will take on one machine once enough of the
// work there has gone. Others may use it only if they are out by the time it
// was first due, so work that runs over cannot let more work in behind it.
type claim struct {
	j    *job
	r    *route
	devs []string
	at   time.Time // when the room is expected now
	due  time.Time // when it was first expected
	soon bool      // it is being cleared now, and may be free any moment
	here bool      // a build's RAM, all of it free already: nothing has to go first
}

// place finds room for one job: on the best machine that has some, else by
// clearing some, else by gathering it.
func (p *pass) place(j *job) {
	v := j.v
	j.placed, j.hope = true, contract.Unknown
	switch {
	case v.Reason != nil:
		p.out.Reasons[v.ID] = *v.Reason
		return
	case !v.Ready:
		at := p.now.Add(p.typical.beat)
		if u := p.jobs[v.Upstream]; u != nil && u.on != nil {
			at = later(at, u.on.end)
		}
		p.out.Reasons[v.ID] = p.reason(contract.ReasonUpstream, "", &at, v.Upstream)
		if p.next(v) && v.Reason == nil && p.limit(v) == "" {
			// Its turn comes in a moment. Nothing behind it takes the room first.
			if c := p.best(slices.DeleteFunc(p.roomy(j), worse), nil); c.r != nil {
				h := c.r.m.add(c.r, c.devs, p.now.Add(c.r.ready))
				h.end, h.sure = p.endOf(h), p.hardEnd(h)
				p.count(v, 1)
			}
		}
		return
	}
	if limit := p.limit(v); limit != "" {
		p.out.Reasons[v.ID] = p.reason(contract.ReasonProjectLimit, "", nil, limit)
		return
	}
	shape := p.shape(j)
	if s, ok := p.stuck[shape]; ok {
		p.out.Reasons[v.ID], j.aim = s.why, s.j.aim
		if s.why.Code == contract.ReasonBehindHigher && s.why.Detail == productionWait {
			p.out.Reasons[v.ID] = p.productionReason(v, s.why.Machine)
		}
		p.prepareToo(j, s.j)
		if s.r != nil {
			j.hope = s.opens.Sub(p.now) + s.r.m.queued[s.r.width > 0] + s.r.ready + s.r.run
			s.r.queue()
		}
		return
	}
	routes := slices.DeleteFunc(p.roomy(j), worse)
	best := p.best(routes, nil)
	// Work that outranks everything also asks what it would get by making
	// room, and takes that when it is clearly sooner.
	if !v.Spare && (best.r == nil || urgent(j)) {
		if p.clear(j, routes, best) {
			return
		}
	}
	if best.r == nil {
		best = p.probeRAM(routes)
	}
	if best.r != nil {
		c := p.sooner(j, routes, best)
		if c == nil {
			p.begin(j, best)
			return
		}
		at := later(c.at, p.soon(c.r.m))
		p.out.Reasons[v.ID], j.aim = p.reason(contract.ReasonFasterElsewhere, c.r.m.v.ID, &at, c.r.why()), aim{c.r, c.devs, c.at}
		if best.r.last() && !c.r.last() {
			x := p.waitsForRoom(c.r, &at)
			if best.r.m.v.AgentHost {
				x.Detail += "; keeping the agent host " + best.r.m.v.ID + " free because this machine opens soon"
			} else {
				x.Detail += "; someone works on " + best.r.m.v.ID + ", so it is the last choice"
			}
			p.out.Reasons[v.ID] = x
		}
		c.r.queue()
		if len(c.r.m.claims) == 0 {
			c.due = c.at
			p.claim(c)
		}
		return
	}
	why, c := p.gather(j, routes)
	if o := v.Opening; o != nil && p.out.Openings[v.ID] == nil {
		// Keep the turn, never the old capacity.
		if m := p.byID[o.Machine]; m != nil && !m.v.Lost && m.refresh {
			p.keep(v.ID, o)
			if why.Machine == o.Machine && why.Code == m.block.Code && m.v.Fresh && !m.v.Silent {
				why.Detail = "keeping this job's place while the worker refreshes its readings"
			}
		}
	}
	p.out.Reasons[v.ID] = why
	s := stuck{j: j, why: why}
	if c != nil {
		s.r, s.opens = c.r, c.at
		j.hope = c.at.Sub(p.now) + c.r.m.queued[c.r.width > 0] + c.r.ready + c.r.run
		c.r.queue()
	}
	p.stuck[shape] = s
}

// roomy asks for the size j is said to need wherever some machine could hold
// it, even if j has to wait for that room.
func (p *pass) roomy(j *job) []*route {
	routes := p.routes(j)
	hold := func(now bool) bool {
		return slices.ContainsFunc(routes, func(r *route) bool { return r.never == "" && !r.trial && r.holds && !(now && (r.squeezed || r.short)) })
	}
	// Where only an owner's own programs stand in the way, nobody can say when
	// they leave. The job waits for that as long as it would run, and no more;
	// urgent work does not wait for it.
	if !hold(false) || !hold(true) && (urgent(j) || p.now.Sub(j.v.Queued) > p.lasts(j)) {
		return routes
	}
	routes = slices.DeleteFunc(routes, func(r *route) bool { return r.squeezed && !r.holds })
	for i, r := range routes {
		if r.squeezed {
			full := *r
			full.ram, full.card, full.squeezed = r.stated[0], r.stated[1], false
			routes[i] = &full
		}
	}
	return routes
}

// long says whether j's wait costs more than a failed try would: it has
// waited, or still will, for longer than it runs.
func (p *pass) long(j *job) bool {
	run := p.lasts(j)
	return p.now.Sub(j.v.Queued) > run || j.hope != contract.Unknown && j.hope-run > run
}

// makeDo starts waiting work in a form that is slower than its own, or after
// a long wait in less room than it is said to need, where that still beats
// the wait. It comes after everything of the same tier that runs as written,
// so making do never keeps a machine from work made for it.
func (p *pass) makeDo(tier []*job) {
	tried := map[string]bool{}
	for _, j := range tier {
		if j.start != nil || !j.placed || !j.v.Ready || j.v.Reason != nil || p.limit(j.v) != "" || tried[p.shape(j)] || p.out.Reasons[j.v.ID].Code == contract.ReasonReleasing {
			continue
		}
		long := p.long(j)
		routes := p.routes(j)
		if long {
			for i, r := range routes {
				routes[i] = r.checkoutInRoom()
			}
		}
		c := p.best(slices.DeleteFunc(routes, func(r *route) bool { return !r.worse && !r.squeezed || r.squeezed && !long }), nil)
		if c.r == nil {
			tried[p.shape(j)] = true
			continue
		}
		if c.finish >= j.hope {
			continue
		}
		for _, m := range p.machines {
			m.claims = slices.DeleteFunc(m.claims, func(c *claim) bool { return c.j == j })
		}
		delete(p.out.Openings, j.v.ID)
		p.begin(j, c)
	}
}

// stuck is why no job of one shape finds room, and the machine it waits for.
type stuck struct {
	j     *job
	why   contract.Reason
	r     *route
	opens time.Time
}

// sooner is the machine j does better to wait for than to start now: it
// would finish there clearly sooner, even behind the work already waiting.
// Work that can carry on elsewhere starts now and moves later. A machine that
// someone works on is the last choice: j leaves it alone if another starts it
// about as soon, counted from when it queued, so that it waits only once.
func (p *pass) sooner(j *job, routes []*route, now choice) *claim {
	if urgent(j) {
		return nil
	}
	if now.r.last() {
		budget := p.bearable(now.r)
		left := budget - p.now.Sub(j.v.Queued)
		// Honor an opening already promised nearby, even after a long queue.
		// Its original due time keeps a slipping forecast from renewing the wait.
		if o := j.v.Opening; now.r.m.v.AgentHost && o != nil && o.Machine != now.r.m.v.ID && o.By.After(p.now) {
			left = max(left, min(budget, o.By.Sub(p.now)))
		}
		if c := p.instead(j, routes, now.r.ready+left); c != nil {
			return c
		}
	}
	if j.v.Resumable {
		return nil
	}
	var best *claim
	soonest := now.finish - min(now.r.spread, now.finish/2)
	for _, r := range routes {
		if !r.open() || !r.known || r.last() && !now.r.last() {
			continue
		}
		at, devs, ok := p.opening(r, true)
		if !ok {
			continue
		}
		at = at.Add(r.m.queued[r.width > 0])
		if f := at.Sub(p.now) + r.finish(devs, by(at)) + r.spread; f < soonest {
			soonest, best = f, &claim{j: j, r: r, devs: devs, at: at}
		}
	}
	return best
}

// queue counts r's job among the work waiting for its machine: the time it
// will take, by the share of the machine it takes.
func (r *route) queue() {
	m, share := r.m, 1.0
	switch {
	case r.host:
	case r.width > 0:
		n, size := 0, int64(0)
		for _, c := range m.cards {
			if c.d.Platform == r.cards[0].d.Platform {
				n, size = n+1, max(size, clamp(c.d.MemoryBytes))
			}
		}
		share = float64(r.width) / float64(max(1, n))
		if !r.whole && !r.rest && size > 0 {
			share *= float64(r.card) / float64(size)
		}
	default:
		share = r.cores / max(1, m.cores)
	}
	if ram := m.pools["ram"]; ram != nil && ram.Cap > 0 {
		share = max(share, float64(r.ram)/float64(ram.Cap))
	}
	m.queued[r.width > 0] += time.Duration(min(1, share) * float64(min(r.ready+r.run, contract.Unknown/1e6)))
}

// shape is the same for jobs that would meet the same obstacles.
func (p *pass) shape(j *job) string {
	if j.look == "" {
		j.look = j.shaped()
		if p.yieldsToProduction(j.v) {
			j.look = "yield|" + j.look
		}
	}
	return j.look
}

func (j *job) shaped() string {
	v := j.v
	if len(v.Inputs) > 0 || v.PlacementCost != nil || v.Opening != nil || len(v.Refusals) > 0 || v.CarryTo != "" || v.CutOff || v.ResumeTargets != nil || len(v.FormSaves) > 0 || v.Frozen || v.NoGuest != "" ||
		v.Running != nil || v.Replica || v.ResidentStage || v.VerifiedOnly || v.NoGPUServer || v.Recheck || v.Extension != "" {
		return v.ID
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%d|%s|%s|%s|%s|%s|%s|%s|%t|%v|%v|%v|%t|%t|%t|%v|%v|%d|%t|%d|%t|%t|%q", j.tier, v.Class, v.Project, v.Group, v.Work, v.MemoryWork, v.PinHost, v.PinDevice,
		v.Allowed == nil, v.Allowed, v.Excluded, v.Closed, // nil allows any machine, and empty none
		v.Ephemeral, v.Resumable, v.Preemptible, v.WallTime, v.PrivateDisk, v.RAMLimit, v.RAMProbeTried, v.RAMProbeFloor,
		v.SourceInParts, v.ParityKinds == nil, v.ParityKinds)
	for i := range v.Variants {
		x := &v.Variants[i]
		fmt.Fprintf(&b, "|%s,%d,%d,%d,%d,%d,%d,%t,%t,%t,%t,%q,%s", contract.VariantKey(*x), x.CPUCores, x.MinCPUCores,
			x.FirstRunHost, x.FirstRunDevice, x.MinHostBytes, x.MinDeviceBytes, x.Exclusive, x.Shardable, x.PlatformConflict, x.Network, x.Tools, x.Isolation)
	}
	return b.String()
}

func urgent(j *job) bool {
	return !j.v.Spare && (j.v.Class == "production" || j.v.Class == "interactive")
}

// lent says whether h only borrows room that j is gathering.
func (j *job) lent(h *hold) bool {
	return h.a != nil && j.v.Opening != nil && j.v.Opening.Machine == h.a.Machine && h.owes(j)
}

// owes says whether h gives its room back when j wants it. Among work of one
// tier only a job that was gathering there before h started lent it that room.
// Another would stop it for work that is worth no more.
func (h *hold) owes(j *job) bool {
	if !h.back || h.j == nil || compareRank(j, h.j) >= 0 {
		return false
	}
	o := j.v.Opening
	return j.tier < h.tier || h.a == nil || o != nil && o.Machine == h.a.Machine && !o.Since.After(h.a.StartedAt)
}

// atOnce says whether h's work gives way to j whatever it loses. Urgent work
// starts as soon as it can, and low work whose progress can be kept makes way
// for anything, as does low work submitted for idle time only. Other low work
// that would start over is weighed like any other: near its end, waiting for
// it costs less than doing it again.
func (p *pass) atOnce(j *job, h *hold) bool {
	switch {
	case urgent(j) || h.a != nil && h.a.Trial || j.lent(h): // the trial's own job may have finished and gone
		return true
	case h.a == nil || h.j == nil || j.tier >= h.tier || j.v.Spare:
		return false
	}
	return j.v.Priority == "urgent" || h.j.v.Priority == "low" && (h.j.v.Spare || p.keeps(h))
}

func (p *pass) limit(v *contract.JobView) string {
	if n, ok := p.s.Policy.Limits[v.Project]; ok && p.running[v.Project] >= n {
		return fmt.Sprintf("%d running", n)
	}
	if n := v.GroupLimit; n > 0 && p.group[v.Group] >= n {
		return fmt.Sprintf("fan-out max_concurrency %d", n)
	}
	return ""
}

// routes lists the ways j could run. A machine that has found no GPU server
// for a while is none of them while another will have room for j: the next
// server may be hours away.
func (p *pass) routes(j *job) []*route {
	out := make([]*route, 0, len(p.machines)*len(j.v.Variants))
	fails := false
	for _, m := range p.machines {
		for vi := range j.v.Variants {
			r := p.route(j, vi, m)
			fails = fails || m.fails(p.now, r)
			out = append(out, r)
		}
	}
	if fails && slices.ContainsFunc(out, func(r *route) bool {
		if r.never != "" || r.trial || r.block != nil || r.worse || r.squeezed && !r.holds || r.m.fails(p.now, r) {
			return false
		}
		_, _, ok := p.opening(r, true)
		return ok
	}) {
		out = slices.DeleteFunc(out, func(r *route) bool { return r.m.fails(p.now, r) })
	}
	return out
}

// choice is a route with the cards it would get and when it would finish.
type choice struct {
	r         *route
	devs      []string
	finish    time.Duration
	back      bool   // may be put back when the job gathering room there is ready
	brief     bool   // done before the room gathered there is ready
	blockedBy *claim // a reservation this choice would take
}

// best picks among the routes that can start now: the soonest result, and
// among results no evidence tells apart, the one that leaves the most room
// for work with fewer options. skip leaves out a machine.
func (p *pass) best(routes []*route, skip *machine) choice {
	var now []choice
	for _, r := range routes {
		if r.m == skip || !r.open() {
			continue
		}
		if c, ok := p.canStart(r); ok {
			now = append(now, c)
		}
	}
	return pick(p.lastly(now))
}

// probeRAM tries a bounded CPU payload only when ordinary placement found no start.
func (p *pass) probeRAM(routes []*route) choice {
	var now []choice
	for _, r := range routes {
		v, m := r.j.v, r.m
		if m.cpuPeak == 0 || !r.open() || !r.guessed || r.squeezed || r.width != 0 || r.guest != "" ||
			v.Running != nil || v.RAMProbeTried || v.RAMLimit != 0 || v.Replica || v.ResidentStage || v.Spare ||
			v.Class == "production" || v.Class == "interactive" ||
			!m.v.Inventory.EnforcesRAMProbe(*r.v) ||
			slices.ContainsFunc(v.Variants, func(x contract.Variant) bool {
				return x.Target.Platform != "cpu" || x.Cards != 0 || x.FirstRunHost != 0
			}) || m.bears(r, nil) && m.widens(r, nil) {
			continue
		}
		capped := *r
		capped.ram = max(m.cpuPeak, r.ram)
		capped.guessed, capped.unsized[0] = false, false
		capped.est.HostSource = contract.MemoryRAMProbe
		if c, ok := p.canStart(&capped); ok {
			now = append(now, c)
		}
	}
	return pick(p.lastly(now))
}

// Both kinds of workstation wait for room. Only the installed role or
// shared profile changes sizing and the CPU slice for urgent work.
func (r *route) last() bool { return r.m.used() || r.m.v.AgentHost && !urgent(r.j) }

// lastly leaves out the machines that someone works on while another could
// start the job about as soon. Urgent work goes where it is done first.
func (p *pass) lastly(now []choice) []choice {
	// Even a slower unmarked machine wins if it can accept the job now.
	if p.agents && slices.ContainsFunc(now, func(c choice) bool { return !c.r.m.v.AgentHost && !urgent(c.r.j) }) {
		now = slices.DeleteFunc(now, func(c choice) bool { return c.r.m.v.AgentHost })
	}
	soonest := contract.Unknown
	for _, c := range now {
		if !c.r.last() && !c.back && !c.r.squeezed && !urgent(c.r.j) {
			soonest = min(soonest, c.r.ready)
		}
	}
	return slices.DeleteFunc(now, func(c choice) bool { return c.r.last() && soonest <= c.r.ready+p.bearable(c.r) })
}

// instead is the machine j does better to wait for than one that someone
// works on, which could start it after so long: it starts j soonest of the
// others, and by the limit.
func (p *pass) instead(j *job, routes []*route, limit time.Duration) *claim {
	var best *claim
	for _, r := range routes {
		if r.last() || !r.open() {
			continue
		}
		at, devs, ok := p.opening(r, true)
		if !ok {
			continue
		}
		at = at.Add(r.m.queued[r.width > 0])
		if starts := at.Sub(p.now) + r.ready; starts <= limit {
			limit, best = starts, &claim{j: j, r: r, devs: devs, at: at}
		}
	}
	return best
}

func pick(now []choice) choice {
	if len(now) == 0 {
		return choice{}
	}
	first := slices.MinFunc(now, func(a, b choice) int { return cmp.Compare(a.finish, b.finish) })
	var top *choice
	for i := range now {
		c := &now[i]
		if c.finish-first.finish <= min(c.r.spread, first.r.spread) && (top == nil || prefer(c, top) < 0) {
			top = c
		}
	}
	return *top
}

func prefer(a, b *choice) int {
	x, y := a.r, b.r
	busy := func(c *choice) float64 { return -c.r.m.idle / max(1, c.r.m.cores) }
	return cmp.Or(
		falseFirst(a.back, b.back),
		falseFirst(x.m.v.Role == "interactive", y.m.v.Role == "interactive"), // someone may be using it
		falseFirst(x.squeezed, y.squeezed),
		falseFirst(x.away, y.away),
		falseFirst(x.j.v.CarryTo != "" && x.j.v.CarryTo != x.m.v.ID, y.j.v.CarryTo != "" && y.j.v.CarryTo != y.m.v.ID),
		falseFirst(!x.est.Comparisons.For(a.devs).Matched, !y.est.Comparisons.For(b.devs).Matched),
		falseFirst(!x.v.Prepared(isPrivate(x.j.v, x.v), x.m.v), !y.v.Prepared(isPrivate(y.j.v, y.v), y.m.v)),
		cmp.Compare(x.est.MissingBytes, y.est.MissingBytes),
		falseFirst(x.j.v.Spare && len(x.m.queued) > 0, y.j.v.Spare && len(y.m.queued) > 0),
		falseFirst(x.width == 0 && len(x.m.cards) > 0, y.width == 0 && len(y.m.cards) > 0), // leave GPU machines to GPU work
		cmp.Compare(a.crowd(), b.crowd()),
		cmp.Compare(busy(a), busy(b)),
		cmp.Compare(a.finish, b.finish),
		strings.Compare(x.m.v.ID, y.m.v.ID),
		cmp.Compare(x.vi, y.vi))
}

// crowd counts the other work on the cards it would get.
func (c *choice) crowd() int {
	n := 0
	for _, k := range c.r.cards {
		if slices.Contains(c.devs, k.d.ID) {
			n += c.r.m.peers(k, nil)
		}
	}
	return n
}

// canStart says whether r has room now without taking what is claimed.
func (p *pass) canStart(r *route) (choice, bool) {
	if len(r.m.disk.vols) > 0 && !r.m.disk.fits(r.writes, false) {
		return choice{}, false
	}
	return p.besidesDisk(r)
}

func (p *pass) besidesDisk(r *route) (choice, bool) {
	m := r.m
	if r.j.v.Spare && r.j.v.ReplicaDrain > 0 && m.wanted[r.width > 0] != "" {
		return choice{}, false // it would still be draining when that work's room comes back
	}
	if b := m.breaks(r); b != nil && b.trying {
		return choice{}, false // this pass tries another there
	}
	if m.tight || m.noServer(r) || m.setups <= 0 {
		return choice{}, false
	}
	return p.fits(r, nil)
}

// fits says whether r would have room once the work g marks is gone, beside
// everything claimed.
func (p *pass) fits(r *route, g gone) (choice, bool) {
	m := r.m
	if r.checkoutTrial && slices.ContainsFunc(m.claims, func(c *claim) bool { return c.j == r.j }) {
		// The trial replaces this job's full opening if it starts. Keep other
		// openings in force, and restore its opening if the trial does not fit.
		claims := m.claims
		m.claims = slices.DeleteFunc(slices.Clone(claims), func(c *claim) bool { return c.j == r.j })
		defer func() { m.claims = claims }()
	}
	devs, ok := m.fit(r, g)
	if !ok {
		return choice{}, false
	}
	c := choice{r: r, devs: devs, finish: r.finish(devs, g)}
	if len(m.claims) == 0 {
		return c, true
	}
	if g == nil && !r.known {
		if i := slices.IndexFunc(m.claims, func(c *claim) bool { return c.soon }); i >= 0 {
			c.blockedBy = m.claims[i]
			return c, false // it may use more than anyone thinks, and that room is about to be needed
		}
	}
	grown := *r
	if r.guessed { // it may turn out large, and use all of a card
		grown.ram, grown.rest = max(r.ram, m.reach(r.j, m.lends(g))), r.unsized[1]
	}
	h := m.add(&grown, devs, p.now.Add(r.ready))
	defer m.drop(h)
	h.sure = p.hardEnd(h)
	if c.blockedBy = m.conflict(h, g); c.blockedBy == nil {
		return c, true // there is room for all of them, or it is out by then
	}
	if p.brief(r, c.finish) {
		if h.likely = p.now.Add(c.finish + r.spread); m.conflict(h, g) == nil {
			c.brief = true
			c.blockedBy = nil
			return c, true
		}
		h.likely = time.Time{}
	}
	// It would be in the way, so it only borrows that room, and has to be
	// quick to put back.
	h.end, h.back, c.back = p.now, true, p.worthBack(r, c.finish)
	if c.back {
		c.blockedBy = m.conflict(h, g)
	}
	return c, c.back && c.blockedBy == nil
}

// hardEnd is when h is gone whatever it does; zero when nothing says.
func (p *pass) hardEnd(h *hold) time.Time {
	v := h.j.v
	if v.WallTime == 0 || v.Replica || v.ResidentStage || v.Resumable {
		return time.Time{}
	}
	return later(p.now, h.start).Add(max(0, v.WallTime-max(0, p.now.Sub(h.start))))
}

// brief says whether r's job may use gathered room until that is ready, going
// by how long it has taken before. If it takes longer the gathering waits for
// it, but only once: when nothing is in the way any more but what came after
// the gathering began, nothing else gets in. What someone waits on, or ranks
// higher, bears less.
func (p *pass) brief(r *route, finish time.Duration) bool {
	return r.known && !slices.ContainsFunc(r.m.claims, func(c *claim) bool {
		if (urgent(c.j) || c.j.tier < r.j.tier) && finish+r.spread > p.bearable(c.r) {
			return true
		}
		since := p.out.Openings[c.j.v.ID].Since
		_, only := r.m.fit(c.r, func(h *hold) bool { return h.leaves || h.a == nil || !h.a.StartedAt.Before(since) })
		return only
	})
}

// worthBack says whether r's job gains from room it may have to give back
// when the soonest gathering there is ready, and can give it back fast enough:
// it can save and has time to get somewhere first, or it should be done by
// then.
func (p *pass) worthBack(r *route, finish time.Duration) bool {
	v, left := r.j.v, contract.Unknown
	if !v.Resumable && !v.Preemptible {
		return false
	}
	leaves := p.grace(&contract.RunningAttempt{Machine: r.m.v.ID, Resumable: v.Resumable}, r.j)
	for _, c := range r.m.claims {
		if c.soon || leaves > p.bearable(c.r) || c.r.build { // a build can't call it back
			return false
		}
		if c.at.After(p.now) || !r.m.noServer(c.r) {
			left = min(left, c.at.Sub(p.now))
		}
	}
	return v.Resumable && left > r.ready+2*p.typical.beat || r.known && finish+r.spread <= left || v.Preemptible && finish <= left
}

// bearable is how much later r's job may start so that others are better off:
// what a plan and its delivery take anyway, or a tenth of the job's own run,
// which is less than two runs of one job usually differ by.
func (p *pass) bearable(r *route) time.Duration {
	if urgent(r.j) {
		return 2 * p.typical.beat
	}
	return max(2*p.typical.beat, r.run/10)
}

// conflict finds the first claim that no longer fits beside n when its time comes, in
// order, if the work g marks is gone. Unless n is out by then it must also
// leave each claim all the cores it uses, less what work under the claim
// shares with it.
func (m *machine) conflict(n *hold, g gone) *claim {
	var kept []*hold
	defer func() {
		m.asOf = time.Time{}
		for _, h := range kept {
			m.drop(h)
		}
	}()
	for _, c := range m.claims {
		at := *c.r
		at.cards = slices.DeleteFunc(slices.Clone(c.r.cards), func(k *card) bool { return !slices.Contains(c.devs, k.d.ID) })
		out := func(h *hold) bool {
			return !slices.Contains(kept, h) && (g != nil && g(h) || c.out(h) || h.owes(c.j))
		}
		m.asOf = c.at
		devs, ok := m.fit(&at, out)
		others := func(h *hold) bool { return h == n || out(h) }
		d := m.diskAfter(out)
		if !out(n) {
			d = d.spend(n.r.writes)
		}
		for _, h := range kept {
			d = d.spend(h.r.writes)
		}
		if !ok || !d.later(c.r, false) || !out(n) && n.cores > 0 && m.spare(out)+m.below(c.j.tier, others) < min(c.r.cores, m.cores) {
			return c
		}
		kept = append(kept, m.add(c.r, devs, c.at))
	}
	return nil
}

// out says whether h will have left when c needs its room.
func (c *claim) out(h *hold) bool {
	if c.here {
		return false
	}
	if c.soon {
		return h.leaves
	}
	if !h.leaves && !h.back && (h.a == nil && h.j.start != h || h.beside == c.j.v.ID) {
		// It starts beside the gathering, or did, as work there is room for
		// with everything the gathering takes. Unless a hard limit says it is
		// gone by then it counts as staying, or two of those would not fit.
		return !h.sure.IsZero() && !h.sure.After(c.due) || !h.likely.IsZero() && !h.likely.After(c.at)
	}
	return by(c.at)(h)
}

func (p *pass) begin(j *job, c choice) *hold {
	m := c.r.m
	h := m.add(c.r, c.devs, p.now.Add(c.r.ready))
	if b := m.breaks(c.r); b != nil {
		b.trying = true
	}
	h.back, h.brief = c.back, c.brief
	h.buildRoom = m.buildRoom()
	h.end, h.sure = p.endOf(h), p.hardEnd(h)
	if !h.back && !c.brief && len(m.claims) > 0 {
		h.beside = m.claims[0].j.v.ID
	}
	m.disk, h.disk = m.disk.spend(c.r.writes), c.r.writes.state
	m.setups--
	j.start = h
	p.starts = append(p.starts, h)
	p.count(j.v, 1)
	return h
}

// undo takes back a start of this pass. Nothing has happened yet.
func (p *pass) undo(h *hold) {
	m := h.r.m
	m.drop(h)
	m.setups++
	m.disk = m.base
	p.starts = slices.DeleteFunc(p.starts, func(o *hold) bool { return o == h })
	for _, o := range p.starts {
		if o.r.m == m {
			m.disk = m.disk.spend(o.r.writes)
		}
	}
	h.j.start = nil
	p.count(h.j.v, -1)
	clear(p.stuck)
}

// leave is one way to get work out of the way, and what it costs.
type leave struct {
	h    *hold
	cost time.Duration
	to   choice // where it carries on; empty when it goes back to the queue
	free bool   // trials and starts of this pass lose nothing
}

// afterDepartures checks a start for which room is being made. It must
// be able to launch and keep the room, even beside outstanding claims.
func (p *pass) afterDepartures(r *route, removed gone) (choice, bool) {
	m := r.m
	if m.launches(removed) <= 0 {
		return choice{}, false
	}
	// Where the files of two jobs stay for good, the next one's would too.
	if len(m.disk.vols) > 0 && !m.disk.later(r, true) && (m.v.FilesStay > 1 || !m.diskAfter(removed).later(r, true)) {
		return choice{}, false
	}
	c, ok := p.fits(r, removed)
	return c, ok && !c.back
}

// clear makes room for j by moving, or putting back, the work that costs
// least. It only does so when j gains more than that work loses, so every
// stop pays for itself and none can go back and forth.
//
// While a machine finds no GPU server, room there is of no use yet, and what
// moves into it would be stopped again. That passes in seconds, so nothing
// stops for it at first. But the work that lacks its memory may be stopped once
// if it goes on: what ran before may be why no server starts. Whatever started
// since is not, so it keeps the room until there is a server.
func (p *pass) clear(j *job, routes []*route, now choice) bool {
	if p.now.Before(j.v.ReplacementUntil) {
		return false
	}
	// Immediate admission commits only stops ordered for this set. A stop
	// already in progress can owe its room to an earlier admission.
	pending := leaving
	if p.s.AdmitReplicas != "" && j.v.Group == p.s.AdmitReplicas {
		pending = func(h *hold) bool { return h.forAdmission }
	}
	type option struct {
		r      *route
		out    []leave
		tier   int
		cost   time.Duration
		finish time.Duration
		total  time.Duration
		kept   bool // j is already gathering room there
	}
	var best *option
	wait, coming := contract.Unknown, contract.Unknown // coming is when j is done where its disk is on its way already
	for _, r := range routes {
		if !r.open() || r.m.breaks(r) != nil {
			continue // nothing is stopped only to see whether a setup works again
		}
		if at, _, ok := p.opening(r, false); ok {
			wait = min(wait, at.Sub(p.now)+r.finish(nil, nil))
		}
		outs := p.leavers(j, r)
		presses := j.v.Refusals.Press(r.m.v.ID, p.now)
		if !presses {
			outs = nil
		}
		if r.m.noServer(r) {
			if !urgent(j) || !r.m.fails(p.now, r) {
				continue
			}
			outs = slices.DeleteFunc(outs, func(l leave) bool { return l.h.a == nil || !l.h.a.StartedAt.Before(r.m.failing) })
		}
		full := len(r.m.disk.vols) > 0 && !r.m.disk.fits(r.writes, false) // but what leaves or is evicted may be enough
		o := option{r: r, tier: contract.TrialTier + 1}
		removed := func(h *hold) bool {
			return pending(h) || slices.ContainsFunc(o.out, func(l leave) bool { return l.h == h })
		}
		fits := func() bool { // nothing is stopped for room j would only borrow, or could not start in
			if now.r != nil && r.width == 0 && r.m.gets(j, r.m.spare(removed), removed)+1e-9 < min(r.cores, r.m.cores) {
				return false // j can already share: only cores of its own are worth more
			}
			_, ok := p.afterDepartures(r, removed)
			return ok
		}
		for i := 0; i < len(outs) && !fits(); i++ {
			o.out = append(o.out, outs[i])
		}
		if !fits() || len(o.out) == 0 && r.m.noServer(r) {
			continue
		}
		if len(o.out) == 0 && full {
			if presses { // room did not help it here before
				coming = min(coming, r.finish(nil, removed))
			}
			continue
		}
		// Keep only the ones it really needs.
		for i := len(o.out) - 1; i >= 0; i-- {
			l := o.out[i]
			o.out = slices.Delete(o.out, i, i+1)
			if !fits() {
				o.out = slices.Insert(o.out, i, l)
			}
		}
		var hold time.Duration // until the last of them is gone
		for _, h := range r.m.holds {
			if pending(h) {
				hold = max(hold, h.end.Sub(p.now))
			}
		}
		for _, l := range o.out {
			o.cost += l.cost
			o.tier = min(o.tier, l.h.tier)
			if l.h.a != nil {
				hold = max(hold, p.leaves(l.h)+r.m.v.Allowance)
			}
		}
		o.finish = hold + r.finish(nil, removed)
		o.total = o.cost + o.finish
		if o.kept = j.gathers(r); o.kept {
			o.total /= 2
		}
		if best == nil {
			best = &o
			continue
		}
		tiers := cmp.Compare(best.tier, o.tier)
		if o.kept || best.kept {
			tiers = 0 // work already left there for it
		}
		if cmp.Or(tiers, cmp.Compare(o.total, best.total)) < 0 {
			best = &o
		}
	}
	if best == nil || coming <= best.finish+best.r.spread {
		return false
	}
	alternative := wait
	if now.r != nil {
		alternative = now.finish
	}
	if len(best.out) > 0 || now.r != nil {
		gain := alternative - best.finish
		if now.r != nil && gain <= best.cost+best.r.spread {
			return false // starting now is as good
		}
		// What gives way at once does so whatever it loses. The rest has to
		// be worth it by itself, and between equals by more than the forecast
		// may be out, or the next pass could want it back.
		owed, unsure, asked := time.Duration(0), time.Duration(0), false
		for _, l := range best.out {
			if p.atOnce(j, l.h) {
				continue
			}
			owed, asked = owed+l.cost, true
			if l.h.tier == j.tier {
				unsure = best.r.spread
			}
		}
		if asked && gain <= owed+unsure {
			return false
		}
		if d := best.r.m.disk; !urgent(j) && now.r == nil && len(d.vols) > 0 && !d.fits(best.r.writes, false) && gain <= best.cost {
			return false // disk alone comes back by itself more often than cores do
		}
		others := slices.DeleteFunc(slices.Clone(routes), func(r *route) bool { return r.m == best.r.m })
		if p.sooner(j, others, choice{r: best.r, finish: best.finish}) != nil {
			return false // it would not take the room once it had it
		}
	}
	return p.evict(j, best.r, best.out, pending)
}

// leavers lists what could leave r's machine for j: what only borrows the
// room, then the cheapest.
func (p *pass) leavers(j *job, r *route) []leave {
	var out []leave
	for _, h := range r.m.holds {
		if l, ok := p.canLeave(j, h); ok {
			out = append(out, l)
		}
	}
	slices.SortStableFunc(out, func(a, b leave) int {
		return cmp.Or(falseFirst(!a.free, !b.free), falseFirst(!j.lent(a.h), !j.lent(b.h)), cmp.Compare(b.h.tier, a.h.tier), cmp.Compare(a.cost, b.cost), strings.Compare(a.h.id(), b.h.id()))
	})
	return out
}

func (p *pass) canLeave(j *job, h *hold) (leave, bool) {
	l := leave{h: h}
	if h.leaves || h.stuck || j.v.CutOff && j.v.Frozen && h.tier <= j.tier {
		return l, false
	}
	if h.a != nil && h.a.Trial { // even of a job that has since finished
		l.free = true
		return l, true
	}
	if h.j == nil || h.j == j {
		return l, false
	}
	if h.a == nil { // started a moment ago in this pass: it can still go elsewhere
		if h.j.start != h {
			return l, false // it holds a place for work on its way
		}
		l.free = true
		c := p.elsewhere(h)
		if c.r == nil {
			return l, false
		}
		l.to, l.cost = c, max(0, c.finish-h.r.finish(h.devs, func(o *hold) bool { return o == h }))
		if j.tier > h.tier && (l.cost > p.bearable(h.r) || c.r.last() && !h.r.last()) {
			return l, false // what ranks higher is not put off for it
		}
		return l, true
	}
	switch {
	case h.a.Class == "production" || j.tier > h.tier:
		return l, false
	case j.v.Class == "production" && j.tier < h.tier:
	case !h.restarts(j):
		return l, false
	case j.tier < h.tier || j.lent(h):
	default: // an equal only makes way if it can carry on somewhere else now
		if h.a.Class == "interactive" && !h.j.v.Spare {
			return l, false
		}
		if l.to = p.elsewhere(h); l.to.r == nil {
			return l, false
		}
	}
	l.cost = p.loss(h)
	if !urgent(j) && !p.keeps(h) {
		// What it lost before counts too. Each stop may be worth it by itself,
		// but work that comes again and again would keep it from ever finishing.
		l.cost += h.j.v.Thrown
	}
	if l.to.r != nil {
		l.cost = max(l.cost, p.there(h, l.to)-h.end.Sub(p.now))
	} else if h.r != nil {
		l.cost += h.r.ready
	}
	return l, true
}

// launching says whether h's command has yet to begin.
func (h *hold) launching() bool { return h.a != nil && h.a.Launching }

// restarts says whether h may be stopped for j and carry on, or begin again, later.
func (h *hold) restarts(j *job) bool {
	return h.a.Resumable ||
		h.j.v.Preemptible && (!j.v.Replica || j.v.ReplicaDrain > 0 || h.j.v.Priority == "low") // an engine that never drains costs others too much
}

// loss is the work a stop throws away, or the time keeping it takes.
func (p *pass) loss(h *hold) time.Duration {
	ran := max(0, p.now.Sub(h.start))
	switch {
	case h.a.Launching || h.j != nil && h.j.v.Replica: // an engine has no progress to lose, only its load
		return p.typical.beat
	case h.a.CanMove == contract.MoveProgram:
		return min(ran, freezing(h))
	case !p.keeps(h):
		return ran
	}
	if save := p.saving(h.j, h.a.Machine); save != contract.Unknown {
		return min(ran, save)
	}
	return min(ran, p.typical.beat)
}

// keeps says whether h carries on after a stop where it was. A program that
// can be frozen does from its first moment. One that saves by itself has to
// have shown it: it has saved before, or a job like it has and it has not yet
// been stopped in vain itself.
func (p *pass) keeps(h *hold) bool {
	switch {
	case h.a.CanMove == contract.MoveProgram:
		return true
	case !h.a.Resumable:
		return false
	}
	return !h.a.LastSave.IsZero() || h.j != nil && h.j.v.Thrown == 0 && p.saving(h.j, h.a.Machine) != contract.Unknown
}

// there is how long h would still take if it moved: stopping, getting ready
// again, and the part of the work it does not take along. Work that has
// outlasted its history here would outlast it there too.
func (p *pass) there(h *hold, to choice) time.Duration {
	lost, leave := p.loss(h), p.grace(h.a, h.j)
	if h.a.CanMove == contract.MoveProgram {
		lost, leave = 0, carrying(h, to)
	}
	kept, whole := max(0, p.now.Sub(h.start))-lost, max(1, h.end.Sub(h.start))
	left := 1 - min(1, float64(kept)/float64(whole))
	longer := max(1, float64(whole)/float64(max(1, h.r.run)))
	return leave + to.r.ready + time.Duration(min(left*longer*float64(to.finish-to.r.ready), float64(contract.Unknown)/4))
}

func freezing(h *hold) time.Duration { return contract.FreezeTime(uint64(max(0, h.need["ram"]))) }

// leaves is how soon h should be gone once it is told to stop. A program that
// is frozen has far longer than that before it is ended.
func (p *pass) leaves(h *hold) time.Duration {
	if h.a.CanMove == contract.MoveProgram {
		return freezing(h)
	}
	return p.grace(h.a, h.j)
}

// carrying is how long a frozen program is on its way: freezing it, and
// sending its memory to the file store and on. The links are measured per
// machine. A link nothing has crossed yet has no price, so nothing is sent
// over it.
func carrying(h *hold, to choice) time.Duration {
	size := float64(max(0, h.need["ram"]))
	from, there := h.r.est.FetchRate, to.r.est.FetchRate
	if from <= 0 || there <= 0 {
		return contract.Unknown / 4
	}
	return freezing(h) + time.Duration((size/from+size/there)*float64(time.Second))
}

// elsewhere is the best place other than its own cards for h to run now.
func (p *pass) elsewhere(h *hold) choice {
	routes := p.roomy(h.j)
	if h.a != nil {
		if h.a.CanMove == contract.MoveProgram { // a frozen program only carries on as what it was
			routes = slices.DeleteFunc(routes, func(r *route) bool { return r.vi != h.a.Variant })
		}
		return p.best(routes, p.byID[h.a.Machine])
	}
	// Moving production after ordinary starts were placed must not
	// leave the worker with grants it would refuse at delivery.
	if h.production() {
		routes = slices.DeleteFunc(routes, func(r *route) bool {
			return slices.ContainsFunc(r.m.holds, func(other *hold) bool {
				return other.isStart() && len(other.devs) == 0 && p.yieldsToProduction(other.j.v)
			})
		})
	}
	c := p.best(routes, h.r.m)
	if h.r.width > 0 { // another card of the same machine will do too
		on := *h.r
		on.cards = slices.DeleteFunc(slices.Clone(h.r.cards), func(k *card) bool { return slices.Contains(h.devs, k.d.ID) })
		if len(on.cards) >= on.width {
			h.r.m.drop(h)
			o, ok := p.canStart(&on)
			h.r.m.restore(h)
			if o.r = h.r; ok && (c.r == nil || o.finish < c.finish) {
				c = o
			}
		}
	}
	return c
}

// evict carries out what clear chose, and keeps the room for j.
func (p *pass) evict(j *job, r *route, outs []leave, pending gone) bool {
	at := p.now
	for _, h := range r.m.holds {
		if pending(h) {
			at = later(at, h.end)
		}
	}
	stopped := at.After(p.now)
	// Starts of this pass go first. If one no longer has another place, it
	// keeps its own and j waits; nothing has been stopped yet.
	for _, l := range outs {
		if h := l.h; h.a == nil {
			was := choice{r: h.r, devs: h.devs, back: h.back, brief: h.brief}
			to := p.elsewhere(h)
			p.undo(h)
			if to.r == nil {
				p.begin(h.j, was)
				return false
			}
			p.begin(h.j, to)
		}
	}
	for _, l := range outs {
		h := l.h
		if h.a == nil {
			continue
		}
		stopped = true
		cause := contract.StopYield
		switch {
		case h.tier > j.tier && urgent(j):
			cause = contract.StopPreempt
		case h.tier > j.tier || h.back:
			cause = contract.StopRank
		}
		p.stop(h, cause, j, l.to)
		at = later(at, h.end)
	}
	if !stopped {
		if c, ok := p.canStart(r); ok {
			p.begin(j, c)
			return true
		}
		return false
	}
	devs, ok := r.m.fit(r, pending)
	if !ok {
		return false
	}
	// That is the most the stop should take. It can be over any moment.
	p.claim(&claim{j: j, r: r, devs: devs, at: at, due: p.now, soon: true})
	j.aim = aim{r, devs, at}
	p.out.Reasons[j.v.ID] = p.reason(contract.ReasonReleasing, r.m.v.ID, &at, "")
	return true
}

func (p *pass) stop(h *hold, cause contract.StopCause, j *job, to choice) {
	grace := p.grace(h.a, h.j)
	if cause == contract.StopMemory && !h.a.Resumable {
		grace = 0
	}
	s := contract.Stop{Ref: h.a.Ref, Cause: cause, Save: h.a.Resumable, Grace: grace}
	if j != nil {
		s.For = j.v.ID
		h.forAdmission = p.s.AdmitReplicas != "" && j.v.Group == p.s.AdmitReplicas
		s.Replacement = j.v.Class == "production" && (!j.v.ReplacementUntil.IsZero() || p.overdue(j))
	}
	if to.r != nil {
		s.To = to.r.m.v.ID
		to.r.m.add(to.r, to.devs, p.now.Add(p.leaves(h))) // nobody else takes its place there
	}
	m := p.byID[h.a.Machine]
	h.leaves, h.end = true, p.now.Add(p.leaves(h)+m.v.Allowance)
	m.dropCopies()
	p.out.Stops = append(p.out.Stops, s)
}

// overdue says whether a stop that would have made room for j is late. The
// one ordered in its place gets its full time before a third is.
func (p *pass) overdue(j *job) bool {
	return slices.ContainsFunc(p.routes(j), func(r *route) bool {
		return r.never == "" && !r.trial && slices.ContainsFunc(r.m.holds, func(h *hold) bool { return h.stuck })
	})
}

// opening is the first time r would have room if nothing new started there,
// with back once r's job has put back the work that only borrows it. Where r
// lacks a GPU server it gets none: nothing says when one will start. Urgent
// work keeps its place there all the same, and worthBack lends it out.
func (p *pass) opening(r *route, back bool) (time.Time, []string, bool) {
	m := r.m
	ends := make([]time.Time, 0, len(m.holds)+1)
	ends = append(ends, p.now)
	for _, h := range m.holds {
		if !h.end.IsZero() {
			ends = append(ends, h.end)
		}
	}
	slices.SortFunc(ends, time.Time.Compare)
	defer func() { m.asOf = time.Time{} }()
	for i, t := range ends {
		if i > 0 && t.Equal(ends[i-1]) {
			continue
		}
		g := by(t)
		m.asOf = t
		out := func(h *hold) bool { return g(h) || back && h.owes(r.j) }
		if devs, ok := m.fit(r, out); ok && (m.disk.later(r, false) || m.diskAfter(out).later(r, false)) && (urgent(r.j) || !m.noServer(r)) {
			return t, devs, true
		}
	}
	return time.Time{}, nil, false
}

// gather keeps the soonest opening for j, one gathering per machine, so
// smaller work cannot keep slipping in ahead of it. Once it gathers somewhere
// it stays, unless that halves the wait. It returns why j waits,
// and for which machine.
func (p *pass) gather(j *job, routes []*route) (contract.Reason, *claim) {
	var best *claim
	soonest := contract.Unknown
	for _, r := range routes {
		if r.never != "" || r.trial || r.block != nil {
			continue
		}
		if b := r.m.breaks(r); b != nil && b.trying {
			continue
		}
		if at, devs, ok := p.opening(r, true); ok {
			f := at.Sub(p.now) + r.m.queued[r.width > 0] + r.ready + r.run
			if j.gathers(r) {
				f /= 2
			}
			if f < soonest {
				soonest, best = f, &claim{j: j, r: r, devs: devs, at: at}
			}
		}
	}
	if best != nil && best.r.last() && !urgent(j) {
		if c := p.instead(j, routes, best.at.Sub(p.now)+best.r.m.queued[best.r.width > 0]+best.r.ready+p.bearable(best.r)); c != nil {
			best = c
		}
	}
	var near *contract.Reason
	var there *route
	var never, short []string
	lacks := map[string][]string{} // the machines without a tool
	for _, r := range routes {
		if r.block != nil && r.missing != nil && r.block.Code == contract.ReasonMemoryHeadroom && !slices.Contains(short, r.block.Detail) {
			short = append(short, r.block.Detail)
		}
		if best != nil {
			continue
		}
		if r.never == "" && r.trial {
			if r = p.price(j, r.vi, r.m); worse(r) {
				continue // place left out the priced ones
			}
		}
		if r.never != "" {
			if !slices.Contains(never, r.never) {
				never = append(never, r.never)
			}
			if id := r.m.v.ID; !slices.Contains(lacks[r.never], id) {
				lacks[r.never] = append(lacks[r.never], id)
			}
			continue
		}
		why := p.whyNot(r)
		if near == nil || nearer(why, *near) {
			near, there = &why, r
		}
	}
	p.prepare(j, routes, best)
	if best == nil {
		if near != nil {
			if _, wanted := there.m.wanted[there.width > 0]; !wanted {
				there.m.wanted[there.width > 0] = j.v.ID
			}
			j.aim = aim{r: there}
			if len(short) > 0 && near.Code == contract.ReasonMemoryHeadroom {
				near.Detail = "no machine can start it now: " + strings.Join(short, "; ")
			} else if len(short) > 0 {
				near.Detail += "; " + strings.Join(short, "; ")
			}
			return *near, nil
		}
		slices.Sort(never)
		for i, why := range never {
			if strings.HasPrefix(why, "missing tool ") {
				slices.Sort(lacks[why])
				never[i] += " on " + strings.Join(lacks[why], ", ")
			}
		}
		return p.reason(contract.ReasonCantRunAnywhere, "", nil, strings.Join(never, "; ")), nil
	}
	m := best.r.m
	j.aim = aim{best.r, best.devs, best.at.Add(m.queued[best.r.width > 0])}
	if best.r.missing != nil {
		at := later(best.at, p.soon(m).Add(best.r.ready))
		return p.reason(contract.ReasonPreparing, m.v.ID, &at, strings.Join(append([]string{p.preparing(j, best.r)}, short...), "; ")), best
	}
	at := later(best.at, p.soon(m))
	if len(m.claims) > 0 {
		return p.reason(contract.ReasonBehindHigher, m.v.ID, &at, "behind "+m.claims[0].j.v.ID), best
	}
	if !j.v.Spare { // an added engine takes what is left, and keeps none for later
		best.due = best.at
		p.claim(best)
	}
	x := p.waitsForRoom(best.r, &at)
	x.Detail += p.frees(best, routes)
	return x, best
}

// gathers says whether j was gathering room for r's form there last time.
func (j *job) gathers(r *route) bool {
	o := j.v.Opening
	return o != nil && o.Machine == r.m.v.ID && o.Variant == r.vi
}

// claim keeps room for c's job, and remembers it for the next pass.
func (p *pass) claim(c *claim) {
	open := &contract.Opening{Since: p.now, By: c.due, Machine: c.r.m.v.ID, Variant: c.r.vi, Devices: c.devs}
	if o := c.j.v.Opening; o != nil {
		if o.Machine == open.Machine {
			open.Since = o.Since
		}
		if !o.By.IsZero() && o.By.Before(open.By) {
			open.By = o.By
		}
	}
	c.due = open.By
	p.keep(c.j.v.ID, open)
	c.r.m.claims = append(c.r.m.claims, c)
}

func (p *pass) keep(id string, o *contract.Opening) {
	if p.out.Openings == nil {
		p.out.Openings = map[string]*contract.Opening{}
	}
	p.out.Openings[id] = o
}

// move carries running work to where it would clearly finish sooner, once
// nothing waiting wants that room. The gain has to exceed the uncertainty of
// both forecasts, so the next pass cannot undo it.
func (p *pass) move() {
	for _, m := range p.machines {
		if m.v.Silent || !m.v.Fresh {
			continue // it would not hear of it
		}
		for _, h := range slices.Clone(m.holds) {
			if h.a == nil || h.j == nil || h.r == nil || h.r.never != "" && !h.r.known || h.leaves || h.stuck || h.end.IsZero() || h.a.Launching || h.a.Trial ||
				h.a.Class == "production" || h.a.Class == "interactive" || !(h.a.Resumable || h.j.v.Preemptible) {
				continue
			}
			// The worker froze it because memory ran short: anywhere is better.
			frozen := slices.ContainsFunc(m.v.Sample.Attempts, func(r contract.AttemptReading) bool { return r.Ref == h.a.Ref && r.Frozen })
			if !frozen && !h.r.known {
				continue
			}
			c := p.elsewhere(h)
			if c.r == nil || !frozen && (!c.r.known || c.r.last() && !h.r.last()) {
				continue
			}
			if frozen || h.end.Sub(p.now)-p.there(h, c) > h.r.spread+c.r.spread {
				p.stop(h, contract.StopMove, nil, c)
			}
		}
	}
}

// forestall puts back jobs whose size nobody knew when together they are on
// their way to more RAM than there is, before the machine starts to swap. The
// ones that have run least go, and never the last. It acts only once what is
// free would be gone before another plan could.
func (p *pass) forestall() {
	for _, m := range p.machines {
		ram := m.pools["ram"]
		if ram == nil || m.lagged || m.v.Silent || !m.v.Fresh || m.v.AwaitingRAM || m.v.Sample.MemoryStale || slices.ContainsFunc(m.holds, func(h *hold) bool { return h.leaves }) {
			continue
		}
		free, rate, grows := int64(0), 0.0, int64(0)
		for _, pl := range m.v.Sample.Pools {
			if pl.Name == "ram" {
				free = clamp(pl.FreeBytes) - clamp(pl.AdmissionReserve())
			}
		}
		var able []*hold
		for _, h := range m.holds {
			rate, grows = rate+h.rate, grows+h.grows
			if h.climbs() && h.a.Guessed && !h.serves() && !h.stuck && !h.a.Exited && h.over > 0 &&
				!slices.ContainsFunc(m.cards, func(c *card) bool { return c.d.Platform == "xpu" && slices.Contains(h.devs, c.d.ID) }) {
				able = append(able, h)
			}
		}
		if grows <= free || rate*(2*m.v.Allowance).Seconds() < float64(free) {
			continue
		}
		slices.SortFunc(able, func(a, b *hold) int { return cmp.Or(b.start.Compare(a.start), strings.Compare(a.id(), b.id())) })
		for len(able) > 1 && grows > free {
			h := able[0]
			able = able[1:]
			grows, free = grows-h.grows, free+max(0, h.need["ram"]-h.grows-clamp(h.kept["ram"]))
			p.stop(h, contract.StopMemory, nil, choice{})
		}
	}
}

// pause stops the processors of lower work in place while higher work needs
// them. Its memory stays, so it loses nothing.
func (p *pass) pause() {
	for _, m := range p.machines {
		if len(m.holds) == 0 || m.block != nil && m.block.Code == contract.ReasonMachineSilent {
			continue
		}
		used, top := 0.0, contract.TrialTier+1
		for _, h := range m.holds {
			h.cores = max(h.cores, p.pausedCores(h))
			used += h.cores
			if !h.leaves && h.cores > 0 {
				top = min(top, h.tier)
			}
		}
		lower := slices.Clone(m.holds)
		slices.SortStableFunc(lower, func(a, b *hold) int { return cmp.Or(cmp.Compare(b.tier, a.tier), strings.Compare(a.id(), b.id())) })
		for _, h := range lower {
			if used <= m.cores || h.tier == top {
				break
			}
			if h.a != nil && h.a.CanPause && !h.leaves {
				if p.out.Paused == nil {
					p.out.Paused = map[contract.AttemptRef]string{}
				}
				p.out.Paused[h.a.Ref] = ""
				used -= h.cores
			}
		}
	}
}

func (p *pass) pausedCores(h *hold) float64 {
	if h.a != nil && h.a.Paused {
		return h.a.Cores
	}
	return 0
}

// try runs forms nobody has proven yet, on machines no waiting job can use
// as it is, and has the environments they lack rebuilt there first. What a
// trial proves pays off only when the same work comes again, so it takes a
// kind of work that recurs, shortest first, and each form once.
func (p *pass) try() {
	key := func(j *job, v *contract.Variant, m *machine) string {
		return j.v.Project + "\x00" + string(kind(j)) + "\x00" + contract.VariantKeyOn(*v, m.v.Inventory.KindFor(v.Target))
	}
	trying := map[string]bool{}
	for _, m := range p.machines {
		for _, h := range m.holds {
			if h.a != nil && h.a.Trial && h.r != nil {
				trying[key(h.j, h.r.v, m)] = true
			}
		}
	}
	again := map[contract.WorkKey]float64{} // runs seen and jobs here
	seen := map[contract.WorkKey]float64{}
	var order []*job
	for i := range p.s.Jobs {
		j := p.jobs[p.s.Jobs[i].ID]
		if a := j.v.Running; a != nil && a.Trial || serves(j.v) {
			continue // a check of work that never ends would never end either
		}
		again[kind(j)]++
		for k, e := range j.v.Estimates {
			if !rebuilt(&j.v.Variants[k.Variant]) {
				seen[kind(j)] = max(seen[kind(j)], e.Samples, float64(e.KindRuns))
			}
		}
		// A result made in a rebuilt form is not known to be good.
		if a := j.v.Running; a != nil && a.Variant < len(j.v.Variants) && rebuilt(&j.v.Variants[a.Variant]) {
			continue
		}
		if slices.ContainsFunc(j.v.Variants, func(v contract.Variant) bool { return v.Form != nil && v.Form.Check }) {
			order = append(order, j)
		}
	}
	slices.SortStableFunc(order, func(a, b *job) int { return cmp.Compare(p.lasts(a), p.lasts(b)) })
	wanted := map[*machine]bool{}
	for _, m := range p.machines {
		wanted[m] = slices.ContainsFunc(p.waiting, func(j *job) bool {
			if j.start != nil || !j.v.Ready || j.v.Reason != nil {
				return false
			}
			for vi := range j.v.Variants {
				if r := p.route(j, vi, m); r.never == "" && !r.trial {
					return true
				}
			}
			return false
		})
		if !wanted[m] && len(contract.ActiveBuilds(m.v.Environments)) > 0 {
			p.out.Quiet = append(p.out.Quiet, m.v.ID)
		}
	}
	for _, j := range order {
		if again[kind(j)]+seen[kind(j)] < 2 {
			continue
		}
		var now []choice
		builds := map[string]*route{}
		building := map[string]builders{}
		for _, r := range p.routes(j) {
			if r.block != nil || r.m.v.Holds.Blocking(j.v.Project, "experiment") != nil || r.never != "" || !r.trial || r.est.Checking || len(trying) > 0 && trying[key(j, r.v, r.m)] {
				continue
			}
			if closed := wanted[r.m] || r.m.block != nil; closed && len(contract.ActiveBuilds(r.m.v.Environments)) == 0 {
				continue
			}
			if r = p.price(j, r.vi, r.m); r.never != "" {
				continue
			}
			if r.building() {
				k := key(j, r.v, r.m)
				building[k] = building[k].with(r)
			}
			if wanted[r.m] || r.m.block != nil || r.block != nil || r.squeezed || p.now.Before(r.est.TryAfter) {
				continue
			}
			on := *r
			lowest := *j
			lowest.tier, lowest.look = contract.TrialTier, ""
			on.j = &lowest
			if r.missing != nil {
				k := key(j, r.v, r.m)
				if (len(r.m.disk.vols) == 0 || r.m.disk.fits(r.writes, false)) && p.canBuild(&lowest, &on) &&
					(builds[k] == nil || r.m.v.Environments[r.missing.Key].State == contract.EnvironmentBuilding) {
					builds[k] = r
				}
				continue
			}
			if c, ok := p.canStart(&on); ok && !c.back {
				now = append(now, c)
			}
		}
		if c := pick(p.lastly(now)); c.r != nil {
			trying[key(j, c.r.v, c.r.m)] = true
			h := c.r.m.add(c.r, c.devs, p.now)
			h.buildRoom = c.r.m.buildRoom()
			c.r.m.setups--
			c.r.m.disk = c.r.m.disk.spend(c.r.writes)
			p.out.Trials = append(p.out.Trials, p.startOf(h, "checks this form against a known-good result"))
		}
		for _, k := range slices.Sorted(maps.Keys(builds)) {
			r := builds[k]
			state := r.m.v.Environments[r.missing.Key]
			if trying[k] || building[k].active && state.State != contract.EnvironmentBuilding {
				continue
			}
			trying[k] = true
			lowest := *j
			lowest.tier, lowest.look = contract.TrialTier, ""
			p.build(&lowest, r, state, building[k].lost)
		}
	}
}

// kind is what a form's proof speaks for.
func kind(j *job) contract.WorkKey { return cmp.Or(j.v.Program, j.v.Work) }

func (p *pass) lasts(j *job) time.Duration { return cmp.Or(j.usual, p.typical.run) }
