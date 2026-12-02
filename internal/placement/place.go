package placement

import (
	"cmp"
	"math"
	"slices"
	"strings"
	"time"
)

// stopGrace is the queue's existing stop grace (defaultPreemptionGrace).
const stopGrace = 10 * time.Second

// never is the earliest start of a head that no known end makes room for.
var never = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)

type pass struct {
	now     time.Time
	policy  Policy
	rev     uint64
	rooms   []*room
	jobs    map[string]*Job
	tiers   map[string]int
	active  map[string]int         // Live attempts and this pass's starts, per project.
	service map[serviceKey]float64 // Recent service plus live attempts (fair share).
	starts  map[serviceKey]int     // This pass's starts per project, tier and resource family.
	groups  map[groupKey][]*Job
	waiting map[string]bool // Ready jobs without an attempt.
}

type groupKey struct {
	tier    int
	project string
}

type serviceKey struct {
	tier            int
	family, project string
}

// Place plans one pass over the snapshot: memory stops first, then every
// ready job in rank order takes the best route that fits, or claims room
// through a release, a move or a rank reclaim, or fences the room it waits
// for.
func Place(s Snapshot, clock Clock) Plan {
	p := &pass{now: clock.Now(), policy: s.Policy, rev: s.Revision, jobs: make(map[string]*Job), tiers: make(map[string]int),
		active: make(map[string]int), service: make(map[serviceKey]float64), starts: make(map[serviceKey]int),
		groups: make(map[groupKey][]*Job), waiting: make(map[string]bool)}
	plan := Plan{Revision: s.Revision, Waiting: make(map[string]Reason)}
	byID := make(map[string]*room)
	for i := range s.Machines {
		r := newRoom(&s.Machines[i])
		p.rooms = append(p.rooms, r)
		byID[r.m.ID] = r
	}
	slices.SortFunc(p.rooms, func(a, b *room) int { return cmp.Compare(a.m.ID, b.m.ID) })
	for i := range s.Jobs {
		j := &s.Jobs[i]
		p.jobs[j.ID] = j
		p.tiers[j.ID] = s.Policy.tierIndex(j.Project, j.Class)
		if a := j.live(); a != nil {
			p.active[j.Project]++
			p.service[p.serviceKey(j)]++
			if r := byID[a.Machine]; r != nil {
				r.hold(j, a, p.tiers[j.ID], p.now)
			}
			continue
		}
		switch {
		case j.Paused:
			plan.Waiting[j.ID] = Reason{Kind: PausedByYou, Code: "paused"}
		case j.NeedsYou != "":
			plan.Waiting[j.ID] = Reason{Kind: NeedsYou, Code: "needs_you", Detail: j.NeedsYou}
		case j.Upstream != "":
			plan.Waiting[j.ID] = Reason{Kind: WaitingUpstream, Code: "upstream", Detail: "waits for " + j.Upstream}
		default:
			k := groupKey{p.tiers[j.ID], j.Project}
			p.groups[k] = append(p.groups[k], j)
			p.waiting[j.ID] = true
		}
	}
	tierByName := make(map[string]int)
	for i := range max(len(s.Policy.Tiers), 1) + 1 {
		tierByName[s.Policy.tierName(i)] = i
	}
	for _, sv := range s.Service {
		v := sv.Seconds
		if sv.HalfLife > 0 {
			v *= math.Exp2(-max(0, p.now.Sub(sv.At).Seconds()) / sv.HalfLife.Seconds())
		}
		if t, ok := tierByName[sv.Tier]; ok {
			p.service[serviceKey{t, sv.Family, sv.Project}] += v
		}
	}
	for _, g := range p.groups {
		slices.SortFunc(g, func(a, b *Job) int {
			return cmp.Or(prefer(a.Released, b.Released), prefer(a.MaintenanceResume, b.MaintenanceResume),
				prefer(a.Continuation, b.Continuation), a.QueuedAt.Compare(b.QueuedAt), cmp.Compare(a.ID, b.ID))
		})
	}
	p.memoryStops(&plan)
	for j := p.next(); j != nil; j = p.next() {
		p.place(j, &plan)
	}
	return plan
}

func prefer(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return -1
	}
	return 1
}

func (p *pass) weight(project string) float64 {
	if w := p.policy.Projects[project].Weight; w > 0 {
		return w
	}
	return 1
}

func (p *pass) serviceKey(j *Job) serviceKey {
	return serviceKey{p.tiers[j.ID], j.Family(), j.Project}
}

// fairness is a project queue's fair-share score: recent service in the
// job's tier and resource family plus its live attempts there, over its
// weight, plus what it started in that family earlier in this pass.
func (p *pass) fairness(j *Job) float64 {
	k := p.serviceKey(j)
	return p.service[k]/p.weight(j.Project) + float64(p.starts[k])
}

// next pops the highest-ranked head. Tier first, then project weight as a
// strict rank: MY-70, "lower ranked tasks do not run before higher ranked
// ones unless concurrent space is available and no other higher ranked
// tasks are remaining". MY-70 is newer than the design's weighted-service
// admission line and governs it. Only among equal ranks do a released turn,
// a maintenance resume, fair share and age decide.
func (p *pass) next() *Job {
	var best groupKey
	var head *Job
	for k, g := range p.groups {
		j := g[0]
		if head == nil || cmp.Or(cmp.Compare(k.tier, best.tier),
			cmp.Compare(p.weight(head.Project), p.weight(j.Project)),
			prefer(j.Released, head.Released), prefer(j.MaintenanceResume, head.MaintenanceResume),
			cmp.Compare(p.fairness(j), p.fairness(head)),
			j.QueuedAt.Compare(head.QueuedAt), cmp.Compare(j.ID, head.ID)) < 0 {
			best, head = k, j
		}
	}
	if head == nil {
		return nil
	}
	if g := p.groups[best][1:]; len(g) > 0 {
		p.groups[best] = g
	} else {
		delete(p.groups, best)
	}
	return head
}

func (p *pass) place(j *Job, plan *Plan) {
	// A job at its project's limit can still build its environment ahead,
	// in its rank's turn for the build.
	limit := p.policy.Projects[j.Project].MaxConcurrent
	capped := limit > 0 && p.active[j.Project] >= limit
	var best *route
	var why Reason
	routes := make(map[*room]*route)
	reasons := make(map[*room]Reason)
	for _, r := range p.rooms {
		rt, reason := p.fit(j, r)
		routes[r], reasons[r] = rt, reason
		if reason.Kind == "" {
			if (!capped || rt.prepare) && (best == nil || p.better(j, rt, best)) {
				best = rt
			}
		} else if why.Kind == "" || weight(reason.Kind) > weight(why.Kind) {
			why = reason
		}
	}
	if capped {
		if best != nil {
			p.apply(j, best, plan)
		}
		plan.Waiting[j.ID] = Reason{Kind: WaitingForRoom, Code: "project_limit", Need: float64(limit), Free: 0,
			Detail: "its project runs its limit of " + trim(float64(limit)) + " at once"}
		return
	}
	if best != nil {
		p.apply(j, best, plan)
		return
	}
	if why.Kind == "" {
		why = cannot("no_machine", "", "no machine has reported")
	}
	if r := p.release(j, routes, reasons, plan); r != nil {
		why = Reason{Kind: StartingSoon, Code: "release", Machine: r.m.ID, Detail: "lower-tier work is releasing its room"}
	} else if r := p.yield(j, routes, reasons, plan); r != nil {
		why = Reason{Kind: StartingSoon, Code: "move", Machine: r.m.ID, Detail: "portable work is moving off the only machine that can run it"}
	} else if r := p.reclaim(j, routes, reasons, plan); r != nil {
		why = Reason{Kind: StartingSoon, Code: "rank", Machine: r.m.ID, Detail: "lower-ranked work is saving and moving for it"}
	} else {
		p.fence(j, routes, reasons)
	}
	plan.Waiting[j.ID] = why
}

func weight(k Wait) int {
	switch k {
	case StartingSoon, Preparing:
		return 4
	case WaitingForRoom:
		return 3
	case NeedsOwner:
		return 2
	}
	return 1
}

// better is the queue's route order (compareRoutes) over the facts the
// snapshot carries: the least valuable machine (MY-18), then the measured
// faster route, a warm shared-input cache, no preparation, and the smaller
// machine.
func (p *pass) better(j *Job, a, b *route) bool {
	runtime := func(rt *route) time.Duration {
		if rt.size.durationKnow {
			return rt.size.duration
		}
		return 0
	}
	ra, rb := runtime(a), runtime(b)
	return cmp.Or(cmp.Compare(a.r.scarcity(a.backend == "cpu"), b.r.scarcity(b.backend == "cpu")),
		prefer(ra > 0, rb > 0), cmp.Compare(ra, rb), prefer(warm(j, a.r.m), warm(j, b.r.m)),
		prefer(!a.prepare, !b.prepare), cmp.Compare(a.r.m.RAM.Capacity, b.r.m.RAM.Capacity), cmp.Compare(a.r.m.ID, b.r.m.ID)) < 0
}

// warm reports a machine that holds every shared input the job reads.
func warm(j *Job, m *Machine) bool {
	return len(j.SharedInputs) > 0 && subset(j.SharedInputs, m.Cached)
}

func (p *pass) apply(j *Job, rt *route, plan *Plan) {
	r := rt.r
	fence := Fence{Revision: p.rev, Machine: r.m.ID, Session: r.m.Session, Job: j.ID}
	if rt.prepare {
		r.cores--
		r.preparing[j.Environment] = true
		prep := Prepare{Job: j.ID, Machine: r.m.ID, Environment: j.Environment, Cores: 1, Fence: fence}
		if rt.setup != nil {
			prep.Device = rt.setup.ID
			r.reserveSetup(rt.setup.ID)
		}
		plan.Prepares = append(plan.Prepares, prep)
		plan.Waiting[j.ID] = Reason{Kind: Preparing, Code: "preparing", Machine: r.m.ID, Detail: "its environment is being prepared"}
		return
	}
	p.active[j.Project]++
	p.starts[p.serviceKey(j)]++
	start := Start{Job: j.ID, Machine: r.m.ID, Platform: rt.platform, Cores: rt.cores, RAM: rt.ram, Card: rt.cardE,
		PriorPeak: rt.size.prior, Measured: rt.measured, Fence: fence}
	for _, c := range rt.cards {
		start.Devices = append(start.Devices, c.ID)
	}
	p.take(j, rt)
	plan.Starts = append(plan.Starts, start)
}

// take debits a route's resources from its machine as a holder of this pass.
func (p *pass) take(j *Job, rt *route) {
	r := rt.r
	h := &holder{job: j, tier: p.tiers[j.ID], cores: rt.cores, charge: rt.ram, ram: rt.ram, expected: rt.ram, whole: j.Needs.Exclusive == "host",
		alone: rt.alone, start: p.now, cards: make(map[string]float64), cardUse: make(map[string]float64), pass: true}
	r.ram -= rt.ram
	whole := holdsCardsWhole(j, rt.platform, len(rt.cards), rt.measured)
	for _, c := range rt.cards {
		if !c.Unified {
			c.slack -= rt.cardE
			c.holders++
			c.exclusive = c.exclusive || whole
			h.cards[c.ID] = rt.cardE
		}
	}
	r.disk -= j.Needs.Scratch
	r.debit(h)
}

// route is one way a job can run on one machine. fit fills it whenever the
// machine can ever run the job, even when it can't start now.
type route struct {
	r        *room
	backend  string
	unified  bool
	platform string
	size     size
	cores    int
	ram      float64
	cardE    float64
	cardN    int
	cardMin  float64     // The declared card floor, per card.
	measured bool        // It spends a measured pool (the queue's measuredRAMOffer).
	usable   []*cardRoom // Cards it may use here.
	cards    []*cardRoom
	prepare  bool
	setup    *cardRoom // The card a device setup runs on.
	alone    bool      // It needs the machine to itself.
}

func (p *pass) fit(j *Job, r *room) (*route, Reason) {
	m, n := r.m, j.Needs
	switch {
	case n.Pin.Machine != "" && n.Pin.Machine != m.ID:
		return nil, cannot("pin", m.ID, "pinned to "+n.Pin.Machine)
	case !targets(n, m):
		return nil, cannot("target", m.ID, "no build for "+m.OS+"/"+m.Arch)
	case !subset(n.Isolation, m.Isolation):
		return nil, cannot("isolation", m.ID, "can't isolate it as required")
	}
	rt := &route{r: r, backend: "cpu", cores: max(1, n.Cores)}
	if len(n.Backends) > 0 {
		matched := false
		var off *cardRoom
		for _, c := range r.cards {
			if !accepts(n.Backends, c.Backend) || n.Pin.Device != "" && c.ID != n.Pin.Device {
				continue
			}
			matched = true
			if c.Off {
				off = c
				continue
			}
			rt.usable = append(rt.usable, c)
		}
		if !matched {
			return nil, cannot("backend", m.ID, "no accepted accelerator")
		}
		if len(rt.usable) == 0 {
			return nil, Reason{Kind: NeedsOwner, Code: "card_off", Machine: m.ID, Detail: "card " + off.ID + " is out: " + off.OffReason}
		}
		rt.backend, rt.unified = rt.usable[0].Backend, rt.usable[0].Unified
	}
	rt.platform = m.platform(rt.backend, rt.unified)
	rt.size = expectedSize(j, rt.platform)
	if m.Cores > 0 && rt.cores > m.Cores {
		return nil, cannot("cores", m.ID, "needs more cores than it has")
	}
	if need := max(n.MinRAM, known(rt.size.ram, rt.size.ramKnown)); need > m.RAM.Capacity {
		return nil, cannot("memory_capacity", m.ID, "needs "+trim(need)+" GiB, the pool holds "+trim(m.RAM.Capacity))
	}
	if !rt.unified && len(rt.usable) > 0 {
		// A declared size or card floor larger than one card asks for a
		// group; the floor is the group's, shared across its cards.
		rt.cardN = 1
		if total := max(n.CardHint, n.MinCard); n.Pin.Device == "" && total > 0 {
			largest := 0.0
			for _, c := range rt.usable {
				largest = max(largest, c.Capacity)
			}
			rt.cardN = min(len(rt.usable), max(1, int(math.Ceil(total/largest))))
		}
		rt.cardMin = n.MinCard / float64(rt.cardN)
		physical := 0.0
		for _, c := range r.cards {
			if accepts(n.Backends, c.Backend) {
				physical += c.Capacity
			}
		}
		if max(n.CardHint, n.MinCard) > physical || !slices.ContainsFunc(rt.usable, func(c *cardRoom) bool { return c.Capacity >= max(rt.cardMin, known(rt.size.card, rt.size.cardKnown)) }) {
			return nil, cannot("card_capacity", m.ID, "its cards are too small")
		}
		rt.measured = rt.usable[0].Measured && (rt.cardN == 1 || m.MeasuredGroups)
	} else {
		rt.measured = m.RAM.Measured && (rt.backend == "cpu" || m.OS == "darwin")
	}
	// A first run on unified memory, or at its floor on a measured Mac, holds
	// the machine alone until it is measured (the queue's pool custody).
	rt.alone = n.Exclusive == "host" || cold(j, rt.platform) && (rt.unified || rt.measured && m.OS == "darwin")
	if j.Environment != "" && !slices.Contains(m.Environments, j.Environment) {
		if !m.Builder {
			return nil, cannot("environment", m.ID, "can't prepare its environment")
		}
		rt.prepare, rt.cores = true, 1 // A build needs one core (and the device for a device setup).
	}
	if m.Gone {
		return rt, Reason{Kind: NeedsOwner, Code: "machine_off", Machine: m.ID, Detail: "the machine is off limits"}
	}
	if m.Silent {
		return rt, Reason{Kind: WaitingForRoom, Code: "silent", Machine: m.ID, Detail: "the machine missed its check-in"}
	}
	if until := n.AvoidUntil[m.ID]; until.After(p.now) {
		return rt, Reason{Kind: WaitingForRoom, Code: "host_cooldown", Machine: m.ID, Until: until, Detail: "it failed here; retries elsewhere first"}
	}
	if y := j.Yield; y != nil && y.Machine == m.ID && p.jobs[y.Demand] != nil {
		return rt, Reason{Kind: WaitingForRoom, Code: "yielded", Machine: m.ID, Detail: "it moved off this machine for " + y.Demand}
	}
	if reason := p.room(j, rt); reason.Kind != "" {
		return rt, reason
	}
	for _, f := range r.fences {
		if !p.allows(f, j, rt) {
			return rt, Reason{Kind: WaitingForRoom, Code: "ranked_ahead", Machine: m.ID, Detail: "kept for higher-ranked " + f.job.ID}
		}
	}
	return rt, Reason{}
}

// room checks what is free now and fills the sizes the route starts with.
func (p *pass) room(j *Job, rt *route) Reason {
	r, m, n := rt.r, rt.r.m, j.Needs
	if h := r.whole(); h != nil && !(rt.prepare && !h.whole) {
		if h.alone && !h.whole {
			return Reason{Kind: WaitingForRoom, Code: "solitary", Machine: m.ID, Detail: "a first run holds it alone until it is measured"}
		}
		return Reason{Kind: WaitingForRoom, Code: "whole_host", Machine: m.ID, Detail: "a whole-host job holds it"}
	}
	if n.Exclusive == "host" && (len(r.holders) > 0 || len(r.preparing) > 0) {
		return Reason{Kind: WaitingForRoom, Code: "whole_host", Machine: m.ID, Detail: "waits for the machine to empty"}
	}
	if rt.alone && !rt.prepare && len(r.holders) > 0 {
		return Reason{Kind: WaitingForRoom, Code: "solitary", Machine: m.ID, Detail: "a first run here starts alone"}
	}
	if rt.prepare {
		return p.build(j, rt)
	}
	if r.setup != "" && rt.backend != "cpu" {
		return Reason{Kind: WaitingForRoom, Code: "device_setup", Machine: m.ID, Detail: "a device setup holds card " + r.setup}
	}
	if m.Slots > 0 && r.slots < 1 {
		return waitFor("slots", m.ID, 1, float64(max(0, r.slots)), "slots")
	}
	if m.Cores > 0 && r.cores < rt.cores {
		return waitFor("cores", m.ID, float64(rt.cores), float64(max(0, r.cores)), "cores")
	}
	if r.hasDisk && r.disk < n.Scratch || r.hasDisk && r.disk < 0 {
		return waitFor("disk_floor", m.ID, n.Scratch, max(0, r.disk), "GiB of disk above the floor")
	}
	if !r.known {
		return Reason{Kind: WaitingForRoom, Code: "memory_unknown", Machine: m.ID, Detail: "no fresh memory reading"}
	}
	slack := r.capped()
	switch {
	case rt.size.ramKnown:
		// A declared floor beats a learned size (applyMinimum).
		need := max(rt.size.ram, n.MinRAM)
		if slack < need {
			return waitFor("memory", m.ID, need, slack, "GiB")
		}
		rt.ram = need
	case rt.measured:
		// A first run on a measured route starts at its floor; the worker's
		// samples and stops hold the rest (memory v2 R6, measured offer).
		need := max(n.MinRAM, rt.size.prior, minimumRAM)
		if slack < need {
			return waitFor("memory", m.ID, need, slack, "GiB")
		}
		rt.ram = need
	case m.RAM.Declared:
		// A worker that doesn't sample attempts charges the declared size
		// for the whole run; an earlier attempt's peak is its floor.
		need := declared(j, rt)
		if slack < need {
			return waitFor("memory", m.ID, need, slack, "GiB")
		}
		rt.ram = need
	default:
		// A first run takes what nobody has claimed (R6).
		need := max(n.MinRAM, rt.size.prior)
		if slack <= 0 || slack < need {
			return waitFor("memory", m.ID, max(need, r.reach()), slack, "GiB")
		}
		rt.ram = slack
	}
	if rt.backend == "cpu" {
		return Reason{}
	}
	if rt.unified {
		rt.cards = rt.usable[:1]
		return Reason{}
	}
	var fits []*cardRoom
	for _, c := range rt.usable {
		if !c.known || c.exclusive || n.Exclusive == "device" && c.holders > 0 {
			continue
		}
		// A first run on a card takes it whole (R6); a known size shares.
		if rt.size.cardKnown && c.slack >= max(rt.size.card, rt.cardMin) || !rt.size.cardKnown && c.holders == 0 && c.slack > 0 && c.slack >= rt.cardMin {
			fits = append(fits, c)
		}
	}
	if len(fits) < rt.cardN {
		return waitFor("card", m.ID, float64(rt.cardN), float64(len(fits)), "free cards")
	}
	slices.SortStableFunc(fits, func(a, b *cardRoom) int { return cmp.Or(cmp.Compare(a.slack, b.slack), cmp.Compare(a.ID, b.ID)) })
	rt.cards = fits[:rt.cardN]
	slices.SortFunc(rt.cards, func(a, b *cardRoom) int { return cmp.Compare(a.ID, b.ID) })
	switch {
	case rt.size.cardKnown:
		rt.cardE = max(rt.size.card, rt.cardMin)
	case rt.measured:
		// A measured route starts a first card run at its floor while it
		// holds the card alone.
		rt.cardE = max(rt.cardMin, minimumRAM)
	default:
		// Elsewhere it is charged the whole card: a failed allocation can
		// land on a co-tenant (R6).
		rt.cardE = rt.cards[0].Capacity
	}
	return Reason{}
}

// build checks a preparation's own needs: the worker's one build turn, a
// core and the disk floor, and for a device setup its card with no other
// accelerator work on the worker, which runs the setup alone.
func (p *pass) build(j *Job, rt *route) Reason {
	r, m := rt.r, rt.r.m
	switch {
	case r.preparing[j.Environment]:
		return Reason{Kind: Preparing, Code: "preparing", Machine: m.ID, Detail: "its environment is being prepared"}
	case len(r.preparing) > 0:
		return Reason{Kind: WaitingForRoom, Code: "build_turn", Machine: m.ID, Detail: "another environment is being prepared there"}
	case m.Cores > 0 && r.cores < 1:
		return waitFor("cores", m.ID, 1, float64(max(0, r.cores)), "cores")
	case r.hasDisk && r.disk < 0:
		return waitFor("disk_floor", m.ID, 0, 0, "GiB of disk above the floor")
	}
	if !j.SetupOnDevice || rt.backend == "cpu" || rt.unified {
		return Reason{}
	}
	rt.setup = rt.usable[0]
	for _, c := range rt.usable {
		if c.holders == 0 {
			rt.setup = c
			break
		}
	}
	if rt.setup.holders > 0 || r.devices(rt.setup.ID) {
		return waitFor("card", m.ID, 1, 0, "free cards")
	}
	rt.cards = []*cardRoom{rt.setup}
	return Reason{}
}

// declared is the charge on a pool whose worker doesn't sample attempts.
func declared(j *Job, rt *route) float64 {
	need := max(j.Needs.HostRAM, j.Needs.MinRAM, rt.size.prior, minimumRAM)
	if rt.unified {
		need += j.Needs.CardHint
	}
	return need
}

// minimumRAM is the smallest charge anything starts with (the queue's
// minimumHostMemoryGB, 64 KiB).
const minimumRAM = 65536.0 / (1 << 30)

func known(v float64, ok bool) float64 {
	if ok {
		return v
	}
	return 0
}

func targets(n Needs, m *Machine) bool {
	if n.Pin.Target != "" && n.Pin.Target != m.OS+"/"+m.Arch {
		return false
	}
	return len(n.Targets) == 0 || slices.ContainsFunc(n.Targets, func(t Target) bool {
		return (t.OS == "" || t.OS == m.OS) && (t.Arch == "" || t.Arch == m.Arch)
	})
}

func accepts(backends []string, backend string) bool {
	return backend != "cpu" && (slices.Contains(backends, "any") || slices.Contains(backends, backend))
}

func subset(need, have []string) bool {
	for _, s := range need {
		if !slices.Contains(have, s) {
			return false
		}
	}
	return true
}

// resumes reports whether a checkpoint proven on these platforms
// ("os/arch/backend") resumes on a route's platform.
func resumes(proven []string, platform string) bool {
	return slices.ContainsFunc(proven, func(p string) bool { return platform == p || strings.HasPrefix(platform, p+"/") })
}
