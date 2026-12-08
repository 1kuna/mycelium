package placement

import (
	"cmp"
	"fmt"
	"iter"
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
	now      time.Time
	policy   Policy
	rev      uint64
	rooms    []*room
	jobs     map[string]*Job
	tiers    map[string]int
	active   map[string]ProjectUsage // Live attempts and this pass's starts, per project.
	service  map[serviceKey]float64  // Recent service plus live attempts (fair share).
	starts   map[serviceKey]int      // This pass's starts per project, tier and resource family.
	groups   map[groupKey][]*Job
	waiting  map[string]bool // Ready jobs without an attempt.
	scarcity map[string]int
	// only is the one machine a waiting job can start on now, and demand how
	// many waiting jobs have that machine as their only opening (openings): other work
	// leaves it for them (the queue's pending.only and placement.demand).
	first    map[string][]float64 // R6's first runs by sizing platform.
	only     map[string]string
	openings map[string]int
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
		active: make(map[string]ProjectUsage), service: make(map[serviceKey]float64), starts: make(map[serviceKey]int),
		groups: make(map[groupKey][]*Job), waiting: make(map[string]bool), scarcity: scarcities(s.Machines),
		only: make(map[string]string), openings: make(map[string]int), first: s.FirstRuns}
	plan := Plan{Revision: s.Revision, Waiting: make(map[string]Reason), Here: make(map[string]map[string]Reason)}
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
			p.recordActive(j)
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
	for i := range s.Retained {
		retained := &s.Retained[i]
		if r := byID[retained.Attempt.Machine]; r != nil {
			j := &retained.Job
			r.hold(j, &retained.Attempt, s.Policy.tierIndex(j.Project, j.Class), p.now)
		}
	}
	for _, r := range p.rooms {
		for i := range r.m.Preparing {
			prep := &r.m.Preparing[i]
			j := &Job{ID: prep.Job, Project: prep.Project, Class: prep.Class, PreemptionCount: prep.PreemptionCount}
			r.holdPreparation(j, prep, s.Policy.tierIndex(j.Project, j.Class), false)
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
		slices.SortFunc(g, compareQueueOrder)
	}
	p.memoryStops(&plan)
	for _, g := range p.groups {
		for _, j := range g {
			var open []string
			for _, r := range p.rooms {
				if _, reason := p.fitKeeping(j, r, nil, true); reason.Kind == "" {
					open = append(open, r.m.ID)
				}
			}
			if len(open) == 1 {
				p.only[j.ID] = open[0]
				p.openings[open[0]]++
			}
		}
	}
	for j := p.next(); j != nil; j = p.next() {
		if m := p.only[j.ID]; m != "" {
			p.openings[m]--
		}
		p.place(j, &plan)
	}
	// A paused job's reasons are where it could start once resumed.
	for _, j := range p.jobs {
		if j.Paused && j.live() == nil {
			here := make(map[string]Reason, len(p.rooms))
			for _, r := range p.rooms {
				_, here[r.m.ID] = p.fit(j, r)
			}
			plan.Here[j.ID] = here
		}
	}
	plan.own()
	return plan
}

func compareQueueOrder(a, b *Job) int {
	return cmp.Or(prefer(a.ReleasedMove, b.ReleasedMove), prefer(a.MaintenanceResume, b.MaintenanceResume),
		prefer(a.Continuation, b.Continuation), prefer(!a.Deadline.IsZero(), !b.Deadline.IsZero()),
		a.Deadline.Compare(b.Deadline), cmp.Compare(b.Front, a.Front), a.QueuedAt.Compare(b.QueuedAt), cmp.Compare(a.ID, b.ID))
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

type rank struct {
	tier   int
	weight float64
}

func (a rank) compare(b rank) int {
	return cmp.Or(cmp.Compare(a.tier, b.tier), cmp.Compare(b.weight, a.weight))
}

func (p *pass) rank(j *Job) rank {
	return rank{p.tiers[j.ID], p.weight(j.Project)}
}

func (p *pass) holderRank(h *holder) rank {
	if h.buildDemand != nil {
		return p.rank(h.buildDemand)
	}
	return rank{h.tier, p.weight(h.job.Project)}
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
// admission line and governs it. Among equal ranks, a released scarce-host
// move, maintenance resume, fair share and age decide.
func (p *pass) next() *Job {
	var best groupKey
	var head *Job
	for k, g := range p.groups {
		j := g[0]
		if head == nil || cmp.Or(p.rank(j).compare(p.rank(head)),
			prefer(j.ReleasedMove, head.ReleasedMove), prefer(j.MaintenanceResume, head.MaintenanceResume),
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

func (p *pass) recordActive(j *Job) {
	usage := p.active[j.Project]
	usage.Add(j.Experiment, j.DeclaredCardGB)
	p.active[j.Project] = usage
}

func (p *pass) place(j *Job, plan *Plan) {
	// A job at its project's limit can still build its environment ahead,
	// in its rank's turn for the build.
	hold := p.policy.ProjectHold(*j, p.active[j.Project])
	capped := hold.Kind != ""
	var best *route
	var why Reason
	routes := make(map[*room]*route)
	reasons := make(map[*room]Reason)
	here := make(map[string]Reason, len(p.rooms))
	plan.Here[j.ID] = here
	for _, r := range p.rooms {
		rt, reason := p.fit(j, r)
		routes[r], reasons[r], here[r.m.ID] = rt, reason, reason
		if reason.Kind == "" {
			if (!capped || rt.prepare) && (best == nil || p.better(j, rt, best, false)) {
				best = rt
			}
		} else if nearer(reason, why) {
			why = reason
		}
	}
	if capped {
		if best != nil {
			p.apply(j, best, plan)
		}
		plan.Waiting[j.ID] = hold
		return
	}
	if best != nil {
		p.apply(j, best, plan)
		if best.prepare {
			p.fence(j)
		}
		return
	}
	if why.Kind == "" {
		why = cannot("no_machine", "", "no machine has reported")
	}
	// Room being freed for it is claimed; it is also a head where it could
	// start sooner without those stops.
	if r := p.release(j, routes, reasons, plan); r != nil {
		why = Reason{Kind: StartingSoon, Code: "release", Machine: r.m.ID, By: r.releasedBy(p.now), Detail: "lower-tier work is releasing its room"}
	} else if r := p.yield(j, routes, reasons, plan); r != nil {
		why = Reason{Kind: StartingSoon, Code: "move", Machine: r.m.ID, By: r.releasedBy(p.now), Detail: "portable work is moving off the only machine that can run it"}
	} else if r := p.reclaim(j, routes, reasons, plan); r != nil {
		why = Reason{Kind: StartingSoon, Code: "rank", Machine: r.m.ID, By: r.releasedBy(p.now), Detail: "lower-ranked work is saving and moving for it"}
	}
	if fenced := p.fence(j); fenced.Kind != "" && weight(fenced.Kind) >= weight(why.Kind) {
		why = fenced
		if h := here[fenced.Machine]; h.Kind != "" {
			h.By = fenced.By
			here[fenced.Machine] = h
		}
	}
	plan.Waiting[j.ID] = why
}

// nearer reports whether a job's reason on one machine, a, is nearer its
// start than b: a weightier kind, or between equals, a machine whose hardware
// runs the job over one without it (a "can't run anywhere" names the machine
// that could, and what it lacks).
func nearer(a, b Reason) bool {
	if b.Kind == "" || weight(a.Kind) != weight(b.Kind) {
		return b.Kind == "" || weight(a.Kind) > weight(b.Kind)
	}
	return b.lacksHardware() && !a.lacksHardware()
}

// lacksHardware is a machine views rules out before any route: another
// pin, OS or architecture, isolation or accelerator.
func (r Reason) lacksHardware() bool {
	return r.Kind == CannotRun && slices.Contains([]string{"pin", "target", "isolation", "backend"}, r.Code)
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
// snapshot carries: declared sizes that fit now, fewer jobs that can open
// only there (C80), the least scarce machine (MY-18, projectScarcity), a
// CPU route off a machine with cards, the measured faster route, a warm
// shared-input cache, no preparation, the smaller machine, then its ID.
// For a start later (a head), the first two describe only the room now, so
// the order starts from scarcity (seed 4845: a head steered off the machine
// by this pass's openings was kept where Place didn't start it).
func (p *pass) better(j *Job, a, b *route, later bool) bool {
	runtime := func(rt *route) time.Duration {
		if rt.size.durationKnow {
			return rt.size.duration
		}
		return 0
	}
	scarcity := func(rt *route) int {
		v := p.scarcity[rt.r.m.ID]
		if rt.backend == "cpu" && len(rt.r.m.Cards) > 0 {
			v++
		}
		return v
	}
	ra, rb := runtime(a), runtime(b)
	now := 0
	if !later {
		now = cmp.Or(prefer(a.hintsFit, b.hintsFit), cmp.Compare(p.openings[a.r.m.ID], p.openings[b.r.m.ID]))
	}
	return cmp.Or(prefer(!a.fallback, !b.fallback), now, cmp.Compare(scarcity(a), scarcity(b)),
		prefer(ra > 0, rb > 0), cmp.Compare(ra, rb), prefer(warm(j, a.r.m), warm(j, b.r.m)),
		prefer(!a.prepare, !b.prepare), cmp.Compare(a.r.m.MemoryTotal, b.r.m.MemoryTotal), cmp.Compare(a.r.m.ID, b.r.m.ID)) < 0
}

// scarcities is each machine's scarce-host value (projectScarcity): for
// each card backend it has, how many reporting machines lack that backend.
// A departed machine or an out card supplies nothing.
func scarcities(machines []Machine) map[string]int {
	supply := map[string]int{}
	has := make([]map[string]bool, len(machines))
	for i, m := range machines {
		has[i] = map[string]bool{}
		for _, c := range m.Cards {
			if m.Gone || c.Off || has[i][c.Backend] {
				continue
			}
			has[i][c.Backend] = true
			supply[c.Backend]++
		}
	}
	out := map[string]int{}
	for i, m := range machines {
		for b := range has[i] {
			out[m.ID] = max(out[m.ID], len(machines)-supply[b])
		}
	}
	return out
}

// warm reports a machine that holds every shared input the job reads.
func warm(j *Job, m *Machine) bool {
	return len(j.SharedInputs) > 0 && subset(j.SharedInputs, m.Cached)
}

func (p *pass) apply(j *Job, rt *route, plan *Plan) {
	r := rt.r
	fence := Fence{Revision: p.rev, Machine: r.m.ID, Session: r.m.Session, Job: j.ID}
	if rt.prepare {
		prep := Prepare{Job: j.ID, Machine: r.m.ID, Environment: rt.recipe, Backend: rt.backend, Cores: rt.cores, Fence: fence}
		if len(rt.usable) > 0 {
			prep.Target = rt.usable[0].ID
		}
		if rt.setup != nil {
			prep.Device, prep.Target = rt.setup.ID, rt.setup.ID
		}
		r.holdPreparation(j, &Preparation{Environment: rt.recipe, Job: j.ID, Cores: rt.cores, Device: prep.Device,
			Whole: r.m.SharedHost}, p.tiers[j.ID], true)
		plan.Prepares = append(plan.Prepares, prep)
		plan.Waiting[j.ID] = Reason{Kind: Preparing, Code: "preparing", Machine: r.m.ID, Detail: "its environment is being prepared"}
		return
	}
	p.recordActive(j)
	p.starts[p.serviceKey(j)]++
	start := Start{Job: j.ID, Machine: r.m.ID, Platform: rt.platform, Cores: rt.cores, RAM: rt.ram, Card: rt.cardE,
		PriorPeak: rt.size.prior, Measured: rt.measured, Solitary: rt.alone, MinimumRAM: rt.minRAM, RAMEvidence: cmp.Or(rt.size.evidence, "unknown"), Fence: fence}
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
	if rt.size.durationKnow {
		h.end = p.now.Add(rt.size.duration)
	}
	r.ram -= rt.ram
	whole := holdsCardsWhole(j, rt.platform, len(rt.cards), rt.measured)
	for _, c := range rt.cards {
		c.join(rt.cardE, h.tier, whole)
		h.exclusive = whole
		h.cards[c.ID] = rt.cardE
	}
	r.disk -= j.Needs.Scratch
	r.batchOffered = true
	r.debit(h)
}

// route is one way a job can run on one machine. fit fills it whenever the
// machine can ever run the job, even when it can't start now.
type route struct {
	r            *room
	backend      string
	unified      bool
	platform     string
	size         size
	cores        int
	ram          float64
	cardE        float64
	cardN        int
	cardMin      float64     // The declared card floor, per card.
	minRAM       float64     // The declared RAM floor; on unified memory the card floor too.
	measured     bool        // It spends a measured pool (the queue's measuredRAMOffer).
	usable       []*cardRoom // Cards it may use here.
	cards        []*cardRoom
	prepare      bool
	recipe       string
	dependencies []string
	build        *holder // The preparation holding the worker's build turn.
	variant      *route  // The target variant shared by these card counts.
	reservation  Reason
	needs        Needs
	setup        *cardRoom // The card a device setup runs on.
	alone        bool      // It needs the machine to itself.
	hintsFit     bool      // Its declared sizes fit what is free there now.
	fallback     bool      // GPU work's opted-in CPU route: taken only when no card route starts.
}

// fit is the best route the job has on the machine. Each card backend is its
// own view of the machine (the queue's machineTargets), so a job never
// carries one backend's platform onto another's card. Among views that can
// start now the queue's variant order picks: fewer cards, then the lowest
// variant ID (backend, then card). Fences are checked card by card, so a
// flexible job takes an idle sibling before it waits on a fenced card.
func (p *pass) fit(j *Job, r *room) (*route, Reason) {
	return p.fitKeeping(j, r, nil, false)
}

func (p *pass) fitKeeping(j *Job, r *room, preserves func(*route) Reason, rankBuilds bool) (*route, Reason) {
	rts, whys, why := p.views(j, r, preserves)
	if why.Kind != "" {
		return nil, why
	}
	var best, near, groupBest *route
	keepGroup := func() {
		if groupBest != nil && (best == nil || variantBefore(groupBest, best)) {
			best = groupBest
		}
		groupBest = nil
	}
	for i, rt := range rts {
		reason := whys[i]
		// In the openings scan, give each live build the best rank it serves.
		// Recompute from the build owner's rank on every snapshot.
		if rankBuilds && rt != nil && rt.sharesBuild() && (reason.Kind == Preparing || reason.Code == "host_cooldown") &&
			p.rank(j).compare(p.holderRank(rt.build)) < 0 {
			rt.build.buildDemand = j
		}
		if rt != nil && groupBest != nil && rt.variant != groupBest.variant {
			keepGroup()
		}
		switch {
		case rt == nil:
			why = cmp.Or(why, reason)
		case reason.Kind == "":
			if groupBest == nil || rt.hintsFit && !groupBest.hintsFit {
				groupBest = rt
			}
		case near == nil || weight(reason.Kind) > weight(why.Kind) ||
			rt.variant == near.variant && reason.Code == "memory" && why.Code == "memory" && reason.Need < why.Need:
			near, why = rt, reason
		}
	}
	keepGroup()
	if best != nil {
		return best, Reason{}
	}
	return near, why
}

// views is each backend's route on the machine and why it can't start now,
// or why the machine can never run the job.
func (p *pass) views(j *Job, r *room, preserves func(*route) Reason) ([]*route, []Reason, Reason) {
	m, n := r.m, j.Needs
	if why, barred := j.Barred[m.ID]; barred {
		return nil, nil, why
	}
	switch {
	case n.Pin.Machine != "" && n.Pin.Machine != m.ID:
		return nil, nil, cannot("pin", m.ID, "pinned to "+n.Pin.Machine)
	case !targets(n, m):
		return nil, nil, cannot("target", m.ID, "no build for "+m.OS+"/"+m.Arch)
	case !subset(n.Isolation, m.Isolation):
		return nil, nil, cannot("isolation", m.ID, "can't isolate it as required")
	}
	var bases []*route
	var veto Reason
	targets := j.Routes[m.ID]
	recipe := func(id string) string {
		if targets == nil && !slices.Contains(m.Environments, j.Environment) {
			return j.Environment
		}
		return targets[id].Preparation
	}
	needs := func(id string) Needs {
		resources := targets[id].Resources
		n := n
		if resources.Cores > 0 {
			n.Cores, n.HostRAM, n.MinRAM, n.MinCard, n.CardHint = resources.Cores, resources.HostRAM, resources.MinRAM, resources.MinCard, resources.CardHint
		}
		return n
	}
	cpu := func(fallback bool) {
		if reason := targets[""].Barred; reason.Kind != "" {
			veto = reason
		} else {
			bases = append(bases, &route{r: r, backend: "cpu", fallback: fallback, recipe: recipe(""), dependencies: targets[""].RequiredRecipes, reservation: targets[""].Reservation, needs: needs("")})
		}
	}
	if len(n.Backends) == 0 {
		cpu(false)
	} else {
		type variant struct {
			backend, recipe string
			unified         bool
			resources       TargetResources
			reserved        bool
		}
		by := map[variant]*route{}
		var off *cardRoom
		for _, c := range r.cards {
			if !accepts(n.Backends, c.Backend) || n.Pin.Device != "" && c.ID != n.Pin.Device {
				continue
			}
			if c.Off {
				off = cmp.Or(off, c)
				continue
			}
			if reason := targets[c.ID].Barred; reason.Kind != "" {
				veto = cmp.Or(veto, reason)
				continue
			}
			reservation := targets[c.ID].Reservation
			key := variant{backend: c.Backend, unified: c.Unified, recipe: recipe(c.ID), resources: targets[c.ID].Resources, reserved: reservation.Kind != ""}
			if by[key] == nil {
				by[key] = &route{r: r, backend: c.Backend, unified: c.Unified, recipe: key.recipe, dependencies: targets[c.ID].RequiredRecipes, reservation: reservation, needs: needs(c.ID)}
				bases = append(bases, by[key])
			}
			by[key].usable = append(by[key].usable, c)
		}
		slices.SortFunc(bases, func(a, b *route) int { return cmp.Compare(a.backend, b.backend) })
		if slices.Contains(n.Backends, "cpu") {
			cpu(true)
		}
		switch {
		case len(bases) == 0 && veto.Kind != "":
			return nil, nil, veto
		case len(bases) == 0 && off == nil:
			return nil, nil, cannot("backend", m.ID, "no accepted accelerator")
		case len(bases) == 0:
			return nil, nil, Reason{Kind: NeedsOwner, Code: "card_off", Machine: m.ID, Detail: "card " + off.ID + " is out: " + off.OffReason}
		}
	}
	if len(bases) == 0 {
		return nil, nil, veto
	}
	var rts []*route
	var whys []Reason
	for _, base := range bases {
		counts := []int{1}
		if !base.unified {
			counts = append(counts, groupSizes(base.needs, base.usable)...)
		}
		for _, count := range counts {
			candidate := *base
			candidate.variant = base
			rt, reason := p.shape(j, &candidate, count, preserves)
			rts, whys = append(rts, rt), append(whys, reason)
		}
	}
	return rts, whys, Reason{}
}

// reach is the largest memory pool among machines that offer the route's
// sizing platform (memory v2 R5).
func (p *pass) reach(rt *route) float64 {
	key, reach := sizing(rt.platform), 0.0
	for _, r := range p.rooms {
		m := r.m
		offers := rt.backend == "cpu" || slices.ContainsFunc(m.Cards, func(c Card) bool { return c.Backend == rt.backend && c.Unified == rt.unified })
		if !m.Gone && offers && sizing(m.platform(rt.backend, rt.unified)) == key {
			reach = max(reach, m.RAM.Capacity)
		}
	}
	return reach
}

// variantBefore is the queue's variant order (compareVariants).
func variantBefore(a, b *route) bool {
	ids := func(rt *route) []string {
		out := []string{rt.backend}
		for _, c := range rt.cards {
			out = append(out, c.ID)
		}
		return out
	}
	return cmp.Or(prefer(!a.prepare, !b.prepare), prefer(!a.fallback, !b.fallback), cmp.Compare(len(a.cards), len(b.cards)), slices.Compare(ids(a), ids(b))) < 0
}

// shape checks one card count's hard limits and its fit in the current room.
func (p *pass) shape(j *Job, rt *route, count int, preserves func(*route) Reason) (*route, Reason) {
	r, m, n := rt.r, rt.r.m, rt.needs
	rt.cores = max(1, n.Cores)
	rt.platform = m.platform(rt.backend, rt.unified)
	rt.size = expectedSize(j, rt.platform, count)
	rt.cardN = count
	rt.cardMin = n.MinCard / float64(count)
	rt.minRAM = n.MinRAM
	if rt.unified {
		rt.minRAM += n.MinCard // One pool holds both (the queue's MinimumGB).
		if rt.backend == "cuda" {
			rt.minRAM = max(rt.minRAM, j.UnifiedProductionFloor)
		}
	}
	if m.Cores > 0 && rt.cores > m.Cores {
		return nil, cannot("cores", m.ID, "needs more cores than it has")
	}
	// R5: a raise past the reach, the largest pool on this platform, asks
	// for a whole pool. A reach no larger than what the raise doubled can't
	// do better, so the job waits for a larger pool. Otherwise the job takes
	// a pool alone, from at least what it reached, and is charged all the
	// room it finds there: a pool's free room never reaches its capacity.
	if from := rt.size.raisedFrom; from > 0 {
		if reach := p.reach(rt); rt.size.ram > reach {
			if reach <= from {
				return nil, cannot("memory_capacity", m.ID, "it reached "+trim(from)+" GiB, the largest pool holds "+trim(reach))
			}
			rt.size.ram, rt.size.prior, rt.size.whole, rt.size.evidence = from, max(rt.size.prior, from), true, "reach"
		}
	}
	if need := max(rt.minRAM, known(rt.size.ram, rt.size.ramKnown)); need > m.RAM.Capacity {
		return nil, cannot("memory_capacity", m.ID, "needs "+trim(need)+" GiB, the pool holds "+trim(m.RAM.Capacity))
	}
	if !rt.unified && len(rt.usable) > 0 {
		need := max(rt.cardMin, known(rt.size.card, rt.size.cardKnown))
		eligible, largest := 0, 0.0
		for _, c := range rt.usable {
			largest = max(largest, c.Capacity)
			if c.Capacity >= need {
				eligible++
			}
		}
		if eligible < count {
			detail := "needs " + trim(need) + " GiB of card memory, the largest card holds " + trim(largest)
			if count > 1 {
				detail = "needs " + trim(need) + " GiB on each of " + trim(float64(count)) + " cards, only " + trim(float64(eligible)) + " hold that much"
			}
			return nil, cannot("card_capacity", m.ID, detail)
		}
		rt.measured = rt.usable[0].Measured && (count == 1 || m.MeasuredGroups)
	} else {
		rt.measured = m.RAM.Measured && (rt.backend == "cpu" || m.OS == "darwin")
	}
	if rt.recipe != "" {
		if !m.Builder {
			return nil, cannot("environment", m.ID, "can't prepare its environment")
		}
		rt.prepare, rt.cores = true, 1
		for _, h := range r.holders {
			if h.prep != nil {
				rt.build = h
				break
			}
		}
		if m.SharedHost {
			rt.cores = m.Cores
		}
		rt.size.durationKnow = false
	}
	// Pool custody (poolCustodyConflicts): a first CUDA run on unified memory,
	// or a measured Mac offer at the 64 KiB floor, holds the pool alone; a
	// hard floor or a prior peak sizes it beside others.
	rt.alone = n.Exclusive == "host" || rt.size.whole || rt.backend == "cuda" && rt.unified && !rt.size.ramKnown && rt.size.prior == 0 && j.UnifiedProductionFloor == 0 ||
		rt.measured && m.OS == "darwin" && !rt.size.ramKnown && max(rt.minRAM, rt.size.prior) <= minimumRAM
	switch until := n.AvoidUntil[m.ID]; {
	case m.Gone:
		return rt, Reason{Kind: NeedsOwner, Code: "machine_off", Machine: m.ID, Detail: "the machine has left"}
	case m.Disabled:
		return rt, Reason{Kind: NeedsOwner, Code: "machine_off", Machine: m.ID, Detail: "the machine is off limits"}
	case m.Silent:
		return rt, Reason{Kind: WaitingForRoom, Code: "silent", Machine: m.ID, Owner: OwnerOperator, Clears: "it reports again, or is declared lost", Detail: "the machine missed its check-in"}
	case until.After(p.now):
		return rt, Reason{Kind: WaitingForRoom, Code: "host_cooldown", Machine: m.ID, Until: until, Detail: "it failed here; retries elsewhere first"}
	case j.Yield != nil && j.Yield.Machine == m.ID && p.jobs[j.Yield.Demand] != nil:
		return rt, Reason{Kind: WaitingForRoom, Code: "yielded", Machine: m.ID, Detail: "it moved off this machine for " + j.Yield.Demand}
	}
	eligible, reason := p.room(j, rt)
	if len(rt.usable) > 0 {
		reason.Device = rt.usable[0].ID
	}
	if rt.reservation.Kind != "" {
		return rt, rt.reservation
	}
	if reason.Kind != "" {
		return rt, reason
	}
	count = min(count, len(eligible)) // CPU prepares and payloads have no card; device setup has one.
	if count > 1 {
		slices.SortStableFunc(eligible, func(a, b *cardRoom) int { return cmp.Compare(b.slack, a.slack) })
	}
	var blocked Reason
	for set := range cardGroups(eligible, count) {
		slices.SortFunc(set, func(a, b *cardRoom) int { return cmp.Compare(a.ID, b.ID) })
		rt.cards = set
		rt.cardE = rt.cardCharge()
		rt.hintsFit = p.hintsFit(rt)
		var why Reason
		for i, f := range r.fences {
			if !p.allows(i, j, rt) {
				why = keptFor(r, f)
				break
			}
		}
		if why.Kind == "" && preserves != nil {
			why = preserves(rt)
		}
		if why.Kind == "" {
			return rt, Reason{}
		}
		blocked = cmp.Or(blocked, why)
	}
	rt.cards = nil
	return rt, blocked
}

// equalGuard is how long an equal rank's head waits before its cards, not
// only its RAM, cores and slots, are kept from work of equal rank queued
// after it: one stop grace, the time the queue already gives running work to
// make way. Until then equal ranks may fill the cards it waits for (no
// ruling orders equal ranks, and the queue keeps them only RAM and cores);
// after it, a wide head waits at most its blockers' runs plus that.
const equalGuard = stopGrace

// hintsFit is the queue's memoryHintsFit: a declared size that sizes the
// route (no measurement yet) fits what is free there now.
func (p *pass) hintsFit(rt *route) bool {
	n := rt.needs
	host := n.HostRAM
	if rt.unified {
		host += n.CardHint
	}
	if !rt.measured && !rt.size.ramKnown && host > 0 && (!rt.r.known || host > rt.r.capped()) {
		return false
	}
	if rt.unified || len(rt.cards) == 0 || rt.measured || rt.size.cardKnown || n.CardHint == 0 {
		return true
	}
	least := rt.cards[0].slack
	for _, c := range rt.cards {
		least = min(least, c.slack)
	}
	return n.CardHint <= float64(len(rt.cards))*least
}

// groupSizes are the card counts the queue offers as groups (groupTargets,
// groupFits): n cards only when no fewer cards hold the declared card size
// in equal shares.
func groupSizes(n Needs, usable []*cardRoom) []int {
	total := max(n.CardHint, n.MinCard)
	if n.Pin.Device != "" || total == 0 {
		return nil
	}
	totals := make([]float64, 0, len(usable))
	for _, c := range usable {
		totals = append(totals, c.Capacity)
	}
	slices.SortFunc(totals, func(a, b float64) int { return cmp.Compare(b, a) })
	var out []int
	floor := 0.0
	for k := 2; k <= len(totals); k++ {
		floor = max(floor, float64(k-1)*totals[k-2])
		if total > floor {
			out = append(out, k)
		}
	}
	return out
}

func custodyHolder(h *holder) string {
	if h.pass {
		return "job " + h.job.ID + " about to start"
	}
	return fmt.Sprintf("job %s attempt %d", h.job.ID, h.attempt)
}

// room checks what is free now, fills the RAM the route starts with, and
// returns the eligible cards for the route.
func (p *pass) room(j *Job, rt *route) ([]*cardRoom, Reason) {
	r, m, n := rt.r, rt.r.m, rt.needs
	if h := r.whole(); h != nil && !(rt.prepare && (!h.whole || h.prep != nil)) {
		if h.prep != nil {
			return nil, Reason{Kind: WaitingForRoom, Code: "whole_host", Machine: m.ID, Detail: "a shared-host environment build holds it"}
		}
		if h.alone && !h.whole {
			note := "holds the pool alone"
			if h.execution != nil && h.execution.UnknownSizing {
				note = "whether it needs the pool alone is unknown"
			}
			return nil, Reason{Kind: WaitingForRoom, Code: "solitary", Machine: m.ID, Owner: OwnerWork, Clears: custodyHolder(h) + " releases the pool",
				Detail: "memory pool custody: waiting for " + custodyHolder(h) + " (" + note + ")"}
		}
		return nil, Reason{Kind: WaitingForRoom, Code: "whole_host", Machine: m.ID, Owner: OwnerWork, Clears: custodyHolder(h) + " releases the machine", Detail: "a whole-host job holds it"}
	}
	if rt.prepare {
		reason := p.build(j, rt)
		return rt.cards, reason
	}
	if n.Exclusive == "host" && len(r.holders) > 0 {
		return nil, Reason{Kind: WaitingForRoom, Code: "whole_host", Machine: m.ID, Detail: "waits for the machine to empty"}
	}
	for _, h := range r.holders {
		if h.prep == nil {
			continue
		}
		if rt.backend != "cpu" && h.prep.Device != "" {
			return nil, Reason{Kind: WaitingForRoom, Code: "device_setup", Machine: m.ID, Detail: "a device setup holds card " + h.prep.Device}
		}
	}
	if m.SingleBatch && r.batchOffered {
		return nil, Reason{Kind: WaitingForRoom, Code: "batch_turn", Machine: m.ID, By: m.ReportBy, Detail: "its worker has an offer in this check-in"}
	}
	if m.Slots > 0 && r.slots < 1 {
		return nil, r.waitFor("slots", 1, float64(max(0, r.slots)), "slots")
	}
	if m.Cores > 0 && r.cores < rt.cores {
		return nil, r.waitFor("cores", float64(rt.cores), float64(max(0, r.cores)), "cores")
	}
	if r.hasDisk && r.disk < n.Scratch || r.hasDisk && r.disk < 0 {
		return nil, r.waitFor("disk_floor", n.Scratch, max(0, r.disk), "GiB of disk above the floor")
	}
	if !r.known {
		return nil, Reason{Kind: WaitingForRoom, Code: "memory_unknown", Machine: m.ID, By: m.ReportBy, Detail: "no fresh memory reading"}
	}
	if rt.alone {
		var holders []string
		for _, h := range r.holders {
			if h.prep == nil {
				holders = append(holders, custodyHolder(h))
			}
		}
		if len(holders) > 0 {
			slices.Sort(holders)
			detail := "this job's sizing requires its memory pool alone"
			if j.PressureStopped {
				detail += " (an earlier attempt was stopped for memory pressure)"
			}
			return nil, Reason{Kind: WaitingForRoom, Code: "solitary", Machine: m.ID, Owner: OwnerWork, Clears: strings.Join(holders, ", ") + " release the pool",
				Detail: "memory pool custody: " + detail + "; waiting for " + strings.Join(holders, ", ") + " to release it"}
		}
	}
	slack := r.capped()
	switch {
	case rt.size.whole:
		need := max(rt.size.ram, rt.minRAM)
		if slack <= need {
			return nil, r.waitFor("memory", need, slack, "GiB")
		}
		rt.ram = slack
	case rt.size.ramKnown:
		// A declared floor beats a learned size (applyMinimum).
		need := max(rt.size.ram, rt.minRAM)
		if slack < need {
			return nil, r.waitFor("memory", need, slack, "GiB")
		}
		rt.ram = need
	case rt.measured:
		// A first run on a measured route starts at its floor; the worker's
		// samples and stops hold the rest (memory v2 R6, measured offer).
		need := max(rt.minRAM, rt.size.prior, minimumRAM)
		if slack < need {
			return nil, r.waitFor("memory", need, slack, "GiB")
		}
		rt.ram = need
	case m.RAM.Declared:
		// A worker that doesn't sample attempts charges the declared size
		// for the whole run; an earlier attempt's peak is its floor.
		need := declared(rt)
		if slack < need {
			return nil, r.waitFor("memory", need, slack, "GiB")
		}
		rt.ram = need
	default:
		// R6 without runs: a declared size when it fits and no first run on
		// this platform says otherwise, else the platform's median first
		// run, else what nobody has claimed (the queue's expected).
		hint := n.HostRAM
		if rt.unified {
			hint += n.CardHint
		}
		first := p.first[sizing(rt.platform)]
		need := max(rt.minRAM, rt.size.prior)
		switch {
		case hint > 0 && hint <= slack && len(first) == 0:
			need = max(need, hint)
		case len(first) > 0:
			need = max(need, median(first))
			rt.size.evidence = "platform"
		default:
			if slack <= 0 || slack < need {
				return nil, r.waitFor("memory", max(need, r.reach()), slack, "GiB")
			}
			rt.ram = slack
			break
		}
		if rt.ram == 0 {
			if slack < need {
				return nil, r.waitFor("memory", need, slack, "GiB")
			}
			rt.ram = need
		}
	}
	switch {
	case rt.backend == "cpu":
		return nil, Reason{}
	case rt.unified:
		tier := p.tiers[j.ID]
		var eligible []*cardRoom
		for _, c := range rt.usable {
			if c.exclusive || c.stopping > 0 || n.Exclusive == "device" && c.holders > 0 ||
				isolatesTiers(c.Backend) && slices.ContainsFunc(c.tiers, func(t int) bool { return t != tier }) {
				continue
			}
			eligible = append(eligible, c)
		}
		if len(eligible) == 0 {
			return nil, r.waitFor("card", 1, 0, "free cards")
		}
		return eligible, Reason{}
	}
	tier := p.tiers[j.ID]
	free := func(c *cardRoom) bool {
		// Tier isolation (deviceTiersSettled): on CUDA and XPU nothing starts
		// on a card beside a different tier's holder. A newcomer joins only
		// running holders that share (deviceCoTenants, cardSettled).
		if !c.known || c.exclusive || c.stopping > 0 || n.Exclusive == "device" && c.holders > 0 ||
			isolatesTiers(c.Backend) && slices.ContainsFunc(c.tiers, func(t int) bool { return t != tier }) {
			return false
		}
		if c.Capacity < rt.cardMin || rt.cardN > 1 && !rt.measured && c.holders > 0 {
			return false
		}
		trial := *rt
		trial.cards = []*cardRoom{c}
		charge := trial.cardCharge()
		if rt.size.cardKnown {
			return c.slack >= charge
		}
		// A first run takes the card alone. Charged the whole card, it needs
		// only some room free; a declared or measured charge must fit.
		if charge >= c.Capacity {
			charge = 0
		}
		return c.holders == 0 && c.slack > 0 && c.slack >= max(rt.cardMin, charge)
	}
	var eligible []*cardRoom
	for _, c := range rt.usable {
		if free(c) {
			eligible = append(eligible, c)
		}
	}
	if len(eligible) < rt.cardN {
		return nil, r.waitFor("card", float64(rt.cardN), float64(len(eligible)), "free cards")
	}
	return eligible, Reason{}
}

// cardGroups visits combinations in the caller's card order so it can
// stop once a group preserves every earlier reservation.
func cardGroups[C any](cards []C, count int) iter.Seq[[]C] {
	return func(yield func([]C) bool) {
		if count > len(cards) {
			return
		}
		if count == 0 {
			yield(nil)
			return
		}
		indices := make([]int, count)
		for i := range indices {
			indices[i] = i
		}
		for {
			group := make([]C, count)
			for i, index := range indices {
				group[i] = cards[index]
			}
			if !yield(group) {
				return
			}
			i := count - 1
			for i >= 0 && indices[i] == len(cards)-count+i {
				i--
			}
			if i < 0 {
				return
			}
			indices[i]++
			for k := i + 1; k < count; k++ {
				indices[k] = indices[k-1] + 1
			}
		}
	}
}

// cardCharge is the per-card charge a route starts with.
func (rt *route) cardCharge() float64 {
	switch {
	case rt.unified || len(rt.cards) == 0:
		return 0
	case rt.size.cardKnown:
		return max(rt.size.card, rt.cardMin)
	case rt.measured:
		// A measured route starts a first card run at its floor while it
		// holds the card alone.
		return max(rt.cardMin, minimumRAM)
	case rt.r.m.RAM.Declared || rt.cardN > 1 && !rt.measured:
		// The declared card size's equal share, within what the card has
		// free now; a hard floor beats it.
		share := rt.needs.CardHint / float64(rt.cardN)
		for _, c := range rt.cards {
			if c.known {
				share = min(share, c.slack)
			}
		}
		return max(share, rt.cardMin)
	}
	// Elsewhere it is charged the whole card: a failed allocation can land on
	// a co-tenant (R6).
	return rt.cards[0].Capacity
}

// isolatesTiers is the queue's backend rule (isolateTiers): XPU teardown can
// reset shared engines and CUDA co-tenants can grow past reservations.
func isolatesTiers(backend string) bool { return backend == "cuda" || backend == "xpu" }

func (rt *route) sharesBuild() bool {
	h := rt.build
	return h != nil && !h.stopping && (h.prep.Environment == rt.recipe || slices.Contains(rt.dependencies, h.prep.Environment))
}

// build checks a preparation's own needs: the worker's one build turn, a
// core and the disk floor, and for a device setup its card with no other
// accelerator work on the worker, which runs the setup alone.
func (p *pass) build(j *Job, rt *route) Reason {
	r, m := rt.r, rt.r.m
	if j.SetupOnDevice && rt.backend != "cpu" {
		rt.setup = rt.usable[0]
		for _, c := range rt.usable {
			if c.holders == 0 {
				rt.setup = c
				break
			}
		}
	}
	if rt.build != nil {
		if rt.sharesBuild() {
			return Reason{Kind: Preparing, Code: "preparing", Machine: m.ID, Detail: "its environment is being prepared"}
		}
		return Reason{Kind: WaitingForRoom, Code: "build_turn", Machine: m.ID, Detail: "another environment is being prepared there"}
	}
	switch {
	case (m.SharedHost || rt.needs.Exclusive == "host") && len(r.holders) > 0:
		return Reason{Kind: WaitingForRoom, Code: "whole_host", Machine: m.ID, Detail: "the host must be idle to build"}
	case m.Cores > 0 && r.cores < rt.cores:
		return r.waitFor("cores", float64(rt.cores), float64(max(0, r.cores)), "cores")
	case r.hasDisk && r.disk < 0:
		return r.waitFor("disk_floor", 0, 0, "GiB of disk above the floor")
	}
	if rt.setup == nil {
		return Reason{}
	}
	if rt.setup.holders > 0 || r.devices(rt.setup.ID) {
		return r.waitFor("card", 1, 0, "free cards")
	}
	rt.cards = []*cardRoom{rt.setup}
	return Reason{}
}

// declared is the charge on a pool whose worker doesn't sample attempts.
func declared(rt *route) float64 {
	need := max(rt.needs.HostRAM, rt.needs.MinRAM)
	if rt.unified {
		need += max(rt.needs.CardHint, rt.needs.MinCard)
	}
	return max(need, rt.minRAM, rt.size.prior, minimumRAM)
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
