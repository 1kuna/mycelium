package placement

import (
	"cmp"
	"math"
	"path"
	"slices"
	"time"
)

// stopGrace is the queue's existing stop grace (defaultPreemptionGrace).
const stopGrace = 10 * time.Second

// never is the earliest start of a head that no known end makes room for.
var never = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)

type pass struct {
	now    time.Time
	policy Policy
	rooms  []*room
	tiers  map[string]int
	active map[string]int // Live attempts and this pass's starts, per project.
	groups map[groupKey][]*Job
}

type groupKey struct {
	tier    int
	project string
}

// Place plans one pass over the snapshot: memory stops first, then every
// ready job in rank order takes the best route that fits, releases lower
// tiers for production, or fences the room it waits for.
func Place(s Snapshot, clock Clock) Plan {
	p := &pass{now: clock.Now(), policy: s.Policy, tiers: make(map[string]int), active: make(map[string]int), groups: make(map[groupKey][]*Job)}
	plan := Plan{Waiting: make(map[string]Reason)}
	byID := make(map[string]*room)
	for i := range s.Machines {
		r := newRoom(&s.Machines[i])
		p.rooms = append(p.rooms, r)
		byID[r.m.ID] = r
	}
	slices.SortFunc(p.rooms, func(a, b *room) int { return cmp.Compare(a.m.ID, b.m.ID) })
	for i := range s.Jobs {
		j := &s.Jobs[i]
		p.tiers[j.ID] = p.tier(j)
		if a := j.live(); a != nil {
			p.active[j.Project]++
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
		}
	}
	for _, g := range p.groups {
		slices.SortFunc(g, func(a, b *Job) int {
			return cmp.Or(prefer(a.Continuation, b.Continuation), a.QueuedAt.Compare(b.QueuedAt), cmp.Compare(a.ID, b.ID))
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

// tier is the index of the first policy tier whose selector matches.
func (p *pass) tier(j *Job) int {
	if len(p.policy.Tiers) == 0 {
		if j.Class == "production" {
			return 0
		}
		return 1
	}
	for i, t := range p.policy.Tiers {
		for _, sel := range t.Selectors {
			if ok, _ := path.Match(sel, j.Project+"/"+j.Class); ok {
				return i
			}
		}
	}
	return len(p.policy.Tiers)
}

func (p *pass) weight(project string) float64 {
	if w := p.policy.Projects[project].Weight; w > 0 {
		return w
	}
	return 1
}

// next pops the highest-ranked head: tier, then project weight (MY-70), then
// the project with less running work, then age.
func (p *pass) next() *Job {
	var best groupKey
	var head *Job
	for k, g := range p.groups {
		j := g[0]
		if head == nil || cmp.Or(cmp.Compare(k.tier, best.tier),
			cmp.Compare(p.weight(head.Project), p.weight(j.Project)),
			cmp.Compare(float64(p.active[j.Project])/p.weight(j.Project), float64(p.active[head.Project])/p.weight(head.Project)),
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
	if limit := p.policy.Projects[j.Project].MaxConcurrent; limit > 0 && p.active[j.Project] >= limit {
		plan.Waiting[j.ID] = Reason{Kind: WaitingForRoom, Code: "project_limit", Need: float64(limit), Free: 0,
			Detail: "its project runs its limit of " + trim(float64(limit)) + " at once"}
		return
	}
	var best *route
	var why Reason
	routes := make(map[*room]*route)
	reasons := make(map[*room]Reason)
	for _, r := range p.rooms {
		rt, reason := p.fit(j, r)
		routes[r], reasons[r] = rt, reason
		if reason.Kind == "" {
			if best == nil || p.better(j, rt, best) {
				best = rt
			}
		} else if why.Kind == "" || weight(reason.Kind) > weight(why.Kind) {
			why = reason
		}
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

// better prefers routes that need no preparation and use the least valuable
// machine (MY-18).
func (p *pass) better(j *Job, a, b *route) bool {
	return cmp.Or(prefer(!a.prepare, !b.prepare), cmp.Compare(a.r.value(), b.r.value()), cmp.Compare(a.r.m.ID, b.r.m.ID)) < 0
}

func (p *pass) apply(j *Job, rt *route, plan *Plan) {
	r := rt.r
	p.active[j.Project]++
	if rt.prepare {
		r.cores -= rt.cores
		r.slots--
		r.preparing[j.Environment] = true
		plan.Prepares = append(plan.Prepares, Prepare{Job: j.ID, Machine: r.m.ID, Environment: j.Environment, Cores: rt.cores})
		plan.Waiting[j.ID] = Reason{Kind: Preparing, Code: "preparing", Machine: r.m.ID, Detail: "its environment is being prepared"}
		return
	}
	h := &holder{job: j, tier: p.tiers[j.ID], cores: rt.cores, ram: rt.ram, expected: rt.ram, whole: j.Needs.Exclusive == "host",
		cards: make(map[string]float64), pass: true}
	if rt.size.durationKnow {
		h.end = p.now.Add(rt.size.duration)
	}
	start := Start{Job: j.ID, Machine: r.m.ID, Platform: rt.platform, Cores: rt.cores, RAM: rt.ram, Card: rt.cardE,
		PriorPeak: rt.size.prior, Measured: rt.size.ramKnown}
	r.ram -= rt.ram
	for _, c := range rt.cards {
		start.Devices = append(start.Devices, c.ID)
		if !c.Unified {
			c.slack -= rt.cardE
			c.holders++
			c.exclusive = c.exclusive || j.Needs.Exclusive == "device"
			h.cards[c.ID] = rt.cardE
		}
	}
	r.disk -= j.Needs.Scratch
	r.debit(h)
	plan.Starts = append(plan.Starts, start)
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
	cards    []*cardRoom
	prepare  bool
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
	var usable []*cardRoom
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
			usable = append(usable, c)
		}
		if !matched {
			return nil, cannot("backend", m.ID, "no accepted accelerator")
		}
		if len(usable) == 0 {
			return nil, Reason{Kind: NeedsOwner, Code: "card_off", Machine: m.ID, Detail: "card " + off.ID + " is out: " + off.OffReason}
		}
		rt.backend, rt.unified = usable[0].Backend, usable[0].Unified
	}
	rt.platform = m.platform(rt.backend, rt.unified)
	rt.size = expectedSize(j, rt.platform)
	if m.Cores > 0 && rt.cores > m.Cores {
		return nil, cannot("cores", m.ID, "needs more cores than it has")
	}
	if need := max(n.MinRAM, known(rt.size.ram, rt.size.ramKnown)); need > m.RAM.Capacity {
		return nil, cannot("memory_capacity", m.ID, "needs "+trim(need)+" GiB, the pool holds "+trim(m.RAM.Capacity))
	}
	if !rt.unified && len(usable) > 0 {
		rt.cardN = 1
		if n.Pin.Device == "" && n.CardHint > 0 {
			largest := 0.0
			for _, c := range usable {
				largest = max(largest, c.Capacity)
			}
			rt.cardN = min(len(usable), max(1, int(math.Ceil(n.CardHint/largest))))
		}
		physical := 0.0
		for _, c := range r.cards {
			if accepts(n.Backends, c.Backend) {
				physical += c.Capacity
			}
		}
		if n.CardHint > physical || !slices.ContainsFunc(usable, func(c *cardRoom) bool { return c.Capacity >= max(n.MinCard, known(rt.size.card, rt.size.cardKnown)) }) {
			return nil, cannot("card_capacity", m.ID, "its cards are too small")
		}
	}
	if j.Environment != "" && !slices.Contains(m.Environments, j.Environment) {
		if !m.Builder {
			return nil, cannot("environment", m.ID, "can't prepare its environment")
		}
		rt.prepare = true
	}
	if m.Gone {
		return rt, Reason{Kind: NeedsOwner, Code: "machine_off", Machine: m.ID, Detail: "the machine is off limits"}
	}
	if until := n.AvoidUntil[m.ID]; until.After(p.now) {
		return rt, Reason{Kind: WaitingForRoom, Code: "host_cooldown", Machine: m.ID, Until: until, Detail: "it failed here; retries elsewhere first"}
	}
	if reason := p.room(j, rt, usable); reason.Kind != "" {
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
func (p *pass) room(j *Job, rt *route, usable []*cardRoom) Reason {
	r, m, n := rt.r, rt.r.m, j.Needs
	if h := r.whole(); h != nil {
		return Reason{Kind: WaitingForRoom, Code: "whole_host", Machine: m.ID, Detail: "a whole-host job holds it"}
	}
	if n.Exclusive == "host" && (len(r.holders) > 0 || len(r.preparing) > 0) {
		return Reason{Kind: WaitingForRoom, Code: "whole_host", Machine: m.ID, Detail: "waits for the machine to empty"}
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
	if rt.prepare {
		if r.preparing[j.Environment] {
			return Reason{Kind: Preparing, Code: "preparing", Machine: m.ID, Detail: "its environment is being prepared"}
		}
		return Reason{}
	}
	slack := r.capped()
	if m.RAM.Unknown {
		return Reason{Kind: WaitingForRoom, Code: "memory_unknown", Machine: m.ID, Detail: "no memory reading yet"}
	}
	if rt.size.ramKnown {
		need := max(rt.size.ram, n.MinRAM)
		if slack < need {
			return waitFor("memory", m.ID, need, slack, "GiB")
		}
		rt.ram = rt.size.ram
	} else {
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
		rt.cards = usable[:1]
		return Reason{}
	}
	var fits []*cardRoom
	for _, c := range usable {
		if c.exclusive || n.Exclusive == "device" && c.holders > 0 {
			continue
		}
		if rt.size.cardKnown && c.slack >= max(rt.size.card, n.MinCard) || !rt.size.cardKnown && c.holders == 0 && c.slack > 0 && c.slack >= n.MinCard {
			fits = append(fits, c)
		}
	}
	if len(fits) < rt.cardN {
		return waitFor("card", m.ID, float64(rt.cardN), float64(len(fits)), "free cards")
	}
	slices.SortStableFunc(fits, func(a, b *cardRoom) int { return cmp.Compare(a.slack, b.slack) })
	rt.cards = fits[:rt.cardN]
	slices.SortFunc(rt.cards, func(a, b *cardRoom) int { return cmp.Compare(a.ID, b.ID) })
	rt.cardE = rt.size.card
	if !rt.size.cardKnown {
		// An unmeasured card job holds the whole card: a failed allocation
		// can land on a co-tenant (R6).
		rt.cardE = rt.cards[0].Capacity
	}
	return Reason{}
}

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
