package pour

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"mycelium/v7/contract"
)

// slot is a GPU, or the processors of a machine, with what keeps the waiting
// work off it.
type slot struct {
	m      *machine
	c      *card // nil for the processors
	unused bool
	fit    contract.DeviceFit
	idle   contract.IdleSlot // the first waiting job that would fit, and why it is not there
	could  contract.IdleSlot // the first that would if its author changed something
}

func (s *slot) platform() string {
	if s.c == nil {
		return "cpu"
	}
	return s.c.d.Platform
}

// change is one thing that would let a job start on a machine now.
type change struct {
	cause, action string
	bytes         uint64
	slots         []string
	pinned        bool // its pin has to go too
	platform      string
	cards         int // that nothing uses
}

// advise says why each slot is not used, and what change to a machine or a
// job would use it. It asks the same questions placement did, of copies.
func (p *pass) advise() {
	var slots []*slot
	on := map[string]*slot{}
	add := func(m *machine, c *card, id string, unused bool) {
		s := &slot{m: m, c: c, unused: unused, fit: contract.DeviceFit{Machine: m.v.ID, Slot: id}}
		slots, on[m.v.ID+"/"+id] = append(slots, s), s
	}
	for _, m := range p.machines {
		if m.v.Silent || !m.v.Fresh {
			continue
		}
		add(m, nil, "cpu", m.idle >= 1)
		for _, c := range m.cards {
			if c.off == "" && (c.d.Unified || c.pool != nil) {
				add(m, c, c.d.ID, m.peers(c, nil) == 0)
			}
		}
	}
	type asked struct {
		job     string
		changes []contract.CapacityAction
		advice  []string
	}
	before := map[string]asked{}
	for _, j := range p.waiting {
		if j.start != nil {
			continue
		}
		shape := p.shape(j)
		a, seen := before[shape]
		if !seen {
			for _, s := range slots {
				p.whyUnused(s, j)
			}
			a = asked{job: j.v.ID}
			if p.advisable(j) {
				a.changes, a.advice = p.changes(j)
			}
			before[shape] = a
			for _, c := range a.changes {
				for _, id := range c.Slots {
					if s := on[c.Machine+"/"+id]; s.could.Job == "" && (c.Cause == contract.CapacityVariant || c.Cause == contract.CapacityPin) {
						s.could = contract.IdleSlot{Machine: c.Machine, Slot: id, Job: j.v.ID, Code: c.Cause, Opportunity: true}
					}
				}
			}
		}
		for _, c := range a.changes {
			c.Job = j.v.ID
			p.out.Capacity = append(p.out.Capacity, c)
		}
		if len(a.advice) > 0 {
			why := p.out.Reasons[j.v.ID]
			why.VariantAdvice = slices.Clone(a.advice)
			p.out.Reasons[j.v.ID] = why
		}
	}
	for _, s := range slots {
		blind := s.m.block != nil && s.m.block.Code == contract.ReasonMemoryReading
		switch {
		case blind: // no reading, so nothing there can be called idle
		case s.idle.Job != "" && (!s.idle.Legitimate || s.could.Job == ""):
			p.out.Idle = append(p.out.Idle, s.idle)
		case s.could.Job != "":
			p.out.Idle = append(p.out.Idle, s.could)
		}
		if !s.unused || blind && s.fit.Reason == "" {
			continue
		}
		if i := slices.IndexFunc(p.out.Capacity, func(a contract.CapacityAction) bool {
			return a.Machine == s.m.v.ID && slices.Contains(a.Slots, s.fit.Slot)
		}); i >= 0 {
			s.fit.Change = &p.out.Capacity[i]
		}
		p.out.DeviceFits = append(p.out.DeviceFits, s.fit)
	}
}

// advisable says whether j waits for a machine, and not for something a
// different machine or form would meet too.
func (p *pass) advisable(j *job) bool {
	switch p.out.Reasons[j.v.ID].Code {
	case contract.ReasonPreparing, contract.ReasonReleasing, contract.ReasonRetrying, contract.ReasonParityRequired:
		return false
	}
	return j.v.Reason == nil && j.v.Ready && p.limit(j.v) == ""
}

// whyUnused notes what keeps j off s, in the form that comes closest.
func (p *pass) whyUnused(s *slot, j *job) {
	id := s.fit.Slot
	note := func(kind, code, detail string) {
		if s.unused && !slices.ContainsFunc(s.fit.Obstacles, func(o contract.DeviceObstacle) bool { return o.Kind == kind }) {
			s.fit.Obstacles = append(s.fit.Obstacles, contract.DeviceObstacle{Kind: kind, Job: j.v.ID, Code: code, Detail: detail})
		}
	}
	var r *route
	score := 4
	gpus := false
	for vi := range j.v.Variants {
		on := *p.route(j, vi, s.m)
		gpus = gpus || on.v.Cards > 0
		if on.v.Target.Platform != s.platform() || (on.v.Cards > 0) != (s.c != nil) {
			continue
		}
		if on.width == 1 {
			on.cards = slices.DeleteFunc(slices.Clone(on.cards), func(c *card) bool { return c != s.c })
			if len(on.cards) == 0 && on.never == "" { // another card there may do
				on.never = cmp.Or(s.c.off, fmt.Sprintf("it needs %s of GPU memory and %s has %s", gib(on.card), id, gib(clamp(s.c.d.MemoryBytes))))
			}
		}
		_, room := p.readStartRoom(&on, nil)
		rank := 0
		switch {
		case on.never != "":
			rank = 3
		case room != roomFits:
			rank = 2
		case on.block != nil || on.missing != nil:
			rank = 1
		}
		if rank < score {
			r, score = &on, rank
		}
	}
	if r == nil && !(gpus && s.c != nil) {
		return // work that uses no GPU says nothing about why one is unused
	}
	kind, code, detail, why, fits := p.obstacle(s, j, r)
	note(kind, cmp.Or(code, ""), detail)
	if s.unused && j.v.Reason == nil && j.v.Ready {
		s.fit.Reason = contract.NearerIdleReason(s.fit.Reason, why)
	}
	if !fits {
		return
	}
	if kind == contract.DeviceDefect && s.fit.Job == "" {
		s.fit.Job = j.v.ID
	}
	legitimate := kind != contract.DeviceDefect
	if s.idle.Job == "" || s.idle.Legitimate && !legitimate {
		s.idle = contract.IdleSlot{Machine: s.m.v.ID, Slot: id, Job: j.v.ID, Code: code, Legitimate: legitimate}
	}
}

// obstacle is what keeps j's route r off s: for the report, and as the reason
// the slot's idle time is charged to. fits says that room is not it.
func (p *pass) obstacle(s *slot, j *job, r *route) (kind, code, detail, why string, fits bool) {
	waits := p.out.Reasons[j.v.ID]
	switch {
	case j.v.Reason != nil:
		return contract.DeviceConstraint, waits.Code, cmp.Or(waits.Detail, waits.Clears), "", false
	case !j.v.Ready:
		return contract.DeviceDependency, contract.ReasonUpstream, waits.Detail, "", false
	case r == nil:
		return contract.DeviceBackend, contract.CapacityVariant, "no variant for " + s.platform(), contract.IdleOtherGPU, false
	case j.v.PinnedOff(s.m.v.ID, s.fit.Slot) && !r.v.LeavesPin():
		return contract.DeviceConstraint, "", cmp.Or(r.never, "pinned to "+j.v.PinDevice), contract.CapacityPin, false
	case r.never != "":
		if _, runs := s.m.v.Inventory.Lane(r.v.Target); !runs {
			return contract.DeviceConstraint, "", r.never, contract.CapacityVariant, false
		}
		return contract.DeviceConstraint, "", r.never, contract.IdleRequirement, false
	}
	_, room := s.m.fit(r, nil)
	disk := len(s.m.disk.vols) == 0 || s.m.disk.fits(r.writes, false)
	switch {
	case r.block != nil:
		return contract.DeviceConstraint, r.block.Code, cmp.Or(r.block.Detail, r.block.Clears), r.block.Code, room
	case p.limit(j.v) != "":
		return contract.DeviceConstraint, contract.ReasonProjectLimit, p.limit(j.v), contract.ReasonProjectLimit, room
	case !disk:
		return contract.DeviceShortage, contract.ReasonWaitingForRoom, s.m.disk.short(r.writes), contract.CapacityDisk, false
	case !room || s.m.tight || s.m.noServer(r):
		why = contract.IdleDevice
		switch {
		case s.m.tight || s.m.noServer(r) || s.m.freeFor(r, "ram", nil) < r.ram:
			why = contract.CapacityMemory
		case r.slot && s.m.slots < 1 && s.m.v.DarwinCleanupDetail() != "":
			why = contract.CapacityDarwinCleanup
		case !s.m.gains(r, nil):
			why = contract.IdleCores
		}
		return contract.DeviceShortage, contract.ReasonWaitingForRoom, p.lacks(r), why, false
	case r.missing != nil:
		return contract.DeviceDependency, contract.ReasonPreparing, "the environment must be prepared", contract.ReasonPreparing, true
	}
	for _, c := range j.declined {
		if c.r.m == s.m && c.r.vi == r.vi && (s.c == nil || slices.Contains(c.devs, s.fit.Slot)) {
			return contract.DeviceProtected, contract.ReasonFasterElsewhere, "waiting is expected to finish at least as soon as this start", contract.ReasonFasterElsewhere, true
		}
	}
	var reading roomReading
	c, limit := p.readStartRoom(r, &reading)
	switch limit {
	case roomFits:
	case roomClaim:
		if s.c == nil || slices.Contains(c.devs, s.fit.Slot) {
			return contract.DeviceProtected, contract.ReasonBehindHigher, "a reservation on this machine prevents the start", contract.ReasonBehindHigher, true
		}
	default:
		detail, _ := p.explainRoom(r, c, limit, reading)
		return contract.DeviceShortage, contract.ReasonWaitingForRoom, detail, contract.IdleRequirement, true
	}
	return contract.DeviceDefect, waits.Code, "the job fits but has no planned start", contract.IdleSeemedToFit, true
}

// opens lists the slots r could start on now.
func (p *pass) opens(r *route) []string {
	if r.never != "" || r.block != nil || r.m.tight || r.m.noServer(r) || len(r.m.disk.vols) > 0 && !r.m.disk.fits(r.writes, false) {
		return nil
	}
	if r.width != 1 {
		c, ok := p.fits(r, nil)
		if ok && r.width == 0 {
			return []string{"cpu"}
		}
		return c.devs
	}
	var out []string
	for _, c := range r.cards {
		on := *r
		on.cards = []*card{c}
		if _, ok := p.fits(&on, nil); ok {
			out = append(out, c.d.ID)
		}
	}
	return out
}

// without is a copy of m that keeps no room for j.
func (m *machine) without(j *job) *machine {
	on := *m
	on.holds = slices.Clip(m.holds)
	on.claims = slices.DeleteFunc(slices.Clone(m.claims), func(c *claim) bool { return c.j == j })
	return &on
}

// changes lists what would let j start on each machine now: something about
// the machine, or something about the job, with advice to its author.
func (p *pass) changes(j *job) ([]contract.CapacityAction, []string) {
	var out []contract.CapacityAction
	type fit struct {
		change
		machines int
	}
	var fits []*fit
	for _, m := range p.machines {
		if p.s.Policy.MachineRestriction(j.v.Project, j.v.Class, m.v.ID) != "" {
			continue
		}
		for _, c := range append(p.aboutMachine(j, m.without(j)), p.aboutJob(j, m.without(j))...) {
			if len(c.slots) > 0 && !c.pinned {
				if i := slices.IndexFunc(out, func(a contract.CapacityAction) bool {
					return a.Machine == m.v.ID && a.Cause == c.cause && a.Action == c.action && a.Bytes == c.bytes
				}); i < 0 {
					out = append(out, contract.CapacityAction{Machine: m.v.ID, Job: j.v.ID, Project: j.v.Project, Cause: c.cause, Action: c.action, Bytes: c.bytes, Slots: c.slots})
				} else {
					out[i].Slots = slices.Compact(slices.Sorted(slices.Values(append(out[i].Slots, c.slots...))))
				}
			}
			if c.platform == "" {
				continue
			}
			i := slices.IndexFunc(fits, func(f *fit) bool { return f.action == c.action })
			if i < 0 {
				i, fits = len(fits), append(fits, &fit{change: change{action: c.action, platform: c.platform}})
			}
			fits[i].machines++
			fits[i].cards += c.cards
		}
	}
	slices.SortStableFunc(fits, func(a, b *fit) int {
		return cmp.Or(falseFirst(a.platform == "cpu", b.platform == "cpu"), cmp.Compare(b.cards, a.cards), cmp.Compare(a.action, b.action))
	})
	var advice []string
	for _, f := range fits {
		room := "unused capacity"
		if f.cards > 0 {
			room = fmt.Sprintf("%d idle %s card%s", f.cards, f.platform, plural(f.cards, "", "s"))
		}
		advice = append(advice, fmt.Sprintf("%d machine%s %s. %s.", f.machines, plural(f.machines, " has", "s have"), room, f.action))
	}
	return out, advice
}

func plural(n int, one, more string) string {
	if n == 1 {
		return one
	}
	return more
}

// aboutMachine tries one change at a time to m, a copy, for the forms j has.
func (p *pass) aboutMachine(j *job, m *machine) []change {
	var out []change
	for vi := range j.v.Variants {
		r := p.route(j, vi, m)
		if r.never != "" {
			continue
		}
		on, c := *m, change{}
		switch {
		case m.block != nil && m.block.Code == contract.ReasonOwnerBusy:
			on.block, c = nil, change{cause: contract.CapacityOwner, action: "Switch lending on when the owner is ready"}
		case m.block != nil:
			continue
		case r.slot && m.slots < 1 && m.v.DarwinCleanupNext() != "":
			on.slots, c = 1, change{cause: contract.CapacityDarwinCleanup, action: m.v.DarwinCleanupNext()}
		case len(m.disk.vols) > 0 && !m.disk.fits(r.writes, false):
			c.cause = contract.CapacityDisk
			on.disk.vols = maps.Clone(m.disk.vols)
			for id, v := range on.disk.vols {
				if n := contract.AddBytes(v.spent, m.disk.added(r.writes, id)); n > v.free {
					c.bytes = contract.AddBytes(c.bytes, n-v.free)
				}
				v.free, v.spent, v.unsettled = v.most, 0, false
				on.disk.vols[id] = v
			}
		default:
			short, ram := max(0, r.ram-m.freeFor(r, "ram", nil)), m.pool("ram")
			if ram.AtAdmissionReserve() {
				short = max(short, clamp(ram.AdmissionReserve())-clamp(ram.FreeBytes)+1)
			}
			if short == 0 && !ram.Pressure || uint64(short) > ram.CapacityBytes-min(ram.CapacityBytes, ram.FreeBytes) {
				continue // it is not RAM, or no other program there has that much
			}
			more := *m.pools["ram"]
			more.Free += short
			on.tight, on.pools = false, maps.Clone(m.pools)
			on.pools["ram"], c = &more, change{cause: contract.CapacityMemory, bytes: uint64(short)}
			if ram.Pressure {
				c.action = "clear OS memory pressure"
			}
		}
		if c.slots = p.opens(p.price(j, vi, &on)); len(c.slots) > 0 {
			out = append(out, c)
		}
	}
	return out
}

func (m *machine) pool(name string) contract.Pool {
	for _, pl := range m.v.Sample.Pools {
		if pl.Name == name {
			return pl
		}
	}
	return contract.Pool{}
}

// aboutJob tries j without its pins, and in forms its author has not written,
// on m.
func (p *pass) aboutJob(j *job, m *machine) []change {
	if m.block != nil || m.idle <= 0 || m.free("ram", nil) <= 0 {
		return nil
	}
	// as prices j as if its author had written only v, without its pins.
	as := func(v contract.Variant, e map[contract.RouteKey]contract.Estimate) *route {
		view := *j.v
		view.Variants, view.Estimates = []contract.Variant{v}, e
		view.PinHost, view.PinDevice, view.Allowed, view.Excluded = "", "", nil, nil
		k := *j
		k.look = ""
		k.v, k.routes = &view, nil
		return p.price(&k, 0, m)
	}
	var out []change
	host := j.v.PinnedOff(m.v.ID, j.v.PinDevice)
	written := map[string]bool{}
	for vi, v := range j.v.Variants {
		if _, ok := m.v.Inventory.Lane(v.Target); !ok || v.Form != nil {
			continue
		}
		written[v.Target.Platform] = true
		if !host && j.v.PinDevice == "" {
			continue
		}
		e := map[contract.RouteKey]contract.Estimate{}
		if was, ok := j.v.Estimates[contract.RouteKey{Variant: vi, Machine: m.v.ID}]; ok {
			e[contract.RouteKey{Machine: m.v.ID}] = was
		}
		if slots := p.opens(as(v, e)); len(slots) > 0 && len(p.opens(p.price(j, vi, m))) == 0 {
			out = append(out, change{cause: contract.CapacityPin, action: "Review the entry and owner policy for the " + v.Target.Platform + " route", slots: slots, platform: v.Target.Platform})
		}
	}
	kind := m.v.Inventory.Kind
	for _, platform := range kind.Platforms {
		if written[platform] {
			continue
		}
		for _, v := range j.v.Variants {
			if v.Form != nil {
				continue
			}
			slots := p.opens(as(v.OnTarget(contract.ExecutionTarget{OS: kind.OS, Arch: kind.Arch, Platform: platform}), nil))
			if len(slots) == 0 {
				continue
			}
			c := change{cause: contract.CapacityVariant, action: "Add and test a variant targeting " + platform, slots: slots, platform: platform,
				pinned: host || j.v.PinDevice != "" && platform != "cpu"}
			if c.pinned {
				c.action += " and check placement policy"
			}
			for _, k := range m.cards {
				if slices.Contains(slots, k.d.ID) && m.peers(k, nil) == 0 {
					c.cards++
				}
			}
			out = append(out, c)
			break
		}
	}
	return out
}
