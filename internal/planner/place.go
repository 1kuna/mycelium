package planner

import (
	"cmp"
	"slices"
	"time"
)

type placement struct {
	at     time.Time
	rooms  []machineRoom
	hosts  map[string][]int
	demand []int
	moving map[string]bool
}

type route struct {
	host int
	choice
}

type plannedStart struct {
	job *pending
	route
}

type pending struct {
	job   Job
	hosts []int
	// If there was just one immediate opening, favor leaving it for this job.
	only      int
	essential []int
	refusal   Reason
}

// Place reads the clock once. Within a pass starts debit shared headroom
// immediately, and a move never contributes free space for a start.
func Place(s Snapshot, clock Clock) Plan {
	at := clock.Now()
	release := chooseReleaseRoute(s.ReleaseRoutes)
	out := Plan{Waiting: make(map[string]Reason), ReleaseRoute: release.ID, Turn: nextDemand(s.Demands), Moves: slices.Clone(release.Moves)}
	if s.ScarceHostFits != nil {
		out.ScarceHost, out.ScarcityWait = singleCapableHost(s.ScarceHostFits)
	}
	if s.CardRelease != nil {
		out.Moves = append(out.Moves, cardReleases(*s.CardRelease)...)
	}
	if s.HostRelease != nil {
		out.HostRelease = hostReleases(*s.HostRelease)
	}
	if len(s.Jobs) == 0 {
		return out
	}
	p, _ := placementRooms(s)
	p.at, p.moving = at, make(map[string]bool)
	p.demand = make([]int, len(p.rooms))
	var work []*pending
	for _, j := range s.Jobs {
		if j.Blocker.Kind != "" {
			out.Waiting[j.ID] = j.Blocker
			continue
		}
		if j.Wait != "" {
			out.Waiting[j.ID] = Reason{Kind: j.Wait}
			continue
		}
		w := &pending{job: j, only: -1}
		open := 0
		var first choice
		for i, r := range p.rooms {
			c, reason := p.bestVariant(j, r)
			if reason.Kind != CannotRun {
				w.hosts = append(w.hosts, i)
			} else if reason.Code != "" {
				w.refusal = EarlierWait(w.refusal, reason)
			}
			if reason.Kind == "" {
				w.job.Warm = w.job.Warm || j.Estimates[r.ID].Cached
				open++
				w.only = i
				first = c
			}
		}
		if open == 1 {
			p.demand[w.only]++
			w.essential = p.essentialDevices(w, first)
		} else {
			w.only = -1
		}
		work = append(work, w)
	}

	queue := order(work)
	var starts []plannedStart
	for queue.Len() > 0 {
		w := queue.next()
		if w.only >= 0 {
			p.demand[w.only]--
			for _, device := range w.essential {
				p.rooms[w.only].devices[device].demand--
			}
		}
		j := w.job
		r, reason := p.bestRoute(j, w.hosts, nil)
		if reason.Kind != "" {
			if rearranged, ok := p.rehomeStart(w, starts); ok {
				r, reason = rearranged, Reason{}
			}
		}
		if reason.Kind == "" {
			p.consume(r, 1)
			starts = append(starts, plannedStart{w, r})
			queue.advance(true)
			continue
		}
		if moves := p.movesFor(w); len(moves) > 0 {
			out.Moves = append(out.Moves, moves...)
			reason = Reason{Kind: StartingSoon, Machine: moves[0].From}
		}
		if reason.Kind == CannotRun && w.refusal.Code != "" {
			reason = w.refusal
		}
		out.Waiting[j.ID] = reason
		queue.advance(false)
	}
	for _, assignment := range starts {
		out.Starts = append(out.Starts, assignment.start)
	}
	return out
}

// Search shortest chains of unissued offers. Each edge exchanges one offer
// for another on the same machine. Apply the chain only after finding its
// spare destination, so a failed search leaves the plan intact.
func (p *placement) rehomeStart(w *pending, starts []plannedStart) (route, bool) {
	type exchange struct {
		job     *pending
		parent  int
		offer   int
		inbound route
	}
	search := []exchange{{job: w, parent: -1, offer: -1}}
	seen := make([]bool, len(starts))
	for head := 0; head < len(search); head++ {
		node := search[head]
		var blocked []int
		for i := head; search[i].parent >= 0; i = search[i].parent {
			index := search[i].inbound.host
			blocked = append(blocked, index)
			for _, sibling := range p.hosts[p.rooms[index].Host] {
				if sibling != index {
					blocked = append(blocked, sibling)
				}
			}
		}
		if node.offer >= 0 {
			if next, wait := p.bestRoute(node.job.job, node.job.hosts, blocked); wait.Kind == "" {
				for i := head; search[i].offer >= 0; i = search[i].parent {
					step := search[i]
					start := &starts[step.offer]
					p.consume(start.route, -1)
					p.consume(next, 1)
					start.route = next
					next = step.inbound
				}
				return next, true
			}
		}
		for i := len(starts) - 1; i >= 0; i-- {
			a := starts[i]
			if seen[i] || len(a.job.hosts) < 2 || !slices.Contains(node.job.hosts, a.host) || slices.Contains(blocked, a.host) {
				continue
			}
			source := p.rooms[a.host].clone()
			source.consume(a.choice, -1)
			c, wait := p.bestVariant(node.job.job, source)
			if wait.Kind == "" {
				seen[i] = true
				search = append(search, exchange{a.job, head, i, route{a.host, c}})
			}
		}
	}
	return route{}, false
}

// placementRooms initializes the same room for planning and rechecking offers.
func placementRooms(s Snapshot) (placement, map[string]int) {
	p := placement{hosts: make(map[string][]int)}
	byID := make(map[string]int, len(s.Machines))
	for _, m := range s.Machines {
		byID[m.ID] = len(p.rooms)
		if m.Host != "" {
			p.hosts[m.Host] = append(p.hosts[m.Host], len(p.rooms))
		}
		p.rooms = append(p.rooms, roomFor(m))
	}
	for _, a := range s.Running {
		if i, ok := byID[a.Machine]; ok {
			p.rooms[i].account(a, 1)
			p.rooms[i].attempts = append(p.rooms[i].attempts, a)
		}
	}

	for _, start := range s.Reserved {
		host, ok := byID[start.Machine]
		if !ok {
			continue
		}
		c := choice{start: start, variant: Variant{DiskBytes: start.DiskBytes}}
		for _, d := range start.Devices {
			if index := slices.IndexFunc(p.rooms[host].devices, func(device deviceRoom) bool { return device.ID == d }); index >= 0 {
				c.devices = append(c.devices, index)
			}
		}
		if len(c.devices) == len(start.Devices) {
			p.consume(route{host, c}, 1)
		}
	}

	return p, byID
}

func (p *placement) consume(r route, sign int64) {
	room := &p.rooms[r.host]
	room.consume(r.choice, sign)
	for _, other := range p.hosts[room.Host] {
		if other != r.host {
			p.rooms[other].cores -= int(sign) * r.start.Cores
			p.rooms[other].ram.account(Footprint{Expected: r.start.RAM}, sign)
		}
	}
}

func (p *placement) essentialDevices(w *pending, c choice) []int {
	if len(c.devices) == 0 {
		return nil
	}
	room := &p.rooms[w.only]
	var essential []int
	for _, index := range c.devices {
		room.devices[index].OffLimits = true
		_, reason := p.bestVariant(w.job, *room)
		room.devices[index].OffLimits = false
		if reason.Kind != "" {
			essential = append(essential, index)
			room.devices[index].demand++
		}
	}
	return essential
}

func (p *placement) bestRoute(j Job, hosts, blocked []int) (route, Reason) {
	best := route{host: -1}
	var wait Reason
	for _, i := range hosts {
		if slices.Contains(blocked, i) {
			continue
		}
		c, reason := p.bestVariant(j, p.rooms[i])
		if reason.Kind != "" {
			wait = EarlierWait(wait, reason)
			continue
		}
		r := route{i, c}
		if best.host == -1 || p.compareRoutes(j, r, best) < 0 {
			best = r
		}
	}
	if best.host != -1 {
		return best, Reason{}
	}
	if wait.Kind == "" {
		wait.Kind = CannotRun
	}
	return best, wait
}

func (p *placement) bestVariant(j Job, r machineRoom) (choice, Reason) {
	var best choice
	found := false
	var wait Reason
	for _, v := range j.Variants {
		for _, unified := range []bool{false, true} {
			c, reason := r.fits(j, v, unified)
			if reason.Kind != "" {
				wait = EarlierWait(wait, reason)
				continue
			}
			if !found || compareVariants(c, best) < 0 {
				best, found = c, true
			}
		}
	}
	if found {
		return best, Reason{}
	}
	if wait.Kind == "" {
		wait = Reason{Kind: CannotRun, Machine: r.ID}
	}
	return choice{}, wait
}

func compareVariants(a, b choice) int {
	return cmp.Or(prefer(!a.variant.Fallback, !b.variant.Fallback),
		cmp.Compare(a.variant.PreferenceMisses, b.variant.PreferenceMisses), prefer(a.variant.HintsFit, b.variant.HintsFit),
		cmp.Compare(len(a.devices), len(b.devices)), cmp.Compare(a.start.Variant, b.start.Variant),
		slices.Compare(a.start.Devices, b.start.Devices))
}

func (p *placement) compareRoutes(j Job, a, b route) int {
	x, y := p.rooms[a.host], p.rooms[b.host]
	ax, bx := j.Estimates[x.ID], j.Estimates[y.ID]
	active := func(m Machine) time.Time {
		until := j.AvoidUntil[m.ID]
		if until.After(p.at) {
			return until
		}
		return time.Time{}
	}
	scarcity := func(m Machine, c choice) int {
		value := m.Scarcity
		if len(c.devices) == 0 && len(m.Devices) != 0 {
			value++
		}
		return value
	}
	return cmp.Or(prefer(!a.variant.Fallback, !b.variant.Fallback), active(x.Machine).Compare(active(y.Machine)),
		prefer(!x.LastResort, !y.LastResort),
		prefer(slices.Contains(j.PreferredMachines, x.ID), slices.Contains(j.PreferredMachines, y.ID)),
		cmp.Compare(a.variant.PreferenceMisses, b.variant.PreferenceMisses),
		prefer(a.variant.HintsFit, b.variant.HintsFit),
		cmp.Compare(p.demand[a.host], p.demand[b.host]),
		prefer(!slices.Contains(j.RepeatedStops, x.ID), !slices.Contains(j.RepeatedStops, y.ID)),
		cmp.Compare(scarcity(x.Machine, a.choice), scarcity(y.Machine, b.choice)),
		cmp.Compare(x.InterruptionRisk, y.InterruptionRisk),
		compareRuntime(ax.Runtime, bx.Runtime), prefer(ax.Cached, bx.Cached),
		prefer(ax.ModelReady, bx.ModelReady), cmp.Compare(ax.Setup, bx.Setup),
		prefer(!x.OwnerPresent, !y.OwnerPresent),
		cmp.Compare(x.RAM.Total, y.RAM.Total),
		cmp.Compare(x.ID, y.ID))
}

func compareRuntime(a, b time.Duration) int {
	return cmp.Or(prefer(a > 0, b > 0), cmp.Compare(a, b))
}

func prefer(a, b bool) int {
	if a == b {
		return 0
	}
	if a {
		return -1
	}
	return 1
}
