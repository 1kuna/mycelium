package pour

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"time"

	"mycelium/v7/contract"
)

// build is what a machine is setting up.
type build struct {
	active []string // recipes under way or offered, in the permits starts leave
	key    string   // the last recipe this pass chose
}

// A late check-in still counts. Remember lost builders so delivery can
// recheck their exact recipes, even on a different platform.
type builders struct {
	active bool
	lost   []contract.LostBuilder
}

func (b builders) with(r *route) builders {
	if r.m.v.Lost {
		b.lost = append(b.lost, contract.LostBuilder{Machine: r.m.v.ID, Key: r.missing.Key})
	} else {
		b.active = true
	}
	return b
}

func (r *route) building() bool {
	return r.missing != nil && r.m.v.Environments[r.missing.Key].State == contract.EnvironmentBuilding
}

// prepare asks for the environment j needs where it would start soonest, so
// getting ready happens while it waits. It also asks for the disk it lacks.
func (p *pass) prepare(j *job, routes []*route, c *claim) {
	var best, full *route
	var waits *claim // where no machine can build it now, the first that can try it again
	only := j.v.Replica && c != nil && c.r.missing != nil && c.r.m.v.Prewarm && c.r.m.v.Environments[c.r.missing.Key].Cause == nil
	var short []*route
	var held *route    // has the disk, but can't build now
	var tight []*route // those of them that lack only RAM
	var building builders
	for _, r := range routes {
		if r.building() {
			building = building.with(r)
		}
	}
	for _, r := range routes {
		if r.m.v.Holds.Blocking(j.v.Project, j.v.Class) != nil {
			continue
		}
		if r.missing != nil && r.m.v.StillBuilding(r.missing.Key, r.m.block) {
			state := r.m.v.Environments[r.missing.Key]
			state.Machine = r.m.v.ID
			p.out.Environments[j.v.ID] = state
			p.holdDisk(j, r)
			return
		}
		refused := r.block != nil && r.block.Code == contract.ReasonDiskHeadroom
		if r.never != "" || r.block != nil && !refused && r.block.Code != contract.ReasonWaitingForRoom {
			continue
		}
		if len(r.m.disk.vols) > 0 && !r.m.disk.fits(r.writes, false) {
			p.wantDisk(r)
			short = append(short, r)
			if full == nil && r.missing != nil {
				full = r
			}
			continue
		}
		if refused {
			p.wantDisk(r)
			continue
		}
		if r.missing != nil && building.active && r.m.v.Environments[r.missing.Key].RetryRAM != nil {
			continue // another machine is at it, and this one ran short of RAM
		}
		if r.missing == nil || only && r != c.r {
			continue // only the machine with room can start this copy, and it can soon build
		}
		if p.canBuild(j, r) {
			if best == nil || c != nil && c.r == r || c != nil && c.r != best && r.ready+r.run < best.ready+best.run {
				best = r
			}
		} else {
			if held == nil || c != nil && c.r == r {
				held = r
			}
			if p.keepsFromBuilding(j, r) == waitsForRAM {
				tight = append(tight, r)
			}
			if state := r.m.v.Environments[r.missing.Key]; !r.m.v.ReserveBuildRAM && state.ShortRAM > 0 && state.RetryRAM != nil {
				if again, _ := p.tryAgain(j, r); again != nil && (waits == nil || again.at.Before(waits.at)) {
					waits = again
				}
			}
		}
	}
	started := c != nil && c.r.missing == nil // it will be where that is ready
	if best == nil && !building.active && !started {
		if cleared := p.clearToBuild(j, tight); cleared != nil {
			held, waits = nil, nil
			if !cleared.m.v.ReserveBuildRAM && cleared.m.v.Environments[cleared.missing.Key].RetryRAM != nil {
				waits, _ = p.tryAgain(j, cleared)
			}
		}
	}
	if best == nil && held != nil {
		p.holdDisk(j, held)
	}
	if c != nil && c.r.missing == nil && c.r.v.PreparesBeforeGrant(isPrivate(j.v, c.r.v), c.r.m.v) {
		p.out.Environments[j.v.ID] = contract.EnvironmentPreparation{Machine: c.r.m.v.ID, State: contract.EnvironmentReady}
	}
	if best == nil && waits != nil {
		state := waits.r.m.v.Environments[waits.r.missing.Key]
		state.Machine = waits.r.m.v.ID
		p.out.Environments[j.v.ID] = state
		p.claimToBuild(waits)
		return
	}
	if only && best == nil {
		state := c.r.m.v.Environments[c.r.missing.Key]
		state.State, state.Machine = cmp.Or(state.State, contract.EnvironmentPending), c.r.m.v.ID
		p.out.Environments[j.v.ID] = state
		return
	}
	if best == nil {
		if len(tight) == 0 && !slices.ContainsFunc(short, func(r *route) bool { return p.yieldDisk(j, r) }) && held == nil && !started {
			p.clearToBuild(j, short)
		}
		if full != nil {
			state := full.m.v.Environments[full.missing.Key]
			state.State, state.Machine, state.Detail = cmp.Or(state.State, contract.EnvironmentPending), full.m.v.ID, full.m.disk.short(full.writes)
			p.out.Environments[j.v.ID] = state
		}
		return
	}
	v := best.m.v
	state, ok := v.Environments[best.missing.Key]
	if !ok {
		state.State = contract.EnvironmentPending
	}
	state.Machine = v.ID
	p.out.Environments[j.v.ID] = state
	if !v.ReserveBuildRAM && state.ShortRAM > 0 && p.out.Build(v.ID, best.missing.Key) == nil {
		if again, _ := p.tryAgain(j, best); again != nil {
			p.claimToBuild(again)
		}
	} else if state.State != contract.EnvironmentBuilding && j.gathers(best) { // it was cleared for it
		p.holdRAM(j, best)
	}
	if state.RetryRAM == nil {
		building.lost = nil
	}
	p.build(j, best, state, building.lost)
	p.holdDisk(j, best)
}

// holdDisk keeps the disk of a production job from what this pass places after
// it, from the wait for its environment on. The job claims no room before that
// is there, and work started meanwhile would take the disk it was about to use.
func (p *pass) holdDisk(j *job, r *route) {
	if j.v.Class == "production" {
		r.m.disk, r.m.base = r.m.disk.spend(r.writes), r.m.base.spend(r.writes)
	}
}

// holdRAM keeps as much RAM as a job usually takes for a build production is
// about to begin, or the next starts there would leave it none. Nobody knows
// what it needs until it has run short.
func (p *pass) holdRAM(j *job, r *route) {
	if r.m.v.ReserveBuildRAM || j.v.Class != "production" || r.m.v.Environments[r.missing.Key].RetryRAM != nil {
		return
	}
	b := &route{j: j, m: r.m, vi: r.vi, v: r.v, missing: r.missing, build: true, ram: max(1, min(p.typical.ram, r.m.free("ram", leaving)))}
	if at, _, ok := p.opening(b, false); ok {
		p.claimToBuild(&claim{j: j, r: b, at: at, due: at})
	}
}

// clearToBuild stops less urgent work on one of the machines where production
// lacks only disk or RAM to have its environment built, and returns the route
// that gets the room. Work that has not begun goes first, then what can
// begin again.
func (p *pass) clearToBuild(j *job, routes []*route) *route {
	if j.v.Class != "production" {
		return nil
	}
	var best *route
	var stops []*hold
	var soonest time.Time
	var loss time.Duration
	for _, r := range routes {
		m := r.m
		full := len(m.disk.vols) > 0 && !m.disk.fits(r.writes, false)
		if r.missing == nil || r.block != nil || m.block != nil || full && (m.v.FilesStay > 1 || !j.v.Refusals.Disk(m.v.ID).Presses(p.now)) {
			continue
		}
		// A future opening can count an installer finishing. A stop must
		// buy room even if that installer keeps running. The worker
		// needs a fresh sample before it will accept a retry.
		state := m.v.Environments[r.missing.Key]

		var out []*hold
		enough := func() bool {
			g := func(h *hold) bool { return h.leaves || slices.Contains(out, h) }
			free := p.unclaimed(m) + m.free("ram", g) - m.free("ram", nil)
			if full && !m.diskAfter(g).later(r, true) {
				return false
			}
			if m.v.ReserveBuildRAM {
				return buildGrant(r, g) > 0
			}
			return free > 0 && !state.WaitingForBuildRAM(m.v.Sample, uint64(free))
		}
		leavers := p.leavers(j, r)
		slices.SortStableFunc(leavers, func(a, b leave) int { return falseFirst(!a.h.launching(), !b.h.launching()) })
		for _, l := range leavers {
			if enough() {
				break
			}
			if l.h.tier > j.tier && (l.h.buildKey != "" || l.h.a != nil && (l.h.launching() || l.h.restarts(j))) {
				out = append(out, l.h)
			}
		}
		if !enough() {
			continue
		}
		for i := len(out) - 1; i >= 0; i-- { // only the ones it really needs
			h := out[i]
			out = slices.Delete(out, i, i+1)
			if !enough() {
				out = slices.Insert(out, i, h)
			}
		}
		at := p.now
		var cost time.Duration
		for _, h := range m.holds {
			if h.leaves {
				at = later(at, h.end)
			}
		}
		for _, h := range out {
			cost += p.loss(h)
			at = later(at, p.now.Add(p.leaves(h)+m.v.Allowance))
		}
		// At zero free bytes the reading cannot tell how far below the
		// reserve the worker is. A release alone cannot prove a retry fits.
		if len(out) > 0 && state.RetryRAM != nil && slices.ContainsFunc(m.v.Sample.Pools, func(pool contract.Pool) bool {
			return pool.Name == "ram" && pool.FreeBytes == 0 && pool.AdmissionReserve() > 0
		}) {
			continue
		}
		// An estimated opening can slide on every pass, even on a
		// healthy machine. Only an outstanding replacement can defer
		// a new stop. Releases already ordered count in enough above.
		if len(out) > 0 && p.now.Before(j.v.ReplacementUntil) {
			continue
		}
		if best == nil || at.Before(soonest) || at.Equal(soonest) && cost < loss {
			best, stops, soonest, loss = r, out, at, cost
		}
	}
	if best != nil {
		for _, h := range stops {
			p.stop(h, contract.StopPreempt, j, choice{})
		}
		p.holdDisk(j, best)
		p.holdRAM(j, best)
	}
	return best
}

func (m *machine) heldByBuilds() (n int64) {
	for _, e := range m.v.Environments {
		n += clamp(e.HeldRAM)
	}
	return n
}

// claimToBuild keeps the RAM for another try of a build, once for all its jobs.
func (p *pass) claimToBuild(c *claim) {
	if c.r.ram > 0 && !slices.ContainsFunc(c.r.m.claims, func(o *claim) bool { return o.r.build && o.r.missing.Key == c.r.missing.Key }) {
		p.claim(c)
	}
}

// build asks r's machine for the environment r lacks.
func (p *pass) build(j *job, best *route, state contract.EnvironmentPreparation, lost []contract.LostBuilder) {
	m, v := best.m, best.m.v
	replaces := p.replaces(j, best)
	if b := m.breaks(best); b != nil {
		b.trying = true
	}
	if p.out.Build(v.ID, best.missing.Key) == nil {
		m.build.key = best.missing.Key
		if state.State != contract.EnvironmentBuilding {
			if replaces == "" {
				if !slices.Contains(m.build.active, best.missing.Key) {
					m.build.active = append(m.build.active, best.missing.Key)
				}
			}
			m.disk = m.disk.spend(writes{shared: map[string]uint64{"env/" + best.missing.Key: best.missing.BuildDisk(v.BuildStaging)}})
		}
	}
	first := p.out.Build(v.ID, best.missing.Key) == nil
	b := p.out.AddBuild(v, best.missing, j.v, best.v)
	if first && v.ReserveBuildRAM {
		if existing := v.BuildMemory[best.missing.Key]; existing.Cap > 0 {
			b.RAM = existing.Cap
		} else if replaces == "" && state.State != contract.EnvironmentBuilding {
			b.RAM = buildGrant(best, nil)
			if b.RAM > 0 {
				m.restore(&hold{buildKey: best.missing.Key, buildOn: m, tier: j.tier,
					need: map[string]int64{"ram": clamp(b.RAM)}})
			}
		}
	}
	if b.Lead == j.v.ID {
		b.LostBuilders = lost
	}
	b.Replaces = cmp.Or(b.Replaces, replaces)

}

// prepareToo adds j to what is being prepared for a job of the same shape.
func (p *pass) prepareToo(j, first *job) {
	state, ok := p.out.Environments[first.v.ID]
	if !ok {
		return
	}
	p.out.Environments[j.v.ID] = state
	for _, b := range p.out.Builds[state.Machine] {
		if slices.Contains(b.Jobs, first.v.ID) {
			b.Jobs = append(b.Jobs, j.v.ID)
		}
	}
	if t, ok := p.out.PrewarmTargets[first.v.ID]; ok {
		p.out.PrewarmTargets[j.v.ID] = t
	}
}

// canBuild says whether m can build r's environment beside all it is doing,
// or in place of less urgent setup.
func (p *pass) canBuild(j *job, r *route) bool { return p.keepsFromBuilding(j, r) == "" }

const waitsForRAM = "waiting for RAM"

// keepsFromBuilding is why m can't build r's environment now, or "".
// buildGrant sizes an offer from the room after earlier promises. A
// measured estimate is a target. Only a verified limit hit sets a floor.
func buildGrant(r *route, g gone) uint64 {
	m := r.m
	b := &route{j: r.j, m: m, build: true}
	free := uint64(max(0, m.freeFor(b, "ram", g)))
	failed := buildFailedRAM(r)
	if free <= failed {
		return 0
	}
	target := max(r.est.BuildRAM, contract.AddBytes(failed, failed))
	if target == 0 {
		target = max(1, free/2)
	}
	return min(free, target)
}

func buildFailedRAM(r *route) uint64 {
	return max(r.est.BuildRAMFailed, r.m.v.Environments[r.missing.Key].LimitHit)
}

func (p *pass) keepsFromBuilding(j *job, r *route) string {
	m, v := r.m, r.m.v
	if p.out.Build(v.ID, r.missing.Key) != nil {
		return ""
	}
	state := v.Environments[r.missing.Key]
	_, yields := p.out.Yields[v.ID]
	hold := m.breaks(r)
	again := !v.ReserveBuildRAM && state.ShortRAM > 0 && state.RetryRAM != nil
	if v.ReserveBuildRAM {
		state.RetryRAM = nil
	}
	room := p.unclaimed(m) > 0 && !state.WaitingForBuildRAM(v.Sample, uint64(m.free("ram", nil)))
	if again {
		_, room = p.tryAgain(j, r)
	} else if v.ReserveBuildRAM {
		room = buildGrant(r, nil) > 0
	}
	switch {
	case !v.Prewarm:
		return "the worker can't prepare environments"
	case m.block != nil:
		return cmp.Or(m.block.Detail, "the machine takes no work now")
	case state.Cause.BuildRepairDetail() != "":
		return state.Cause.BuildRepairDetail()
	case hold != nil && hold.trying:
		return "another setup is trying the machine"
	case !again && state.WaitingToRetry(p.now, v.Sample):
		return cmp.Or(state.Detail, "waiting to try the build again")
	case state.State == contract.EnvironmentBuilding || v.BuildMemory[r.missing.Key].Cap > 0:
		return ""
	case yields || v.BuildRAM > 0:
		return "another build has yet to give way"
	case !room:
		return waitsForRAM
	case !m.buildsBeside(r.missing.Key) && p.replaces(j, r) == "":
		return "the machine is setting up as much as it can"
	}
	return ""
}

// known is what the build in state is known to need more than: what it ran short
// with, or was seen to hold. That reads up to a tenth too high, so a fifth less
// counts. One under way keeps whatever it can get.
func known(state contract.EnvironmentPreparation) int64 {
	if state.RetryRAM == nil {
		return 0
	}
	return max(clamp(state.ShortRAM), clamp(state.RetryRAM.Most)/5*4)
}

// tryAgain is the RAM to try the build of r's environment with that ran short of
// it, from when m can give it more than it is known to need, and whether that is
// now. It is nil if m never can, so the tries come to an end.
func (p *pass) tryAgain(j *job, r *route) (again *claim, now bool) {
	m, key := r.m, r.missing.Key
	state := m.v.Environments[key]
	free, held := p.unclaimed(m), m.heldByBuilds() // which end too
	for other, e := range m.v.Environments {
		if tier, ok := p.s.BuildTiers[other]; other != key && ok && tier <= j.tier {
			free -= clamp(e.HeldRAM) // it may still grow to twice that
		} else if other != key {
			free += clamp(e.HeldRAM) // it stops for this one
		}
	}
	had := clamp(state.ShortRAM)
	if state.RetryRAM != nil {
		had = max(had, clamp(state.RetryRAM.Once), clamp(state.RetryRAM.Most))
	}
	b := &route{j: j, m: m, vi: r.vi, v: r.v, missing: r.missing, build: true, ram: max(1, known(state)+1-held)}
	at, _, ok := p.opening(b, false)
	if !ok {
		return nil, false
	}
	actual := m.free("ram", nil)
	room, here := actual, !at.After(p.now)
	if room < b.ram { // what is about to go counts only if there is too little without
		room, here = m.free("ram", by(at)), false
	}
	need := min(2*had, room+held) - clamp(state.HeldRAM)
	b.ram = min(need, room)
	return &claim{j: j, r: b, at: at, due: at, here: here}, need <= free && actual > 0 && !state.WaitingForBuildRAM(m.v.Sample, uint64(actual))
}

// givenUp blocks r where the build of its environment ran short of RAM and m
// can't give it more, so its job goes elsewhere and keeps nothing here.
func (p *pass) givenUp(r *route) *contract.Reason {
	if r.m.v.ReserveBuildRAM {
		pool := r.m.pools["ram"]
		failed := buildFailedRAM(r)
		if pool == nil || failed == 0 || clamp(failed) < pool.Cap {
			return nil
		}
		x := p.reason(contract.ReasonMemoryHeadroom, r.m.v.ID, nil, fmt.Sprintf("%s can't build its environment: the installer hit its RAM limit of %s", r.m.v.ID, gib(clamp(failed))))
		x.Clears = "a machine can give the environment build more RAM"
		return &x
	}
	state := r.m.v.Environments[r.missing.Key]
	short := known(state)
	if state.ShortRAM == 0 || state.RetryRAM == nil {
		return nil
	}
	if again, _ := p.tryAgain(r.j, r); again != nil {
		return nil
	}
	x := p.reason(contract.ReasonMemoryHeadroom, r.m.v.ID, nil, fmt.Sprintf("%s can't build its environment: the build ran short with %s of RAM, and there is no more for it", r.m.v.ID, gib(short)))
	x.Clears = fmt.Sprintf("%s has more than %s of RAM for it", r.m.v.ID, gib(short))
	x.Next = "to have it tried again, end services or other programs on " + r.m.v.ID + ", or attach a machine with more RAM"
	return &x
}

// buildRoom is free RAM already claimed by builds whose room has opened.
func (m *machine) buildRoom() (n int64) {
	for _, c := range m.claims {
		if c.r.build && c.here {
			n += c.r.ram
		}
	}
	return n
}

// unclaimed is the RAM there now beside what builds that ran short of it claim.
// Until that RAM is there, other builds may use its RAM: they stop for it.
func (p *pass) unclaimed(m *machine) int64 {
	return m.free("ram", nil) - m.buildRoom()
}

// preparing says how far along r's environment is.
func (p *pass) preparing(j *job, r *route) string {
	state := p.out.Environments[j.v.ID]
	on := ""
	if state.Machine != "" && state.Machine != r.m.v.ID {
		on = " on " + state.Machine
	}
	switch {
	case state.State == contract.EnvironmentBuilding && state.RegistryWait && state.Detail != "":
		return state.Detail
	case state.State == contract.EnvironmentBuilding:
		return "its environment is being built" + on
	case slices.ContainsFunc(p.out.Builds[state.Machine], func(b *contract.Build) bool { return slices.Contains(b.Jobs, j.v.ID) }):
		return "its environment is next to be built" + on
	case len(r.m.disk.vols) > 0 && !r.m.disk.fits(r.writes, false):
		return "its environment is not being built: " + r.m.disk.short(r.writes)
	}
	return "its environment is not being built: " + cmp.Or(p.keepsFromBuilding(j, r), state.Detail, "waiting for the machine")
}

// buildsBeside says whether m has a permit for one more build. A build shares
// the processors, so it waits for no idle core and keeps none from a job. A
// start never waits for a build's permit: the build yields to it.
func (m *machine) buildsBeside(key string) bool {
	return slices.Contains(m.build.active, key) || m.setups > len(m.build.active)
}

// replaces is the build that must yield before r's can begin, or "" when
// there is room for both. Each machine replaces one build at a time.
func (p *pass) replaces(j *job, r *route) string {
	id := r.m.v.ID
	if p.out.Build(id, r.missing.Key) != nil || r.m.v.Environments[r.missing.Key].State == contract.EnvironmentBuilding || r.m.buildsBeside(r.missing.Key) ||
		slices.ContainsFunc(p.out.Builds[id], func(b *contract.Build) bool { return b.Replaces != "" }) {
		return ""
	}
	return contract.ReplaceableBuild(j.tier, p.s.BuildTiers, contract.ActiveBuilds(r.m.v.Environments))
}

// keep leaves bytes on a volume to waiting production for the rest of the pass.
func (m *machine) keep(on contract.DiskVolume, bytes uint64) {
	reach := on.RoomBytes
	if on.Idle != nil {
		reach = on.Reach(true)
	}
	all := maps.Clone(m.disk.kept)
	if all == nil {
		all = map[string]kept{}
	}
	all[on.ID] = kept{bytes, reach}
	m.disk.kept, m.base.kept = all, all
}

// wantDisk tells the machine's sweep how much room a waiting job needs.
func (p *pass) wantDisk(r *route) {
	id := r.m.v.ID
	last := r.j.v.Refusals.Disk(id)
	production := r.j.v.Class == "production" && last.Presses(p.now)
	delayed := production && last.OnlyDelayed(r.m.v)
	if id == p.s.StoreHost && r.missing == nil && (r.block == nil || r.block.Code == contract.ReasonDiskHeadroom) && last.Presses(p.now) {
		if _, ok := p.besidesDisk(r); ok {
			p.out.WantCold(r.j.v.ID, p.s.StoreVolume, r.m.v.Sample, production, func(id string) uint64 {
				d := r.m.disk
				return contract.AddBytes(d.taken(id, r.writes.spare), d.added(r.writes, id))
			})
		}
	}
	for _, on := range r.m.v.Sample.Disk {
		v := r.m.disk.vols[on.ID]
		added := r.m.disk.added(r.writes, on.ID)
		need := contract.AddBytes(v.spent, added)
		if !r.m.disk.lacks(on.ID, added, !production) && !(delayed && added > 0) {
			continue
		}
		if production {
			need -= v.landing // the worker would keep that room from the work it was granted to
		}
		p.out.WantDisk(id, on, need, production)
		if production {
			r.m.keep(on, p.out.ProductionNeed[id][on.ID])
		}
	}
}

// yieldDisk has less urgent builds on r's machine give up their disk when it
// is all j lacks there.
func (p *pass) yieldDisk(j *job, r *route) bool {
	m, id := r.m, r.m.v.ID
	if _, taken := p.out.Yields[id]; taken || !j.v.Refusals.Disk(id).Presses(p.now) || m.tight || m.noServer(r) || len(m.claims) > 0 {
		return false
	}
	if _, fits := m.fit(r, nil); !fits {
		return false
	}
	key, ok := m.v.YieldForDisk(j.tier, p.s.BuildTiers, func(freed map[string]uint64) bool {
		on := m.disk
		on.vols = maps.Clone(on.vols)
		for name, bytes := range freed {
			v := on.vols[name]
			v.free = contract.AddBytes(v.free, bytes)
			on.vols[name] = v
		}
		return on.fits(r.writes, false)
	})
	if ok {
		if p.out.Yields == nil {
			p.out.Yields = map[string]string{}
		}
		p.out.Yields[id] = key
	}
	return ok
}

// Avoid an extra check-in for small snapshots. Unknown sizes may cover
// entire repositories, so give them the same treatment as large models.
func missingModel(v *contract.JobView, m *machine) bool {
	const small = 128 << 20
	var bytes uint64
	for _, key := range v.ModelInputs {
		if m.disk.have[key] {
			continue
		}
		if v.SetupDisk == nil || v.SetupDisk.Cache[key] == 0 {
			return true
		}
		bytes = contract.AddBytes(bytes, v.SetupDisk.Cache[key])
	}
	return bytes >= small
}

// A temporary wait for production delays a download without removing
// the requirement to finish it before taking a GPU.
func (p *pass) supportsPrefetch(v *contract.JobView, m *machine) bool {
	return !v.Ephemeral && m.v.Inventory.RetainsData(0) &&
		m.v.Holds.Blocking(v.Project, v.Class) == nil && p.s.Policy.MachineRestriction(v.Project, v.Class, m.v.ID) == ""
}

// One download at a time. Each cache report advances the ranked list.
func (p *pass) prefetch() {
	for _, j := range p.waiting {
		id := j.v.ID
		m := p.byID[p.out.Reasons[id].Machine]
		v := j.v
		if m == nil || j.start != nil || !p.supportsPrefetch(v, m) || p.waitForProduction(m, v, 0, "") {
			continue
		}
		// A producer's accepted cache receipt precedes the next disk report.
		known := false
		if d := v.SetupDisk; d != nil {
			for key := range d.Cache {
				if !m.disk.have[key] && !m.v.RecentInputs[key] {
					known = true
					break
				}
			}
		}
		if !known && (m.v.Sample.InputFetch == nil || !missingModel(v, m)) {
			continue
		}
		if !slices.ContainsFunc(v.Variants, func(x contract.Variant) bool {
			lane, ok := m.v.Inventory.Lane(x.Target)
			return ok && (known || x.Cards > 0) && !isPrivate(v, &x) && (v.ParityKinds == nil || x.Target.On(lane.Kind).ApprovedBy(v.ParityKinds))
		}) {
			continue
		}
		if why := m.v.Sample.InputFetch.Refusal(id); why != "" {
			x := p.out.Reasons[id]
			x.Detail = "Could not download inputs ahead of launch (" + why + "). Will retry at launch. " + x.Detail
			p.out.Reasons[id] = x
			continue
		}
		if p.out.Prefetch[m.v.ID] != "" {
			continue
		}
		// Preserve the previous scope of worker-token access. Newly
		// eligible jobs can fetch only explicitly public snapshots. Older
		// workers cannot enforce this restriction.
		if !known {
			if p.out.PublicModelsOnly == nil {
				p.out.PublicModelsOnly = map[string]bool{}
			}
			p.out.PublicModelsOnly[m.v.ID] = true
		}
		if p.out.Prefetch == nil {
			p.out.Prefetch = map[string]string{}
		}
		p.out.Prefetch[m.v.ID] = id
		if f := m.v.Sample.InputFetch; f != nil && f.Job == id && f.Total > 0 {
			x := p.out.Reasons[id]
			x.Detail = fmt.Sprintf("downloading its model, %.2f of %.2f GB", float64(f.Done)/1e9, float64(f.Total)/1e9)
			if f.ETA > 0 {
				x.Detail += fmt.Sprintf(", about %s left", f.ETA.Round(time.Second))
				if x.Code == contract.ReasonPreparing {
					at := p.now.Add(f.ETA)
					x.By = &at
				}
			}
			p.out.Reasons[id] = x
		}
	}
}
