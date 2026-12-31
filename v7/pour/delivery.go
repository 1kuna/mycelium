package pour

import (
	"slices"
	"time"

	"mycelium/v7/contract"
)

// delivery replays grants against the check-in that would deliver them, in
// the order they were made. It asks only what may have changed since: memory,
// disk, slots, exclusive use and limits. Whether the start was worth it was
// decided when it was planned.
type delivery struct {
	p *pass
	m *machine
}

func (planner) Delivery(now time.Time, policy contract.Policy, m contract.MachineView, jobs []contract.JobView) contract.Delivery {
	for i := range jobs {
		jobs[i].VerifiedOnly = false // these views carry no history to verify it with; the plan did
	}
	p := newPass(&contract.Snapshot{Now: now, Policy: policy, Machines: []contract.MachineView{m}, Jobs: jobs})
	return &delivery{p, p.machines[0]}
}

// IncludePeer has nothing to add: only a machine's own check-in can say what
// it has room for.
func (d *delivery) IncludePeer(contract.MachineView) {}

// ReservePeer counts an earlier grant on another machine towards the limits
// both share.
func (d *delivery) ReservePeer(st contract.Start) {
	if j := d.p.jobs[st.Job]; j != nil {
		d.p.count(j.v, 1)
	}
}

// Check charges st if it still fits, and otherwise says what it lacks. The
// sizes and cards are the grant's own: nothing is sized again here, because a
// second opinion from less evidence would refuse the same grant for ever.
func (d *delivery) Check(st contract.Start) (lacks string, disk bool) {
	p, m, j := d.p, d.m, d.p.jobs[st.Job]
	r, lane, pending := p.facts(j, st.Variant, m)
	if r.never != "" {
		return r.never, false
	}
	pin := j.v.PinDevice
	if r.v.LeavesPin() {
		pin = ""
	}
	r.ram, r.cores, r.width, r.whole = clamp(st.Expected["ram"]), st.Cores, len(st.Devices), st.Whole
	r.est.HostSource = st.MemorySources["ram"]
	for _, c := range m.cards {
		if slices.Contains(st.Devices, c.d.ID) && lane.DeviceFor(*r.v, *c.d, pin) {
			r.cards = append(r.cards, c)
			if n, ok := st.WholePeaks[c.d.ID]; ok {
				r.card = max(r.card, clamp(n))
			} else if !st.Whole {
				r.card = max(r.card, clamp(st.Expected[c.d.ID]))
			}
		}
	}
	least, leastCard := leastMemory(r.v, lane.Kind.MemoryLayout == "unified")
	switch {
	case len(r.cards) != r.width:
		return "its GPU is gone", false
	case !r.allows(st.Devices):
		return contract.CauseQualificationFailed, false
	case r.ram < least || r.cores < min(float64(r.v.MinCPUCores), m.cores) || leastCard > 0 && r.card > 1 && r.card*int64(r.width) < leastCard:
		return "less than its author says it needs", false // granted before that was read
	}
	if b := p.blocked(r, lane, pending); b != nil {
		return b.Code, b.Code == contract.ReasonDiskHeadroom
	}
	if p.waitForProduction(m, j.v, r.width, "") {
		return "waiting for production work", false
	}
	if limit := p.limit(j.v); limit != "" {
		return limit, false
	}
	switch {
	case m.tight:
		return "RAM is short", false
	case m.noServer(r):
		return p.lacks(r), false
	case m.setups <= 0:
		return "the machine is preparing as many launches as it can", false
	case len(m.disk.vols) > 0 && !m.disk.fits(r.writes, false):
		return "needs more disk: the sweep evicts cache nobody is using", true
	}
	if !m.holdsBeside(r) {
		return p.lacks(r), false
	}
	// Match the planner's build accounting. holdsBeside already checked
	// that a RAM probe leaves the service's full grant available.
	if st.BuildRoom > 0 && ordinary(j.v) && !j.v.ProductionHelper && m.free("ram", nil)-r.ram < st.BuildRoom {
		return "the environment build is using its retry room", false
	}
	j.start = m.add(r, st.Devices, p.now)
	m.setups--
	m.disk = m.disk.spend(r.writes)
	p.count(j.v, 1)
	return "", false
}

// holdsBeside is fit without asking whether r's processor use pays.
func (m *machine) holdsBeside(r *route) bool {
	free := *m
	free.idle = free.cores * float64(len(m.holds)+2)
	free.agreed = true
	free.v = &contract.MachineView{Inventory: m.v.Inventory}
	_, ok := free.fit(r, nil)
	return ok
}

// ResendFits says whether a grant the worker may already know still has the
// room it was charged for.
func (d *delivery) ResendFits(expected map[string]uint64, whole bool, devices []string) bool {
	m := d.m
	if m.tight || m.pools["ram"] == nil {
		return false
	}
	for name := range expected {
		pl := m.pools[name]
		if pl == nil || m.free(name, nil) < 0 && !(whole && slices.Contains(devices, name)) {
			return false
		}
	}
	return true
}

// CanStage says whether the job a build is for could still use it here.
func (d *delivery) CanStage(v contract.JobView, recipe string) bool {
	if d.p.waitForProduction(d.m, &v, 0, recipe) {
		return false
	}
	if !d.m.v.Sample.HasVolumeLedger() {
		return true
	}
	j := &job{v: &v, tier: contract.BuildTier(v.Spare, v.Class, v.Priority)}
	for vi := range v.Variants {
		r := d.p.price(j, vi, d.m)
		if r.never == "" && r.block == nil && r.missing != nil && r.missing.Key == recipe && d.m.disk.fits(r.writes, false) {
			return true
		}
	}
	return false
}

// AdmitPreparation charges a build of recipe if there is room for it now. One
// that replaces another takes over its permit.
func (d *delivery) AdmitPreparation(_ []string, recipe string, bytes, ram uint64, replaces string) bool {
	m := d.m
	need := writes{shared: map[string]uint64{"env/" + recipe: bytes}}
	state := m.v.Environments[recipe]
	building := state.State == contract.EnvironmentBuilding
	existing := m.v.BuildMemory[recipe].Cap > 0
	b := &route{m: m, build: true}
	if m.v.ReserveBuildRAM {
		state.RetryRAM = nil
	}
	switch room := m.freeFor(b, "ram", nil); {
	case m.block != nil || replaces == "" && !slices.Contains(m.build.active, recipe) && m.setups <= len(m.build.active):
		return false
	case len(m.disk.vols) > 0 && !m.disk.fits(need, false):
		return false
	case existing || building || replaces != "":
	case m.v.BuildRAM > 0 || m.tight || room <= 0 || ram > uint64(room) || state.WaitingForBuildRAM(m.v.Sample, uint64(room)):
		return false
	}
	if replaces == "" && !slices.Contains(m.build.active, recipe) {
		m.build.active = append(m.build.active, recipe)
	}
	if !existing && !building && replaces == "" && ram > 0 {
		m.restore(&hold{buildKey: recipe, need: map[string]int64{"ram": clamp(ram)}})
	}
	m.disk = m.disk.spend(need)
	return true
}
