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

// Check charges st if it still fits, and otherwise says what it lacks.
func (d *delivery) Check(st contract.Start) (lacks string, disk bool) {
	p, m, j := d.p, d.m, d.p.jobs[st.Job]
	r := p.route(j, st.Variant, m)
	switch {
	case r.never != "":
		return r.never, false
	case r.block != nil:
		return r.block.Code, r.block.Code == contract.ReasonDiskHeadroom
	}
	if limit := p.limit(j.v); limit != "" {
		return limit, false
	}
	// The grant's own sizes count, not what would be guessed for it now.
	r.ram, r.cores, r.width, r.whole, r.rest, r.guessed, r.squeezed = clamp(st.Expected["ram"]), st.Cores, len(st.Devices), st.Whole, false, false, false
	r.cards = slices.DeleteFunc(slices.Clone(r.cards), func(c *card) bool { return !slices.Contains(st.Devices, c.d.ID) })
	if len(r.cards) != r.width {
		return "its GPU is gone", false
	}
	for _, c := range r.cards {
		if n, ok := st.WholePeaks[c.d.ID]; ok {
			r.card = max(r.card, clamp(n))
		} else if !st.Whole {
			r.card = max(r.card, clamp(st.Expected[c.d.ID]))
		}
	}
	switch {
	case m.tight:
		return "RAM is short", false
	case m.setups <= 0:
		return "the machine is preparing as many launches as it can", false
	case len(m.disk.vols) > 0 && !m.disk.fits(r.writes, false):
		return "needs more disk: the sweep evicts cache nobody is using", true
	}
	if !m.holdsBeside(r) {
		return p.lacks(r), false
	}
	m.add(r, st.Devices, p.now)
	m.setups--
	m.disk = m.disk.spend(r.writes)
	p.count(j.v, 1)
	return "", false
}

// holdsBeside is fit without asking whether r's processor use pays.
func (m *machine) holdsBeside(r *route) bool {
	free := *m
	free.idle = free.cores * float64(len(m.holds)+2)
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
		if pl == nil || pl.free < 0 && !(whole && slices.Contains(devices, name)) {
			return false
		}
	}
	return true
}

// CanStage says whether the job a build is for could still use it here.
func (d *delivery) CanStage(v contract.JobView, recipe string) bool {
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
// that replaces another takes over its permit and core.
func (d *delivery) AdmitPreparation(_ []string, recipe string, bytes uint64, replaces string) bool {
	m := d.m
	need := writes{shared: map[string]uint64{"env/" + recipe: bytes}}
	building := m.v.Environments[recipe].State == contract.EnvironmentBuilding
	switch ram := m.pools["ram"]; {
	case m.block != nil || replaces == "" && !slices.Contains(m.build.active, recipe) && m.setups <= 0:
		return false
	case len(m.disk.vols) > 0 && !m.disk.fits(need, false):
		return false
	case building || replaces != "":
	case m.v.BuildRAM > 0 || m.tight || ram == nil || ram.free <= 0 || m.v.Environments[recipe].WaitingForBuildRAM(m.v.Sample, uint64(ram.free)):
		return false
	default:
		m.idle--
	}
	if replaces == "" && !slices.Contains(m.build.active, recipe) {
		m.build.active = append(m.build.active, recipe)
		m.setups--
	}
	m.disk = m.disk.spend(need)
	return true
}
