package pour

import (
	"cmp"
	"slices"

	"mycelium/v7/contract"
)

// build is a machine's one environment builder.
type build struct {
	held bool   // it is busy, or a recipe has been offered
	key  string // recipe this pass chose
}

func newBuild(v *contract.MachineView) build {
	return build{held: v.PreparationHeld || v.BuildRAM > 0 || contract.OtherPreparation(v.Environments, "") != ""}
}

// prepare asks for the environment j needs where it would start soonest, so
// getting ready happens while it waits. It also asks for the disk it lacks.
func (p *pass) prepare(j *job, routes []*route, c *claim) {
	var best, full *route
	for _, r := range routes {
		if r.never != "" || r.trial || r.block != nil && r.block.Code != contract.ReasonWaitingForRoom {
			continue
		}
		if len(r.m.disk.vols) > 0 && !r.m.disk.fits(r.writes, false) {
			p.wantDisk(r)
			if full == nil && r.missing != nil {
				full = r
			}
			continue
		}
		if r.missing != nil && p.canBuild(j, r) && (best == nil || c != nil && c.r == r || c != nil && c.r != best && r.ready+r.run < best.ready+best.run) {
			best = r
		}
	}
	if c != nil && c.r.missing == nil && c.r.v.PreparesBeforeGrant(isPrivate(j.v, c.r.v), c.r.m.v) {
		p.out.Environments[j.v.ID] = contract.EnvironmentPreparation{Machine: c.r.m.v.ID, State: contract.EnvironmentReady}
	}
	if best == nil {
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
	p.out.PrewarmJobs[v.ID] = append(p.out.PrewarmJobs[v.ID], j.v.ID)
	p.build(j, best, state)
}

// build asks r's machine for the environment r lacks.
func (p *pass) build(j *job, best *route, state contract.EnvironmentPreparation) {
	m, v := best.m, best.m.v
	if p.out.Prewarm[v.ID] == nil {
		p.out.Prewarm[v.ID] = best.missing
		if j.tier != contract.TrialTier { // a rebuild for a trial goes behind every start
			m.build.key = best.missing.Key
		}
		if state.State != contract.EnvironmentBuilding {
			m.idle--
			if !m.build.held {
				m.setups--
			}
			m.disk = m.disk.spend(writes{shared: map[string]uint64{"env/" + best.missing.Key: best.missing.BuildDisk(v.BuildStaging)}})
		}
	}
	if j.v.ParityKinds != nil {
		if p.out.PrewarmTargets == nil {
			p.out.PrewarmTargets = map[string]contract.ExecutionTarget{}
		}
		p.out.PrewarmTargets[j.v.ID] = best.v.Target.On(v.Inventory.KindFor(best.v.Target))
	}
	d := p.out.PrewarmDemand[v.ID]
	if d.Lead == "" {
		stage := contract.JobView{ID: j.v.ID, Variants: slices.Clone(j.v.Variants), SetupDisk: j.v.SetupDisk, PrivateDisk: j.v.PrivateDisk, Ephemeral: j.v.Ephemeral}
		if v.Inventory.SupportsTargetedStaging() {
			for i, x := range stage.Variants {
				stage.Variants[i] = x.ForPrewarmStage(v.Inventory)
			}
		}
		d.Lead, d.DiskWeight, d.Stage = j.v.ID, contract.DiskWeight(j.v.Class, j.v.Priority), &stage
		if j.v.Spare || j.tier == contract.TrialTier {
			d.DiskWeight = 1
		}
		d.Replaces = contract.OtherPreparation(v.Environments, best.missing.Key)
		if best.v.Form != nil && best.v.Form.Check {
			d.Form = &contract.FormBuild{Job: j.v.ID, Work: j.v.Work, Program: kind(j), Variant: contract.VariantKeyOn(*best.v, v.Inventory.KindFor(best.v.Target))}
		}
	}
	d.Logs, d.Scratch = d.Logs || j.v.Logs, max(d.Scratch, best.v.MinScratch)
	p.out.PrewarmDemand[v.ID] = d
}

// prepareToo adds j to what is being prepared for a job of the same shape.
func (p *pass) prepareToo(j, first *job) {
	state, ok := p.out.Environments[first.v.ID]
	if !ok {
		return
	}
	p.out.Environments[j.v.ID] = state
	if ids := p.out.PrewarmJobs[state.Machine]; slices.Contains(ids, first.v.ID) {
		p.out.PrewarmJobs[state.Machine] = append(ids, j.v.ID)
	}
	if t, ok := p.out.PrewarmTargets[first.v.ID]; ok {
		p.out.PrewarmTargets[j.v.ID] = t
	}
}

func (p *pass) canBuild(j *job, r *route) bool {
	m, v := r.m, r.m.v
	if chosen := p.out.Prewarm[v.ID]; chosen != nil {
		return chosen.Key == r.missing.Key
	}
	state := v.Environments[r.missing.Key]
	switch ram := m.pools["ram"]; {
	case !v.Prewarm || m.block != nil || state.WaitingToRetry(p.now, v.Sample) || state.Cause.BuildRepairDetail() != "":
		return false
	case state.State == contract.EnvironmentBuilding:
		return true
	case ram == nil || ram.free <= 0 || state.WaitingForBuildRAM(v.Sample, uint64(ram.free)):
		return false
	}
	if other := contract.OtherPreparation(v.Environments, r.missing.Key); other != "" {
		return contract.CanReplaceBuild(j.tier, p.s.BuildTiers, other)
	}
	return v.BuildRAM == 0 && (m.build.held || m.setups > 0)
}

// wantDisk tells the machine's sweep how much room a waiting job needs.
func (p *pass) wantDisk(r *route) {
	id := r.m.v.ID
	for name, v := range r.m.disk.vols {
		need := contract.AddBytes(v.spent, r.m.disk.added(r.writes, name))
		if need <= v.free && !v.unsettled {
			continue
		}
		if p.out.VolumeNeed == nil {
			p.out.VolumeNeed = map[string]map[string]uint64{}
		}
		if p.out.VolumeNeed[id] == nil {
			p.out.VolumeNeed[id] = map[string]uint64{}
		}
		p.out.VolumeNeed[id][name] = max(p.out.VolumeNeed[id][name], need)
		p.out.DiskNeed[id] = max(p.out.DiskNeed[id], need)
	}
}

// prefetch sends each machine the inputs of the first job expected there, so
// it starts with nothing left to fetch.
func (p *pass) prefetch() {
	for _, j := range p.waiting {
		m := p.byID[p.out.Reasons[j.v.ID].Machine]
		if m == nil || j.start != nil || j.v.Ephemeral || j.v.SetupDisk == nil || p.out.Prefetch[m.v.ID] != "" || !m.v.Inventory.RetainsData(0) ||
			p.s.Policy.MachineRestriction(j.v.Project, j.v.Class, m.v.ID) != "" ||
			!slices.ContainsFunc(j.v.Variants, func(v contract.Variant) bool {
				lane, ok := m.v.Inventory.Lane(v.Target)
				return ok && !isPrivate(j.v, &v) && (j.v.ParityKinds == nil || v.Target.On(lane.Kind).ApprovedBy(j.v.ParityKinds))
			}) {
			continue
		}
		for key := range j.v.SetupDisk.Cache {
			if !m.disk.have[key] {
				if p.out.Prefetch == nil {
					p.out.Prefetch = map[string]string{}
				}
				p.out.Prefetch[m.v.ID] = j.v.ID
				break
			}
		}
	}
}
