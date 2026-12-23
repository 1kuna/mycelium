package plan

import (
	"fmt"
	"slices"

	"mycelium/v7/contract"
)

// Environment builds can run while the payload waits for a job account.
func (r *route) allowsPreparation() bool {
	return r.ruled == "" && r.m.block == nil &&
		(r.block == nil || r.block.Code == contract.ReasonWaitingForRoom || r.block.Code == contract.ReasonDarwinRepair || r.block.Code == contract.ReasonDarwinJobCleanup)
}

// The ordinary recipe remains eligible when the job has no isolated route
// for that variant. A cold isolated route can prepare before a grant.
func preferIsolatedRoutes(routes []*route) []*route {
	isolated := map[int]bool{}
	for _, r := range routes {
		if r.v.UsesIsolatedImages() && r.allowsPreparation() && (!r.diskBlocked || r.m.volumes.space == nil && r.m.v.Inventory.RetainsData(0)) {
			isolated[r.vi] = true
		}
	}
	return slices.DeleteFunc(routes, func(r *route) bool {
		return isolated[r.vi] && !r.v.UsesIsolatedImages()
	})
}

func (j *job) pricesPreparation() bool {
	v := j.v
	return v.Opening == nil && (v.Replica && v.PlacementCost != nil || v.VerifiedOnly && !v.LegacyPlan)
}

func (p *pass) fasterPreparation(cold, other *route) bool {
	j := cold.j.v
	if !cold.j.pricesPreparation() {
		return false
	}
	// A stalled installer cannot promise an earlier finish. Keep the
	// ready route once the build has already consumed its setup estimate.
	state := cold.m.v.Environments[cold.missing.Key]
	if state.RegistryWait || state.BuildElapsed != nil && *state.BuildElapsed >= cold.est.Setup {
		return false
	}
	return cold.open() && cold.fits && cold.fence == nil &&
		(cold.m.v.Role != "interactive" || other.m.v.Role == "interactive") &&
		(!other.matched() || cold.matched()) && j.Refused[cold.m.v.ID] <= j.Refused[other.m.v.ID] &&
		p.worthWaiting(cold.j, cold, other)
}

// prewarm requests the best cold route. One outstanding recipe per worker
// keeps builders serial.
func (p *pass) prewarm(j *job, cold []*route) *route {
	var shared, available, openings []*route
	for _, r := range cold {
		if !p.canChoosePreparation(r) {
			continue
		}
		selected := p.out.Prewarm[r.m.v.ID]
		state := r.m.v.Environments[r.missing.Key]
		available = append(available, r)
		if j.v.Replica && r.fits && r.fence == nil {
			openings = append(openings, r)
		}
		if !state.RegistryWait && (state.State == contract.EnvironmentBuilding || selected != nil) {
			shared = append(shared, r)
		}
	}
	r, _ := p.best(available)
	if r == nil {
		r, _ = p.best(cold)
	} else if common, _ := p.best(shared); common != nil && j.v.Refused[common.m.v.ID] == j.v.Refused[r.m.v.ID] &&
		!p.fasterPreparation(r, common) {
		r = common // share a build when doing so does not repeat a failed route
	}
	// An earlier copy can already own the last opening beside a shared
	// build. Prefer another worker that can prepare and hold this copy.
	if len(openings) > 0 && (!r.fits || r.fence != nil) {
		r, _ = p.best(openings)
	}
	m := r.m.v
	state, ok := m.Environments[r.missing.Key]
	if !ok {
		state.State = contract.EnvironmentPending
	}
	state.Machine = m.ID
	switch {
	case !m.Prewarm:
		state.Detail = "waiting for the worker to support background preparation"
	case r.m.volumes.space != nil && p.preparationDiskBlocked(r):
		state.Detail = "waiting for disk headroom on the state or cache volume"
	case p.preparationDiskBlocked(r):
		state.Detail = fmt.Sprintf("waiting for disk headroom (%d bytes needed, %d bytes of room in the storage reservation)",
			r.preparationDisk(), max(0, r.m.disk))
	}
	p.out.Environments[j.v.ID] = state
	if p.canChoosePreparation(r) {
		if p.out.Prewarm[m.ID] == nil {
			p.out.Prewarm[m.ID] = r.missing
		}
		p.admitPreparation(r.m, r.missing.Key, r.preparationDisk(), true)
		if p.out.Prewarm[m.ID].Key == r.missing.Key {
			p.out.PrewarmJobs[m.ID] = append(p.out.PrewarmJobs[m.ID], j.v.ID)
			if j.v.ParityKinds != nil {
				if p.out.PrewarmTargets == nil {
					p.out.PrewarmTargets = make(map[string]contract.ExecutionTarget)
				}
				lane, _ := m.Inventory.Lane(r.v.Target)
				p.out.PrewarmTargets[j.v.ID] = r.v.Target.On(lane.Kind)
			}
			demand := addDemand(p.out.PrewarmDemand[m.ID], j.v, m.Inventory, r.v.MinScratch)
			demand.Replaces = contract.OtherPreparation(m.Environments, r.missing.Key)
			p.out.PrewarmDemand[m.ID] = demand
		}
	}
	return r
}

// Jobs join in rank order, so the first is the lead. The lead keeps only
// the fields a check-in needs to recheck its setup on the worker's volumes.
func addDemand(d contract.PrewarmDemand, j *contract.JobView, inv contract.Inventory, scratch uint64) contract.PrewarmDemand {
	if d.Lead == "" {
		d.Lead = j.ID
		d.DiskWeight = contract.DiskWeight(j.Class, j.Priority)
		if j.Spare {
			d.DiskWeight = 1
		}
		d.Stage = &contract.JobView{ID: j.ID, Variants: j.Variants, SetupDisk: j.SetupDisk, PrivateDisk: j.PrivateDisk,
			Ephemeral: j.Ephemeral, LegacyPlan: j.LegacyPlan}
		if !j.LegacyPlan && inv.SupportsTargetedStaging() {
			d.Stage.Variants = slices.Clone(j.Variants)
			for i, v := range d.Stage.Variants {
				d.Stage.Variants[i] = v.ForPrewarmStage(inv)
			}
		}
	}

	d.Logs = d.Logs || j.Logs
	d.Scratch = max(d.Scratch, scratch)
	return d
}

func (p *pass) canChoosePreparation(r *route) bool {
	selected := p.out.Prewarm[r.m.v.ID]
	return p.canPrepare(r) && (selected == nil || selected.Key == r.missing.Key)
}

func (p *pass) canPrepare(r *route) bool {
	m := r.m
	state := m.v.Environments[r.missing.Key]
	if state.WaitingToRetry(p.now, m.v.Sample) {
		return false
	}
	if !m.v.Prewarm || m.block != nil || p.preparationDiskBlocked(r) {
		return false
	}
	if state.State == contract.EnvironmentBuilding {
		return true
	}
	if p.admitPreparation(m, r.missing.Key, r.preparationDisk(), false) != "" {
		return false
	}
	if active := contract.OtherPreparation(m.v.Environments, r.missing.Key); active != "" {
		// Yield can free the CPU needed to admit the replacement.
		return contract.CanReplaceBuild(r.j.rank.tier, p.s.BuildTiers, active)
	}
	return m.v.BuildRAM == 0 && m.v.Sample.FreeCPUs >= 1
}

func (p *pass) preparationDiskBlocked(r *route) bool {
	m := r.m
	if m.volumes.space != nil {
		return !r.diskFits()
	}
	room, blocked := m.disk, r.diskBlocked
	// The ledger has already debited a selected recipe. Share
	// that staging charge once, then check this job's own scratch too.
	if m.preparationKey == r.missing.Key {
		room += m.preparationDisk
		blocked = room < r.scratch
	}
	return blocked || m.v.Sample.DiskFull() ||
		m.v.Environments[r.missing.Key].State != contract.EnvironmentBuilding && room < clampBytes(r.preparationDisk())
}

func (r *route) preparationDisk() uint64 {
	if r.m.volumes.space != nil {
		return r.missing.BuildDisk(r.m.v.BuildStaging)
	}
	return r.missing.PreparationDisk(r.v.MinScratch, r.m.v.BuildStaging)
}

func (p *pass) readyEnvironment(j *job, r *route) {
	if r.v.PreparesBeforeGrant(j.v.Ephemeral, r.m.v) && r.missing == nil {
		p.out.Environments[j.v.ID] = contract.EnvironmentPreparation{Machine: r.m.v.ID, State: contract.EnvironmentReady}
	}
}

func (p *pass) waitForEnvironment(j *job, r *route) {
	p.quote(r)
	if p.preparationDiskBlocked(r) {
		p.reclaim(r)
	}
	if r.block != nil {
		p.out.Reasons[j.v.ID] = *r.block
		return
	}
	state := p.out.Environments[j.v.ID]
	by := p.soon(r.m)
	if state.RetryAt != nil {
		by = maxTime(by, *state.RetryAt)
	}
	if !r.fits {
		if r.known {
			by = r.start
		}
		reason := p.reason(contract.ReasonWaitingForRoom, r.m.v.ID, &by, short(r))
		reason.Clears, reason.Next = "its environment and the required room are ready", "Mycelium prepares the environment and waits for room"
		p.out.Reasons[j.v.ID] = reason
		return
	}
	// Keep a replacement's opening while it builds. An admitted exclusive
	// production build also needs its opening clear of new resident engines.
	protect := !j.v.LegacyPlan && j.v.Class == "production" && r.wholeDev
	if (j.v.Replica || protect) && r.fence == nil && p.canChoosePreparation(r) {
		p.fenceRoom(r, p.now, true, p.releasedBy(r, p.now))
	}
	detail := "waiting for a cached environment before granting the attempt"
	if state.RegistryWait {
		detail = state.Detail
	}
	reason := p.reason(contract.ReasonPreparing, r.m.v.ID, &by, detail)
	reason.Clears, reason.Next = "the worker publishes the completed environment", "Mycelium prepares the environment"
	p.out.Reasons[j.v.ID] = reason
}

func (m *machine) builderRoom(key string) bool {
	ram := m.pools["ram"]
	return !m.v.Sample.MemoryStale && !m.startHeld && !m.released && ram != nil && ram.slack > 0 &&
		!m.v.Environments[key].WaitingForBuildRAM(m.v.Sample, uint64(ram.slack))
}
