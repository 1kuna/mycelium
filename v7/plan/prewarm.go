package plan

import "mycelium/v7/contract"

// prewarm uses spare worker capacity while a job waits. Only a build the
// worker reports as running can delay a grant.
func (p *pass) prewarm(j *job, routes []*route) *route {
	var building, available []*route
	for _, r := range routes {
		if r.missing == nil || r.ruled != "" || r.m.block != nil || !r.open() && r.block.Code != contract.ReasonWaitingForRoom {
			continue
		}
		if r.building {
			building = append(building, r)
		} else if p.canRequestPrewarm(r) {
			available = append(available, r)
		}
	}
	if len(building) > 0 {
		r, _ := p.best(building)
		m := r.m.v
		state := m.Environments[r.missing.Key]
		state.Machine = m.ID
		p.out.Environments[j.v.ID] = state
		if p.out.Prewarm[m.ID] == nil {
			p.out.Prewarm[m.ID] = r.missing
		}
		return r
	}
	if len(available) > 0 {
		r, _ := p.best(available)
		m := r.m.v
		p.out.Prewarm[m.ID] = r.missing
		p.out.Environments[j.v.ID] = contract.EnvironmentPreparation{Machine: m.ID, State: contract.EnvironmentPending}
		p.pendingPrewarm[j.v.ID] = r.missing.Key
	}
	return nil
}

func (p *pass) canRequestPrewarm(r *route) bool {
	m := r.m.v
	selected := p.out.Prewarm[m.ID]
	return m.Prewarm && !p.foreground[r.missing.Key] && !r.diskBlocked && (selected == nil || selected.Key == r.missing.Key) &&
		m.Sample.FreeCPUs >= 1 && r.m.slack("ram", nil) > 0
}

func (p *pass) readyEnvironment(j *job, r *route) {
	if r.v.CanPrewarm(j.v.Ephemeral, r.m.v) && r.v.MissingEnvironment(r.m.v.Ready) == nil {
		p.out.Environments[j.v.ID] = contract.EnvironmentPreparation{Machine: r.m.v.ID, State: contract.EnvironmentReady}
	}
}

func (p *pass) waitForEnvironment(j *job, r *route) {
	if r.block != nil {
		p.out.Reasons[j.v.ID] = *r.block
		if r.diskBlocked {
			p.out.DiskNeed[r.m.v.ID] = max(p.out.DiskNeed[r.m.v.ID], uint64(r.scratch))
		}
		return
	}
	by := p.soon(r.m)
	if !r.fits {
		if r.known {
			by = r.start
		}
		reason := p.reason(contract.ReasonWaitingForRoom, r.m.v.ID, &by, short(r))
		reason.Clears, reason.Next = "its environment and the required room are ready", "Mycelium prepares the environment and waits for room"
		p.out.Reasons[j.v.ID] = reason
		return
	}
	reason := p.reason(contract.ReasonPreparing, r.m.v.ID, &by, "the worker is building the shared environment")
	reason.Clears, reason.Next = "the build finishes or fails", "Mycelium prepares the environment"
	p.out.Reasons[j.v.ID] = reason
}

func (p *pass) foregroundRecipes(v *contract.Variant) {
	if v.Environment != nil {
		p.foreground[v.Environment.Key] = true
	}
	for _, recipe := range v.SidecarEnvironments {
		p.foreground[recipe.Key] = true
	}
}

// A later grant can supersede a prewarm selected for a higher-ranked job.
func (p *pass) dropConflictingPrewarms() {
	for machine, recipe := range p.out.Prewarm {
		if p.foreground[recipe.Key] {
			delete(p.out.Prewarm, machine)
		}
	}
	for job, key := range p.pendingPrewarm {
		if p.foreground[key] && p.out.Environments[job].State == contract.EnvironmentPending {
			delete(p.out.Environments, job)
		}
	}
}
