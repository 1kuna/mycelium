package plan

import (
	"slices"

	"mycelium/v7/contract"
)

// The ordinary recipe remains eligible when the job has no isolated route
// for that variant. A cold isolated route can prepare before a grant.
func preferIsolatedRoutes(routes []*route) []*route {
	isolated := map[int]bool{}
	for _, r := range routes {
		if r.v.UsesIsolatedImages() && r.ruled == "" && r.m.block == nil &&
			(r.open() || r.block.Code == contract.ReasonWaitingForRoom) {
			isolated[r.vi] = true
		}
	}
	return slices.DeleteFunc(routes, func(r *route) bool {
		return isolated[r.vi] && !r.v.UsesIsolatedImages()
	})
}

// prewarm requests the best cold route before it can hold a fence or move
// another job. One outstanding recipe per worker keeps builders serial.
func (p *pass) prewarm(j *job, cold []*route) *route {
	var shared, available []*route
	for _, r := range cold {
		if !p.canChoosePreparation(r) {
			continue
		}
		selected := p.out.Prewarm[r.m.v.ID]
		available = append(available, r)
		if r.m.v.Environments[r.missing.Key].State == contract.EnvironmentBuilding || selected != nil {
			shared = append(shared, r)
		}
	}
	r, _ := p.best(available)
	if r == nil {
		r, _ = p.best(cold)
	} else if common, _ := p.best(shared); common != nil && j.v.Refused[common.m.v.ID] == j.v.Refused[r.m.v.ID] {
		r = common // share a build when doing so does not repeat a failed route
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
	case r.diskBlocked || m.Sample.AtDiskFloor():
		state.Detail = "waiting for disk headroom"
	}
	p.out.Environments[j.v.ID] = state
	if p.canChoosePreparation(r) {
		if p.out.Prewarm[m.ID] == nil {
			p.out.Prewarm[m.ID] = r.missing
		}
		if p.out.Prewarm[m.ID].Key == r.missing.Key {
			p.out.PrewarmJobs[m.ID] = append(p.out.PrewarmJobs[m.ID], j.v.ID)
		}
	}
	return r
}

func (p *pass) canChoosePreparation(r *route) bool {
	selected := p.out.Prewarm[r.m.v.ID]
	return p.canPrepare(r) && (selected == nil || selected.Key == r.missing.Key)
}

func (p *pass) canPrepare(r *route) bool {
	state := r.m.v.Environments[r.missing.Key]
	if state.RetryAt != nil && p.now.Before(*state.RetryAt) {
		return false
	}
	if contract.OtherPreparation(r.m.v.Environments, r.missing.Key) != "" {
		return p.canYieldPreparation(r)
	}
	return r.m.v.Prewarm && !r.diskBlocked && !r.m.v.Sample.AtDiskFloor() &&
		(state.State == contract.EnvironmentBuilding || r.m.v.Sample.FreeCPUs >= 1 && r.m.slack("ram", nil) > 0)
}

// Yielding the builder can free the very resources needed to admit its replacement.
func (p *pass) canYieldPreparation(r *route) bool {
	if !r.m.v.Prewarm || r.j.v.Class != "production" {
		return false
	}
	if r.block != nil && r.block.Code != contract.ReasonMemoryReading && r.block.Code != contract.ReasonWaitingForRoom {
		return false
	}
	active := contract.OtherPreparation(r.m.v.Environments, r.missing.Key)
	return active != "" && p.s.Needed[active] != "production"
}

func (p *pass) readyEnvironment(j *job, r *route) {
	if r.v.PreparesBeforeGrant(j.v.Ephemeral, r.m.v) && r.missing == nil {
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
	reason := p.reason(contract.ReasonPreparing, r.m.v.ID, &by, "waiting for a cached environment before granting the attempt")
	reason.Clears, reason.Next = "the worker publishes the completed environment", "Mycelium prepares the environment"
	p.out.Reasons[j.v.ID] = reason
}
