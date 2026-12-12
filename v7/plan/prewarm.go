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
		if r.v.UsesIsolatedImages() && r.allowsPreparation() {
			isolated[r.vi] = true
		}
	}
	return slices.DeleteFunc(routes, func(r *route) bool {
		return isolated[r.vi] && !r.v.UsesIsolatedImages()
	})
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
		available = append(available, r)
		if j.v.Replica && r.fits && r.fence == nil {
			openings = append(openings, r)
		}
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
	case r.preparationDiskBlocked():
		state.Detail = fmt.Sprintf("waiting for disk headroom (%d bytes needed, %d bytes available above the floor)",
			r.preparationDisk(), max(0, r.m.disk))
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
	m := r.m
	state := m.v.Environments[r.missing.Key]
	if state.RetryAt != nil && p.now.Before(*state.RetryAt) {
		return false
	}
	if !m.v.Prewarm || m.block != nil || r.preparationDiskBlocked() {
		return false
	}
	if state.State == contract.EnvironmentBuilding {
		return true
	}
	if active := contract.OtherPreparation(m.v.Environments, r.missing.Key); active != "" {
		// Yield can free the CPU and RAM needed by the replacement.
		return (m.v.BuildRAM > 0 || m.slack("ram", nil) > 0) && r.j.v.Class == "production" && p.s.Needed[active] != "production"
	}
	return m.slack("ram", nil) > 0 && m.preparationCores() >= 1
}

// On a shared host a builder spends one core of the same allowance as jobs.
func (m *machine) preparationCores() float64 {
	if m.v.Role == "interactive" {
		return m.cpu
	}
	return m.v.Sample.FreeCPUs
}

// PreparationRoom rechecks a proposed builder after all pending grants,
// using the same high-water marks and pending growth as placement.
func PreparationRoom(mv *contract.MachineView) (float64, uint64) {
	m := accountMemory(mv)
	if mv.Sample.MemoryStale || m.startHeld || m.released {
		return 0, 0
	}
	return m.preparationCores(), uint64(max(0, m.slack("ram", nil)))
}

// A lower-ranked ready job can have taken the last room after the cold
// route was selected. Existing builds and yield requests keep their slot.
func (p *pass) trimPreparations() {
	for id := range p.out.Prewarm {
		m := p.byID[id]
		if m.v.Role == "interactive" && contract.OtherPreparation(m.v.Environments, "") == "" &&
			(m.cpu < 1 || m.slack("ram", nil) <= 0) {
			delete(p.out.Prewarm, id)
			delete(p.out.PrewarmJobs, id)
		}
	}
}

func (r *route) preparationDiskBlocked() bool {
	m := r.m
	return r.diskBlocked || m.v.Sample.AtDiskFloor() ||
		m.v.Environments[r.missing.Key].State != contract.EnvironmentBuilding && m.disk < clampBytes(r.preparationDisk())
}

func (r *route) preparationDisk() uint64 {
	return r.missing.PreparationDisk(r.v.MinScratch, r.m.v.BuildStaging)
}

func (p *pass) readyEnvironment(j *job, r *route) {
	if r.v.PreparesBeforeGrant(j.v.Ephemeral, r.m.v) && r.missing == nil {
		p.out.Environments[j.v.ID] = contract.EnvironmentPreparation{Machine: r.m.v.ID, State: contract.EnvironmentReady}
	}
}

func (p *pass) waitForEnvironment(j *job, r *route) {
	if r.preparationDiskBlocked() {
		m := r.m.v.ID
		p.out.DiskNeed[m] = max(p.out.DiskNeed[m], r.preparationDisk())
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
	// A replacement can need a new image. Keep its opening while the
	// worker prepares it, or an exclusive job could take the released card.
	if j.v.Replica && r.fence == nil && p.canChoosePreparation(r) {
		p.fenceRoom(r, p.now, true, p.releasedBy(r, p.now))
	}
	reason := p.reason(contract.ReasonPreparing, r.m.v.ID, &by, "waiting for a cached environment before granting the attempt")
	reason.Clears, reason.Next = "the worker publishes the completed environment", "Mycelium prepares the environment"
	p.out.Reasons[j.v.ID] = reason
}
