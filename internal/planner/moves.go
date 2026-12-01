package planner

import (
	"cmp"
	"slices"
)

type HostFit struct {
	Host  string
	Known bool
	Fits  bool
}

func singleCapableHost(routes []HostFit) (string, Reason) {
	var host string
	for _, r := range routes {
		if !r.Known {
			return "", Reason{Kind: NeedsOwner, Detail: "hardware compatibility unknown"}
		}
		if r.Fits && host != "" && r.Host != host {
			return "", Reason{Kind: CannotRun, Detail: "demand has more than one structurally capable host (occupancy or unknown software support is not uniqueness)"}
		}
		if r.Fits {
			host = r.Host
		}
	}
	if host == "" {
		return "", Reason{Kind: CannotRun, Detail: "hard single-host requirement not established"}
	}
	return host, Reason{}
}

type relocation struct {
	Attempt
	to route
}

type movePlan struct {
	target   route
	victims  []relocation
	released machineRoom
}

func (p *placement) movesFor(w *pending) []Move {
	production := w.job.Tier == Production
	if !production && len(w.hosts) != 1 {
		return nil
	}
	var best movePlan
	for _, host := range w.hosts {
		candidate := p.reclaim(w.job, host, production)
		if len(candidate.victims) > 0 &&
			(len(best.victims) == 0 || p.compareMoves(w.job, candidate, best) < 0) {
			best = candidate
		}
	}
	if len(best.victims) == 0 {
		return nil
	}
	source := &p.rooms[best.target.host]
	source.reserveAfterRelease(best.target.choice, best.released)
	moves := make([]Move, 0, len(best.victims))
	for _, victim := range best.victims {
		p.moving[victim.Job.ID] = true
		m := Move{Job: victim.Job.ID, From: source.ID, ForJob: w.job.ID, Attempt: victim.Key}
		if victim.to.host >= 0 {
			destination := &p.rooms[victim.to.host]
			destination.consume(victim.to.choice, 1)
			m.Destination = &victim.to.start
		}
		moves = append(moves, m)
	}
	return moves
}

func (p *placement) reclaim(j Job, host int, production bool) movePlan {
	source := p.rooms[host]
	_, reason := p.bestVariant(j, source)
	if reason.Kind != WaitingForMemory && reason.Kind != StartingSoon {
		return movePlan{}
	}
	attempts := slices.Clone(source.attempts)
	slices.SortFunc(attempts, victimOrder)
	released := source.clone()
	var victims []relocation
	for _, a := range attempts {
		if !a.Releasable || p.moving[a.Job.ID] || a.Job.Tier > j.Tier ||
			production && a.Job.Tier == j.Tier {
			continue
		}
		to := route{host: -1}
		if a.Resumable {
			to = p.relocation(a.Job, host, victims)
		}
		if to.host == -1 && !production {
			continue
		}
		released.account(a, -1)
		victims = append(victims, relocation{Attempt: a, to: to})
		if c, wait := p.bestVariant(j, released); wait.Kind == "" {
			plan := movePlan{target: route{host, c}, released: released, victims: victims}
			return p.pruneMoves(j, source, plan)
		}
	}
	return movePlan{}
}

func (p *placement) relocation(j Job, source int, victims []relocation) route {
	best := route{host: -1}
	for i, room := range p.rooms {
		if i == source {
			continue
		}
		r := room.clone()
		for _, v := range victims {
			if v.to.host == i {
				r.consume(v.to.choice, 1)
			}
		}
		if c, wait := p.bestVariant(j, r); wait.Kind == "" {
			next := route{i, c}
			if best.host == -1 || p.compareRoutes(j, next, best) < 0 {
				best = next
			}
		}
	}
	return best
}

func (p *placement) pruneMoves(j Job, source machineRoom, plan movePlan) movePlan {
	// An unrelated low-tier attempt can precede the one using the needed card.
	// Keep only releases that contribute to a feasible move.
	for i := len(plan.victims) - 1; i >= 0; i-- {
		probe := source.clone()
		for k, v := range plan.victims {
			if k != i {
				probe.account(v.Attempt, -1)
			}
		}
		if c, wait := p.bestVariant(j, probe); wait.Kind == "" {
			plan.victims = slices.Delete(plan.victims, i, i+1)
			plan.target.choice = c
			plan.released = probe
		}
	}
	return plan
}

func victimOrder(a, b Attempt) int {
	return cmp.Or(cmp.Compare(a.Job.Tier, b.Job.Tier),
		cmp.Compare(overshoot(b), overshoot(a)), prefer(a.Resumable, b.Resumable),
		b.StartedAt.Compare(a.StartedAt), cmp.Compare(a.Job.ID, b.Job.ID))
}

func overshoot(a Attempt) int64 {
	over := max(0, a.RAM.HighWater-a.RAM.Expected)
	for _, f := range a.Devices {
		over = max(over, f.HighWater-f.Expected)
	}
	return over
}

func (p *placement) compareMoves(j Job, a, b movePlan) int {
	return cmp.Or(cmp.Compare(a.victims[len(a.victims)-1].Job.Tier, b.victims[len(b.victims)-1].Job.Tier),
		cmp.Compare(len(a.victims), len(b.victims)), p.compareRoutes(j, a.target, b.target))
}

func (r *machineRoom) reserveAfterRelease(c choice, projected machineRoom) {
	reservation := c
	reservation.start.Cores = max(0, c.start.Cores-(projected.cores-r.cores))
	// Slack and the workstation slice can have different binding arms before
	// and after release. Preserve the required headroom on each independently.
	ram := max(0, c.start.RAM-(projected.ram.slack()-r.ram.slack()))
	if r.Slice != nil {
		ram = max(ram, c.start.RAM-(r.ram.commitment-projected.ram.commitment))
	}
	reservation.start.RAM = ram
	reservation.start.DeviceRAM = slices.Clone(c.start.DeviceRAM)
	for i, bytes := range c.start.DeviceRAM {
		d := c.devices[i]
		reservation.start.DeviceRAM[i] = max(0, bytes-(projected.devices[d].slack()-r.devices[d].slack()))
	}
	r.consume(reservation, 1)
}

func cardReleases(c CardRelease) []Move {
	if c.FreeGB >= c.RequiredGB {
		return nil
	}
	victims := slices.Clone(c.Candidates)
	slices.SortFunc(victims, func(a, b ReleaseCandidate) int {
		if a.Slot != "" && b.Slot != "" {
			return cmp.Or(prefer(!a.ActiveCalls, !b.ActiveCalls), cmp.Compare(b.MemoryGB, a.MemoryGB),
				cmp.Compare(a.Slot, b.Slot))
		}
		return cmp.Or(prefer(a.Slot == "", b.Slot == ""), prefer(a.Stopping, b.Stopping), prefer(a.Resumable, b.Resumable),
			cmp.Compare(a.Tier, b.Tier), cmp.Compare(a.MemoryGB, b.MemoryGB), cmp.Compare(a.Job, b.Job))
	})
	var moves []Move
	for c.FreeGB < c.RequiredGB && len(victims) > 0 {
		shares := make([]float64, len(victims))
		for i, v := range victims {
			shares[i] = v.MemoryGB
		}
		slices.Sort(shares)
		largest, total, last := 0.0, 0.0, 0.0
		for i := len(shares) - 1; i >= 0; i-- {
			last = shares[i]
			largest, total = total, total+last
			if c.FreeGB+total >= c.RequiredGB {
				break
			}
		}
		// The minimum count is the number of largest shares needed. A preferred
		// victim can take the last of those places if its share is sufficient.
		pick := 0
		if c.FreeGB+total >= c.RequiredGB {
			for i, victim := range victims {
				if victim.MemoryGB >= last || c.FreeGB+victim.MemoryGB+largest >= c.RequiredGB {
					pick = i
					break
				}
			}
		}
		moves = append(moves, victims[pick].Move)
		c.FreeGB += victims[pick].MemoryGB
		victims = slices.Delete(victims, pick, pick+1)
	}
	return moves
}
