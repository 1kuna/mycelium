package pour

import (
	"cmp"
	"slices"
	"time"

	"mycelium/v7/contract"
)

// A disk sweep or a missing GPU server can take indefinitely. Only keep
// other work out when room is being cleared or the disk is ready.
func (c *claim) protects() bool {
	m := c.r.m
	return c.j.v.Class == "production" && !m.noServer(c.r) && (c.soon || len(m.disk.vols) == 0 || m.disk.fits(c.r.writes, false))
}

func (p *pass) reserveProduction(m *machine, j *job) {
	if p.out.ProductionReservations == nil {
		p.out.ProductionReservations = map[string][]string{}
	}
	p.out.ProductionReservations[m.v.ID] = append(p.out.ProductionReservations[m.v.ID], j.v.ID)
}

const productionLinger = time.Minute

// Placement and first delivery use the same rule. A ready GPU start
// needs no CPU-only build. A build already chosen can serve both jobs.
func (p *pass) waitForProduction(m *machine, v *contract.JobView, cards int, recipe string) bool {
	if !p.yieldsToProduction(v) || v.Running == nil && cards > 0 && recipe == "" || recipe != "" && p.out.Build(m.v.ID, recipe) != nil {
		return false
	}
	if !m.v.LastProductionEnd.IsZero() && p.now.Sub(m.v.LastProductionEnd) < productionLinger || m.v.PendingProduction {
		return true
	}
	if slices.ContainsFunc(m.v.Running, func(a contract.RunningAttempt) bool {
		return a.Class == "production" && !a.Inactive
	}) || slices.ContainsFunc(m.holds, func(h *hold) bool {
		return h.isStart() && h.production()
	}) {
		return true
	}
	return slices.ContainsFunc(m.claims, (*claim).protects) || slices.ContainsFunc(p.out.Builds[m.v.ID], func(b *contract.Build) bool {
		j := p.jobs[b.Lead]
		return j != nil && j.v.Class == "production"
	})
}

func ordinary(v *contract.JobView) bool {
	return v.Class != "production" && v.Class != "interactive" && v.Class != "deadline" && v.Deadline == nil && v.GiveUpAt == nil
}

// A running job has no queue wait to bound when choosing a move.
// After one hour normal placement applies even during continuous production.
func (p *pass) yieldsToProduction(v *contract.JobView) bool {
	return ordinary(v) && !v.ProductionHelper && (v.Running != nil || p.now.Sub(cmp.Or(v.WaitingSince, v.Queued, p.now)) < time.Hour)
}

const productionWait = "giving production priority on this machine"

func (p *pass) productionReason(v *contract.JobView, machine string) contract.Reason {
	by := cmp.Or(v.WaitingSince, v.Queued, p.now).Add(time.Hour)
	why := p.reason(contract.ReasonBehindHigher, machine, &by, productionWait)
	why.Clears = "production no longer needs this machine or the job has waited an hour"
	why.Next = "Mycelium checks placement again automatically"
	return why
}
