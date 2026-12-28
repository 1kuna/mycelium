package pour

import (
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

// Placement and first delivery use the same rule. A ready GPU start
// needs no CPU-only build. A build already chosen can serve both jobs.
func (p *pass) waitForProduction(m *machine, v *contract.JobView, cards int, recipe string) bool {
	if !p.yieldsToProduction(v) || cards > 0 && recipe == "" || recipe != "" && p.out.Build(m.v.ID, recipe) != nil {
		return false
	}
	if m.v.PendingProduction || len(p.out.ProductionReservations[m.v.ID]) > 0 {
		return true
	}
	if slices.ContainsFunc(m.holds, func(h *hold) bool {
		return h.production() && (h.a == nil && h.j.start == h || h.a != nil && !h.a.Exited && !h.a.Stopping && !h.a.Inactive)
	}) {
		return true
	}
	return slices.ContainsFunc(m.claims, (*claim).protects) || slices.ContainsFunc(p.out.Builds[m.v.ID], func(b *contract.Build) bool {
		j := p.jobs[b.Lead]
		return j != nil && j.v.Class == "production"
	})
}

func ordinary(v *contract.JobView) bool { return v.Class != "production" && v.Class != "interactive" }

// The longest wait to reopen in a week of grants was 57 minutes.
// After one hour normal placement applies even during continuous production.
func (p *pass) yieldsToProduction(v *contract.JobView) bool {
	return ordinary(v) && !v.ProductionHelper && (v.Queued.IsZero() || p.now.Sub(v.Queued) < time.Hour)
}

const productionWait = "giving production priority on this machine"

func (p *pass) productionReason(v *contract.JobView, machine string) contract.Reason {
	at := v.Queued
	if at.IsZero() {
		at = p.now
	}
	by := at.Add(time.Hour)
	why := p.reason(contract.ReasonBehindHigher, machine, &by, productionWait)
	why.Clears = "production no longer needs this machine or the job has waited an hour"
	why.Next = "Mycelium checks placement again automatically"
	return why
}
