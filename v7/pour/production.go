package pour

import (
	"slices"
	"time"

	"mycelium/v7/contract"
)

// A hold includes the eligible successor of a just-exited upstream piece
// (see place). A dependency alone never reserves its producer's machine.
func (p *pass) production(m *machine) bool {
	if m.v.PendingProduction {
		return true
	}
	if slices.ContainsFunc(m.holds, func(h *hold) bool {
		return h.production() && (h.a == nil || !h.a.Exited && !h.a.Stopping && !h.a.Inactive)
	}) {
		return true
	}
	return slices.ContainsFunc(m.claims, func(c *claim) bool { return c.j.v.Class == "production" && !m.noServer(c.r) }) ||
		slices.ContainsFunc(p.out.Builds[m.v.ID], func(b *contract.Build) bool {
			j := p.jobs[b.Lead]
			return j != nil && j.v.Class == "production"
		})
}

// When production never stops, admit one ordinary job at a time in rank
// order if it has nowhere else to go. An hour covered the longest wait
// for a machine to reopen in a week of grants (57 minutes).
func (p *pass) waited(v *contract.JobView) bool {
	return !v.Queued.IsZero() && p.now.Sub(v.Queued) >= time.Hour
}

func (m *machine) ordinary() bool {
	return slices.ContainsFunc(m.holds, func(h *hold) bool {
		return !h.serves() && len(h.devs) == 0 && (h.a == nil || !h.a.Exited && !h.a.Inactive)
	})
}

func ordinary(v *contract.JobView) bool { return v.Class != "production" && v.Class != "interactive" }

func (p *pass) besideProduction(j *job, routes []*route) {
	if !ordinary(j.v) {
		return
	}
	exception := p.waited(j.v) && j.waits() && !slices.ContainsFunc(routes, func(r *route) bool {
		return r.never == "" && !r.trial && r.block == nil &&
			(r.width > 0 && r.missing == nil || !p.production(r.m))
	})
	for i, r := range routes {
		if r.never != "" || r.block != nil || r.width > 0 && r.missing == nil ||
			!p.production(r.m) || exception && !r.m.ordinary() {
			continue
		}
		// A recipe already selected can still serve both jobs.
		if r.missing != nil && p.out.Build(r.m.v.ID, r.missing.Key) != nil {
			continue
		}
		on := *r
		on.block = &contract.Reason{
			Code: contract.ReasonWaitingForRoom, Owner: contract.OwnerMycelium,
			Machine: r.m.v.ID,
			Detail:  "waiting for production work on this machine to finish or for a turn alongside it",
			Clears:  "production finishes or a turn opens alongside it",
			Next:    "Mycelium starts it automatically",
		}
		routes[i] = &on
	}
}
