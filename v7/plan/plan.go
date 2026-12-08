// Package plan is the placement function (docs/v7/spec.md §2.4, the
// design's "Never stuck: one estimate, one objective", and memory v2's R1-R4).
//
// Plan is pure and deterministic: no I/O, no clock reads (time is
// Snapshot.Now). One pass ranks every waiting job, takes heads in rank
// order, gives each the route with the least expected time to an accepted
// result, fences the room a head waits for, lets shorter work backfill past
// a fence, makes room for production and higher-ranked work through the one
// move path, and names one reason for every job that does not run.
package plan

import (
	"math"
	"slices"
	"time"

	"mycelium/v7/contract"
)

const (
	// checkin bounds a Mycelium-owned wait that no measurement bounds: the
	// next fresh check-in re-decides with new evidence. It stands in for the
	// machine's measured check-in allowance, which MachineView does not
	// carry yet (see the PR body).
	checkin = 30 * time.Second
	// firstSave is a saving job's stop grace before its first measured save
	// (spec §2.5).
	firstSave = 15 * time.Minute
	// wholeCard is learn.WholeCard: a discrete card with no measured peak
	// holds the whole card (memory v2 R6).
	wholeCard = uint64(math.MaxUint64)
)

type planner struct{}

// New returns the planner.
func New() contract.Planner { return planner{} }

func (planner) Plan(s contract.Snapshot) contract.Plan {
	p := newPass(&s)
	p.stopForMemory()
	p.stopForOwners()
	p.countOpenings()
	for _, j := range p.order {
		p.place(j)
	}
	p.settle()
	p.out.Idle = p.idle()
	return p.out
}

type pass struct {
	s         *contract.Snapshot
	now, soon time.Time
	machines  []*machine
	byID      map[string]*machine
	jobs      map[string]*job
	order     []*job         // queued jobs without an attempt, in rank order
	running   map[string]int // project -> live attempts, plus this pass's starts
	out       contract.Plan
}

type job struct {
	v       *contract.JobView
	rank    rankKey
	only    *machine // the one machine it could start on now, if exactly one
	started *route
	here    map[string]contract.Reason // what blocks it on each machine
}

func newPass(s *contract.Snapshot) *pass {
	p := &pass{s: s, now: s.Now, soon: s.Now.Add(checkin), byID: map[string]*machine{}, jobs: map[string]*job{},
		running: map[string]int{}, out: contract.Plan{At: s.Now, Reasons: map[string]contract.Reason{}}}
	for i := range s.Jobs {
		jv := &s.Jobs[i]
		j := &job{v: jv, rank: p.rankOf(jv), here: map[string]contract.Reason{}}
		p.jobs[jv.ID] = j
		switch {
		case jv.State.Terminal():
		case jv.Running != nil:
			p.running[jv.Project]++
		case jv.State == contract.StateQueued:
			p.order = append(p.order, j)
		}
	}
	slices.SortFunc(p.order, func(a, b *job) int { return a.rank.compare(b.rank) })
	for _, j := range p.order {
		p.out.Ranked = append(p.out.Ranked, j.v.ID)
	}
	for i := range s.Machines {
		p.machines = append(p.machines, p.newMachine(&s.Machines[i]))
	}
	slices.SortFunc(p.machines, func(a, b *machine) int { return compareStrings(a.v.ID, b.v.ID) })
	for _, m := range p.machines {
		p.byID[m.v.ID] = m
	}
	p.scarcities()
	return p
}

// countOpenings finds, for each ready job, the machines it could start on
// now. A machine that is some job's only opening is kept for it by the tie
// order ("fewer jobs whose only opening is there").
func (p *pass) countOpenings() {
	for _, j := range p.order {
		if j.v.Reason != nil || !j.v.Ready {
			continue
		}
		var only *machine
		n := 0
		for _, m := range p.machines {
			for vi := range j.v.Variants {
				if r := p.evaluate(j, vi, m); r.startable() {
					only = m
					n++
					break
				}
			}
		}
		if n == 1 {
			j.only = only
			only.openings++
		}
	}
}

// settle gives reasons to jobs the rank loop did not visit: paused jobs
// without core's reason, granted attempts still launching, and stopping jobs.
func (p *pass) settle() {
	for _, jv := range p.s.Jobs {
		if _, ok := p.out.Reasons[jv.ID]; ok || jv.State.Terminal() {
			continue
		}
		switch {
		case jv.Reason != nil:
			p.out.Reasons[jv.ID] = *jv.Reason
		case jv.State == contract.StatePaused:
			p.out.Reasons[jv.ID] = contract.Reason{Code: contract.ReasonPaused, Owner: contract.OwnerYou,
				Clears: "you resume it", Next: "myce resume " + jv.ID}
		case jv.State == contract.StateStopping && jv.Running != nil:
			by := p.now.Add(p.grace(&jv, jv.Running.Machine) + checkin)
			p.out.Reasons[jv.ID] = p.reason(contract.ReasonReleasing, jv.Running.Machine, &by, "")
		case jv.State == contract.StateQueued && jv.Running != nil:
			p.out.Reasons[jv.ID] = p.reason(contract.ReasonStarting, jv.Running.Machine, &p.soon, "")
		}
	}
}

// grace is the stop grace of a job's attempt: its measured save time plus
// one check-in, firstSave before its first measured save, and nothing for
// work that can't save.
func (p *pass) grace(jv *contract.JobView, machine string) time.Duration {
	if !jv.Resumable {
		return 0
	}
	if save := p.saveTime(jv, machine); save != contract.Unknown {
		return save + checkin
	}
	return firstSave
}

func (p *pass) saveTime(jv *contract.JobView, machine string) time.Duration {
	best := contract.Unknown
	for k, e := range jv.Estimates {
		if k.Machine == machine && e.SaveTime != contract.Unknown && e.SaveTime > 0 {
			best = min(best, e.SaveTime)
		}
	}
	return best
}

func compareStrings(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}
