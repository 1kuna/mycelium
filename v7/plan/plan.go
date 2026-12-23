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
	"slices"
	"time"

	"mycelium/v7/contract"
)

type planner struct{}

// New returns the planner.
func New() contract.Planner { return planner{} }

func (planner) Plan(s contract.Snapshot) contract.Plan {
	p := newPass(&s)
	p.placeRanked()
	p.settle()
	p.prefetch()
	p.out.Idle, p.out.DeviceFits = p.idle(p.advise())
	p.replicaDevices()
	return p.out
}

// PreviewReplicas runs the same ranked pass as admission. Record each
// proposed child's route before charging its own resources. No stops,
// preparations, claims or grants leave this pass.
func PreviewReplicas(s contract.Snapshot, count int) []contract.ReplicaQuote {
	p := newPass(&s)
	proposed := s.Jobs[len(s.Jobs)-count:]
	quotes := make([]contract.ReplicaQuote, count)
	for i, j := range proposed {
		p.jobs[j.ID].quote = &quotes[i]
	}
	p.placeRanked()
	for i, j := range proposed {
		quotes[i].Reason = p.out.Reasons[j.ID]
		switch quotes[i].Reason.Code {
		case contract.ReasonProjectLimit, contract.ReasonReleasing:
			// A recheck deadline is not a forecast of resource release.
			quotes[i].WaitUS = nil
		}
	}
	for _, st := range p.out.Starts {
		if q := p.jobs[st.Job].quote; q != nil {
			q.Ready = true
		}
	}
	return quotes
}

func (p *pass) quote(r *route) {
	q := r.j.quote
	if q == nil {
		return
	}
	q.Machine, q.Devices, q.Variant = r.m.v.ID, r.devices, r.vi
	q.MissingBytes = r.est.MissingBytes
	q.Service = p.serviceTime(r)
	if wait := p.routeWait(r); wait != contract.Unknown {
		us := wait.Microseconds()
		q.WaitUS = &us
	}
	if r.est.Setup != contract.Unknown {
		us := r.est.Setup.Microseconds()
		q.SetupUS = &us
	}
}

func (p *pass) placeRanked() {
	p.stopForMemory()
	for _, j := range p.order {
		p.place(j)
		if p.drain != nil && (!p.drain.current() || len(p.drain.best) > 0) {
			p.drain.head = j.v.ID
			return
		}
	}
}

type pass struct {
	drain         *drainSearch
	claims        []*fence
	s             *contract.Snapshot
	now, next     time.Time // next: the soonest fresh check-in re-decides a wait no estimate bounds
	machines      []*machine
	byID          map[string]*machine
	jobs          map[string]*job
	order         []*job         // queued jobs without an attempt, in rank order
	running       map[string]int // project -> live attempts, plus this pass's starts
	group         map[string]int // fan-out parent -> live pieces, plus this pass's starts
	out           contract.Plan
	capacityIndex map[capacityKey]int
	extra         map[*device]extraCards // cards that waiting jobs can give a spare replica
}

type job struct {
	quote      *contract.ReplicaQuote
	v          *contract.JobView
	rank       rankKey
	yield      *fence // room owed to the named waiter while choosing this job's route
	started    *route
	active     *holder  // current attempt supplying downstream forecasts
	candidates []*route // routes with room when last checked, once listed
	listed     bool
	templates  []*route // by machine, then variant
	position   int
}

func newPass(s *contract.Snapshot) *pass {
	p := &pass{s: s, now: s.Now, next: s.Now, byID: map[string]*machine{}, jobs: map[string]*job{},
		running: map[string]int{}, group: map[string]int{}, out: contract.Plan{At: s.Now, Reasons: map[string]contract.Reason{},
			Prewarm: map[string]*contract.EnvironmentRecipe{}, PrewarmJobs: map[string][]string{}, PrewarmDemand: map[string]contract.PrewarmDemand{}, Environments: map[string]contract.EnvironmentPreparation{}, DiskNeed: map[string]uint64{}}}
	for i, m := range s.Machines {
		if a := s.Now.Add(m.Allowance); i == 0 || a.Before(p.next) {
			p.next = a
		}
	}
	for i := range s.Jobs {
		jv := &s.Jobs[i]
		j := &job{v: jv, rank: p.rankOf(jv)}
		p.jobs[jv.ID] = j
		switch {
		case jv.State.Terminal():
		case jv.Running != nil:
			p.countRunning(jv, 1)
		case jv.State == contract.StateQueued:
			p.order = append(p.order, j)
		}
	}
	slices.SortFunc(p.order, func(a, b *job) int {
		if a.v.Spare != b.v.Spare {
			if a.v.Spare {
				return 1
			}
			return -1
		}
		return a.rank.compare(b.rank)
	})
	for i, j := range p.order {
		j.position = i
		p.out.Ranked = append(p.out.Ranked, j.v.ID)
	}
	for i := range s.Machines {
		p.machines = append(p.machines, p.newMachine(&s.Machines[i]))
	}
	slices.SortFunc(p.machines, func(a, b *machine) int { return compareStrings(a.v.ID, b.v.ID) })
	for i, m := range p.machines {
		m.index = i
		p.byID[m.v.ID] = m
	}
	p.scarcities()
	return p
}

func (p *pass) countRunning(j *contract.JobView, delta int) {
	countSlot(p.running, j.Project, delta)
	if j.Group != "" {
		countSlot(p.group, j.Group, delta)
	}
}

func countSlot(slots map[string]int, id string, delta int) {
	if count := slots[id] + delta; count != 0 {
		slots[id] = count
	} else {
		delete(slots, id)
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
			by := p.releaseBy(jv.Running, &jv, p.allowance(jv.Running.Machine))
			p.out.Reasons[jv.ID] = p.reason(contract.ReasonReleasing, jv.Running.Machine, &by, "")
		case jv.State == contract.StateQueued && jv.Running != nil:
			by := p.now.Add(p.allowance(jv.Running.Machine))
			p.out.Reasons[jv.ID] = p.reason(contract.ReasonStarting, jv.Running.Machine, &by, "")
		}
	}
}

func (p *pass) releaseBy(a *contract.RunningAttempt, jv *contract.JobView, allowance time.Duration) time.Time {
	if !a.ReleaseBy.IsZero() {
		return a.ReleaseBy
	}
	return p.now.Add(p.grace(a, jv) + allowance)
}

// grace is the planned stop allowance. Work that does not save gets one
// control window to exit. Saving adds its measured save time when known.
func (p *pass) grace(a *contract.RunningAttempt, jv *contract.JobView) time.Duration {
	// A draining replica stops accepting work on SIGTERM. Allow its last
	// bounded request to complete before the ordinary exit allowance.
	if jv != nil && jv.ReplicaDrain > 0 {
		return jv.ReplicaDrain + p.allowance(a.Machine)
	}
	if !a.Resumable {
		return p.allowance(a.Machine)
	}
	if jv != nil {
		if save := p.saveTime(jv, a.Machine); save != contract.Unknown {
			return save + p.allowance(a.Machine)
		}
	}
	return contract.FirstSaveGrace
}

// allowance is a machine's measured check-in allowance: the bound on a wait
// its next report decides.
func (p *pass) allowance(machine string) time.Duration {
	if m := p.byID[machine]; m != nil {
		return m.v.Allowance
	}
	return p.next.Sub(p.now)
}

// soon is the next fresh check-in from m.
func (p *pass) soon(m *machine) time.Time { return p.now.Add(m.v.Allowance) }

// upstreamBy is a consumer's bound: its producer's expected end when the
// producer runs with a known duration, else the next re-decision.
func (p *pass) upstreamBy(j *job) time.Time {
	pj := p.jobs[j.v.Upstream]
	if pj == nil || pj.v.Running == nil {
		return p.next
	}
	if !pj.v.LegacyPlan {
		if pj.active == nil {
			return p.next
		}
		return maxTime(p.next, pj.active.end)
	}
	best := contract.Unknown
	for k, e := range pj.v.Estimates {
		if k.Machine == pj.v.Running.Machine && e.Duration != contract.Unknown {
			best = min(best, e.Duration)
		}
	}
	if best == contract.Unknown {
		return p.next
	}
	return maxTime(p.next, pj.v.Running.StartedAt.Add(best))
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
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
