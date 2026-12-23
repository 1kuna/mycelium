// Package pour decides what runs where.
//
// Nothing is refused, it is priced: getting ready, running and the chance of
// failing, for every way a job could run on every machine. The pass then
// pours work in, highest rank first, while a machine's output still rises;
// clears or gathers room for work that cannot find any; moves running work
// that would finish clearly sooner elsewhere; and tries unproven forms on
// what is left. Every number comes from the snapshot: what machines measure,
// what jobs used before, and what jobs usually take.
//
// Plan is pure and deterministic. It reads no clock but Snapshot.Now.
package pour

import (
	"cmp"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

type planner struct{}

// New returns the planner.
func New() contract.Planner { return planner{} }

func (planner) Rebuilds() {}

func (planner) Plan(s contract.Snapshot) contract.Plan {
	p := newPass(&s)
	p.pour()
	p.move()
	p.pause()
	p.try()
	return p.finish()
}

// pour gives every waiting job its place, or its reason to wait.
func (p *pass) pour() {
	p.relieve()
	p.forestall()
	for i := 0; i < len(p.waiting); {
		tier := p.waiting[i:]
		if n := slices.IndexFunc(tier, func(j *job) bool { return j.tier != tier[0].tier }); n > 0 {
			tier = tier[:n]
		}
		i += len(tier)
		for k, j := range tier {
			for l := p.longer(j, tier[k:]); l != nil && !j.placed; l = p.longer(j, tier[k:]) {
				p.place(l)
			}
			// Work that made room for another job lets it have that room first.
			if u := p.jobs[j.v.YieldTo]; u != nil && u.pos > j.pos && u.tier == j.tier && !u.placed && u.waits() {
				p.place(u)
			}
			if !j.placed {
				p.place(j)
			}
		}
		p.makeDo(tier)
	}
}

type pass struct {
	s        *contract.Snapshot
	now      time.Time
	machines []*machine
	byID     map[string]*machine
	jobs     map[string]*job
	waiting  []*job // in rank order
	running  map[string]int
	group    map[string]int
	typical  typical
	ended    map[string]bool  // jobs whose processes have just gone, with the result about to be accepted
	stuck    map[string]stuck // shape -> why its last job found no room, until room appears
	starts   []*hold
	runs     map[own][]*hold // running work, and what this pass starts
	longest  time.Duration   // of the waiting jobs whose time is known
	asked    *job            // no job like it has to let a longer one pass, until something starts
	out      contract.Plan
}

// own is the work a project has at one rank.
type own struct {
	tier    int
	project string
}

type job struct {
	v      *contract.JobView
	tier   int
	look   string // its shape, once asked for
	usage  float64
	owed   bool // the room it is gathering is due, or was cleared for it
	pos    int
	routes []*route
	usual  time.Duration // what this job takes wherever it has been measured
	on     *hold         // its running attempt
	start  *hold
	placed bool          // this pass has dealt with it
	aim    aim           // where it waits
	hope   time.Duration // when it expects a result from where it waits, from now
}

func (j *job) waits() bool { return j.v.State == contract.StateQueued && j.v.Running == nil }

// typical is what jobs usually need, for the ones nobody has seen before.
type typical struct {
	run, ready time.Duration
	stays      time.Duration // nearly every job is done by then
	beat       time.Duration // the shortest time anything can change: one check-in
	ram        int64
	large      int64              // what nearly every job stays under; zero when nothing says
	card       map[string]int64   // GPU maker -> memory
	slower     map[string]float64 // kind of rebuilt form -> its run time against the job's own form
}

func newPass(s *contract.Snapshot) *pass {
	p := &pass{s: s, now: s.Now, byID: map[string]*machine{}, jobs: map[string]*job{}, running: map[string]int{}, group: map[string]int{},
		ended: map[string]bool{}, stuck: map[string]stuck{}, runs: map[own][]*hold{}, out: contract.Plan{At: s.Now, Reasons: map[string]contract.Reason{},
			Builds: map[string][]*contract.Build{}, Environments: map[string]contract.EnvironmentPreparation{}, DiskNeed: map[string]uint64{}}}
	for i := range s.Machines {
		m := &s.Machines[i]
		for k := range m.Running {
			if a := &m.Running[k]; a.Exited && !a.Stopping && !a.ExitedAt.IsZero() && s.Now.Sub(a.ExitedAt) <= m.Allowance {
				p.ended[a.Ref.Job] = true
			}
		}
	}
	for i := range s.Jobs {
		v := &s.Jobs[i]
		j := &job{v: v, tier: contract.BuildTier(v.Spare, v.Class, v.Priority), usage: s.Usage[v.Project],
			owed: v.Opening != nil && !v.Opening.By.After(s.Now)}
		p.jobs[v.ID] = j
		switch {
		case v.State.Terminal():
		case v.Running != nil:
			p.count(v, 1)
		case v.State == contract.StateQueued:
			p.waiting = append(p.waiting, j)
		}
	}
	p.finishBegun()
	slices.SortFunc(p.waiting, compareRank)
	for i, j := range p.waiting {
		j.pos = i
		p.out.Ranked = append(p.out.Ranked, j.v.ID)
	}
	p.learnTypical()
	for i := range s.Machines {
		m := p.newMachine(&s.Machines[i], i)
		p.machines = append(p.machines, m)
		p.byID[m.v.ID] = m
	}
	for _, j := range p.jobs {
		if j.on != nil {
			k := own{j.tier, j.v.Project}
			p.runs[k] = append(p.runs[k], j.on)
		} else if j.waits() {
			p.longest = max(p.longest, j.usual)
		}
	}
	return p
}

// next says whether v can start, or could the moment the step before it,
// which has just ended, has its result accepted.
func (p *pass) next(v *contract.JobView) bool { return v.Ready || p.ended[v.Upstream] }

// finishBegun keeps a project's own order when the room one of its jobs has
// been waiting for is due: the next step of work it has begun still goes
// before work it has not. Another project's turn is still its own.
func (p *pass) finishBegun() {
	due := map[own]int{} // the earliest stage of those jobs
	for _, j := range p.waiting {
		k := own{j.tier, j.v.Project}
		if at, ok := due[k]; j.owed && (!ok || j.v.Stage < at) {
			due[k] = j.v.Stage
		}
	}
	turn := map[int]*job{} // whose turn it is at each rank
	for _, j := range p.waiting {
		if l := turn[j.tier]; j.v.Ready && j.v.Reason == nil && (l == nil || j.usage < l.usage) {
			turn[j.tier] = j
		}
	}
	for _, j := range p.waiting {
		if l := turn[j.tier]; l != nil && l.v.Project != j.v.Project && l.usage < j.usage {
			continue // another project has had less
		}
		at, ok := due[own{j.tier, j.v.Project}]
		j.owed = j.owed || ok && j.v.Stage > at && p.next(j.v)
	}
}

// compareRank is the order work gets room in. Class and priority come first,
// then a job whose room is due, or what others gave up for it goes to waste,
// then the project that has had the least, then the order inside a project.
func compareRank(a, b *job) int {
	return cmp.Or(cmp.Compare(a.tier, b.tier), falseFirst(!a.owed, !b.owed), cmp.Compare(a.usage, b.usage), strings.Compare(a.v.Project, b.v.Project),
		cmp.Compare(b.v.Stage, a.v.Stage), compareDeadline(a.v.Deadline, b.v.Deadline), a.v.Queued.Compare(b.v.Queued), strings.Compare(a.v.ID, b.v.ID))
}

// longer is the longest job that should go before j, whose turn it is. Left
// for last, a long job keeps one place busy after all others. So it goes once
// the shorter work of its project ahead of it would be done, on the places it
// leaves, before it is itself. None passes work queued longer before it than
// it runs, or work whose room is due. rest is j and those behind it.
func (p *pass) longer(j *job, rest []*job) *job {
	line := func(l *job) bool {
		return l.tier == j.tier && l.owed == j.owed && l.v.Project == j.v.Project && l.v.Stage == j.v.Stage && compareDeadline(l.v.Deadline, j.v.Deadline) == 0
	}
	if urgent(j) || p.asked != nil && line(p.asked) {
		return nil
	}
	p.asked = j
	var best *job
	before, most := time.Duration(0), p.beside(j, p.longest, true) // what the work ahead takes, and where nothing can pass it
	for _, l := range rest {
		if before > most || !line(l) {
			break
		}
		if l.placed || l.v.Reason != nil || !p.next(l.v) {
			continue
		}
		if l.usual > max(p.lasts(j), p.lasts(cmp.Or(best, j))) && l.v.Queued.Add(-l.usual).Before(j.v.Queued) && before <= p.beside(j, l.usual, true) &&
			(before <= p.beside(j, l.usual, false) || p.best(slices.DeleteFunc(p.roomy(l), worse), nil).r != nil) {
			best = l
		}
		before += p.lasts(l)
	}
	return best
}

// beside is how much time other work of j's project gets, on the places where
// such work runs now, before a job that takes this long is done. Unless room
// is free, that job takes the first of them.
func (p *pass) beside(j *job, takes time.Duration, free bool) (sum time.Duration) {
	left := []time.Duration{}
	for _, h := range p.runs[own{j.tier, j.v.Project}] {
		left = append(left, max(0, h.end.Sub(p.now)))
	}
	if !free && len(left) > 0 {
		slices.Sort(left)
		takes, left = takes+left[0], left[1:]
	}
	for _, l := range left {
		sum += max(0, takes-l)
	}
	return sum
}

func compareDeadline(a, b *time.Time) int {
	switch {
	case a != nil && b != nil:
		return a.Compare(*b)
	case a != nil:
		return -1
	case b != nil:
		return 1
	}
	return 0
}

func (p *pass) count(v *contract.JobView, n int) {
	p.running[v.Project] += n
	if v.Group != "" {
		p.group[v.Group] += n
	}
}

// learnTypical takes the middle of what is measured across the queue.
func (p *pass) learnTypical() {
	var beats, runs, ages, readies []time.Duration
	var rams, stated []int64
	cards, slower := map[string][]int64{}, map[string][]float64{}
	for i := range p.s.Machines {
		beats = append(beats, p.s.Machines[i].Allowance)
	}
	measured := func(s contract.MemorySource) bool {
		return s == contract.MemoryLearned || s == contract.MemorySibling
	}
	for i := range p.s.Jobs {
		v := &p.s.Jobs[i]
		if v.Running != nil && v.Running.Trial {
			continue
		}
		best, ram := contract.Unknown, int64(0)
		card := map[string]int64{}
		for k, e := range v.Estimates {
			if k.Variant < len(v.Variants) && rebuilt(&v.Variants[k.Variant]) {
				continue // what a rebuilt program takes says nothing about one that runs as written
			}
			best = min(best, e.Duration)
			if e.Setup != contract.Unknown && e.Setup > 0 {
				readies = append(readies, e.Setup)
			}
			if measured(e.HostSource) {
				ram = max(ram, clamp(e.PeakHost))
			} else if e.HostSource == contract.MemoryDeclared {
				stated = append(stated, clamp(e.PeakHost))
			}
			if measured(e.CardSource) && e.PeakCard > 0 && k.Variant < len(v.Variants) {
				maker := v.Variants[k.Variant].Target.Platform
				card[maker] = max(card[maker], clamp(e.PeakCard))
			}
		}
		if own := p.ownTime(v); own != contract.Unknown {
			best = own
			for k, e := range v.Estimates {
				if k.Variant < len(v.Variants) && e.Duration != contract.Unknown {
					if kind := rebuiltKind(&v.Variants[k.Variant]); kind != "" {
						slower[kind] = append(slower[kind], float64(e.Duration)/float64(max(1, own)))
					}
				}
			}
		}
		if best != contract.Unknown {
			p.jobs[v.ID].usual = best
			runs = append(runs, best)
		} else if a := v.Running; a != nil && !a.Launching && !v.Replica && !v.ResidentStage { // those run until told to stop
			ages = append(ages, p.now.Sub(a.StartedAt))
		}
		if ram > 0 {
			rams = append(rams, ram)
		}
		for maker, n := range card {
			cards[maker] = append(cards[maker], n)
		}
	}
	p.typical = typical{beat: max(time.Second, middle(beats)), ram: middle(rams), large: nearlyAll(rams), ready: middle(readies), card: map[string]int64{}, slower: map[string]float64{}}
	// How long a job has run so far says something only once that is longer than most take.
	usual := middle(runs)
	if p.typical.stays = contract.Unknown; len(runs) > 0 {
		p.typical.stays = nearlyAll(runs)
	}
	runs = append(runs, slices.DeleteFunc(ages, func(d time.Duration) bool { return d <= usual })...)
	p.typical.run = max(p.typical.beat, middle(runs))
	if len(rams) == 0 && len(stated) > 0 {
		p.typical.large = slices.Max(stated)
	}
	for maker, ns := range cards {
		p.typical.card[maker] = middle(ns)
	}
	for kind, xs := range slower {
		p.typical.slower[kind] = middle(xs)
	}
}

// ownTime is the quickest v has been measured in a form its author wrote.
func (p *pass) ownTime(v *contract.JobView) time.Duration {
	own := contract.Unknown
	for k, e := range v.Estimates {
		if k.Variant < len(v.Variants) && !rebuilt(&v.Variants[k.Variant]) {
			own = min(own, e.Duration)
		}
	}
	return own
}

func rebuilt(v *contract.Variant) bool { return v.Form != nil && v.Form.Check }

// rebuiltKind names the change a derived form makes to the program, and is
// empty for one that runs it as written.
func rebuiltKind(v *contract.Variant) string {
	if !rebuilt(v) {
		return ""
	}
	return v.Form.Kind + "/" + v.Form.From + "/" + v.Target.Platform + "/" + v.Target.OS
}

func middle[T cmp.Ordered](xs []T) T {
	var zero T
	if len(xs) == 0 {
		return zero
	}
	slices.Sort(xs)
	return xs[len(xs)/2]
}

// nearlyAll is what nine in ten stay within.
func nearlyAll[T ~int64](xs []T) T {
	if len(xs) == 0 {
		return 0
	}
	slices.Sort(xs)
	return xs[ninth(len(xs))]
}

func ninth(n int) int { return (n*9 - 1) / 10 }

func (p *pass) soon(m *machine) time.Time { return p.now.Add(m.v.Allowance) }

// grace is how long a stopped attempt gets to finish up.
func (p *pass) grace(a *contract.RunningAttempt, j *job) time.Duration {
	allowance := p.typical.beat
	if m := p.byID[a.Machine]; m != nil {
		allowance = m.v.Allowance
	}
	switch {
	case j != nil && j.v.ReplicaDrain > 0:
		return j.v.ReplicaDrain + allowance
	case !a.Resumable:
		return allowance
	}
	if save := p.saving(j, a.Machine); save != contract.Unknown {
		return save + allowance
	}
	return contract.FirstSaveGrace
}

func (p *pass) saving(j *job, machine string) time.Duration {
	save := contract.Unknown
	if j != nil {
		for k, e := range j.v.Estimates {
			if k.Machine == machine && e.SaveTime > 0 {
				save = min(save, e.SaveTime)
			}
		}
	}
	return save
}
