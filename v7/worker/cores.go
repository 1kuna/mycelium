package worker

import (
	"slices"
	"time"

	"mycelium/v7/contract"
)

// coreUse is the cores an attempt used, and those it would have used had it
// never waited for one.
type coreUse struct{ cores, wants float64 }

// coreMark is what an attempt had used, and waited for a processor, by at.
type coreMark struct {
	at     time.Time
	cpu    float64
	waited time.Duration
}

// own is how long it did not wait between m and n.
func (m coreMark) own(n coreMark) time.Duration {
	return n.at.Sub(m.at) - max(0, n.waited-m.waited)
}

func (m coreMark) until(n coreMark) coreUse {
	cpu := max(0, n.cpu-m.cpu)
	return coreUse{cpu / n.at.Sub(m.at).Seconds(), cpu / m.own(n).Seconds()}
}

// coreLog tells the cores an attempt uses now from a pause. Its marks end the
// last few stretches of an idle check-in period, as many as the queue waits
// before it takes a machine for silent.
type coreLog struct {
	since       coreMark // where its average starts
	marks       []coreMark
	past        int     // stretches between since and the marks
	least, most float64 // cores used in any of those
}

// now is the average of an attempt that began at start, until all its last
// stretches lie above that, or below: one that reads a file for a few seconds
// is as wide as it was, and one that has moved on to narrower work is not.
// Once they lie beyond everything before them the average starts again there,
// so a pause does not bring back how narrow it was while it set up. It is nil
// until the attempt has run for a second.
func (l *coreLog) now(start, at time.Time, r contract.AttemptReading) *coreUse {
	if l.since.at.IsZero() {
		l.since.at = start
	}
	here := coreMark{at, r.CPUSeconds, r.Waited}
	if len(l.marks) == 0 {
		l.marks = append(l.marks, here)
		if at.Sub(start) >= contract.SilentPeriods*contract.IdlePeriod { // under an earlier worker: its average is all that is known of that
			n := l.since.until(here).cores
			l.past, l.least, l.most = contract.SilentPeriods, n, n
		}
	}
	// A shorter time of its own says nothing of what it wants.
	ended := at.Sub(l.marks[len(l.marks)-1].at) >= contract.IdlePeriod && l.marks[len(l.marks)-1].own(here) >= time.Second
	if ended {
		l.marks = append(l.marks, here)
	}
	if len(l.marks) > contract.SilentPeriods+1 {
		n := l.marks[0].until(l.marks[1]).cores
		if l.past == 0 {
			l.least, l.most = n, n
		}
		l.past, l.least, l.most = l.past+1, min(l.least, n), max(l.most, n)
		l.marks = l.marks[1:]
	}
	var least, most coreUse
	settled := len(l.marks) > contract.SilentPeriods
	if settled {
		least = l.marks[0].until(l.marks[1])
		most = least
		for i, m := range l.marks[2:] {
			n := l.marks[i+1].until(m)
			least = coreUse{min(least.cores, n.cores), min(least.wants, n.wants)}
			most = coreUse{max(most.cores, n.cores), max(most.wants, n.wants)}
		}
		if ended && l.past >= contract.SilentPeriods && (least.cores > l.most || most.cores < l.least) {
			l.since, l.past = l.marks[0], 0
		}
	}
	if l.since.own(here) < time.Second {
		return nil
	}
	use := l.since.until(here)
	if settled {
		use = coreUse{min(max(use.cores, least.cores), most.cores), min(max(use.wants, least.wants), most.wants)}
	}
	return &use
}

// coreSpan is a command that has ended, and the cores it used.
type coreSpan struct {
	start, end time.Time
	cores      float64
}

// during is how many cores it adds to an average from from to to.
func (g coreSpan) during(from, to time.Time) float64 {
	start, end := g.start, g.end
	if start.Before(from) {
		start = from
	}
	if end.After(to) {
		end = to
	}
	if from.IsZero() || !end.After(start) {
		return 0
	}
	return g.cores * float64(end.Sub(start)) / float64(to.Sub(from))
}

// outsideUse is one reading of the core-seconds that went to neither a job, a
// build nor the worker itself.
type outsideUse struct {
	from, to time.Time
	spent    float64
}

// outsideLog averages how many cores other programs keep busy, over as long as
// a job's own use is judged by. A machine full of short commands has a few
// cores idle for a moment again and again. Those are not there for a job.
type outsideLog struct {
	uses []outsideUse
	own  float64 // what the worker itself had used at the last reading
}

// now adds s, in whose stretch jobs used that many cores.
func (l *outsideLog) now(s contract.Sample, cpus int, jobs float64) float64 {
	if n := len(l.uses); !s.CPUFrom.IsZero() && (n == 0 || s.CPUTo.After(l.uses[n-1].to)) {
		busy := float64(cpus) - s.FreeCPUs - jobs
		spent := busy * s.CPUTo.Sub(s.CPUFrom).Seconds()
		if n > 0 {
			spent -= s.OwnCPUSeconds - l.own
		}
		l.uses, l.own = append(l.uses, outsideUse{s.CPUFrom, s.CPUTo, spent}), s.OwnCPUSeconds
	}
	l.uses = slices.DeleteFunc(l.uses, func(u outsideUse) bool {
		return s.At.Sub(u.to) >= contract.SilentPeriods*contract.IdlePeriod
	})
	spent, took := 0.0, 0.0
	for _, u := range l.uses {
		spent, took = spent+u.spent, took+u.to.Sub(u.from).Seconds()
	}
	if took == 0 {
		return 0
	}
	return max(0, spent/took) // one reading can credit a job with what it used just before
}

type backMark struct {
	at    time.Time
	bytes uint64
}

// backLog tells how fast programs take back memory they had compressed or
// swapped out, over as long.
type backLog []backMark

func (l *backLog) rate(s *contract.Sample) {
	i := slices.IndexFunc(s.Pools, func(p contract.Pool) bool { return p.Name == "ram" })
	if i < 0 {
		return
	}
	ram := &s.Pools[i]
	if n := len(*l); n > 0 && ((*l)[n-1].bytes > ram.BackBytes || s.At.Sub((*l)[n-1].at) >= contract.SilentPeriods*contract.IdlePeriod) {
		*l = nil // a restart, or nothing was read for that long
	}
	*l = append(*l, backMark{s.At, ram.BackBytes})
	for len(*l) > 2 && s.At.Sub((*l)[1].at) >= contract.SilentPeriods*contract.IdlePeriod {
		*l = (*l)[1:]
	}
	if took := s.At.Sub((*l)[0].at).Seconds(); took > 0 {
		ram.BackRate = float64(ram.BackBytes-(*l)[0].bytes) / took
	}
}

// jobCoresLocked is how many cores the jobs' commands used in s's stretch.
func (w *worker) jobCoresLocked(s contract.Sample) (cores float64) {
	for _, r := range s.Attempts {
		a := w.attempts[r.Ref]
		switch took := s.CPUTo.Sub(s.CPUFrom).Seconds(); {
		case a == nil || a.phase != contract.PhaseRunning || r.Incomplete || took <= 0:
		case a.beside.seconds == 0: // its first reading
			cores += min(r.CPUSeconds/took, float64(w.inventory.LogicalCPUs))
		default:
			cores += a.beside.used
		}
	}
	for _, g := range w.gone {
		cores += g.during(s.CPUFrom, s.CPUTo)
	}
	return cores
}

// freeCoresLocked frees the cores of a's command, which ended at end. How many
// cores are idle is an average over the last reading, so it still counts
// there. A job waiting for that room would seem not to fit yet, and other work
// would get in only to be stopped for it a moment later.
func (w *worker) freeCoresLocked(a *attempt, end time.Time) {
	g := coreSpan{a.rec.StartedAt, end, a.beside.used}
	if ran := end.Sub(g.start).Seconds(); a.beside.seconds == 0 && ran > 0 { // it ended before its second reading
		g.cores = a.reading.CPUSeconds / ran
	}
	w.gone = append(w.gone, g)
	w.sample.FreeCPUs = min(float64(w.inventory.LogicalCPUs), w.sample.FreeCPUs+g.during(w.sample.CPUFrom, w.sample.CPUTo))
}

// freeGoneLocked does the same in a new reading, for the commands that ended
// since it began. What they used in their last moments was never read, and they
// may have gone quiet first. The last reading has them freed already, so they
// free no more than that here.
func (w *worker) freeGoneLocked(s *contract.Sample) {
	free := s.FreeCPUs
	w.gone = slices.DeleteFunc(w.gone, func(g coreSpan) bool {
		free += g.during(s.CPUFrom, s.CPUTo)
		return s.CPUFrom.IsZero() || !g.end.After(s.CPUFrom)
	})
	s.FreeCPUs = max(s.FreeCPUs, min(free, w.sample.FreeCPUs))
}
