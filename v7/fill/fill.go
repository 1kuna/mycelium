// Package fill judges how much more work a machine can take from what it
// does with the work it has. It is pure: readings in, a verdict out. Nothing
// in it is a size, slot, reserve or ceiling.
//
// Three questions, each answered by a measurement:
//   - Is a core or GPU going unused? Then more work raises output.
//   - Did output stop rising although work was added? Then the machine is
//     full, whatever its idle counters say (memory bandwidth, a slow disk).
//   - How much memory will what runs still take? What is left is room.
package fill

import (
	"fmt"
	"math"
	"time"

	"mycelium/v7/contract"
)

// Meter follows one machine across its samples.
type Meter struct {
	at       time.Time
	prev     map[contract.AttemptRef]counters
	best     map[contract.AttemptRef]float64
	levels   map[int]*level // offered load in cores -> output there
	Memory   Memory
	waited   *float64
	limit    int                            // lightest load found to give all the output there is; 0 = none
	step     struct{ load, output float64 } // before the last jobs were added
	jobCores mean                           // cores a job uses once it has settled
}

type counters struct {
	cpu, gpu, wait float64
	instructions   uint64
	settled        bool // seen for a whole interval
}

// Observe folds in one full sample, writes each attempt's rates into it and
// sets its Fill. running holds the attempts whose command runs now.
func (m *Meter) Observe(s *contract.Sample, cpus int, running map[contract.AttemptRef]bool) {
	dt := s.At.Sub(m.at).Seconds()
	first := m.at.IsZero() || dt <= 0
	var ready float64 // core-seconds jobs spent ready with no core
	knowsReady := false
	next := make(map[contract.AttemptRef]counters, len(s.Attempts))
	var instructions, cores, waited float64
	counted, jobs, young := true, 0, 0
	for i := range s.Attempts {
		r := &s.Attempts[i]
		now := counters{cpu: r.CPUSeconds, instructions: r.Instructions}
		for _, used := range r.DeviceSeconds {
			now.gpu += used
		}
		if r.WaitSeconds != nil {
			now.wait, knowsReady = *r.WaitSeconds, true
		}
		was, seen := m.prev[r.Ref]
		now.settled = seen && !first
		next[r.Ref] = now
		if !running[r.Ref] {
			continue
		}
		jobs++
		if first || r.Incomplete {
			young++
			continue
		}
		// A job seen for the first time started since the last sample, so
		// all it has done was done since then.
		r.Cores = max(0, now.cpu-was.cpu) / dt
		cores += r.Cores
		ready += max(0, now.wait-was.wait)
		rate := r.Cores
		if r.Instructions > 0 {
			rate = float64(now.instructions-min(now.instructions, was.instructions)) / dt
			instructions += rate
		} else {
			counted = false
		}
		if len(r.DeviceSeconds) > 0 { // GPU work is this job's work; the CPU only feeds it
			if gpu := max(0, now.gpu-was.gpu) / dt; gpu > 0 {
				rate = gpu
			}
		}
		if rate > 0 {
			if m.best == nil {
				m.best = map[contract.AttemptRef]float64{}
			}
			m.best[r.Ref] = max(m.best[r.Ref], rate)
			share := rate / m.best[r.Ref]
			r.Rate = &share
		}
		if was.settled {
			m.jobCores.add(r.Cores)
		} else {
			young++
		}
	}
	for ref := range m.best {
		if _, ok := next[ref]; !ok {
			delete(m.best, ref)
		}
	}
	was := m.waited
	m.at, m.prev, m.waited = s.At, next, s.Waited
	f := contract.Fill{Verdict: contract.FillMore}
	if first {
		f.Starts = 1
		s.Fill = m.Refresh(*s, f)
		return
	}
	output := cores
	if counted && instructions > 0 {
		output = instructions / 1e9
	}
	if s.Waited != nil && was != nil { // the host's own count covers everything on it
		ready, knowsReady = *s.Waited-*was, true
	}
	if knowsReady {
		waited = max(0, ready) / dt
		if s.Stall.CPU == nil {
			share := waited / max(waited+cores, 1e-9)
			s.Stall.CPU = &share
		}
	}
	f.Output = output
	busy := float64(cpus) - s.FreeCPUs
	// Jobs that only just started have not shown what they use. Leave each
	// one what jobs here usually use, or their idle cores are handed out twice.
	typical := m.jobCores.value(1)
	idle := s.FreeCPUs - float64(young)*typical
	full, why := m.plateau(int(math.Round(busy+waited)), output, jobs)
	switch {
	case jobs == 0:
	case idle < 1: // no core is left for even one more thread
		f.Verdict, f.Limit = contract.FillHold, "cpu"
		f.Why = fmt.Sprintf("%.1f of %d cores free with %d jobs", s.FreeCPUs, cpus, jobs)
	case full:
		f.Verdict, f.Limit, f.Why = contract.FillHold, limitOf(s.Stall), why
	}
	if f.Verdict == contract.FillMore {
		// Double like a connection finding its speed, never past the idle cores.
		f.Starts = max(1, min(jobs+1, int(idle/max(typical, 0.1))))
		// The last step should have brought output in step with its load. If
		// it brought less than half of that, go on one job at a time, so each
		// load is measured before the next.
		load := busy + waited
		if was := m.step; was.load > 0 && load > was.load+0.5 && output-was.output < was.output*(load-was.load)/was.load/2 {
			f.Starts = 1
		} else if output > 0 {
			m.step.load, m.step.output = load, output
		}
	}
	s.Fill = m.Refresh(*s, f)
}

// limitOf names what work waited for most when output stopped rising.
func limitOf(s contract.StallSense) string {
	if s.Disk != nil && (s.CPU == nil || *s.Disk > *s.CPU) {
		return "disk"
	}
	return "cpu"
}

// plateau records output at this offered load and reports whether a lighter
// load already gave as much. It compares means with their own scatter, so a
// noisy machine needs more evidence, not a tuned threshold. The lightest such
// load stays the limit until its readings have faded; then the machine is
// tried again, because by then it runs other work.
func (m *Meter) plateau(load int, output float64, jobs int) (bool, string) {
	if m.levels == nil {
		m.levels = map[int]*level{}
	}
	if jobs == 0 {
		return false, ""
	}
	for _, l := range m.levels {
		l.fade()
	}
	here := m.levels[load]
	if here == nil {
		here = &level{}
		m.levels[load] = here
	}
	here.add(output)
	if l := m.levels[m.limit]; l == nil || l.n < 1 {
		m.limit = 0
	}
	for at, l := range m.levels {
		if at >= load || at < 1 || l.n < 2 || here.n < 2 || m.limit != 0 && at >= m.limit {
			continue
		}
		// The extra load should have brought its share of what the lighter
		// one gave. Full means it brought no measurable part of that.
		noise := 2 * math.Sqrt(l.variance()/l.n+here.variance()/here.n)
		share := l.mean() * float64(load-at) / float64(at)
		if here.mean()-l.mean() <= noise && noise < share {
			m.limit = at
		}
	}
	if m.limit == 0 || load < m.limit {
		return false, ""
	}
	return true, fmt.Sprintf("output stopped rising: %.3g at %d busy cores, %.3g at %d", m.levels[m.limit].mean(), m.limit, here.mean(), load)
}

// level is a fading mean and variance.
type level struct{ n, sum, squares float64 }

// Old readings describe another mix of work. A level keeps about the last
// minute at a reading a second; it halves in 40 readings.
func (l *level) fade() {
	const keep = 0.983
	l.n, l.sum, l.squares = l.n*keep, l.sum*keep, l.squares*keep
}
func (l *level) add(x float64) { l.n, l.sum, l.squares = l.n+1, l.sum+x, l.squares+x*x }
func (l *level) mean() float64 { return l.sum / l.n }
func (l *level) variance() float64 {
	return max(0, l.squares/l.n-l.mean()*l.mean())
}

type mean struct{ level }

func (m *mean) add(x float64) { m.fade(); m.level.add(x) }
func (m *mean) value(unknown float64) float64 {
	if m.n < 1 {
		return unknown
	}
	return m.level.mean()
}

// Refresh brings a verdict up to date with a newer memory reading.
func (m *Meter) Refresh(s contract.Sample, f contract.Fill) contract.Fill {
	if f.Verdict == "" {
		return f // no full sample has been judged yet
	}
	f.Room = make(map[string]uint64, len(s.Pools))
	for _, p := range s.Pools {
		f.Room[p.Name] = m.Memory.Room(p)
		if p.Name != "ram" {
			continue
		}
		switch usual := m.Memory.usual.value(0); {
		case m.Memory.Short(p):
			f.Verdict, f.Starts, f.Limit, f.Why = contract.FillLess, 0, "ram", "memory is short"
		case f.Verdict == contract.FillLess:
			f.Verdict, f.Why = contract.FillHold, "memory was short at the last full reading"
		case f.Verdict == contract.FillMore && len(m.Memory.jobs) > 0:
			if usual > 0 {
				f.Starts = min(f.Starts, int(float64(f.Room["ram"])/usual))
			}
			if f.Room["ram"] == 0 || usual > 0 && f.Starts == 0 {
				f.Verdict, f.Starts, f.Limit, f.Why = contract.FillHold, 0, "ram", "what runs is expected to need the memory that is left"
			}
		}
	}
	return f
}
