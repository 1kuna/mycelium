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
	"slices"
	"time"

	"mycelium/v7/contract"
)

// Meter follows one machine across its samples.
type Meter struct {
	at       time.Time
	prev     map[contract.AttemptRef]counters
	best     map[contract.AttemptRef]float64
	levels   map[int]*level // offered load in cores -> output there
	fallen   int            // readings in a row with less output than fewer jobs gave
	Memory   Memory
	jobCores mean // cores a job uses once it has settled
}

type counters struct {
	cpu, gpu, disk float64
	instructions   uint64
	settled        bool // seen for a whole interval
}

// Host is what the meter needs besides the sample itself.
type Host struct {
	CPUs    int
	Waited  float64                      // core-seconds of ready work that had no core since the last sample; negative = unknown
	Running map[contract.AttemptRef]bool // attempts whose command runs and is not frozen
}

// Observe folds in one full sample, writes each attempt's rates into it and
// sets its Fill.
func (m *Meter) Observe(s *contract.Sample, h Host) {
	dt := s.At.Sub(m.at).Seconds()
	first := m.at.IsZero() || dt <= 0
	next := make(map[contract.AttemptRef]counters, len(s.Attempts))
	var instructions, cores, waited float64
	counted, jobs, young := true, 0, 0
	for i := range s.Attempts {
		r := &s.Attempts[i]
		now := counters{cpu: r.CPUSeconds, instructions: r.Instructions, disk: float64(r.Disk.Bytes())}
		for _, used := range r.DeviceSeconds {
			now.gpu += used
		}
		was, seen := m.prev[r.Ref]
		now.settled = seen && !first
		next[r.Ref] = now
		if !h.Running[r.Ref] {
			continue
		}
		jobs++
		if !seen || first || r.Incomplete {
			young++
			continue
		}
		r.Cores = max(0, now.cpu-was.cpu) / dt
		cores += r.Cores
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
	m.at, m.prev = s.At, next
	f := contract.Fill{Verdict: contract.FillMore, Jobs: jobs}
	if first {
		s.Fill = m.memory(s, f, jobs, h)
		return
	}
	output := cores
	if counted && instructions > 0 {
		output = instructions / 1e9
	}
	if h.Waited >= 0 {
		waited = h.Waited / dt
		share := waited / max(waited+cores, 1e-9)
		if s.Stalls.CPU == nil {
			s.Stalls.CPU = &share
		}
	}
	f.Output = output
	busy := float64(h.CPUs) - s.FreeCPUs
	// Jobs that only just started have not shown what they use. Leave each
	// one what jobs here usually use, or their idle cores are handed out twice.
	typical := m.jobCores.value(1)
	idle := s.FreeCPUs - float64(young)*typical
	full, why := m.plateau(int(math.Round(busy+waited)), output, jobs)
	switch {
	case jobs == 0:
	case idle < 1: // no core is left for even one more thread
		f.Full = append(f.Full, "cpu")
		f.Why = fmt.Sprintf("%.1f of %d cores free with %d jobs", s.FreeCPUs, h.CPUs, jobs)
	case full:
		f.Full = append(f.Full, limitOf(s.Stalls))
		f.Why = why
	}
	for _, d := range s.Devices {
		// Once a GPU is busy the whole interval another job only shares it.
		// Drivers report whole percents, so 99% is full.
		if d.Busy != nil && *d.Busy >= 0.99 {
			f.Full = append(f.Full, d.ID)
		}
	}
	if len(f.Full) > 0 && f.Full[0] != "" && !isDevice(s, f.Full[0]) {
		f.Verdict = contract.FillHold
	}
	if f.Verdict == contract.FillMore {
		// Double like a connection finding its speed, never past the idle cores.
		f.Starts = max(1, min(jobs+1, int(idle/max(typical, 0.1))))
	}
	s.Fill = m.memory(s, f, jobs, h)
}

func isDevice(s *contract.Sample, id string) bool {
	return slices.ContainsFunc(s.Devices, func(d contract.DeviceSense) bool { return d.ID == id })
}

// limitOf names what work waited for most when output stopped rising.
func limitOf(s contract.Stalls) string {
	if s.Disk != nil && (s.CPU == nil || *s.Disk > *s.CPU) {
		return "disk"
	}
	return "cpu"
}

// plateau records output at this offered load and reports whether a lighter
// load already gave as much. It compares means with their own scatter, so a
// noisy machine needs more evidence, not a tuned threshold.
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
	if here.n < 3 {
		return false, ""
	}
	for at, l := range m.levels {
		if at >= load || l.n < 3 {
			continue
		}
		// The extra load should have brought its share of what the lighter
		// one gave. Full means it brought no measurable part of that.
		noise := 2 * math.Sqrt(l.variance()/l.n+here.variance()/here.n)
		share := l.mean() * float64(load-at) / float64(max(at, 1))
		if gain := here.mean() - l.mean(); gain <= noise && noise < share {
			return true, fmt.Sprintf("output stopped rising: %.2f at %d busy cores, %.2f at %d", l.mean(), at, here.mean(), load)
		}
	}
	return false, ""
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

func (m *Meter) memory(s *contract.Sample, f contract.Fill, jobs int, h Host) contract.Fill {
	f.Room = map[string]uint64{}
	for _, p := range s.Pools {
		f.Room[p.Name] = m.Memory.Room(p)
		if p.Name != "ram" {
			continue
		}
		if m.Memory.Short(p) {
			f.Verdict, f.Starts = contract.FillLess, 0
			f.Full, f.Why = append(f.Full, "ram"), "memory is short"
			continue
		}
		if f.Starts > 0 && jobs > 0 {
			if usual := m.Memory.usual.value(0); usual > 0 {
				f.Starts = min(f.Starts, int(float64(f.Room["ram"])/usual))
			}
			if f.Starts == 0 {
				f.Verdict, f.Full, f.Why = contract.FillHold, append(f.Full, "ram"), "what runs is expected to need the memory that is left"
			}
		}
	}
	return f
}
