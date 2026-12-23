package main

import (
	"cmp"
	"fmt"
	"math"
	"slices"

	"mycelium/v7/contract"
)

// With World.Checkins a worker hears of a grant only when it next checks in:
// a second after a change, five seconds after none, or at once when the queue
// wakes it for a grant. The queue sees each
// machine as its last check-in left it, and rechecks a grant against the
// check-in that would deliver it, withdrawing one that no longer fits.
type heard struct {
	next, last float64 // the next check-in, and when the processors were last read
	busy       float64 // core-seconds used by everything since the machine started
	was        float64 // the same at the last check-in
	free       float64 // cores free on average between the last two check-ins
	runs       map[contract.AttemptRef]bool
	near       map[int]int // seconds after joining -> commands running then
}

const (
	afterChange = 1.0 // core.busyPeriod
	afterNone   = 5.0 // contract.IdlePeriod
	wake        = 0.1 // ASSUMED: a hint to the worker and its check-in back
)

func (s *sim) checkIns(see func(float64)) {
	for mi := range s.w.Machines {
		if !s.up(mi) || s.silent(mi) {
			continue
		}
		h, m := &s.heard[mi], &s.w.Machines[mi]
		if h.runs == nil { // the reading taken while it was joining
			h.runs, h.near, h.free, h.last = map[contract.AttemptRef]bool{}, map[int]int{}, max(0, float64(m.Cores)-m.OwnCpu), s.now
			h.next = s.now
		}
		if s.now+1e-9 < h.next {
			see(h.next)
			continue
		}
		// Processors are read on the worker's own beat. A wake in between
		// sends the last reading again.
		if s.now >= h.last+afterChange-1e-6 {
			h.free = max(0, float64(m.Cores)-(h.busy-h.was)/(s.now-h.last))
			h.was, h.last = h.busy, s.now
		}
		running, changed := map[contract.AttemptRef]bool{}, false
		for _, r := range s.runs {
			if r.m == mi && !r.unsent && s.now >= r.start {
				running[r.att.Ref] = true
				changed = changed || !h.runs[r.att.Ref]
			}
		}
		changed = changed || len(running) != len(h.runs)
		h.runs = running
		changed = s.deliver(mi) || changed
		h.next = s.now + afterNone
		if changed {
			h.next = s.now + afterChange
		}
		see(h.next)
	}
}

// deliver hands the worker its unsent grants, oldest first, each only if it
// still fits this check-in.
func (s *sim) deliver(mi int) bool {
	var unsent []*run
	for _, r := range s.runs {
		if r.m == mi && r.unsent {
			unsent = append(unsent, r)
		}
	}
	if len(unsent) == 0 {
		return false
	}
	slices.SortStableFunc(unsent, func(a, b *run) int { return cmp.Compare(a.granted, b.granted) })
	snap := s.picture()
	snap.Machines = slices.DeleteFunc(snap.Machines, func(m contract.MachineView) bool { return m.ID != s.w.Machines[mi].ID })
	v := &snap.Machines[0]
	sent := func(a contract.AttemptRef) bool {
		return !slices.ContainsFunc(unsent, func(r *run) bool { return r.att.Ref == a })
	}
	v.Running = slices.DeleteFunc(v.Running, func(a contract.RunningAttempt) bool { return !sent(a.Ref) })
	s.fill(&snap)
	for i := range snap.Jobs {
		if r := snap.Jobs[i].Running; r != nil && !sent(r.Ref) {
			snap.Jobs[i].Running, snap.Jobs[i].State = nil, contract.StateQueued
		}
	}
	room := newDelivery(s.pl, snap.Now, snap.Policy, *v, snap.Jobs)
	for _, r := range unsent {
		if why, _ := room.Check(r.start0); why != "" {
			s.withdraw(r, why)
			continue
		}
		r.unsent, r.start = false, s.now+r.setup
		s.score.Commands++
	}
	return true
}

func (s *sim) withdraw(r *run, why string) {
	s.score.Withdrawn++
	s.score.WithdrawnWhy = addTo(s.score.WithdrawnWhy, why, 1)
	s.runs = slices.DeleteFunc(s.runs, func(x *run) bool { return x == r })
	if !r.trial {
		r.j.r, r.j.view.Running, r.j.view.State = nil, nil, contract.StateQueued
	}
}

// asHeard cuts a machine's view down to what its last check-in said, and to
// the readings a worker really sends.
func (s *sim) asHeard(mi int, v *contract.MachineView) {
	h := &s.heard[mi]
	if h.runs == nil {
		return
	}
	v.Sample.FreeCPUs, v.Sample.At = h.free, at(h.last)
	v.SetupPermits = max(1, int(min(float64(s.w.Machines[mi].Cores), h.free)))
	v.Sample.Attempts = slices.DeleteFunc(v.Sample.Attempts, func(a contract.AttemptReading) bool { return !h.runs[a.Ref] })
	for i := range v.Running {
		if a := &v.Running[i]; !h.runs[a.Ref] {
			a.Launching = true
			for _, r := range s.runs {
				if r.att.Ref == a.Ref {
					a.StartedAt = at(r.granted)
				}
			}
		}
	}
}

// pass moves each machine's processor meter on to next.
func (s *sim) pass(next float64) {
	for mi := range s.heard {
		if s.up(mi) {
			s.heard[mi].busy += (next - s.now) * min(float64(s.w.Machines[mi].Cores), s.use(mi).cpu)
		}
	}
}

var after = []int{2, 5, 10}

func (s *sim) lookIn(see func(float64)) {
	for mi := range s.heard {
		h := &s.heard[mi]
		for _, t := range after {
			when := s.w.Machines[mi].Join + float64(t)
			if h.near != nil && s.now >= when && !s.silent(mi) {
				if _, ok := h.near[t]; !ok {
					n := 0
					for _, r := range s.runs {
						if r.m == mi && s.now >= r.start {
							n++
						}
					}
					h.near[t] = n
				}
			}
			see(when)
		}
	}
}

func (s *sim) joined() (out []string) {
	for mi, h := range s.heard {
		m := s.w.Machines[mi]
		out = append(out, fmt.Sprintf("%s (%d cores, %.1f busy): %d at 2 s, %d at 5 s, %d at 10 s", m.ID, m.Cores, m.OwnCpu, h.near[2], h.near[5], h.near[10]))
	}
	return out
}

func (s *sim) unsend(r *run, st contract.Start) {
	if s.w.Checkins {
		r.unsent, r.start0, r.setup, r.start = true, st, r.start-s.now, math.Inf(1)
		h := &s.heard[r.m]
		h.next = min(h.next, s.now+wake)
	}
}

// joinWorld is two laptop-class machines joining a queue of small identical
// jobs. The first dies soon after.
func joinWorld() *World {
	w := &World{ShareSlow: 0.5, Rate: 45, Loss: 75, Checkins: true, Known: true}
	for i, own := range []float64{4.5, 9.5} {
		w.Machines = append(w.Machines, Machine{ID: fmt.Sprintf("m%02d", i), OS: "darwin", Arch: "arm64", Cores: 10, Ram: 16, OwnRam: 5, PeakRam: 5, OwnCpu: own, Platform: "metal", Cards: 1, Speed: 1, Join: 5})
	}
	w.Machines[0].Die = 16
	for range 60 {
		w.Jobs = append(w.Jobs, &Job{Project: "p0", Class: "experiment", Priority: "normal", Targets: [][3]string{{"", "", "cpu"}}, Work: "w0", MemWork: "w0", EnvKey: "", Outcome: "succeeded",
			Run: 8, Ram: .05, Cpu: 1, Cores: 1, Setup: .5})
	}
	return w
}

// teach records one finished run of each kind of work, as if it had run here before.
func (s *sim) teach() {
	seen := map[string]bool{}
	for _, j := range s.js {
		for mi := range s.w.Machines {
			for fi := range j.Forms {
				if k := fmt.Sprint(j.Work, mi, fi); !seen[k] && s.w.Machines[mi].fits(j.Forms[fi].Target) {
					seen[k] = true
					s.learn(&run{j: j, m: mi, form: fi, granted: -j.Run - j.Setup, start: -j.Run, att: &contract.RunningAttempt{Expected: map[string]uint64{"ram": uint64(j.Ram * gib)}}}, contract.OutcomeAccepted, false)
				}
			}
		}
	}
}
