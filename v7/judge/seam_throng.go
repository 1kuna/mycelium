//go:build throng

package main

import (
	"math"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
)

const separateForms = true

func newPlanner() contract.Planner { return pour.New() }

func seamVariant(j *Job, f *Form, v *contract.Variant) {
	pinned := len(j.Allowed)+len(j.Excluded) > 0 || j.Class == "production" || j.Class == "deadline"
	switch f.Muscle {
	case "away":
		v.Form = &contract.Form{Kind: contract.FormAway, Private: true}
	case "anygpu":
		v.Form = &contract.Form{Kind: contract.FormGPU, From: j.Targets[0][2], Check: true, Private: pinned && f.AnyPin}
	case "guest":
		v.Form = &contract.Form{Kind: contract.FormGuest, Private: pinned && f.AnyPin}
	case "anycpu":
		v.Form = &contract.Form{Kind: contract.FormFiles, Private: pinned && f.AnyPin}
	}
}

func seamMachine(s *sim, mi int, u usage, v *contract.MachineView) {
	m := &s.w.Machines[mi]
	v.Inventory.Forms = []string{contract.FormGPU, contract.FormGuest, contract.FormFiles, contract.FormAway}
	room := map[string]uint64{"ram": uint64(max(0, m.Ram*15/16-u.ram) * gib)}
	for _, p := range v.Sample.Pools[1:] {
		room[p.Name] = p.FreeBytes
	}
	v.Sample.Fill = contract.Fill{Verdict: contract.FillMore, Room: room, Output: math.Min(u.cpu, float64(m.Cores))}
	if u.cpu >= float64(m.Cores) {
		v.Sample.Fill.Verdict, v.Sample.Fill.Limit = contract.FillHold, "cpu"
	}
	for _, d := range v.Inventory.Devices {
		busy := 0.0
		if u.dev[d.ID] > 0 {
			busy = 1
		}
		v.Sample.Devices = append(v.Sample.Devices, contract.DeviceSense{ID: d.ID, Busy: &busy})
	}
	i := 0
	for _, r := range s.runs {
		if r.m == mi {
			a := &v.Sample.Attempts[i]
			i++
			if s.now >= r.start && !r.paused {
				rate := r.rate
				a.Cores, a.Rate = r.j.Cpu, &rate
			}
		}
	}
}

func seamAttempt(s *sim, r *run, a *contract.RunningAttempt) {
	a.CanPause = s.w.On["pause"] && r.j.Class != "production"
	a.Paused, a.Trial, a.StopTo = r.paused, r.trial, r.to
	switch {
	case r.j.Resumable:
		a.CanMove = contract.MoveSaves
	case s.w.On["move"] && r.j.Forms[r.form].Target[2] == "cpu":
		a.CanMove = contract.MoveProgram
	default:
		a.StaysWhy = "it cannot save, and its program cannot be frozen"
	}
}

func seamEstimate(s *sim, j *state, fi int, e *contract.Estimate) {
	if s.w.On["proven"] {
		e.Shown = true
		return
	}
	if !j.Forms[fi].Check {
		return
	}
	ok, tried := s.shown[s.shape(j, fi)]
	e.Shown = ok
	if tried && !ok {
		e.Refused = "its result never matched"
	}
}

func seamJob(j *state, v *contract.JobView) { v.CarryTo = j.carry }

func seamStart(st contract.Start, a *contract.RunningAttempt) {
	for _, src := range st.MemorySources {
		a.Guessed = a.Guessed || src == contract.MemoryGuess
	}
}

func seamStop(s *sim, sp contract.Stop, r *run) { r.to = sp.To }

func seamPlan(s *sim, p contract.Plan) {
	for _, r := range s.runs {
		_, was := p.Paused[r.att.Ref]
		if was && !r.paused {
			s.score.Pauses++
		}
		r.paused = was && s.now >= r.start
	}
	for _, st := range p.Trials {
		s.launch(s.byID(st.Job), st, true)
	}
}

// seamBare drops the readings no worker sends yet.
func seamBare(v *contract.MachineView) {
	v.Sample.Fill, v.Sample.Devices = contract.Fill{}, nil
	for i := range v.Sample.Attempts {
		v.Sample.Attempts[i].Cores, v.Sample.Attempts[i].Rate = 0, nil
	}
}
