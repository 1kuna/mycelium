package pour

import (
	"cmp"
	"maps"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// IdleRelease names the idle engines that should make way for a waiting job:
// the ones without which this planner would start it now. Nothing stops them
// if their gateway keeps them. The result has to come sooner by more than
// loading them again takes, so none leaves for room that opens soon anyway.
func (planner) IdleRelease(s contract.Snapshot, idle []contract.IdleEngine, current func() bool) contract.IdleRelease {
	base := withoutTrials(&s)
	idle = slices.DeleteFunc(slices.Clone(idle), func(e contract.IdleEngine) bool { return base.engine(e.AttemptRef) == nil || e.ReloadMS <= 0 })
	slices.SortFunc(idle, func(a, b contract.IdleEngine) int {
		return cmp.Or(cmp.Compare(a.ReloadMS, b.ReloadMS), strings.Compare(a.Job, b.Job))
	})
	base.pour()
	// Without all of them, then without one, should better work take that room.
	sets := [][]contract.IdleEngine{idle}
	for i := range idle {
		sets = append(sets, idle[i:i+1])
	}
	for _, set := range sets {
		if len(set) == 0 || !current() {
			break
		}
		all := pourWithout(&s, set)
		for _, j := range base.waiting {
			if j.start != nil || j.v.Spare || all.jobs[j.v.ID].start == nil {
				continue
			}
			// Keep every engine it can start beside, the dearest first.
			out, start := set, all.jobs[j.v.ID].start
			for i := len(out) - 1; i >= 0 && len(out) > 1; i-- {
				if !current() {
					return contract.IdleRelease{}
				}
				fewer := slices.Delete(slices.Clone(out), i, i+1)
				if h := pourWithout(&s, fewer).jobs[j.v.ID].start; h != nil {
					out, start = fewer, h
				}
			}
			gain := (base.expects(j) - start.r.ready - start.r.run).Milliseconds()
			for _, e := range out {
				gain -= min(gain, e.ReloadMS) // in this order no sum overflows
			}
			if gain <= 0 {
				continue
			}
			advice := contract.IdleRelease{Head: j.v.ID}
			for _, e := range out {
				advice.Engines = append(advice.Engines, e.AttemptRef)
			}
			host := *start.r
			host.m, host.width, host.cards = base.byID[start.r.m.v.ID], 0, nil
			_, advice.DeviceOnly = host.m.fit(&host, nil)
			return advice
		}
	}
	return contract.IdleRelease{}
}

// expects is how long j's result takes from where it waits now.
func (p *pass) expects(j *job) time.Duration {
	if a := j.aim; j.hope == contract.Unknown && a.r != nil && !a.at.IsZero() {
		return a.at.Sub(p.now) + a.r.ready + a.r.run
	}
	return j.hope
}

// engine finds ref if it is an engine that can leave when asked.
func (p *pass) engine(ref contract.AttemptRef) *hold {
	j := p.jobs[ref.Job]
	if j == nil || j.on == nil || !j.v.Replica || j.v.ReplicaDrain <= 0 {
		return nil
	}
	if h := j.on; h.a.Ref == ref && !h.leaves && !h.stuck && !h.a.Launching && !h.a.Exited && !h.a.Inactive {
		return h
	}
	return nil
}

// pourWithout places the work of s as if the engines out had left.
func pourWithout(s *contract.Snapshot, out []contract.IdleEngine) *pass {
	left := without(s, func(ref contract.AttemptRef) bool {
		return slices.ContainsFunc(out, func(e contract.IdleEngine) bool { return e.AttemptRef == ref })
	})
	p := withoutTrials(&left)
	p.pour()
	return p
}

// without is s as it would be read if the attempts gone names had left.
func without(s *contract.Snapshot, gone func(contract.AttemptRef) bool) contract.Snapshot {
	left := *s
	left.Machines, left.Jobs = slices.Clone(s.Machines), slices.Clone(s.Jobs)
	for i := range left.Jobs {
		if v := &left.Jobs[i]; v.Running != nil && gone(v.Running.Ref) {
			v.Running, v.State = nil, contract.StateSucceeded
		}
	}
	for i := range left.Machines {
		m := &left.Machines[i]
		if !slices.ContainsFunc(m.Running, func(a contract.RunningAttempt) bool { return gone(a.Ref) }) {
			continue
		}
		fill := &m.Sample.Fill
		if fill.Room, m.Sample.Pools = maps.Clone(fill.Room), slices.Clone(m.Sample.Pools); fill.Verdict == contract.FillHold {
			fill.Verdict = contract.FillMore // that more work adds nothing was measured with them there
		}
		for _, rd := range m.Sample.Attempts {
			if !gone(rd.Ref) {
				continue
			}
			for k := range m.Sample.Pools {
				pl := &m.Sample.Pools[k]
				pl.FreeBytes = min(pl.CapacityBytes, contract.AddBytes(pl.FreeBytes, rd.Footprint[pl.Name]))
			}
			for name := range fill.Room {
				fill.Room[name] = contract.AddBytes(fill.Room[name], rd.Footprint[name])
			}
			m.Sample.FreeCPUs += rd.Cores
		}
		m.Running = slices.DeleteFunc(slices.Clone(m.Running), func(a contract.RunningAttempt) bool { return gone(a.Ref) })
		m.Sample.Attempts = slices.DeleteFunc(slices.Clone(m.Sample.Attempts), func(rd contract.AttemptReading) bool { return gone(rd.Ref) })
	}
	return left
}
