package pour

import (
	"slices"

	"mycelium/v7/contract"
)

// withoutTrials reads s as if no trial ran: they are the queue's own, so no
// job goes elsewhere, waits or counts as one more because of them. giveWay
// puts them back. One that nobody can say when it leaves stays in the way.
func withoutTrials(s *contract.Snapshot) *pass {
	full := newPass(s)
	trials := map[contract.AttemptRef]*hold{}
	for _, m := range full.machines {
		for _, h := range m.holds {
			if h.a != nil && h.a.Trial && !h.stuck {
				trials[h.a.Ref] = h
			}
		}
	}
	if len(trials) == 0 {
		return full
	}
	full.relieve()
	full.forestall()
	left := without(s, func(ref contract.AttemptRef) bool { return trials[ref] != nil })
	left.Jobs = slices.DeleteFunc(left.Jobs, func(v contract.JobView) bool { return v.Trial })
	for i, was := range full.machines {
		m := &left.Machines[i]
		if len(m.Running) == len(was.v.Running) {
			continue
		}
		// That memory is short was measured with them there.
		if m.Sample.Fill.Verdict == contract.FillLess {
			m.Sample.Fill.Verdict = contract.FillMore
		}
		for k := range m.Sample.Pools {
			m.Sample.Pools[k].Pressure = false
		}
		m.Sample.Disk = slices.Clone(m.Sample.Disk)
		for k := range m.Sample.Disk {
			d := &m.Sample.Disk[k]
			d.Writes = slices.Clone(d.Writes)
			d.Writes = slices.DeleteFunc(d.Writes, func(w contract.PendingWrite) bool {
				if w.Content != "" || trials[w.Owner] == nil {
					return false
				}
				if d.StateRoot {
					m.DiskLeaving = contract.AddBytes(m.DiskLeaving, w.Peak-min(w.Peak, w.Remaining))
				}
				return true
			})
		}
	}
	p := newPass(&left)
	p.all = s
	for i, m := range p.machines {
		m.was = full.machines[i]
		for _, h := range m.was.holds {
			if h.a != nil && trials[h.a.Ref] == h {
				m.trials = append(m.trials, h)
			}
		}
		// Where memory is short with them there, one of them goes first.
		var short []contract.Stop
		for _, x := range full.out.Stops {
			if slices.ContainsFunc(m.was.holds, func(h *hold) bool { return h.a != nil && h.a.Ref == x.Ref }) {
				short = append(short, x)
			}
		}
		own := slices.DeleteFunc(slices.Clone(short), func(x contract.Stop) bool { return trials[x.Ref] == nil })
		if p.out.Stops = append(p.out.Stops, own...); len(short) > 0 && len(own) == 0 && len(m.trials) > 0 && !slices.ContainsFunc(m.trials, leaving) {
			p.stop(m.trials[0], contract.StopMemory, nil, choice{})
		}
	}
	return p
}

// giveWay puts the trials back where they run, and stops those in the way of
// what this pass gave room there. A start that has to wait for one to leave
// keeps its place until then.
func (p *pass) giveWay() {
	for _, m := range p.machines {
		if len(m.trials) == 0 {
			continue
		}
		var came []*hold // started by this pass, or given a place
		for _, h := range slices.Clone(m.holds) {
			if h.a == nil && h.j != nil {
				m.drop(h)
				if came = append(came, h); h.j.start == h {
					m.setups++
				}
			}
		}
		claims, kept := m.claims, m.disk.kept
		m.disk, m.tight, m.agreed = m.was.disk, m.was.tight, true
		m.disk.kept = kept
		for _, h := range m.trials {
			if m.restore(h); h.a.Launching && !h.a.Exited {
				m.setups--
			}
		}
		for _, h := range m.trials { // nobody waits for it, so turning a machine off doesn't either
			if !h.leaves && (m.v.Off != "" || slices.ContainsFunc(h.devs, func(d string) bool { return m.v.DevicesOff[d] != "" })) {
				p.stop(h, contract.StopOff, nil, choice{})
			}
		}
		for _, h := range came {
			start := h.j.start == h
			if start && !(m.beside(h.r, h.devs, nil) && !m.tight && m.setups > 0 && (len(m.disk.vols) == 0 || m.disk.fits(h.r.writes, false))) {
				p.awaitTrials(m, &claim{j: h.j, r: h.r, devs: h.devs}, func(o *hold) bool { return o.leaves && o.a != nil && o.a.Trial })
				p.starts = slices.DeleteFunc(p.starts, func(o *hold) bool { return o == h })
				h.j.start = nil
				continue
			}
			if !start && !m.beside(h.r, h.devs, leaving) {
				p.stopTrials(m, &claim{j: h.j, r: h.r, devs: h.devs}, leaving)
			}
			if m.restore(h); start {
				m.setups--
				m.disk = m.disk.spend(h.r.writes)
			}
		}
		for _, c := range claims { // room that is being cleared, or due
			if (c.soon || !c.at.After(p.now)) && !m.opens(c, leaving) {
				p.stopTrials(m, c, leaving)
			}
		}
		m.agreed = false
	}
}

// beside says whether r has room on devs once the work g marks is gone.
func (m *machine) beside(r *route, devs []string, g gone) bool {
	on := *r
	on.cards = slices.DeleteFunc(slices.Clone(r.cards), func(c *card) bool { return !slices.Contains(devs, c.d.ID) })
	_, ok := m.fit(&on, g)
	return ok
}

// opens says whether c's job could start once the work g marks is gone.
func (m *machine) opens(c *claim, g gone) bool {
	return m.beside(c.r, c.devs, g) && m.launches(g) > 0 && (len(m.disk.vols) == 0 || m.diskAfter(g).later(c.r, false))
}

// stopTrials stops the trials c's job has to wait for: only those it needs
// gone beside what g marks, or all of them if that can't be told.
func (p *pass) stopTrials(m *machine, c *claim, g gone) {
	var out []*hold
	for _, h := range m.trials {
		if !h.leaves {
			out = append(out, h)
		}
	}
	all, some := out, len(out) < len(m.trials)
	for i := len(out) - 1; i >= 0; i-- {
		fewer := slices.Delete(slices.Clone(out), i, i+1)
		if m.opens(c, func(h *hold) bool { return g(h) || slices.Contains(fewer, h) }) {
			out = fewer
		}
	}
	if len(out) == 0 && !some {
		out = all
	}
	for _, h := range out {
		p.stop(h, causeFor(h, c.j), c.j, choice{})
	}
}

// awaitTrials keeps c's job its place until the trials there have left.
func (p *pass) awaitTrials(m *machine, c *claim, g gone) {
	p.stopTrials(m, c, g)
	c.at, c.due, c.soon = p.now, p.now, true
	for _, h := range m.trials {
		if h.leaves {
			c.at = later(c.at, h.end)
		}
	}
	p.claim(c)
	c.j.aim = aim{c.r, c.devs, c.at}
	p.out.Reasons[c.j.v.ID] = p.reason(contract.ReasonReleasing, m.v.ID, &c.at, "")
}
