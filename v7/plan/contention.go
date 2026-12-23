package plan

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// Contention is a price, never a permit. It chooses among routes that can
// start now, after rank, and never decides whether a job may start.

// diskRate spreads what the job downloads and moves over its whole stay.
func (r *route) diskRate() float64 {
	e := r.est
	if e.Duration == contract.Unknown || e.Setup == contract.Unknown || e.Setup+e.Duration <= 0 {
		return e.DiskRate
	}
	return (float64(e.MissingBytes)/(1<<30) + e.DiskRate*e.Duration.Seconds()) / (e.Setup + e.Duration).Seconds()
}

// contention is what sharing r's machine as it is now adds to r's own run,
// against the conditions its duration was measured in, and to the runs
// already there, from when its command starts. Runs forecast to end before
// then don't share a card with it. An unknown is no known delay.
func (p *pass) contention(r *route) (time.Duration, time.Duration) {
	if r.est.Slowdown == (contract.Pressure{}) || r.j.v.LegacyPlan || !r.fits {
		return 0, 0 // one machine's runs share one slowdown
	}
	var own, others float64
	command := p.command(r)
	if d := r.est.Duration; d != contract.Unknown {
		own = stretch(d, r.est.Growth(p.pressure(r)))
	}
	adds := contract.Pressure{Cores: r.cores, Disk: r.diskRate()}
	for _, h := range r.m.holders {
		if h.stopping || !h.end.After(command) {
			continue
		}
		extra := adds
		if len(r.devices) > 0 && slices.ContainsFunc(r.devices, h.usesDevice) && p.alone(r.m, h) {
			extra.Device = 1
		}
		others += stretch(h.end.Sub(maxTime(command, h.start)), r.est.Growth(extra))
	}
	return knownTime(own), knownTime(others)
}

// pressure is what r would run beside, less what it usually runs beside.
func (p *pass) pressure(r *route) contract.Pressure {
	u := r.est.Usual
	d := contract.Pressure{Cores: cpuCapacity(r.m.v) - r.m.cpu - u.Cores, Disk: r.m.io - u.Disk, Device: -u.Device}
	if slices.ContainsFunc(r.devices, func(id string) bool { return r.m.devicePeers(id, endedBy(p.command(r))) > 0 }) {
		d.Device++
	}
	return d
}

// command is when r's command would start, as soon as now if unknown.
func (p *pass) command(r *route) time.Time {
	if r.est.Setup == contract.Unknown {
		return p.now
	}
	return p.now.Add(r.est.Setup)
}

func (p *pass) alone(m *machine, h *holder) bool {
	return !slices.ContainsFunc(h.devices, func(id string) bool { return m.devicePeers(id, nil) > 1 })
}

func stretch(d time.Duration, growth float64) float64 {
	return float64(d) * min(growth-1, math.MaxInt64)
}

// knownTime keeps a known time below Unknown however large it is, so more
// contention never wraps round to look cheap.
func knownTime(d float64) time.Duration {
	if d >= float64(contract.Unknown) {
		return contract.Unknown - 1
	}
	return time.Duration(d)
}

// priced is a route's cost with the contention it meets and causes.
func (p *pass) priced(r *route) cost {
	c := p.cost(r)
	own, others := p.contention(r)
	if c.t != contract.Unknown {
		run := float64(own)
		if c.s > 0 {
			run /= c.s
		}
		c.t = knownTime(float64(c.t) + run + float64(others))
	}
	c.fixed = knownTime(float64(c.fixed) + float64(others))
	return c
}

// leastContended reconsiders b among the routes that can start now, once
// contention is priced in. Rank comes first: it takes no route that starts
// less of the later work than b does (MY-70).
func (p *pass) leastContended(now []*route, b *route, why string) (*route, string) {
	if b.j.v.LegacyPlan || !slices.ContainsFunc(now, func(r *route) bool { return r.est.Slowdown != (contract.Pressure{}) }) {
		return b, why
	}
	left := slices.DeleteFunc(slices.Clone(now), func(r *route) bool { return r.backfill != b.backfill })
	var later []*job
	var most []uint8
	for {
		r, reason := p.pickBy(left, p.priced)
		if r == b {
			return b, why
		}
		if most == nil {
			later = p.startable(b.j)
			most, _ = p.fill(b, later, nil)
		}
		if bits, _ := p.fill(r, later, most); slices.Compare(bits, most) >= 0 {
			return r, reason + ", counting contention"
		}
		left = slices.DeleteFunc(left, func(o *route) bool { return o == r })
	}
}

// explainContention says what sharing the machine is expected to cost.
func (p *pass) explainContention(r *route) string {
	own, others := p.contention(r)
	var out []string
	if own.Abs() >= time.Second {
		word := "adds"
		if own < 0 {
			word = "saves"
		}
		d, s := p.pressure(r).Within(r.est.SlowdownRange), r.est.Slowdown
		cause, most := "CPU", math.Abs(d.Cores*s.Cores)
		if v := math.Abs(d.Disk * s.Disk); v > most {
			cause, most = "disk", v
		}
		if math.Abs(d.Device*s.Device) > most {
			cause = "card"
		}
		out = append(out, fmt.Sprintf("%s load here %s about %s to its usual run", cause, word, own.Abs().Round(time.Second)))
	}
	if others >= time.Second {
		out = append(out, fmt.Sprintf("it adds about %s to work already here", others.Round(time.Second)))
	}
	if len(out) == 0 {
		return ""
	}
	return "; " + strings.Join(out, "; ")
}
