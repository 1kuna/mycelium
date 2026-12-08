package placement

// The planner's acceptance (MY-71): every plan keeps rank order, stays within
// measured memory, protects production, starts work only where it may run,
// stops work only as its cause allows, and is fenced and deterministic. Each
// property is defined here from its ruling and checked on every plan the
// harness makes. CheckRank also judges the queue adapter's offers, through a
// mirror of its state, so the two can be counted the same way.

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"
)

// Violation is one property a plan breaks.
type Violation struct {
	Property string // rank, memory, production, placement, fencing or determinism
	Ruling   string
	Detail   string
}

func (v Violation) String() string { return v.Property + " (" + v.Ruling + "): " + v.Detail }

// CheckPlan checks a plan against the snapshot Place made it from.
func CheckPlan(s Snapshot, p Plan, clock Clock) []Violation {
	c := checker{s: s, now: clock.Now(), jobs: map[string]*Job{}, machines: map[string]*Machine{}}
	for i := range s.Jobs {
		c.jobs[s.Jobs[i].ID] = &s.Jobs[i]
	}
	for i := range s.Machines {
		c.machines[s.Machines[i].ID] = &s.Machines[i]
	}
	c.memory(p)
	c.shortage(p)
	c.production(p)
	c.placement(p)
	c.fencing(p)
	c.determinism(p, clock)
	c.waits(p)
	c.out = append(c.out, CheckRank(s, p.Starts, p.Prepares, clock)...)
	return c.out
}

type checker struct {
	s        Snapshot
	now      time.Time
	jobs     map[string]*Job
	machines map[string]*Machine
	out      []Violation
}

func (c *checker) fail(property, ruling, format string, args ...any) {
	c.out = append(c.out, Violation{property, ruling, fmt.Sprintf(format, args...)})
}

func (c *checker) tier(j *Job) int { return c.s.Policy.tierIndex(j.Project, j.Class) }

// weight is the job's project weight, its rank within a tier (MY-68).
func (c *checker) weight(j *Job) float64 {
	if w := c.s.Policy.Projects[j.Project].Weight; w > 0 {
		return w
	}
	return 1
}

// below is MY-70's rank: a lower tier, or the same tier and a lower weight.
func (c *checker) below(a, b *Job) bool {
	return c.tier(a) > c.tier(b) || c.tier(a) == c.tier(b) && c.weight(a) < c.weight(b)
}

// live lists the live attempts on a machine.
func (c *checker) live(machine string) []*Attempt {
	var out []*Attempt
	for i := range c.s.Jobs {
		if a := c.s.Jobs[i].live(); a != nil && a.Machine == machine {
			out = append(out, a)
		}
	}
	return out
}

func (c *checker) owner(a *Attempt) *Job {
	for i := range c.s.Jobs {
		if c.s.Jobs[i].live() == a {
			return &c.s.Jobs[i]
		}
	}
	return nil
}

// memory (MY-60): nothing is committed beyond measured free memory less its
// margin, for RAM and for each card. The room is the admission reading (the
// sample on a measured route, else the host's own reading less its margin)
// less every live attempt's unspent commitment, within the allowance when
// one is in force. A stale measured sample or a missing reading admits
// nothing. Declared hard floors bind every start. A first run that takes a
// card whole holds custody of an idle card, not a size. Cores and slots are
// the worker's own limits.
func (c *checker) memory(p Plan) {
	const eps = 1e-9
	byMachine := map[string][]Start{}
	for _, st := range p.Starts {
		byMachine[st.Machine] = append(byMachine[st.Machine], st)
		j := c.jobs[st.Job]
		if j == nil {
			continue
		}
		floor := j.Needs.MinRAM
		if strings.HasSuffix(st.Platform, "/unified") {
			floor += j.Needs.MinCard // One pool holds both.
		}
		if st.RAM+eps < floor {
			c.fail("memory", "MY-60", "%s starts with %.3g GiB under its %.3g GiB floor", st.Job, st.RAM, floor)
		}
		if n := len(st.Devices); n > 0 && !strings.HasSuffix(st.Platform, "/unified") && st.Card*float64(n)+eps < j.Needs.MinCard {
			c.fail("memory", "MY-60", "%s starts with %.3g GiB per card under its %.3g GiB card floor", st.Job, st.Card, j.Needs.MinCard)
		}
		// A learned size is the charge (R5): the latest clean run of this work
		// on the platform and card count bounds it from below.
		if run, ok := lastRun(j, st.Platform, len(st.Devices)); ok {
			if st.RAM+eps < run.RAM {
				c.fail("memory", "MY-60", "%s starts with %.3g GiB RAM, under its learned %.3g", st.Job, st.RAM, run.RAM)
			}
			if run.Card > 0 && len(st.Devices) > 0 && !strings.HasSuffix(st.Platform, "/unified") && st.Card+eps < run.Card {
				c.fail("memory", "MY-60", "%s starts with %.3g GiB per card, under its learned %.3g", st.Job, st.Card, run.Card)
			}
		}
	}
	for id, starts := range byMachine {
		m := c.machines[id]
		if m == nil {
			c.fail("memory", "MY-60", "start on unknown machine %s", id)
			continue
		}
		live := c.live(id)
		reading, ok := admission(&m.RAM)
		if !ok {
			c.fail("memory", "MY-60", "%d starts on %s with no fresh memory reading", len(starts), id)
			continue
		}
		unspent, committed, cores, holders := 0.0, 0.0, 0, len(live)
		for _, a := range live {
			u := c.usage(m, &m.RAM, a)
			commit := max(a.RAM, a.HighWaterRAM, u.HighWater, u.Footprint)
			unspent += commit - u.Footprint
			committed += commit
			cores += a.Cores
		}
		room := reading - unspent
		if m.RAM.Allowance > 0 {
			room = min(room, m.RAM.Allowance-committed)
		}
		spent := 0.0
		for _, st := range starts {
			spent += st.RAM
			cores += st.Cores
		}
		if spent > room+eps {
			c.fail("memory", "MY-60", "%s: starts commit %.4g GiB RAM, room is %.4g", id, spent, room)
		}
		for _, pr := range m.Preparing {
			cores += max(1, pr.Cores)
		}
		for _, pr := range p.Prepares {
			if pr.Machine == id {
				cores += pr.Cores
			}
		}
		if m.Cores > 0 && cores > m.Cores {
			c.fail("memory", "worker cores", "%s: %d cores committed of %d", id, cores, m.Cores)
		}
		if m.Slots > 0 && holders+len(starts) > m.Slots {
			c.fail("memory", "worker slots", "%s: %d attempts in %d slots", id, holders+len(starts), m.Slots)
		}
		for i := range m.Cards {
			card := &m.Cards[i]
			if card.Unified {
				continue
			}
			var on []Start
			for _, st := range starts {
				if slices.Contains(st.Devices, card.ID) {
					on = append(on, st)
				}
			}
			if len(on) == 0 {
				continue
			}
			if card.Off {
				c.fail("memory", "MY-60", "%s card %s is out but takes %d starts", id, card.ID, len(on))
			}
			free, ok := admission(&card.Pool)
			if !ok {
				c.fail("memory", "MY-60", "%s card %s has no fresh reading", id, card.ID)
				continue
			}
			held := 0
			for _, a := range live {
				if !slices.Contains(a.Devices, card.ID) {
					continue
				}
				held++
				u := c.usage(m, &card.Pool, a)
				free -= max(a.Card, a.HighWaterCard, u.HighWater, u.Footprint) - u.Footprint
			}
			spent := 0.0
			for _, st := range on {
				if card.Capacity > 0 && st.Card > card.Capacity+eps {
					c.fail("memory", "MY-60", "%s card %s: %s is charged %.4g GiB on a %.4g GiB card", id, card.ID, st.Job, st.Card, card.Capacity)
				}
				if run, ok := lastRun(c.jobs[st.Job], st.Platform, len(st.Devices)); card.Capacity > 0 && st.Card >= card.Capacity-eps && !(ok && run.Card > 0) {
					// A first run takes the card whole: custody of an idle card,
					// not a size.
					if held > 0 || len(on) > 1 || free <= 0 {
						c.fail("memory", "MY-60", "%s card %s: %s takes it whole beside %d holders and %d starts", id, card.ID, st.Job, held, len(on)-1)
					}
					continue
				}
				spent += st.Card
			}
			if spent > free+eps {
				c.fail("memory", "MY-60", "%s card %s: starts commit %.4g GiB, room is %.4g", id, card.ID, spent, free)
			}
		}
	}
}

// shortage (MY-59, MY-60's R4): a memory stop answers a real shortage in the
// pool it names, read from a fresh sample: the OS's pressure warning on RAM,
// free memory inside keep, or the forecast one reaction time ahead below
// zero. Its victim holds that pool.
func (c *checker) shortage(p Plan) {
	for _, st := range p.Stops {
		m, j := c.machines[st.Machine], c.jobs[st.Job]
		if st.Cause != "memory" || m == nil || j == nil {
			continue
		}
		pl, card := &m.RAM, ""
		if id, ok := strings.CutPrefix(st.Pool, "card/"); ok {
			i := slices.IndexFunc(m.Cards, func(c Card) bool { return c.ID == id && !c.Unified })
			if i < 0 {
				c.fail("memory", "MY-60", "memory stop of %s on %s names no card pool %q", st.Job, m.ID, st.Pool)
				continue
			}
			pl, card = &m.Cards[i].Pool, id
		} else if st.Pool != "ram" {
			c.fail("memory", "MY-60", "memory stop of %s on %s names no pool %q", st.Job, m.ID, st.Pool)
			continue
		}
		if a := j.live(); a != nil && card != "" && !slices.Contains(a.Devices, card) {
			c.fail("memory", "MY-60", "memory stop of %s for %s, a card it doesn't hold", st.Job, st.Pool)
		}
		short := pl.Free < 0 || pl.Forecast != nil && *pl.Forecast < 0 || pl.Pressure && card == ""
		if pl.Stale || pl.Unknown || !short {
			c.fail("memory", "MY-60", "memory stop of %s on %s %s: %.4g GiB free above keep, forecast %v, pressure %t, stale %t",
				st.Job, m.ID, st.Pool, pl.Free, deref(pl.Forecast), pl.Pressure, pl.Stale || pl.Unknown)
		}
	}
}

// placement: a start lands only where the job may run: on its pinned
// machine, card and OS/architecture, on a target it lists, and for
// accelerator work on cards that are in and whose backend it accepts; CPU
// work takes no card.
func (c *checker) placement(p Plan) {
	for _, st := range p.Starts {
		j, m := c.jobs[st.Job], c.machines[st.Machine]
		if j == nil || m == nil {
			continue
		}
		n := j.Needs
		if !runsOn(j, m) {
			c.fail("placement", "job needs", "%s starts on %s, outside its pin %+v, targets %v or backends %v", st.Job, m.ID, n.Pin, n.Targets, n.Backends)
			continue
		}
		if len(n.Backends) == 0 && len(st.Devices) > 0 || len(n.Backends) > 0 && len(st.Devices) == 0 {
			c.fail("placement", "job needs", "%s (backends %v) starts with cards %v", st.Job, n.Backends, st.Devices)
		}
		for _, id := range st.Devices {
			i := slices.IndexFunc(m.Cards, func(c Card) bool { return c.ID == id })
			switch {
			case i < 0:
				c.fail("placement", "job needs", "%s starts on %s card %s, which it doesn't have", st.Job, m.ID, id)
			case m.Cards[i].Off || n.Pin.Device != "" && n.Pin.Device != id ||
				!slices.Contains(n.Backends, "any") && !slices.Contains(n.Backends, m.Cards[i].Backend):
				c.fail("placement", "job needs", "%s starts on %s card %s (%s, out %t), outside its pin %q or backends %v",
					st.Job, m.ID, id, m.Cards[i].Backend, m.Cards[i].Off, n.Pin.Device, n.Backends)
			}
		}
	}
}

// admission is the reading a pool admits from, kept apart from the planner's
// own: a pool with no reading, or a measured one whose sample is stale,
// admits nothing; a measured pool admits its sample's free memory, any other
// the host's own reading when it sends one.
// waits (#2847): nothing waits without an owner. Every waiting job has an
// owner and a clearing condition, a Mycelium-owned wait carries By, and "can't
// run anywhere" means every machine rules the job out.
func (c *checker) waits(p Plan) {
	for _, d := range Check(p, c.now) {
		c.fail("waits", "#2847", "%s waits as %s on %q: %s", d.Job, d.Code, d.Machine, d.Rule)
	}
}

func admission(pl *Pool) (float64, bool) {
	switch {
	case pl.Unknown:
		return 0, false
	case pl.Measured && pl.Stale:
		return 0, false
	case pl.Measured || pl.Reading == nil:
		return pl.Free, true
	}
	return *pl.Reading, true
}

// lastRun is the latest clean run of the job's own work on a platform's OS,
// backend and memory layout, at its card count, with its RAM peak.
func lastRun(j *Job, platform string, cards int) (Run, bool) {
	if j == nil {
		return Run{}, false
	}
	key := func(p string) string {
		if f := strings.Split(p, "/"); len(f) == 4 {
			return f[0] + "/" + f[2] + "/" + f[3]
		}
		return p
	}
	for i := len(j.History) - 1; i >= 0; i-- {
		if r := j.History[i]; key(r.Platform) == key(platform) && max(1, r.Cards) == max(1, cards) {
			return r, true
		}
	}
	return Run{}, false
}

// usage is an attempt's sample in a pool; only the worker's current session
// describes its attempts.
func (c *checker) usage(m *Machine, pl *Pool, a *Attempt) Usage {
	if a.Session != m.Session {
		return Usage{}
	}
	j := c.owner(a)
	if j == nil {
		return Usage{}
	}
	return pl.Usage[AttemptKey{j.ID, a.Number}]
}

// production (MY-26, MY-50, MY-56, MY-59): production is never stopped for
// lower-tier work, a release stops only lower tiers, a rank reclaim or a
// move never takes production for batch work, a move serves a recorded hard
// requirement and moves saved portable work to a machine it resumes on, work
// production has stopped twice keeps its stop grace, a memory stop takes
// production only beside another started production attempt in the same
// pool and only when it can resume, on CUDA and XPU no work joins a card
// another tier holds, and production that lower tiers keep waiting gets
// their room.
func (c *checker) production(p Plan) {
	tier := c.tier
	for _, st := range p.Stops {
		v := c.jobs[st.Job]
		if v == nil {
			continue
		}
		a := v.live()
		d := c.jobs[st.For]
		switch st.Cause {
		case "priority":
			if d == nil || tier(v) <= tier(d) {
				c.fail("production", "MY-56", "release stops %s (tier %d) for %s", st.Job, tier(v), st.For)
			}
		case "rank":
			if d == nil || v.Class == "production" || tier(v) != tier(d) {
				c.fail("production", "MY-50", "rank reclaim stops %s (%s) for %s", st.Job, v.Class, st.For)
			}
			c.reclaim(st, v, d)
		case "move":
			if d == nil || v.Class == "production" && d.Class != "production" || tier(v) < tier(d) {
				c.fail("production", "MY-50", "move stops %s (%s) for %s", st.Job, v.Class, st.For)
			}
			c.move(st, v, d)
		case "memory":
			if v.Class == "production" && a != nil {
				// The cohort is the started production attempts in the short
				// pool: the RAM pool holds every attempt on the machine, a
				// card's pool only those on that card.
				card, onCard := strings.CutPrefix(st.Pool, "card/")
				cohort := 0
				for _, o := range c.live(st.Machine) {
					if j := c.owner(o); j != nil && j.Class == "production" && !o.Started.IsZero() && (!onCard || slices.Contains(o.Devices, card)) {
						cohort++
					}
				}
				if !v.Resumable || cohort < 2 {
					c.fail("production", "MY-59", "memory stop takes production %s from %s (resumable %t, %d started production attempts there)", st.Job, st.Pool, v.Resumable, cohort)
				}
			}
		}
		if st.Cause != "memory" && a != nil && v.PreemptionCount >= 2 && !a.Started.IsZero() && c.now.Before(a.Started.Add(stopGrace)) {
			c.fail("production", "MY-56", "%s, stopped twice by production, is stopped again inside its grace", st.Job)
		}
	}
	// Co-tenancy: each card's holders, then this plan's starts in order.
	type key struct{ machine, card string }
	tiers := map[key][]int{}
	for i := range c.s.Jobs {
		j := &c.s.Jobs[i]
		if a := j.live(); a != nil {
			for _, d := range a.Devices {
				tiers[key{a.Machine, d}] = append(tiers[key{a.Machine, d}], tier(j))
			}
		}
	}
	backend := func(machine, card string) string {
		if m := c.machines[machine]; m != nil {
			for _, k := range m.Cards {
				if k.ID == card {
					return k.Backend
				}
			}
		}
		return ""
	}
	for _, st := range p.Starts {
		j := c.jobs[st.Job]
		if j == nil || strings.HasSuffix(st.Platform, "/unified") {
			continue
		}
		for _, d := range st.Devices {
			k := key{st.Machine, d}
			isolates := backend(st.Machine, d) == "cuda" || backend(st.Machine, d) == "xpu"
			if slices.ContainsFunc(tiers[k], func(t int) bool { return t < tier(j) || isolates && t != tier(j) }) {
				c.fail("production", "MY-50", "%s (tier %d) joins card %s/%s held by tiers %v", st.Job, tier(j), st.Machine, d, tiers[k])
			}
			tiers[k] = append(tiers[k], tier(j))
		}
	}
	c.needed(p)
	c.progress(p)
}

// reclaim is MY-70's rank reclaim (#2660): only lower-ranked work yields. The
// victim is finite resumable work of the demand's tier with a lower project
// weight, outside the starvation guard its last move earned (at most two
// hours from its offer), and the demand is finite waiting work that has
// waited one production start window (the queue's ProductionStartTimeout,
// 150 s).
func (c *checker) reclaim(st Stop, v, d *Job) {
	guarded := func(v *Job, now time.Time) bool {
		a := v.live()
		if v.Guard <= 0 || a == nil {
			return false
		}
		from := a.Offered
		if from.IsZero() {
			from = a.Started
		}
		return now.Before(from.Add(min(v.Guard, 2*time.Hour)))
	}
	switch {
	case d == nil:
	case c.tier(v) != c.tier(d) || c.weight(v) >= c.weight(d):
		c.fail("rank", "MY-70", "rank reclaim stops %s (tier %d, weight %g) for %s (tier %d, weight %g), which doesn't outrank it in its tier",
			st.Job, c.tier(v), c.weight(v), st.For, c.tier(d), c.weight(d))
	case !v.Resumable || v.Unbounded:
		c.fail("rank", "MY-70", "rank reclaim stops %s, which can't resume (resumable %t) or has no end (unbounded %t)", st.Job, v.Resumable, v.Unbounded)
	case guarded(v, c.now):
		c.fail("rank", "MY-70", "rank reclaim stops %s inside the starvation guard its last move earned (%s)", st.Job, v.Guard)
	case d.Unbounded || d.live() != nil || c.now.Before(d.waitingSince().Add(150*time.Second)):
		c.fail("rank", "MY-70", "rank reclaim for %s, which isn't finite work waiting since one start window (since %s)", st.For, d.waitingSince().Format(time.TimeOnly))
	}
}

// needed (MY-50: priority covers only what production needs; MY-70: work
// that can run concurrently does; MY-26 and #2660: only as many move as the
// room needs): every stop made for a demand, a release, rank reclaim or move,
// is on a machine the demand can run on and claims room on, and none is
// redundant. A machine's stops serve the jobs whose wait is a claim there
// ("starting soon" on it) together, in whatever order equal ranks take the
// room. With every other waiting job held back, the work already stopping
// there releases first and what Place starts in it stays (a first run is
// charged all the room it finds); then this plan's stops there release, and
// Place starts more of those claimants. A stop is redundant when leaving
// it running preserves the starts in both turns: the next pass's order,
// and the claimants' turn if an equal-ranked waiter goes after them. Waiting
// work ranked below every claimant, or claiming room on another machine
// (seed 65), is held back; the rest stays, so its heads keep their room
// (seed 8508: an equal-rank production head). Other machines keep their work, so a claim is never judged
// against room a release elsewhere would free (seed 1138: the machine follows
// MY-18, not a later release's room; seed 8695: equal ranks share the room
// their stops free, whichever demand a stop names).
func (c *checker) needed(p Plan) {
	byMachine := map[string][]Stop{}
	var machines []string
	for _, st := range p.Stops {
		if st.Cause != "priority" && st.Cause != "rank" && st.Cause != "move" {
			continue
		}
		d := c.jobs[st.For]
		if d == nil {
			continue
		}
		if !runsOn(d, c.machines[st.Machine]) {
			c.fail("production", "MY-50", "%s stop of %s on %s, which %s can't run on", st.Cause, st.Job, st.Machine, st.For)
		}
		if w := p.Waiting[st.For]; w.Kind != StartingSoon || w.Machine != st.Machine {
			c.fail("production", "MY-50", "%s stop of %s on %s for %s, which claims no room there (%s)", st.Cause, st.Job, st.Machine, st.For, w)
		}
		if _, seen := byMachine[st.Machine]; !seen {
			machines = append(machines, st.Machine)
		}
		byMachine[st.Machine] = append(byMachine[st.Machine], st)
	}
	stopped := map[string]bool{}
	for _, st := range p.Stops {
		stopped[st.Job] = true
	}
	planned := project(c.s, p.Starts, p.Prepares, nil, nil, c.now, c.now, false, time.Time{}, func(*Job) bool { return false })
	for _, m := range machines {
		claimant := func(j *Job) bool { w, ok := p.Waiting[j.ID]; return ok && w.Kind == StartingSoon && w.Machine == m }
		var claimants []*Job
		for i := range c.s.Jobs {
			if claimant(&c.s.Jobs[i]) {
				claimants = append(claimants, &c.s.Jobs[i])
			}
		}
		held := planned
		held.Jobs = slices.Clone(planned.Jobs)
		for i := range held.Jobs {
			j := &held.Jobs[i]
			below := !slices.ContainsFunc(claimants, func(d *Job) bool { return !c.below(j, d) })
			w, waits := p.Waiting[j.ID]
			elsewhere := waits && w.Kind == StartingSoon && w.Machine != m
			if j.live() == nil && !claimant(j) && (below || elsewhere) {
				j.Paused = true
			}
		}
		starts := c.afterStops(held, m, stopped)
		all := starts("")
		if !slices.ContainsFunc(claimants, func(d *Job) bool { return all[d.ID] }) {
			// No claimant starts here even with every stop released: equal
			// ranks outside the claim take the room first in this order,
			// which no ruling sets and fair share changes between passes
			// (seed 11825). There is no claimant to judge the stops by.
			continue
		}
		var claimStarts func(string) map[string]bool
		var allClaims map[string]bool
		if slices.ContainsFunc(claimants, func(d *Job) bool { return !all[d.ID] }) {
			// Fair share can change the next pass's order among equal ranks.
			// When a claim didn't start, also test what the stops buy in the
			// claimants' turn, keeping every strictly higher waiter (seed 9107).
			withTurn := held
			withTurn.Jobs = slices.Clone(held.Jobs)
			for i := range withTurn.Jobs {
				j := &withTurn.Jobs[i]
				ahead := slices.ContainsFunc(claimants, func(d *Job) bool { return c.below(d, j) })
				if j.live() == nil && !claimant(j) && !ahead {
					j.Paused = true
				}
			}
			claimStarts = c.afterStops(withTurn, m, stopped)
			allClaims = claimStarts("")
			maps.DeleteFunc(allClaims, func(id string, _ bool) bool {
				return !claimant(c.jobs[id])
			})
		}
		for _, keep := range byMachine[m] {
			if !losesStart(all, starts(keep.Job)) && (claimStarts == nil || !losesStart(allClaims, claimStarts(keep.Job))) {
				c.fail("production", "MY-50", "%s stop of %s for %s is redundant: every claimant on %s that starts once it releases starts with it running", keep.Cause, keep.Job, keep.For, m)
			}
		}
	}
}

func losesStart(all, with map[string]bool) bool {
	for id, starts := range all {
		if starts && !with[id] {
			return true
		}
	}
	return false
}

// afterStops installs starts made when existing stops finish before testing
// what else starts when the new stops finish, with an optional victim kept.
func (c *checker) afterStops(held Snapshot, machine string, stopped map[string]bool) func(string) map[string]bool {
	none := func(*Job) bool { return false }
	settled := c.released(held, func(_ *Job, a *Attempt) bool { return a.Machine == machine && a.Stopping })
	first := Place(settled, fixed(c.now))
	settled = project(settled, first.Starts, first.Prepares, nil, nil, c.now, c.now, false, time.Time{}, none)
	return func(running string) map[string]bool {
		out := map[string]bool{}
		next := Place(c.released(settled, func(j *Job, a *Attempt) bool { return a.Machine == machine && j.ID != running && stopped[j.ID] }), fixed(c.now))
		for _, p := range []Plan{first, next} {
			for _, st := range p.Starts {
				out[st.Job] = out[st.Job] || st.Machine == machine
			}
			for _, pr := range p.Prepares {
				out[pr.Job] = out[pr.Job] || pr.Machine == machine
			}
		}
		return out
	}
}

// move is MY-26's move legality: the demand records a hard reason for a
// requirement, and the mover is resumable with a verified checkpoint proven
// on its destination, another available machine.
func (c *checker) move(st Stop, v, d *Job) {
	if d != nil && !slices.ContainsFunc(slices.Collect(maps.Keys(d.Needs.Reasons)), func(k string) bool {
		hard := k == "host" || k == "device" || strings.HasPrefix(k, "backend:") || strings.HasPrefix(k, "os:") || strings.HasPrefix(k, "arch:")
		return hard && strings.TrimSpace(d.Needs.Reasons[k]) != ""
	}) {
		c.fail("production", "MY-26", "move stops %s for %s, which records no hard reason", st.Job, st.For)
	}
	dest := c.machines[st.Destination]
	switch {
	case !v.Resumable || !v.Saved:
		c.fail("production", "MY-26", "move stops %s with no verified checkpoint", st.Job)
	case dest == nil || dest.ID == st.Machine || dest.Gone || dest.Silent || dest.Disabled:
		c.fail("production", "MY-26", "move stops %s with no available destination (%q)", st.Job, st.Destination)
	case !slices.ContainsFunc(v.Resume, func(r string) bool { return strings.HasPrefix(r+"/", dest.OS+"/"+dest.Arch+"/") }):
		c.fail("production", "MY-26", "move stops %s for %s, where its checkpoint isn't proven", st.Job, dest.ID)
	}
}

// progress (MY-56: "pause other projects or move them to other machines when
// [production] needs to run so we don't spend time waiting"): a waiting
// production job H the plan doesn't start must have room on its way. Stops
// release in order: the work stopping now and this plan's other stops, then
// this plan's stops for H, then work whose measured end comes within one
// stop grace (no stop frees room sooner; seed 1048). After each, Place starts what it can, and what it
// starts for work that doesn't rank below H stays. H must start at one of
// those steps, or else releasing every lower-tier attempt on a machine H can
// run on, other than those inside their repeat-stop grace, must still not
// start it.
func (c *checker) progress(p Plan) {
	acted := map[string]bool{}
	for _, st := range p.Starts {
		acted[st.Job] = true
	}
	for _, pr := range p.Prepares {
		acted[pr.Job] = true
	}
	stopFor := map[string]string{}
	for _, st := range p.Stops {
		stopFor[st.Job] = st.For
	}
	tier, step := c.tier, c.step
	none := func(*Job) bool { return false }
	planned := project(c.s, p.Starts, p.Prepares, nil, nil, c.now, c.now, false, time.Time{}, none)
	for i := range c.s.Jobs {
		h := &c.s.Jobs[i]
		if h.Class != "production" || acted[h.ID] || h.live() != nil || h.Paused || h.NeedsYou != "" || h.Upstream != "" {
			continue
		}
		started, s := step(planned, h, func(j *Job, a *Attempt) bool {
			by, stopped := stopFor[j.ID]
			return a.Stopping || stopped && by != h.ID
		})
		if !started {
			started, s = step(s, h, func(j *Job, _ *Attempt) bool { return stopFor[j.ID] == h.ID })
		}
		if !started {
			// Work ending within one stop grace frees room as soon as a stop
			// would (seed 1048).
			started, _ = step(s, h, func(j *Job, a *Attempt) bool {
				end, known := attemptEnd(j, a, c.now)
				return known && !end.After(c.now.Add(stopGrace))
			})
		}
		if started {
			continue
		}
		if started, _ = step(s, h, func(j *Job, a *Attempt) bool {
			protected := j.PreemptionCount >= 2 && !a.Started.IsZero() && c.now.Before(a.Started.Add(stopGrace))
			return tier(j) > tier(h) && !protected && runsOn(h, c.machines[a.Machine])
		}); started {
			c.fail("production", "MY-56", "production %s waits while lower-tier work holds room it could start in, and nothing releasing frees it", h.ID)
		}
	}
}

// step releases the chosen attempts and reports whether h starts, and the
// snapshot with Place's starts for work not below h in place.
func (c *checker) step(s Snapshot, h *Job, gone func(j *Job, a *Attempt) bool) (bool, Snapshot) {
	none := func(*Job) bool { return false }
	s = c.released(s, gone)
	plan := Place(s, fixed(c.now))
	if acts(plan, h.ID) {
		return true, s
	}
	var kept []Start
	for _, st := range plan.Starts {
		if j := c.jobs[st.Job]; j != nil && !c.below(j, h) {
			kept = append(kept, st)
		}
	}
	return false, project(s, kept, nil, nil, nil, c.now, c.now, false, time.Time{}, none)
}

// released is the snapshot with the chosen attempts gone and what they held
// returned.
func (c *checker) released(s Snapshot, gone func(j *Job, a *Attempt) bool) Snapshot {
	none := func(*Job) bool { return false }
	s = project(s, nil, nil, nil, nil, c.now, c.now, false, time.Time{}, none)
	machines := map[string]*Machine{}
	for k := range s.Machines {
		machines[s.Machines[k].ID] = &s.Machines[k]
	}
	s.Jobs = slices.DeleteFunc(s.Jobs, func(j Job) bool {
		a := j.live()
		if a == nil || machines[a.Machine] == nil || !gone(&j, a) {
			return false
		}
		if m := machines[a.Machine]; a.Session == m.Session {
			release(&m.RAM, AttemptKey{j.ID, a.Number})
			for k := range m.Cards {
				if slices.Contains(a.Devices, m.Cards[k].ID) {
					release(&m.Cards[k].Pool, AttemptKey{j.ID, a.Number})
				}
			}
		}
		return true
	})
	return s
}

// runsOn reports whether the machine could ever run the job: its pin and
// targets allow it, and it has a card the job accepts, for accelerator work.
func runsOn(j *Job, m *Machine) bool {
	n := j.Needs
	switch {
	case m == nil || n.Pin.Machine != "" && n.Pin.Machine != m.ID || n.Pin.Target != "" && n.Pin.Target != m.OS+"/"+m.Arch:
		return false
	case len(n.Targets) > 0 && !slices.ContainsFunc(n.Targets, func(t Target) bool { return (t.OS == "" || t.OS == m.OS) && (t.Arch == "" || t.Arch == m.Arch) }):
		return false
	case len(n.Backends) == 0:
		return true
	}
	return slices.ContainsFunc(m.Cards, func(c Card) bool {
		return !c.Off && (n.Pin.Device == "" || n.Pin.Device == c.ID) && (slices.Contains(n.Backends, "any") || slices.Contains(n.Backends, c.Backend))
	})
}

// release returns an attempt's resident footprint to a pool.
func release(pl *Pool, key AttemptKey) {
	u, ok := pl.Usage[key]
	if !ok {
		return
	}
	pl.Free += u.Footprint
	if pl.Reading != nil {
		*pl.Reading += u.Footprint
	}
	delete(pl.Usage, key)
}

// fencing: every stop names its victim's own session and attempt, nothing
// stops on a departed or silent worker, an attempt gets one stop and a
// machine one memory stop per sample, and every start or preparation names
// the machine's current session for a ready job on an available machine.
func (c *checker) fencing(p Plan) {
	stopped := map[AttemptKey]bool{}
	memory := map[string]bool{}
	for _, st := range p.Stops {
		j := c.jobs[st.Job]
		var a *Attempt
		if j != nil {
			a = j.live()
		}
		if a == nil {
			c.fail("fencing", "fence", "stop for %s#%d, which has no live attempt", st.Job, st.Attempt)
			continue
		}
		want := Fence{Revision: c.s.Revision, Machine: a.Machine, Session: a.Session, Job: j.ID, Attempt: a.Number}
		if st.Fence != want || st.Attempt != a.Number || st.Machine != a.Machine {
			c.fail("fencing", "fence", "stop %+v doesn't name %s#%d's own session %q on %s", st.Fence, j.ID, a.Number, a.Session, a.Machine)
		}
		k := AttemptKey{j.ID, a.Number}
		if stopped[k] || a.Stopping {
			c.fail("fencing", "fence", "a second stop for %s#%d", j.ID, a.Number)
		}
		stopped[k] = true
		m := c.machines[a.Machine]
		if m != nil && (m.Gone || m.Silent) {
			c.fail("fencing", "fence", "%s stop of %s on departed or silent %s", st.Cause, j.ID, m.ID)
		}
		if st.Cause == "memory" && m != nil {
			if memory[m.ID] {
				c.fail("fencing", "MY-60", "two memory stops on %s in one plan", m.ID)
			}
			memory[m.ID] = true
			if slices.ContainsFunc(c.live(m.ID), func(a *Attempt) bool { return a.Stopping }) {
				c.fail("fencing", "MY-60", "memory stop on %s while an attempt there is stopping", m.ID)
			}
			pl := &m.RAM
			if card, ok := strings.CutPrefix(st.Pool, "card/"); ok {
				if i := slices.IndexFunc(m.Cards, func(c Card) bool { return c.ID == card }); i >= 0 {
					pl = &m.Cards[i].Pool
				}
			}
			if pl.Stale || !m.LastMemoryStop.IsZero() && !pl.SampledAt.After(m.LastMemoryStop) {
				c.fail("fencing", "MY-60", "memory stop on %s from a stale or already-spent sample", m.ID)
			}
		}
	}
	acted := map[string]bool{}
	check := func(kind, job, machine string, f Fence) {
		m, j := c.machines[machine], c.jobs[job]
		switch {
		case m == nil || j == nil:
			c.fail("fencing", "fence", "%s for unknown %s on %s", kind, job, machine)
			return
		case f != Fence{Revision: c.s.Revision, Machine: machine, Session: m.Session, Job: job}:
			c.fail("fencing", "fence", "%s of %s fenced %+v, not %s's session %q", kind, job, f, machine, m.Session)
		case m.Gone || m.Disabled || m.Silent:
			c.fail("fencing", "fence", "%s of %s on unavailable %s", kind, job, machine)
		case j.live() != nil || j.Paused || j.NeedsYou != "" || j.Upstream != "":
			c.fail("fencing", "fence", "%s of %s, which isn't ready", kind, job)
		case acted[job]:
			c.fail("fencing", "fence", "a second action for %s", job)
		}
		acted[job] = true
	}
	for _, st := range p.Starts {
		check("start", st.Job, st.Machine, st.Fence)
	}
	for _, pr := range p.Prepares {
		check("preparation", pr.Job, pr.Machine, pr.Fence)
	}
}

// determinism: the same facts give the same plan, in any order.
func (c *checker) determinism(p Plan, clock Clock) {
	if again := Place(c.s, clock); !reflect.DeepEqual(again, p) {
		c.fail("determinism", "MY-71", "a second Place of the same snapshot differs")
		return
	}
	r := c.s
	r.Machines = slices.Clone(c.s.Machines)
	slices.Reverse(r.Machines)
	for i := range r.Machines {
		r.Machines[i].Cards = slices.Clone(r.Machines[i].Cards)
		slices.Reverse(r.Machines[i].Cards)
	}
	r.Jobs = slices.Clone(c.s.Jobs)
	slices.Reverse(r.Jobs)
	r.Service = slices.Clone(c.s.Service)
	slices.Reverse(r.Service)
	if again := Place(r, clock); !reflect.DeepEqual(again, p) {
		c.fail("determinism", "MY-71", "the same facts in reverse order give a different plan: %s", planDiff(p, again))
	}
}

// planDiff names what two plans disagree on.
func planDiff(a, b Plan) string {
	var out []string
	if !reflect.DeepEqual(a.Starts, b.Starts) {
		out = append(out, fmt.Sprintf("starts %+v vs %+v", a.Starts, b.Starts))
	}
	if !reflect.DeepEqual(a.Stops, b.Stops) {
		out = append(out, fmt.Sprintf("stops %+v vs %+v", a.Stops, b.Stops))
	}
	if !reflect.DeepEqual(a.Prepares, b.Prepares) {
		out = append(out, fmt.Sprintf("preparations %+v vs %+v", a.Prepares, b.Prepares))
	}
	for id, r := range a.Waiting {
		if b.Waiting[id] != r {
			out = append(out, fmt.Sprintf("%s waits %q vs %q", id, r, b.Waiting[id]))
		}
	}
	return strings.Join(out, "; ")
}

// CheckRank is MY-70 on a set of starts and preparations made from a
// snapshot: "lower ranked tasks do not run before higher ranked ones unless
// concurrent space is available and no other higher ranked tasks are
// remaining". A ready job H waits while the starts include work H outranks.
// That work breaks rank when, without it, H would start now or at the first
// release H can use, and with it H would not by then, among the waiting
// work that outranks it, which starts at each moment as Place starts it and
// runs on from there. A release H can use is a live
// attempt reaching its measured end, or, with no measured end, the finite
// work H waits for (work that ranks at or above it, or ran by the time it
// began waiting) releasing at an unknown moment, with measured ends already
// released and lower-ranked work of unknown duration still running. Each
// start runs from now for its measured duration, or indefinitely. Placement
// at each moment is Place itself:
// admission arithmetic is the memory property's to check, ordering is this
// one's.
func CheckRank(s Snapshot, starts []Start, prepares []Prepare, clock Clock) []Violation {
	now := clock.Now()
	tiers := map[string]int{}
	jobs := map[string]*Job{}
	for i := range s.Jobs {
		j := &s.Jobs[i]
		jobs[j.ID] = j
		tiers[j.ID] = s.Policy.tierIndex(j.Project, j.Class)
	}
	weight := func(j *Job) float64 {
		if w := s.Policy.Projects[j.Project].Weight; w > 0 {
			return w
		}
		return 1
	}
	outranks := func(a, b *Job) bool {
		ta, tb := tiers[a.ID], tiers[b.ID]
		return ta < tb || ta == tb && weight(a) > weight(b)
	}
	acted := map[string]bool{}
	for _, st := range starts {
		acted[st.Job] = true
	}
	for _, pr := range prepares {
		acted[pr.Job] = true
	}
	var out []Violation
	for i := range s.Jobs {
		h := &s.Jobs[i]
		if acted[h.ID] || h.live() != nil || h.Paused || h.NeedsYou != "" || h.Upstream != "" {
			continue
		}
		var keep, below []Start
		for _, st := range starts {
			if j := jobs[st.Job]; j != nil && outranks(h, j) {
				below = append(below, st)
			} else {
				keep = append(keep, st)
			}
		}
		var keepPrep, belowPrep []Prepare
		for _, pr := range prepares {
			if j := jobs[pr.Job]; j != nil && outranks(h, j) {
				belowPrep = append(belowPrep, pr)
			} else {
				keepPrep = append(keepPrep, pr)
			}
		}
		if len(below)+len(belowPrep) == 0 {
			continue
		}
		moments := []time.Time{now}
		for k := range s.Jobs {
			if a := s.Jobs[k].live(); a != nil {
				if end, ok := attemptEnd(&s.Jobs[k], a, now); ok {
					moments = append(moments, end)
				}
			}
		}
		for _, st := range keep {
			if j := jobs[st.Job]; j != nil {
				if d, ok := expectedDuration(j, st.Platform, len(st.Devices)); ok {
					moments = append(moments, now.Add(d))
				}
			}
		}
		// A machine H is cooling down on becomes eligible at a known time.
		for _, until := range h.Needs.AvoidUntil {
			if until.After(now) {
				moments = append(moments, until)
			}
		}
		slices.SortFunc(moments, func(a, b time.Time) int { return a.Compare(b) })
		moments = slices.Compact(moments)
		since := h.waitingSince()
		ahead := func(j *Job) bool { return !outranks(h, j) }
		// At a later moment H competes with what outranks it. Its waiting
		// equal ranks are set aside: fair share and age may reorder them first.
		later := s
		later.Jobs = slices.DeleteFunc(slices.Clone(s.Jobs), func(j Job) bool {
			return j.ID != h.ID && !acted[j.ID] && j.live() == nil && !outranks(h, &j) && !outranks(&j, h)
		})
		at := func(t time.Time, eventual bool) Snapshot {
			if t.Equal(now) && !eventual {
				return s
			}
			return later
		}
		// The moments run in order, and what Place starts at one for work
		// that outranks H runs on from then (seed 11436: work starting when
		// an earlier holder ends still holds that machine later). first is
		// H's first start, with or without the starts below it, up to until
		// when that is set.
		first := func(b []Start, bp []Prepare, until time.Time) (time.Time, bool) {
			type begun struct {
				st Start
				at time.Time
			}
			var carried []begun
			// carry runs what started at earlier moments: done once its
			// measured run has passed by t, or at the unknown moment (never)
			// when it has one; running otherwise.
			carry := func(snap Snapshot, t time.Time) Snapshot {
				for _, c := range carried {
					k := slices.IndexFunc(snap.Jobs, func(j Job) bool { return j.ID == c.st.Job })
					m := slices.IndexFunc(snap.Machines, func(m Machine) bool { return m.ID == c.st.Machine })
					if k < 0 || m < 0 {
						continue
					}
					j := &snap.Jobs[k]
					if d, ok := expectedDuration(j, c.st.Platform, len(c.st.Devices)); ok && (t.Equal(never) || !c.at.Add(d).After(t)) {
						snap.Jobs = slices.Delete(snap.Jobs, k, k+1)
						continue
					}
					j.Attempts = append(slices.Clone(j.Attempts), Attempt{Number: len(j.Attempts) + 1, Machine: c.st.Machine, Session: snap.Machines[m].Session,
						Platform: c.st.Platform, Devices: c.st.Devices, Cores: c.st.Cores, RAM: c.st.RAM, Card: c.st.Card, Measured: c.st.Measured,
						Offered: c.at, Started: c.at, Live: true})
				}
				return snap
			}
			for _, t := range moments {
				if !until.IsZero() && t.After(until) {
					return time.Time{}, false
				}
				snap := carry(project(at(t, false), keep, keepPrep, b, bp, now, t, false, since, ahead), t)
				plan := Place(snap, fixed(t))
				if acts(plan, h.ID) {
					return t, false
				}
				for _, st := range plan.Starts {
					if j := jobs[st.Job]; j != nil && outranks(j, h) {
						carried = append(carried, begun{st, t})
					}
				}
			}
			if acts(Place(carry(project(later, keep, keepPrep, b, bp, now, now, true, since, ahead), never), fixed(now)), h.ID) {
				return now, true
			}
			return time.Time{}, false
		}
		found, eventual := first(nil, nil, time.Time{})
		if found.IsZero() {
			continue
		}
		until := found
		if eventual {
			until = time.Time{}
		}
		if t, _ := first(below, belowPrep, until); !t.IsZero() {
			continue
		}
		var names []string
		for _, st := range below {
			names = append(names, st.Job+" on "+st.Machine)
		}
		for _, pr := range belowPrep {
			names = append(names, "preparing "+pr.Job+" on "+pr.Machine)
		}
		when := "now"
		switch {
		case eventual:
			when = "when the work it waits for releases"
		case found.After(now):
			when = "at " + found.Sub(now).String()
		}
		out = append(out, Violation{"rank", "MY-70", fmt.Sprintf("%s (tier %d, weight %g) would start %s, but lower-ranked %v delay it",
			h.ID, tiers[h.ID], weight(h), when, names)})
	}
	return out
}

// acts reports whether the plan starts or prepares the job.
func acts(p Plan, job string) bool {
	return slices.ContainsFunc(p.Starts, func(s Start) bool { return s.Job == job }) ||
		slices.ContainsFunc(p.Prepares, func(pr Prepare) bool { return pr.Job == job })
}

// attemptEnd is a live attempt's measured end, when it is still ahead.
func attemptEnd(j *Job, a *Attempt, now time.Time) (time.Time, bool) {
	took, ok := expectedDuration(j, a.Platform, len(a.Devices))
	if !ok || a.Started.IsZero() || !a.Started.Add(took).After(now) {
		return time.Time{}, false
	}
	return a.Started.Add(took), true
}

// project is the snapshot at moment t for the rank check. Attempts whose
// measured end has come release what they hold. The starts run
// as attempts begun now and leave once their measured duration has passed,
// and the preparations hold their build turn. An eventual projection is the
// unknown moment the work H waits for releases: every attempt that ranks at
// or above H, began by since, has a measured end or is stopping has
// released, as have finite starts and preparations ahead of H. Unbounded
// starts, and starts behind H without a measured end, still hold their room.
func project(s Snapshot, ahead []Start, aheadPrep []Prepare, behind []Start, behindPrep []Prepare, now, t time.Time, eventual bool,
	since time.Time, waitedFor func(*Job) bool) Snapshot {
	out := s
	out.Machines = slices.Clone(s.Machines)
	machines := map[string]*Machine{}
	for i := range out.Machines {
		m := &out.Machines[i]
		m.RAM.Usage = maps.Clone(m.RAM.Usage)
		m.RAM.Reading = clonePtr(m.RAM.Reading)
		m.Cards = slices.Clone(m.Cards)
		for k := range m.Cards {
			m.Cards[k].Usage = maps.Clone(m.Cards[k].Usage)
			m.Cards[k].Reading = clonePtr(m.Cards[k].Reading)
		}
		m.Preparing = slices.Clone(m.Preparing)
		machines[m.ID] = m
	}
	out.Jobs = make([]Job, 0, len(s.Jobs))
	for i := range s.Jobs {
		j := s.Jobs[i]
		a := j.live()
		if a == nil {
			out.Jobs = append(out.Jobs, j)
			continue
		}
		end, known := attemptEnd(&j, a, now)
		start := a.Offered
		if start.IsZero() {
			start = a.Started
		}
		released := known && !end.After(t) || eventual && (known || a.Stopping || !j.Unbounded && (!start.After(since) || waitedFor(&j)))
		if m := machines[a.Machine]; released && m != nil {
			if a.Session == m.Session {
				key := AttemptKey{j.ID, a.Number}
				release(&m.RAM, key)
				for k := range m.Cards {
					if slices.Contains(a.Devices, m.Cards[k].ID) {
						release(&m.Cards[k].Pool, key)
					}
				}
			}
			continue // It finished.
		}
		out.Jobs = append(out.Jobs, j)
	}
	prepares := behindPrep
	if !eventual {
		prepares = slices.Concat(aheadPrep, behindPrep)
	}
	for k, st := range slices.Concat(ahead, behind) {
		i := slices.IndexFunc(out.Jobs, func(j Job) bool { return j.ID == st.Job })
		m := machines[st.Machine]
		if i < 0 || m == nil {
			continue
		}
		j := &out.Jobs[i]
		d, known := expectedDuration(j, st.Platform, len(st.Devices))
		if eventual && k < len(ahead) && !j.Unbounded || known && (eventual || !now.Add(d).After(t)) {
			out.Jobs = slices.Delete(out.Jobs, i, i+1)
			continue
		}
		j.Attempts = append(slices.Clone(j.Attempts), Attempt{Number: len(j.Attempts) + 1, Machine: st.Machine, Session: m.Session,
			Platform: st.Platform, Devices: st.Devices, Cores: st.Cores, RAM: st.RAM, Card: st.Card, Measured: st.Measured,
			Offered: now, Started: now, Live: true})
	}
	for _, pr := range prepares {
		if m := machines[pr.Machine]; m != nil {
			m.Preparing = append(m.Preparing, Preparation{Environment: pr.Environment, Job: pr.Job, Cores: pr.Cores, Device: pr.Device})
		}
	}
	return out
}

func clonePtr(v *float64) *float64 {
	if v == nil {
		return nil
	}
	c := *v
	return &c
}

// Describe summarizes a snapshot and its plan for a failing check.
func Describe(s Snapshot, p Plan, clock Clock) string {
	now := clock.Now()
	short := func(id string) string { return strings.TrimLeft(id, "0") }
	var b strings.Builder
	for _, m := range s.Machines {
		fmt.Fprintf(&b, "  machine %s cores %d slots %d ram free %.3g reading %v cap %.3g allow %.3g measured %t declared %t silent %t gone %t off %t\n",
			m.ID, m.Cores, m.Slots, m.RAM.Free, deref(m.RAM.Reading), m.RAM.Capacity, m.RAM.Allowance, m.RAM.Measured, m.RAM.Declared, m.Silent, m.Gone, m.Disabled)
		for _, c := range m.Cards {
			fmt.Fprintf(&b, "    card %s %s unified %t cap %.3g free %.3g measured %t\n", c.ID, c.Backend, c.Unified, c.Capacity, c.Free, c.Measured)
		}
	}
	for _, j := range s.Jobs {
		w := s.Policy.Projects[j.Project].Weight
		fmt.Fprintf(&b, "  job %s %s/%s w%g needs %+v", short(j.ID), j.Project, j.Class, w, j.Needs)
		if n := len(j.History); n > 0 {
			r := j.History[n-1]
			fmt.Fprintf(&b, " ran %s ram %.3g card %.3g took %s", r.Platform, r.RAM, r.Card, r.Took)
		}
		if a := j.live(); a != nil {
			end, ok := attemptEnd(&j, a, now)
			fmt.Fprintf(&b, " LIVE #%d on %s %v ram %.3g card %.3g started %s end %v(%t) stopping %t", a.Number, a.Machine, a.Devices, a.RAM, a.Card,
				a.Started.Sub(now), end.Sub(now), ok, a.Stopping)
		} else if r, ok := p.Waiting[j.ID]; ok {
			fmt.Fprintf(&b, " WAITS %s/%s since %s", r.Code, r.String(), j.waitingSince().Sub(now))
		}
		b.WriteString("\n")
	}
	for _, st := range p.Starts {
		fmt.Fprintf(&b, "  START %s on %s %v ram %.3g card %.3g\n", short(st.Job), st.Machine, st.Devices, st.RAM, st.Card)
	}
	for _, st := range p.Stops {
		fmt.Fprintf(&b, "  STOP %s %s for %s\n", short(st.Job), st.Cause, short(st.For))
	}
	return b.String()
}

func deref(v *float64) any {
	if v == nil {
		return nil
	}
	return *v
}
