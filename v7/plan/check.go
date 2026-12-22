package plan

import (
	"fmt"
	"maps"
	"reflect"
	"slices"

	"mycelium/v7/contract"
)

// Check verifies a plan against its snapshot and returns every broken
// invariant (spec §2.4, P2 acceptance):
//
//   - every non-running, non-terminal job has one valid reason, and
//     cant_run_anywhere only when every machine rules the job out;
//   - no start overcommits a pool by R1, its cores, or its cards, and a
//     start shares a card with a live attempt or an earlier start only where
//     contract.SharesDevice lets the worker launch it;
//   - replayed in rank order, every start is admissible when its turn comes
//     (room, fences, blocks), and no waiting job could have started then
//     unless it waits for a clearly faster route, its project's limit or a
//     preparable route with fewer host refusals, so
//     no lower-ranked start takes room a higher-ranked job can use (MY-70);
//   - a job with no history starts on the tie order's first route unless
//     a measured service range favors a different placement;
//   - production is never stopped to make room for another job;
//   - the fences are the heads' rooms and the idle slots are listed and
//     classified.
func Check(s contract.Snapshot, pl contract.Plan) []error {
	var errs []error
	fail := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }
	checkRoom(s, pl, fail)
	p := newPass(&s)
	if !slices.Equal(p.out.Ranked, pl.Ranked) {
		fail("ranked order %v, want %v", pl.Ranked, p.out.Ranked)
	}
	for _, jv := range s.Jobs {
		r, ok := pl.Reasons[jv.ID]
		switch {
		case jv.State.Terminal() || jv.State == contract.StateRunning && jv.Running != nil:
		case !ok:
			fail("job %s (%s) has no reason", jv.ID, jv.State)
		default:
			if err := r.Validate(); err != nil {
				fail("job %s: %v", jv.ID, err)
			}
		}
	}
	holders := map[contract.AttemptRef]*holder{}
	for _, m := range p.machines {
		for _, h := range m.holders {
			holders[h.a.Ref] = h
		}
	}
	stopsFor := map[string][]*holder{}
	for _, st := range pl.Stops {
		h := holders[st.Ref]
		if h == nil {
			fail("stop of %v names no running attempt", st.Ref)
			continue
		}
		if st.For != "" && h.a.Class == "production" {
			fail("production attempt %v stopped for %s", st.Ref, st.For)
		}
		if f := p.jobs[st.For]; f != nil {
			if f.rank.tier > h.tier || f.rank.tier == h.tier && st.Cause != contract.StopYield {
				fail("attempt %v interrupted without priority or a route swap for %s", st.Ref, st.For)
			}
			if h.a.Class == "interactive" && h.job != nil && st.Grace < p.grace(h.a, h.job.v) {
				fail("interactive attempt %v lost its stop grace", st.Ref)
			}
		}
		if st.For == "" {
			h.stopping = true
		} else {
			stopsFor[st.For] = append(stopsFor[st.For], h)
		}
	}
	starts := map[string]contract.Start{}
	for _, st := range pl.Starts {
		if _, dup := starts[st.Job]; dup {
			fail("job %s started twice", st.Job)
		}
		starts[st.Job] = st
	}
	fences := map[string][]contract.Fence{}
	for _, f := range pl.Fences {
		fences[f.Head] = append(fences[f.Head], f)
	}
	for _, j := range p.order {
		p.replay(j, pl, starts, stopsFor[j.v.ID], fences[j.v.ID], fail)
	}
	p.out.Reasons = maps.Clone(pl.Reasons)
	want, _ := p.idle(p.advise())
	if !slices.Equal(want, pl.Idle) {
		fail("idle slots %v, want %v", pl.Idle, want)
	}
	return errs
}

func (p *pass) replay(j *job, pl contract.Plan, starts map[string]contract.Start, stops []*holder, fences []contract.Fence, fail func(string, ...any)) {
	id := j.v.ID
	for _, h := range stops {
		h.stopping = true
	}
	st, started := starts[id]
	if j.v.Reason != nil || !j.v.Ready {
		if started {
			fail("job %s started though it is not ready", id)
		}
		return
	}
	routes := p.routes(j)
	rsn := pl.Reasons[id]
	if _, all := ruledEverywhere(routes); all != (rsn.Code == contract.ReasonCantRunAnywhere) && !started {
		fail("job %s: cant_run_anywhere is %v but every machine ruling it out is %v", id, rsn.Code == contract.ReasonCantRunAnywhere, all)
	}
	routes = preferIsolatedRoutes(routes)
	open := gateShared(routes)
	if started {
		var r *route
		for _, x := range open {
			if x.m.v.ID == st.Machine && x.vi == st.Variant && slices.Equal(x.devices, st.Devices) {
				r = x
			}
		}
		if r == nil || !r.startable() {
			fail("start of %s on %s is not admissible at its rank", id, st.Machine)
			return
		}
		if !slices.Equal(r.devices, st.Devices) || st.Whole != r.wholeDev || st.Backfill != r.backfill {
			fail("start of %s uses devices %v (whole %t, backfill %t), want %v (whole %t, backfill %t)", id, st.Devices, st.Whole, st.Backfill, r.devices, r.wholeDev, r.backfill)
		}
		for pool, bytes := range r.need(r.devices) {
			if st.Expected[pool] != uint64(bytes) {
				fail("start of %s charges %d on %s, want %d", id, st.Expected[pool], pool, bytes)
			}
		}
		if noHistory(open) {
			var first *route
			for _, x := range open {
				if x.startable() && (first == nil || p.tie(x, first) < 0) {
					first = x
				}
			}
			if j.v.Replica && j.v.PlacementCost != nil {
				now := slices.DeleteFunc(slices.Clone(open), func(x *route) bool { return !x.startable() })
				if best, _ := p.best(now); best != r {
					fail("replica %s starts on %s %v, want %s %v after service costs", id, r.m.v.ID, r.devices, best.m.v.ID, best.devices)
				}
			} else if first != r {
				fail("job %s has no history but starts on %s/%d, not the tie order's %s/%d", id, r.m.v.ID, r.vi, first.m.v.ID, first.vi)
			}
		}
		if !slices.Equal(st.AfterOpenings, p.precedingOpenings()) {
			fail("start of %s lost its protected heads", id)
		}
		if st.AfterPrewarm != r.m.preparationKey {
			fail("start of %s lost its preparation order", id)
		}
		p.take(r, st.Devices)
		return
	}
	if m := p.byID[pl.Environments[id].Machine]; m != nil && slices.Contains(pl.PrewarmJobs[m.v.ID], id) {
		if !m.preparationHeld && m.setupFree <= 0 {
			fail("prewarm on %s overcommits setup permits", m.v.ID)
		}
		if recipe := pl.Prewarm[m.v.ID]; recipe != nil {
			for _, r := range routes {
				if r.m == m && r.missing != nil && r.missing.Key == recipe.Key {
					if deficit := p.admitPreparation(m, recipe.Key, r.preparationDisk(), true); deficit != "" {
						fail("prewarm on %s failed admission: %s", m.v.ID, deficit)
					}
					break
				}
			}
		} else {
			fail("prewarm on %s has no recipe", m.v.ID)
		}
	}
	if rsn.Code != contract.ReasonFasterElsewhere && rsn.Code != contract.ReasonProjectLimit {
		prep := pl.Environments[id]
		offer := pl.Prewarm[prep.Machine]
		var preparing []*route
		for _, r := range routes {
			if r.m.v.ID != prep.Machine || r.missing == nil || !p.canPrepare(r) {
				continue
			}
			key := r.missing.Key
			if r.m.v.Environments[key].State == contract.EnvironmentBuilding ||
				offer != nil && offer.Key == key && slices.Contains(pl.PrewarmJobs[prep.Machine], id) {
				preparing = append(preparing, r)
			}
		}
		for _, r := range open {
			if r.startable() && !slices.ContainsFunc(preparing, func(candidate *route) bool {
				return j.v.Refused[r.m.v.ID] > j.v.Refused[prep.Machine] || p.fasterPreparation(candidate, r)
			}) {
				fail("job %s waits as %s though it could start on %s", id, rsn.Code, r.m.v.ID)
				break
			}
		}
	}
	if o := pl.Openings[id]; o != nil {
		if !p.saveOpening(j, open) || !reflect.DeepEqual(o, p.out.Openings[id]) ||
			!slices.Equal(fences, outFences(p.byID[o.Machine], p.claims[len(p.claims)-1])) {
			fail("invalid protected opening for %s", id)
		}
		return
	}
	if len(fences) > 0 {
		p.refence(j, open, rsn, fences, fail)
	}
}

// refence rebuilds a head's fence from its route so later starts in the
// replay meet the same room the planner kept.
func (p *pass) refence(j *job, open []*route, rsn contract.Reason, want []contract.Fence, fail func(string, ...any)) {
	m := p.byID[want[0].Machine]
	for _, r := range open {
		if m == nil || r.m != m {
			continue
		}
		until, known, g := r.start, r.known, p.releasedBy(r, r.start)
		if rsn.Code == contract.ReasonReleasing {
			g = (*holder).releasing
			r.devices, _ = m.fit(r, g)
			until, known = want[0].Until, false
		}
		f := m.fenceFor(r, until, known, g)
		if slices.Equal(outFences(m, f), want) {
			p.installFence(f)
			return
		}
	}
	fail("fence of %s on %s matches none of its routes", j.v.ID, want[0].Machine)
}

func noHistory(rs []*route) bool {
	for _, r := range rs {
		if r.j.v.Refused[r.m.v.ID] != 0 || r.est.Duration != contract.Unknown || r.est.Success != 1 || r.est.Setup != 0 && r.est.Setup != contract.Unknown {
			return false
		}
	}
	return true
}

// checkRoom replays every start on fresh room with plain arithmetic: R1 on
// every pool, cores, and real live cards on an open machine.
func checkRoom(s contract.Snapshot, pl contract.Plan, fail func(string, ...any)) {
	p := newPass(&s)
	started := map[string][]contract.Start{}
	for _, st := range pl.Starts {
		m := p.byID[st.Machine]
		if m == nil {
			fail("start of %s on unknown machine %s", st.Job, st.Machine)
			continue
		}
		if m.block != nil {
			fail("start of %s on %s, which is withheld (%s)", st.Job, st.Machine, m.block.Code)
		}
		if _, ok := st.Expected["ram"]; !ok {
			fail("start of %s reserves no RAM", st.Job)
		}
		for name, e := range st.Expected {
			pool := m.pools[name]
			if pool == nil {
				fail("start of %s reserves unknown pool %s on %s", st.Job, name, st.Machine)
				continue
			}
			if st.Whole && slices.Contains(st.Devices, name) {
				if int64(e) != pool.ceil {
					fail("start of %s reserves %d on whole card %s of capacity %d", st.Job, e, name, pool.ceil)
				}
			} else if pool.slack < int64(e) {
				fail("start of %s overcommits %s on %s: E %d over S %d", st.Job, name, st.Machine, e, pool.slack)
			}
			pool.slack -= int64(e)
		}
		if m.cpu -= st.Cores; m.cpu < -1e-9 {
			fail("start of %s overcommits cores on %s", st.Job, st.Machine)
		}
		if j := p.jobs[st.Job]; j != nil && st.Variant >= 0 && st.Variant < len(j.v.Variants) &&
			m.usesDarwinJobSlot(j, &j.v.Variants[st.Variant]) {
			m.jobSlots--
			if m.jobSlots < 0 {
				fail("start of %s overcommits plain macOS job accounts on %s", st.Job, st.Machine)
			}
		}
		for _, id := range st.Devices {
			if !slices.ContainsFunc(m.devices, func(d *device) bool { return d.d.ID == id && d.off == "" }) {
				fail("start of %s uses card %s, not a live card of %s", st.Job, id, st.Machine)
			}
			for _, h := range m.holders {
				if slices.Contains(h.devices, id) && !contract.SharesDevice(h.wholeDev, st.Whole) {
					fail("start of %s shares card %s on %s with %v, which the worker refuses", st.Job, id, st.Machine, h.a.Ref)
				}
			}
			for _, o := range started[st.Machine] {
				if slices.Contains(o.Devices, id) && !contract.SharesDevice(o.Whole, st.Whole) {
					fail("start of %s shares card %s on %s with the start of %s, which the worker refuses", st.Job, id, st.Machine, o.Job)
				}
			}
		}
		started[st.Machine] = append(started[st.Machine], st)
	}
}
