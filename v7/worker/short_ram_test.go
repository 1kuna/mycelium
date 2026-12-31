package worker

import (
	"cmp"
	"context"
	"fmt"
	mrand "math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
)

// ramSim is some machines with the real worker, and the real planner. Their
// builds and jobs only take time and RAM.
type ramSim struct {
	timed       bool
	busy        bool
	buildRAM    uint64 // measured target supplied to the planner, in bytes
	machines    []*simMachine
	items       []*simItem
	plan        contract.Plan
	stops       int
	ramStops    int
	now         time.Time
	open        time.Time
	preparing   time.Duration
	jobWasted   time.Duration
	buildWasted time.Duration
	held        map[string]bool
}

type simMachine struct {
	fakeEnvs
	id           string
	ram, reserve uint64   // MiB: for work, and kept back
	reads        float64  // how much of a build's RAM its reading shows
	others       []simUse // RAM that other programs take
	away         []simUse // when it can't be reached

	sim   *ramSim
	h     *harness
	mu    sync.Mutex
	began chan struct{} // a build is under way
	trees map[string]*simTree
	ready []string
	last  contract.MachineView
	live  map[string]*attempt
}

type simUse struct {
	from, to time.Duration
	ram      uint64 // MiB
}

type simItem struct {
	id, class, priority string
	build, service      bool
	unknown             bool // how long it takes
	at, takes, grows    time.Duration
	ram                 uint64      // MiB
	stops, cuts         int         // of its builds, and of its job
	on                  *simMachine // of a job
	begun, ended        time.Time
	built               time.Time
	room, roomy         time.Duration // how long a machine has had room for it as the first in line, now and at most
}

func (it *simItem) tier() int { return contract.BuildTier(false, it.class, it.priority) }

func (it *simItem) jobRAM() uint64 {
	if it.build {
		return 32
	}
	return it.ram
}

func (it *simItem) footprint(now time.Time) uint64 {
	if it.grows == 0 {
		return it.jobRAM()
	}
	age := max(0, now.Sub(it.begun))
	ram := it.jobRAM()
	return min(ram, ram/16+uint64(float64(ram)*float64(age)/float64(it.grows)))
}

type simTree struct {
	contract.Process
	m          *simMachine
	held       uint64 // MiB
	began, cut time.Time
	done, gone chan struct{}
}

func (tr *simTree) Reading() (contract.AttemptReading, error) {
	tr.m.mu.Lock()
	defer tr.m.mu.Unlock()
	return contract.AttemptReading{Footprint: map[string]uint64{"ram": uint64(float64(tr.held<<20) * tr.m.reads)}}, nil
}

func (s *ramSim) item(id string) *simItem {
	return s.items[slices.IndexFunc(s.items, func(it *simItem) bool { return it.id == id })]
}

func (m *simMachine) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	tr := &simTree{m: m, began: m.sim.now, done: make(chan struct{}), gone: make(chan struct{})}
	var spec contract.ProcessSpec
	defer req.PrepareStep(&spec)()
	spec.Observe(tr)
	req.BuildRunning(true)
	defer req.BuildRunning(false)
	m.mu.Lock()
	m.trees[req.Recipe.Key] = tr
	m.mu.Unlock()
	m.began <- struct{}{}
	select {
	case <-tr.done:
		return contract.Activation{Key: req.Recipe.Key, Build: time.Minute}, nil
	case <-ctx.Done():
		<-tr.gone
		return contract.Activation{}, ctx.Err()
	}
}

// jobsChange tells the worker that a job's processes began or ended.
func (m *simMachine) jobsChange() {
	m.h.w.mu.Lock()
	m.h.w.probeGeneration++
	m.h.w.mu.Unlock()
}

func (m *simMachine) during(uses []simUse) (is bool, ram uint64) {
	for _, u := range uses {
		if age := m.sim.now.Sub(m.sim.open); age >= u.from && age < u.to {
			is, ram = true, ram+u.ram
		}
	}
	return is, ram
}

// run goes on until every one of these has ended, or says after limit that they
// have not.
func (s *ramSim) run(t *testing.T, limit time.Duration, these []*simItem) bool {
	if s.open.IsZero() {
		for _, m := range s.machines {
			m.sim, m.h, m.began, m.trees = s, newHarness(t), make(chan struct{}), map[string]*simTree{}
			m.h.w.cfg.Envs, m.h.w.cfg.Node.SetupPermits = m, 10
			m.live = map[string]*attempt{}
			t.Cleanup(func() {
				for _, tr := range m.trees {
					close(tr.gone)
				}
				m.h.w.stopPreparations()
			})
		}
		s.open = s.machines[0].h.clock.Now()
		s.now = s.open
	}
	for end, tick := s.now.Add(limit), 0; s.now.Before(end); tick++ {
		if !slices.ContainsFunc(these, func(it *simItem) bool { return it.ended.IsZero() }) {
			return true
		}
		var most uint64
		for _, m := range s.machines {
			room := m.step(t, tick)
			if away, _ := m.during(m.away); !away {
				most = max(most, room)
			}
		}
		var first *simItem
		for _, it := range s.items {
			if !it.build || !it.ended.IsZero() || s.open.Add(it.at).After(s.now) || most <= it.ram+64 {
				it.room = 0
			} else if first == nil || cmp.Or(cmp.Compare(it.tier(), first.tier()), cmp.Compare(it.at, first.at)) < 0 {
				first = it
			}
		}
		if first != nil {
			first.room += contract.MemoryPeriod
			first.roomy = max(first.roomy, first.room)
		}
		if tick%5 == 0 {
			v := s.snapshot()
			s.plan = pour.New().Plan(v)
			if s.busy {
				s.measureWaits(v)
			}
			for i, m := range s.machines {
				if away, _ := m.during(m.away); !away {
					m.offer(v, v.Machines[i])
				}
			}
			for _, stop := range s.plan.Stops { // it starts over later
				it := s.item(stop.Ref.Job)
				s.jobWasted += s.now.Sub(it.begun)
				it.cuts++
				it.on.jobsChange()
				it.begun, it.on = time.Time{}, nil
			}
			for _, start := range s.plan.Starts {
				if it := s.item(start.Job); (!it.build || s.busy && !it.built.IsZero()) && it.begun.IsZero() {
					it.begun, it.on = s.now, s.machines[slices.IndexFunc(s.machines, func(m *simMachine) bool { return m.id == start.Machine })]
					it.on.jobsChange()
				}
			}
		}
		for _, m := range s.machines {
			m.h.clock.Advance(contract.MemoryPeriod)
		}
		s.now = s.machines[0].h.clock.Now()
	}
	return false
}

func (s *ramSim) measureWaits(v contract.Snapshot) {
	for _, it := range s.items {
		why := s.plan.Reasons[it.id]
		if why.Code == contract.ReasonPreparing {
			s.preparing += 5 * contract.MemoryPeriod
		}
		if why.Code == contract.ReasonBehindHigher && strings.HasPrefix(why.Detail, "behind ") {
			key := strings.TrimPrefix(why.Detail, "behind ")
			if slices.ContainsFunc(s.items, func(other *simItem) bool {
				return other.id == key && other.build && other.built.IsZero()
			}) {
				s.held[it.id] = true
			}
		}
	}
	v.Machines = slices.Clone(v.Machines)
	for i := range v.Machines {
		m := &v.Machines[i]
		withoutBuildMemory(m)
		m.Environments, m.Preparing, m.BuildRAM = nil, nil, 0
	}
	v.Jobs = slices.DeleteFunc(slices.Clone(v.Jobs), func(j contract.JobView) bool {
		it := s.item(j.ID)
		return it.build && it.built.IsZero()
	})
	for _, start := range pour.New().Plan(v).Starts {
		if !slices.ContainsFunc(s.plan.Starts, func(other contract.Start) bool { return other.Job == start.Job }) {
			s.held[start.Job] = true
		}
	}
}

func withoutBuildMemory(m *contract.MachineView) { m.BuildMemory = nil }

func applySimBuildStops(m *simMachine, mv contract.MachineView) {
	for key := range m.sim.plan.BuildStops[m.id] {
		m.h.w.applyPreparation(contract.CheckinReply{ReleasePreparations: map[string]string{key: mv.Environments[key].PrepareID}})
	}
}

func admitSimBuild(d contract.Delivery, b *contract.Build) bool {
	return d.AdmitPreparation(nil, b.Recipe.Key, 0, b.RAM, "")
}

func simBuildOffer(b *contract.Build, now time.Time) contract.CheckinReply {
	key := b.Recipe.Key
	return contract.CheckinReply{Recipe: b.Recipe, PrepareKey: key, PrepareID: fmt.Sprint(key, now.UnixNano()), PrepareDiskWeight: b.DiskWeight, PrepareRAM: b.RAM}
}

func simBuildMemory(m *contract.MachineView, reserve bool) {
	m.ReserveBuildRAM = reserve
	if !reserve {
		return
	}
	m.BuildMemory = map[string]contract.BuildMemory{}
	for key, r := range m.Environments {
		if r.State == contract.EnvironmentBuilding && r.ReservedRAM > 0 {
			m.BuildMemory[key] = contract.BuildMemory{Cap: r.ReservedRAM, Footprint: r.HeldRAM, Stopping: r.Stopping}
		}
	}
}

func simLearnedBuildRAM(e *contract.Estimate, estimate uint64) { e.BuildRAM = estimate }

func TestBusyBuildDay(t *testing.T) {
	for _, tc := range []struct {
		name       string
		estimate   uint64
		workingMiB uint64
	}{
		{"exact", 700 << 20, 700},
		{"typical", 1 << 30, 700},
		{"cold", 0, 700},
		{"measured_working_set", 188 << 20, 188},
	} {
		t.Run(tc.name, func(t *testing.T) { busyBuildDay(t, tc.estimate, tc.workingMiB) })
	}
}

func busyBuildDay(t *testing.T, estimate, workingMiB uint64) {
	const minute = time.Minute
	var preparing, jobWasted, buildWasted time.Duration
	var stopped, ramStops, held, completed int
	var productionWaits []time.Duration
	finish := map[string][]time.Duration{}
	for i := range 12 {
		// Two hours apart, a busy burst repeats with slightly different
		// production arrivals. The rest of each interval has no new work.
		builds := simBuilds(2, "experiment", "normal", workingMiB, 40*time.Second, 10*time.Second, 5*time.Second)
		items := append(slices.Clone(builds),
			&simItem{id: "service", class: "production", ram: 36 << 10, grows: 6 * minute, takes: 9 * minute},
			&simItem{id: "neighbour-1", class: "test", ram: 3 << 10, grows: 3 * minute, at: 24 * time.Second, takes: 2 * minute},
			&simItem{id: "neighbour-2", class: "test", ram: 2 << 10, grows: 3 * minute, at: 31 * time.Second, takes: 2 * minute},
			&simItem{id: "neighbour-3", class: "test", ram: 4 << 10, grows: 3 * minute, at: 37 * time.Second, takes: 2 * minute},
			&simItem{id: "batch", class: "production", ram: 8 << 10, grows: 90 * time.Second, at: time.Duration(41+i*2) * time.Second, takes: 3 * minute},
			&simItem{id: "follower", class: "experiment", priority: "low", ram: 3 << 10, grows: 75 * time.Second, at: 44 * time.Second, takes: minute},
		)
		s := &ramSim{busy: true, timed: true, buildRAM: estimate, held: map[string]bool{}, items: items,
			machines: []*simMachine{{id: "a", ram: 60 << 10, reserve: 4 << 10, reads: 1,
				others: []simUse{{0, 4 * minute, 13 << 10}, {5 * minute, 8 * minute, 8 << 10}}}}}
		s.run(t, 10*minute, items)
		stopped += s.stops
		ramStops += s.ramStops
		preparing += s.preparing
		jobWasted += s.jobWasted
		buildWasted += s.buildWasted
		held += len(s.held)
		batch := s.item("batch")
		if batch.begun.IsZero() {
			t.Fatal("production failed to start")
		}
		productionWaits = append(productionWaits, batch.begun.Sub(s.open)-batch.at)
		for _, it := range builds {
			if !it.built.IsZero() {
				completed++
			}
		}
		for _, it := range items {
			group := "ordinary"
			switch {
			case it.build:
				group = "requires build"
			case it.class == "production":
				group = "production"
			}
			if it.ended.IsZero() {
				t.Errorf("%s did not finish in the observation window", group)
				continue
			}
			finish[group] = append(finish[group], it.ended.Sub(s.open)-it.at)
		}
	}
	t.Logf("12 bursts across 24 simulated hours: %d/24 builds completed, %d build stops (%d RAM), %s cumulative preparing, %d job instances held by a build, production waits %v",
		completed, stopped, ramStops, preparing, held, productionWaits)
	t.Logf("submission to finish (p50, p90, worst): needs build %s, ordinary %s, production %s; production start %s; installer work discarded %s, job work discarded %s",
		simWaits(finish["requires build"]), simWaits(finish["ordinary"]), simWaits(finish["production"]), simWaits(productionWaits), buildWasted, jobWasted)
	if ramStops != 0 {
		t.Errorf("%d installers stopped for RAM even though job growth fit the physical reserve", ramStops)
	}
}

func simWaits(waits []time.Duration) string {
	if len(waits) == 0 {
		return "no completed jobs"
	}
	slices.Sort(waits)
	return fmt.Sprintf("%v, %v, %v", waits[(len(waits)-1)/2], waits[(9*len(waits)+9)/10-1], waits[len(waits)-1])
}

// step has what ended or was stopped go, and the rest take its RAM. It returns
// what builds could have there.
func (m *simMachine) step(t *testing.T, tick int) uint64 {
	s, w := m.sim, m.h.w
	var used, builds uint64
	for _, it := range s.items {
		if tr := m.trees[it.id]; tr != nil {
			w.mu.Lock()
			p := w.preparations[it.id]
			w.mu.Unlock()
			var over chan struct{}
			switch cut := p.ctx.Err() != nil; {
			case !cut && s.now.Sub(tr.began) >= it.takes:
				it.built, over = s.now, tr.done
				if s.busy {
					m.ready = append(m.ready, it.id)
				} else {
					it.ended = s.now
				}
			case cut && tr.cut.IsZero():
				tr.cut, it.stops, s.stops = s.now, it.stops+1, s.stops+1
				s.buildWasted += tr.cut.Sub(tr.began)
				if strings.HasPrefix(p.stopEvidence, "reason=ram ") {
					s.ramStops++
				}
			case cut && s.now.Sub(tr.cut) >= 600*time.Millisecond:
				over = tr.gone
			}
			if over != nil {
				delete(m.trees, it.id)
				close(over)
				<-p.done
				continue
			}
			if tr.cut.IsZero() {
				m.mu.Lock()
				tr.held = min(it.ram, uint64(float64(it.ram)*s.now.Sub(tr.began).Seconds()/it.grows.Seconds()))
				m.mu.Unlock()
			}
			builds += tr.held
		} else if it.on == m && it.ended.IsZero() {
			if !it.service && s.now.Sub(it.begun) >= it.takes {
				it.ended = s.now
				m.jobsChange()
				continue
			}
			used += it.footprint(s.now)
		}
	}
	free := m.ram + m.reserve + uint64(tick)*2654435761%7*8 // it wanders
	if used == 0 && builds > free {
		t.Fatalf("the builds took %d of %d MiB", builds, free)
	}
	_, others := m.during(m.others)
	free -= min(free, used+builds)
	free -= min(free, others)
	var readings []contract.AttemptReading
	if s.busy {
		w.mu.Lock()
		for _, it := range s.items {
			a := m.live[it.id]
			if it.on != m || !it.ended.IsZero() {
				if a != nil {
					delete(w.attempts, a.ref)
					delete(m.live, it.id)
					a.cancel()
				}
				continue
			}
			if a == nil {
				ref := contract.AttemptRef{Job: it.id, Attempt: it.cuts + 1}
				a = w.newAttempt(contract.Launch{Ref: ref, Class: it.class, Expected: map[string]uint64{"ram": it.jobRAM() << 20}}, record{})
				a.phase = contract.PhaseRunning
				m.live[it.id], w.attempts[ref] = a, a
			}
			readings = append(readings, contract.AttemptReading{Ref: a.ref, Footprint: map[string]uint64{"ram": it.footprint(s.now) << 20}, Clean: true})
		}
		w.mu.Unlock()
	}
	m.h.prober.set(func(c *contract.Sample) {
		c.FreeCPUs = 10
		c.Attempts = readings
		c.Pools = []contract.Pool{{Name: "ram", CapacityBytes: (m.ram + m.reserve) << 20, FreeBytes: free << 20, ReserveBytes: m.reserve << 20}}
	})
	w.observe(m.h.ctx, tick%5 == 0)
	return free + builds - min(free+builds, m.reserve)
}

// offer has the worker begin a build of the plan, as the queue does.
func (m *simMachine) offer(v contract.Snapshot, mv contract.MachineView) {
	applySimBuildStops(m, mv)
	admits := pour.New().(interface {
		Delivery(time.Time, contract.Policy, contract.MachineView, []contract.JobView) contract.Delivery
	}).Delivery(v.Now, contract.Policy{}, mv, v.Jobs)
	w := m.h.w
	for _, b := range m.sim.plan.Builds[m.id] {
		key := b.Recipe.Key
		if r := mv.Environments[key]; mv.BuildRAM == 0 && b.Lead != "" && !slices.Contains(m.ready, key) && r.State != contract.EnvironmentBuilding && !r.WaitingToRetry(v.Now, mv.Sample) && admitSimBuild(admits, b) {
			w.applyPreparation(simBuildOffer(b, v.Now))
			w.mu.Lock()
			began := w.preparations[key] != nil
			w.mu.Unlock()
			if began {
				<-m.began
			}
			return
		}
	}
}

func (s *ramSim) snapshot() contract.Snapshot {
	const gb = uint64(1 << 30)
	v := contract.Snapshot{Now: s.now, Usage: map[string]float64{}, BuildTiers: map[string]int{}}
	for _, m := range s.machines {
		mv := m.last
		if away, _ := m.during(m.away); away && mv.ID != "" {
			mv.Fresh, mv.Silent, mv.Running = false, true, nil
		} else {
			c := m.h.w.checkin()
			mv = contract.MachineView{ID: m.id, Session: m.id, Role: "node", Fresh: true, Lending: true, Allowance: 5 * time.Second, SetupPermits: c.SetupPermits, Prewarm: true,
				Environments: c.Environments, BuildRAM: c.BuildRAM, Sample: c.Sample, Ready: slices.Clone(m.ready),
				Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "arm64", Platforms: []string{"cpu", "cuda"}, MemoryLayout: "discrete"},
					LogicalCPUs: 10, RAMBytes: (m.ram + m.reserve) << 20, Chassis: "server", Fingerprint: "fp", Devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 2000 * gb}}}}
			mv.Sample.Pools = append(slices.Clone(mv.Sample.Pools), contract.Pool{Name: "cuda:0", CapacityBytes: 2000 * gb, FreeBytes: 2000 * gb})
			mv.Sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, TotalBytes: 900 * gb, FreeBytes: 900 * gb, RoomBytes: 900 * gb, LentBytes: 900 * gb}}
			mv.Sample.Attempts = nil
			simBuildMemory(&mv, s.busy)
		}
		v.Machines = append(v.Machines, mv)
	}
	for _, it := range s.items {
		if s.open.Add(it.at).After(s.now) || !it.ended.IsZero() {
			continue
		}
		j := contract.JobView{ID: it.id, Project: "p", Class: it.class, Priority: it.priority, State: contract.StateQueued, Ready: true, Queued: s.open.Add(it.at),
			Work: contract.WorkKey(it.id), MemoryWork: contract.WorkKey(it.id), Opening: s.plan.Openings[it.id], Replica: it.service}
		if s.timed {
			limit := s.open.Add(24 * time.Hour)
			j.GiveUpAt = &limit
		}
		x := contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Arch: "arm64", Platform: "cpu"}, CPUCores: 1, FirstRunHost: it.ram << 20}
		run := cmp.Or(it.takes, 1000*time.Hour)
		if it.build { // for a GPU job, which has it built before a start
			x.Target.Platform, x.Cards, x.FirstRunHost, x.FirstRunDevice, run = "cuda", 1, 32<<20, gb, time.Minute
			x.Environment = &contract.EnvironmentRecipe{Key: it.id, StagingEstimate: gb}
			v.BuildTiers[it.id] = it.tier()
		}
		if it.on != nil {
			ram, ref := map[string]uint64{"ram": it.jobRAM() << 20}, contract.AttemptRef{Job: it.id, Attempt: it.cuts + 1}
			j.State, j.Running = contract.StateRunning, &contract.RunningAttempt{Ref: ref, Machine: it.on.id, Class: it.class, StartedAt: it.begun, Cores: 1, Threads: 1, Expected: ram}
			mv := &v.Machines[slices.Index(s.machines, it.on)]
			mv.Running = append(mv.Running, *j.Running)
			footprint := map[string]uint64{"ram": it.footprint(s.now) << 20}
			mv.Sample.Attempts = append(mv.Sample.Attempts, contract.AttemptReading{Ref: ref, Footprint: footprint, HighWater: footprint, Cores: 1, Clean: true, CPUSeconds: s.now.Sub(it.begun).Seconds()})
		}
		j.Variants, j.Estimates = []contract.Variant{x}, map[contract.RouteKey]contract.Estimate{}
		for _, m := range s.machines {
			e := contract.Estimate{SaveTime: contract.Unknown, Success: 1, Cores: 1, PeakHost: x.FirstRunHost, PeakCard: x.FirstRunDevice, HostSource: contract.MemoryDeclared, CardSource: contract.MemoryDeclared}
			if s.busy && it.build {
				simLearnedBuildRAM(&e, s.buildRAM)
			}
			if !it.unknown {
				e.Duration, e.Spread, e.Samples = run, run/20, 20
			}
			j.Estimates[contract.RouteKey{Variant: 0, Machine: m.id}] = e
		}
		v.Jobs = append(v.Jobs, j)
	}
	for i, m := range s.machines {
		m.last = v.Machines[i]
		m.last.Sample.Attempts = slices.Clip(m.last.Sample.Attempts)
	}
	return v
}

// simBuilds are n builds of a minute. One more comes every so often.
func simBuilds(n int, class, priority string, ram uint64, grows, first, every time.Duration) (all []*simItem) {
	for i := range n {
		all = append(all, &simItem{id: fmt.Sprintf("%s-%s-%d-%02d", class, priority, ram, i), class: class, priority: priority, build: true,
			at: first + time.Duration(i)*every, takes: time.Minute, grows: grows, ram: ram})
	}
	return all
}

// Builds that together need more RAM than there is stopped each other over and
// over, and one that ran short waited for good while smaller ones kept coming
// (#4037).
func TestBuildsShortOfRAMGetDone(t *testing.T) {
	const s = time.Second
	large := func(n int) []*simItem { return simBuilds(n, "production", "normal", 2560, 40*s, 0, 0) }
	small := func(n int, ram uint64, first time.Duration) []*simItem {
		return simBuilds(n, "experiment", "low", ram, 40*s, first, 45*s)
	}
	same := func(n int) []*simItem { return simBuilds(n, "experiment", "normal", 1024, 30*s, 0, 0) }
	tooLarge := func(items []*simItem) []*simItem {
		return append(items, simBuilds(1, "production", "normal", 6144, 30*s, 0, 0)...)
	}
	served := simBuilds(1, "production", "normal", 2800, 40*s, 10*s, 0)
	served = append(served, &simItem{id: "service", class: "production", priority: "normal", service: true, ram: 1024})
	for i := range 40 {
		served = append(served, &simItem{id: fmt.Sprint("job-", i), class: "experiment", priority: "low", at: time.Duration(i) * 90 * s, takes: 9 * time.Minute, ram: 700})
	}
	var none []simUse
	taken := []simUse{{38 * s, 48 * s, 1 << 20}}
	long := func(ram uint64) *simItem {
		return &simItem{id: "long", class: "experiment", priority: "low", takes: 3 * time.Hour, ram: ram}
	}
	one := func(ram uint64) []*simItem { return simBuilds(1, "production", "normal", ram, 40*s, 10*s, 0) }
	for _, tc := range []struct {
		name   string
		items  []*simItem
		wait   int // for the first of them
		taken  []simUse
		reads  float64
		stops  int           // at most
		within time.Duration // it takes no longer
		second []simUse      // RAM taken of another machine, if there is one
	}{
		{"eight of 1 GiB", same(8), 8, none, 1, 20, 10 * time.Minute, nil},
		{"two large, small ones keep coming", append(large(2), small(40, 1024, 35*s)...), 2, none, 1, 10, 10 * time.Minute, nil},
		{"others took the RAM, small ones keep coming", append(large(1), small(40, 1024, 0)...), 1, taken, 1, 10, 10 * time.Minute, nil},
		{"others took the RAM, tiny ones keep coming", append(large(1), small(40, 300, 0)...), 1, taken, 1, 10, 10 * time.Minute, nil},
		{"others took the RAM between two check-ins, beside a job of hours", append(one(2600), long(1024)), 1, []simUse{{38*s + 3*s/10, 39 * s, 1 << 20}}, 1, 10, 10 * time.Minute, nil},
		{"beside a job of hours, another machine is full at first", append(one(3584), long(1024)), 1, none, 1, 10, 10 * time.Minute, []simUse{{0, 5 * time.Minute, 1 << 20}}},
		{"beside one too large", tooLarge(same(6)), 6, none, 1, 30, 10 * time.Minute, nil},
		{"beside one too large that reads 99%", tooLarge(same(6)), 6, none, 0.99, 30, 10 * time.Minute, nil},
		{"beside one too large that reads 97%", tooLarge(same(6)), 6, none, 0.97, 30, 10 * time.Minute, nil},
		{"beside one too large that reads 90%", tooLarge(same(6)), 6, none, 0.9, 30, 10 * time.Minute, nil},
		{"behind one too large", tooLarge(small(20, 1024, 0)), 20, none, 1, 10, 25 * time.Minute, nil},
		{"beside a service, jobs keep coming", served, 1, none, 1, 10, 25 * time.Minute, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := &ramSim{items: tc.items, machines: []*simMachine{{id: "a", ram: 4096, reserve: 512, reads: tc.reads, others: tc.taken}}}
			if tc.second != nil {
				m.machines = append(m.machines, &simMachine{id: "b", ram: 4096, reserve: 512, reads: tc.reads, others: tc.second})
			}
			done := m.run(t, tc.within, tc.items[:tc.wait])
			t.Logf("all built: %t, after %s and %d stops", done, m.now.Sub(m.open), m.stops)
			if !done || m.stops > tc.stops {
				t.Fail()
			}
		})
	}
}

func TestOrdinaryBuildBesideProductionService(t *testing.T) {
	items := simBuilds(1, "experiment", "normal", 1024, 30*time.Second, 0, 0)
	service := &simItem{id: "service", class: "production", priority: "normal", service: true, ram: 1024}
	m := &ramSim{items: append(items, service), machines: []*simMachine{{id: "a", ram: 4096, reserve: 512, reads: 1}}}
	if !m.run(t, 65*time.Minute, items) || items[0].ended.Sub(m.open) < time.Hour || m.stops != 0 {
		t.Fatalf("build finished at %s with %d stops", items[0].ended.Sub(m.open), m.stops)
	}
}

// Whatever comes to some machines, whenever other programs there take RAM and
// let it go, and whichever is full or away for a while: a build gets done soon
// once one of them has room for it. One that never fits is given up after a few
// tries, and no RAM stays kept for either.
func TestAnyBuildsShortOfRAM(t *testing.T) {
	for _, seed := range []uint64{20, 29, 41, 43, 57} { // a build waited too long, or ran on and on, by an earlier rule
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			m, never := anyRAMSim(seed)
			var builds []*simItem
			for _, it := range m.items {
				if it.build && !slices.Contains(never, it) {
					builds = append(builds, it)
				}
			}
			m.run(t, 12*time.Hour, builds)
			for _, it := range builds {
				if it.roomy > 20*time.Minute {
					t.Errorf("a machine had room for %s for %s: %s/%s of %d MiB from %s, %d stops, ended %v", it.id, it.roomy, it.class, it.priority, it.ram, it.at, it.stops, it.ended)
				}
			}
			m.endAllBut(never)
			m.run(t, 15*time.Minute, append(never, &simItem{}))
			before := m.stops
			for _, on := range m.machines {
				room := on.ram - 64
				for _, it := range m.items {
					if it.service && it.on == on {
						room -= it.ram
					}
				}
				all := &simItem{id: "all-" + on.id, class: "experiment", priority: "low", at: m.now.Sub(m.open), takes: time.Minute, ram: room}
				m.items = append(m.items, all)
				if !m.run(t, 5*time.Minute, []*simItem{all}) {
					t.Errorf("RAM stays kept on %s: %+v", on.id, on.h.w.checkin().Environments)
				}
			}
			m.run(t, 10*time.Minute, append(never, &simItem{}))
			most := 0
			for _, it := range m.items {
				most = max(most, it.stops)
			}
			t.Logf("%d stops, at most %d of one build, %d after the last tries; %d never fit", m.stops, most, m.stops-before, len(never))
			if m.stops > before || most > 100 {
				t.Error("a build that can't fit is tried on and on")
			}
		})
	}
}

// endAllBut leaves the machines to these and the services.
func (s *ramSim) endAllBut(these []*simItem) {
	for _, m := range s.machines {
		m.others, m.away = nil, nil
	}
	for _, it := range s.items {
		if it.ended.IsZero() && !it.service && !slices.Contains(these, it) {
			it.takes, it.at = 0, 0
			if it.on == nil {
				it.ended = s.now
			}
		}
	}
}

func anyRAMSim(seed uint64) (*ramSim, []*simItem) {
	r := mrand.New(mrand.NewPCG(seed, 4037))
	upTo := func(d time.Duration) time.Duration { return time.Duration(r.Int64N(int64(d))) }
	// The RAM test measures service within 20 minutes even beside permanent
	// production services. Give jobs a time limit so they compete for RAM
	// immediately, including the final probe that uses all free memory.
	s := &ramSim{timed: true}
	var rooms []uint64
	for i := range 1 + r.IntN(3) {
		m := &simMachine{id: string(rune('a' + i)), ram: 2048 + r.Uint64N(14<<10), reserve: 512 + r.Uint64N(2048), reads: 0.9 + 0.18*r.Float64()}
		room := m.ram
		for n := range r.IntN(3) {
			service := &simItem{id: fmt.Sprint("service-", m.id, n), class: "production", priority: "normal", service: true, on: m, ram: 100 + r.Uint64N(m.ram/4)}
			s.items, room = append(s.items, service), room-service.ram
		}
		for at := upTo(20 * time.Minute); at < 12*time.Hour; at += upTo(8*time.Minute) + upTo(time.Minute)*time.Duration(i*20) {
			m.others = append(m.others, simUse{at, at + upTo(time.Minute), r.Uint64N(m.ram + m.reserve)})
		}
		if r.IntN(2) == 0 { // full for a while
			at := upTo(time.Hour)
			m.others = append(m.others, simUse{at, at + upTo(3*time.Hour), m.ram + m.reserve/2})
		}
		if r.IntN(3) == 0 {
			at := upTo(time.Hour)
			m.away = []simUse{{from: at, to: at + upTo(3*time.Hour)}}
		}
		s.machines, rooms = append(s.machines, m), append(rooms, room)
	}
	var never []*simItem
	for i := range 40 {
		it := &simItem{id: fmt.Sprint("item-", i), class: "experiment", priority: []string{"low", "normal"}[r.IntN(2)], build: r.IntN(3) > 0,
			at: upTo(2 * time.Hour), takes: time.Duration(20+r.IntN(200)) * time.Second, ram: 100 + r.Uint64N(rooms[r.IntN(len(rooms))]-200)}
		if r.IntN(4) == 0 {
			it.class = "production"
		}
		it.grows = time.Duration(float64(it.takes) * (0.1 + 0.9*r.Float64()))
		if !it.build {
			it.unknown = r.IntN(4) == 0
			if r.IntN(3) == 0 { // for many hours
				it.takes, it.ram = time.Hour+upTo(9*time.Hour), 100+it.ram/3
			}
		} else if r.IntN(8) == 0 {
			it.ram += slices.Max(rooms)
			never = append(never, it)
		}
		s.items = append(s.items, it)
	}
	return s, never
}
