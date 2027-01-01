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
	timed    bool
	machines []*simMachine
	items    []*simItem
	plan     contract.Plan
	stops    int
	now      time.Time
	open     time.Time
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
	last  contract.MachineView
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
	room, roomy         time.Duration // how long a machine has had room for it as the first in line, now and at most
}

func (it *simItem) tier() int { return contract.BuildTier(false, it.class, it.priority) }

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
			for i, m := range s.machines {
				if away, _ := m.during(m.away); !away {
					m.offer(v, v.Machines[i])
				}
			}
			for _, stop := range s.plan.Stops { // it starts over later
				it := s.item(stop.Ref.Job)
				it.cuts++
				it.on.jobsChange()
				it.begun, it.on = time.Time{}, nil
			}
			for _, start := range s.plan.Starts {
				if it := s.item(start.Job); !it.build && it.begun.IsZero() {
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
				it.ended, over = s.now, tr.done
			case cut && tr.cut.IsZero():
				tr.cut, it.stops, s.stops = s.now, it.stops+1, s.stops+1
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
			used += it.ram
		}
	}
	free := m.ram + m.reserve + uint64(tick)*2654435761%7*8 // it wanders
	if used == 0 && builds > free {
		t.Fatalf("the builds took %d of %d MiB", builds, free)
	}
	_, others := m.during(m.others)
	free -= min(free, used+builds)
	free -= min(free, others)
	m.h.prober.set(func(c *contract.Sample) {
		c.FreeCPUs = 10
		c.Pools = []contract.Pool{{Name: "ram", CapacityBytes: (m.ram + m.reserve) << 20, FreeBytes: free << 20, ReserveBytes: m.reserve << 20}}
	})
	w.observe(m.h.ctx, tick%5 == 0)
	return free + builds - min(free+builds, m.reserve)
}

// offer has the worker begin a build of the plan, as the queue does.
func (m *simMachine) offer(v contract.Snapshot, mv contract.MachineView) {
	admits := pour.New().(interface {
		Delivery(time.Time, contract.Policy, contract.MachineView, []contract.JobView) contract.Delivery
	}).Delivery(v.Now, contract.Policy{}, mv, v.Jobs)
	w := m.h.w
	for _, b := range m.sim.plan.Builds[m.id] {
		key := b.Recipe.Key
		if r := mv.Environments[key]; mv.BuildRAM == 0 && b.Lead != "" && r.State != contract.EnvironmentBuilding && !r.WaitingToRetry(v.Now, mv.Sample) && admits.AdmitPreparation(nil, key, 0, "") {
			w.applyPreparation(contract.CheckinReply{Recipe: b.Recipe, PrepareKey: key, PrepareID: fmt.Sprint(key, v.Now.UnixNano()), PrepareDiskWeight: b.DiskWeight})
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
				Environments: c.Environments, BuildRAM: c.BuildRAM, Sample: c.Sample,
				Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "arm64", Platforms: []string{"cpu", "cuda"}, MemoryLayout: "discrete"},
					LogicalCPUs: 10, RAMBytes: (m.ram + m.reserve) << 20, Chassis: "server", Fingerprint: "fp", Devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 2000 * gb}}}}
			mv.Sample.Pools = append(slices.Clone(mv.Sample.Pools), contract.Pool{Name: "cuda:0", CapacityBytes: 2000 * gb, FreeBytes: 2000 * gb})
			mv.Sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, TotalBytes: 900 * gb, FreeBytes: 900 * gb, RoomBytes: 900 * gb, LentBytes: 900 * gb}}
			mv.Sample.Attempts = nil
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
		} else if it.on != nil {
			ram, ref := map[string]uint64{"ram": it.ram << 20}, contract.AttemptRef{Job: it.id, Attempt: it.cuts + 1}
			j.State, j.Running = contract.StateRunning, &contract.RunningAttempt{Ref: ref, Machine: it.on.id, Class: it.class, StartedAt: it.begun, Cores: 1, Threads: 1, Expected: ram}
			mv := &v.Machines[slices.Index(s.machines, it.on)]
			mv.Running = append(mv.Running, *j.Running)
			mv.Sample.Attempts = append(mv.Sample.Attempts, contract.AttemptReading{Ref: ref, Footprint: ram, HighWater: ram, Cores: 1, Clean: true, CPUSeconds: s.now.Sub(it.begun).Seconds()})
		}
		j.Variants, j.Estimates = []contract.Variant{x}, map[contract.RouteKey]contract.Estimate{}
		for _, m := range s.machines {
			e := contract.Estimate{SaveTime: contract.Unknown, Success: 1, Cores: 1, PeakHost: x.FirstRunHost, PeakCard: x.FirstRunDevice, HostSource: contract.MemoryDeclared, CardSource: contract.MemoryDeclared}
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

func TestGrowingBuildsYieldForProduction(t *testing.T) {
	const second = time.Second
	const mib = 1 << 20
	builds := simBuilds(2, "experiment", "normal", 7680, 6*second, 0, second)
	production := &simItem{id: "production", class: "production", ram: 2048, at: 4 * second, takes: second}
	m := &simMachine{id: "a", ram: 12288, reserve: 4096, reads: 1,
		others: []simUse{{4 * second, 7 * second, 3600}}}
	s := &ramSim{items: append(builds, production), machines: []*simMachine{m}}
	s.run(t, production.at, []*simItem{production})
	w := m.h.w
	c := w.checkin()
	free := c.Sample.Pools[0].FreeBytes / mib
	if len(contract.ActiveBuilds(c.Environments)) != 2 || free <= m.reserve {
		t.Fatalf("need two growing builds above reserve: %d MiB free", free)
	}
	w.mu.Lock()
	newer := w.preparations[builds[1].id]
	w.mu.Unlock()

	// Both installers were allowed to start. Once they have taken the
	// physical reserve, an installer must give back RAM.
	s.run(t, 4*contract.MemoryPeriod, []*simItem{production})
	free = w.checkin().Sample.Pools[0].FreeBytes / mib
	w.mu.Lock()
	stop := newer.stopEvidence
	w.mu.Unlock()
	if !strings.HasPrefix(stop, "reason=ram ") || free > m.reserve {
		t.Fatalf("builds did not yield: %d MiB free, %s", free, stop)
	}

	if !s.run(t, 5*second, []*simItem{production}) {
		t.Fatal("production did not finish after the installer gave back RAM")
	}
	wait := production.begun.Sub(s.open) - production.at
	t.Logf("production started after %s, after installer yield at %d MiB free", wait, free)
	if wait <= 0 || wait > 2*second || production.cuts != 0 {
		t.Fatalf("production waited %s and was stopped %d times", wait, production.cuts)
	}
}

func TestBuildsBesideUnusedOrdinaryGrants(t *testing.T) {
	const second = time.Second
	const gib = 1024 // the simulator measures RAM in MiB
	for _, tc := range []struct {
		name         string
		jobs, builds int
		grant        uint64 // total unused grant in MiB
		jump         uint64 // additional RAM used between consecutive samples
		wantStops    int
	}{
		{name: "zero booked room", jobs: 8, builds: 1, grant: 40 * gib},
		{name: "fall through booked room", jobs: 21, builds: 2, grant: 32*gib + gib/2},
		{name: "fast physical fall", jobs: 12, builds: 2, grant: 24 * gib, jump: 8 * gib, wantStops: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builds := simBuilds(tc.builds, "experiment", "normal", 4*gib, 6*second, 0, second)
			for _, b := range builds {
				b.takes = 12 * second
			}
			m := &simMachine{id: "a", ram: 60 * gib, reserve: 4 * gib, reads: 1,
				others: []simUse{{0, time.Minute, 22 * gib}, {4 * second, 5 * second, tc.jump}}}
			s := &ramSim{items: builds, machines: []*simMachine{m}}
			s.run(t, 4*second, builds)
			w := m.h.w
			if got := len(contract.ActiveBuilds(w.checkin().Environments)); got != tc.builds {
				t.Fatalf("began %d installers before the grant change, want %d", got, tc.builds)
			}
			// Add the queue's newly held grants without growing physical
			// use. The installers alone account for the sustained decline.
			var readings []contract.AttemptReading
			w.mu.Lock()
			for i := range tc.jobs {
				ref := contract.AttemptRef{Job: fmt.Sprintf("held-%d", i), Attempt: 1}
				expected := map[string]uint64{"ram": (tc.grant << 20) / uint64(tc.jobs)}
				w.attempts[ref] = &attempt{ref: ref, phase: contract.PhaseRunning,
					launch: contract.Launch{Class: "experiment", Expected: expected}}
				readings = append(readings, contract.AttemptReading{Ref: ref, Footprint: map[string]uint64{"ram": 0}})
			}
			w.mu.Unlock()
			m.h.prober.set(func(sample *contract.Sample) { sample.Attempts = readings })
			s.run(t, second, builds)
			w.mu.Lock()
			for _, reading := range readings {
				delete(w.attempts, reading.Ref)
			}
			w.mu.Unlock()
			m.h.prober.set(func(sample *contract.Sample) { sample.Attempts = nil })
			done := s.run(t, 30*second, builds)
			for _, b := range builds {
				if !b.ended.IsZero() {
					t.Logf("%s finished at %s", b.id, b.ended.Sub(s.open))
				}
			}
			t.Logf("finished=%t stops=%d", done, s.stops)
			if !done || s.stops != tc.wantStops {
				t.Fatalf("finished=%t stops=%d, want all builds and %d stops", done, s.stops, tc.wantStops)
			}
		})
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
