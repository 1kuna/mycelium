package worker

import (
	"cmp"
	"context"
	"fmt"
	mrand "math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
)

// ramSim is one machine with the real worker and planner. Its builds and jobs
// only take time and RAM.
type ramSim struct {
	fakeEnvs
	ram, reserve uint64   // MiB: for work, and kept back
	reads        float64  // how much of a build's RAM its reading shows
	others       []simUse // RAM that other programs take
	items        []*simItem

	mu    sync.Mutex
	began chan struct{} // a build is under way
	stops int
	now   time.Time
	open  time.Time
}

type simUse struct {
	from, to time.Duration
	ram      uint64 // MiB
}

type simItem struct {
	id, class, priority string
	build, service      bool
	at, takes, grows    time.Duration
	ram                 uint64 // MiB
	stops               int

	begun, ended time.Time
	tree         *simTree // of a build's present try
}

type simTree struct {
	contract.Process
	sim        *ramSim
	held       uint64 // MiB
	began, cut time.Time
	done, gone chan struct{}
}

func (tr *simTree) Reading() (contract.AttemptReading, error) {
	tr.sim.mu.Lock()
	defer tr.sim.mu.Unlock()
	return contract.AttemptReading{Footprint: map[string]uint64{"ram": uint64(float64(tr.held<<20) * tr.sim.reads)}}, nil
}

func (s *ramSim) item(id string) *simItem {
	return s.items[slices.IndexFunc(s.items, func(it *simItem) bool { return it.id == id })]
}

func (s *ramSim) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	tr := &simTree{sim: s, began: s.now, done: make(chan struct{}), gone: make(chan struct{})}
	var spec contract.ProcessSpec
	defer req.PrepareStep(&spec)()
	spec.Observe(tr)
	req.BuildRunning(true)
	defer req.BuildRunning(false)
	s.mu.Lock()
	it := s.item(req.Recipe.Key)
	it.tree = tr
	s.mu.Unlock()
	s.began <- struct{}{}
	select {
	case <-tr.done:
		return contract.Activation{Key: req.Recipe.Key, Build: time.Minute}, nil
	case <-ctx.Done():
		<-tr.gone
		return contract.Activation{}, ctx.Err()
	}
}

// jobsChange tells the worker that a job's processes began or ended.
func (s *ramSim) jobsChange(w *worker) {
	w.mu.Lock()
	w.probeGeneration++
	w.mu.Unlock()
}

// run goes on until every one of these has ended, or says after limit that they
// have not.
func (s *ramSim) run(t *testing.T, h *harness, limit time.Duration, these []*simItem) bool {
	w, pl := h.w, contract.Plan{}
	if s.began == nil {
		s.began, s.open = make(chan struct{}), h.clock.Now()
		w.cfg.Envs, w.cfg.Node.SetupPermits = s, 10
		t.Cleanup(func() {
			for _, it := range s.items {
				if it.tree != nil {
					close(it.tree.gone)
				}
			}
			w.stopPreparations()
		})
	}
	for end, tick := h.clock.Now().Add(limit), 0; h.clock.Now().Before(end); tick++ {
		s.now = h.clock.Now()
		if !slices.ContainsFunc(these, func(it *simItem) bool { return it.ended.IsZero() }) {
			return true
		}
		// What has ended or been stopped goes, and the rest takes its RAM.
		var used, builds uint64
		for _, it := range s.items {
			if tr := it.tree; tr != nil {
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
					it.tree = nil
					close(over)
					<-p.done
					continue
				}
				if tr.cut.IsZero() {
					s.mu.Lock()
					tr.held = min(it.ram, uint64(float64(it.ram)*s.now.Sub(tr.began).Seconds()/it.grows.Seconds()))
					s.mu.Unlock()
				}
				builds += tr.held
			} else if !it.build && !it.begun.IsZero() && it.ended.IsZero() {
				if !it.service && s.now.Sub(it.begun) >= it.takes {
					it.ended = s.now
					s.jobsChange(w)
					continue
				}
				used += it.ram
			}
		}
		free := s.ram + s.reserve + uint64(tick%7)*8
		if used == 0 && builds > free {
			t.Fatalf("the builds took %d of %d MiB", builds, free)
		}
		free -= min(free, used+builds)
		for _, o := range s.others {
			if age := s.now.Sub(s.open); age >= o.from && age < o.to {
				free -= min(free, o.ram)
			}
		}
		h.prober.set(func(c *contract.Sample) {
			c.FreeCPUs = 10
			c.Pools = []contract.Pool{{Name: "ram", CapacityBytes: (s.ram + s.reserve) << 20, FreeBytes: free << 20, ReserveBytes: s.reserve << 20}}
		})
		w.observe(h.ctx, tick%5 == 0)
		if tick%5 == 0 {
			c := w.checkin()
			v := s.snapshot(c, pl)
			pl = pour.New().Plan(v)
			admits := pour.New().(interface {
				Delivery(time.Time, contract.Policy, contract.MachineView, []contract.JobView) contract.Delivery
			}).Delivery(s.now, contract.Policy{}, v.Machines[0], v.Jobs)
			for _, b := range pl.Builds["a"] { // as the queue offers them
				key := b.Recipe.Key
				if r := c.Environments[key]; c.BuildRAM == 0 && b.Lead != "" && r.State != contract.EnvironmentBuilding && !r.WaitingToRetry(s.now, c.Sample) && admits.AdmitPreparation(nil, key, 0, "") {
					w.applyPreparation(contract.CheckinReply{Recipe: b.Recipe, PrepareKey: key, PrepareID: fmt.Sprint(key, tick), PrepareDiskWeight: b.DiskWeight})
					w.mu.Lock()
					began := w.preparations[key] != nil
					w.mu.Unlock()
					if began {
						<-s.began
					}
					break
				}
			}
			for _, start := range pl.Starts {
				if it := s.item(start.Job); !it.build && it.begun.IsZero() {
					it.begun = s.now
					s.jobsChange(w)
				}
			}
		}
		h.clock.Advance(contract.MemoryPeriod)
	}
	return false
}

func (s *ramSim) snapshot(c contract.Checkin, last contract.Plan) contract.Snapshot {
	const gb = uint64(1 << 30)
	m := contract.MachineView{ID: "a", Session: "a", Role: "node", Fresh: true, Lending: true, Allowance: 5 * time.Second, SetupPermits: c.SetupPermits, Prewarm: true,
		Environments: c.Environments, BuildRAM: c.BuildRAM, Sample: c.Sample,
		Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "arm64", Platforms: []string{"cpu", "cuda"}, MemoryLayout: "discrete"},
			LogicalCPUs: 10, RAMBytes: (s.ram + s.reserve) << 20, Chassis: "server", Fingerprint: "fp", Devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 2000 * gb}}}}
	m.Sample.Pools = append(slices.Clone(m.Sample.Pools), contract.Pool{Name: "cuda:0", CapacityBytes: 2000 * gb, FreeBytes: 2000 * gb})
	m.Sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, TotalBytes: 900 * gb, FreeBytes: 900 * gb, RoomBytes: 900 * gb, LentBytes: 900 * gb}}
	m.Sample.Attempts = nil
	v := contract.Snapshot{Now: s.now, Usage: map[string]float64{}, BuildTiers: map[string]int{}}
	for _, it := range s.items {
		if s.open.Add(it.at).After(s.now) || !it.ended.IsZero() {
			continue
		}
		j := contract.JobView{ID: it.id, Project: "p", Class: it.class, Priority: it.priority, State: contract.StateQueued, Ready: true, Queued: s.open.Add(it.at),
			Work: contract.WorkKey(it.id), MemoryWork: contract.WorkKey(it.id), Opening: last.Openings[it.id], Replica: it.service}
		x := contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Arch: "arm64", Platform: "cpu"}, CPUCores: 1, FirstRunHost: it.ram << 20}
		run := cmp.Or(it.takes, 1000*time.Hour)
		if it.build { // for a GPU job, which has it built before a start
			x.Target.Platform, x.Cards, x.FirstRunHost, x.FirstRunDevice, run = "cuda", 1, 32<<20, gb, time.Minute
			x.Environment = &contract.EnvironmentRecipe{Key: it.id, StagingEstimate: gb}
			v.BuildTiers[it.id] = contract.BuildTier(false, it.class, it.priority)
		} else if !it.begun.IsZero() {
			ram, ref := map[string]uint64{"ram": it.ram << 20}, contract.AttemptRef{Job: it.id, Attempt: 1}
			j.State, j.Running = contract.StateRunning, &contract.RunningAttempt{Ref: ref, Machine: "a", Class: it.class, StartedAt: it.begun, Cores: 1, Threads: 1, Expected: ram}
			m.Running = append(m.Running, *j.Running)
			m.Sample.Attempts = append(m.Sample.Attempts, contract.AttemptReading{Ref: ref, Footprint: ram, HighWater: ram, Cores: 1, Clean: true, CPUSeconds: s.now.Sub(it.begun).Seconds()})
		}
		j.Variants = []contract.Variant{x}
		j.Estimates = map[contract.RouteKey]contract.Estimate{{Variant: 0, Machine: "a"}: {Duration: run, Spread: run / 20, Success: 1, Samples: 20, Cores: 1, SaveTime: contract.Unknown,
			PeakHost: x.FirstRunHost, PeakCard: x.FirstRunDevice, HostSource: contract.MemoryDeclared, CardSource: contract.MemoryDeclared}}
		v.Jobs = append(v.Jobs, j)
	}
	v.Machines = []contract.MachineView{m}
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
	for _, tc := range []struct {
		name  string
		items []*simItem
		wait  int // for the first of them
		taken []simUse
		reads float64
		stops int // at most
	}{
		{"eight of 1 GiB", same(8), 8, none, 1, 20},
		{"two large, small ones keep coming", append(large(2), small(40, 1024, 35*s)...), 2, none, 1, 10},
		{"others took the RAM, small ones keep coming", append(large(1), small(40, 1024, 0)...), 1, taken, 1, 10},
		{"others took the RAM, tiny ones keep coming", append(large(1), small(40, 300, 0)...), 1, taken, 1, 10},
		{"beside one too large", tooLarge(same(6)), 6, none, 1, 30},
		{"beside one too large that reads 99%", tooLarge(same(6)), 6, none, 0.99, 30},
		{"beside one too large that reads 97%", tooLarge(same(6)), 6, none, 0.97, 30},
		{"beside one too large that reads 90%", tooLarge(same(6)), 6, none, 0.9, 30},
		{"behind one too large", tooLarge(small(20, 1024, 0)), 20, none, 1, 10},
		{"beside a service, jobs keep coming", served, 1, none, 1, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m, h := &ramSim{ram: 4096, reserve: 512, reads: tc.reads, others: tc.taken, items: tc.items}, newHarness(t)
			done := m.run(t, h, 25*time.Minute, tc.items[:tc.wait])
			t.Logf("all built: %t, after %s and %d stops", done, h.clock.Now().Sub(m.open), m.stops)
			if !done || m.stops > tc.stops {
				t.Fail()
			}
		})
	}
}

// Whatever comes to a machine, and whenever other programs there take RAM and let
// it go, a build that fits gets done. One that doesn't is given up after a few tries, and no RAM stays kept for either.
func TestAnyBuildsShortOfRAM(t *testing.T) {
	for seed := range uint64(12) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			r := mrand.New(mrand.NewPCG(seed, 4037))
			m := &ramSim{ram: 2048 + r.Uint64N(14<<10), reserve: 512 + r.Uint64N(2048), reads: 0.9 + 0.18*r.Float64()}
			room := m.ram
			for i := range r.IntN(3) {
				service := &simItem{id: fmt.Sprint("service-", i), class: "production", priority: "normal", service: true, ram: 100 + r.Uint64N(m.ram/4)}
				m.items, room = append(m.items, service), room-service.ram
			}
			var ends, never []*simItem
			for i := range 30 {
				it := &simItem{id: fmt.Sprint("item-", i), class: "experiment", priority: []string{"low", "normal"}[r.IntN(2)], build: r.IntN(3) > 0,
					at: time.Duration(r.Int64N(int64(30 * time.Minute))), takes: time.Duration(20+r.IntN(200)) * time.Second, ram: 100 + r.Uint64N(room-200)}
				if r.IntN(4) == 0 {
					it.class = "production"
				}
				it.grows = time.Duration(float64(it.takes) * (0.1 + 0.9*r.Float64()))
				if it.build && r.IntN(6) == 0 {
					it.ram += room
					never = append(never, it)
				} else {
					ends = append(ends, it)
				}
				m.items = append(m.items, it)
			}
			for at := time.Duration(0); at < 5*time.Hour; at += time.Duration(r.Int64N(int64(4 * time.Minute))) {
				m.others = append(m.others, simUse{at, at + time.Duration(r.Int64N(int64(time.Minute))), r.Uint64N(m.ram + m.reserve)})
			}
			h := newHarness(t)
			if !m.run(t, h, 6*time.Hour, ends) {
				for _, it := range ends {
					if it.ended.IsZero() {
						t.Errorf("%d MiB, room for %d: build %t %s/%s of %d MiB from %s not done, %d stops: %+v", m.ram, room, it.build, it.class, it.priority, it.ram, it.at, it.stops, h.w.checkin().Environments[it.id])
					}
				}
				return
			}
			m.others = nil
			m.run(t, h, 10*time.Minute, append(never, &simItem{})) // their last tries
			before := m.stops
			all := &simItem{id: "all", class: "experiment", priority: "low", at: h.clock.Now().Sub(m.open), takes: time.Minute, ram: room - 64}
			m.items = append(m.items, all)
			if !m.run(t, h, 5*time.Minute, []*simItem{all}) {
				t.Errorf("RAM stays kept: %+v", h.w.checkin().Environments)
			}
			m.run(t, h, 10*time.Minute, append(never, &simItem{}))
			most := 0
			for _, it := range m.items {
				most = max(most, it.stops)
			}
			t.Logf("%d stops, at most %d of one build, %d after the last tries; %d never fit", m.stops, most, m.stops-before, len(never))
			if m.stops > before {
				t.Error("a build that can't fit is tried on and on")
			}
		})
	}
}
