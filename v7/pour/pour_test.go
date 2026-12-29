package pour

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"reflect"
	"runtime/debug"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/learn"
	"mycelium/v7/room"
)

const gb = uint64(1) << 30

func TestWaitNamesTheHostSharingLimit(t *testing.T) {
	for _, tc := range []struct {
		name      string
		exclusive bool
		width     int
	}{
		{"shared", false, 1},
		{"exclusive", true, 1},
		{"multiple cards", false, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			card := gpu("cuda:0", "cuda", 16)
			card.Fingerprint = "gpu-fp"
			w := newWorld(box("a", 8, 32, "linux", card, gpu("cuda:1", "cuda", 16)))
			running := onGPU(work("resident", time.Hour, 1, 2, "linux"), "cuda", 8)
			running.v.Variants[0].FirstRunHost, running.v.Variants[0].FirstRunDevice = running.ram, running.card
			running.v.Variants[0].Exclusive = true
			running.v.PinDevice = card.ID
			running.v.Class, running.v.Replica, running.v.Preemptible, running.v.Group = "interactive", true, true, "residents"
			running.v.PlacementCost = &contract.PlacementCost{Version: 2, Rows: []contract.PlacementTime{{
				Machine: "a", Inventory: "fp", Device: card.ID, Fingerprint: card.Fingerprint, LowUS: 10, HighUS: 20,
			}}}
			running.on = &contract.RunningAttempt{
				Ref: contract.AttemptRef{Job: running.v.ID}, Machine: "a", Cores: 1,
				Devices: []string{card.ID}, Whole: true, Class: running.v.Class,
				Expected: map[string]uint64{"ram": running.ram, "cuda:0": running.card}, StartedAt: t0,
			}
			waiting := onGPU(work("waiting", time.Minute, 1, 2, "linux"), "cuda", 8)
			waiting.v.Variants[0].FirstRunHost, waiting.v.Variants[0].FirstRunDevice = waiting.ram, waiting.card
			waiting.v.Variants[0].Exclusive, waiting.v.Variants[0].Cards = tc.exclusive, tc.width
			w.submit(running, waiting)
			pl := w.step(t, 0)
			if got := pl.Reasons[waiting.v.ID]; got.Code != contract.ReasonWaitingForRoom ||
				got.Detail != "job resident limits concurrency on this machine to 1" {
				t.Fatalf("reason: %+v, starts: %+v", got, pl.Starts)
			}
		})
	}
}

func TestSpareReplicaReportsCardMemory(t *testing.T) {
	w := newWorld(box("a", 8, 32, "linux", gpu("cuda:0", "cuda", 16)))
	live := onGPU(work("live", time.Hour, 1, 2, "linux"), "cuda", 12)
	live.v.Class = "interactive" // A service has no forecast end, so gather records the spare in wanted.
	live.v.Variants[0].FirstRunHost, live.v.Variants[0].FirstRunDevice = live.ram, live.card
	live.on = &contract.RunningAttempt{
		Ref: contract.AttemptRef{Job: live.v.ID}, Machine: "a", Cores: 1, Devices: []string{"cuda:0"}, Class: live.v.Class,
		Expected: map[string]uint64{"ram": live.ram, "cuda:0": live.card}, StartedAt: t0,
	}
	spare := onGPU(work("spare", time.Minute, 1, 2, "linux"), "cuda", 8)
	spare.v.Variants[0].FirstRunHost, spare.v.Variants[0].FirstRunDevice = spare.ram, spare.card
	spare.v.Spare, spare.v.Replica, spare.v.ReplicaDrain, spare.v.Group = true, true, time.Minute, "replicas"
	w.submit(live, spare)
	snapshot := w.snapshot()
	planner := newPass(&snapshot)
	planner.pour()
	if got := planner.byID["a"].wanted[true]; got != spare.v.ID {
		t.Fatalf("wanted job: %q, want %q", got, spare.v.ID)
	}
	pl := planner.finish()
	where := contract.ReplicaLocation{Parent: spare.v.Group, Machine: "a", Device: "cuda:0"}
	if got := pl.ReplicaReasons[where]; got != "needs 8.0 GiB of cuda memory: usable device memory remains too low, held by live" {
		t.Fatalf("replica reason: %q, waits: %+v", got, pl.Reasons)
	}
}

func TestReplicaStatusNamesItsOwnReservation(t *testing.T) {
	w := newWorld(box("a", 8, 32, "linux", gpu("cuda:0", "cuda", 16)))
	first := onGPU(work("first", time.Minute, 1, 2, "linux"), "cuda", 8)
	first.v.Replica, first.v.Group = true, "replicas"
	w.submit(first)
	snapshot := w.snapshot()
	p := newPass(&snapshot)
	j, m := p.jobs[first.v.ID], p.machines[0]
	m.claims = []*claim{{j: j, soon: true}}
	p.replicas()
	where := contract.ReplicaLocation{Parent: first.v.Group, Machine: m.v.ID, Device: "cuda:0"}
	if got := p.out.ReplicaReasons[where]; got != "the room is reserved for this set's own replica" {
		t.Fatalf("replica status: %q", got)
	}
}

func TestUnconfirmedCustodyKeepsItsCardWithoutFencingRelease(t *testing.T) {
	m := box("a", 32, 128, "linux", gpu("xpu:0", "xpu", 32), gpu("xpu:1", "xpu", 32))
	m.Allowance = 15 * time.Second
	other := onGPU(work("other", 2*time.Hour, 2, 8, "linux"), "xpu", 20)
	head := onGPU(work("head", time.Hour, 2, 8, "linux"), "xpu", 20)
	for _, j := range []*truth{other, head} {
		j.v.Variants[0].FirstRunHost, j.v.Variants[0].FirstRunDevice = j.ram, j.card
	}
	head.v.Class, head.v.PinDevice = "production", "xpu:0"
	other.on = &contract.RunningAttempt{
		Ref: contract.AttemptRef{Job: other.v.ID, Attempt: 1}, Machine: m.ID, Devices: []string{"xpu:1"},
		Cores: 2, Expected: map[string]uint64{"ram": other.ram, "xpu:1": other.card},
		StartedAt: t0.Add(-time.Hour), Class: other.v.Class,
	}
	w := newWorld(m)
	w.submit(other, head)
	s := w.snapshot()
	s.Machines[0].Running = append(s.Machines[0].Running, contract.RunningAttempt{
		Ref: contract.AttemptRef{Job: "previous", Attempt: 2}, Machine: m.ID,
		Devices: []string{"xpu:0"}, Whole: true, Expected: map[string]uint64{"ram": 4 * gb},
		Stopping: true, Inactive: true, UnconfirmedCustody: true,
	})
	for _, age := range []time.Duration{0, 30 * time.Minute} {
		s.Now = t0.Add(age)
		p := New().Plan(s)
		r := p.Reasons[head.v.ID]
		if r.Code != contract.ReasonWaitingForRoom || r.Owner != contract.OwnerMycelium || r.By != nil ||
			r.Machine != m.ID || !strings.Contains(r.Detail, "exclusive use") ||
			len(p.Fences) != 0 || len(p.Starts) != 0 || len(p.Stops) != 0 {
			t.Fatalf("after %s: reason %+v, starts %+v, stops %+v, fences %+v", age, r, p.Starts, p.Stops, p.Fences)
		}
	}
	s.Now = t0
	s.Jobs[1].PinDevice = ""
	p := New().Plan(s)
	if len(p.Stops) != 1 || p.Stops[0].Ref.Job != other.v.ID || p.Stops[0].For != head.v.ID ||
		p.Reasons[head.v.ID].Code != contract.ReasonReleasing || len(p.Starts) != 0 {
		t.Fatalf("production should reclaim the other card: stops %+v, reasons %+v, starts %+v", p.Stops, p.Reasons, p.Starts)
	}
	s.Machines[0].Running = s.Machines[0].Running[:1]
	s.Jobs[1].PinDevice = "xpu:0"
	p = New().Plan(s)
	if len(p.Starts) != 1 || p.Starts[0].Job != head.v.ID || !slices.Equal(p.Starts[0].Devices, []string{"xpu:0"}) || len(p.Stops) != 0 {
		t.Fatalf("starts after exact release: %+v, stops %+v", p.Starts, p.Stops)
	}
}

func TestContainerStopReleasesOnlyProcessRAM(t *testing.T) {
	w := newWorld(box("a", 4, 11, "linux"))
	j := work("service", time.Hour, 1, 9, "linux")
	j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID}, Machine: "a", Expected: map[string]uint64{"ram": 9 * gb}, StartedAt: t0}
	w.submit(j)
	s := w.snapshot()
	s.Machines[0].Sample.Attempts[0].ContainerUse = map[string]uint64{"ram": 8 * gb}
	m := newPass(&s).machines[0]
	if got := m.free("ram", func(*hold) bool { return true }); got != int64(3*gb) {
		t.Fatalf("stopping a job would leave %d GiB free, want 3", got/int64(gb))
	}
}

// Worlds are small, so collecting at the usual pace is most of the work.
func TestMain(m *testing.M) {
	debug.SetGCPercent(400)
	os.Exit(m.Run())
}

var t0 = time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)

// world is a small cluster that obeys a planner. It knows the truth about
// every job; the planner only ever sees a Snapshot of what was measured.
type world struct {
	now      time.Time
	machines []contract.MachineView
	speed    map[string]float64
	jobs     map[string]*truth
	order    []string
	seen     map[string]contract.Estimate // work + variant + machine
	peaks    map[string][2]uint64         // work + variant: ram, card
	usage    map[string]float64
	fills    bool   // workers measure whether more work helps
	bare     bool   // workers do not measure how fast work grows
	median   uint64 // what a job nobody has sized usually takes, once some have finished

	every        time.Duration // between readings
	steps, stops int
	thrown       time.Duration // work lost to stops
	waited       map[string]time.Duration
}

type truth struct {
	v      contract.JobView
	run    []time.Duration // per variant, on a machine of speed 1
	save   time.Duration   // what it takes to save and leave
	ram    uint64
	card   uint64
	cores  float64
	done   float64 // share finished and saved
	begun  time.Time
	on     *contract.RunningAttempt
	leaves time.Time
	n      int
	ended  bool
	wakes  time.Duration // how long it starts up before it takes any
	climbs time.Duration // how long it takes to reach ram; zero is at once
	vain   bool          // it says it saves, and never does
}

// foot is the RAM t holds after running for ran.
func (t *truth) foot(ran time.Duration) uint64 {
	if ran -= t.wakes; t.wakes > 0 && ran <= 0 { // it starts up small
		return t.ram / 100
	}
	if ran >= t.climbs {
		return t.ram
	}
	return uint64(float64(t.ram) * max(0, ran.Seconds()) / t.climbs.Seconds())
}

func box(id string, cores int, ram uint64, os string, cards ...contract.Device) contract.MachineView {
	m := contract.MachineView{ID: id, Session: id, Role: "node", Fresh: true, Lending: true, Allowance: 5 * time.Second, SetupPermits: 64,
		Inventory: contract.Inventory{Kind: contract.MachineKind{OS: os, Arch: "arm64", Platforms: []string{"cpu"}, MemoryLayout: "discrete"},
			LogicalCPUs: cores, RAMBytes: ram * gb, Chassis: "server", Fingerprint: "fp", Devices: cards},
		Sample: contract.Sample{At: t0, Relieves: true, FreeCPUs: float64(cores), Pools: []contract.Pool{{Name: "ram", CapacityBytes: ram * gb, FreeBytes: ram * gb}},
			Disk: []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, TotalBytes: 900 * gb, FreeBytes: 900 * gb, RoomBytes: 900 * gb, LentBytes: 900 * gb}}}}
	for _, c := range cards {
		if !slices.Contains(m.Inventory.Kind.Platforms, c.Platform) {
			m.Inventory.Kind.Platforms = append(m.Inventory.Kind.Platforms, c.Platform)
		}
		if !c.Unified {
			m.Sample.Pools = append(m.Sample.Pools, contract.Pool{Name: c.ID, CapacityBytes: c.MemoryBytes, FreeBytes: c.MemoryBytes})
		}
	}
	return m
}

func gpu(id, maker string, mem uint64) contract.Device {
	return contract.Device{ID: id, Platform: maker, MemoryBytes: mem * gb}
}

func work(id string, run time.Duration, cores float64, ram uint64, os ...string) *truth {
	t := &truth{ram: ram * gb, cores: cores, save: 10 * time.Second, v: contract.JobView{ID: id, Project: "p", Class: "experiment", State: contract.StateQueued, Ready: true,
		Queued: t0, Work: contract.WorkKey(id), MemoryWork: contract.WorkKey(id)}}
	for _, o := range os {
		t.run = append(t.run, run)
		t.v.Variants = append(t.v.Variants, contract.Variant{Target: contract.ExecutionTarget{OS: o, Arch: "arm64", Platform: "cpu"}, CPUCores: int(max(1, cores))})
	}
	return t
}

func onGPU(t *truth, maker string, mem uint64) *truth {
	for i := range t.v.Variants {
		t.v.Variants[i].Cards, t.v.Variants[i].Target.Platform = 1, maker
	}
	t.card = mem * gb
	return t
}

func newWorld(machines ...contract.MachineView) *world {
	return &world{now: t0, machines: machines, speed: map[string]float64{}, jobs: map[string]*truth{}, seen: map[string]contract.Estimate{},
		peaks: map[string][2]uint64{}, usage: map[string]float64{}, waited: map[string]time.Duration{}}
}

func (w *world) submit(ts ...*truth) {
	for _, t := range ts {
		t.v.Queued = w.now
		w.jobs[t.v.ID] = t
		w.order = append(w.order, t.v.ID)
	}
}

// Exercise normal placement after the production wait has expired.
func (w *world) submitAged(ts ...*truth) {
	w.submit(ts...)
	for _, j := range ts {
		j.v.Queued = w.now.Add(-time.Hour)
	}
}

func (w *world) fast(id string) float64 {
	if s := w.speed[id]; s > 0 {
		return s
	}
	return 1
}

func (w *world) key(t *truth, vi int, m string) string {
	return fmt.Sprint(t.v.Work, "/", contract.VariantKey(t.v.Variants[vi]), "/", m)
}

// snapshot measures the cluster the way workers do.
func (w *world) snapshot() contract.Snapshot {
	s := contract.Snapshot{Now: w.now, Usage: w.usage}
	for _, m := range w.machines {
		m.Running, m.Sample.Attempts = nil, nil
		m.Sample.At = w.now
		m.Sample.Pools = slices.Clone(m.Sample.Pools)
		for _, id := range w.order {
			t := w.jobs[id]
			if t.on == nil || t.on.Machine != m.ID {
				continue
			}
			a := *t.on
			m.Running = append(m.Running, a)
			ran := w.now.Sub(a.StartedAt)
			foot := map[string]uint64{"ram": t.foot(ran)}
			for _, d := range a.Devices {
				foot[d] = t.card
			}
			for i := range m.Sample.Pools {
				pl := &m.Sample.Pools[i]
				pl.FreeBytes -= min(pl.FreeBytes, foot[pl.Name])
			}
			m.Sample.FreeCPUs = max(0, m.Sample.FreeCPUs-t.cores)
			reading := contract.AttemptReading{Ref: a.Ref, Footprint: foot, HighWater: foot, Cores: t.cores, Clean: true, CPUSeconds: t.cores * w.now.Sub(a.StartedAt).Seconds()}
			if r := min(1, w.rate(t)/w.fast(m.ID)); r < 1 { // it waits for a core the rest of the time
				reading.Cores, reading.CPUSeconds, reading.Wants = reading.Cores*r, reading.CPUSeconds*r, &t.cores
			}
			if !w.bare {
				reading.Growth = map[string]float64{"ram": float64(t.foot(ran)-t.foot(ran-w.every)) / max(1, w.every.Seconds())}
			}
			m.Sample.Attempts = append(m.Sample.Attempts, reading)
		}
		if w.fills {
			m.Sample.Fill = contract.Fill{Verdict: contract.FillMore, Room: map[string]uint64{"ram": m.Sample.Pools[0].FreeBytes}}
			if m.Sample.FreeCPUs == 0 {
				m.Sample.Fill.Verdict, m.Sample.Fill.Limit = contract.FillHold, "cpu"
			}
		}
		s.Machines = append(s.Machines, m)
	}
	for _, id := range w.order {
		t := w.jobs[id]
		v := t.v
		if t.ended {
			v.State = contract.StateSucceeded
		}
		if t.on != nil {
			a := *t.on
			v.Running, v.State = &a, contract.StateRunning
			if a.Stopping {
				v.State = contract.StateStopping
			}
		}
		v.Estimates = map[contract.RouteKey]contract.Estimate{}
		for vi, x := range v.Variants {
			pk := w.peaks[fmt.Sprint(v.Work, "/", contract.VariantKey(x))]
			for _, m := range w.machines {
				e, ok := w.seen[w.key(t, vi, m.ID)]
				if !ok {
					e = contract.Estimate{Duration: contract.Unknown, Spread: contract.Unknown, Success: 1, Cores: float64(x.CPUCores), SaveTime: contract.Unknown,
						PeakHost: x.FirstRunHost, PeakCard: x.FirstRunDevice, HostSource: contract.MemoryDeclared, CardSource: contract.MemoryDeclared}
				}
				if pk[0] > 0 {
					e.PeakHost, e.HostSource = pk[0], contract.MemoryLearned
				} else if x.FirstRunHost == 0 && w.median > 0 {
					e.PeakHost, e.HostSource = w.median, contract.MemoryMedian
				} else if x.FirstRunHost == 0 {
					e.HostSource = contract.MemoryCapacity
				}
				if pk[1] > 0 {
					e.PeakCard, e.CardSource = pk[1], contract.MemoryLearned
				} else if x.FirstRunDevice == 0 {
					e.CardSource = contract.MemoryCapacity
				}
				v.Estimates[contract.RouteKey{Variant: vi, Machine: m.ID}] = e
			}
		}
		s.Jobs = append(s.Jobs, v)
	}
	return s
}

// rate is how fast t runs now: its machine's speed, and what of the cores work
// that outranks it leaves to it and others of its rank.
func (w *world) rate(t *truth) float64 {
	tier := func(t *truth) int { return contract.BuildTier(t.v.Spare, t.v.Class, t.v.Priority) }
	ahead, level, cores := 0.0, 0.0, 1.0
	for _, o := range w.jobs {
		switch {
		case o.on == nil || o.on.Machine != t.on.Machine:
		case tier(o) < tier(t):
			ahead += o.cores
		case tier(o) == tier(t):
			level += o.cores
		}
	}
	for _, m := range w.machines {
		if m.ID == t.on.Machine {
			cores = float64(m.Inventory.LogicalCPUs)
		}
	}
	return w.fast(t.on.Machine) * max(0.01, min(1, (cores-ahead)/max(1, level)))
}

// next is when something finishes or leaves, so a quiet stretch takes one step.
func (w *world) next() time.Duration {
	d := time.Hour
	for _, j := range w.jobs {
		if j.on == nil {
			continue
		}
		if j.on.Stopping {
			d = min(d, j.leaves.Sub(w.now))
		}
		d = min(d, time.Duration((1-j.done)*float64(j.run[j.on.Variant])/w.rate(j)))
	}
	return max(5*time.Second, d+time.Second)
}

// seeds checks a property over many random clusters, a few at a time.
func seeds(t *testing.T, n uint64, check func(*testing.T, uint64)) {
	const shards = 8
	for k := range uint64(shards) {
		t.Run(fmt.Sprint(k), func(t *testing.T) {
			t.Parallel()
			for seed := k; seed < n; seed += shards {
				check(t, seed)
			}
		})
	}
}

// step plans, obeys and lets d pass.
func (w *world) step(t *testing.T, d time.Duration) contract.Plan {
	t.Helper()
	s := w.snapshot()
	pl := New().Plan(s)
	mustHold(t, s, pl)
	if w.steps++; w.steps%3 == 0 { // these cost two more plans, and a step changes little
		mustRepeat(t, s, pl)
	}
	w.obey(pl)
	for id, j := range w.jobs {
		j.v.Opening = pl.Openings[id]
	}
	w.now = w.now.Add(d)
	for _, id := range w.order {
		j := w.jobs[id]
		if j.ended {
			continue
		}
		if j.on == nil {
			w.waited[id] += d
			continue
		}
		j.done += d.Seconds() * w.rate(j) / j.run[j.on.Variant].Seconds()
		w.usage[j.v.Project] += d.Seconds()
		switch {
		case j.done >= 1:
			k := w.key(j, j.on.Variant, j.on.Machine)
			took := time.Duration(float64(j.run[j.on.Variant]) / w.fast(j.on.Machine))
			w.seen[k] = contract.Estimate{Duration: took, Spread: took / 20, Success: 1, Samples: 20, Cores: j.cores, SaveTime: contract.Unknown}
			w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[j.on.Variant]))] = [2]uint64{j.ram, j.card}
			w.ran(j, false)
			if env := j.v.Variants[j.on.Variant].Environment; env != nil && j.on.Prepare {
				m := &w.machines[slices.IndexFunc(w.machines, func(m contract.MachineView) bool { return m.ID == j.on.Machine })]
				up := maps.Clone(m.SetUp)
				if up == nil {
					up = map[string]time.Time{}
				}
				up[env.Key], m.SetUp = j.on.StartedAt, up
			}
			j.ended, j.on = true, nil
		case j.on.Stopping && !w.now.Before(j.leaves):
			w.ran(j, true)
			if j.vain || !j.v.Resumable {
				w.thrown += w.now.Sub(j.on.StartedAt)
				j.v.Thrown += w.now.Sub(j.on.StartedAt)
				j.done = 0
			}
			j.on = nil
		}
	}
	w.relieve()
	return pl
}

// relieve does what a worker does many times between two plans: once RAM is
// gone it ends the least important job, the youngest first, never production.
func (w *world) relieve() {
	for i := range w.machines {
		m := &w.machines[i]
		ram := m.Sample.Pools[0]
		for {
			used, last := uint64(0), (*truth)(nil)
			for _, id := range w.order {
				j := w.jobs[id]
				if j.on == nil || j.on.Machine != m.ID {
					continue
				}
				used += j.foot(w.now.Sub(j.on.StartedAt))
				if serves(&j.v) || j.v.Class == "production" {
					continue
				}
				if last == nil || cmp.Or(cmp.Compare(contract.JobTier(j.v.Class, j.v.Priority), contract.JobTier(last.v.Class, last.v.Priority)), j.on.StartedAt.Compare(last.on.StartedAt)) >= 0 {
					last = j
				}
			}
			if last == nil || used+ram.ReserveBytes <= ram.FreeBytes {
				break
			}
			w.stops++
			w.ran(last, true)
			w.thrown += w.now.Sub(last.on.StartedAt)
			last.done, last.on = 0, nil
		}
	}
}

// ran remembers how a job of unknown size that ended did, as the queue does.
func (w *world) ran(j *truth, stopped bool) {
	for i := range w.machines {
		if m := &w.machines[i]; j.on.Guessed && m.ID == j.on.Machine {
			m.Unsized = append(m.Unsized, contract.UnsizedRun{Work: j.v.Work, Start: j.on.StartedAt, End: w.now, RAM: j.foot(w.now.Sub(j.on.StartedAt)),
				Well: !stopped, Over: stopped && j.on.StopFor == ""})
		}
	}
}

func (w *world) obey(pl contract.Plan) {
	for _, st := range pl.Starts {
		j := w.jobs[st.Job]
		j.n++
		if j.begun.IsZero() {
			j.begun = w.now
		}
		j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: st.Job, Attempt: j.n}, Variant: st.Variant, Machine: st.Machine, Devices: st.Devices, Whole: st.Whole,
			Cores: st.Cores, Prepare: st.Prepare, Expected: st.Expected, StartedAt: w.now, Resumable: j.v.Resumable, LastSave: w.now, Class: j.v.Class, Backfill: st.Backfill, LetInBy: st.LetInBy}
		j.on.SizedFrom(st.MemorySources)
		if j.vain {
			j.on.LastSave = time.Time{}
		}
	}
	for _, x := range pl.Stops {
		j := w.jobs[x.Ref.Job]
		w.stops++
		if x.Cause == contract.StopMemory || w.now.After(j.on.StartedAt) { // the queue learns what it had reached
			w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[j.on.Variant]))] = [2]uint64{j.ram, j.card}
		}
		j.on.Stopping, j.on.StopFor, j.on.StopTo = true, x.For, x.To
		j.leaves = w.now.Add(min(x.Grace, j.save))
		takes := x.Grace
		if j.on.CanMove == contract.MoveProgram {
			takes = min(takes, contract.FreezeTime(j.ram))
		}
		j.on.ReleaseBy = w.now.Add(takes + 5*time.Second)
		if x.Replacement {
			w.jobs[x.For].v.ReplacementUntil = w.now.Add(takes + 10*time.Second)
		}
	}
}

// mustRepeat plans the snapshot twice more: once as it is, and once as a preview.
func mustRepeat(t *testing.T, s contract.Snapshot, pl contract.Plan) {
	t.Helper()
	if again := New().Plan(s); !reflect.DeepEqual(again, pl) {
		t.Fatal("two plans of one snapshot differ")
	}
	starts := map[string]contract.Start{}
	for _, st := range pl.Starts {
		starts[st.Job] = st
	}
	quotes := PreviewReplicas(s, len(s.Jobs))
	if len(quotes) != len(s.Jobs) {
		t.Fatalf("preview returned %d quotes for %d jobs", len(quotes), len(s.Jobs))
	}
	for i, q := range quotes { // a preview is what placement does
		if st, ok := starts[s.Jobs[i].ID]; ok != q.Ready || ok && (q.Machine != st.Machine || q.Variant != st.Variant || !slices.Equal(q.Devices, st.Devices)) {
			t.Fatalf("%s: previewed %+v, placed %t %+v", s.Jobs[i].ID, q, ok, st)
		}
	}
}

// mustHold checks what is true of every plan, whatever the snapshot.
func mustHold(t *testing.T, s contract.Snapshot, pl contract.Plan) {
	t.Helper()
	mustDeliver(t, s, pl)
	jobs, live, byID := map[string]*contract.JobView{}, map[contract.AttemptRef]*contract.RunningAttempt{}, map[string]*contract.MachineView{}
	free, whole, shared := map[string]int64{}, map[string]bool{}, map[string]bool{}
	for i := range s.Jobs {
		jobs[s.Jobs[i].ID] = &s.Jobs[i]
	}
	for i := range s.Machines {
		m := &s.Machines[i]
		byID[m.ID] = m
		for _, pool := range m.Sample.Pools {
			free[m.ID+"/"+pool.Name] = int64(pool.FreeBytes)
		}
		for k := range m.Running {
			a := &m.Running[k]
			live[a.Ref] = a
			for _, d := range a.Devices {
				shared[m.ID+"/"+d] = true
				whole[m.ID+"/"+d] = whole[m.ID+"/"+d] || a.Whole
			}
		}
	}
	started := map[string]bool{}
	for _, st := range pl.Starts {
		j, m := jobs[st.Job], byID[st.Machine]
		if started[st.Job] || j.Running != nil || !j.Ready || j.State != contract.StateQueued {
			t.Fatalf("%s must not start: started %t, running %t, ready %t, state %s", st.Job, started[st.Job], j.Running != nil, j.Ready, j.State)
		}
		started[st.Job] = true
		v := j.Variants[st.Variant]
		if _, ok := m.Inventory.Lane(v.Target); !ok || m.Off != "" || m.Silent || !m.Fresh {
			t.Fatalf("%s started on %s, which cannot take it", st.Job, st.Machine)
		}
		if j.PinHost != "" && j.PinHost != m.ID && !isPrivate(j, &v) {
			t.Fatalf("%s left its pinned machine without a private form", st.Job)
		}
		for pool, n := range st.Expected {
			k := m.ID + "/" + pool
			if !st.Whole || pool == "ram" {
				if free[k] -= int64(n); free[k] < 0 {
					t.Fatalf("%s overcommits %s on %s", st.Job, pool, m.ID)
				}
			}
		}
		for _, d := range st.Devices {
			k := m.ID + "/" + d
			if whole[k] || st.Whole && shared[k] {
				t.Fatalf("%s shares %s on %s, which is held whole", st.Job, d, m.ID)
			}
			shared[k], whole[k] = true, st.Whole
		}
	}
	for _, x := range pl.Stops {
		a := live[x.Ref]
		if a == nil || a.Stopping {
			t.Fatalf("stop of %v, which is not running", x.Ref)
		}
		j := jobs[a.Ref.Job]
		if x.Cause != contract.StopMemory {
			if a.Class == "production" {
				t.Fatalf("production %v stopped for %s", x.Ref, x.Cause)
			}
			forProduction := x.For != "" && jobs[x.For].Class == "production"
			if !a.Resumable && a.CanMove == "" && !j.Preemptible && !a.Trial && !forProduction {
				t.Fatalf("%v cannot be restarted and was stopped for %s", x.Ref, x.Cause)
			}
		}
		if f := jobs[x.For]; f != nil && contract.BuildTier(f.Spare, f.Class, f.Priority) > contract.BuildTier(j.Spare, a.Class, j.Priority) {
			t.Fatalf("%v stopped for lower-priority %s", x.Ref, x.For)
		}
	}
	for i := range s.Jobs {
		j := &s.Jobs[i]
		if j.State.Terminal() || j.State == contract.StateRunning {
			continue
		}
		r, ok := pl.Reasons[j.ID]
		if !ok {
			t.Fatalf("%s waits without a reason", j.ID)
		}
		if err := r.Validate(); err != nil {
			t.Fatalf("%s: %v", j.ID, err)
		}
	}
}

// mustDeliver sends a plan's grants the way the queue does: each machine's
// next check-in rechecks them, knowing the grants but no history. If nothing
// has changed since, it takes every one. A grant it refuses would be made and
// refused again for ever.
func mustDeliver(t *testing.T, s contract.Snapshot, pl contract.Plan) {
	t.Helper()
	jobs := slices.Clone(s.Jobs)
	for i := range jobs {
		jobs[i].Estimates = nil
	}
	for _, m := range s.Machines {
		m.Running = slices.Clone(m.Running)
		for _, st := range pl.Starts {
			for _, known := range st.Guesses {
				for i := range m.Running {
					if st.Machine == m.ID && m.Running[i].Ref == known.Ref {
						m.Running[i].Known = known.Need
					}
				}
			}
		}
		d := New().(contract.Deliverer).Delivery(s.Now, s.Policy, m, slices.Clone(jobs))
		for _, st := range pl.Starts {
			if st.Machine != m.ID {
				d.ReservePeer(st)
			} else if lacks, _ := d.Check(st); lacks != "" {
				t.Fatalf("%s refuses %s, which it was just given: %s\ngrant %+v", m.ID, st.Job, lacks, st)
			}
		}
	}
}

func randomWorld(r *rand.Rand) *world {
	w := newWorld()
	w.fills = r.IntN(2) == 0
	systems := []string{"linux", "darwin"}
	for i := range 1 + r.IntN(6) {
		var cards []contract.Device
		if r.IntN(2) == 0 {
			maker := []string{"cuda", "xpu"}[r.IntN(2)]
			for k := range 1 + r.IntN(3) {
				cards = append(cards, gpu(fmt.Sprintf("%s:%d", maker, k), maker, uint64(8<<r.IntN(3))))
			}
		}
		m := box(fmt.Sprintf("m%d", i), 2+r.IntN(40), uint64(16<<r.IntN(4)), systems[r.IntN(2)], cards...)
		w.speed[m.ID] = 0.5 + 2*r.Float64()
		w.machines = append(w.machines, m)
	}
	w.bare = len(w.machines)%2 == 0
	return w
}

func randomJob(r *rand.Rand, id string) *truth {
	run := time.Duration(float64(10*time.Second) * float64(int(1)<<r.IntN(9)) * (1 + r.Float64()))
	t := work(id, run, 0.5+float64(r.IntN(12)), uint64(1+r.IntN(12)), [][]string{{"linux"}, {"darwin"}, {"linux", "darwin"}, {"linux", "darwin"}}[r.IntN(4)]...)
	if r.IntN(3) == 0 {
		onGPU(t, []string{"cuda", "xpu"}[r.IntN(2)], uint64(1+r.IntN(8)))
		t.v.Variants[0].Exclusive = r.IntN(4) == 0
	}
	t.v.Project = fmt.Sprintf("p%d", r.IntN(3))
	t.v.Work = contract.WorkKey(fmt.Sprintf("w%d", r.IntN(12)))
	t.v.MemoryWork = t.v.Work
	t.v.Resumable, t.v.Preemptible = r.IntN(4) == 0, r.IntN(4) == 0
	t.v.Class = []string{"experiment", "experiment", "test", "batch", "production"}[r.IntN(5)]
	t.v.Priority = []string{"normal", "normal", "low", "urgent"}[r.IntN(4)]
	if r.IntN(3) == 0 {
		t.v.Variants[0].FirstRunHost = uint64(1+r.IntN(200)) * gb // often far too much
	}
	return t
}

// Everything that can run does, whatever the cluster and whatever was
// declared about it, and every plan on the way is sound.
func TestEverythingFinishes(t *testing.T) {
	t.Parallel()
	seeds(t, 150, func(t *testing.T, seed uint64) {
		r := rand.New(rand.NewPCG(seed, 1223))
		w := randomWorld(r)
		n := 5 + r.IntN(60)
		for i := range n {
			w.submit(randomJob(r, fmt.Sprintf("j%02d", i)))
			if r.IntN(3) == 0 {
				w.step(t, time.Duration(1+r.IntN(60))*time.Second)
			}
		}
		idle := 0
		for steps := 0; ; steps++ {
			before := w.stops
			pl := w.step(t, w.next())
			left := 0
			for _, j := range w.jobs {
				if !j.ended && pl.Reasons[j.v.ID].Code != contract.ReasonCantRunAnywhere {
					left++
				}
			}
			if left == 0 {
				break
			}
			if idle++; len(pl.Starts) > 0 || w.stops > before || slices.ContainsFunc(w.order, func(id string) bool { return w.jobs[id].on != nil }) {
				idle = 0
			}
			if idle > 3 {
				t.Fatalf("seed %d: %d jobs wait beside idle machines: %v", seed, left, pl.Reasons)
			}
			if steps > 20000 {
				t.Fatalf("seed %d: still %d jobs after %s, %d stops", seed, left, w.now.Sub(t0), w.stops)
			}
		}
	})
}

// Planning again without anything having changed changes nothing: what the
// first plans did is never undone by later ones.
func TestRepeatedPassesSettle(t *testing.T) {
	t.Parallel()
	seeds(t, 300, func(t *testing.T, seed uint64) {
		r := rand.New(rand.NewPCG(seed, 77))
		w := randomWorld(r)
		for i := range 10 + r.IntN(40) {
			w.submit(randomJob(r, fmt.Sprintf("j%02d", i)))
		}
		for range r.IntN(40) {
			w.step(t, 10*time.Second)
		}
		moved := map[string]int{}
		for pass := 0; ; pass++ {
			s := w.snapshot()
			pl := New().Plan(s)
			mustHold(t, s, pl)
			mustRepeat(t, s, pl)
			if len(pl.Starts)+len(pl.Stops) == 0 {
				break
			}
			for _, x := range pl.Stops {
				if x.Cause == contract.StopMemory { // a size was wrong, and now it is known: that is news for every job
					clear(moved)
				}
				if x.Cause == contract.StopMemory || w.bare {
					continue // without a growth reading only a stop or an end tells
				}
				if moved[x.Ref.Job]++; moved[x.Ref.Job] > 1 {
					t.Fatalf("seed %d: %s was stopped twice with nothing new in the queue", seed, x.Ref.Job)
				}
			}
			w.obey(pl)
			for _, j := range w.jobs { // stops land at once; no work is done meanwhile
				if j.on != nil && j.on.Stopping {
					j.v.CarryTo, j.on = j.on.StopTo, nil
				}
			}
			if pass > 12 {
				t.Fatalf("seed %d: still changing after %d passes: %d starts, stops %+v", seed, pass, len(pl.Starts), pl.Stops)
			}
		}
	})
}

func waitingWorld(t *testing.T, seed uint64) *world {
	t.Helper()
	r := rand.New(rand.NewPCG(seed, 5))
	w := randomWorld(r)
	for i := range 10 + r.IntN(50) {
		j := randomJob(r, fmt.Sprintf("j%02d", i))
		w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, j.card}
		w.submit(j)
		if r.IntN(4) == 0 {
			w.step(t, w.next())
		}
	}
	return w
}

// No machine keeps room a waiting job could use, unless that room is being
// gathered for a job ahead of it, or the job is done sooner on another.
func TestNoRoomIsLeftBesideWaitingWork(t *testing.T) {
	t.Parallel()
	seeds(t, 400, func(t *testing.T, seed uint64) {
		w := waitingWorld(t, seed)
		for range 8 {
			s := w.snapshot()
			pl := New().Plan(s)
			w.obey(pl)
			busy := map[string]bool{}
			for _, f := range pl.Fences {
				busy[f.Machine] = true
			}
			for _, x := range pl.Stops {
				busy[x.Ref.Job], busy[w.jobs[x.Ref.Job].on.Machine], busy[x.To] = true, true, true
			}
			for _, j := range w.jobs {
				if j.on != nil && j.on.Stopping {
					busy[j.on.StopTo] = true // kept for work on its way
				}
			}
			for _, m := range w.snapshot().Machines {
				if busy[m.ID] || len(m.Sample.Attempts) == 0 && m.Sample.Pools[0].AtReserve() {
					continue
				}
				cores, ram := m.Sample.FreeCPUs, m.Sample.Pools[0].FreeBytes
				for _, a := range m.Running { // what was granted but not used yet still counts
					cores -= max(0, a.Cores-w.jobs[a.Ref.Job].cores)
					ram -= min(ram, a.Expected["ram"]-min(a.Expected["ram"], w.jobs[a.Ref.Job].ram))
				}
				for _, id := range w.order {
					j := w.jobs[id]
					if ordinary(&j.v) && slices.ContainsFunc(m.Running, func(a contract.RunningAttempt) bool { return a.Class == "production" }) {
						continue
					}
					if j.on != nil || j.ended || pl.Reasons[id].Code == contract.ReasonReleasing {
						continue // stopping work elsewhere got it a place sooner
					}
					for vi, v := range j.v.Variants {
						_, ok := m.Inventory.Lane(v.Target)
						pk := w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(v))]
						if why := pl.Reasons[id]; why.Code == contract.ReasonFasterElsewhere {
							here, sooner := w.seen[w.key(j, vi, m.ID)].Duration, false
							for vi := range j.v.Variants {
								there := w.seen[w.key(j, vi, why.Machine)].Duration
								sooner = sooner || there > 0 && (here == 0 || why.By.Sub(w.now)+there < here)
							}
							if sooner {
								continue // by what was measured, it is done sooner there even after the wait
							}
						}
						if ok && v.Cards == 0 && vi == 0 && max(float64(v.CPUCores), w.seen[w.key(j, vi, m.ID)].Cores) <= cores && pk[0] < ram && pk[0] > 0 {
							t.Fatalf("seed %d: %s waits (%s %s) though %s has %.1f cores and %s free", seed, id, pl.Reasons[id].Code, pl.Reasons[id].Detail, m.ID, cores, gib(int64(ram)))
						}
					}
				}
			}
			w.now = w.now.Add(10 * time.Second)
		}
	})
}

// drive lets the cluster run, feeding it, until id has started.
func (w *world) drive(t *testing.T, id string, most time.Duration, feed func(i int)) time.Duration {
	t.Helper()
	from := w.now
	for i := 0; w.jobs[id].begun.IsZero(); i++ {
		if feed != nil {
			feed(i)
		}
		w.step(t, min(30*time.Second, w.next()))
		if w.now.Sub(from) > most && w.jobs[id].begun.IsZero() {
			pl := New().Plan(w.snapshot())
			t.Fatalf("%s has not started after %s: %s %s %s; gathering %+v, stops %+v", id, most, pl.Reasons[id].Code, pl.Reasons[id].Machine, pl.Reasons[id].Detail, pl.Fences, pl.Stops)
		}
	}
	return w.jobs[id].begun.Sub(from)
}

// A job that needs a whole machine gets one although smaller work never
// stops arriving, and the smaller work keeps the other room full meanwhile.
func TestSmallWorkCannotStarveABigJob(t *testing.T) {
	t.Parallel()
	seeds(t, 40, func(t *testing.T, seed uint64) {
		r := rand.New(rand.NewPCG(seed, 9))
		w := newWorld(box("a", 16, 64, "linux"), box("b", 16, 64, "linux"))
		feed := func(i int) {
			for k := range 3 {
				s := work(fmt.Sprintf("s%03d-%d", i, k), time.Duration(1+r.IntN(6))*time.Minute, float64(1+r.IntN(4)), uint64(6+r.IntN(12)), "linux")
				s.v.Work = contract.WorkKey(fmt.Sprintf("small%d", r.IntN(4)))
				w.submit(s)
			}
		}
		for i := range 20 {
			feed(1000 + i)
			w.step(t, 30*time.Second)
		}
		big := work("big", 10*time.Minute, 12, 60, "linux")
		w.peaks["big/linux/arm64/cpu/0"] = [2]uint64{60 * gb, 0}
		w.submit(big)
		for _, j := range w.jobs { // everything submitted later ranks behind it
			if j.v.ID != "big" && j.on == nil && !j.ended {
				j.v.Queued = w.now.Add(time.Second)
			}
		}
		w.drive(t, "big", 30*time.Minute, feed)
	})
}

// Production starts at once on a full cluster, and what it displaces is the
// least work that makes the room.
func TestProductionStartsAtOnce(t *testing.T) {
	t.Parallel()
	seeds(t, 100, func(t *testing.T, seed uint64) {
		r := rand.New(rand.NewPCG(seed, 11))
		w := randomWorld(r)
		for i := range 80 {
			j := randomJob(r, fmt.Sprintf("j%02d", i))
			if j.v.Class == "production" {
				j.v.Class = "experiment"
			}
			w.submit(j)
		}
		for range 5 + r.IntN(20) {
			w.step(t, 10*time.Second)
		}
		m := w.machines[r.IntN(len(w.machines))]
		p := work("prod", time.Hour, float64(m.Inventory.LogicalCPUs)/2, m.Inventory.RAMBytes/gb/2, m.Inventory.Kind.OS)
		p.v.Class = "production"
		p.v.Variants[0].FirstRunHost = m.Inventory.RAMBytes / 2
		w.submit(p)
		for from := w.now; p.begun.IsZero(); { // the queue plans every second
			if w.step(t, 5*time.Second); w.now.Sub(from) > 30*time.Second {
				t.Fatalf("seed %d: production has not started after %v", seed, w.now.Sub(from))
			}
		}
	})
}

// With one place and two takers, the higher rank gets it.
func TestHigherRankGetsThePlace(t *testing.T) {
	t.Parallel()
	for _, higher := range []func(*truth){
		func(j *truth) { j.v.Priority = "urgent" },
		func(j *truth) { j.v.Class = "interactive" },
		func(j *truth) { j.v.Queued = t0.Add(-time.Hour) },
		func(j *truth) { j.v.Stage = 2 },
		func(j *truth) { d := t0.Add(time.Hour); j.v.Deadline = &d },
		func(j *truth) { j.v.Project = "used-less" },
	} {
		w := newWorld(box("a", 4, 16, "linux"))
		w.usage["p"] = 100
		w.submit(work("x", time.Minute, 4, 12, "linux"), work("y", time.Minute, 4, 12, "linux"))
		higher(w.jobs["y"])
		for _, id := range []string{"x", "y"} {
			w.jobs[id].v.Variants[0].FirstRunHost = 12 * gb
		}
		if pl := w.step(t, time.Second); len(pl.Starts) != 1 || pl.Starts[0].Job != "y" {
			t.Fatalf("started %+v, want y first", pl.Starts)
		}
	}
}

func TestPlacementRefusalRespectsMinimumCores(t *testing.T) {
	w := newWorld(box("a", 4, 16, "linux"))
	first := work("first", time.Minute, 4, 1, "linux")
	second := work("second", time.Minute, 4, 1, "linux")
	first.v.Queued = t0.Add(-time.Second)
	second.v.Work, second.v.MemoryWork = first.v.Work, first.v.MemoryWork
	first.v.Variants[0].MinCPUCores = 8
	second.v.Variants[0].MinCPUCores = 4
	for _, j := range []*truth{first, second} {
		j.v.Variants[0].FirstRunHost = gb
	}
	w.submit(first, second)
	pl := New().Plan(w.snapshot())
	if len(pl.Starts) != 1 || pl.Starts[0].Job != second.v.ID || !strings.Contains(pl.Reasons[first.v.ID].Detail, "at least 8 cores") {
		t.Fatalf("starts %+v, reasons %+v", pl.Starts, pl.Reasons)
	}
}

// Work runs somewhere slow rather than wait, and moves once somewhere faster
// has room and the move pays for itself. It does not move back.
func TestRunningWorkMovesOnlyWhenItPays(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		faster float64
		moves  int
	}{{8, 1}, {1.02, 0}} {
		w := newWorld(box("fast", 4, 16, "linux"), box("slow", 4, 16, "linux"))
		w.speed["fast"] = c.faster
		first, second := work("first", 20*time.Minute, 4, 4, "linux"), work("second", 20*time.Minute, 4, 4, "linux")
		for _, j := range []*truth{first, second} {
			j.v.Work, j.v.MemoryWork, j.v.Resumable = "same", "same", true
			for _, m := range w.machines {
				took := time.Duration(float64(j.run[0]) / w.fast(m.ID))
				w.seen[w.key(j, 0, m.ID)] = contract.Estimate{Duration: took, Spread: took / 20, Success: 1, Samples: 20, Cores: 4, SaveTime: time.Second}
			}
		}
		w.submit(first, second)
		if pl := w.step(t, 10*time.Second); len(pl.Starts) != 2 {
			t.Fatalf("a slow machine stood idle: %+v", pl.Starts)
		}
		for !first.ended || !second.ended {
			w.step(t, 10*time.Second)
		}
		if w.stops != c.moves {
			t.Fatalf("%gx faster: %d moves, want %d", c.faster, w.stops, c.moves)
		}
	}
}

// Many jobs that can move at once each go where they are done sooner, and none
// is sent back to a machine it left, although places open all the time.
func TestMovableWorkIsNotShuffled(t *testing.T) {
	t.Parallel()
	for seed := range uint64(2) {
		r := rand.New(rand.NewPCG(seed, 5))
		w := newWorld(box("a", 8, 64, "linux"), box("b", 12, 64, "linux"), box("c", 10, 32, "linux"))
		w.speed["b"], w.speed["c"] = 1.5, 3
		for i := range 40 {
			j := work(fmt.Sprintf("j%02d", i), time.Duration(5+r.IntN(115))*time.Minute, float64(1+r.IntN(4)), uint64(1+r.IntN(6)), "linux")
			j.v.Resumable = true // stopped, it carries on where it was
			w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, 0}
			off := 0.7 + 0.6*r.Float64()
			for _, m := range w.machines {
				took := time.Duration(float64(j.run[0]) / w.fast(m.ID) * off)
				w.seen[w.key(j, 0, m.ID)] = contract.Estimate{Duration: took, Spread: took / 10, Success: 1, Samples: 9, Cores: j.cores, SaveTime: contract.Unknown, FetchRate: 60e6}
			}
			w.submit(j)
		}
		left, moves := map[string][]string{}, 0
		for w.busy() {
			on := map[string]string{}
			for id, j := range w.jobs {
				if j.on != nil {
					j.on.CanMove, on[id] = contract.MoveProgram, j.on.Machine
				}
			}
			for _, x := range w.step(t, 10*time.Second).Stops {
				if id := x.Ref.Job; x.Cause == contract.StopMove {
					moves++
					if left[id] = append(left[id], on[id]); slices.Contains(left[id], x.To) {
						t.Errorf("seed %d: %s was on %v and goes to %s", seed, id, left[id], x.To)
					}
				}
			}
		}
		if moves == 0 {
			t.Errorf("seed %d: nothing moved", seed)
		}
	}
}

// A machine that someone works on gets a job only when no other can start it
// about as soon. That makes a job wait once, for a tenth of its run at most,
// and never production.
func TestAMachineSomeoneWorksOnIsTheLastChoice(t *testing.T) {
	t.Parallel()
	t.Run("interactive role", func(t *testing.T) { checkLastChoice(t, false) })
	t.Run("agent host", func(t *testing.T) { checkLastChoice(t, true) })
}
func checkLastChoice(t *testing.T, agents bool) {
	for name, c := range map[string]struct {
		class  string
		ram    uint64
		left   time.Duration // the other machine is busy this long
		queued time.Duration // and the job has waited so long
		starts string
	}{
		"a slower machine is free":        {starts: "node"},
		"one is free in a moment":         {left: 5 * time.Minute},
		"but it waited for that already":  {left: 5 * time.Minute, queued: 6 * time.Minute, starts: "mine"},
		"none is for a while":             {left: 20 * time.Minute, starts: "mine"},
		"it fits nowhere else":            {ram: 40, starts: "mine"},
		"production is done sooner there": {class: "production", starts: "mine"},
		"and never waits":                 {class: "production", left: time.Second, starts: "mine"},
	} {
		w := newWorld(box("mine", 8, 64, "linux"), box("node", 8, 16, "linux"))
		w.speed["mine"] = 2
		if agents {
			w.machines[0].AgentHost = true
		} else {
			w.machines[0].Role = "interactive"
		}
		add := func(j *truth) {
			w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, 0}
			for _, m := range w.machines {
				took := time.Duration(float64(j.run[0]) / w.fast(m.ID))
				w.seen[w.key(j, 0, m.ID)] = contract.Estimate{Duration: took, Spread: took / 20, Success: 1, Samples: 9, Cores: j.cores, SaveTime: contract.Unknown}
			}
			w.submit(j)
		}
		if c.left > 0 {
			busy := work("busy", 10*time.Hour, 8, 12, "linux")
			busy.v.Class, busy.v.PinHost, busy.v.WallTime = "interactive", "node", 11*time.Hour
			add(busy)
			w.step(t, 10*time.Hour-c.left)
		}
		j := work("job", 2*time.Hour, 4, max(c.ram, 4), "linux")
		j.v.Class = cmp.Or(c.class, j.v.Class)
		add(j)
		j.v.Queued = w.now.Add(-c.queued)
		s := w.snapshot()
		pl, got := New().Plan(s), ""
		mustHold(t, s, pl)
		for _, st := range pl.Starts {
			got = st.Machine
			if agents && c.class == "" && !strings.Contains(st.HostChoice, "agent host") {
				t.Errorf("%s: missing placement reason: %+v", name, st)
			}
		}
		if agents && c.starts == "" {
			if !strings.Contains(pl.Reasons["job"].Detail, "agent host") {
				t.Fatalf("missing wait explanation: %+v", pl.Reasons)
			}
			j.v.Opening = pl.Openings["job"]
			j.v.Queued = w.now.Add(-time.Hour)
			if next := New().Plan(w.snapshot()); len(next.Starts) != 0 {
				t.Fatalf("abandoned a near opening: %+v", next.Starts)
			}
		}
		if agents && c.starts == "node" {
			s.Machines[0].AgentHost = false
			if normal := New().Plan(s); len(normal.Starts) != 1 || normal.Starts[0].Machine != "mine" || normal.Starts[0].HostChoice != "" {
				t.Fatalf("after unmark: %+v", normal.Starts)
			}
		}
		if got != c.starts {
			t.Errorf("%s: started on %q, want %q: %+v", name, got, c.starts, pl.Reasons["job"])
		}
	}
}

// An experiment that was planned after a production job took the room that had
// just been cleared for it, and sent it to a machine that had to build first.
func TestLowerWorkDoesNotPutOffAStart(t *testing.T) {
	t.Parallel()
	w := newWorld(box("mine", 8, 64, "linux"), box("node", 8, 16, "linux"))
	w.machines[0].Role = "interactive"
	first, second := work("first", time.Minute, 4, 12, "linux"), work("second", time.Hour, 4, 12, "linux")
	first.v.Class, second.v.Excluded = "production", []string{"mine"}
	for _, j := range []*truth{first, second} {
		w.submit(j)
		w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, 0}
		for m, ready := range map[string]time.Duration{"mine": 95 * time.Second, "node": 0} {
			w.seen[w.key(j, 0, m)] = contract.Estimate{Duration: 10 * time.Minute, Spread: 10 * time.Minute, Setup: ready, Success: 1, Cores: 4, SaveTime: contract.Unknown}
		}
	}
	s := w.snapshot()
	pl := New().Plan(s)
	mustHold(t, s, pl)
	if len(pl.Starts) != 1 || pl.Starts[0].Job != "first" || pl.Starts[0].Machine != "node" {
		t.Fatalf("starts %+v, want first on node", pl.Starts)
	}
}

// Work shares a card unless device faults there cost more than sharing gains.
// Once a shared run has faulted, production shares only if the record shows
// sharing as safe as not.
func TestMaintenanceRecoveryCommands(t *testing.T) {
	w := newWorld(box("worker", 8, 32, "linux", gpu("cuda:0", "cuda", 16)))
	j := onGPU(work("render", time.Hour, 2, 4, "linux"), "cuda", 8)
	w.submit(j)
	host := &w.machines[0]
	host.Off = "maintenance"
	if r := New().Plan(w.snapshot()).Reasons[j.v.ID]; r.Next != "myce host on worker" {
		t.Errorf("host maintenance recovery: %+v", r)
	}
	host.Off = ""
	host.DevicesOff = map[string]string{"cuda:0": "maintenance"}
	if r := New().Plan(w.snapshot()).Reasons[j.v.ID]; r.Next != "myce host on worker cuda:0" {
		t.Errorf("card maintenance recovery: %+v", r)
	}
	host.Inventory.Devices[0].Fault = "driver_unavailable"
	if r := New().Plan(w.snapshot()).Reasons[j.v.ID]; !strings.Contains(r.Next, "repair") ||
		!strings.Contains(r.Next, "then run myce host on worker cuda:0") {
		t.Errorf("worker quarantine with card maintenance recovery: %+v", r)
	}
}

func TestSharingACardHasToBeWorthItsFaults(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		class  string
		record contract.Sharing
		shares bool
	}{
		{"nothing known", "experiment", contract.Sharing{Alone: 1000}, true},
		{"rare faults", "experiment", contract.Sharing{Alone: 1000, Shared: 1000, SharedFaults: 5}, true},
		{"frequent faults", "experiment", contract.Sharing{Alone: 1000, Shared: 10, SharedFaults: 6}, false},
		{"production, nothing known", "production", contract.Sharing{Alone: 1000}, true},
		{"production, one fault", "production", contract.Sharing{Alone: 1000, Shared: 100, SharedFaults: 1}, false},
		{"production, proven", "production", contract.Sharing{Alone: 1000, AloneFaults: 2, Shared: 1000, SharedFaults: 2}, true},
	} {
		w := newWorld(box("a", 32, 64, "linux", gpu("xpu:0", "xpu", 24)))
		for _, id := range []string{"first", "second"} {
			j := onGPU(work(id, time.Hour, 2, 4, "linux"), "xpu", 4)
			j.v.Class = c.class
			w.submit(j)
			w.seen[w.key(j, 0, "a")] = contract.Estimate{Duration: time.Hour, Spread: time.Minute, Success: 1, Samples: 9, Cores: 2, SaveTime: contract.Unknown, Sharing: c.record}
			w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, j.card}
		}
		if pl := w.step(t, time.Second); (len(pl.Starts) == 2) != c.shares {
			t.Errorf("%s: started %d on one card, want sharing %t", c.name, len(pl.Starts), c.shares)
		}
	}
}

// A pin to a machine or a card, and a list of allowed machines, hold for work
// that is deleted after it ran too. Only a form made to leave its pin may.
func TestPinsHold(t *testing.T) {
	t.Parallel()
	for name, leaves := range map[string]bool{"pinned": false, "allowed": false, "deleted after": false, "after a memory stop": false, "made to leave": true} {
		w := newWorld(box("home", 4, 16, "linux"), box("other", 4, 16, "linux"))
		w.submit(work("busy", time.Hour, 4, 14, "linux"), work("pinned", time.Minute, 4, 8, "linux"))
		for _, j := range w.jobs {
			j.v.PinHost, j.v.Variants[0].FirstRunHost = "home", j.ram
		}
		p := w.jobs["pinned"]
		p.v.Ephemeral = name == "deleted after"
		p.v.RAMProbeTried = name == "after a memory stop"
		switch name {
		case "allowed":
			p.v.PinHost, p.v.Allowed = "", []string{"home"}
		case "made to leave":
			away := p.v.Variants[0]
			away.Form = &contract.Form{Kind: contract.FormAway, Private: true}
			p.v.Variants, p.run = append(p.v.Variants, away), append(p.run, p.run[0])
		}
		w.step(t, time.Second)
		if got := p.on != nil && p.on.Machine == "other"; got != leaves {
			t.Errorf("%s: on another machine %t, want %t", name, got, leaves)
		}
	}
	w := newWorld(box("a", 16, 64, "linux", gpu("xpu:0", "xpu", 24), gpu("xpu:1", "xpu", 24)))
	for _, id := range []string{"first", "second"} {
		j := onGPU(work(id, time.Hour, 1, 4, "linux"), "xpu", 20)
		j.v.PinDevice, j.v.Variants[0].FirstRunHost, j.v.Variants[0].FirstRunDevice = "xpu:1", j.ram, j.card
		w.submit(j)
	}
	if pl := w.step(t, time.Second); len(pl.Starts) != 1 || pl.Starts[0].Devices[0] != "xpu:1" {
		t.Errorf("two jobs pinned to one card that holds one: %+v", pl.Starts)
	}
}

// A rebuilt form that is slower than the job's own never takes a machine from
// work made for it, however long the job has queued, and runs there otherwise.
// No job starts somewhere slow when it is about to have somewhere fast.
func TestSlowFormsTakeOnlyWhatIsLeft(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		native bool
		left   time.Duration // the job on its own machine still takes this long
		starts string
	}{
		{"nothing else wants it", false, 9 * time.Hour, "old on mac"},
		{"made for it", true, 9 * time.Hour, "native on mac"},
		{"its own machine is nearly free", false, time.Minute, ""},
	} {
		w := newWorld(box("gpu", 8, 32, "linux", gpu("cuda:0", "cuda", 16)), box("mac", 8, 32, "darwin", gpu("metal:0", "metal", 32)))
		w.machines[1].Inventory.Forms = []string{contract.FormGPU}
		seen := func(j *truth, vi int, on string, took time.Duration) {
			w.seen[w.key(j, vi, on)] = contract.Estimate{Duration: took, Spread: took / 20, Success: 1, Samples: 5, Cores: 2, SaveTime: contract.Unknown, FormLeft: 9}
		}
		busy := onGPU(work("busy", 10*time.Hour, 2, 4, "linux"), "cuda", 14)
		seen(busy, 0, "gpu", 10*time.Hour)
		w.submit(busy)
		w.step(t, 10*time.Hour-c.left)
		old := onGPU(work("old", time.Hour, 2, 4, "linux"), "cuda", 14)
		rebuilt := old.v.Variants[0]
		rebuilt.Target = contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "metal"}
		rebuilt.Form = &contract.Form{Kind: contract.FormGPU, From: "cuda", Check: true}
		old.v.Variants, old.run = append(old.v.Variants, rebuilt), append(old.run, 3*time.Hour)
		seen(old, 0, "gpu", time.Hour)
		seen(old, 1, "mac", 3*time.Hour)
		w.submit(old)
		if c.native {
			w.now = w.now.Add(time.Second)
			n := onGPU(work("native", time.Hour, 2, 4, "darwin"), "metal", 14)
			n.v.Variants[0].Exclusive = true
			seen(n, 0, "mac", time.Hour)
			w.submit(n)
		}
		var got []string
		for _, s := range New().Plan(w.snapshot()).Starts {
			got = append(got, s.Job+" on "+s.Machine)
		}
		if strings.Join(got, ", ") != c.starts {
			t.Errorf("%s: started %q, want %q", c.name, got, c.starts)
		}
	}
}

// An added engine never keeps a job waiting: whatever would start without it
// starts beside it, or the engine is told to leave. It does get to run.
func TestAddedEnginesGiveWay(t *testing.T) {
	t.Parallel()
	ran := 0
	for seed := range uint64(150) {
		r := rand.New(rand.NewPCG(seed, 49))
		w := randomWorld(r)
		engine := randomJob(r, "engine")
		engine.v.Class, engine.v.Preemptible, engine.v.Replica, engine.v.Spare, engine.run = "interactive", true, true, true, []time.Duration{1000 * time.Hour}
		engine.v.Variants, engine.v.WallTime = engine.v.Variants[:1], 0
		w.submit(engine)
		for step := range 40 {
			if step%4 == 0 {
				w.submit(randomJob(r, fmt.Sprintf("j%02d", step)))
			}
			with := New().Plan(w.snapshot())
			order := w.order
			w.order = order[1:]
			alone := New().Plan(w.snapshot())
			w.order = order
			leaves := engine.on != nil && engine.on.Stopping || slices.ContainsFunc(with.Stops, func(s contract.Stop) bool { return s.Ref.Job == "engine" })
			for _, st := range alone.Starts {
				// Other work that ends as soon as the engine could leave will do.
				if by := with.Reasons[st.Job].By; by != nil && !by.After(w.now.Add(2*w.machines[0].Allowance)) {
					continue
				}
				if !leaves && !slices.ContainsFunc(with.Starts, func(o contract.Start) bool { return o.Job == st.Job }) {
					t.Fatalf("seed %d, step %d: the engine keeps %s from starting on %s: %+v", seed, step, st.Job, st.Machine, with.Reasons[st.Job])
				}
			}
			if engine.on != nil {
				ran++
			}
			w.step(t, 30*time.Second)
		}
	}
	if ran < 1000 {
		t.Fatalf("the engine ran in only %d steps", ran)
	}
}

// A Linux job on a Mac is the same program with its own machine's files, so
// it is placed there like anywhere else and nothing has to be proven first.
// One that a guest refused is not sent to a guest again.
func TestAJobFollowsItsFilesToABorrowedLane(t *testing.T) {
	t.Parallel()
	w := newWorld(box("home", 4, 16, "linux"), box("mac", 10, 16, "darwin"))
	mac := &w.machines[1].Inventory
	mac.Lanes = []contract.ExecutionLane{{Kind: mac.Kind}, {Kind: w.machines[0].Inventory.Kind, From: "home"}}
	refused := work("refused", time.Hour, 4, 1, "linux")
	refused.v.NoGuest, refused.v.Allowed = "it looks for /mnt/data", []string{"mac"}
	w.submit(refused, work("one", time.Hour, 4, 1, "linux"), work("two", time.Hour, 4, 1, "linux"))
	on := map[string]string{}
	for _, s := range New().Plan(w.snapshot()).Starts {
		on[s.Machine] = s.Job
	}
	if len(on) != 2 || on["mac"] == "refused" {
		t.Fatalf("the machines run %v, want one and two", on)
	}

	// Only the guest can run this target. A donor would keep the recipe.
	private := work("private", time.Hour, 2, 1, "linux").v
	private.Ephemeral = true
	private.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "locked", LockFile: "uv.lock"}
	s := w.snapshot()
	s.Machines, s.Jobs = s.Machines[1:], []contract.JobView{private}
	if p := New().Plan(s); len(p.Starts) != 0 || !strings.Contains(p.Reasons[private.ID].Detail, "private environment") {
		t.Fatalf("private job got starts %+v, reason %+v", p.Starts, p.Reasons[private.ID])
	}
}

// An unproven form never carries a job's result. Work that comes back has it
// tried on room nothing else wants, once, and real work takes that room at once.
func TestUnprovenFormsAreOnlyTried(t *testing.T) {
	t.Parallel()
	w := newWorld(box("gpu", 8, 32, "linux", gpu("cuda:0", "cuda", 16)), box("mac", 8, 32, "darwin", gpu("metal:0", "metal", 16)))
	w.machines[1].Inventory.Forms = []string{contract.FormGPU}
	j := onGPU(work("train", time.Hour, 2, 4, "linux"), "cuda", 8)
	rebuilt := j.v.Variants[0]
	rebuilt.Target = contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "metal"}
	rebuilt.Form = &contract.Form{Kind: contract.FormGPU, From: "cuda", Check: true}
	j.v.Variants, j.run = append(j.v.Variants, rebuilt), append(j.run, 2*time.Hour)
	w.submit(j)
	if pl := New().Plan(w.snapshot()); len(pl.Trials) != 0 {
		t.Fatalf("tried a form for work seen once: %+v", pl.Trials)
	}
	w.seen[w.key(j, 0, "gpu")] = contract.Estimate{Duration: time.Hour, Spread: time.Minute, Success: 1, Samples: 3, Cores: 2, SaveTime: contract.Unknown}
	s := w.snapshot()
	pl := New().Plan(s)
	if len(pl.Starts) != 1 || pl.Starts[0].Machine != "gpu" || len(pl.Trials) != 1 || pl.Trials[0].Machine != "mac" {
		t.Fatalf("starts %+v, trials %+v", pl.Starts, pl.Trials)
	}
	// The trial runs. A real job that fills that machine takes its place.
	trial := contract.RunningAttempt{Ref: contract.AttemptRef{Job: "train", Attempt: 9}, Variant: 1, Machine: "mac", Devices: []string{"metal:0"}, Cores: 2,
		Expected: pl.Trials[0].Expected, StartedAt: t0.Add(-time.Hour), Trial: true, Class: "experiment"}
	s.Machines[1].Running = []contract.RunningAttempt{trial}
	real := work("real", time.Hour, 8, 30, "darwin")
	real.v.Variants[0].FirstRunHost = 30 * gb
	s.Jobs = append(s.Jobs, real.v)
	pl = New().Plan(s)
	if len(pl.Stops) != 1 || pl.Stops[0].Ref != trial.Ref || len(pl.Trials) != 0 {
		t.Fatalf("stops %+v, trials %+v", pl.Stops, pl.Trials)
	}
	// It does so too once its own job has finished and gone, and however soon it would end.
	s.Jobs, s.Machines[1].Running[0].StartedAt = s.Jobs[len(s.Jobs)-1:], s.Now
	if pl = New().Plan(s); len(pl.Stops) != 1 || pl.Stops[0].Ref != trial.Ref {
		t.Fatalf("a trial nobody waits for keeps its room: %+v", pl.Reasons["real"])
	}
}

// Nothing about other jobs, tried or real, changes what production gets.
func TestProductionIsSizedByItself(t *testing.T) {
	t.Parallel()
	for _, source := range []contract.MemorySource{contract.MemoryCapacity, contract.MemoryMedian, contract.MemoryDeclared} {
		var want map[string]uint64
		for _, kind := range []uint64{0, 1, 20, 40, 80} {
			w := newWorld(box("gpu", 8, 64, "linux", gpu("cuda:0", "cuda", 24)))
			j := onGPU(work("prod", time.Hour, 2, 4, "linux"), "cuda", 8)
			j.v.Class = "production"
			w.submit(j)
			s := w.snapshot()
			for k, e := range s.Jobs[0].Estimates {
				e.HostSource, e.CardSource, e.KindHost, e.KindCard = source, source, kind*gb, kind*gb
				s.Jobs[0].Estimates[k] = e
			}
			pl := New().Plan(s)
			if len(pl.Starts) != 1 {
				t.Fatalf("%s, kind of %d GiB: production waits: %+v", source, kind, pl.Reasons)
			}
			if want == nil {
				want = pl.Starts[0].Expected
			}
			if !reflect.DeepEqual(pl.Starts[0].Expected, want) {
				t.Errorf("%s, kind of %d GiB: production gets %v, and %v alone", source, kind, pl.Starts[0].Expected, want)
			}
		}
	}
}

// A trial needs its environment first. It is rebuilt where nothing waits,
// charged to no job, on one machine, and gives way to work that comes.
func TestATrialsEnvironmentIsRebuilt(t *testing.T) {
	t.Parallel()
	w := newWorld(box("gpu", 8, 32, "linux", gpu("cuda:0", "cuda", 16)), box("mac1", 8, 32, "darwin", gpu("metal:0", "metal", 16)), box("mac2", 8, 32, "darwin", gpu("metal:0", "metal", 16)))
	for i := range w.machines {
		w.machines[i].Inventory.Forms, w.machines[i].Prewarm = []string{contract.FormGPU}, true
	}
	j := onGPU(work("train", time.Hour, 2, 4, "linux"), "cuda", 8)
	j.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "written"}
	w.machines[0].Ready = []string{"written"}
	rebuilt := j.v.Variants[0]
	rebuilt.Target = contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "metal"}
	rebuilt.Form = &contract.Form{Kind: contract.FormGPU, From: "cuda", Check: true}
	rebuilt.Environment = &contract.EnvironmentRecipe{Key: "rebuilt", Retarget: true}
	j.v.Variants, j.run = append(j.v.Variants, rebuilt), append(j.run, 2*time.Hour)
	w.submit(j)
	w.seen[w.key(j, 0, "gpu")] = contract.Estimate{Duration: time.Hour, Spread: time.Minute, Success: 1, Samples: 3, Cores: 2, SaveTime: contract.Unknown}
	s := w.snapshot()
	pl := New().Plan(s)
	b := pl.Build("mac1", "rebuilt")
	if len(pl.Starts) != 1 || len(pl.Trials) != 0 || b == nil || len(pl.Builds["mac2"]) != 0 ||
		b.Form == nil || b.Form.Variant != contract.VariantKey(rebuilt) || len(b.Jobs) != 0 || b.Lead == "" {
		t.Fatalf("starts %+v, trials %+v, build %+v of %v", pl.Starts, pl.Trials, b, pl.Builds)
	}
	// No speculative ordinary build on a machine with production.
	s.Machines[1].PendingProduction = true
	if got := New().Plan(s); got.Build("mac1", "rebuilt") != nil || got.Build("mac2", "rebuilt") == nil {
		t.Fatalf("trial beside production: %+v", got.Builds)
	}
	s.Machines[1].PendingProduction = false
	// While it is being built, no other machine starts on it and it may finish.
	s.Machines[1].Environments = map[string]contract.EnvironmentPreparation{"rebuilt": {State: contract.EnvironmentBuilding}}
	if pl = New().Plan(s); pl.Build("mac1", "rebuilt") == nil || len(pl.Builds["mac2"]) != 0 || !slices.Contains(pl.Quiet, "mac1") {
		t.Fatalf("builds %+v, quiet %v", pl.Builds, pl.Quiet)
	}
	lost := s
	lost.Machines = slices.Clone(s.Machines)
	lost.Machines[1].Fresh, lost.Machines[1].Silent = false, true
	if pl = New().Plan(lost); pl.Build("mac2", "rebuilt") != nil {
		t.Fatal("another rebuild while the first machine is briefly silent")
	}
	lost.Machines[1].Lost = true
	if pl = New().Plan(lost); pl.Build("mac2", "rebuilt") == nil {
		t.Fatal("no rebuild after losing the first machine")
	}
	// While its trial runs, it holds the memory it was given.
	running := w.snapshot()
	running.Machines[1].Running = []contract.RunningAttempt{{Ref: contract.AttemptRef{Job: "train", Attempt: 1}, Variant: 1, Trial: true, Guessed: true,
		Devices: []string{"metal:0"}, Expected: map[string]uint64{"ram": 8 * gb}, StartedAt: running.Now.Add(-time.Minute)}}
	if h := newPass(&running).machines[1].holds; len(h) != 1 || h[0].need["ram"] != int64(8*gb) || h[0].r.width != 1 {
		t.Fatalf("a running trial is charged %+v", h)
	}
	// A job that could use that machine, and waits, ends it.
	real := work("real", time.Hour, 8, 40, "darwin")
	real.v.Variants[0].MinHostBytes = 20 * gb
	busy := s
	busy.Jobs = append(slices.Clone(s.Jobs), real.v)
	for i := range busy.Machines {
		busy.Machines[i].Sample.Pools = slices.Clone(busy.Machines[i].Sample.Pools)
		busy.Machines[i].Sample.Pools[0].FreeBytes = gb / 4
	}
	if pl = New().Plan(busy); slices.Contains(pl.Quiet, "mac1") || pl.Build("mac1", "rebuilt") != nil {
		t.Fatalf("the rebuild goes on while %q waits: starts %+v, builds %+v, quiet %v", "real", pl.Starts, pl.Builds, pl.Quiet)
	}
	// Once built, it is tried. A rebuild that just failed is not repeated yet.
	s = w.snapshot()
	s.Machines[2].Ready = []string{"rebuilt"}
	if pl = New().Plan(s); len(pl.Trials) != 1 || pl.Trials[0].Machine != "mac2" {
		t.Fatalf("trials %+v, builds %+v", pl.Trials, pl.Builds)
	}
	for name, serve := range map[string]func(*contract.JobView){
		"replica": func(j *contract.JobView) { j.Replica = true }, "resident": func(j *contract.JobView) { j.ResidentStage = true },
		"interactive": func(j *contract.JobView) { j.Class, j.WallTime = "interactive", 0 },
	} {
		s = w.snapshot()
		s.Machines[2].Ready = []string{"rebuilt"}
		for i := range s.Jobs {
			serve(&s.Jobs[i])
		}
		if pl = New().Plan(s); len(pl.Trials) != 0 || len(pl.Builds) != 0 {
			t.Fatalf("%s: a check that never ends: %+v, builds %+v", name, pl.Trials, pl.Builds)
		}
	}
	s = w.snapshot()
	for k, e := range s.Jobs[0].Estimates {
		e.TryAfter = s.Now.Add(time.Minute)
		s.Jobs[0].Estimates[k] = e
	}
	if pl = New().Plan(s); len(pl.Builds) != 0 || len(pl.Trials) != 0 {
		t.Fatalf("tried again at once: builds %+v, trials %+v", pl.Builds, pl.Trials)
	}
}

func BenchmarkPlan(b *testing.B) {
	for _, n := range []int{500, 5000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			r := rand.New(rand.NewPCG(1, 2))
			w := randomWorld(r)
			for len(w.machines) < 12 {
				w.machines = append(w.machines, randomWorld(r).machines...)
			}
			for i := range w.machines {
				w.machines[i].ID = fmt.Sprintf("m%d", i)
			}
			for i := range n {
				w.submit(randomJob(r, fmt.Sprintf("j%05d", i)))
			}
			w.obey(New().Plan(w.snapshot()))
			w.now = w.now.Add(time.Minute)
			s := w.snapshot()
			for b.Loop() {
				New().Plan(s)
			}
		})
	}
}

// A job nobody has measured takes what others of its kind have needed. A
// program rebuilt for another GPU is not tried where that does not fit, and
// production never runs in one, shown or not.
func TestAKindSizesItsNextJob(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		mac    uint64
		stated uint64
		class  string
		shown  bool
		wants  string
		past   uint64 // the rebuilt form ran out of memory at this much
	}{
		{"fits", 64, 0, "experiment", false, "trial", 0},
		{"more than the machine has", 16, 0, "experiment", false, "", 0},
		{"ran out at less than the machine has", 48, 0, "experiment", false, "trial", 30},
		{"ran out at all the machine has", 32, 0, "experiment", false, "", 32},
		{"more than was stated", 16, 4, "experiment", false, "", 0},
		{"shown, more than the machine has", 16, 4, "experiment", true, "", 0},
		{"shown", 64, 4, "experiment", true, "start", 0},
		{"production, unproven", 64, 4, "production", false, "", 0},
		{"production, shown", 64, 4, "production", true, "", 0},
	} {
		w := newWorld(box("gpu", 8, 32, "linux", gpu("cuda:0", "cuda", 24)), box("mac", 8, c.mac, "darwin", gpu("metal:0", "metal", c.mac)))
		mac := &w.machines[1]
		mac.Inventory.Forms, mac.Inventory.Kind.MemoryLayout, mac.Inventory.Devices[0].Unified = []string{contract.FormGPU}, "unified", true
		mac.Sample.Pools = mac.Sample.Pools[:1]
		w.submit(onGPU(work("busy", time.Hour, 1, 4, "linux"), "cuda", 20))
		w.jobs["busy"].v.Class, w.jobs["busy"].v.Variants[0].Exclusive = "production", true
		w.step(t, time.Minute)
		j := onGPU(work("next", time.Hour, 2, 6, "linux"), "cuda", 18)
		j.v.Class, j.v.Variants[0].FirstRunHost = c.class, c.stated*gb
		rebuilt := j.v.Variants[0]
		rebuilt.Target = contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "metal"}
		rebuilt.Form = &contract.Form{Kind: contract.FormGPU, From: "cuda", Check: true}
		j.v.Variants, j.run = append(j.v.Variants, rebuilt), append(j.run, time.Hour)
		w.submit(j)
		s := w.snapshot()
		for k, e := range s.Jobs[1].Estimates {
			if e.Samples = 3; k.Variant == 0 {
				e.KindHost, e.KindCard = 6*gb, 18*gb
			}
			if c.shown && k.Variant == 1 {
				e.FormLeft = 1
			}
			if k.Variant == 1 && c.past > 0 {
				e.KindPast, e.KindHost = c.past*gb, 2*c.past*gb
			}
			s.Jobs[1].Estimates[k] = e
		}
		pl, got := New().Plan(s), ""
		if len(pl.Trials) > 0 {
			got = "trial"
		} else if len(pl.Starts) > 0 {
			got = "start"
		}
		if got != c.wants {
			t.Errorf("%s: got %q, want %q: starts %+v, trials %+v, %+v", c.name, got, c.wants, pl.Starts, pl.Trials, pl.Reasons["next"])
		}
		if got != "" && slices.Concat(pl.Starts, pl.Trials)[0].Expected["ram"] < 24*gb {
			t.Errorf("%s: takes %v, and its kind needs 24 GiB", c.name, slices.Concat(pl.Starts, pl.Trials)[0].Expected)
		}
	}
}

// A job goes where its stated size fits, and is tried in less only when
// nothing could hold it or the wait is long, and never beside production.
func TestLessThanStatedIsALastResort(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		needs  uint64
		waited time.Duration
		beside string // class of the work on the small machine
		starts bool
	}{
		{"a bigger machine is busy", 40, 0, "", false},
		{"and stays busy", 40, 3 * time.Hour, "", true},
		{"beside production", 40, 3 * time.Hour, "production", false},
		{"beside a model someone is using", 40, 3 * time.Hour, "interactive", false},
		{"nothing could hold it", 90, 0, "", true},
	} {
		w := newWorld(box("big", 8, 64, "linux"), box("small", 8, 16, "linux"))
		holds := func(id, on, class string, ram uint64) {
			j := work(id, 9*time.Hour, 1, ram, "linux")
			j.v.Class, j.v.PinHost, j.v.Variants[0].FirstRunHost = class, on, j.ram
			w.submit(j)
		}
		holds("busy", "big", "production", 60)
		if c.beside != "" {
			holds("neighbour", "small", c.beside, 2)
		}
		w.step(t, time.Minute)
		j := work("asks", time.Hour, 1, 8, "linux")
		j.v.Variants[0].FirstRunHost = c.needs * gb
		w.submit(j)
		w.seen[w.key(j, 0, "big")] = contract.Estimate{Duration: time.Hour, Spread: time.Minute, Success: 1, Samples: 1, Cores: 1, SaveTime: contract.Unknown,
			PeakHost: c.needs * gb, HostSource: contract.MemoryDeclared}
		w.seen[w.key(w.jobs["busy"], 0, "big")] = contract.Estimate{Duration: 30 * time.Minute, Spread: time.Minute, Success: 1, Samples: 1, Cores: 1, SaveTime: contract.Unknown,
			PeakHost: 60 * gb, HostSource: contract.MemoryLearned}
		j.v.Queued = w.now.Add(-c.waited)
		pl := New().Plan(w.snapshot())
		if got := len(pl.Starts) == 1; got != c.starts {
			t.Errorf("%s: started %t, want %t: %+v", c.name, got, c.starts, pl.Reasons["asks"])
		}
	}
	// A driver keeps part of every card, so a whole card's worth never frees up.
	w := newWorld(box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 24)))
	w.machines[0].Sample.Pools[1].FreeBytes -= 40 << 20
	j := onGPU(work("whole", time.Hour, 1, 4, "linux"), "cuda", 20)
	j.v.Variants[0].FirstRunHost, j.v.Variants[0].FirstRunDevice = j.ram, 24*gb
	w.submit(j)
	if pl := New().Plan(w.snapshot()); len(pl.Starts) != 1 {
		t.Errorf("a job sized to the whole card waits: %s", pl.Reasons["whole"].Detail)
	}
}

// Low work that would start over gives way only when the job that waits gains
// more than it loses. Urgent work and production never wait for it.
func TestLowWorkIsNotThrownAwayNearItsEnd(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		ran             time.Duration
		priority, class string
		move            string // how it could go on elsewhere
		saved           bool
		saves           time.Duration // what a job like it took to save
		spare           bool          // it was submitted for idle time only
		gives           bool
	}{
		"just begun":                           {ran: time.Hour, gives: true},
		"an hour from done":                    {ran: 4 * time.Hour},
		"and has yet to show that it saves":    {ran: 4 * time.Hour, move: contract.MoveSaves},
		"but it has saved":                     {ran: 4 * time.Hour, move: contract.MoveSaves, saved: true, gives: true},
		"but a job like it has":                {ran: 4 * time.Hour, move: contract.MoveSaves, saves: time.Second, gives: true},
		"ten minutes from done":                {ran: 290 * time.Minute},
		"but it can be frozen in time":         {ran: 290 * time.Minute, move: contract.MoveProgram, gives: true},
		"but it can be frozen where it stands": {ran: 4 * time.Hour, move: contract.MoveProgram, gives: true},
		"but it is for idle time only":         {ran: 290 * time.Minute, spare: true, gives: true},
		"and other low work wants its room":    {ran: 4 * time.Hour, spare: true, priority: "low", gives: true},
		"but for urgent work":                  {ran: 4 * time.Hour, priority: "urgent", gives: true},
		"but for production":                   {ran: 4 * time.Hour, class: "production", gives: true},
	} {
		w := newWorld(box("a", 8, 16, "linux"))
		add := func(j *truth) {
			w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, 0}
			w.seen[w.key(j, 0, "a")] = contract.Estimate{Duration: j.run[0], Spread: time.Minute, Success: 1, Samples: 9, Cores: 8, SaveTime: contract.Unknown}
			w.submit(j)
		}
		low := work("low", 5*time.Hour, 8, 12, "linux")
		low.v.Priority, low.v.Preemptible, low.v.Resumable, low.v.Spare = "low", true, c.move == contract.MoveSaves, c.spare
		add(low)
		if c.saves > 0 {
			k := w.key(low, 0, "a")
			e := w.seen[k]
			e.SaveTime = c.saves
			w.seen[k] = e
		}
		w.step(t, c.ran)
		low.on.Resumable, low.on.CanMove = c.move != "", c.move // as the queue tells it
		if low.on.LastSave = (time.Time{}); c.saved {
			low.on.LastSave = w.now.Add(-time.Minute)
		}
		next := work("next", time.Minute, 8, 12, "linux")
		next.v.Priority, next.v.Class = cmp.Or(c.priority, next.v.Priority), cmp.Or(c.class, next.v.Class)
		add(next)
		if pl := New().Plan(w.snapshot()); (len(pl.Stops) == 1) != c.gives {
			t.Errorf("%s: %d stops, want it to give way %t", name, len(pl.Stops), c.gives)
		}
	}
}

// A short job every half hour does not send a job without saves back to its
// start for ever: what it lost before counts at the next stop. One that says it
// saves is believed because a job like it did, but only until it was stopped
// once and saved nothing.
func TestAJobThatNeverSavesFinishes(t *testing.T) {
	t.Parallel()
	for _, says := range []bool{false, true} {
		w := newWorld(box("a", 8, 16, "linux"))
		add := func(j *truth, save time.Duration) {
			w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, 0}
			w.seen[w.key(j, 0, "a")] = contract.Estimate{Duration: j.run[0], Spread: j.run[0] / 20, Success: 1, Samples: 9, Cores: 8, SaveTime: save}
			w.submit(j)
		}
		low := work("low", 3*time.Hour, 8, 12, "linux")
		low.v.Priority, low.v.Preemptible, low.v.Resumable, low.vain = "low", true, says, true
		add(low, time.Second)
		for i := 0; !low.ended && i < 24*60; i++ {
			if i%30 == 29 {
				add(work(fmt.Sprintf("short%d", i), time.Minute, 8, 12, "linux"), contract.Unknown)
			}
			w.step(t, time.Minute)
		}
		if !low.ended || w.thrown > 3*time.Hour {
			t.Errorf("says it saves %t: finished %t after %v, stopped %d times, %v thrown away", says, low.ended, w.now.Sub(low.v.Queued), w.stops, w.thrown)
		}
	}
}

// A machine takes a grant the plan sized from past runs, also when its own
// check-in only knows the larger size the job states.
func TestDeliveryKeepsThePlansSize(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 8, 64, "linux", gpu("xpu:0", "xpu", 24), gpu("xpu:1", "xpu", 12)))
	var engines []*truth
	for _, id := range []string{"one", "two"} {
		j := onGPU(work(id, time.Hour, 1, 4, "linux"), "xpu", 8)
		j.v.Class, j.v.Replica = "interactive", true
		j.v.Variants[0].FirstRunDevice = 40 * gb
		w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, 8 * gb}
		engines = append(engines, j)
	}
	w.submit(engines[0])
	w.step(t, time.Minute)
	w.submit(engines[1])
	s := w.snapshot()
	pl := New().Plan(s)
	if len(pl.Starts) != 1 {
		t.Fatalf("the second engine waits: %+v", pl.Reasons["two"])
	}
	for i := range s.Jobs {
		s.Jobs[i].Estimates = nil
	}
	if lacks, _ := New().(contract.Deliverer).Delivery(s.Now, s.Policy, s.Machines[0], s.Jobs).Check(pl.Starts[0]); lacks != "" {
		t.Fatalf("the check-in refuses the grant: %s", lacks)
	}
}

// A job waits for the freeze that makes room for it, and stops nothing else.
// A freeze that hangs is late soon, although the worker gives it far longer,
// and then the job has the next machine cleared, one at a time.
func TestAFreezeIsWaitedForUntilItIsLate(t *testing.T) {
	t.Parallel()
	for _, run := range []time.Duration{time.Minute, 5 * time.Minute, 20 * time.Minute, time.Hour} {
		for _, hang := range []int{0, 1, 2} {
			w := newWorld(box("a", 8, 16, "linux"), box("b", 8, 16, "linux"), box("c", 8, 16, "linux"))
			add := func(j *truth) {
				w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, 0}
				for _, m := range w.machines {
					w.seen[w.key(j, 0, m.ID)] = contract.Estimate{Duration: j.run[0], Spread: j.run[0] / 20, Success: 1, Samples: 9, Cores: 8, SaveTime: contract.Unknown}
				}
				w.submit(j)
			}
			lows := []*truth{work("low0", 5*time.Hour, 8, 12, "linux"), work("low1", 5*time.Hour, 8, 12, "linux"), work("low2", 5*time.Hour, 8, 12, "linux")}
			for _, low := range lows {
				low.v.Priority, low.v.Preemptible, low.save = "low", true, 40*time.Second
				add(low)
			}
			w.step(t, time.Hour)
			for _, low := range lows {
				low.on.Resumable, low.on.CanMove = true, contract.MoveProgram
			}
			prod := work("prod", run, 8, 12, "linux")
			prod.v.Class = "production"
			add(prod)
			hung := 0
			for prod.on == nil && w.now.Sub(prod.v.Queued) < 20*time.Minute {
				w.step(t, 5*time.Second)
				for _, low := range lows {
					if low.on != nil && low.on.Stopping && low.save < time.Hour && hung < hang {
						hung++
						low.save, low.leaves = time.Hour, w.now.Add(time.Hour)
					}
				}
			}
			waited := w.now.Sub(prod.v.Queued)
			if w.stops != 1+hang || prod.on == nil || waited > time.Duration(1+hang)*time.Minute {
				t.Errorf("a run of %v with %d freezes hanging: %d stops, waited %v", run, hang, w.stops, waited)
			}
		}
	}
}

// Pulling a computer frees its work at once, also work that was on its way
// to another: that room is the job's own, and must not keep it out.
func TestAMachineThatVanishesLetsGo(t *testing.T) {
	t.Parallel()
	for _, moving := range []bool{false, true} {
		w := newWorld(box("gone", 8, 16, "linux"), box("here", 8, 16, "linux"))
		j := work("job", 2*time.Hour, 6, 12, "linux")
		j.v.Resumable, j.v.Variants[0].FirstRunHost = true, j.ram
		w.submit(j)
		s := w.snapshot()
		lost := contract.RunningAttempt{Ref: contract.AttemptRef{Job: "job", Attempt: 1}, Machine: "gone", Cores: 6, Expected: map[string]uint64{"ram": j.ram},
			StartedAt: t0.Add(-time.Hour), Resumable: true, Class: "experiment", Stopping: true, Inactive: true, ReleaseBy: t0.Add(time.Minute)}
		if moving {
			lost.StopTo = "here"
		}
		s.Machines[0].Fresh, s.Machines[0].Silent, s.Machines[0].Running = false, true, []contract.RunningAttempt{lost}
		if pl := New().Plan(s); len(pl.Starts) != 1 || pl.Starts[0].Machine != "here" {
			t.Errorf("moving %t: the job waits beside an empty machine: %+v", moving, pl.Reasons["job"])
		}
	}
	// Nothing is ordered off a machine that cannot hear it.
	w := newWorld(box("slow", 8, 16, "linux"), box("fast", 8, 16, "linux"))
	w.speed["fast"] = 9
	j := work("job", 9*time.Hour, 6, 12, "linux")
	j.v.Resumable, j.v.PinHost = true, "slow"
	w.submit(j)
	w.step(t, time.Minute)
	j.v.PinHost = ""
	for on, d := range map[string]time.Duration{"slow": 9 * time.Hour, "fast": time.Hour} {
		w.seen[w.key(j, 0, on)] = contract.Estimate{Duration: d, Spread: time.Minute, Success: 1, Samples: 5, Cores: 6, SaveTime: time.Second}
	}
	for _, silent := range []bool{false, true} {
		s := w.snapshot()
		s.Machines[0].Silent, s.Machines[0].Fresh = silent, !silent
		if pl := New().Plan(s); (len(pl.Stops) == 0) != silent {
			t.Errorf("silent %t: stops %+v", silent, pl.Stops)
		}
	}
}

// Another worker on a Mac takes its accounts from the same ones. A job sent
// there without one is refused, and was sent again seconds later.
func TestAccountsOthersTookAreNotFree(t *testing.T) {
	mac, other := box("a", 8, 32, "darwin"), box("b", 4, 32, "darwin")
	mac.Inventory.DarwinJobSlots, mac.Sample.DarwinJobsTaken = 2, 2
	on := func(ms ...contract.MachineView) (string, contract.Reason) {
		w := newWorld(ms...)
		w.submit(work("j", time.Hour, 1, 1, "darwin"))
		pl := New().Plan(w.snapshot())
		if len(pl.Starts) == 0 {
			return "", pl.Reasons["j"]
		}
		return pl.Starts[0].Machine, contract.Reason{}
	}
	if m, why := on(mac); m != "" || !strings.Contains(why.Detail, "job accounts are in use") {
		t.Fatalf("started on %q without an account: %+v", m, why)
	}
	if m, _ := on(mac, other); m != "b" {
		t.Fatalf("started on %q, not where there is room", m)
	}
	mac.Sample.DarwinJobsTaken = 1
	if m, _ := on(mac); m != "a" {
		t.Fatal("did not start with an account free")
	}
}

// What an author calls a minimum is one. Everything else said about size only
// decides what is tried first.
func TestMinimumsHold(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		set  func(*contract.Variant)
		room bool // the machine has it once the other job ends
	}{
		{"RAM no machine has", func(v *contract.Variant) { v.MinHostBytes = 65 * gb }, false},
		{"cores no machine has", func(v *contract.Variant) { v.MinCPUCores = 9 }, false},
		{"a bigger card than any", func(v *contract.Variant) { v.MinDeviceBytes = 25 * gb }, false},
		{"two cards' worth without sharding", func(v *contract.Variant) { v.MinDeviceBytes, v.FirstRunDevice = 40*gb, 0 }, false},
		{"RAM in use", func(v *contract.Variant) { v.MinHostBytes = 60 * gb }, true},
		{"cores in use", func(v *contract.Variant) { v.MinCPUCores = 7 }, true},
		{"card in use", func(v *contract.Variant) { v.MinDeviceBytes = 20 * gb }, true},
	} {
		w := newWorld(box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 24)))
		busy := onGPU(work("busy", time.Hour, 4, 8, "linux"), "cuda", 8)
		busy.v.Class = "production"
		w.submit(busy)
		w.step(t, time.Minute)
		j := onGPU(work("job", time.Hour, 1, 4, "linux"), "cuda", 4)
		c.set(&j.v.Variants[0])
		j.v.Queued = w.now.Add(-9 * time.Hour) // however long it has waited
		w.submit(j)
		pl := New().Plan(w.snapshot())
		if why := pl.Reasons["job"]; len(pl.Starts) != 0 || (why.Code == contract.ReasonCantRunAnywhere) == c.room {
			t.Errorf("%s: starts %+v, %s: %s", c.name, pl.Starts, why.Code, why.Detail)
		}
		busy.ended, busy.on = true, nil
		pl = New().Plan(w.snapshot())
		if (len(pl.Starts) == 1) != c.room {
			t.Errorf("%s: with the machine empty it starts %t: %+v", c.name, !c.room, pl.Reasons["job"])
		}
		mustDeliver(t, w.snapshot(), pl)
	}
}

// Whatever a machine holds and however its reading looks, no plan stops
// production for memory. Its worker does, and only past what it was granted.
func TestNoPlanStopsProductionForMemory(t *testing.T) {
	t.Parallel()
	stopped := func(s contract.Snapshot, pl contract.Plan) map[string]string { // machine -> production stopped on it
		out := map[string]string{}
		for _, x := range pl.Stops {
			for _, m := range s.Machines {
				for _, a := range m.Running {
					if a.Ref == x.Ref && a.Class == "production" && x.Cause == contract.StopMemory {
						out[m.ID] = a.Ref.Job
					}
				}
			}
		}
		return out
	}
	// crowd gives every machine running work in any state, short of memory.
	crowd := func(r *rand.Rand) contract.Snapshot {
		w := randomWorld(r)
		for i := range 2 + r.IntN(4) {
			j := randomJob(r, fmt.Sprintf("waits%d", i))
			j.card *= uint64(1 + r.IntN(3))
			w.submit(j)
		}
		for i := range w.machines {
			m := &w.machines[i]
			for k := range 1 + r.IntN(4) {
				j := randomJob(r, fmt.Sprintf("%s-%d", m.ID, k))
				j.v.Class = []string{"production", "production", "experiment"}[r.IntN(3)]
				j.v.Variants[0].Target.OS = m.Inventory.Kind.OS
				j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: m.ID, Class: j.v.Class, Cores: j.cores, Resumable: j.v.Resumable,
					StartedAt: t0.Add(-time.Duration(r.IntN(3600)) * time.Second), Expected: map[string]uint64{"ram": uint64(float64(j.ram) * (0.5 + r.Float64()))},
					Guessed: r.IntN(2) == 0, Launching: r.IntN(8) == 0, Exited: r.IntN(8) == 0}
				if j.on.Guessed && r.IntN(2) == 0 {
					j.on.Known = map[string]uint64{"ram": uint64(float64(j.ram) * r.Float64())}
				}
				if j.v.Class != "production" && len(w.machines) > 1 && r.IntN(4) == 0 {
					j.on.Stopping, j.on.StopTo, j.on.ReleaseBy = true, w.machines[(i+1)%len(w.machines)].ID, t0.Add(time.Minute)
				}
				w.submit(j)
			}
		}
		s := w.snapshot()
		for i := range s.Machines {
			sample := &s.Machines[i].Sample
			ram := &sample.Pools[0]
			ram.ReserveBytes = uint64(r.IntN(5)) * gb
			ram.FreeBytes = min(ram.FreeBytes, uint64(float64(ram.ReserveBytes)*1.3*r.Float64()))
			for k := range sample.Attempts {
				sample.Attempts[k].Growth = map[string]float64{"ram": float64(r.IntN(8)) * 1e6}
			}
			if r.IntN(6) == 0 {
				sample.Attempts = sample.Attempts[1:]
			}
		}
		return s
	}
	for seed := range uint64(2000) {
		s := crowd(rand.New(rand.NewPCG(seed, 7)))
		for m, job := range stopped(s, New().Plan(s)) {
			t.Fatalf("seed %d: production %s stopped on %s", seed, job, m)
		}
	}

	run := func(id, class string, granted, uses uint64) *truth {
		j := work(id, time.Hour, 1, uses, "linux")
		j.v.Class = class
		j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: id, Attempt: 1}, Machine: "a", Class: class, Cores: 1, StartedAt: t0.Add(-time.Minute), Expected: map[string]uint64{"ram": granted * gb}}
		return j
	}
	for _, c := range []struct {
		name string
		set  func(w *world)
	}{
		{"a neighbour has just exited", func(w *world) {
			gone := run("gone", "experiment", 20, 20)
			gone.on.Exited = true
			w.submit(run("prod", "production", 10, 8), gone)
		}},
		{"work is on its way there", func(w *world) {
			w.machines = append(w.machines, box("b", 8, 32, "linux"))
			comes := run("comes", "experiment", 20, 20)
			comes.on.Machine, comes.on.Stopping, comes.on.StopTo, comes.on.ReleaseBy = "b", true, "a", t0.Add(time.Minute)
			w.submit(run("prod", "production", 8, 8), comes)
		}},
		{"work like it was smaller", func(w *world) {
			prod := run("prod", "production", 6, 6)
			prod.on.Guessed, prod.on.Known = true, map[string]uint64{"ram": 3 * gb}
			w.submit(prod)
		}},
	} {
		w := newWorld(box("a", 8, 32, "linux"))
		c.set(w)
		s := w.snapshot()
		for k := range s.Machines[0].Sample.Attempts {
			s.Machines[0].Sample.Attempts[k].Growth = map[string]float64{"ram": 1e9}
		}
		s.Machines[0].Sample.Pools[0].FreeBytes, s.Machines[0].Sample.Pools[0].ReserveBytes = 2*gb, 2*gb
		if got := stopped(s, New().Plan(s)); len(got) > 0 {
			t.Errorf("%s: production stopped", c.name)
		}
	}
}

// Cards of one make can differ in size. What waits for the larger one says so
// of the smaller, too.
func TestUnequalCards(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 24), gpu("cuda:1", "cuda", 12)))
	for _, id := range []string{"runs", "waits"} {
		j := onGPU(work(id, time.Hour, 1, 4, "linux"), "cuda", 20)
		j.v.Variants[0].FirstRunHost, j.v.Variants[0].FirstRunDevice = j.ram, j.card
		w.submit(j)
		w.step(t, time.Minute)
	}
	pl := New().Plan(w.snapshot())
	i := slices.IndexFunc(pl.DeviceFits, func(f contract.DeviceFit) bool { return f.Slot == "cuda:1" })
	if i < 0 || len(pl.DeviceFits[i].Obstacles) == 0 || !strings.Contains(pl.DeviceFits[i].Obstacles[0].Detail, "cuda:1 has 12.0 GiB") {
		t.Errorf("the smaller card is unused because of %+v", pl.DeviceFits)
	}
}

// Work whose size nobody knows shares a machine with a live chat model only
// as far as it would still fit if all of it turned out large.
func TestGuessesLeaveALiveModelItsRoom(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name     string
		chat     bool
		measured []uint64
		most     int
	}{
		{"nothing measured: one at a time", true, nil, 1},
		{"most stay small, one in ten does not", true, []uint64{2, 2, 2, 2, 2, 2, 2, 2, 12, 12}, 3},
		{"no live model: until the machine is full", false, []uint64{2, 2, 2, 2, 2, 2, 2, 2, 12, 12}, 5},
	} {
		w := newWorld(box("a", 32, 64, "linux"))
		if c.chat {
			chat := work("chat", 9*time.Hour, 1, 24, "linux")
			chat.v.Class, chat.v.Replica, chat.v.Variants[0].FirstRunHost = "interactive", true, chat.ram
			w.submit(chat)
			w.step(t, time.Minute)
		}
		for i, n := range c.measured { // finished work still in the queue
			seen := work(fmt.Sprint("seen", i), time.Hour, 1, n, "linux")
			seen.ended = true
			w.submit(seen)
			w.peaks[fmt.Sprint(seen.v.Work, "/", contract.VariantKey(seen.v.Variants[0]))] = [2]uint64{seen.ram, 0}
		}
		for i := range 6 {
			w.submit(work(fmt.Sprint("job", i), time.Hour, 1, 12, "linux"))
		}
		for range 5 { // they join as those before them stay level
			w.step(t, time.Minute)
		}
		n := 0
		for id, j := range w.jobs {
			if strings.HasPrefix(id, "job") && j.on != nil {
				n++
			}
		}
		if n != c.most {
			t.Errorf("%s: %d run, want %d", c.name, n, c.most)
		}
	}
}

// A job whose size nobody knows may use a card beside one that a bigger job
// is waiting for, if that job still fits should it turn out large.
func TestAGuessRunsBesideAClaimedCard(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 16, 64, "linux", gpu("xpu:0", "xpu", 24), gpu("xpu:1", "xpu", 24)))
	busy, big, cold := onGPU(work("busy", time.Hour, 1, 4, "linux"), "xpu", 16), onGPU(work("big", time.Hour, 1, 4, "linux"), "xpu", 22), onGPU(work("cold", time.Hour, 1, 4, "linux"), "xpu", 9)
	for _, j := range []*truth{busy, big} {
		j.v.PinDevice, j.v.Variants[0].FirstRunHost, j.v.Variants[0].FirstRunDevice = "xpu:1", j.ram, j.card
	}
	w.submit(busy)
	w.step(t, time.Minute)
	w.submit(big)
	w.step(t, time.Minute)
	w.submit(cold)
	if pl := w.step(t, time.Minute); len(pl.Starts) != 1 || pl.Starts[0].Job != "cold" || !slices.Equal(pl.Starts[0].Devices, []string{"xpu:0"}) {
		t.Errorf("starts %+v; cold waits: %+v", pl.Starts, pl.Reasons["cold"])
	}
}

// A worker that holds a job to the memory cap its author gave makes that cap
// its size.
func TestAMemoryCapIsASize(t *testing.T) {
	t.Parallel()
	for _, held := range []bool{true, false} {
		w := newWorld(box("a", 8, 16, "linux"))
		w.machines[0].Inventory.Containment = map[bool]string{true: "cgroup-v2"}[held]
		for i := range 3 {
			j := work(fmt.Sprint(i), time.Hour, 1, 6, "linux")
			j.v.RAMLimit, j.v.Variants[0].Isolation = 6*gb, "sandboxed"
			w.submit(j)
		}
		w.machines[0].Inventory.Sandbox = []string{"bwrap"}
		pl := w.step(t, time.Minute)
		capped := len(pl.Starts) > 0 && pl.Starts[0].Expected["ram"] == 6*gb && pl.Starts[0].MemorySources["ram"] == contract.MemoryHardLimit
		if capped != held || held && len(pl.Starts) != 2 {
			t.Errorf("held %t: %+v %+v", held, pl.Starts, pl.Reasons)
		}
	}
}

// Room that others were stopped for goes to the job they were stopped for,
// not to an equal that sorts ahead of it.
func TestClearedRoomGoesToItsJob(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 8, 16, "linux"))
	low := work("low", 9*time.Hour, 1, 12, "linux")
	low.v.Resumable, low.v.Variants[0].FirstRunHost = true, low.ram
	w.submit(low)
	w.step(t, time.Minute)
	for _, id := range []string{"z", "a"} { // z is served first, and a comes ahead of it by name
		j := work(id, time.Hour, 1, 12, "linux")
		j.v.Class, j.v.Variants[0].FirstRunHost = "production", j.ram
		w.submit(j)
		j.v.Queued = t0
		if pl := w.step(t, time.Second); id == "z" && (len(pl.Stops) != 1 || pl.Stops[0].For != "z") {
			t.Fatalf("stops %+v", pl.Stops)
		}
	}
	for range 5 {
		w.step(t, 10*time.Second)
	}
	if w.jobs["z"].on == nil {
		t.Errorf("a took the room that was cleared for z")
	}
}

// A machine that could give a job its stated size only once its owner's
// programs are gone does not keep it waiting for that without end.
func TestAnOwnersMemoryIsNotWaitedForForEver(t *testing.T) {
	t.Parallel()
	w := newWorld(box("laptop", 8, 16, "linux"))
	pl := &w.machines[0].Sample.Pools[0]
	pl.FreeBytes = 10 * gb
	busy := work("busy", 9*time.Hour, 1, 8, "linux")
	busy.v.Resumable, busy.v.Variants[0].FirstRunHost = true, busy.ram
	w.submit(busy)
	w.step(t, time.Minute)
	j := work("job", time.Hour, 1, 4, "linux")
	j.v.Class, j.v.Variants[0].FirstRunHost = "production", 14*gb // says far more than it needs
	w.submit(j)
	for range 30 {
		w.step(t, 10*time.Second)
	}
	if j.begun.IsZero() {
		t.Errorf("production still waits after %v: %+v", w.waited["job"], New().Plan(w.snapshot()).Reasons["job"])
	}
}

// Every slot nothing uses names what keeps the waiting work off it, and what
// would change that.
func TestUnusedRoomIsExplained(t *testing.T) {
	t.Parallel()
	mac := box("mac", 8, 32, "darwin", contract.Device{ID: "metal:0", Platform: "metal", MemoryBytes: 32 * gb, Unified: true})
	mac.Inventory.Kind.MemoryLayout = "unified"
	owned := box("owned", 8, 32, "linux")
	owned.Lending, owned.Sample.Owner.Personal = false, true
	w := newWorld(box("full", 4, 16, "linux", gpu("cuda:0", "cuda", 24)), box("spare", 4, 16, "linux", gpu("cuda:0", "cuda", 24)), mac, owned)
	busy := onGPU(work("busy", 9*time.Hour, 4, 4, "linux"), "cuda", 20)
	busy.v.PinHost, busy.v.Class = "full", "production"
	w.submit(busy)
	w.step(t, time.Minute)
	pinned, cpu := onGPU(work("pinned", time.Hour, 1, 4, "linux"), "cuda", 8), work("cpu", time.Hour, 1, 4, "linux")
	pinned.v.PinHost = "full"
	cpu.v.Excluded = []string{"full", "spare"}
	for _, j := range []*truth{pinned, cpu} {
		j.v.Variants[0].FirstRunHost, j.v.Variants[0].FirstRunDevice = j.ram, j.card
		w.submit(j)
	}
	pl := New().Plan(w.snapshot())
	if len(pl.Starts) != 0 {
		t.Fatalf("starts %+v", pl.Starts)
	}
	why := map[string]string{}
	for _, d := range pl.DeviceFits {
		why[d.Machine+"/"+d.Slot] = d.Reason
	}
	for slot, want := range map[string]string{"spare/cuda:0": contract.CapacityPin, "spare/cpu": contract.CapacityPin, "mac/metal:0": contract.IdleOtherGPU, "owned/cpu": contract.ReasonOwnerBusy} {
		if why[slot] != want {
			t.Errorf("%s stays unused for %q, want %q", slot, why[slot], want)
		}
	}
	if _, busy := why["full/cuda:0"]; busy {
		t.Error("a card in use is listed as unused")
	}
	got := map[string][]string{}
	for _, a := range pl.Capacity {
		k := a.Job + " " + a.Machine + " " + a.Cause
		got[k] = append(got[k], a.Slots...)
	}
	for k, want := range map[string][]string{
		"pinned spare " + contract.CapacityPin: {"cuda:0"}, "cpu mac " + contract.CapacityVariant: {"cpu", "metal:0"}, "cpu owned " + contract.CapacityOwner: {"cpu"}} {
		if !slices.Equal(got[k], want) {
			t.Errorf("%s: %v, want %v; all: %v", k, got[k], want, got)
		}
	}
	if len(pl.Reasons["pinned"].VariantAdvice) == 0 {
		t.Error("the pinned job's author is told nothing")
	}
	slot := slices.IndexFunc(pl.Idle, func(s contract.IdleSlot) bool { return s.Machine == "spare" && s.Slot == "cuda:0" })
	if slot < 0 || !pl.Idle[slot].Opportunity {
		t.Errorf("the pinned job's chance is not in the idle list: %+v", pl.Idle)
	}
}

// Room a big job is gathering is lent out meanwhile, but only to work that is
// out again fast enough: whatever the borrowers do, and even if the room comes
// free sooner than anyone thought, the big job starts about when it would have
// with the room kept for it.
func TestLentRoomComesBackInTime(t *testing.T) {
	t.Parallel()
	for i, class := range []string{"experiment", "production", "experiment", "production"} {
		size := []uint64{60, 62}[i/2] // beside 60 GB there is room for one that stays
		w := newWorld(box("a", 16, 64, "linux"))
		known := func(j *truth, e contract.Estimate) {
			w.submitAged(j)
			e.Success, e.Samples, e.Cores, e.Spread = 1, 9, 1, time.Minute
			w.seen[w.key(j, 0, "a")] = e
			w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, 0}
		}
		blocker := work("blocker", time.Hour, 1, 40, "linux")
		blocker.v.Class = "production"
		known(blocker, contract.Estimate{Duration: 3 * time.Hour, SaveTime: contract.Unknown}) // it is done far sooner
		w.step(t, time.Minute)
		big := work("big", time.Hour, 1, size, "linux")
		big.v.Class, big.v.Priority = class, "urgent"
		known(big, contract.Estimate{Duration: time.Hour, SaveTime: contract.Unknown})
		w.step(t, time.Minute)
		kinds := map[string]*truth{}
		for _, k := range []string{"plain", "overruns", "saves", "saves slowly", "never saved", "restarts"} {
			j := work(k, 90*time.Minute, 1, 4, "linux")
			j.v.Resumable, j.v.Preemptible = strings.Contains(k, "save"), k == "restarts" || k == "overruns"
			e := contract.Estimate{Duration: 90 * time.Minute, SaveTime: contract.Unknown}
			switch k {
			case "saves":
				e.SaveTime = 4 * time.Second
			case "saves slowly":
				e.SaveTime = 20 * time.Minute
				j.save = e.SaveTime
			case "never saved":
				j.save = 14 * time.Minute
			case "overruns":
				j.run[0] = 9 * time.Hour
			}
			known(j, e)
			kinds[k] = j
		}
		var free time.Time
		for i := 0; big.begun.IsZero() && i < 3000; i++ {
			w.step(t, 5*time.Second)
			if free.IsZero() && blocker.ended {
				free = w.now
			}
		}
		most := 6*time.Minute + 20*time.Second // a tenth of its run
		if class == "production" {
			most = 30 * time.Second
		}
		if late := big.begun.Sub(free); big.begun.IsZero() || late > most {
			t.Errorf("%s: it started %v after its room came free, want at most %v", class, late, most)
		}
		for k, j := range kinds {
			if lent := !j.begun.IsZero() && j.begun.Before(big.begun); size == 62 && lent != (k == "saves" || k == "restarts" || k == "overruns") {
				t.Errorf("%s: room lent to work that %s: %t", class, k, lent)
			}
		}
	}
}

// Work that borrowed the room of a gathering owes it to that job. When the job
// goes away, its room is free, and another of the same rank waits its turn.
func TestALoanIsOwedToItsLender(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 16, 64, "linux"))
	known := func(id string, run time.Duration, ram uint64) *truth {
		j := work(id, run, 1, ram, "linux")
		j.v.Resumable = true
		w.submit(j)
		w.seen[w.key(j, 0, "a")] = contract.Estimate{Duration: run / 12, Spread: time.Minute, Success: 1, Samples: 9, Cores: 1, SaveTime: 4 * time.Second} // all take far longer
		w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, 0}
		return j
	}
	known("first", 2*time.Hour, 40).v.Resumable = false
	w.step(t, time.Minute)
	big := known("big", time.Hour, 60)
	w.step(t, time.Minute)
	for i := range 12 {
		known(fmt.Sprint("small", i), 3*time.Hour, 4)
	}
	w.step(t, 10*time.Minute)
	lent := 0
	for _, j := range w.jobs {
		if j.on != nil && j.on.Backfill {
			lent++
		}
	}
	if big.v.Opening == nil || lent == 0 {
		t.Fatalf("gathering %+v, %d on loan: want some beside a gathering", big.v.Opening, lent)
	}
	big.v.Ready = false
	for range 30 {
		if pl := w.step(t, time.Minute); len(pl.Stops) != 0 {
			t.Fatalf("stopped %+v for work of the same rank", pl.Stops)
		}
	}
}

func TestOpeningSurvivesSampleRefresh(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 16, 32, "linux"))
	first := work("first", time.Hour, 10, 20, "linux")
	first.v.Variants[0].FirstRunHost = 20 * gb
	w.submit(first)
	w.step(t, time.Minute)
	big := work("big", time.Hour, 8, 16, "linux")
	big.v.Variants[0].FirstRunHost = 16 * gb
	w.submit(big)
	w.step(t, time.Second)
	if big.v.Opening == nil {
		t.Fatal("no opening for the eight-core job")
	}
	want := *big.v.Opening
	// Two launches interrupt the RAM readings while the same holder stays.
	for range 2 {
		w.machines[0].Sample.MemoryStale = true
		p := w.step(t, time.Second)
		why := p.Reasons["big"]
		if len(p.Starts) != 0 || !reflect.DeepEqual(big.v.Opening, &want) || why.Code != contract.ReasonMemoryReading || !strings.Contains(why.Detail, "place") {
			t.Fatalf("during refresh: starts %v, opening %+v, reason %+v", p.Starts, big.v.Opening, why)
		}
		w.machines[0].Sample.MemoryStale = false
		w.step(t, 5*time.Second)
		if o := big.v.Opening; o == nil || !o.Since.Equal(want.Since) || o.By.After(want.By) {
			t.Fatalf("after refresh: opening %+v, want original turn %+v", o, want)
		}
	}
	// Even an apparently empty machine must confirm its capacity first.
	s := w.snapshot()
	m := box("a", 16, 32, "linux")
	s.Jobs = s.Jobs[1:]
	for _, stale := range []string{"ram", "disk", "confirmation", "missing"} {
		s.Machines[0] = m
		switch stale {
		case "ram":
			s.Machines[0].Sample.MemoryStale = true
		case "disk":
			s.Machines[0].Sample.DiskStale = true
		case "confirmation":
			s.Machines[0].AwaitingRAM = true
		case "missing":
			s.Machines[0].Sample.Pools = nil
		}
		if p := New().Plan(s); len(p.Starts) != 0 || !reflect.DeepEqual(p.Openings["big"], &want) {
			t.Fatalf("%s: starts %v, openings %v", stale, p.Starts, p.Openings)
		}
	}
	s.Machines[0] = m
	s.Machines[0].Lost, s.Machines[0].Silent = true, true
	if New().Plan(s).Openings["big"] != nil {
		t.Fatal("kept a place on a lost machine")
	}
	s.Machines[0] = m
	s.Machines[0].Sample.Pools[0].FreeBytes = 0
	if New().Plan(s).Openings["big"] != nil {
		t.Fatal("kept a place when a fresh reading ruled out the opening")
	}
	w.machines[0].Sample.MemoryStale = true
	w.machines = append(w.machines, box("b", 16, 32, "linux"))
	w.step(t, time.Second)
	if big.on == nil || big.on.Machine != "b" || big.v.Opening != nil {
		t.Fatal("a saved place must not prevent a start elsewhere")
	}
}

// Room gathered for a big job is of use until it is ready: a job known to be
// done by then starts, though nothing could stop it. One that would still be
// there, or whose time nobody knows, does not.
func TestShortWorkUsesGatheredRoom(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 4, 64, "linux", contract.Device{ID: "c0", Platform: "cuda", MemoryBytes: 64 * gb, Unified: true}))
	known := func(id string, run time.Duration, cores float64, ram uint64) *truth {
		j := onGPU(work(id, run, cores, ram, "linux"), "cuda", 0)
		w.submit(j)
		w.seen[w.key(j, 0, "a")] = contract.Estimate{Duration: run, Spread: run / 10, Success: 1, Samples: 9, Cores: cores, SaveTime: contract.Unknown}
		w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, 0}
		return j
	}
	known("first", time.Hour, 2, 40)
	w.step(t, time.Minute)
	big := known("big", time.Hour, 4, 40)
	w.step(t, time.Minute)
	if big.v.Opening == nil {
		t.Fatal("the big job gathers nothing")
	}
	since := big.v.Opening.Since
	short, long := known("short", 6*time.Second, 1, 1), known("long", 3*time.Hour, 1, 1)
	unknown := onGPU(work("unknown", 6*time.Second, 1, 1, "linux"), "cuda", 0)
	unknown.v.Variants[0].FirstRunHost = gb
	w.submit(unknown)
	snapshot := w.snapshot()
	p := newPass(&snapshot)
	p.place(p.jobs[big.v.ID])
	longRoute := p.route(p.jobs[long.v.ID], 0, p.machines[0])
	if got := p.lacks(longRoute); got != "the room is promised to job big" {
		t.Errorf("reservation detail: %q", got)
	}
	pl := w.step(t, time.Minute)
	for _, j := range []*truth{long, unknown} {
		if got := pl.Reasons[j.v.ID]; got.Code != contract.ReasonBehindHigher || got.Detail != "behind big" {
			t.Errorf("%s: reason %+v, want the job holding the room", j.v.ID, got)
		}
	}
	if short.begun.IsZero() || !long.begun.IsZero() || !unknown.begun.IsZero() {
		t.Fatalf("started: short %t, long %t, unknown %t; want only the short one", !short.begun.IsZero(), !long.begun.IsZero(), !unknown.begun.IsZero())
	}
	w.machines[0].Fresh, w.machines[0].Silent = false, true
	w.step(t, 5*time.Second)
	w.machines[0].Fresh, w.machines[0].Silent = true, false
	w.step(t, time.Minute)
	if o := big.v.Opening; o == nil || !o.Since.Equal(since) {
		t.Errorf("after a late check-in it gathers %+v, want it since %v", o, since)
	}
	for range 120 {
		w.step(t, time.Minute)
	}
	if late := big.begun.Sub(t0); big.begun.IsZero() || late > 63*time.Minute {
		t.Errorf("the big job started after %v, want as soon as the first ends", late)
	}
}

func TestSetupFailuresStayWithTheirRecipe(t *testing.T) {
	w := newWorld(box("a", 16, 64, "darwin"))
	add := func(id, recipe string, failed bool) {
		j := work(id, time.Minute, 1, 1, "darwin")
		v := &j.v.Variants[0]
		v.FirstRunHost, v.Environment = gb, &contract.EnvironmentRecipe{Key: recipe}
		if failed {
			j.v.Refusals = contract.Refusals{{Machine: "a", Variant: contract.VariantKey(*v), Kind: contract.RefusedSetup,
				Reason: "installer exited unsuccessfully", At: w.now, After: time.Minute, Times: 1,
				Worker: contract.WorkerID{Session: "a", Fingerprint: "fp"}}}
		}
		w.submit(j)
	}
	add("a1", "one", true)
	add("a2", "one", true)
	add("b1", "two", true)
	add("b2", "two", true)
	add("same-one", "one", false)
	add("same-two", "two", false)
	add("unrelated", "other", false)
	p := New().Plan(w.snapshot())
	if len(p.Starts) != 1 || p.Starts[0].Job != "unrelated" {
		t.Fatalf("want only the unrelated recipe to start: %+v, reasons %+v", p.Starts, p.Reasons)
	}
	other := w.jobs["unrelated"]
	other.v.PrivateDisk.ScratchBytes = gb
	volume := &w.machines[0].Sample.Disk[0]
	free, room := volume.FreeBytes, volume.RoomBytes
	volume.FreeBytes, volume.RoomBytes = 0, 0
	if p = New().Plan(w.snapshot()); len(p.Starts) != 0 || !strings.Contains(p.Reasons[other.v.ID].Detail, "disk") {
		t.Fatalf("full disk must hold the unrelated recipe too: %+v, reasons %+v", p.Starts, p.Reasons)
	}
	volume.FreeBytes, volume.RoomBytes = free, room
	other.v.Variants[0].Tools = []string{"compiler"}
	w.machines[0].Inventory.ToolsAsked = []string{"compiler"}
	if p = New().Plan(w.snapshot()); len(p.Starts) != 0 || !strings.Contains(p.Reasons[other.v.ID].Detail, "missing tool compiler") {
		t.Fatalf("missing tool must hold the unrelated recipe too: %+v, reasons %+v", p.Starts, p.Reasons)
	}
}

func TestSidecarSetupFailureDoesNotHoldMainRecipe(t *testing.T) {
	w := newWorld(box("a", 16, 64, "darwin"))
	for _, id := range []string{"failed-1", "failed-2", "failed-3", "sidecar", "main"} {
		j := work(id, time.Minute, 1, 1, "darwin")
		v := &j.v.Variants[0]
		v.FirstRunHost = gb
		v.Environment = &contract.EnvironmentRecipe{Key: "main"}
		if id != "main" {
			v.SidecarEnvironments = []contract.EnvironmentRecipe{{Key: "sidecar"}}
		}
		if strings.HasPrefix(id, "failed") {
			j.v.Refusals = contract.Refusals{{Machine: "a", Variant: contract.VariantKey(*v), Recipe: "sidecar",
				Kind: contract.RefusedSetup, Reason: "installer failed", At: w.now, After: time.Minute,
				Worker: contract.WorkerID{Session: "a", Fingerprint: "fp"}}}
		}
		w.submit(j)
	}
	p := New().Plan(w.snapshot())
	if len(p.Starts) != 1 || p.Starts[0].Job != "main" ||
		!strings.Contains(p.Reasons["sidecar"].Detail, "3 jobs needing this environment") {
		t.Fatalf("want only the main recipe to start: starts %+v, sidecar reason %+v", p.Starts, p.Reasons["sidecar"])
	}
	for _, id := range []string{"failed-1", "failed-2", "failed-3"} {
		w.jobs[id].v.Refusals[0].Recipe = ""
	}
	p = New().Plan(w.snapshot())
	if len(p.Starts) != 2 {
		t.Fatalf("ambiguous failures of one recipe set should only hold those jobs: starts %+v, reasons %+v", p.Starts, p.Reasons)
	}
}

func TestSuccessfulSetupClearsMachineHold(t *testing.T) {
	w := newWorld(box("a", 16, 64, "darwin"))
	for _, id := range []string{"failed-1", "failed-2", "failed-3", "new"} {
		j := work(id, time.Minute, 1, 1, "darwin")
		v := &j.v.Variants[0]
		v.FirstRunHost, v.Environment = gb, &contract.EnvironmentRecipe{Key: id}
		if id != "new" {
			j.v.Refusals = contract.Refusals{{Machine: "a", Variant: contract.VariantKey(*v), Recipe: id,
				Kind: contract.RefusedSetup, Reason: "installer failed", At: w.now, After: time.Minute,
				Worker: contract.WorkerID{Session: "a", Fingerprint: "fp"}}}
		}
		w.submit(j)
	}
	p := New().Plan(w.snapshot())
	if len(p.Starts) != 0 || !strings.Contains(p.Reasons["new"].Detail, "different environments") {
		t.Fatalf("want a machine-wide hold: starts %+v, reason %+v", p.Starts, p.Reasons["new"])
	}
	peer := box("b", 16, 64, "darwin")
	w.machines = append(w.machines, peer)
	w.jobs["new"].v.PinHost = "a"
	for _, id := range []string{"failed-1", "failed-2", "failed-3"} {
		job := w.jobs[id]
		refusal := job.v.Refusals[0]
		refusal.Machine, refusal.Worker = "b", peer.Worker()
		job.v.Refusals = job.v.Refusals.With(refusal)
	}
	p = New().Plan(w.snapshot())
	if len(p.Starts) != 1 || p.Starts[0].Job != "new" {
		t.Fatalf("matching failures on a peer should not implicate this machine: starts %+v, reason %+v", p.Starts, p.Reasons["new"])
	}
	w.machines = w.machines[:1]
	w.now = w.now.Add(time.Second)
	w.machines[0].SetUp = map[string]time.Time{"repaired": w.now}
	p = New().Plan(w.snapshot())
	if len(p.Starts) != 1 || p.Starts[0].Job != "new" {
		t.Fatalf("a new recipe should start after setup worked: starts %+v, reason %+v", p.Starts, p.Reasons["new"])
	}
}

func TestSetupProbeGoesToFreshRecipeBesideUnrelatedBuild(t *testing.T) {
	m := box("a", 16, 64, "darwin")
	m.Environments = map[string]contract.EnvironmentPreparation{"unrelated": {State: contract.EnvironmentBuilding}}
	w := newWorld(m)
	for i := range 3 {
		id := fmt.Sprint("retry-", i)
		j := work(id, time.Minute, 1, 1, "darwin")
		v := &j.v.Variants[0]
		v.FirstRunHost, v.Environment = gb, &contract.EnvironmentRecipe{Key: id}
		j.v.Refusals = contract.Refusals{{Machine: "a", Variant: contract.VariantKey(*v), Recipe: id,
			Kind: contract.RefusedSetup, Reason: "installer failed", At: w.now.Add(-2 * time.Minute), After: time.Minute,
			Worker: m.Worker()}}
		w.submit(j)
	}
	for _, id := range []string{"fresh", "next"} {
		j := work(id, time.Minute, 1, 1, "darwin")
		j.v.Project = "less-senior"
		j.v.Variants[0].FirstRunHost, j.v.Variants[0].Environment = gb, &contract.EnvironmentRecipe{Key: id}
		w.submit(j)
	}
	w.usage["less-senior"] = 1000
	p := New().Plan(w.snapshot())
	if len(p.Starts) != 1 || p.Starts[0].Job != "fresh" {
		t.Fatalf("want one probe using the first untried recipe: starts %+v, reasons %+v", p.Starts, p.Reasons)
	}
}

// A machine that cannot set up one job after another is asked with one at a
// time until that works. The rest go where there is room for them, and
// production is not held up by what happened to others.
func TestABrokenMachineIsTriedWithOneJob(t *testing.T) {
	t.Parallel()
	a, b := box("a", 16, 64, "darwin"), box("b", 16, 64, "darwin")
	w := newWorld(a, b)
	full := work("full", 90*time.Second, 16, 60, "darwin")
	full.v.Variants[0].FirstRunHost, full.v.PinHost = 60*gb, "b"
	w.submit(full)
	w.step(t, time.Second)
	set := func(id string, i int) *truth {
		j := work(id, 20*time.Minute, 1, 1, "darwin")
		j.v.Variants[0].FirstRunHost = gb
		j.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: fmt.Sprint("env", i%3)}
		w.submit(j)
		return j
	}
	for i := range 12 {
		set(fmt.Sprintf("j%02d", i), i)
	}
	failed, elsewhere := 0, 0
	step := func(broken bool) {
		w.step(t, 5*time.Second)
		for _, j := range w.jobs {
			switch {
			case j.on == nil || j.v.Variants[0].Environment == nil || j.on.StartedAt.Before(w.now.Add(-5*time.Second)):
			case j.on.Machine == "b":
				elsewhere++
			case broken:
				key := contract.VariantKey(j.v.Variants[0])
				f := contract.Refusal{Machine: "a", Variant: key, Kind: contract.RefusedSetup, Reason: "the installer could not start", At: w.now, Worker: contract.WorkerID{Session: "a", Fingerprint: "fp"}}
				j.v.Refusals = j.v.Refusals.With(f.Again(j.v.Refusals.Launch("a", key)))
				j.on, j.done, failed = nil, 0, failed+1
			}
		}
	}
	step(true)
	if failed != 12 {
		t.Fatalf("%d first tries, want all 12", failed)
	}
	for range 16 {
		step(true)
	}
	if failed > 13 {
		t.Errorf("%d more tries in 80 s, want one a minute", failed-12)
	}
	prod := set("prod", 0)
	prod.v.Class, prod.v.PinHost = "production", "a"
	step(false)
	if prod.on == nil {
		t.Error("production waits for what happened to other jobs")
	}
	for range 8 {
		step(false)
	}
	for id, j := range w.jobs {
		if j.v.Variants[0].Environment != nil && j.on == nil {
			t.Errorf("%s still waits after a setup worked and the other machine came free", id)
		}
	}
	if elsewhere == 0 {
		t.Error("none went to the other machine")
	}
}

// A job whose environment was there already shows nothing about setting one up.
func TestReadyEnvironmentsDoNotShowThatSetupsWork(t *testing.T) {
	t.Parallel()
	for _, run := range []time.Duration{3 * time.Second, 12 * time.Second} {
		m := box("a", 16, 64, "darwin")
		m.Ready = []string{"ready"}
		w := newWorld(m)
		add := func(id, env string, run time.Duration) {
			j := work(id, run, 1, 1, "darwin")
			j.v.Variants[0].FirstRunHost = gb
			j.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: env}
			w.submit(j)
		}
		for i := range 12 {
			add(fmt.Sprintf("j%02d", i), fmt.Sprint("env", i%3), 20*time.Minute)
		}
		failed, ran := 0, 0
		for i := range 120 {
			add(fmt.Sprintf("r%03d", i), "ready", run)
			w.step(t, 5*time.Second)
			for _, j := range w.jobs {
				if j.on != nil && j.on.Prepare {
					key := contract.VariantKey(j.v.Variants[0])
					f := contract.Refusal{Machine: "a", Variant: key, Kind: contract.RefusedSetup, Reason: "the installer could not start", At: w.now, Worker: contract.WorkerID{Session: "a", Fingerprint: "fp"}}
					j.v.Refusals = j.v.Refusals.With(f.Again(j.v.Refusals.Launch("a", key)))
					j.on, j.done, failed = nil, 0, failed+1
				}
			}
		}
		for _, j := range w.jobs {
			if j.ended {
				ran++
			}
		}
		if failed > 12+10 {
			t.Errorf("%d setups failed in 10 minutes beside jobs of %v, want 12 and then one a minute", failed, run)
		}
		if ran < 110 {
			t.Errorf("only %d of 120 jobs whose environment was ready ran", ran)
		}
	}
}

// Jobs so short that no plan sees them run show all the same that a machine can
// set jobs up again.
func TestShortJobsShowThatSetupsWork(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 16, 64, "darwin"))
	until := w.now.Add(time.Minute)
	for i := range 100 {
		j := work(fmt.Sprintf("j%02d", i), 3*time.Second, 1, 1, "darwin")
		j.v.Variants[0].FirstRunHost = gb
		j.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: fmt.Sprint("env", i)}
		if i < 12 {
			j.v.Refusals = contract.Refusals{{Machine: "a", Variant: contract.VariantKey(j.v.Variants[0]), Kind: contract.RefusedSetup, Reason: "the installer could not start",
				At: until.Add(-time.Minute), After: time.Minute, Times: 1, Worker: contract.WorkerID{Session: "a", Fingerprint: "fp"}}}
		}
		w.submit(j)
	}
	for range 24 {
		w.step(t, 5*time.Second)
	}
	for id, j := range w.jobs {
		if !j.ended {
			t.Fatalf("%s has not run after 2 minutes; one tries after the first, and 16 at a time the rest take 35 s", id)
		}
	}
}

// A command lent the cores nobody wanted gives them back to new work without
// being stopped for them.
func TestLentCoresGoToNewWork(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 10, 64, "linux"))
	lent := work("lent", time.Hour, 9.8, 4, "linux")
	lent.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "lent", Attempt: 1}, Machine: "a", Class: "experiment", Cores: 1, Threads: 10,
		Expected: map[string]uint64{"ram": 4 * gb}, StartedAt: t0.Add(-time.Minute), LastSave: t0.Add(-time.Minute)}
	lent.n = 1
	w.submit(lent)
	p := work("prod", time.Minute, 1, 1, "linux")
	p.v.Class = "production"
	p.v.Variants[0].FirstRunHost = gb
	w.submit(p)
	pl := New().Plan(w.snapshot())
	if len(pl.Stops) != 0 || len(pl.Starts) != 1 || pl.Starts[0].Job != "prod" {
		t.Fatalf("starts %+v, stops %+v: want production beside the lent command", pl.Starts, pl.Stops)
	}
}

// A job whose machine went silent goes on beside work that uses every core,
// ahead of what waits there, but not where work that outranks it uses them all.
func TestACutOffJobSharesTheCores(t *testing.T) {
	t.Parallel()
	for class, cut := range map[string]bool{"experiment": true, "test": true, "production": false} {
		w := newWorld(box("a", 8, 64, "linux"))
		for i := range 8 {
			j := work(fmt.Sprintf("busy%d", i), time.Hour, 1, 1, "linux")
			j.v.Class, j.n = class, 1
			j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: "a", Class: class, Cores: 1, Threads: 1,
				Expected: map[string]uint64{"ram": gb}, StartedAt: t0.Add(-time.Minute)}
			w.submit(j)
		}
		waits, lost := work("a-waits", time.Hour, 1, 1, "linux"), work("lost", time.Hour, 1, 1, "linux")
		w.submitAged(waits, lost)
		s := w.snapshot()
		s.Machines[0].Sample.FreeCPUs = 0
		if pl := New().Plan(s); len(pl.Starts) != 0 {
			t.Fatalf("%s: started on a full machine: %+v", class, pl.Starts)
		}
		lost.v.CutOff, lost.v.Resumable = true, true
		s = w.snapshot()
		s.Machines[0].Sample.FreeCPUs = 0
		pl := New().Plan(s)
		if got := len(pl.Starts) == 1 && pl.Starts[0].Job == "lost"; got != cut || !cut && len(pl.Starts) > 0 || len(pl.Stops) > 0 {
			t.Fatalf("beside %s work: starts %+v, stops %+v, reason %+v", class, pl.Starts, pl.Stops, pl.Reasons["lost"])
		}
		for i := range s.Machines[0].Running { // work that outranks it has come since
			s.Machines[0].Running[i].Class = "production"
		}
		for i := range s.Jobs {
			if s.Jobs[i].Running != nil {
				s.Jobs[i].Class = "production"
			}
		}
		for _, st := range pl.Starts {
			if lacks, _ := New().(contract.Deliverer).Delivery(s.Now, s.Policy, s.Machines[0], s.Jobs).Check(st); lacks != "" {
				t.Fatalf("beside %s work: planned, then refused at handover: %s", class, lacks)
			}
		}
	}
}

// All that a big machine ran may come at once. Those jobs together get one
// machine's worth of cores where they land, over as many plans as it takes,
// and none that work which outranks them uses.
func TestCutOffJobsDontBuryAMachine(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		class      string
		busy, lost int
		cores      float64
		starts     int
	}{
		{"experiment", 8, 40, 1, 8},
		{"experiment", 8, 20, 8, 1},
		{"experiment", 8, 20, 3, 2},
		{"production", 7, 1, 8, 0},
		{"production", 7, 20, 1, 1},
		{"production", 4, 20, 2, 2},
	} {
		w := newWorld(box("a", 8, 256, "linux"))
		run := func(j *truth, class string, cores float64, cut bool) {
			j.n = 1
			j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: "a", Class: class, Cores: cores, Threads: int(cores),
				Expected: map[string]uint64{"ram": gb}, StartedAt: t0.Add(-time.Minute), CutOff: cut}
		}
		for i := range c.busy {
			j := work(fmt.Sprintf("busy%d", i), time.Hour, 1, 1, "linux")
			j.v.Class = c.class
			run(j, c.class, 1, false)
			w.submit(j)
		}
		for i := range c.lost {
			j := work(fmt.Sprintf("lost%d", i), time.Hour, c.cores, 1, "linux")
			j.v.CutOff, j.v.Resumable, j.v.Variants[0].FirstRunHost = true, true, gb
			w.submitAged(j)
		}
		starts := 0
		for range c.lost + 1 {
			s := w.snapshot()
			s.Machines[0].Sample.FreeCPUs = max(0, float64(8-c.busy)-float64(starts)*c.cores)
			for _, st := range New().Plan(s).Starts {
				j := w.jobs[st.Job]
				j.v.CutOff = false // it runs again
				run(j, "experiment", st.Cores, true)
				starts++
			}
		}
		if starts != c.starts {
			t.Errorf("%d of %d cut-off jobs of %v cores started beside %d of %s, want %d", starts, c.lost, c.cores, c.busy, c.class, c.starts)
		}
	}
}

// What a job waits for on a machine that answers is said, not that the one it
// was on is silent.
func TestRemappedQualificationNamesRecovery(t *testing.T) {
	w := newWorld(box("worker", 8, 32, "linux", gpu("cuda:0", "cuda", 16)))
	w.machines[0].Inventory.Devices[0].Identity = "replacement"
	j := onGPU(work("check", time.Hour, 2, 4, "linux"), "cuda", 8)
	j.v.PinDevice, j.v.CheckIdentity, j.v.Recheck = "cuda:0", "original", true
	j.v.Variants[0].Extension = strings.Repeat("a", 64)
	j.v.Variants[0].Exclusive = true
	w.submit(j)
	p := New().Plan(w.snapshot())
	r := p.Reasons[j.v.ID]
	if len(p.Starts) != 0 || r.Code != contract.ReasonExtensionDeviceHold ||
		!strings.Contains(r.Next, "physical card") || !strings.Contains(r.Next, "new check window") {
		t.Fatalf("remapped qualification recovery: %+v", r)
	}
	w.machines[0].Inventory.Devices[0].Identity = "original"
	snapshot := w.snapshot()
	if p := New().Plan(snapshot); len(p.Starts) != 1 {
		t.Fatalf("original card did not clear the identity hold: %+v", p.Reasons[j.v.ID])
	}
	snapshot.Policy.ExtensionDeviceHolds = []contract.ExtensionDeviceHold{{
		Machine: "worker", Identity: "original", Digest: j.v.Variants[0].Extension,
	}}
	r = New().Plan(snapshot).Reasons[j.v.ID]
	if r.Code != contract.ReasonExtensionDeviceHold || !strings.Contains(r.Next, "policy set") {
		t.Fatalf("matching card under a policy hold: %+v", r)
	}
}

func TestACutOffJobSaysWhatItWaitsFor(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 8, 64, "linux"), box("b", 8, 64, "linux"))
	j := work("lost", time.Hour, 1, 4, "linux")
	j.v.CutOff, j.v.Resumable, j.v.Variants[0].FirstRunHost = true, true, 4*gb
	w.submit(j)
	s := w.snapshot()
	s.Machines[0].Silent = true
	s.Machines[1].Sample.Pools[0].FreeBytes = gb
	pl := New().Plan(s)
	if r := pl.Reasons["lost"]; len(pl.Starts) > 0 || r.Machine != "b" || r.Code != contract.ReasonWaitingForRoom || !strings.Contains(r.Detail, "RAM") {
		t.Fatalf("starts %+v, reason %+v", pl.Starts, r)
	}
}

// Ten jobs that each climb to a quarter of the machine say nothing about their
// size, and what ran before was small or nothing. They must not fill it far
// past what it has. Small ones must not wait for each other.
func TestUnknownSizesDoNotOverfill(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name          string
		history       bool
		jobs          int
		ram           uint64 // in tenths of a GiB
		run, climb    time.Duration
		alike         bool
		within, stops int // seconds and stops at most
	}{
		{"large, nothing has run", false, 10, 35, 20 * time.Second, 12 * time.Second, true, 100, 3},
		{"large and all different, nothing has run", false, 10, 35, 20 * time.Second, 12 * time.Second, false, 100, 3},
		{"large, small ones ran before", true, 10, 35, 20 * time.Second, 12 * time.Second, true, 150, 12},
		{"large and all different, small ones ran before", true, 10, 35, 20 * time.Second, 12 * time.Second, false, 150, 20},
		{"small, nothing has run", false, 40, 3, 10 * time.Second, 2 * time.Second, false, 70, 0},
		{"small, small ones ran before", true, 40, 3, 10 * time.Second, 2 * time.Second, false, 70, 0}, // other work says nothing about these
	} {
		w := newWorld(box("a", 10, 16, "darwin"))
		w.every = 2 * time.Second
		w.machines[0].Allowance = w.every
		w.machines[0].Sample.Pools[0].FreeBytes = 13 * gb
		for i := range c.jobs {
			j := work(fmt.Sprintf("j%02d", i), c.run, 1, 1, "darwin")
			j.ram, j.wakes, j.climbs = c.ram*gb/10, 3*time.Second, c.climb
			if c.alike {
				j.v.Work, j.v.MemoryWork = "same", "same"
			}
			w.submit(j)
		}
		took, most := time.Duration(0), uint64(0)
		for w.busy() && took < 10*time.Minute {
			w.median = 0
			if c.history {
				w.median = 3 * gb / 10
			}
			for _, j := range w.jobs {
				if j.ended { // the first to finish says what others may need
					w.median = max(w.median, j.ram)
				}
			}
			w.step(t, w.every)
			took += w.every
			all := uint64(0)
			for _, j := range w.jobs {
				if j.on != nil {
					all += j.foot(w.now.Sub(j.on.StartedAt))
				}
			}
			most = max(most, all)
		}
		t.Logf("%s: %v, %d stops, at most %.1f GiB of 13", c.name, took, w.stops, float64(most)/float64(gb))
		if most > 14*gb || took > time.Duration(c.within)*time.Second || w.stops > c.stops {
			t.Errorf("%s: took %v with %d stops and %.1f GiB at most", c.name, took, w.stops, float64(most)/float64(gb))
		}
	}
}

// Jobs that turn out to take half the machine each, and that nobody sized,
// share it with production. Whatever ran before, and however fast they grow,
// they never take more than there is, never cost production its run, and keep
// it waiting only for as long as one of them takes to leave.
func TestUnknownWorkStaysInsideProductionsMachine(t *testing.T) {
	t.Parallel()
	for _, before := range []string{"nothing", "small work", "small work of its platform"} {
		for _, climb := range []time.Duration{0, 20 * time.Second, 2 * time.Minute} {
			for _, order := range []string{"first", "second", "never"} {
				name := fmt.Sprintf("%s ran before, %v to grow, production comes %s", before, climb, order)
				w := newWorld(box("a", 16, 62, "linux", gpu("xpu:0", "xpu", 32), gpu("xpu:1", "xpu", 32)))
				w.every = 5 * time.Second
				w.machines[0].Allowance = w.every
				switch before {
				case "small work":
					for i := range 10 {
						s := work(fmt.Sprint("seen", i), time.Hour, 1, 1, "linux")
						s.v.State = contract.StatePaused
						w.submit(s)
						w.peaks[fmt.Sprint(s.v.Work, "/", contract.VariantKey(s.v.Variants[0]))] = [2]uint64{gb, 0}
						w.machines[0].Unsized = append(w.machines[0].Unsized, contract.UnsizedRun{Work: "small", Well: true, RAM: gb, Start: w.now.Add(-time.Hour - 6*time.Second), End: w.now.Add(-time.Hour)})
					}
				case "small work of its platform":
					w.median = gb
				}
				production := func() {
					for i := range 2 {
						w.production(fmt.Sprint("prod", i), 1, 30*time.Minute, true)
					}
				}
				if order == "first" {
					production()
					w.step(t, w.every)
				}
				for i := range 8 {
					j := work(fmt.Sprint("big", i), 10*time.Minute, 1, 30, "linux")
					j.climbs, j.wakes = climb, time.Second
					w.submitAged(j)
				}
				most, busy := uint64(0), 0
				for k := range 240 {
					if order == "second" && k == 3 {
						production()
					}
					for _, x := range w.step(t, w.every).Stops {
						if strings.HasPrefix(x.Ref.Job, "prod") {
							t.Errorf("%s: production was stopped", name)
						}
					}
					all := uint64(0)
					for _, j := range w.jobs {
						if j.on != nil {
							all, busy = all+j.foot(w.now.Sub(j.on.StartedAt)), busy+1
						}
					}
					most = max(most, all)
				}
				if most > 62*gb {
					t.Errorf("%s: %.0f of 62 GiB in use", name, float64(most)/float64(gb))
				}
				if want := map[string]int{"first": 3, "second": 3, "never": 2}[order]; busy < want*230 { // all that fit
					t.Errorf("%s: %.1f jobs run on average, want %d", name, float64(busy)/240, want)
				}
				for i := range 2 {
					if late := w.waited[fmt.Sprint("prod", i)]; late > 2*w.every {
						t.Errorf("%s: production waited %v", name, late)
					}
				}
			}
		}
	}
}

// Beside production, small work that ended well says nothing about other work
// that came with it. Nor does one large job make all the small ones wait.
func TestMixedUnknownWorkBesideProduction(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		jobs   int
		run    time.Duration
		large  func(i int) bool
		within time.Duration
	}{
		"small ones first, then eight large ones": {20, 20 * time.Second, func(i int) bool { return i >= 12 }, 10 * time.Minute},
		"one large among a hundred":               {100, time.Minute, func(i int) bool { return i == 3 }, 16 * time.Minute},
	} {
		w := newWorld(box("a", 16, 62, "linux"))
		w.every, w.machines[0].Allowance = 3*time.Second, 3*time.Second
		w.median = gb
		w.production("prod", 1, 5*time.Hour, false)
		w.step(t, time.Minute)
		for i := range c.jobs {
			j := work(fmt.Sprintf("j%03d", i), c.run, 1, 1, "linux")
			if c.large(i) {
				j.ram, j.wakes = 30*gb, time.Second
			}
			w.submitAged(j)
		}
		most, took := uint64(0), time.Duration(0)
		for left := true; left && took <= c.within; took += w.every {
			w.step(t, w.every)
			all := uint64(0)
			left = false
			for id, j := range w.jobs {
				if j.on != nil {
					all += j.foot(w.now.Sub(j.on.StartedAt))
				}
				left = left || id != "prod" && !j.ended
			}
			most = max(most, all)
		}
		if most > 62*gb || took > c.within {
			t.Errorf("%s: %v with %d of 62 GiB at most, want under %v", name, took, most/gb, c.within)
		}
	}
}

func TestSmallUnknownCPUJobBesideModels(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 16, 101, "linux", gpu("cuda:0", "cuda", 64)))
	w.median = 3 * gb / 10
	w.machines[0].Inventory.Containment = "cgroup-v2"
	w.machines[0].Inventory.RAMProbes = true
	for i, size := range []uint64{61, 16, 4} {
		model := onGPU(work(fmt.Sprint("model", i), time.Hour, 1, size, "linux"), "cuda", 1)
		model.v.Class, model.v.Variants[0].FirstRunHost = "interactive", model.ram
		if i == 2 {
			model.v.Class = "experiment"
		}
		w.submit(model)
		model.on = &contract.RunningAttempt{
			Ref: contract.AttemptRef{Job: model.v.ID, Attempt: 1}, Machine: "a", Class: model.v.Class,
			StartedAt: w.now.Add(-time.Minute), Cores: 1, Devices: []string{"cuda:0"},
			Expected: map[string]uint64{"ram": model.ram, "cuda:0": gb},
		}
	}
	for i := range ramProbeSamples {
		w.machines[0].Unsized = append(w.machines[0].Unsized, contract.UnsizedRun{
			Work: contract.WorkKey(fmt.Sprint("past CPU command", i)), RAM: 11 * gb, Well: true, CPU: true,
			Start: w.now.Add(-time.Hour), End: w.now.Add(-time.Minute),
		})
	}
	small := work("new CPU command", 10*time.Second, 1, 1, "linux")
	small.ram = w.median
	w.submit(small)
	w.submit(work("second CPU command", 10*time.Second, 1, 1, "linux"))
	for name, change := range map[string]func(*contract.Snapshot){
		"unsupported kernel limit": func(s *contract.Snapshot) { s.Machines[0].Inventory.RAMProbes = false },
		"Intel card": func(s *contract.Snapshot) {
			s.Machines[0].Inventory.Devices = append(s.Machines[0].Inventory.Devices, gpu("xpu:0", "xpu", 32))
		},
		"no history": func(s *contract.Snapshot) { s.Machines[0].Unsized = nil },
		"too few measured CPU runs": func(s *contract.Snapshot) {
			s.Machines[0].Unsized = slices.Clone(s.Machines[0].Unsized)
			s.Machines[0].Unsized[0].RAM = 0
		},
		"already tried": func(s *contract.Snapshot) {
			for i := range s.Jobs {
				s.Jobs[i].RAMProbeTried = true
			}
		},
	} {
		s := w.snapshot()
		change(&s)
		if pl := New().Plan(s); len(pl.Starts) != 0 {
			t.Errorf("%s: started %+v", name, pl.Starts)
		}
	}
	pl := New().Plan(w.snapshot())
	if len(pl.Starts) != 1 || pl.Starts[0].Expected["ram"] != 11*gb || pl.Starts[0].MemorySources["ram"] != contract.MemoryRAMProbe {
		t.Fatalf("want one 11 GiB capped start with 20 GiB available: %+v, %+v", pl.Starts, pl.Reasons)
	}
}

func TestRAMProbeStartsTogetherWithinAvailableMemory(t *testing.T) {
	w := newWorld(box("a", 8, 32, "linux"))
	w.median = gb
	m := &w.machines[0]
	m.Inventory.Containment, m.Inventory.RAMProbes = "cgroup-v2", true
	for range ramProbeSamples {
		m.Unsized = append(m.Unsized, contract.UnsizedRun{CPU: true, Well: true, RAM: 5 * gb, Start: t0.Add(-3 * time.Hour), End: t0.Add(-2 * time.Hour)})
	}
	for range 12 {
		m.Unsized = append(m.Unsized, contract.UnsizedRun{Well: true, RAM: gb, Start: t0.Add(-time.Hour), End: t0.Add(-time.Minute)})
	}
	// A new unbounded job is still in its reading window. It uses one
	// GiB, and the service has another 20 GiB committed to it.
	for _, x := range []struct {
		id, class string
		ram       uint64
	}{{"first", "experiment", 1}, {"service", "interactive", 20}} {
		j := work(x.id, time.Hour, 1, x.ram, "linux")
		j.v.Class = x.class
		j.on = &contract.RunningAttempt{
			Ref: contract.AttemptRef{Job: x.id, Attempt: 1}, Machine: "a", Class: x.class, Cores: 1,
			StartedAt: t0, Expected: map[string]uint64{"ram": x.ram * gb}, Guessed: x.id == "first",
		}
		w.submit(j)
		j.v.Queued = t0.Add(-90 * time.Minute)
	}
	for _, id := range []string{"second", "third", "fourth"} {
		j := work(id, 10*time.Second, 1, 1, "linux")
		w.submit(j)
		j.v.Queued = t0.Add(-90 * time.Minute)
	}
	s := w.snapshot()
	pl := New().Plan(s)
	if len(pl.Starts) != 2 {
		t.Fatalf("want two capped starts with 11 GiB available: %+v, %+v", pl.Starts, pl.Reasons)
	}
	delivery := planner{}.Delivery(s.Now, s.Policy, s.Machines[0], s.Jobs)
	for _, st := range pl.Starts {
		if st.Expected["ram"] != 5*gb || st.MemorySources["ram"] != contract.MemoryRAMProbe {
			t.Fatalf("expected a full 5 GiB cap: %+v", st)
		}
		if why, _ := delivery.Check(st); why != "" {
			t.Fatalf("capped grant refused at delivery: %s", why)
		}
	}
	extra := pl.Starts[0]
	extra.Job = "third" // the remaining job behind the two starts
	if why, _ := delivery.Check(extra); why == "" {
		t.Fatal("capped grants exceeded available memory at delivery")
	}
	s.Machines[0].Inventory.RAMProbes = false
	if pl := New().Plan(s); len(pl.Starts) != 0 || !strings.Contains(pl.Reasons["fourth"].Detail, "waiting for memory readings") {
		t.Fatalf("uncapped work should wait for a reading: %+v, %+v", pl.Starts, pl.Reasons)
	}
	s.Machines[0].Inventory.RAMProbes = true
	service := w.jobs["service"].on
	service.Guessed, service.Expected["ram"] = true, 28*gb
	s = w.snapshot()
	if actual := New().Plan(s); len(actual.Starts) != 0 {
		t.Fatalf("capped starts borrowed the service's grant: %+v", actual.Starts)
	}
	delivery = planner{}.Delivery(s.Now, s.Policy, s.Machines[0], s.Jobs)
	if why, _ := delivery.Check(pl.Starts[0]); why == "" {
		t.Fatal("delivery let a capped start borrow the service's grant")
	}
}

func TestRAMProbeRetryStillNeedsGrowthRoom(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 16, 92, "linux"))
	w.median = 4 * gb
	for _, x := range []struct {
		name, class string
		ram         uint64
	}{{"service", "interactive", 61 * gb}, {"ordinary", "test", 4 * gb}} {
		j := work(x.name, time.Hour, 1, x.ram/gb, "linux")
		j.v.Class, j.v.Variants[0].FirstRunHost = x.class, x.ram
		w.submit(j)
		j.on = &contract.RunningAttempt{
			Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: "a", Class: x.class,
			StartedAt: w.now.Add(-time.Minute), Cores: 1, Expected: map[string]uint64{"ram": x.ram},
		}
	}
	j := work("retry", time.Minute, 1, 4, "linux")
	j.v.RAMProbeTried, j.v.RAMProbeFloor = true, 8*gb
	w.submit(j)
	pl := New().Plan(w.snapshot())
	if len(pl.Starts) != 0 || !strings.Contains(pl.Reasons[j.v.ID].Detail, "jobs of unknown size") {
		t.Fatalf("27 GiB must still be held by the growth guard: %+v, %+v", pl.Starts, pl.Reasons)
	}

	w.jobs["ordinary"].on, w.jobs["ordinary"].ended = nil, true
	pl = New().Plan(w.snapshot())
	if len(pl.Starts) != 1 || pl.Starts[0].Expected["ram"] != 8*gb || pl.Starts[0].MemorySources["ram"] != contract.MemoryGuess {
		t.Fatalf("want an ordinary 8 GiB guess once the holder leaves: %+v, %+v", pl.Starts, pl.Reasons)
	}
}

func TestLevelJobsBesideServices(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 16, 111, "linux"))
	w.every, w.median = w.machines[0].Allowance, 3*gb/10
	// A measured 40 GiB peak fits twice in the 85 GiB left, but not three times.
	seen := work("seen", time.Hour, 1, 40, "linux")
	seen.v.State = contract.StatePaused
	w.submit(seen)
	w.peaks[fmt.Sprint(seen.v.Work, "/", contract.VariantKey(seen.v.Variants[0]))] = [2]uint64{seen.ram, 0}
	for i, size := range []uint64{20, 6} {
		j := work(fmt.Sprint("service", i), time.Hour, 1, size, "linux")
		j.v.Class, j.v.Variants[0].FirstRunHost = "interactive", j.ram
		w.submit(j)
	}
	for _, id := range []string{"first", "second"} {
		j := work(id, time.Hour, 1, 1, "linux")
		j.ram = gb / 50
		w.submit(j)
		if pl := w.step(t, 4*time.Minute); j.on == nil {
			t.Fatalf("%s waits: %+v", id, pl.Reasons)
		}
	}
	third := work("third", time.Hour, 1, 1, "linux")
	w.submit(third)
	for name, change := range map[string]func(*contract.MachineView){
		"no local relief":         func(m *contract.MachineView) { m.Sample.Relieves = false },
		"one unread":              func(m *contract.MachineView) { m.Sample.Attempts[2].Growth = nil },
		"one climbing":            func(m *contract.MachineView) { m.Sample.Attempts[2].Growth["ram"] = float64(gb) },
		"no room for a late jump": func(m *contract.MachineView) { m.Sample.Pools[0].FreeBytes -= 6 * gb },
	} {
		s := w.snapshot()
		change(&s.Machines[0])
		if pl := New().Plan(s); len(pl.Starts) != 0 {
			t.Errorf("%s: started %+v", name, pl.Starts)
		}
	}
	// The worker test TestLateGrowthStopsOrdinaryJobsBeforeServices covers relief.
	if pl := w.step(t, w.every); third.on == nil {
		t.Fatalf("third waits: %+v", pl.Reasons)
	}
}

// What holds back work of unknown size is only what may still grow beside it.
func TestUnknownWorkWaitsOnlyForNews(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		launching     bool
		begins        time.Duration // the start of the other job of unknown size, from now
		climbs        time.Duration
		alone, beside int // jobs that start now, and with production there
	}{
		"it has only begun":                       {false, -time.Second, 0, 0, 0},
		"it has stayed level":                     {false, -time.Minute, 0, 1, 1},
		"it climbs, and only one reading says so": {false, -4 * time.Second, time.Minute, 0, 0},
		"it climbs, and two say how fast":         {false, -7 * time.Second, time.Minute, 1, 1},
		"its command begins about now":            {true, 0, 0, 0, 0},
		"it will be in setup for a while":         {true, 10 * time.Minute, 0, 1, 1},
		"its setup takes longer than usual":       {true, -10 * time.Minute, 0, 1, 0},
	} {
		for _, serves := range []bool{false, true} {
			w := newWorld(box("a", 16, 64, "linux"))
			w.every, w.machines[0].Allowance = time.Second, 3*time.Second
			if serves {
				w.production("prod", 1, time.Hour, false)
				w.step(t, time.Minute)
			}
			other := work("other", time.Hour, 1, 1, "linux")
			other.n, other.on = 1, &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "other", Attempt: 1}, Machine: "a", Class: "experiment", Cores: 1, Guessed: true,
				Expected: map[string]uint64{"ram": gb}, StartedAt: w.now.Add(c.begins), LastSave: w.now}
			if c.launching {
				other.on.Launching, other.on.StartedAt, other.on.ForecastStart = true, w.now.Add(-20*time.Minute), w.now.Add(c.begins)
			}
			other.climbs = c.climbs
			w.submit(other)
			w.submitAged(work("new", time.Hour, 1, 1, "linux"))
			want := c.alone
			if serves {
				want = c.beside
			}
			pl := New().Plan(w.snapshot())
			if len(pl.Starts) != want {
				t.Errorf("%s, beside production %t: %d start, want %d", name, serves, len(pl.Starts), want)
			}
			if name == "it has only begun" {
				why := pl.Reasons["new"]
				if why.Code != contract.ReasonWaitingForRoom || why.Detail != "waiting for memory readings from other jobs whose size is still unknown" {
					t.Errorf("beside production %t: wrong wait reason: %+v", serves, why)
				}
			}
		}
	}

	// One that got large says how large those that came with it may get. Beside
	// production they wait until that much is free.
	for name, c := range map[string]struct {
		ram    uint64
		ran    time.Duration // when it started, from when the new job came
		starts int
	}{
		"large, and ran since":  {60, time.Minute, 0},
		"small, and ran since":  {2, time.Minute, 1},
		"large, but ran before": {60, -time.Hour, 1},
	} {
		w := newWorld(box("a", 16, 64, "linux"))
		w.production("prod", 1, time.Hour, false)
		w.step(t, time.Minute)
		w.submitAged(work("new", time.Hour, 1, 1, "linux"))
		at := w.jobs["new"].v.Queued.Add(c.ran)
		w.now = w.now.Add(5 * time.Minute)
		w.machines[0].Unsized = []contract.UnsizedRun{{Work: "other", Over: true, RAM: c.ram * gb, Start: at, End: at.Add(time.Minute)}}
		if pl := New().Plan(w.snapshot()); len(pl.Starts) != c.starts {
			t.Errorf("one was %s: %d start, want %d", name, len(pl.Starts), c.starts)
		}
		w.jobs["new"].v.Class = "production"
		if pl := New().Plan(w.snapshot()); len(pl.Starts) != 1 {
			t.Errorf("one was %s: production of unknown size does not start", name)
		}
	}

	// Nor does work of known size take the room that one there may yet need.
	for large, want := range map[bool]int{true: 0, false: 1} {
		w := newWorld(box("a", 16, 64, "linux"))
		w.production("prod", 1, time.Hour, false)
		w.submitAged(work("other", time.Hour, 1, 1, "linux"))
		w.step(t, time.Minute)
		if large {
			w.machines[0].Unsized = []contract.UnsizedRun{{Work: "like it", Over: true, RAM: 40 * gb, Start: w.now.Add(-30 * time.Second), End: w.now}}
		}
		known := work("known", time.Hour, 1, 20, "linux")
		w.peaks[fmt.Sprint(known.v.Work, "/", contract.VariantKey(known.v.Variants[0]))] = [2]uint64{known.ram, 0}
		w.submitAged(known)
		if pl := New().Plan(w.snapshot()); len(pl.Starts) != want {
			t.Errorf("one like it got large %t: %d start beside it, want %d", large, len(pl.Starts), want)
		}
	}

	// A place kept for later work of unknown size holds nobody back.
	w := newWorld(box("a", 16, 64, "linux", gpu("xpu:0", "xpu", 32)))
	w.machines[0].Allowance = 3 * time.Second
	whole := func(id string, known bool) {
		j := onGPU(work(id, time.Hour, 1, 8, "linux"), "xpu", 20)
		j.v.Variants[0].Exclusive = true
		if known {
			w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, j.card}
			w.seen[w.key(j, 0, "a")] = contract.Estimate{Duration: time.Hour, Success: 1, Samples: 9, Cores: 1, SaveTime: contract.Unknown}
		}
		w.submit(j)
		w.step(t, time.Minute)
	}
	whole("runs", true)
	whole("later", false)
	w.submit(work("small", time.Minute, 1, 1, "linux"))
	if pl := New().Plan(w.snapshot()); len(pl.Starts) != 1 || pl.Starts[0].Job != "small" {
		t.Errorf("%+v start beside a place kept for an hour from now, want the small one", pl.Starts)
	}
}

// Production starts as it always has, whatever is known of its size.
func TestProductionOfUnknownSizeStartsAtOnce(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 64, 256, "linux"))
	for i := range 40 {
		j := work(fmt.Sprint("j", i), time.Minute, 1, 1, "linux")
		j.v.Class = "production"
		w.submit(j)
	}
	if pl := New().Plan(w.snapshot()); len(pl.Starts) != 40 {
		t.Fatalf("%d of 40 start at once", len(pl.Starts))
	}
}

func (w *world) busy() bool {
	return slices.ContainsFunc(w.order, func(id string) bool { return !w.jobs[id].ended })
}

// chain is one recording of a production batch: its steps run one after the
// other, three on a card and the last on processors.
type chain struct {
	at, due time.Duration // submitted, and its deadline after everyone's
	steps   [4]time.Duration
}

// A real batch on two cards, with the times its steps held them, in the
// order its deadlines give.
var batch = []chain{
	{5400 * time.Millisecond, 0, [4]time.Duration{275 * time.Second, 490 * time.Second, 306 * time.Second, 12 * time.Second}},
	{4 * time.Second, 1 * time.Millisecond, [4]time.Duration{199 * time.Second, 269 * time.Second, 178 * time.Second, 4 * time.Second}},
	{100 * time.Millisecond, 163 * time.Millisecond, [4]time.Duration{157 * time.Second, 278 * time.Second, 121 * time.Second, 8 * time.Second}},
	{0, 449 * time.Millisecond, [4]time.Duration{151 * time.Second, 209 * time.Second, 223 * time.Second, 15 * time.Second}},
	{time.Second, 506 * time.Millisecond, [4]time.Duration{141 * time.Second, 218 * time.Second, 297 * time.Second, 29 * time.Second}},
}

// replay runs chains on two cards. The queue hears that a step's processes
// are gone, and accepts its result settle later. It returns when each chain
// was done, how long steps waited after the one before them, and how long
// cards stood empty although there was a step to run.
func replay(t *testing.T, planner contract.Planner, chains []chain, settle time.Duration, fails int) (done []time.Duration, worst, idle time.Duration) {
	w := newWorld(box("a", 24, 96, "linux", gpu("xpu:0", "xpu", 32), gpu("xpu:1", "xpu", 32)))
	id := func(c, k int) string { return fmt.Sprintf("c%d-%d", c, k) }
	events := []time.Time{}
	soon := func(d ...time.Duration) {
		for _, d := range d {
			events = append(events, w.now.Add(d))
		}
	}
	for c := range chains {
		soon(chains[c].at)
	}
	ends, gone, ready := map[string]time.Time{}, map[string]time.Time{"": t0}, map[string]time.Time{}
	done = make([]time.Duration, len(chains))
	free := map[string]time.Time{"xpu:0": t0, "xpu:1": t0}
	in := 0
	for steps := 0; len(events) > 0; steps++ {
		slices.SortFunc(events, time.Time.Compare)
		w.now, events = events[0], events[1:]
		for c, x := range chains {
			if w.now.Sub(t0) < x.at || w.jobs[id(c, 0)] != nil {
				continue
			}
			in++
			for k, run := range x.steps {
				j := work(id(c, k), run, 0.8, 7, "linux")
				if k < 3 {
					onGPU(j, "xpu", 31)
					j.v.Variants[0].Exclusive = true
				}
				by := t0.Add(24*time.Hour + x.due)
				j.v.Class, j.v.Stage, j.v.Deadline, j.v.Ready = "production", k, &by, k == 0
				if k > 0 {
					j.v.Upstream = id(c, k-1)
				}
				w.submit(j)
				w.seen[w.key(j, 0, "a")] = contract.Estimate{Duration: run, Spread: run / 10, Success: 1, Samples: 9, Cores: j.cores, SaveTime: contract.Unknown}
				w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, j.card}
			}
		}
		for c := range chains {
			for k := range 4 {
				j := w.jobs[id(c, k)]
				if j == nil || j.on == nil {
					continue
				}
				switch at := gone[id(c, k)]; {
				case at.IsZero() && !w.now.Before(ends[id(c, k)]):
					gone[id(c, k)] = w.now
					j.on.Exited, j.on.ExitedAt = true, w.now
					j.ram, j.card, j.cores = 0, 0, 0
					for _, d := range j.on.Devices {
						free[d] = w.now
					}
					soon(settle, settle+time.Second, 5*time.Second+time.Millisecond) // the last once nobody waits for it any more
				case !at.IsZero() && !w.now.Before(at.Add(settle)):
					j.ended, j.on = true, nil
					done[c] = w.now.Sub(t0)
					if k < 3 && c != fails {
						w.jobs[id(c, k+1)].v.Ready, ready[id(c, k+1)] = true, w.now
					} else if k < 3 { // nothing follows a step that failed
						for _, id := range []string{id(c, 1), id(c, 2), id(c, 3)} {
							w.jobs[id].ended = true
						}
					}
				}
			}
		}
		s := w.snapshot()
		for i := range s.Machines[0].Sample.Attempts {
			if r := &s.Machines[0].Sample.Attempts[i]; !gone[r.Ref.Job].IsZero() {
				r.Incomplete = true
			}
		}
		s.Machines[0].Sample.Attempts = slices.DeleteFunc(s.Machines[0].Sample.Attempts, func(r contract.AttemptReading) bool { return r.Incomplete })
		pl := planner.Plan(s)
		s.Machines[0].Running = slices.DeleteFunc(s.Machines[0].Running, func(a contract.RunningAttempt) bool { return a.Exited }) // they take nothing any more
		mustHold(t, s, pl)
		w.obey(pl)
		for id, j := range w.jobs {
			j.v.Opening = pl.Openings[id]
		}
		for _, st := range pl.Starts {
			ends[st.Job] = w.now.Add(w.jobs[st.Job].run[0])
			soon(w.jobs[st.Job].run[0])
			if at, ok := ready[st.Job]; ok {
				worst = max(worst, w.now.Sub(at))
			}
			for _, d := range st.Devices {
				if in == len(chains) { // empty since it was free and this step's turn had come
					idle += w.now.Sub(later(free[d], gone[w.jobs[st.Job].v.Upstream]))
				}
			}
		}
		if steps > 5000 {
			t.Fatal("the batch never ends")
		}
	}
	for id, j := range w.jobs {
		if !j.ended {
			t.Fatalf("%s never ran", id)
		}
	}
	return done, worst, idle
}

// A project's work that has begun is finished before more of it starts, and
// the card is kept for the next step only while the last result is accepted.
func TestBegunWorkIsFinishedFirst(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name        string
		settle      time.Duration
		fails       int
		waits, idle time.Duration // most a step may wait, and a card may stand empty in all
	}{
		{"as it was", 600 * time.Millisecond, -1, time.Second, 9 * time.Second},
		{"a step fails, so nothing follows it", 600 * time.Millisecond, 3, time.Second, 9 * time.Second},
		{"results take five minutes to accept", 5 * time.Minute, -1, 15 * time.Minute, 128*time.Second + 5*time.Millisecond},
	} {
		done, worst, idle := replay(t, New(), batch, c.settle, c.fails)
		t.Logf("%s: chains done at %v, longest wait %v, cards empty %v", c.name, done, worst, idle)
		if worst > c.waits || idle > c.idle {
			t.Errorf("%s: a next step waited %v (at most %v) and cards stood empty for %v (at most %v)", c.name, worst, c.waits, idle, c.idle)
		}
	}
}

// What is kept for a next step is kept from work behind it only, and not for long.
func TestANextStepKeepsItsPlace(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		change func(ended *contract.RunningAttempt, other *contract.JobView)
		starts bool
	}{
		{"new work of the same rank", func(*contract.RunningAttempt, *contract.JobView) {}, false},
		{"its room was due", func(_ *contract.RunningAttempt, o *contract.JobView) {
			o.Opening = &contract.Opening{Since: t0, By: t0, Machine: "a", Devices: []string{"xpu:0"}}
		}, false},
		{"higher rank", func(_ *contract.RunningAttempt, o *contract.JobView) { o.Priority = "urgent" }, true},
		{"a project that has had less", func(_ *contract.RunningAttempt, o *contract.JobView) { o.Project = "other" }, true},
		{"the result is late", func(a *contract.RunningAttempt, _ *contract.JobView) { a.ExitedAt = a.ExitedAt.Add(-time.Minute) }, true},
		{"the step was stopped", func(a *contract.RunningAttempt, _ *contract.JobView) { a.Stopping = true }, true},
	} {
		w := newWorld(box("a", 8, 32, "linux", gpu("xpu:0", "xpu", 32)))
		first, next, other := onGPU(work("first", time.Hour, 1, 4, "linux"), "xpu", 31), onGPU(work("next", time.Hour, 1, 4, "linux"), "xpu", 31), onGPU(work("other", time.Hour, 1, 4, "linux"), "xpu", 31)
		for _, j := range []*truth{first, next, other} {
			j.v.Class, j.v.Variants[0].Exclusive, j.v.Variants[0].FirstRunHost, j.v.Variants[0].FirstRunDevice = "production", true, j.ram, j.card
		}
		next.v.Ready, next.v.Upstream, next.v.Stage = false, "first", 1
		w.usage["p"] = 100
		w.submit(first)
		w.step(t, time.Minute)
		w.submit(next, other)
		first.ram, first.card, first.cores = 0, 0, 0
		first.on.Exited, first.on.ExitedAt = true, w.now
		c.change(first.on, &other.v)
		s := w.snapshot()
		s.Machines[0].Sample.Attempts = nil
		pl := New().Plan(s)
		if started := len(pl.Starts) > 0; started != c.starts || started && pl.Starts[0].Job != "other" {
			t.Errorf("%s: starts %+v, want other to start: %t", c.name, pl.Starts, c.starts)
		}
	}
}

// The next step goes ahead of its own project's due work only while no other
// project has had less: else each step would put off that project's turn.
func TestBegunWorkLeavesOthersTheirTurn(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		used float64 // by the other project; this one has used 100
		want string
	}{{200, "next"}, {0, "due"}} {
		w := newWorld(box("a", 8, 32, "linux", gpu("xpu:0", "xpu", 32)))
		next, due, other := onGPU(work("next", time.Hour, 1, 4, "linux"), "xpu", 31), onGPU(work("due", time.Hour, 1, 4, "linux"), "xpu", 31), onGPU(work("other", time.Hour, 1, 4, "linux"), "xpu", 31)
		for _, j := range []*truth{next, due, other} {
			j.v.Class, j.v.Variants[0].Exclusive, j.v.Variants[0].FirstRunHost, j.v.Variants[0].FirstRunDevice = "production", true, j.ram, j.card
		}
		next.v.Stage, other.v.Project = 1, "other"
		due.v.Opening = &contract.Opening{Since: t0, By: t0, Machine: "a", Devices: []string{"xpu:0"}}
		w.usage["p"], w.usage["other"] = 100, c.used
		w.submit(next, due, other)
		if pl := New().Plan(w.snapshot()); len(pl.Starts) != 1 || pl.Starts[0].Job != c.want {
			t.Errorf("the other project has used %v: starts %+v, want %s", c.used, pl.Starts, c.want)
		}
	}
}

// CUDA has failed to allocate over file cache the kernel counted as free, so
// jobs share a unified card only within RAM that is free, or that the worker
// can free before the launch.
func TestUnifiedCardSharesWhatTheWorkerCanFree(t *testing.T) {
	t.Parallel()
	card := gpu("cuda:0", "cuda", 121)
	card.Unified = true
	m := box("a", 20, 121, "linux", card)
	m.Inventory.Kind.MemoryLayout = "unified"
	ram := &m.Sample.Pools[0]
	ram.ReserveBytes = 4 * gb
	w := newWorld(m)
	job := func(id, class string, need uint64) *truth {
		j := onGPU(work(id, time.Hour, 1, need, "linux"), "cuda", 0)
		j.v.Class = class
		j.v.Variants[0].FirstRunHost = need * gb
		w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{need * gb, 0}
		return j
	}
	service, next := job("service", "interactive", 47), job("next", "experiment", 50)
	w.submit(service)
	if pl := w.step(t, time.Minute); len(pl.Starts) != 1 {
		t.Fatalf("the service did not start: %+v", pl.Reasons)
	}
	w.submit(next)
	// 74 GiB is available beside the service: 13 free, 61 file cache.
	ram.ReclaimableBytes = 61 * gb
	pl := New().Plan(w.snapshot())
	mustHold(t, w.snapshot(), pl)
	why := pl.Reasons["next"]
	if len(pl.Starts) != 0 || why.Code != contract.ReasonWaitingForRoom || why.By != nil {
		t.Fatalf("a service that never ends leaves 9 GiB free at once: starts %+v, reason %+v", pl.Starts, why)
	}
	for _, text := range []string{"needs 50.0 GiB of RAM free at once", "9.0 GiB is free or can be freed", "61.0 GiB more is file cache", "held by service"} {
		if !strings.Contains(why.Detail, text) {
			t.Errorf("%q does not say %q", why.Detail, text)
		}
	}
	if strings.Contains(why.Next, "gathering") {
		t.Errorf("nothing is being gathered, but it says %q", why.Next)
	}
	ram.CacheAdvice = contract.CacheNeedsPermission
	if why := New().Plan(w.snapshot()).Reasons["next"]; why.Next != contract.CacheNeedsPermission {
		t.Errorf("only that cache is in the way, but the owner is told %q", why.Next)
	}
	for own, starts := range map[uint64]int{40: 0, 41: 1, 80: 1} {
		ram.ReleasableBytes = own * gb
		s := w.snapshot()
		pl := New().Plan(s)
		mustHold(t, s, pl)
		if len(pl.Starts) != starts {
			t.Errorf("%d GiB of the cache is the worker's own: %d starts, want %d: %+v", own, len(pl.Starts), starts, pl.Reasons)
		}
	}
}

// Where a GPU shares RAM, small GPU work starts on a server the worker keeps
// ready. With none it waits, whatever is free, and the rest goes on: work
// without the GPU, and work that opens its own context.
func TestGPUWorkWaitsForItsServer(t *testing.T) {
	t.Parallel()
	card := gpu("cuda:0", "cuda", 121)
	card.Unified = true
	for _, tc := range []struct {
		name  string
		shape func(j *truth)
		waits bool
	}{
		{"small GPU job", func(j *truth) { onGPU(j, "cuda", 0) }, true},
		{"model server", func(j *truth) { onGPU(j, "cuda", 0).v.Class = "interactive" }, false},
		{"job that lost its servers", func(j *truth) { onGPU(j, "cuda", 0).v.NoGPUServer = true }, false},
		{"no GPU", func(*truth) {}, false},
	} {
		m := box("a", 20, 121, "linux", card)
		m.Inventory.Kind.MemoryLayout = "unified"
		ram := &m.Sample.Pools[0]
		ram.FreeBytes, ram.ReclaimableBytes, ram.ReleasableBytes, ram.ReserveBytes, ram.NoGPUServer = 60*gb, 20*gb, 20*gb, 4*gb, true
		w := newWorld(m)
		j := work("next", time.Minute, 1, 30, "linux")
		tc.shape(j)
		w.submit(j)
		s := w.snapshot()
		pl := New().Plan(s)
		mustHold(t, s, pl)
		if (len(pl.Starts) == 1) == tc.waits || tc.waits && pl.Reasons["next"].Detail != contract.NoGPUServerDetail {
			t.Fatalf("%s: starts %+v, reason %+v", tc.name, pl.Starts, pl.Reasons["next"])
		}
		s.Machines[0].Sample.Pools[0].NoGPUServer = false
		if pl := New().Plan(s); len(pl.Starts) != 1 {
			t.Fatalf("still held with a server ready: %+v", pl.Reasons["next"])
		}
	}
}

// A GPU job that couldn't start yet held 90 GiB of an idle machine for an
// hour, and running work was stopped for it. It takes its turn once there is a
// GPU server for it. Production keeps its place meanwhile, lent to work
// that gives it back at once.
func TestNoRoomIsHeldForWorkWithoutAGPUServer(t *testing.T) {
	t.Parallel()
	card := gpu("cuda:0", "cuda", 121)
	card.Unified = true
	for _, tc := range []struct {
		name, class string
		runs        bool // a low job of 60 GiB is running, instead of waiting
		restarts    bool // that one can start over
		starts      bool // it starts while there is no server
	}{
		{"others start", "experiment", false, false, true},
		{"nothing stops", "experiment", true, true, false},
		{"nothing stops for production", "production", true, true, false},
		{"production keeps its place", "production", false, false, false},
		{"production lends its place", "production", false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := box("a", 20, 121, "linux", card)
			m.Inventory.Kind.MemoryLayout = "unified"
			ram := &m.Sample.Pools[0]
			ram.FreeBytes, ram.ReclaimableBytes, ram.ReleasableBytes, ram.NoGPUServer = 110*gb, 20*gb, 20*gb, true
			w := newWorld(m)
			job := func(id, class string, need uint64) *truth {
				j := work(id, time.Hour, 1, need, "linux")
				j.v.Class, j.v.Variants[0].FirstRunHost = class, need*gb
				w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{need * gb, 0}
				w.seen[w.key(j, 0, "a")] = contract.Estimate{Duration: time.Hour, Spread: time.Minute, Success: 1, Samples: 9, Cores: 1, SaveTime: contract.Unknown}
				return j
			}
			big, low := job("big", tc.class, 90), job("low", "experiment", 60)
			onGPU(big, "cuda", 0)
			if big.v.Priority = "normal"; tc.class == "production" {
				big.v.Priority = "urgent"
			}
			low.v.Priority, low.v.Preemptible = "low", tc.restarts
			if tc.runs {
				low.n = 1
				low.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "low", Attempt: 1}, Machine: "a", Class: "experiment", Cores: 1, Threads: 1,
					Expected: map[string]uint64{"ram": 60 * gb}, StartedAt: t0.Add(-time.Minute)}
			}
			w.submit(big, low)
			s := w.snapshot()
			pl := New().Plan(s)
			mustHold(t, s, pl)
			if (len(pl.Starts) == 1) != tc.starts || len(pl.Stops) > 0 {
				t.Fatalf("starts %+v, stops %+v; reasons %+v", pl.Starts, pl.Stops, pl.Reasons)
			}
			if held := pl.Openings["big"] != nil; held != (tc.class == "production") {
				t.Errorf("holds room for it: %t", held)
			}
			s.Machines[0].Sample.Pools[0].NoGPUServer = false
			if pl := New().Plan(s); len(pl.Starts)+len(pl.Stops) != 1 || len(pl.Starts) == 1 && pl.Starts[0].Job != "big" {
				t.Errorf("not its turn once there is a server: starts %+v, stops %+v; reasons %+v", pl.Starts, pl.Stops, pl.Reasons)
			}
		})
	}
}

// crowded is a machine whose every core has a small job on it that would
// start over. Its reading of free cores says none, whatever has just left.
func crowded(free uint64) *world {
	w := newWorld(box("a", 16, 62, "linux", gpu("xpu:0", "xpu", 32), gpu("xpu:1", "xpu", 32)))
	w.machines[0].Sample.FreeCPUs, w.machines[0].Sample.Pools[0].FreeBytes = 0, (18*2+free)*gb
	for i := range 18 {
		j := work(fmt.Sprintf("small%02d", i), 20*time.Minute, 1, 2, "linux")
		j.v.Preemptible, j.v.Variants[0].FirstRunHost, j.n = true, 2*gb, 1
		j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: "a", Class: "experiment", Cores: 1, Threads: 1,
			Expected: map[string]uint64{"ram": 2 * gb}, StartedAt: t0.Add(time.Duration(i-180) * time.Second)}
		w.submit(j)
	}
	return w
}

func (w *world) production(id string, cores float64, run time.Duration, card bool) {
	p := work(id, run, cores, 7, "linux")
	if card {
		onGPU(p, "xpu", 31).v.Variants[0].Exclusive = true
	}
	p.v.Class, p.v.Priority, p.v.Variants[0].FirstRunHost = "production", "urgent", 7*gb
	w.seen[w.key(p, 0, "a")] = contract.Estimate{Duration: run, Spread: run / 10, Success: 1, Samples: 9, Cores: cores, SaveTime: contract.Unknown}
	w.peaks[fmt.Sprint(p.v.Work, "/", contract.VariantKey(p.v.Variants[0]))] = [2]uint64{p.ram, p.card}
	w.submit(p)
}

// Production starts at once and shares cores with the work it outranks. Only
// memory it lacks is worth stopping work for, and only as much as lets it start.
func TestProductionStopsNoMoreThanItNeeds(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		free          uint64
		cards         int
		setup         string // beside the only launch its worker allows
		starts, stops int
	}{
		"a short step shares cores":        {free: 12, starts: 1},
		"two cards share cores":            {free: 30, cards: 2, starts: 2},
		"memory for the second is cleared": {free: 12, cards: 2, starts: 2, stops: 1},
		"a setup keeps no launch":          {free: 30, cards: 1, setup: "building", starts: 1},
		"stopping work frees no launch":    {free: 30, cards: 1, setup: "stopping"},
	} {
		w := crowded(c.free)
		switch c.setup {
		case "building":
			w.machines[0].Environments = map[string]contract.EnvironmentPreparation{"e": {State: contract.EnvironmentBuilding}}
		case "stopping": // it holds that launch until its installer exits
			w.machines[0].BuildRAM = gb
		}
		if c.cards == 0 {
			w.production("step", 0.4, 15*time.Second, false)
		}
		for i := range c.cards {
			w.production(fmt.Sprint("card", i), 0.8, 5*time.Minute, true)
		}
		starts, stops := 0, 0
		for range 8 { // the same few seconds, in which the reading has not caught up
			if w.machines[0].SetupPermits = 4; c.setup != "" {
				w.machines[0].SetupPermits = 1
			}
			pl := New().Plan(w.snapshot())
			w.obey(pl)
			starts, stops = starts+len(pl.Starts), stops+len(pl.Stops)
			for id, j := range w.jobs {
				if j.v.Opening = pl.Openings[id]; j.on != nil && j.on.Stopping {
					j.on, j.ended = nil, true
				}
			}
			w.now = w.now.Add(time.Second)
		}
		if starts != c.starts || stops != c.stops {
			t.Errorf("%s: %d starts and %d stops, want %d and %d", name, starts, stops, c.starts, c.stops)
		}
	}
}

// Short production steps that overlap for a while still share cores with the
// work they outrank: stopping it would give them no more than they take anyway.
func TestOverlappingProductionStopsNothing(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 10, 24, "linux"))
	for i := range 10 {
		j := work(fmt.Sprint("small", i), time.Hour, 1, 1, "linux")
		j.v.Preemptible, j.v.Variants[0].FirstRunHost = true, gb
		w.submit(j)
	}
	for range 5 {
		w.step(t, time.Minute)
	}
	for i, cores := range []float64{5, 3, 5} {
		j := work(fmt.Sprint("step", i), 5*time.Minute, cores, 1, "linux")
		j.v.Class, j.v.Variants[0].FirstRunHost = "production", gb
		w.submit(j)
		w.step(t, 10*time.Second)
		if j.on == nil || w.stops > 0 {
			t.Fatalf("step %d started %t, %d stops", i, j.on != nil, w.stops)
		}
	}
}

// The cores of low work are lent to new work once. As many normal jobs start
// beside it as if it weren't there, however crowded it is, whatever the work
// there used before, and beside production too. None of it stops for that: it
// would find the cores unused and start again a moment later (#4037).
func TestLowWorkLendsItsCoresOnce(t *testing.T) {
	t.Parallel()
	const cores = 20
	check := func(wants, production, lows, normals int, age time.Duration, before float64) {
		w := newWorld(box("a", cores, 200, "linux"))
		share := min(1, float64(cores-production)/float64(max(1, lows+normals)))
		now := map[string]float64{}
		for i := range production + lows + normals {
			j := work(fmt.Sprintf("j%02d", i), 10*time.Hour, 1, 1, "linux")
			j.v.Preemptible, j.v.Variants[0].FirstRunHost, j.n = true, gb, 1
			ran := 20 * time.Minute
			switch now[j.v.ID] = share; {
			case i < production:
				j.v.Class, now[j.v.ID] = "production", 1
			case i < production+lows:
				j.v.Priority, ran = "low", age
			}
			j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: "a", Class: j.v.Class, Cores: 1, Threads: 1,
				Expected: map[string]uint64{"ram": gb}, StartedAt: t0.Add(-ran)}
			w.submit(j)
		}
		for i := range 40 {
			j := work(fmt.Sprintf("new%02d", i), 20*time.Minute, float64(wants), 1, "linux")
			w.seen[w.key(j, 0, "a")] = contract.Estimate{Duration: 20 * time.Minute, Spread: time.Minute, Success: 1, Samples: 9, Cores: float64(wants), SaveTime: contract.Unknown}
			w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{gb, 0}
			w.submitAged(j)
		}
		s := w.snapshot()
		one := 1.0
		for i := range s.Machines[0].Sample.Attempts {
			r, a := &s.Machines[0].Sample.Attempts[i], s.Machines[0].Running[i]
			r.Cores, r.Wants, r.CPUSeconds = now[r.Ref.Job], &one, now[r.Ref.Job]*t0.Sub(a.StartedAt).Seconds()
			if a.Class != "production" && w.jobs[r.Ref.Job].v.Priority != "low" {
				r.CPUSeconds *= before // until a moment ago
			}
		}
		pl := New().Plan(s)
		room := max(0, cores-production-normals)
		n := len(pl.Starts) * wants
		if n > room+wants-1 || n < room-wants+1 || len(pl.Stops) > 0 {
			t.Errorf("%d jobs of %d cores started and %d low ones stopped beside %d in production, %d normal and %d low, %v old, %v times as wide before",
				len(pl.Starts), wants, len(pl.Stops), production, normals, lows, age, before)
		}
	}
	for normals := range 45 {
		for _, lows := range []int{0, 1, 3, 8} {
			for _, wants := range []int{1, 4} {
				for _, production := range []int{0, 1} {
					check(wants, production, lows, normals, 20*time.Minute, 1)
					for _, before := range []float64{0.1, 1, 10} {
						check(wants, production, lows, normals, time.Minute, before)
					}
				}
			}
		}
	}
}

// Sharing is only where production begins: cores of its own are worth clearing
// where it gains more by them than the work there loses.
func TestProductionClearsCoresWorthHaving(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		cores     float64
		run, most time.Duration
		saves     bool
	}{
		"beside work that just began":      {cores: 8, run: 10 * time.Minute, most: 13 * time.Minute},
		"an hour beside work it can save":  {cores: 8, run: time.Hour, most: 66 * time.Minute, saves: true},
		"three hours on the whole machine": {cores: 16, run: 3 * time.Hour, most: 200 * time.Minute, saves: true},
	} {
		w := newWorld(box("a", 16, 128, "linux"))
		for i := range 30 {
			j := work(fmt.Sprintf("small%02d", i), 2*time.Hour, 1, 2, "linux")
			j.v.Preemptible, j.v.Resumable, j.v.Variants[0].FirstRunHost, j.save, j.n = true, c.saves, 2*gb, 5*time.Second, 1
			j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: "a", Class: "experiment", Cores: 1, Threads: 1, Resumable: c.saves,
				Expected: map[string]uint64{"ram": 2 * gb}, StartedAt: t0.Add(-5 * time.Second), LastSave: t0}
			w.submit(j)
		}
		w.production("step", c.cores, c.run, false)
		for !w.jobs["step"].ended && w.now.Sub(t0) <= c.most {
			w.step(t, 10*time.Second)
		}
		if !w.jobs["step"].ended {
			t.Errorf("%s: not finished after %s, though it takes %s alone", name, c.most, c.run)
		}
	}
}

// Work a machine ran out of memory under goes back only to a larger opening,
// or to the machine with nothing else there.
func TestARefusalNeedsALargerOpening(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		beside, needs uint64
		starts        int
	}{
		"as little as it ran out of": {beside: 21, needs: 12},
		"more than it ran out of":    {beside: 12, needs: 12, starts: 1},
		"all there is":               {needs: 40, starts: 1},
	} {
		w := newWorld(box("a", 8, 32, "linux"))
		if c.beside > 0 {
			o := work("other", time.Hour, 1, c.beside, "linux")
			o.on, o.n = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "other", Attempt: 1}, Machine: "a", Class: "experiment", Cores: 1,
				Expected: map[string]uint64{"ram": c.beside * gb}, StartedAt: t0.Add(-time.Minute)}, 1
			w.submit(o)
		}
		j := work("big", time.Hour, 1, 8, "linux")
		j.v.Variants[0].FirstRunHost = 8 * gb
		j.v.Refusals = contract.Refusals{{Machine: "a", Kind: contract.RefusedRAM, Need: map[string]uint64{"ram": c.needs * gb}}}
		w.submit(j)
		if pl := New().Plan(w.snapshot()); len(pl.Starts) != c.starts {
			t.Errorf("%s: %d starts, want %d (%+v)", name, len(pl.Starts), c.starts, pl.Reasons["big"])
		}
	}
}

// A job whose runs keep being stopped as the RAM runs out pushes less important
// work aside a few times, then ever more rarely. Room that is free is another
// matter: it starts there at once.
func TestWorkThatKeepsRunningOutStopsPushing(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		times         int
		ago           time.Duration
		alone         bool
		stops, starts int
		told          bool
	}{
		"twice":                 {times: 2, stops: 1},
		"three times":           {times: 3, told: true},
		"after its wait":        {times: 3, ago: 31 * time.Minute, told: true},
		"three times, long ago": {times: 3, ago: 33 * time.Minute, stops: 1},
		"four times, long ago":  {times: 4, ago: 33 * time.Minute, told: true},
		"many times, long ago":  {times: 99, ago: 65 * time.Minute, stops: 1},
		"with the machine free": {times: 3, ago: 2 * time.Minute, alone: true, starts: 1},
	} {
		w := newWorld(box("a", 8, 32, "linux"))
		low := work("low", 10*time.Hour, 1, 20, "linux")
		low.v.Priority, low.v.Preemptible = "low", true
		j := work("big", time.Hour, 1, 20, "linux")
		for _, x := range []*truth{low, j} {
			w.seen[w.key(x, 0, "a")] = contract.Estimate{Duration: x.run[0], Spread: time.Minute, Success: 1, Samples: 20, Cores: 1, SaveTime: contract.Unknown}
			w.peaks[fmt.Sprint(x.v.Work, "/", contract.VariantKey(x.v.Variants[0]))] = [2]uint64{x.ram, 0}
		}
		if !c.alone {
			low.on, low.n = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "low", Attempt: 1}, Machine: "a", Class: "experiment", Cores: 1,
				Expected: map[string]uint64{"ram": 20 * gb}, StartedAt: t0.Add(-time.Minute)}, 1
			w.submit(low)
		}
		for i := range c.times {
			r := contract.Refusal{Machine: "a", Kind: contract.RefusedRAM, Reason: "it was stopped", At: w.now.Add(-c.ago - time.Duration(c.times-1-i)*24*time.Hour), Need: map[string]uint64{"ram": 21 * gb}}
			j.v.Refusals = j.v.Refusals.With(r.StoppedAfter(j.v.Refusals.RAM("a"), 22*gb))
		}
		w.submit(j)
		if pl := New().Plan(w.snapshot()); len(pl.Stops) != c.stops || len(pl.Starts) != c.starts {
			t.Errorf("%s: %d stops and %d starts, want %d and %d (%+v)", name, len(pl.Stops), len(pl.Starts), c.stops, c.starts, pl.Reasons["big"])
		} else if why := pl.Reasons["big"]; c.told != (strings.Contains(why.Next, "other programs on that machine") && strings.HasPrefix(why.Detail, "it was stopped")) {
			t.Errorf("%s: its owner reads %+v", name, why)
		}
	}
}

// Work that ends before anyone can tell its size, or fails and teaches none,
// still shows that more of it may run. Large work that follows a pause does
// not profit from what small work showed before.
func TestShortUnknownWorkDoesNotQueueBehindItself(t *testing.T) {
	t.Parallel()
	for _, run := range []time.Duration{2 * time.Second, 4 * time.Second} {
		w := newWorld(box("a", 20, 64, "linux"))
		w.every = time.Second
		w.machines[0].Allowance = 3 * time.Second
		small := func(i int) *truth {
			j := work(fmt.Sprintf("j%03d", i), run, 1, 1, "linux")
			j.ram, j.climbs = gb/5, run
			return j
		}
		for i := range 300 {
			w.submit(small(i))
		}
		took := time.Duration(0)
		for w.busy() && took < 20*time.Minute {
			w.step(t, w.every)
			clear(w.peaks) // it fails, and teaches no size
			took += w.every
		}
		if took > 100*time.Second {
			t.Errorf("300 jobs of %v took %v on 20 cores", run, took)
		}
		w.now = w.now.Add(time.Minute)
		for i := range 10 {
			j := work(fmt.Sprintf("large%d", i), time.Minute, 1, 16, "linux")
			j.climbs = 30 * time.Second
			w.submit(j)
		}
		if pl := New().Plan(w.snapshot()); len(pl.Starts) != 1 {
			t.Errorf("%d large jobs start at once after a pause, want 1", len(pl.Starts))
		}
	}
}

// A launch the worker refused because freeing its cache wasn't enough waits
// while the worker would refuse it again. A running guess counts for what it
// uses, not for all it was granted, for both of them. On a card nobody else uses
// it frees no cache first, so nothing is left to wait for.
func TestCacheRefusalWaitsWhileTheWorkerWouldRefuse(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		reclaimable uint64
		own         uint64 // of that, what the worker can free
		shared      bool
		refused     bool // for want of a drop that helped, a moment ago
		starts      int
	}{{75, 0, true, true, 0}, {25, 0, true, true, 1}, {90, 0, false, true, 1}, {90, 20, true, false, 0}, {90, 25, true, false, 1}} {
		reclaimable, starts := c.reclaimable, c.starts
		card := gpu("cuda:0", "cuda", 121)
		card.Unified = true
		m := box("a", 20, 121, "linux", card)
		m.Inventory.Kind.MemoryLayout = "unified"
		ram := &m.Sample.Pools[0]
		ram.ReserveBytes, ram.ReclaimableBytes, ram.ReleasableBytes = 4*gb, reclaimable*gb, c.own*gb
		w := newWorld(m)
		w.every = 5 * time.Second
		first := onGPU(work("first", time.Hour, 1, 10, "linux"), "cuda", 0)
		next := onGPU(work("next", time.Hour, 1, 40, "linux"), "cuda", 0)
		w.peaks[fmt.Sprint(next.v.Work, "/", contract.VariantKey(next.v.Variants[0]))] = [2]uint64{40 * gb, 0}
		w.submit(next)
		if c.shared {
			w.submit(first)
			first.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "first", Attempt: 1}, Machine: "a", Devices: []string{"cuda:0"}, Cores: 1,
				Expected: map[string]uint64{"ram": 60 * gb}, StartedAt: t0.Add(-10 * time.Minute), Class: "experiment", Guessed: true}
		}
		key := contract.VariantKeyOn(next.v.Variants[0], m.Inventory.KindFor(next.v.Variants[0].Target))
		if c.refused {
			next.v.Refusals = contract.Refusals{{Machine: "a", Variant: key, Kind: contract.RefusedCache, At: t0, After: 32 * time.Minute, Times: 6, Worker: contract.WorkerID{Session: "a", Fingerprint: "fp"}}}
		}
		s := w.snapshot()
		pl := New().Plan(s)
		if len(pl.Starts) != starts {
			t.Errorf("%d GiB in cache, %d of it the worker's to free: %d starts, want %d: %+v", reclaimable, c.own, len(pl.Starts), starts, pl.Reasons["next"])
			continue
		}
		if starts == 1 {
			mv := s.Machines[0]
			mv.Sample.Pools = slices.Clone(mv.Sample.Pools)
			pool := &mv.Sample.Pools[0]
			pool.ReclaimableBytes -= pool.ReleasableBytes // it has its cache dropped if it must
			pool.ReleasableBytes = 0
			if why := workerRefuses(mv, pl.Starts[0], "experiment", w.now); why != "" {
				t.Errorf("the worker refuses what was started: %s", why)
			}
		}
	}
}

// A job that has loaded nothing yet says nothing about what it will use, and a
// size its author stated is no guess because its RAM is one. Either way nothing
// that needs most of the card starts beside it.
func TestACardIsNotFreeBeforeItsJobLoads(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name      string
		card, ram uint64 // that both jobs state
		keeps     uint64 // of the card, by its driver
		after     time.Duration
		uses      uint64
	}{
		{"all stated", 24, 4, 0, 5 * time.Second, 0},
		{"no RAM stated", 24, 0, 0, 5 * time.Second, 0},
		{"no RAM stated, on a card whose driver keeps some", 24, 0, 1, 5 * time.Second, 0},
		{"no RAM stated, loaded a little and stayed level", 24, 0, 0, 10 * time.Minute, 2},
		{"nothing stated", 0, 0, 0, 5 * time.Second, 0},
	} {
		w := newWorld(box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 24)))
		w.machines[0].Sample.Pools[1].FreeBytes -= c.keeps * gb
		job := func(id string, card uint64) *truth {
			j := onGPU(work(id, time.Hour, 1, 4, "linux"), "cuda", 24)
			j.v.Variants[0].FirstRunHost, j.v.Variants[0].FirstRunDevice = c.ram*gb, card*gb
			return j
		}
		first := job("first", c.card)
		w.submit(first)
		pl := New().Plan(w.snapshot())
		if len(pl.Starts) != 1 {
			t.Fatalf("%s: the first didn't start: %+v", c.name, pl.Reasons)
		}
		st := pl.Starts[0]
		first.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "first", Attempt: 1}, Machine: "a", Devices: st.Devices, Whole: st.Whole, Cores: 1, Class: "experiment",
			Expected: st.Expected, StartedAt: t0.Add(-c.after)}
		first.on.SizedFrom(st.MemorySources)
		w.submit(job("next", 20))
		s := w.snapshot()
		m := &s.Machines[0]
		m.Sample.Pools[1].FreeBytes = (24 - c.keeps - c.uses) * gb
		used := map[string]uint64{"ram": gb, "cuda:0": c.uses * gb}
		m.Sample.Attempts = []contract.AttemptReading{{Ref: first.on.Ref, Clean: true, Footprint: used, HighWater: used, Growth: map[string]float64{"ram": 0, "cuda:0": 0}}}
		if pl := New().Plan(s); len(pl.Starts) != 0 {
			t.Errorf("%s: a job that needs most of the card started beside it, sized %v", c.name, st.MemorySources)
		}
	}
}

// workerRefuses is the worker's own check of a start: running work at what the
// queue counts it for, and the start at its grant.
func workerRefuses(mv contract.MachineView, st contract.Start, class string, now time.Time) string {
	mv.Running = slices.Clone(mv.Running)
	for i := range mv.Running {
		a := &mv.Running[i]
		var rd *contract.AttemptReading
		if j := slices.IndexFunc(mv.Sample.Attempts, func(r contract.AttemptReading) bool { return r.Ref == a.Ref }); j >= 0 {
			rd = &mv.Sample.Attempts[j]
		}
		for _, known := range st.Guesses {
			if known.Ref == a.Ref {
				a.Known = known.Need
			}
		}
		known := map[string]uint64{}
		for pool, n := range room.Of(a, rd, now).Need {
			known[pool] = uint64(n)
		}
		a.Known, a.Guessed = known, false
	}
	mv.Running = append(mv.Running, contract.RunningAttempt{Ref: contract.AttemptRef{Job: st.Job, Attempt: 7}, Class: class, Expected: st.Expected, Devices: st.Devices})
	return room.Refuses(&mv, "", st.Devices, now)
}

// Production gets all it was granted whatever else starts, so it counts for
// that, and so does all that is beside it: a job that has taken little may load
// at any moment. Elsewhere a guess leaves the room it isn't using, where the
// worker can take that back by itself.
func TestNothingCanGrowIntoProductionsRoom(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		there, next string // classes
		alone       bool   // the worker relieves its memory
		starts      bool
		stops       int
	}{
		{"production", "production", true, false, 0},
		{"production", "experiment", true, false, 0},
		{"experiment", "production", true, false, 1},
		{"experiment", "experiment", true, true, 0},
		{"experiment", "experiment", false, false, 0},
	} {
		m := box("a", 16, 32, "linux")
		m.Sample.Relieves = c.alone
		m.Sample.Pools[0].ReserveBytes = 2 * gb
		w := newWorld(m)
		small := work("small", time.Hour, 1, 1, "linux")
		small.v.Class, small.v.Preemptible, small.n = c.there, true, 1
		small.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "small", Attempt: 1}, Machine: "a", Class: c.there, Cores: 1, Guessed: true,
			Expected: map[string]uint64{"ram": 15 * gb}, StartedAt: t0.Add(-10 * time.Minute)}
		w.submit(small)
		next := work("next", time.Hour, 1, 20, "linux")
		next.v.Class, next.v.Variants[0].FirstRunHost = c.next, 20*gb
		w.submit(next)
		s := w.snapshot()
		pl := New().Plan(s)
		if (len(pl.Starts) == 1) != c.starts || len(pl.Stops) != c.stops {
			t.Errorf("%s of 20 GiB beside %s that was granted 15 and uses 1, relief %t: starts %+v, stops %+v: %+v", c.next, c.there, c.alone, pl.Starts, pl.Stops, pl.Reasons["next"])
		}
		mv := s.Machines[0]
		st := contract.Start{Job: "next", Expected: map[string]uint64{"ram": 20 * gb}}
		if why := workerRefuses(mv, st, c.next, w.now); (why == "") != c.starts {
			t.Errorf("%s beside %s, relief %t: the worker says %q", c.next, c.there, c.alone, why)
		}
	}
}

// The worker checks a launch again on its own reading, so whatever is started
// has to pass that, once the worker has dropped the cache it can. The first
// round is a 3 GiB job that was refused 185 times beside a guessed one.
func TestNoLaunchThatTheWorkerWouldRefuse(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(24, 12))
	upTo := func(n uint64) uint64 { return r.Uint64N(n + 1) }
	started := 0
	for round := range 400 {
		card := gpu("cuda:0", "cuda", 121)
		card.Unified = true
		m := box("a", 20, 121, "linux", card)
		m.Inventory.Kind.MemoryLayout = "unified"
		w := newWorld(m)
		w.every = 5 * time.Second
		type neighbour struct{ granted, uses uint64 }
		beside, cache, own, needs := []neighbour{{71, 40}}, uint64(48), uint64(37), uint64(3)
		if round > 0 {
			beside = nil
			for range 1 + upTo(2) {
				granted := 1 + upTo(50)
				beside = append(beside, neighbour{granted, upTo(granted)})
			}
			cache = upTo(80)
			own, needs = upTo(cache), 1+upTo(50)
		}
		next := onGPU(work("next", time.Hour, 1, needs, "linux"), "cuda", 0)
		w.peaks[fmt.Sprint(next.v.Work, "/", contract.VariantKey(next.v.Variants[0]))] = [2]uint64{needs * gb, 0}
		w.submit(next)
		for i, n := range beside {
			j := onGPU(work(fmt.Sprint("beside", i), time.Hour, 1, n.uses, "linux"), "cuda", 0)
			w.submit(j)
			j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: "a", Devices: []string{"cuda:0"}, Cores: 1,
				Expected: map[string]uint64{"ram": n.granted * gb}, StartedAt: t0.Add(-10 * time.Minute), Class: "experiment", Guessed: r.IntN(3) > 0 || round == 0}
		}
		s := w.snapshot()
		pool := &s.Machines[0].Sample.Pools[0]
		pool.ReserveBytes = 4 * gb
		pool.ReclaimableBytes = min(cache*gb, pool.FreeBytes)
		pool.ReleasableBytes = min(own*gb, pool.ReclaimableBytes)
		for _, st := range New().Plan(s).Starts {
			started++
			mv := s.Machines[0]
			mv.Sample.Pools = slices.Clone(mv.Sample.Pools)
			mv.Sample.Pools[0].ReclaimableBytes -= mv.Sample.Pools[0].ReleasableBytes
			mv.Sample.Pools[0].ReleasableBytes = 0
			if why := workerRefuses(mv, st, w.jobs[st.Job].v.Class, w.now); why != "" {
				t.Fatalf("round %d: %d GiB beside %v, %d GiB of cache and %d of it the worker's to free: the worker refuses it: %s", round, needs, beside, cache, own, why)
			}
		}
	}
	if started < 40 {
		t.Fatalf("only %d of 400 started, so this proves little", started)
	}
}

// A job that keeps growing holds others back only by what it may take while
// they run, however long it has grown. There is room for all of them here.
func TestSlowGrowthLeavesTheMachineFull(t *testing.T) {
	t.Parallel()
	for _, ram := range []uint64{3, 8} {
		w := newWorld(box("a", 16, 62, "linux"))
		w.every = 5 * time.Second
		w.production("prod", 1, 5*time.Hour, false)
		w.jobs["prod"].v.Class = "interactive"
		grower := work("grower", 4*time.Hour, 1, ram, "linux")
		grower.climbs = 4 * time.Hour
		w.submit(grower)
		for range 2 {
			w.step(t, time.Hour)
		}
		for i := range 60 {
			w.submit(work(fmt.Sprint("small", i), 5*time.Minute, 1, 1, "linux"))
		}
		for range 28 * time.Minute / w.every { // 14 cores need 22, and the first few start one by one
			w.step(t, w.every)
		}
		left := 0
		for id, j := range w.jobs {
			if strings.HasPrefix(id, "small") && !j.ended {
				left++
			}
		}
		if left > 0 || w.jobs["prod"].on == nil || w.jobs["grower"].on == nil {
			t.Errorf("beside a job that grows to %d GiB, %d of 60 small jobs are left", ram, left)
		}
	}
}

// A job no machine can run says so, whatever could never be tried in its
// place: a Mac too small for it, or a rebuilt form slower than waiting.
func TestAFormThatCannotHelpIsNoHope(t *testing.T) {
	t.Parallel()
	for name, small := range map[string]bool{"too small": true, "no GPU it was written for": false} {
		w := newWorld(box("gpu", 8, 32, "linux", gpu("cuda:0", "cuda", 16)), box("mac", 8, 24, "darwin", gpu("metal:0", "metal", 16)))
		if !small {
			w = newWorld(box("mac", 8, 24, "darwin", gpu("metal:0", "metal", 16)))
		}
		mac := &w.machines[len(w.machines)-1]
		mac.Inventory.Forms = []string{contract.FormGPU}
		j := onGPU(work("train", time.Hour, 2, 4, "linux"), "cuda", 8)
		if small {
			j.v.Variants[0].MinHostBytes = 100 * gb
		}
		b := j.v.Variants[0]
		b.Target, b.Form = contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "metal"}, &contract.Form{Kind: contract.FormGPU, From: "cuda", Check: true}
		j.v.Variants, j.run = append(j.v.Variants, b), append(j.run, time.Hour)
		w.submit(j)
		if r := New().Plan(w.snapshot()).Reasons["train"]; r.Code != contract.ReasonCantRunAnywhere {
			t.Errorf("%s: %s, %s", name, r.Code, r.Detail)
		}
	}
}

// Production waited for lower work to end when only its disk was in the way,
// and more such work took the disk that came free meanwhile.
func TestProductionGetsTheDiskItNeeds(t *testing.T) {
	t.Parallel()
	m := box("a", 16, 64, "linux")
	w := newWorld(m)
	job := func(id, class string, disk uint64) *truth {
		j := work(id, time.Hour, 1, 1, "linux")
		j.v.Class, j.v.Preemptible, j.v.PrivateDisk.ScratchBytes = class, class != "production", disk*gb
		w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{gb, 0}
		return j
	}
	low, next, small := job("low", "experiment", 60), job("next", "production", 50), job("small", "experiment", 15)
	low.n = 1
	low.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "low", Attempt: 1}, Machine: "a", Class: "experiment", Cores: 1, Threads: 1,
		Expected: map[string]uint64{"ram": gb}, StartedAt: t0.Add(-time.Minute)}
	next.v.Priority = "urgent"
	w.submit(low, next, small)
	disk := func(free, idle uint64, on ...contract.PendingWrite) {
		w.machines[0].Sample.Disk = []contract.DiskVolume{{ID: "v", Roots: []string{"/v"}, StateRoot: true, CacheRoot: true, FreeBytes: 500 * gb, TotalBytes: 1000 * gb, RoomBytes: free * gb, LentBytes: 200 * gb,
			Idle: &contract.IdleDisk{ForProduction: idle * gb, ForOthers: idle * gb}, Writes: on}}
	}
	half := contract.PendingWrite{ID: 1, Owner: low.on.Ref, Peak: 60 * gb, Remaining: 30 * gb} // it has written that much
	disk(40, 45, half)
	if pl := New().Plan(w.snapshot()); len(pl.Stops)+len(pl.Starts) > 0 || pl.ProductionNeed["a"]["v"] != 50*gb {
		t.Fatalf("with files to evict: stops %+v, starts %+v, asks for %v", pl.Stops, pl.Starts, pl.ProductionNeed)
	}
	disk(40, 5, half)
	pl := New().Plan(w.snapshot())
	if len(pl.Stops) != 1 || pl.Stops[0].Ref.Job != "low" || len(pl.Starts) > 0 {
		t.Fatalf("stops %+v, starts %+v, reasons %+v", pl.Stops, pl.Starts, pl.Reasons)
	}
	// The volume is 60 below its floor, so what low wrote would not be enough.
	disk(0, 0, half)
	w.machines[0].Sample.Disk[0].OverBytes = 60 * gb
	if pl = New().Plan(w.snapshot()); len(pl.Stops) > 0 {
		t.Fatalf("stops %+v although production would still not fit", pl.Stops)
	}
	// Something else that ended still has to delete its files.
	disk(0, 0, half)
	w.machines[0].DiskLeaving = 80 * gb
	if pl = New().Plan(w.snapshot()); len(pl.Stops)+len(pl.Starts) > 0 {
		t.Fatalf("stops %+v, starts %+v beside files about to go", pl.Stops, pl.Starts)
	}
	// Then nothing stops on another machine either.
	other := job("other", "experiment", 60)
	other.n, other.on = 1, &contract.RunningAttempt{}
	*other.on = *low.on
	other.on.Ref.Job, other.on.Machine = "other", "b"
	b := box("b", 16, 64, "linux")
	b.Sample.Disk = slices.Clone(w.machines[0].Sample.Disk)
	b.Sample.Disk[0].Writes = []contract.PendingWrite{{ID: 1, Owner: other.on.Ref, Peak: 60 * gb}}
	w.submit(other)
	w.machines = append(w.machines, b)
	if pl = New().Plan(w.snapshot()); len(pl.Stops)+len(pl.Starts) > 0 {
		t.Fatalf("stops %+v, starts %+v beside files about to go elsewhere", pl.Stops, pl.Starts)
	}
	w.machines = w.machines[:1]
	other.on, other.v.State = nil, contract.StatePaused
	w.machines[0].DiskLeaving = 0
	// Starting small would keep the unused file it reads, which has to go.
	low.on, low.v.State = nil, contract.StatePaused
	small.v.PrivateDisk, small.v.SetupDisk = contract.DiskNeeds{}, &contract.SetupDisk{Cache: map[string]uint64{"k": 30 * gb}}
	w.machines[0].Cached = []string{"k"}
	disk(30, 30)
	if pl = New().Plan(w.snapshot()); len(pl.Starts) > 0 {
		t.Fatalf("starts %+v with the file production needs evicted", pl.Starts)
	}
	small.v.PrivateDisk, small.v.SetupDisk = contract.DiskNeeds{ScratchBytes: 15 * gb}, nil
	small.v.Class = "interactive"
	disk(80, 0)
	pl = New().Plan(w.snapshot())
	if len(pl.Starts) != 2 { // 50 and 15 of 80
		t.Fatalf("starts %+v, reasons %+v", pl.Starts, pl.Reasons)
	}
	disk(60, 0)
	pl = New().Plan(w.snapshot())
	if len(pl.Starts) != 1 || pl.Starts[0].Job != "next" {
		t.Fatalf("starts %+v, reasons %+v", pl.Starts, pl.Reasons)
	}
}

// Production of unknown size beside other production needs its own room, not
// that of everything that might still grow.
func TestUnsizedProductionStopsOnlyWhatIsInItsWay(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		ram   uint64
		stops int
	}{{256, 0}, {48, 1}} {
		w := newWorld(box("a", 32, tc.ram, "linux"))
		add := func(id, class string) *truth {
			j := work(id, time.Hour, 1, 4, "linux")
			j.v.Class, j.v.Preemptible = class, true
			w.submit(j)
			return j
		}
		for i := range 11 {
			class := "experiment"
			if i == 0 {
				class = "production"
			}
			j := add(fmt.Sprint("on", i), class)
			j.n = 1
			j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: "a", Class: class, Cores: 1, Threads: 1, Guessed: true,
				Expected: map[string]uint64{"ram": 4 * gb}, StartedAt: t0.Add(-10 * time.Minute)}
		}
		next := add("next", "production")
		stops := 0
		for range 6 {
			stops += len(w.step(t, 5*time.Second).Stops)
		}
		if stops > tc.stops || next.on == nil {
			t.Errorf("%d GiB: %d stops, started %t", tc.ram, stops, next.on != nil)
		}
	}
}

// A machine that found no GPU server for ten minutes had the same work stopped
// up to fourteen times, for production that could not start there. Without any
// stops, production waited four hours behind one low job whose memory it
// needed. So what ran before may be stopped once.
func TestNoGPUServerStopsWorkOnce(t *testing.T) {
	t.Parallel()
	card := gpu("cuda:0", "cuda", 121)
	card.Unified = true
	for _, tc := range []struct {
		name           string
		machines, lows int
		stall          time.Duration // zero for as long as what ran before is there
		first          int           // stops while it lasts
	}{
		{"short", 1, 12, 40 * time.Second, 0},
		{"long", 1, 12, 10 * time.Minute, 4},
		{"long on two", 2, 20, 10 * time.Minute, 8},
		{"the low job's doing", 1, 1, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ms []contract.MachineView
			for i := range tc.machines {
				m := box(string(rune('a'+i)), 20, 121, "linux", card)
				m.Inventory.Kind.MemoryLayout = "unified"
				ms = append(ms, m)
			}
			w := newWorld(ms...)
			job := func(id, class, priority string, need uint64) *truth {
				j := work(id, 4*time.Hour, 1, need, "linux")
				j.v.Class, j.v.Priority, j.v.Preemptible, j.v.Variants[0].FirstRunHost = class, priority, true, need*gb
				w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{need * gb, 0}
				w.submit(j)
				return j
			}
			for i := range tc.lows {
				need := uint64(10 + 5*(i%3))
				if tc.lows == 1 {
					need = 60
				}
				j := job(fmt.Sprint("low", i), "experiment", "low", need)
				if i < 4*tc.machines {
					j.n = 1
					j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: ms[i%tc.machines].ID, Class: "experiment", Cores: 1, Threads: 1,
						Expected: map[string]uint64{"ram": j.ram}, StartedAt: t0.Add(-time.Minute)}
				}
			}
			big := onGPU(job("big", "production", "urgent", 100), "cuda", 0)
			stops, during, waited := map[string]int{}, 0, time.Duration(0)
			for ; big.on == nil && waited < time.Hour; waited += 10 * time.Second {
				on := waited < tc.stall
				for _, j := range w.jobs {
					on = on || tc.stall == 0 && j.on != nil && j.on.StartedAt.Before(t0)
				}
				for i := range w.machines {
					ram := &w.machines[i].Sample.Pools[0]
					ram.NoGPUServer, ram.NoGPUServerSince = on, t0
				}
				for _, x := range w.step(t, 10*time.Second).Stops {
					if stops[x.Ref.Job]++; on {
						during++
					}
				}
			}
			for id, n := range stops {
				if n > 2 { // for the room, and to give it back
					t.Errorf("%s was stopped %d times", id, n)
				}
			}
			if during > tc.first || tc.stall == 0 && during == 0 {
				t.Errorf("%d stops while there was no server, want %d", during, tc.first)
			}
			if late := waited - tc.stall; late > 3*time.Minute {
				t.Errorf("production started %v after there was a server", late)
			}
		})
	}
}

// Urgent production kept its place on a machine that found no GPU server for
// three hours, and a healthy one gave its freed room to lower work meanwhile.
// Then it did so only until it could stop work on the failing one. It also has
// to get its place there when that recovers in seconds, or when the healthy one
// has no disk for it: lower work took that place for hours.
func TestUrgentWorkWaitsWhereItCanStart(t *testing.T) {
	t.Parallel()
	card := gpu("cuda:0", "cuda", 121)
	card.Unified = true
	for _, tc := range []struct {
		name        string
		spell, busy time.Duration // without a server on a, and with work on b
		most        time.Duration
		room        uint64 // of disk on b
	}{
		{"a long spell", 3 * time.Hour, 30 * time.Minute, 35 * time.Minute, 500},
		{"one of twenty minutes", 20 * time.Minute, 10 * time.Minute, 15 * time.Minute, 500},
		{"a short one", 20 * time.Second, 3 * time.Hour, time.Minute, 500},
		{"no disk on the other", time.Hour, 10 * time.Minute, 65 * time.Minute, 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ms []contract.MachineView
			for i, id := range []string{"a", "b"} {
				m := box(id, 20, 121, "linux", card)
				m.Inventory.Kind.MemoryLayout = "unified"
				room := []uint64{500, tc.room}[i] * gb
				m.Sample.Disk = []contract.DiskVolume{{ID: "v", Roots: []string{"/v"}, StateRoot: true, CacheRoot: true, FreeBytes: room, TotalBytes: 1000 * gb, RoomBytes: room, LentBytes: 900 * gb, Idle: &contract.IdleDisk{}}}
				ms = append(ms, m)
			}
			w := newWorld(ms...)
			job := func(id, priority string, run time.Duration, need uint64) *truth {
				j := work(id, run, 1, need, "linux")
				j.v.Class, j.v.Priority, j.v.Queued, j.v.Variants[0].FirstRunHost = "production", priority, w.now, need*gb
				w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{need * gb, 0}
				for _, m := range ms {
					w.seen[w.key(j, 0, m.ID)] = contract.Estimate{Duration: run, Spread: run / 10, Success: 1, Samples: 9, Cores: 1, SaveTime: contract.Unknown}
				}
				w.submit(j)
				return j
			}
			for i := range 6 { // b is full, and frees its room bit by bit
				j := job(fmt.Sprint("on", i), "normal", tc.busy-time.Duration(i)*2*time.Minute, 18)
				j.n = 1
				j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: "b", Class: "production", Cores: 1, Threads: 1,
					Expected: map[string]uint64{"ram": j.ram}, StartedAt: t0}
			}
			low := job("low", "normal", 5*time.Hour, 30) // on a, where stopping it would not help
			low.v.Class, low.v.Preemptible, low.n = "experiment", true, 1
			low.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "low", Attempt: 1}, Machine: "a", Class: "experiment", Cores: 1, Threads: 1,
				Expected: map[string]uint64{"ram": low.ram}, StartedAt: t0.Add(-time.Hour)}
			big := onGPU(job("big", "urgent", time.Hour, 100), "cuda", 0)
			big.v.PrivateDisk.ScratchBytes = 50 * gb
			for _, m := range ms {
				w.seen[w.key(big, 0, m.ID)] = contract.Estimate{Duration: time.Hour, Spread: time.Minute, Success: 1, Samples: 9, Cores: 1, SaveTime: contract.Unknown}
			}
			w.peaks[fmt.Sprint(big.v.Work, "/", contract.VariantKey(big.v.Variants[0]))] = [2]uint64{100 * gb, 0}
			waited := time.Duration(0)
			for ; big.on == nil && waited < 4*time.Hour; waited += 10 * time.Second {
				if waited%time.Minute == 0 {
					job(fmt.Sprint("small", waited), "normal", 20*time.Minute, 15)
				}
				ram := &w.machines[0].Sample.Pools[0]
				ram.NoGPUServer, ram.NoGPUServerSince = waited < tc.spell, t0
				for _, stop := range New().Plan(w.snapshot()).Stops {
					if stop.Ref.Job == "low" && stop.For == "big" && ram.NoGPUServer && tc.room == 500 {
						t.Error("low work was stopped on the machine that finds no server")
					}
				}
				w.step(t, 10*time.Second)
			}
			if waited > tc.most {
				t.Errorf("waited %v, want at most %v", waited, tc.most)
			}
		})
	}
}

// One card is taken for hours by work nobody can time and the other by an idle
// chat model that has it to itself, so a small job waits for nothing but the
// model. The queue names it at the first ask, and only if the job would start
// and gains more than loading the model again takes.
func TestAnIdleModelMakesWay(t *testing.T) {
	t.Parallel()
	const reload = 1235 * 1000
	for _, c := range []struct {
		name    string
		ram     uint64
		offered bool
		reload  int64
		want    string
	}{
		{"it fits the model's card", 10, true, reload, "chat"},
		{"the model is in use", 10, false, reload, ""},
		{"loading it again takes longer than the wait", 10, true, 100 * 3600 * 1000, ""},
		{"RAM would still be short", 60, true, reload, ""},
	} {
		w := newWorld(box("b", 16, 62, "linux", gpu("xpu:0", "xpu", 32), gpu("xpu:1", "xpu", 32)))
		long := onGPU(work("long", 40*time.Hour, 1, 4, "linux"), "xpu", 20)
		w.submit(long)
		w.step(t, 5*time.Second)
		chat := onGPU(work("chat", 1000*time.Hour, 1, 7, "linux"), "xpu", 25)
		chat.v.Class, chat.v.Preemptible, chat.v.Replica, chat.v.ReplicaDrain, chat.v.Group = "interactive", true, true, 30*time.Minute, "chats"
		chat.v.Variants[0].Exclusive, chat.v.Variants[0].FirstRunHost, chat.v.Variants[0].FirstRunDevice = true, 7*gb, 29*gb
		w.submit(chat)
		w.step(t, 5*time.Second)
		if long.on == nil || chat.on == nil || !chat.on.Whole {
			t.Fatalf("%s: they don't hold the cards: %+v, %+v", c.name, long.on, chat.on)
		}
		w.now = w.now.Add(4 * time.Hour)
		small := onGPU(work("small", 20*time.Minute, 2, c.ram, "linux"), "xpu", 12)
		small.v.Variants[0].FirstRunHost, small.v.Variants[0].FirstRunDevice = c.ram*gb, 12*gb
		w.submit(small)
		why := w.step(t, 5*time.Second).Reasons["small"]
		var idle []contract.IdleEngine
		if c.offered {
			idle = append(idle, contract.IdleEngine{AttemptRef: chat.on.Ref, ReloadMS: c.reload})
		}
		got := IdleRelease(w.snapshot(), idle, func() bool { return true })
		if c.want == "" {
			if got.Head != "" || len(got.Engines) > 0 {
				t.Errorf("%s: %+v", c.name, got)
			}
			continue
		}
		if want := (contract.IdleRelease{Head: "small", Engines: []contract.AttemptRef{chat.on.Ref}, DeviceOnly: true}); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %+v, want %+v; it waits because %+v", c.name, got, want, why)
		}
		if d := why.Detail; !strings.Contains(d, "xpu:0 is expected first, after long") || !strings.Contains(d, "xpu:1 sooner if the model chat is idle") {
			t.Errorf("%s: the reason is %q", c.name, d)
		}
		chat.on, chat.ended = nil, true
		if w.step(t, 5*time.Second); small.on == nil || !slices.Equal(small.on.Devices, []string{"xpu:1"}) {
			t.Errorf("%s: the model left, and the job runs as %+v", c.name, small.on)
		}
	}
}

// Whatever else runs, an idle engine is named just when a job would start once
// it had left, and would otherwise wait longer than loading it takes.
func TestIdleReleaseAgreesWithThePlan(t *testing.T) {
	t.Parallel()
	named, kept := 0, 0
	for seed := range uint64(150) {
		r := rand.New(rand.NewPCG(seed, 51))
		w := randomWorld(r)
		engine := randomJob(r, "engine")
		engine.v.Class, engine.v.Preemptible, engine.v.Replica, engine.v.ReplicaDrain, engine.run = "interactive", true, true, time.Minute, []time.Duration{1000 * time.Hour}
		engine.v.Variants, engine.v.WallTime = engine.v.Variants[:1], 0
		w.submit(engine)
		for step := range 30 {
			if step%3 == 0 {
				w.submit(randomJob(r, fmt.Sprintf("j%02d", step)))
			}
			if on := engine.on; on != nil && !on.Stopping {
				s := w.snapshot()
				with := New().Plan(s)
				got := IdleRelease(s, []contract.IdleEngine{{AttemptRef: on.Ref, ReloadMS: 1000}}, func() bool { return true })
				engine.on, engine.ended = nil, true
				alone := New().Plan(w.snapshot())
				engine.on, engine.ended = on, false
				starts := func(pl contract.Plan, id string) bool {
					return slices.ContainsFunc(pl.Starts, func(s contract.Start) bool { return s.Job == id })
				}
				if got.Head != "" {
					if named++; !starts(alone, got.Head) || starts(with, got.Head) {
						t.Fatalf("seed %d, step %d: %+v, but without the engine it starts: %t, with it: %t", seed, step, got, starts(alone, got.Head), starts(with, got.Head))
					}
				} else {
					kept++
					for _, st := range alone.Starts {
						if why := with.Reasons[st.Job]; !starts(with, st.Job) && !w.jobs[st.Job].v.Spare && why.Code == contract.ReasonWaitingForRoom && why.By == nil {
							t.Fatalf("seed %d, step %d: %s would start without the engine, which isn't named: %+v", seed, step, st.Job, why)
						}
					}
				}
			}
			w.step(t, 30*time.Second)
		}
	}
	if named < 50 || kept < 50 {
		t.Fatalf("an engine was named %d times and kept %d times", named, kept)
	}
}

// A job starts on cores that are free now, or within minutes where other work
// fills the machine, whatever that work was given, asked for or may still want.
// Three designs that kept such cores for others each left a job of these two
// tests waiting without end.
func TestNoJobWaitsWithoutEnd(t *testing.T) {
	t.Parallel()
	const never = 1000 * time.Hour
	type jobs struct {
		n                     int
		kind, class, priority string
		project               string
		run                   time.Duration
		asks                  int
		uses                  float64
		learned               bool
		on                    string
		gpu                   bool
	}
	sibling := func(n int) jobs { return jobs{n: n, kind: "copy", run: never, asks: 4, uses: 1} }
	quiet := func(class string, asks int, on string) jobs {
		return jobs{n: 1, kind: "quiet " + on, class: class, run: never, asks: asks, uses: 0.05, on: on}
	}
	one := jobs{n: 1, kind: "copy", run: time.Hour, asks: 4, uses: 1}
	low := jobs{kind: "low", priority: "low", project: "other", run: 15 * time.Minute, asks: 1, uses: 1, learned: true}
	for name, c := range map[string]struct {
		boxes  []int
		before []jobs
		flow   jobs // ten of these always wait
		then   []jobs
		within time.Duration // zero: at once
	}{
		"small jobs beside a server": {before: []jobs{quiet("interactive", 16, "a")}, then: []jobs{{n: 10, run: time.Hour, asks: 1, uses: 1}}},
		"wide jobs beside servers": {boxes: []int{16, 16, 16}, before: []jobs{quiet("interactive", 8, "a"), quiet("interactive", 12, "b"), quiet("interactive", 16, "c")},
			then: []jobs{{n: 6, run: time.Hour, asks: 6, uses: 6}}},
		"most of a machine beside a service": {boxes: []int{10}, before: []jobs{quiet("interactive", 4, "a")}, then: []jobs{{n: 1, run: time.Hour, asks: 8, uses: 8}}},
		"production beside production":       {before: []jobs{quiet("production", 16, "a")}, then: []jobs{{n: 1, class: "production", run: time.Hour, asks: 8, uses: 8}}},
		"timed production beside long production": {before: []jobs{{n: 1, class: "production", run: 10 * time.Hour, asks: 16, uses: 2, learned: true}},
			then: []jobs{{n: 1, class: "production", run: 2 * time.Hour, asks: 4, uses: 4, learned: true}}},
		"two cores beside a server, others timed": {before: []jobs{quiet("interactive", 16, "a"), {n: 1, run: 5 * time.Hour, asks: 1, uses: 1, learned: true}},
			then: []jobs{{n: 1, run: time.Hour, asks: 2, uses: 2}}},
		"a fifth copy, and others behind it": {before: []jobs{sibling(4)},
			then: []jobs{one, {n: 1, kind: "narrow", run: time.Hour, asks: 1, uses: 1}, {n: 1, kind: "gpu", run: time.Hour, asks: 1, uses: 1, gpu: true}}},
		"a wide job beside narrow ones of its kind": {before: []jobs{{n: 3, kind: "copy", run: never, asks: 1, uses: 1, learned: true}},
			then: []jobs{{n: 1, kind: "copy", run: time.Hour, asks: 8, uses: 8}}},
		"low work keeps coming beside a server and a copy":      {before: []jobs{quiet("interactive", 1, "a"), sibling(1)}, flow: low, then: []jobs{one}, within: 15 * time.Minute},
		"low work keeps coming beside a server and two":         {before: []jobs{quiet("interactive", 1, "a"), sibling(2)}, flow: low, then: []jobs{one}, within: 15 * time.Minute},
		"low work keeps coming beside a production one, a copy": {before: []jobs{quiet("production", 1, "a"), sibling(1)}, flow: low, then: []jobs{one}, within: time.Hour + 15*time.Minute},
		"an older backlog of another project": {before: []jobs{sibling(1), {n: 400, kind: "backlog", project: "other", run: 20 * time.Minute, asks: 1, uses: 1}},
			then: []jobs{one}, within: 45 * time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if c.boxes == nil {
				c.boxes = []int{16}
			}
			var ms []contract.MachineView
			for i, n := range c.boxes {
				ms = append(ms, box(string(rune('a'+i)), n, 64, "linux", gpu("g", "cuda", 24)))
			}
			w := newWorld(ms...)
			var flow []*truth
			add := func(x jobs, n int) (out []*truth) {
				for range n {
					j := work(fmt.Sprintf("j%04d", len(w.order)), x.run, x.uses, 1, "linux")
					if x.gpu {
						onGPU(j, "cuda", 4)
					}
					j.v.Class, j.v.Priority, j.v.PinHost, j.v.Variants[0].CPUCores = cmp.Or(x.class, "experiment"), x.priority, x.on, x.asks
					j.v.Project, j.v.Program = cmp.Or(x.project, "p"), contract.WorkKey(cmp.Or(x.kind, j.v.ID))
					w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{gb, j.card}
					for _, m := range w.machines {
						if x.learned {
							w.seen[w.key(j, 0, m.ID)] = contract.Estimate{Duration: x.run, Spread: x.run / 10, Success: 1, Samples: 9, Cores: float64(x.uses), PeakHost: gb, SaveTime: contract.Unknown}
						}
					}
					w.submit(j)
					out = append(out, j)
				}
				return out
			}
			step := func(d time.Duration) {
				waits := 0
				for _, j := range flow {
					if j.on == nil && !j.ended {
						waits++
					}
				}
				if c.flow.run > 0 {
					flow = append(flow, add(c.flow, 10-waits)...)
				}
				w.step(t, d)
			}
			for _, x := range c.before {
				add(x, x.n)
			}
			step(time.Minute)
			for range 20 * min(1, int(c.within)) {
				step(time.Minute)
			}
			var js []*truth
			for _, x := range c.then {
				js = append(js, add(x, x.n)...)
			}
			for range max(2, c.within/(30*time.Second)) {
				step(max(5*time.Second, min(c.within, 30*time.Second)))
			}
			for _, j := range js {
				if j.begun.IsZero() {
					t.Errorf("%s still waits after %v: %+v", j.v.ID, w.now.Sub(j.v.Queued), New().Plan(w.snapshot()).Reasons[j.v.ID])
				}
			}
		})
	}
}

// Work that keeps arriving and asks for far more than it uses keeps nobody out.
func TestArrivalsKeepNobodyOut(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 16, 64, "linux"))
	arrive := func(id, class string, run time.Duration, asks int, uses float64) *truth {
		j := work(id, run, uses, 1, "linux")
		j.v.Class, j.v.Variants[0].CPUCores = class, asks
		w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{gb, 0}
		w.submit(j)
		return j
	}
	arrive("prod0", "production", 6*time.Minute, 16, 1)
	w.step(t, time.Minute)
	j := arrive("wide", "experiment", time.Hour, 6, 6)
	for i := 0; i <= int(time.Hour/(10*time.Second)); i++ {
		if i%5 == 4 {
			arrive(fmt.Sprint("prod", i), "production", 6*time.Minute, 16, 1)
		}
		w.step(t, 10*time.Second)
	}
	if j.begun.IsZero() {
		t.Errorf("it waits: %+v", New().Plan(w.snapshot()).Reasons["wide"])
	}
}

// Twice what a job ran out at is a guess. Where someone's programs never leave
// that much, it waits for it as long as it would run, and then tries all there
// is, if that is more than it had.
func TestADoubledSizeIsNotWaitedForForEver(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		free, past uint64
		waited     time.Duration
		starts     bool
	}{{26, 24, 0, false}, {26, 24, 100 * time.Hour, true}, {24, 24, 100 * time.Hour, false}, {30, 24, 0, true}} {
		theirs := box("theirs", 8, 32, "linux")
		theirs.Role, theirs.Sample.Pools[0].FreeBytes = "interactive", c.free*gb
		w := newWorld(theirs)
		w.submit(work("again", time.Minute, 1, 22, "linux"))
		s := w.snapshot()
		s.Jobs[0].Queued = t0.Add(-c.waited)
		for k, e := range s.Jobs[0].Estimates {
			e.PeakHost, e.HostPast, e.HostSource = 30*gb, c.past*gb, contract.MemoryDoubled
			s.Jobs[0].Estimates[k] = e
		}
		pl := New().Plan(s)
		if got := len(pl.Starts) == 1 && pl.Starts[0].Expected["ram"] == c.free*gb; got != c.starts {
			t.Errorf("%d GiB free after it ran out at %d, %v on: starts %+v, %+v", c.free, c.past, c.waited, pl.Starts, pl.Reasons["again"])
		}
	}
}

// Too little room says nothing about what a job needs, so its count stays
// while other programs take the machine's memory. A job said to need 8.5 GiB
// was granted 6.9 and then 1.4 on a machine someone works on, and used 9.3.
func TestTooLittleRoomDoesNotLowerTheCount(t *testing.T) {
	t.Parallel()
	for _, source := range []contract.MemorySource{contract.MemoryDeclared, contract.MemoryCapacity, contract.MemoryMedian, "like others there"} {
		mac := box("mac", 12, 64, "darwin", gpu("metal:0", "metal", 64))
		mac.Role, mac.Inventory.Kind.MemoryLayout = "interactive", "unified"
		mac.Inventory.Devices[0].Unified, mac.Sample.Pools = true, mac.Sample.Pools[:1]
		mac.Sample.Pools[0].ReserveBytes = 12 * gb
		w := newWorld(mac)
		j := onGPU(work("asks", time.Minute, 1, 9, "darwin"), "metal", 0)
		w.submit(j)
		if source == "like others there" {
			source, w.machines[0].Unsized = contract.MemoryCapacity, []contract.UnsizedRun{{Work: j.v.Work, Well: true, RAM: 85 * gb / 10, Start: t0.Add(-2 * time.Hour), End: t0.Add(-time.Hour)}}
		}
		var counted uint64
		// What was free at each grant, and at the end once the programs left.
		for i, free := range []uint64{215, 189, 134, 215} {
			w.machines[0].Sample.Pools[0].FreeBytes = free * gb / 10
			s := w.snapshot()
			for k, e := range s.Jobs[0].Estimates {
				if e.HostSource = source; source != contract.MemoryCapacity {
					e.PeakHost = 85 * gb / 10
				}
				s.Jobs[0].Estimates[k] = e
			}
			s.Jobs[0].Queued = w.now.Add(-time.Hour) // longer than it runs
			for _, st := range New().Plan(s).Starts {
				if counted == 0 {
					counted = st.Expected["ram"]
				}
				if st.Expected["ram"] < counted {
					t.Errorf("%s: %d.%d GiB free: counted %s after %s", source, free/10, free%10, gib(clamp(st.Expected["ram"])), gib(clamp(counted)))
				}
				if room := free*gb/10 - 12*gb; st.Expected["ram"] > room {
					t.Errorf("%s: %s in %s of room", source, gib(clamp(st.Expected["ram"])), gib(clamp(room)))
				}
			}
			if i == 3 && counted == 0 {
				t.Errorf("%s: it never starts", source)
			}
		}
	}
}

// A job tried in less than its author says still counts for what they say
// while it runs, so nothing takes the room it may yet need.
func TestATryCountsForWhatItsAuthorSays(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 8, 16, "linux"))
	asks := work("asks", time.Minute, 1, 10, "linux")
	asks.v.Variants[0].FirstRunHost = asks.ram
	w.submit(asks)
	asks.v.Queued = t0.Add(-100 * time.Hour)         // longer than it runs
	w.machines[0].Sample.Pools[0].FreeBytes = 3 * gb // other programs have the rest
	pl := New().Plan(w.snapshot())
	if len(pl.Starts) != 1 || pl.Starts[0].Expected["ram"] != 3*gb || !strings.Contains(pl.Starts[0].Why, "tried by itself in 3.0 GiB of the 10.0 GiB") {
		t.Fatalf("not openly tried in the 3 GiB there are: %+v, %+v", pl.Starts, pl.Reasons["asks"])
	}
	asks.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "asks", Attempt: 1}, Machine: "a", Cores: 1, Class: "experiment",
		Expected: pl.Starts[0].Expected, StartedAt: t0, Guessed: true, Launching: true}
	w.machines[0].Sample.Pools[0].FreeBytes = 16 * gb // and now they have left
	for _, c := range []struct {
		needs  uint64
		starts bool
	}{{8, false}, {5, true}} {
		next := work(fmt.Sprint("next", c.needs), time.Hour, 1, c.needs, "linux")
		next.v.Variants[0].FirstRunHost = next.ram
		w.submit(next)
		pl := New().Plan(w.snapshot())
		if got := slices.ContainsFunc(pl.Starts, func(st contract.Start) bool { return st.Job == next.v.ID }); got != c.starts {
			t.Errorf("%d GiB beside a try of a job said to need 10 of 16: started %t, want %t: %+v", c.needs, got, c.starts, pl.Reasons[next.v.ID])
		}
		next.ended = true
	}
}

// Nobody can say when the programs of someone's own machine leave it, so a job
// does not wait for that for ever where another machine can try it.
func TestAJobIsTriedElsewhereWhileSomeonesProgramsStay(t *testing.T) {
	t.Parallel()
	theirs := box("theirs", 8, 64, "linux")
	theirs.Role, theirs.Sample.Pools[0].FreeBytes = "interactive", 6*gb
	w := newWorld(theirs, box("small", 8, 16, "linux"))
	asks := work("asks", time.Minute, 1, 20, "linux")
	asks.v.Variants[0].FirstRunHost = asks.ram
	w.submit(asks)
	for _, c := range []struct {
		class  string
		waited time.Duration
		starts bool
	}{{"experiment", 0, false}, {"experiment", 100 * time.Hour, true}, {"production", 0, true}} {
		asks.v.Class, asks.v.Queued = c.class, t0.Add(-c.waited)
		pl := New().Plan(w.snapshot())
		if got := len(pl.Starts) == 1 && pl.Starts[0].Machine == "small"; got != c.starts {
			t.Errorf("%s after %s: starts %+v, %+v", c.class, c.waited, pl.Starts, pl.Reasons["asks"])
		}
	}
}

func TestColdTargetOnlyForAnOtherwiseReadyStart(t *testing.T) {
	w := newWorld(box("a", 16, 64, "linux"))
	j := work("job", time.Hour, 1, 1, "linux")
	j.v.PrivateDisk.MinScratchBytes = 175 * gb
	w.submit(j)
	s := w.snapshot()
	s.StoreHost, s.StoreVolume = "a", "disk"
	m := &s.Machines[0]
	v := contract.DiskVolume{ID: "disk", StateRoot: true, CacheRoot: true, TotalBytes: 915 * gb, FreeBytes: 160 * gb, RoomBytes: 120 * gb, LentBytes: 875 * gb, Idle: &contract.IdleDisk{ForProduction: 10 * gb, ForOthers: 10 * gb}}
	check := func(want uint64) {
		t.Helper()
		m.Sample.Disk = []contract.DiskVolume{v}
		if p := New().Plan(s); p.ColdFree != want {
			t.Fatalf("target %d, want %d, reasons %+v, requests %+v", p.ColdFree, want, p.Reasons, p.DiskNeed)
		}
	}
	check(205 * gb)
	v.Writes = []contract.PendingWrite{{Remaining: 9 * gb, Peak: 12 * gb}}
	check(214 * gb)
	v.Writes = nil
	s.StoreVolume = "elsewhere"
	check(0)
	s.StoreVolume = "disk"
	v.QuotaRoom = &contract.IdleDisk{ForOthers: 140 * gb, ForProduction: 140 * gb}
	check(0)
	v.QuotaRoom = nil
	v.WritesUnpaired = true
	check(0)
	v.WritesUnpaired = false
	v.Idle.ForOthers, v.Idle.ForProduction = 60*gb, 60*gb
	check(0)
	v.Idle = &contract.IdleDisk{}
	m.Sample.Pools[0].FreeBytes = 0
	check(0)
}

func TestOverbookedRAMReason(t *testing.T) {
	m := &machine{v: &contract.MachineView{ID: "a"}, empty: 32 << 30,
		pools: map[string]*room.Pool{"ram": {Free: -1}}}
	r := &route{m: m, j: &job{v: &contract.JobView{}}, ram: 8 << 30}
	p := &pass{now: t0}
	if got := p.waitsForRoom(r, &t0).Detail; !strings.HasPrefix(got, "needs 8.0 GiB of RAM,") {
		t.Fatal(got)
	}
	r.j.v.Refusals = contract.Refusals{{Machine: "a", Kind: contract.RefusedRAM, Need: map[string]uint64{"ram": 12 * gb}}}
	r.opening = 12 << 30
	if got := p.waitsForRoom(r, &t0).Detail; !strings.HasPrefix(got, "it ran out of memory here before, so it waits for 12.0 GiB of RAM:") {
		t.Fatal(got)
	}
}

func TestPortAdviceReranksSharedSlots(t *testing.T) {
	m := box("peer", 4, 32, "linux", gpu("xpu:0", "xpu", 16))
	m.SetupPermits = 1
	first := onGPU(work("piece-1", time.Minute, 1, 2, "linux"), "cuda", 8).v
	first.Group, first.Entry, first.Resumable = "batch", "train", true
	second := first
	second.ID = "piece-2"
	s := contract.Snapshot{Now: t0, Machines: []contract.MachineView{m}, Jobs: []contract.JobView{first, second}}
	base := New().Plan(s)
	advice := ComparePorts(s, base)
	if advice == nil {
		t.Fatal("missing port comparison")
	}
	lines := advice("batch", nil)
	want := "linux/arm64/xpu via needs.platform could move the fleet from 0 to 1 jobs starting together"
	if strings.Count(strings.Join(lines, " "), want) != 1 || !strings.Contains(strings.Join(lines, " "), "restore compatibility") || !slices.Equal(lines, advice(first.ID, nil)) {
		t.Fatalf("shared port advice: %v", lines)
	}
	if len(s.Jobs[0].Variants) != 1 || len(New().Plan(s).Starts) != 0 {
		t.Fatal("port changed live eligibility")
	}
	// An earlier port can displace work, even when the total is unchanged.
	first.Class = "production"
	peer := onGPU(work("peer", time.Minute, 1, 2, "linux"), "xpu", 8).v
	s.Jobs = []contract.JobView{first, peer}
	got := strings.Join(ComparePorts(s, New().Plan(s))(first.ID, nil), " ")
	for _, want := range []string{"1 to 1 jobs starting together", "adds 1, displaces 0", "adds 0, displaces 1", "production parity"} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %s in %s", want, got)
		}
	}
	s.Policy.Allow = map[string][]string{"p": {"elsewhere"}}
	if got := strings.Join(ComparePorts(s, New().Plan(s))(first.ID, nil), " "); got != "" {
		t.Fatal(got)
	}
}

// Replay saved grants after a restart. A busier CPU alone must not undo
// a grant, while maintenance and a tighter fan-out limit still apply.
func TestSavedGrantDelivery(t *testing.T) {
	for _, n := range []int{2, 4, 8} {
		w := newWorld(box("m", 16, 64, "linux"))
		for i := range n {
			j := work(fmt.Sprint(i), time.Minute, 1, 1, "linux")
			j.v.Variants[0].FirstRunHost = gb
			w.submit(j)
		}
		s := w.snapshot()
		raw, err := json.Marshal(New().Plan(s).Starts)
		if err != nil {
			t.Fatal(err)
		}
		var starts []contract.Start
		if err = json.Unmarshal(raw, &starts); err != nil || len(starts) != n {
			t.Fatalf("recovered %d of %d: %v", len(starts), n, err)
		}
		for _, mode := range []string{"busy", "off", "limited"} {
			m, jobs := s.Machines[0], slices.Clone(s.Jobs)
			switch mode {
			case "busy":
				m.Sample.FreeCPUs = 0
			case "off":
				m.Off = "maintenance"
			case "limited":
				for i := range jobs {
					jobs[i].Group, jobs[i].GroupLimit = "fan-out", 1
				}
			}
			d := New().(contract.Deliverer).Delivery(s.Now, s.Policy, m, jobs)
			for i, st := range starts {
				lacks, _ := d.Check(st)
				want := mode == "busy" || mode == "limited" && i == 0
				if (lacks == "") != want {
					t.Fatalf("%s grant %d: want offer %t, lacks %q", mode, i, want, lacks)
				}
			}
		}
	}
}

func TestYieldFencePassCost(t *testing.T) {
	var cards []contract.Device
	for i := range 14 {
		cards = append(cards, gpu(fmt.Sprintf("cuda:%d", i), "cuda", 8))
	}
	for _, tc := range []struct {
		name      string
		cores     int
		ram, disk uint64
	}{
		{"cores", 12, 64, 0}, {"RAM", 16, 48, 0}, {"scratch", 16, 64, 500 * gb},
	} {
		allocs := func(width uint64) float64 {
			w := newWorld(box("m", tc.cores, tc.ram, "linux", cards...))
			waiter := onGPU(work("waiter", time.Minute, 8, 32, "linux"), "cuda", 8)
			waiter.v.PinDevice = "cuda:0"
			older := onGPU(work("older", time.Minute, 8, 32, "linux"), "cuda", width*8)
			older.v.YieldTo = waiter.v.ID
			older.v.Variants[0].Shardable = true
			for _, j := range []*truth{older, waiter} {
				v := &j.v.Variants[0]
				v.MinCPUCores, v.MinScratch, v.FirstRunHost, v.FirstRunDevice = 8, tc.disk, 32*gb, j.card
			}
			w.submit(older, waiter)
			s := w.snapshot()
			s.Jobs[0].Queued = t0.Add(-2 * time.Hour)
			if p := New().Plan(s); len(p.Starts) != 1 || p.Starts[0].Job != "waiter" {
				t.Fatalf("%s: wrong starts %+v", tc.name, p.Starts)
			}
			return testing.AllocsPerRun(3, func() { New().Plan(s) })
		}
		if one, many := allocs(14), allocs(7); many > 2*one {
			t.Errorf("%s: %.0f allocations with one set, %.0f with 3432", tc.name, one, many)
		}
	}
}

func TestCheckoutMemoryUsesGuessAdmission(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 10, 24, "darwin"))
	w.median = gb
	for _, id := range []string{"first", "second", "third", "fourth"} {
		w.submit(work(id, time.Minute, 1, 11, "darwin"))
	}
	s := w.snapshot()
	rk := contract.RouteKey{Machine: "a"}
	for i := range s.Jobs {
		e := s.Jobs[i].Estimates[rk]
		e.PeakHost, e.HostSource, e.CheckoutHost = gb, contract.MemoryMedian, true
		s.Jobs[i].Estimates[rk] = e
	}
	p := New().Plan(s)
	if len(p.Starts) != 1 || p.Starts[0].MemorySources["ram"] != contract.MemoryGuess {
		t.Fatalf("Only one unsized Mac start can proceed: starts=%+v, waits=%+v", p.Starts, p.Reasons)
	}

	// Same-source evidence can raise the opening. Earlier-source history
	// should also prevent a smaller generic kind from shrinking the guess.
	s.Jobs = s.Jobs[:1]
	job := &s.Jobs[0]
	e := job.Estimates[rk]
	e.KindHost = 6 * gb
	for _, tc := range []struct{ peak, want uint64 }{{gb, 6 * gb}, {11 * gb, 11 * gb}} {
		e.PeakHost = tc.peak
		job.Estimates[rk] = e
		p = New().Plan(s)
		if len(p.Starts) != 1 || p.Starts[0].Expected["ram"] != tc.want {
			t.Fatalf("checkout peak %d, want charge %d: %+v, %+v", tc.peak, tc.want, p.Starts, p.Reasons)
		}
	}
}

func TestCheckoutMemoryLeavesServiceStartsAlone(t *testing.T) {
	for _, class := range []string{"production", "interactive"} {
		t.Run(class, func(t *testing.T) {
			w := newWorld(box("a", 10, 24, "darwin"))
			ordinary := work("running", time.Hour, 1, 16, "darwin")
			ordinary.v.Preemptible = true
			ordinary.on = &contract.RunningAttempt{
				Ref: contract.AttemptRef{Job: ordinary.v.ID, Attempt: 1}, Machine: "a",
				StartedAt: w.now.Add(-time.Minute), Cores: 1, Expected: map[string]uint64{"ram": 16 * gb},
			}
			service := work("waiting", time.Hour, 1, 0, "darwin")
			service.v.Class = class
			w.submit(ordinary, service)
			s := w.snapshot()
			vm, v := s.Machines[0], &s.Jobs[1]
			variant := v.Variants[0]
			v.CheckoutMemory = "same invocation"
			history := contract.Observation{
				At: w.now.Add(-time.Hour), Variant: contract.VariantKey(variant), Platform: vm.Inventory.Kind,
				Machine: vm.ID, Outcome: contract.OutcomeAccepted, Work: "previous revision", MemoryWork: "previous revision",
				Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 20 * gb, Clean: true}}, CheckoutMemory: v.CheckoutMemory,
			}
			typical := history
			typical.Work, typical.MemoryWork, typical.CheckoutMemory = "typical job", "typical job", ""
			typical.Peaks = map[string]contract.PoolPeak{"ram": {Bytes: gb, Clean: true}}
			second := typical
			second.Work, second.MemoryWork = "another job", "another job"
			est := learn.Build(nil, []contract.Observation{history, typical, second}, w.now)
			input := v.EstimateInput(nil)
			rk := contract.RouteKey{Machine: vm.ID}
			estWithHistory := est.Estimate(input, variant, vm)
			if estWithHistory.CheckoutHost {
				t.Fatal("ordinary run sized a service")
			}
			v.Estimates[rk] = estWithHistory
			plan := New().Plan(s)
			if len(plan.Stops) != 0 || len(plan.Starts) != 1 || plan.Starts[0].Job != v.ID {
				t.Fatalf("service must start without stopping the holder: starts=%+v stops=%+v waits=%+v", plan.Starts, plan.Stops, plan.Reasons)
			}
		})
	}
}

func TestCheckoutMemoryLongWaitBesideService(t *testing.T) {
	for _, class := range []string{"interactive", "production"} {
		t.Run(class, func(t *testing.T) { checkCheckoutMemoryLongWaitBesideService(t, class) })
	}
}

func checkCheckoutMemoryLongWaitBesideService(t *testing.T, class string) {
	t.Helper()
	w := newWorld(box("a", 10, 24, "darwin"))
	service := work("service", time.Hour, 1, 4, "darwin")
	service.v.Class = class
	service.on = &contract.RunningAttempt{
		Ref: contract.AttemptRef{Job: service.v.ID, Attempt: 1}, Machine: "a", Class: class,
		StartedAt: w.now.Add(-time.Minute), Cores: 1, Expected: map[string]uint64{"ram": 4 * gb},
	}
	job := work("waiting", time.Minute, 1, 1, "darwin")
	w.submit(service, job)
	for _, id := range []string{"recent-first", "recent-second"} {
		recent := work(id, time.Minute, 1, 1, "darwin")
		recent.ended = true
		w.submit(recent)
		w.seen[w.key(recent, 0, "a")] = contract.Estimate{Duration: time.Minute}
	}
	plan := func(wait time.Duration, minRAM uint64) contract.Plan {
		w.now = t0.Add(wait)
		s := w.snapshot()
		j := &s.Jobs[1]
		j.Variants = slices.Clone(j.Variants)
		j.Variants[0].MinHostBytes = minRAM
		rk := contract.RouteKey{Machine: "a"}
		e := j.Estimates[rk]
		e.PeakHost, e.HostSource, e.CheckoutHost = 22*gb, contract.MemoryMedian, true
		j.Estimates[rk] = e
		p := newPass(&s)
		waiting := p.jobs[j.ID]
		p.place(waiting)
		if class == "production" && wait >= time.Hour && p.out.Openings[j.ID] == nil {
			t.Fatal("fixture needs the job's own claim on the production holder's future room")
		}
		p.makeDo(p.waiting)
		return p.finish()
	}
	if p := plan(0, 0); len(p.Starts) != 0 || len(p.Stops) != 0 {
		t.Fatalf("first pass must wait for the whole guess: starts=%+v stops=%+v", p.Starts, p.Stops)
	}
	wait := 4 * time.Hour
	if class == "production" {
		wait = time.Hour
	}
	if p := plan(wait, 0); len(p.Starts) != 1 || len(p.Stops) != 0 ||
		p.Starts[0].Job != job.v.ID || p.Starts[0].MemorySources["ram"] != contract.MemoryGuess ||
		p.Starts[0].Expected["ram"] < gb || p.Starts[0].Expected["ram"] > 20*gb {
		t.Fatalf("long wait should allow a smaller guess beside the service: starts=%+v stops=%+v waits=%+v", p.Starts, p.Stops, p.Reasons)
	}
	if p := plan(4*time.Hour, 21*gb); len(p.Starts) != 0 || len(p.Stops) != 0 {
		t.Fatalf("trial must honor the declared minimum: starts=%+v stops=%+v", p.Starts, p.Stops)
	}
}

func TestCheckoutMemoryWaitsForOrdinaryWorkToFinish(t *testing.T) {
	w := newWorld(box("a", 10, 24, "darwin"))
	peak := 11*gb + 35*gb/100
	build := work("build", 8*time.Minute, 1, 6, "darwin")
	first := work("first", 8*time.Minute, 1, 11, "darwin")
	second := work("second", 8*time.Minute, 1, 11, "darwin")
	for _, j := range []*truth{build, first} {
		j.on = &contract.RunningAttempt{
			Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: "a", Class: j.v.Class,
			StartedAt: t0, Cores: 1, Expected: map[string]uint64{"ram": j.ram},
		}
	}
	first.ram, first.on.Expected["ram"] = peak, peak
	w.submit(build, first, second)
	second.v.Queued = t0.Add(-30 * time.Second)
	w.now = t0.Add(20 * time.Second)
	s := w.snapshot()
	j := &s.Jobs[2]
	rk := contract.RouteKey{Machine: "a"}
	e := j.Estimates[rk]
	e.Duration, e.PeakHost, e.HostSource, e.CheckoutHost = 30*time.Second, peak, contract.MemoryMedian, true
	j.Estimates[rk] = e
	pass := newPass(&s)
	waiting := pass.jobs[j.ID]
	pass.place(waiting)
	if !pass.long(waiting) {
		t.Fatal("fixture must reach the planner's long-wait path")
	}
	r := pass.price(waiting, 0, pass.byID["a"])
	if got := r.checkoutInRoom(); got != r {
		t.Fatalf("must preserve the full checkout guess while only ordinary jobs are running: got %d, want %d", got.ram, r.ram)
	}
	p := New().Plan(s)
	if len(p.Starts) != 0 || len(p.Stops) != 0 {
		t.Fatalf("checkout guess must wait for the full room beside ordinary jobs: starts=%+v stops=%+v", p.Starts, p.Stops)
	}
	first.on = nil
	first.ended = true
	w.now = t0.Add(7*time.Minute + 50*time.Second)
	s = w.snapshot()
	s.Jobs[2].Estimates[rk] = e
	p = New().Plan(s)
	if len(p.Starts) != 1 || p.Starts[0].Job != second.v.ID || p.Starts[0].Expected["ram"] != peak || len(p.Stops) != 0 {
		t.Fatalf("checkout start must use its guess once full room opens: starts=%+v stops=%+v waits=%+v", p.Starts, p.Stops, p.Reasons)
	}
}
