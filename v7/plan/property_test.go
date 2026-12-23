package plan

import (
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// Check's invariants hold over generated snapshots: every non-running job
// has one valid reason, cant_run_anywhere only when every machine rules it
// out, no R1 overcommit, no lower-ranked start takes room a higher-ranked
// job can use, production never stopped for non-production, no-history jobs
// place by the tie order, idle slots listed and classified. Planning is
// deterministic.
func TestPlanInvariantsOverGeneratedSnapshots(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 2026))
	starts, waits := 0, 0
	causes, codes := map[contract.StopCause]int{}, map[string]int{}
	for i := range 2000 {
		s := randomSnapshot(r, 1+r.IntN(6), r.IntN(40))
		for k := range s.Machines {
			s.Machines[k].Allowance = 5 * time.Second
		}
		p := New().Plan(s)
		for _, err := range Check(s, p) {
			t.Errorf("snapshot %d: %v", i, err)
		}
		if again := New().Plan(s); !reflect.DeepEqual(again, p) {
			t.Fatalf("snapshot %d: plan is not deterministic", i)
		}
		for _, slot := range p.Idle {
			if !slot.Legitimate && !slot.Opportunity {
				t.Errorf("snapshot %d: idle slot %+v with expired wait %+v", i, slot, p.Reasons[slot.Job])
			}
		}
		checkDeliveryReplay(t, i, s, p.Starts, "", "")
		if len(p.Starts) > 1 && i%5 == 0 {
			// Recover the saved grants, close one route and tighten each
			// project's limit to one free slot beyond its existing offers.
			data, err := json.Marshal(p.Starts)
			if err != nil {
				t.Fatal(err)
			}
			var recovered []contract.Start
			if err := json.Unmarshal(data, &recovered); err != nil {
				t.Fatal(err)
			}
			s.Policy.Limits = map[string]int{}
			for _, j := range s.Jobs {
				if s.Policy.Limits[j.Project] == 0 {
					s.Policy.Limits[j.Project] = 1
				}
				if j.Running != nil {
					s.Policy.Limits[j.Project]++
				}
			}
			affected := recovered[i%len(recovered)].Machine
			checkDeliveryReplay(t, i, s, recovered, affected, "")
			checkDeliveryReplay(t, i, s, recovered, "", affected)
		}
		starts, waits = starts+len(p.Starts), waits+len(p.Reasons)-len(p.Starts)
		for _, st := range p.Stops {
			causes[st.Cause]++
		}
		for _, r := range p.Reasons {
			codes[r.Code]++
		}
		if t.Failed() {
			t.Fatalf("snapshot %d: %d machines, %d jobs", i, len(s.Machines), len(s.Jobs))
		}
	}
	t.Logf("%d starts, %d waits, stops %v, reasons %v", starts, waits, causes, codes)
	if starts == 0 || waits == 0 || len(causes) < 4 || len(codes) < 10 {
		t.Fatalf("generator too narrow: %d starts, %d waits, stops %v, reasons %v", starts, waits, causes, codes)
	}
}

// An added engine is never what keeps a waiting job from starting, whichever
// running work ends first. Replay generated fleets, end their work in random
// order, and after each end check that nothing more could start without it.
// It never gives way to a job that a person must act on first.
func TestSpareReplicaNeverDelaysWaitingWork(t *testing.T) {
	r := rand.New(rand.NewPCG(32, 49))
	loaded, refused, retried, second, pairs := 0, 0, 0, 0, 0
	for i := range 2000 {
		var nodes []contract.MachineView
		for m := range 1 + r.IntN(3) {
			id := fmt.Sprintf("m%d", m)
			if r.IntN(4) == 0 {
				nodes = append(nodes, mac(id, 8<<r.IntN(2), 32<<r.IntN(2)))
				continue
			}
			var cards []card
			for k := range r.IntN(4) {
				cards = append(cards, card{fmt.Sprintf("cuda:%d", k), "cuda", 48})
			}
			nodes = append(nodes, node(id, 8<<r.IntN(3), 64<<r.IntN(2), cards...))
		}
		some := func(id string) contract.JobView {
			variant := func() contract.JobView {
				switch r.IntN(4) {
				case 0:
					return cpuJob(id, 1+r.IntN(12), uint64(4+r.IntN(60)))
				case 1:
					return metalJob(id, 1+r.IntN(6), uint64(4+r.IntN(40)))
				}
				j := cardJob(id, "cuda", 1, 1+r.IntN(6), uint64(4+r.IntN(40)), uint64(4+r.IntN(44)))
				if r.IntN(3) == 0 { // split over two cards
					j.Variants[0].Shardable, j.Variants[0].FirstRunDevice = true, uint64(52+r.IntN(36))*gb
				}
				return j
			}
			j := variant()
			if r.IntN(2) == 0 {
				j.Variants = append(j.Variants, variant().Variants...)
			}
			for v := range j.Variants {
				j.Variants[v].Exclusive = r.IntN(4) == 0
			}
			return j
		}
		f := &replay{nodes: nodes, on: map[string]contract.Start{}, now: t0}
		for k := range 1 + r.IntN(8) {
			j := some(fmt.Sprintf("busy%d", k))
			j.PinHost = nodes[r.IntN(len(nodes))].ID
			f.jobs = append(f.jobs, j)
		}
		f.settle(t)
		f.jobs = slices.DeleteFunc(f.jobs, func(j contract.JobView) bool { return f.on[j.ID].Job == "" })
		order := slices.Clone(f.jobs)
		r.Shuffle(len(order), func(a, b int) { order[a], order[b] = order[b], order[a] })

		// The operator turns off cards that nothing uses.
		for k := range nodes {
			m := &nodes[k]
			for _, d := range m.Inventory.Devices {
				busy := slices.ContainsFunc(order, func(j contract.JobView) bool {
					return f.on[j.ID].Machine == m.ID && slices.Contains(f.on[j.ID].Devices, d.ID)
				})
				if !busy && r.IntN(5) == 0 {
					m.DevicesOff = map[string]string{d.ID: "off-limits"}
				}
			}
		}
		if r.IntN(4) == 0 {
			f.limits = map[string]int{"limited": r.IntN(3)}
		}
		for k := range 1 + r.IntN(3) {
			j := some(fmt.Sprintf("waiting%d", k))
			if r.IntN(4) == 0 {
				j.PinHost = nodes[r.IntN(len(nodes))].ID
			}
			if r.IntN(3) == 0 {
				j.Project = "limited"
			}
			if len(order) > 0 && r.IntN(6) == 0 {
				j.Ready, j.Upstream = false, order[r.IntN(len(order))].ID
			}
			j.LaunchFailures = map[string]map[string]contract.LaunchFailure{}
			for _, m := range nodes {
				j.LaunchFailures[m.ID] = map[string]contract.LaunchFailure{}
				for _, v := range j.Variants {
					failure := contract.LaunchFailure{Fingerprint: "fp", Detail: "refused"}
					switch r.IntN(8) {
					case 0:
						failure.Unsupported = true
					case 1, 2:
						until := t0.Add(time.Duration(1+r.IntN(4)) * time.Minute)
						failure.Until = &until
					default:
						continue
					}
					j.LaunchFailures[m.ID][contract.VariantKeyOn(v, m.Inventory.KindFor(v.Target))] = failure
				}
			}
			f.jobs = append(f.jobs, j)
		}
		engine := cardJob("engine", "cuda", 1, 1+r.IntN(4), uint64(1+r.IntN(20)), uint64(4+r.IntN(44)))
		if r.IntN(4) == 0 {
			engine = metalJob("engine", 1+r.IntN(4), uint64(1+r.IntN(20)))
		}
		engine.Class, engine.Preemptible, engine.Replica, engine.Spare = "interactive", true, true, true
		engine.Variants[0].Exclusive = r.IntN(2) == 0
		f.jobs = append(f.jobs, engine)
		// Each step a minute passes. Retry times come due, then work ends.
		for step := range 5 + len(order) {
			f.now = t0.Add(time.Duration(step) * time.Minute)
			if step >= 5 {
				f.end(order[step-5].ID)
			}
			waits := f.settle(t)
			if _, waiter, kept := strings.Cut(waits["engine"].Detail, "kept for "); kept {
				refused++
				if k := slices.IndexFunc(f.jobs, func(j contract.JobView) bool { return j.ID == waiter }); f.needsPerson(f.jobs[k], waits["engine"].Machine) {
					t.Fatalf("fleet %d, step %d: %s keeps room on %s it can't use until a person acts", i, step, waiter, waits["engine"].Machine)
				}
			}
			without := &replay{nodes: nodes, jobs: slices.Clone(f.jobs), on: maps.Clone(f.on), now: f.now, limits: f.limits}
			without.end("engine")
			without.settle(t)
			for id, st := range without.on {
				if f.on[id].Job == "" {
					t.Fatalf("fleet %d, step %d: the engine on %s keeps %s from starting", i, step, f.on["engine"].Machine, id)
				}
				if strings.HasPrefix(id, "waiting") && st.Variant > 0 {
					second++
				}
				if len(st.Devices) > 1 {
					pairs++
				}
			}
		}
		if f.on["engine"].Job != "" {
			loaded++
		}
		for _, j := range f.jobs {
			for _, failure := range j.LaunchFailures[f.on[j.ID].Machine] {
				if failure.Until != nil {
					retried++
				}
			}
		}
	}
	t.Logf("the engine loaded in %d fleets and gave way %d times; %d jobs ran after a retry, plans ran %d second variants and %d card pairs", loaded, refused, retried, second, pairs)
	if min(loaded, refused, retried, second, pairs) < 300 {
		t.Fatal("generator too narrow")
	}
}

// replay carries a fleet from plan to plan. Work stays where it started until
// end removes it.
type replay struct {
	nodes  []contract.MachineView
	jobs   []contract.JobView
	on     map[string]contract.Start
	now    time.Time
	limits map[string]int
}

func (f *replay) end(id string) {
	delete(f.on, id)
	f.jobs = slices.DeleteFunc(f.jobs, func(j contract.JobView) bool { return j.ID == id })
	for k := range f.jobs {
		f.jobs[k].Ready = f.jobs[k].Ready || f.jobs[k].Upstream == id
	}
}

// needsPerson reports a job that no passing of time or ended work can start on machine.
func (f *replay) needsPerson(j contract.JobView, machine string) bool {
	if limit, ok := f.limits[j.Project]; ok && limit == 0 {
		return true
	}
	m := f.nodes[slices.IndexFunc(f.nodes, func(m contract.MachineView) bool { return m.ID == machine })]
	return !slices.ContainsFunc(j.Variants, func(v contract.Variant) bool {
		var on uint64
		for _, d := range m.Inventory.Devices {
			if m.DevicesOff[d.ID] == "" {
				on += d.MemoryBytes
			}
		}
		return v.Target.OS == m.Inventory.Kind.OS && (v.Target.Platform != "metal" || m.DevicesOff["metal:0"] == "") && (v.Target.Platform != "cuda" || on >= v.FirstRunDevice) &&
			!j.LaunchFailures[machine][contract.VariantKeyOn(v, m.Inventory.KindFor(v.Target))].Unsupported
	})
}

// settle plans until nothing more starts and returns what still waits.
func (f *replay) settle(t *testing.T) map[string]contract.Reason {
	t.Helper()
	for {
		s := snapshot(nil, slices.Clone(f.jobs)...)
		s.Now, s.Policy.Limits = f.now, f.limits
		for _, m := range f.nodes {
			m.Sample.Pools, m.Sample.At = slices.Clone(m.Sample.Pools), f.now
			m.Allowance = 5 * time.Second
			for k := range s.Jobs {
				if st, ok := f.on[s.Jobs[k].ID]; ok && st.Machine == m.ID {
					j := s.Jobs[k]
					j.Variants = slices.Clone(j.Variants[st.Variant:])
					for _, d := range st.Devices {
						j.Variants[0].FirstRunDevice = st.Expected[d]
					}
					run(&m, &j, t0.Add(-time.Hour), st.Devices...)
					s.Jobs[k].State, s.Jobs[k].Running = j.State, j.Running
					s.Jobs[k].Running.Variant, m.Running[len(m.Running)-1].Variant = st.Variant, st.Variant
				}
			}
			s.Machines = append(s.Machines, m)
		}
		p := planChecked(t, s)
		if len(p.Starts) == 0 {
			return p.Reasons
		}
		for _, st := range p.Starts {
			f.on[st.Job] = st
		}
	}
}

// Replay grants in plan order, accounting for earlier peer offers even
// when the local machine checks in first. A withdrawn grant uses no slot.
func checkDeliveryReplay(t *testing.T, index int, s contract.Snapshot, starts []contract.Start, off, shortCPU string) {
	t.Helper()
	for _, m := range s.Machines {
		if !slices.ContainsFunc(starts, func(st contract.Start) bool { return st.Machine == m.ID }) {
			continue
		}
		if m.ID == off {
			m.Off = "maintenance"
		}
		if m.ID == shortCPU {
			m.Sample.FreeCPUs = 0
		}
		d := NewDelivery(s.Now, s.Policy, m, s.Jobs)
		seen := map[string]bool{}
		for _, st := range starts {
			project := d.p.jobs[st.Job].v.Project
			want := st.Machine != off && st.Machine != shortCPU && !seen[project]
			if want && (off != "" || shortCPU != "") {
				seen[project] = true
			}
			if st.Machine != m.ID {
				if want {
					d.ReserveSlots(st.Job)
				}
				continue
			}
			deficit, _ := d.Check(st)
			if (deficit == "") != want {
				t.Fatalf("snapshot %d, offline %q, CPU lost %q: grant %+v, want offer %t, deficit %q", index, off, shortCPU, st, want, deficit)
			}
		}
	}
}

var cardPlatforms = []string{"cuda", "xpu"}

func randomSnapshot(r *rand.Rand, machines, jobs int) contract.Snapshot {
	s := contract.Snapshot{Now: t0, Usage: map[string]float64{}}
	for i := range machines {
		var m contract.MachineView
		id := fmt.Sprintf("m%d", i)
		switch r.IntN(3) {
		case 0:
			m = node(id, 2+r.IntN(30), uint64(8<<r.IntN(4)))
		case 1:
			pl := cardPlatforms[r.IntN(2)]
			var cards []card
			for k := range 1 + r.IntN(4) {
				cards = append(cards, card{fmt.Sprintf("%s:%d", pl, k), pl, uint64(8 << r.IntN(3))})
			}
			m = node(id, 4+r.IntN(60), uint64(16<<r.IntN(4)), cards...)
		default: // unified metal: one pool
			m = node(id, 4+r.IntN(12), uint64(16<<r.IntN(3)))
			m.Inventory.Kind = contract.MachineKind{OS: "darwin", Arch: "arm64", Platforms: []string{"cpu", "metal"}, MemoryLayout: "unified"}
			m.Inventory.Devices = []contract.Device{{ID: "metal:0", Platform: "metal", Unified: true}}
		}
		switch r.IntN(14) {
		case 0:
			m.Off = "maintenance"
		case 1:
			m.Fresh, m.Silent = false, true
		case 2:
			m.Inventory.Chassis, m.Lending = "laptop", false
		case 3:
			m.Role, m.Sample.Pools[0].Pressure = "interactive", r.IntN(2) == 0
		case 4:
			m.Sample.Disk[0].RoomBytes = 10 * gb
		case 5, 6:
			m.Sample.Pools[0].ReserveBytes = 4 * gb
			m.Sample.Pools[0].OwnersPeakBytes = 6 * gb
		}
		if len(m.Inventory.Devices) > 1 && r.IntN(5) == 0 {
			m.DevicesOff = map[string]string{m.Inventory.Devices[0].ID: "off-limits"}
		}
		s.Machines = append(s.Machines, m)
	}
	classes := []string{"production", "interactive", "deadline", "experiment", "ci", "batch"}
	exclusive := map[string]bool{} // running jobs that hold their cards whole
	for k := range jobs {
		id := fmt.Sprintf("j%02d", k)
		var j contract.JobView
		switch r.IntN(4) {
		case 0, 1:
			j = cpuJob(id, 1+r.IntN(8), uint64(1+r.IntN(24)))
		case 2:
			j = cardJob(id, cardPlatforms[r.IntN(2)], 1, 1+r.IntN(8), uint64(1+r.IntN(16)), uint64(1+r.IntN(12)))
		default:
			j = cardJob(id, "metal", 1, 1+r.IntN(4), uint64(1+r.IntN(16)), uint64(1+r.IntN(8)))
			j.Variants[0].Target.OS, j.Variants[0].Target.Arch = "darwin", "arm64"
			if r.IntN(2) == 0 { // a portable second variant
				j.Variants = append(j.Variants, contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"},
					CPUCores: j.Variants[0].CPUCores, FirstRunHost: j.Variants[0].FirstRunHost})
			}
		}
		j.Project = fmt.Sprintf("p%d", r.IntN(3))
		j.Class = classes[r.IntN(len(classes))]
		j.Work = contract.WorkKey(fmt.Sprintf("w%d", r.IntN(6)))
		j.Queued = t0.Add(-time.Duration(r.IntN(48*60)) * time.Minute)
		j.Ready = r.IntN(10) > 0
		j.Resumable = r.IntN(3) == 0
		j.Preemptible = r.IntN(6) == 0
		j.Stage = r.IntN(2)
		switch r.IntN(20) {
		case 0:
			j.State = contract.StatePaused
		case 1:
			j.Reason = &contract.Reason{Code: contract.ReasonNeedsYou, Owner: contract.OwnerYou, Clears: "fixed", Next: "fix the lock"}
		case 2:
			j.PinHost = s.Machines[r.IntN(machines)].ID
		case 3:
			j.Variants[0].Exclusive = true
		case 4:
			j.Variants[0].MinScratch = 100 * gb
		case 5:
			j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "env"}
		}
		for _, m := range s.Machines {
			if r.IntN(3) == 0 {
				dur := time.Duration(1+r.IntN(240)) * time.Minute
				known(&j, m.ID, 0, dur, dur/time.Duration(1+r.IntN(8)), 0.3+0.7*r.Float64())
			} else if r.IntN(6) == 0 {
				known(&j, m.ID, 0, contract.Unknown, contract.Unknown, 0.5)
			}
		}
		if j.State == contract.StateQueued && j.Reason == nil && r.IntN(3) == 0 {
			place := r.IntN(machines)
			if devices, ok := runnable(&s.Machines[place], &j, exclusive); ok {
				exclusive[j.ID] = j.Variants[0].Exclusive
				if s.Machines[place].Inventory.Kind.MemoryLayout == "unified" {
					j.Variants[0].FirstRunHost += j.Variants[0].FirstRunDevice
					j.Variants[0].FirstRunDevice = 0
				}
				run(&s.Machines[place], &j, t0.Add(-time.Duration(r.IntN(300))*time.Minute), devices...)
				if r.IntN(8) == 0 {
					j.State, j.Running.Stopping = contract.StateStopping, true
					s.Machines[place].Running[len(s.Machines[place].Running)-1].Stopping = true
				}
				if r.IntN(3) == 0 {
					s.Machines[place].Running[len(s.Machines[place].Running)-1].LastSave = t0.Add(-time.Minute)
				}
			}
		}
		s.Jobs = append(s.Jobs, j)
	}
	for _, p := range []string{"p0", "p1", "p2"} {
		s.Usage[p] = float64(r.IntN(3) * 3600)
	}
	for i := range s.Jobs {
		j := &s.Jobs[i]
		if r.IntN(3) == 0 {
			j.Priority = "urgent"
		} else if j.Resumable || j.Preemptible {
			j.Priority = "low"
		}
	}
	if r.IntN(4) == 0 {
		s.Policy.Limits = map[string]int{"p1": r.IntN(3)}
	}
	return s
}

// runnable picks unused cards of the job's platform on a machine whose
// kind matches, for a generated running attempt. Non-exclusive attempts
// share a unified device.
func runnable(m *contract.MachineView, j *contract.JobView, exclusive map[string]bool) ([]string, bool) {
	v := j.Variants[0]
	if v.Target.OS != m.Inventory.Kind.OS {
		return nil, false
	}
	used := map[string]bool{}
	for _, a := range m.Running {
		for _, d := range a.Devices {
			used[d] = used[d] || !(m.Inventory.Kind.MemoryLayout == "unified" && !v.Exclusive && !exclusive[a.Ref.Job])
		}
	}
	var picked []string
	for _, d := range m.Inventory.Devices {
		if len(picked) < v.Cards && d.Platform == v.Target.Platform && !used[d.ID] {
			picked = append(picked, d.ID)
		}
	}
	return picked, len(picked) == v.Cards
}

// A different card set cannot cure a shortage shared by every card.
// Compare one possible set (14 of 14) with 3,432 sets (7 of 14) on the
// same host. Counting allocations keeps the check independent of CPU load.
func TestYieldFencePassCost(t *testing.T) {
	var cards []card
	for i := range 14 {
		cards = append(cards, card{fmt.Sprintf("cuda:%d", i), "cuda", 8})
	}
	for _, tc := range []struct {
		name string
		cpus int
		ram  uint64
		disk uint64
	}{
		{"cores", 12, 64, 0},
		{"RAM", 16, 48, 0},
		{"scratch", 16, 64, 250 * gb},
	} {
		m := node("gpu", tc.cpus, tc.ram, cards...)
		waiter := cardJob("waiter", "cuda", 1, 8, 32, 8)
		waiter.PinDevice = "cuda:0"
		waiter.Variants[0].MinScratch = tc.disk
		allocs := func(width uint64) float64 {
			older := cardJob("older", "cuda", 1, 8, 32, width*8)
			older.Queued, older.YieldTo = t0.Add(-2*time.Hour), waiter.ID
			older.Variants[0].Shardable, older.Variants[0].MinScratch = true, tc.disk
			s := snapshot([]contract.MachineView{m}, older, waiter)
			if p := planChecked(t, s); startOf(p, waiter.ID) == nil || startOf(p, older.ID) != nil {
				t.Fatalf("%s: waiter lost room to returning job: %+v", tc.name, p.Starts)
			}
			return testing.AllocsPerRun(3, func() { New().Plan(s) })
		}
		one, many := allocs(14), allocs(7)
		t.Logf("%s: %.0f allocations with one card set, %.0f with 3432", tc.name, one, many)
		if many > 2*one {
			t.Errorf("%s shortage triggered a card search", tc.name)
		}
	}
}

// Bound allocations for full planner passes independently of runner speed.
func TestPassAllocations(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	s := randomSnapshot(r, 12, 640)
	t.Run("ordinary", func(t *testing.T) { checkMixedPassAllocations(t, s) })
	t.Run("replica sets", func(t *testing.T) {
		for i := range 20 {
			j := cardJob(fmt.Sprintf("replica%d", i), cardPlatforms[i/2%2], 1, 1, 4, 16)
			j.Class, j.Group, j.Replica = "interactive", fmt.Sprintf("set%d", i/2), true
			j.Variants[0].Shardable = true
			s.Jobs = append(s.Jobs, j)
		}
		if len(New().Plan(s).ReplicaReasons) == 0 {
			t.Fatal("no replica devices measured")
		}
		checkMixedPassAllocations(t, s)
	})
	// The indexed portable pass uses up to about 185 allocations per CPU
	// job and 440 per accelerator job on these shapes.
	for _, n := range []int{500, 1000} {
		t.Run(fmt.Sprintf("portable/%d", n), func(t *testing.T) {
			s := portableSnapshot(n, false)
			if got := len(New().Plan(s).Starts); got != 24 {
				t.Fatalf("placed %d jobs, want 24 starts", got)
			}
			checkPassAllocations(t, s, 225)
		})
		t.Run(fmt.Sprintf("portable accelerators/%d", n), func(t *testing.T) {
			s := portableSnapshot(n, true)
			p := New().Plan(s)
			if len(p.Starts) != 12 || startOf(p, "job-0001") == nil {
				t.Fatalf("scarce job or available accelerator left idle: %+v", p.Starts)
			}
			checkPassAllocations(t, s, 550)
		})
	}
}

func portableSnapshot(n int, accelerator bool) contract.Snapshot {
	var machines []contract.MachineView
	for i := range 12 {
		id := fmt.Sprintf("worker-%02d", i)
		switch {
		case !accelerator:
			machines = append(machines, node(id, 32, 64))
		case i == 0:
			machines = append(machines, node(id, 32, 64, card{"cuda:0", "cuda", 16}))
		default:
			machines = append(machines, node(id, 32, 64, card{"xpu:0", "xpu", 16}))
		}
	}
	var jobs []contract.JobView
	for i := range n {
		id := fmt.Sprintf("job-%04d", i)
		j := cpuJob(id, 1, 2)
		if accelerator {
			j = cardJob(id, "cuda", 1, 1, 2, 16)
			if i != 1 {
				xpu := j.Variants[0]
				xpu.Target.Platform = "xpu"
				j.Variants = append(j.Variants, xpu)
			}
		}
		jobs = append(jobs, j)
	}
	return snapshot(machines, jobs...)
}

func checkPassAllocations(t *testing.T, s contract.Snapshot, limit float64) {
	t.Helper()
	allocs := testing.AllocsPerRun(3, func() { New().Plan(s) })
	perJob := allocs / float64(len(s.Jobs))
	if perJob > limit {
		t.Fatalf("%.1f allocations per job, want at most %.0f", perJob, limit)
	}
	t.Logf("%.1f allocations per job", perJob)
}

func checkMixedPassAllocations(t *testing.T, s contract.Snapshot) {
	t.Helper()
	queued := 0
	for _, j := range s.Jobs {
		if j.State == contract.StateQueued {
			queued++
		}
	}
	if queued < 500 {
		t.Fatalf("only %d queued jobs", queued)
	}
	// Both mixed snapshots use about 90 allocations per job. Leave headroom
	// for allocator variation while detecting extra placement work.
	checkPassAllocations(t, s, 110)
}
