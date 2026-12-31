package pour

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/room"
)

// Different environments are set up at once while each has a permit and disk,
// however busy the cores are. Jobs that need the same one share its build.
func TestEnvironmentsBuildBesideEachOther(t *testing.T) {
	m := box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 24))
	m.Prewarm = true
	w := newWorld(m)
	for i, key := range []string{"one", "two", "two", "three"} {
		j := onGPU(work(fmt.Sprint("job-", i), time.Minute, 1, 2, "linux"), "cuda", 1)
		j.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: key, StagingEstimate: 4 * gb}
		w.submit(j)
	}
	for _, tc := range []struct {
		cores, permits float64
		want           []string
	}{{8, 8, []string{"one1", "three1", "two2"}}, {0, 8, []string{"one1", "three1", "two2"}}, {8, 1, []string{"one1"}}} {
		s := w.snapshot()
		s.Machines[0].Sample.FreeCPUs, s.Machines[0].SetupPermits = tc.cores, int(tc.permits)
		var got []string
		for _, b := range New().Plan(s).Builds["a"] {
			got = append(got, fmt.Sprint(b.Recipe.Key, len(b.Jobs)))
		}
		if slices.Sort(got); !slices.Equal(got, tc.want) {
			t.Errorf("%v cores and %v permits: builds %v, want %v", tc.cores, tc.permits, got, tc.want)
		}
	}
}

// Setups once held every permit, so a ready job waited for one to finish.
func TestReadyJobsStartBesideSetups(t *testing.T) {
	m := box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 24))
	m.Prewarm, m.SetupPermits = true, 2
	m.Environments = map[string]contract.EnvironmentPreparation{"one": {State: contract.EnvironmentBuilding}, "two": {State: contract.EnvironmentBuilding}}
	w := newWorld(m)
	next := onGPU(work("next", time.Minute, 1, 2, "linux"), "cuda", 1)
	next.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "three", StagingEstimate: gb}
	w.submit(next)
	for _, id := range []string{"ready-1", "ready-2", "ready-3"} {
		ready := work(id, time.Minute, 1, 2, "linux")
		ready.v.Variants[0].FirstRunHost = 2 * gb
		w.submit(ready)
	}
	if p := New().Plan(w.snapshot()); len(p.Starts) != 2 || len(p.Builds["a"]) != 0 {
		t.Fatalf("%d starts and builds %v in 2 permits", len(p.Starts), p.Builds["a"])
	}
}

func TestProductionReclaimsBuildReservationAfterExit(t *testing.T) {
	m := box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 24))
	m.Prewarm, m.ReserveBuildRAM = true, true
	m.Sample.Pools[0].FreeBytes, m.Sample.Pools[0].ReserveBytes = 48*gb, 4*gb
	m.BuildMemory = map[string]contract.BuildMemory{"first": {Cap: gb}, "second": {Cap: gb}}
	m.Environments = map[string]contract.EnvironmentPreparation{
		"first": {State: contract.EnvironmentBuilding}, "second": {State: contract.EnvironmentBuilding},
	}
	w := newWorld(m)
	ready := work("ready", time.Hour, 1, 3, "linux")
	ready.v.Class, ready.v.Variants[0].FirstRunHost = "production", 3*gb
	w.submit(ready)
	s := w.snapshot()
	s.BuildTiers = map[string]int{"first": contract.JobTier("experiment", "low"), "second": contract.JobTier("test", "normal")}
	s.Machines[0].Running = []contract.RunningAttempt{{
		Ref: contract.AttemptRef{Job: "running", Attempt: 1}, Class: "production",
		Expected: map[string]uint64{"ram": 40 * gb},
	}}
	p := New().Plan(s)
	if len(p.Starts) != 0 || len(p.BuildStops["a"]) != 1 || p.BuildStops["a"]["first"] != "ready" {
		t.Fatalf("expected one build to give way before starting: starts=%+v stops=%v reason=%+v", p.Starts, p.BuildStops, p.Reasons["ready"])
	}
	s.Machines[0].BuildMemory["first"] = contract.BuildMemory{Cap: gb, Stopping: true}
	if p = New().Plan(s); len(p.Starts) != 0 {
		t.Fatalf("production got RAM while installer cleanup still owns it: %+v", p.Starts)
	}
	delete(s.Machines[0].BuildMemory, "first")
	delete(s.Machines[0].Environments, "first")
	if p = New().Plan(s); len(p.Starts) != 1 || p.Starts[0].Job != "ready" {
		t.Fatalf("production did not receive the released RAM: %+v", p.Reasons["ready"])
	}
	checkPlannedDelivery(t, s, p)
}

func TestBuildRAMTargetYieldsToAvailableRoom(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		free, estimate, hit, cap uint64
	}{
		{"cold takes half", 12 * gb, 0, 0, 6 * gb},
		{"known takes the target", 12 * gb, 2 * gb, 0, 2 * gb},
		{"soft target takes smaller room", gb, 2 * gb, 0, gb},
		{"verified hit grows", 12 * gb, gb, 3 * gb, 6 * gb},
		{"verified hit takes smaller growth", 4 * gb, gb, 3 * gb, 4 * gb},
		{"at the verified floor waits", 3 * gb, gb, 3 * gb, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &machine{v: &contract.MachineView{ReserveBuildRAM: true}, pools: map[string]*room.Pool{"ram": {Free: int64(tc.free)}}}
			r := &route{m: m, est: contract.Estimate{BuildRAM: tc.estimate, BuildRAMFailed: tc.hit}, missing: &contract.EnvironmentRecipe{Key: "env"}}
			if cap := buildGrant(r, nil); cap != tc.cap {
				t.Fatalf("installer cap = %d, want %d", cap, tc.cap)
			}
		})
	}
}

func TestReadyJobsLeaveRoomForActiveBuildRetry(t *testing.T) {
	for _, tc := range []struct {
		name, class string
		short       uint64
		want        []string
	}{
		{"first try", "test", 0, []string{"large", "small"}},
		{"active retry", "test", 2 * gb, []string{"small"}},
		{"production takes priority", "production", 2 * gb, []string{"large"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := box("a", 8, 8, "linux", gpu("cuda:0", "cuda", 24))
			m.Prewarm = true
			m.Environments = map[string]contract.EnvironmentPreparation{"env": {
				State: contract.EnvironmentBuilding, HeldRAM: gb / 8, ShortRAM: tc.short,
			}}
			w := newWorld(m)
			waiting := onGPU(work("build", time.Minute, 1, 1, "linux"), "cuda", 1)
			waiting.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "env"}
			large, small := work("large", time.Minute, 1, 6, "linux"), work("small", time.Minute, 1, 1, "linux")
			large.v.Class, large.v.Variants[0].FirstRunHost, small.v.Variants[0].FirstRunHost = tc.class, 6*gb, gb
			w.submit(waiting, large, small)
			s := w.snapshot()
			p := New().Plan(s)
			var starts []string
			for _, st := range p.Starts {
				starts = append(starts, st.Job)
			}
			slices.Sort(starts)
			if !slices.Equal(starts, tc.want) {
				t.Errorf("starts %v, want %v, reasons %+v", starts, tc.want, p.Reasons)
			}
			checkPlannedDelivery(t, s, p)
		})
	}
}

func checkPlannedDelivery(t *testing.T, s contract.Snapshot, p contract.Plan) {
	t.Helper()
	d := planner{}.Delivery(s.Now, s.Policy, s.Machines[0], slices.Clone(s.Jobs))
	for _, st := range p.Starts {
		if why, _ := d.Check(st); why != "" {
			t.Fatalf("delivery refused its own plan's grant for %s (build room %d): %s", st.Job, st.BuildRoom, why)
		}
	}
}

func TestReadyJobAheadOfBuildKeepsItsGrant(t *testing.T) {
	m := box("a", 8, 8, "linux", gpu("cuda:0", "cuda", 24))
	m.Prewarm = true
	m.Environments = map[string]contract.EnvironmentPreparation{"env": {
		State: contract.EnvironmentBuilding, HeldRAM: gb / 8, ShortRAM: 3 * gb,
	}}
	w := newWorld(m)
	ready := work("ready", time.Minute, 1, 6, "linux")
	ready.v.Priority, ready.v.Variants[0].FirstRunHost = "urgent", 6*gb
	building := onGPU(work("build", time.Minute, 1, 1, "linux"), "cuda", 1)
	building.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "env"}
	w.submit(ready, building)
	s := w.snapshot()
	p := New().Plan(s)
	if len(p.Starts) != 1 || p.Starts[0].Job != "ready" || p.Starts[0].BuildRoom != 0 || p.Build("a", "env") == nil {
		t.Fatalf("want a grant ahead of the build: starts %+v, builds %+v", p.Starts, p.Builds)
	}
	checkPlannedDelivery(t, s, p)
}

func TestDeliveryLeavesClaimForAnOfferedRetry(t *testing.T) {
	m := box("a", 8, 8, "linux", gpu("cuda:0", "cuda", 24))
	m.Prewarm = true
	w := newWorld(m)
	build := onGPU(work("build", time.Minute, 1, 1, "linux"), "cuda", 1)
	build.v.Priority = "urgent"
	build.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "env"}
	ready := work("ready", time.Minute, 1, 8, "linux")
	ready.v.Variants[0].FirstRunHost = 8 * gb
	w.submit(build, ready)
	s := w.snapshot()
	p := New().Plan(s)
	if len(p.Starts) != 1 || p.Starts[0].BuildRoom != 0 || p.Build("a", "env") == nil {
		t.Fatalf("want a start from before the stop: %+v", p.Starts)
	}
	s.Machines[0].Environments = map[string]contract.EnvironmentPreparation{"env": {
		State: contract.EnvironmentFailed, RetryRAM: &contract.BuildRAMWait{At: s.Now.Add(-time.Second)},
	}}
	d := planner{}.Delivery(s.Now, s.Policy, s.Machines[0], s.Jobs)
	if !d.AdmitPreparation(nil, "env", 0, gb, "") {
		t.Fatal("idle machine could not offer the retry")
	}
	if why, _ := d.Check(p.Starts[0]); why == "" {
		t.Fatalf("stale grant after retry offer: %q", why)
	}
}

func TestDeliveryRechecksBuildRetryAfterRAMCommitmentsChange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		states []contract.EnvironmentPreparation
		want   int64
	}{
		{"active retry", []contract.EnvironmentPreparation{
			{State: contract.EnvironmentBuilding, ShortRAM: gb, HeldRAM: gb / 8},
		}, int64(2*gb - gb/8)},
		{"two active retries", []contract.EnvironmentPreparation{
			{State: contract.EnvironmentBuilding, ShortRAM: gb, HeldRAM: gb / 8},
			{State: contract.EnvironmentBuilding, ShortRAM: gb, HeldRAM: gb / 8},
		}, int64(4*gb - gb/4)},
		{"between tries", []contract.EnvironmentPreparation{
			{State: contract.EnvironmentFailed, ShortRAM: gb, RetryRAM: &contract.BuildRAMWait{Room: 40 * gb}},
		}, int64(2 * gb)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := box("a", 8, 48, "linux", gpu("cuda:0", "cuda", 24))
			m.Prewarm = true
			m.Sample.Pools[0].FreeBytes, m.Sample.Pools[0].ReserveBytes = 40*gb, 4*gb
			m.Environments = map[string]contract.EnvironmentPreparation{}
			w := newWorld(m)
			for i, state := range tc.states {
				key := fmt.Sprint("env", i)
				m.Environments[key] = state
				building := onGPU(work(key, time.Minute, 1, 1, "linux"), "cuda", 1)
				building.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: key}
				w.submit(building)
			}
			ready := work("ready", time.Minute, 1, 6, "linux")
			ready.v.Variants[0].FirstRunHost = 6 * gb
			w.submit(ready)
			s := w.snapshot()
			m = s.Machines[0]
			m.Running = []contract.RunningAttempt{{Ref: contract.AttemptRef{Job: "running", Attempt: 1}, Expected: map[string]uint64{"ram": 26 * gb}}}
			s.Machines[0] = m
			p := New().Plan(s)
			if len(p.Starts) != 1 || p.Starts[0].Job != "ready" || p.Starts[0].BuildRoom != tc.want {
				t.Fatalf("expected a grant leaving %d bytes for builds: starts %+v, reasons %+v", tc.want, p.Starts, p.Reasons)
			}
			checkPlannedDelivery(t, s, p)
			// Leave enough for the grant, but only 2 GiB for builds (zero for
			// a single retry). Checking just the last build would miss this.
			committed := uint64(30 * gb)
			if len(tc.states) > 1 {
				committed -= 2 * gb
			}
			m.Running[0].Expected = map[string]uint64{"ram": committed}
			d := planner{}.Delivery(s.Now, s.Policy, m, s.Jobs)
			if why, _ := d.Check(p.Starts[0]); why != "the environment build is using its retry room" {
				t.Errorf("delivery after commitments changed: %q", why)
			}
			if remaining := room.RAM(&m, s.Now); remaining < uint64(tc.want) {
				t.Errorf("withholding the grant leaves only %d bytes for builds", remaining)
			}
		})
	}
}

func TestPlannedGrantsFitAtDeliveryBesideBuilds(t *testing.T) {
	random := rand.New(rand.NewPCG(13, 21))
	var withClaim, ahead, capped, probeWithClaim int
	for i := range 1000 {
		m := box("a", 16, uint64(8+random.IntN(16)), "linux", gpu("cuda:0", "cuda", 24))
		m.Prewarm = true
		m.Inventory.Containment = "cgroup-v2"
		m.Inventory.Sandbox = []string{"bwrap"}
		m.Environments = map[string]contract.EnvironmentPreparation{}
		m.Inventory.RAMProbes = true
		for range ramProbeSamples {
			m.Unsized = append(m.Unsized, contract.UnsizedRun{
				CPU: true, Well: true, RAM: 5 * gb, Start: t0.Add(-time.Hour), End: t0.Add(-time.Minute),
			})
		}
		w := newWorld(m)
		if i%2 == 0 {
			w.median = gb
			service := work("service", time.Hour, 1, 2, "linux")
			service.v.Class = "interactive"
			service.on = &contract.RunningAttempt{
				Ref: contract.AttemptRef{Job: service.v.ID, Attempt: 1}, Machine: m.ID,
				Class: service.v.Class, Cores: 1, StartedAt: t0.Add(-time.Minute), Guessed: true,
				Expected: map[string]uint64{"ram": uint64(3+random.IntN(6)) * gb},
			}
			w.submit(service)
		}
		for n := range 8 {
			id := fmt.Sprintf("job-%d", n)
			size := uint64(1 + random.IntN(7))
			j := work(id, time.Minute, 1, size, "linux")
			j.v.Variants[0].FirstRunHost = size * gb
			if random.IntN(3) == 0 {
				j = onGPU(j, "cuda", 1)
				j.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: id}
				m.Environments[id] = contract.EnvironmentPreparation{
					State: contract.EnvironmentBuilding, HeldRAM: gb / 8, ShortRAM: uint64(1+random.IntN(4)) * gb,
				}
			} else if limit := random.IntN(3); limit != 0 {
				j.v.Variants[0].FirstRunHost = 0
				if limit == 1 {
					j.v.RAMLimit, j.v.Variants[0].Isolation = size*gb, "sandboxed"
				}
			}
			w.submit(j)
		}
		s := w.snapshot()
		p := New().Plan(s)
		if len(p.Builds["a"]) == 0 {
			continue
		}
		t.Run(fmt.Sprint(i), func(t *testing.T) { checkPlannedDelivery(t, s, p) })
		for _, st := range p.Starts {
			if st.MemorySources["ram"] == contract.MemoryHardLimit {
				capped++
			}
			if st.BuildRoom > 0 {
				withClaim++
				if st.MemorySources["ram"] == contract.MemoryRAMProbe {
					probeWithClaim++
				}
			} else {
				ahead++
			}
		}
	}
	if withClaim == 0 || ahead == 0 || capped == 0 || probeWithClaim == 0 {
		t.Fatalf("need grants ahead of and behind build claims, hard limits, and probes behind build claims, got %d, %d, %d and %d",
			ahead, withClaim, capped, probeWithClaim)
	}
}

// Another machine begins the same setup only when the one that has it under
// way is blocked by a person, not until its next report.
func TestJobWaitsForItsSetup(t *testing.T) {
	for _, tc := range []struct {
		name  string
		block func(*contract.MachineView)
		waits bool
	}{
		{"late report", func(m *contract.MachineView) { m.Fresh = false }, true},
		{"lending off", func(m *contract.MachineView) { m.Lending, m.Inventory.Chassis = false, "laptop" }, false},
		{"unverified ledger", func(m *contract.MachineView) { m.CustodyIncomplete = true }, false},
	} {
		a, b := box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 24)), box("b", 8, 64, "linux", gpu("cuda:0", "cuda", 24))
		a.Prewarm, b.Prewarm = true, true
		a.Environments = map[string]contract.EnvironmentPreparation{"e": {State: contract.EnvironmentBuilding}}
		tc.block(&a)
		w := newWorld(a, b)
		j := onGPU(work("j", time.Minute, 1, 2, "linux"), "cuda", 1)
		j.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "e", StagingEstimate: gb}
		w.submit(j)
		p := New().Plan(w.snapshot())
		preparing, replacement := p.Environments["j"], p.Build("b", "e")
		if tc.waits {
			if preparing.Machine != "a" || preparing.State != contract.EnvironmentBuilding || replacement != nil {
				t.Errorf("%s: did not keep the build on a: %+v, replacement %+v", tc.name, preparing, replacement)
			}
		} else if preparing.Machine != "b" || replacement == nil || replacement.Lead != j.v.ID {
			t.Errorf("%s: did not offer the build for j on b: %+v, replacement %+v", tc.name, preparing, replacement)
		}
	}
}

// A copy can start only where there is room for it, so it waits for that
// machine to build rather than have its environment built on a full one.
func TestCopyWaitsForTheMachineWithRoomToBuild(t *testing.T) {
	open, full := box("open", 8, 64, "linux", gpu("cuda:0", "cuda", 24)), box("full", 8, 64, "linux", gpu("cuda:0", "cuda", 24))
	open.Prewarm, full.Prewarm = true, true
	w := newWorld(open, full)
	busy := onGPU(work("busy", time.Hour, 1, 60, "linux"), "cuda", 20)
	busy.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "busy", Attempt: 1}, Machine: "full", StartedAt: t0, Devices: []string{"cuda:0"}, Expected: map[string]uint64{"ram": 60 * gb, "cuda:0": 20 * gb}}
	copied := onGPU(work("copy", time.Minute, 1, 16, "linux"), "cuda", 20)
	copied.v.Replica = true
	copied.v.Variants[0].FirstRunHost, copied.v.Variants[0].FirstRunDevice = 16*gb, 20*gb
	copied.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "image", StagingEstimate: gb}
	w.submit(busy, copied)
	s := w.snapshot()
	stopped := contract.EnvironmentPreparation{State: contract.EnvironmentFailed, Detail: "why it stopped", RetryRAM: &contract.BuildRAMWait{At: s.Machines[0].Sample.At, Room: 1 << 40}}
	s.Machines[0].Environments = map[string]contract.EnvironmentPreparation{"image": stopped}
	if p := New().Plan(s); len(p.Builds) != 0 || p.Environments["copy"].Machine != "open" || p.Environments["copy"].Detail != stopped.Detail {
		t.Fatalf("while the setup waits: %+v, builds %v", p.Environments["copy"], p.Builds)
	}
	s.Machines[0].Environments = nil
	if p := New().Plan(s); p.Build("open", "image") == nil || p.Build("full", "image") != nil {
		t.Fatalf("builds %v", p.Builds)
	}
}

// A production build that had run short of RAM waited for good: each time some
// came free, jobs that ranked below it took it, or a smaller build did. A
// service that never ends or an earlier job's claim changes nothing about that.
func TestStoppedBuildClaimsItsRAM(t *testing.T) {
	waits := func(ran uint64) contract.EnvironmentPreparation {
		return contract.EnvironmentPreparation{State: contract.EnvironmentFailed, ShortRAM: ran, RetryRAM: &contract.BuildRAMWait{Room: ran}}
	}
	const behind = "its environment is not being built: waiting for RAM"
	for _, tc := range []struct {
		name     string
		ram      uint64
		state    contract.EnvironmentPreparation
		service  uint64 // GiB
		job      uint64 // GiB, held by a job
		stopping bool   // the job is
		ahead    bool   // a production job waits for a GPU that is busy for hours
		begins   bool
		starts   int
		says     string // of a build behind it
	}{
		{"room for twice as much", 8, waits(5 * gb / 2), 0, 0, false, false, true, 1, "its environment is next to be built"},
		{"under way again", 8, contract.EnvironmentPreparation{State: contract.EnvironmentBuilding, ShortRAM: 5 * gb / 2}, 0, 0, false, false, true, 1, "its environment is next to be built"},
		{"had all the machine has", 8, waits(8 * gb), 0, 0, false, false, false, 4, "its environment is next to be built"},
		{"beside a service", 8, waits(7 * gb / 2), 2, 0, false, false, true, 0, behind},
		{"had all but the service", 8, waits(6 * gb), 2, 0, false, false, false, 3, "its environment is next to be built"},
		{"more only once a job ends", 8, waits(7 * gb), 0, 1, false, false, false, 0, "its environment is next to be built"},
		{"behind a claim", 10, waits(5 * gb), 0, 0, false, true, true, 0, behind},
		{"more now, beside a job on its way out", 10, waits(5 * gb), 0, 4, true, false, true, 0, behind},
	} {
		m := box("a", 16, tc.ram, "linux", gpu("cuda:0", "cuda", 24), gpu("cuda:1", "cuda", 24))
		m.Prewarm, m.Environments = true, map[string]contract.EnvironmentPreparation{"large": tc.state}
		w := newWorld(m)
		if tc.service > 0 {
			service := work("service", time.Hour, 1, tc.service, "linux")
			service.v.Class, service.v.Replica = "production", true
			service.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "service", Attempt: 1}, Class: "production", Machine: "a", StartedAt: t0, Cores: 1, Expected: map[string]uint64{"ram": tc.service * gb}}
			w.submit(service)
		}
		if tc.job > 0 {
			job := work("job", 10*time.Minute, 1, tc.job, "linux")
			job.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "job", Attempt: 1}, Class: "production", Machine: "a", StartedAt: t0, Stopping: tc.stopping, ReleaseBy: t0.Add(time.Minute), Cores: 1, Expected: map[string]uint64{"ram": tc.job * gb}}
			w.submit(job)
		}
		if tc.ahead {
			busy := onGPU(work("busy", 6*time.Hour, 1, 0, "linux"), "cuda", 24)
			busy.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "busy", Attempt: 1}, Class: "production", Machine: "a", StartedAt: t0, Cores: 1, Devices: []string{"cuda:0"}, Whole: true, Expected: map[string]uint64{"cuda:0": 24 * gb}}
			next := onGPU(work("next", time.Hour, 1, 0, "linux"), "cuda", 24)
			next.v.Class, next.v.Priority, next.v.PinDevice, next.v.Variants[0].FirstRunHost, next.v.Variants[0].FirstRunDevice = "production", "urgent", "cuda:0", gb/4, 24*gb
			w.submit(busy, next)
		}
		urgent := onGPU(work("urgent", time.Minute, 1, 1, "linux"), "cuda", 1)
		urgent.v.Class, urgent.v.PinDevice, urgent.v.Variants[0].FirstRunHost = "production", "cuda:1", gb
		urgent.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "large", StagingEstimate: gb}
		w.submit(urgent)
		for i := range 4 {
			low := work(fmt.Sprint("low-", i), time.Hour, 1, 2, "linux")
			low.v.Class, low.v.Priority, low.v.Variants[0].FirstRunHost = "interactive", "low", 2*gb
			w.submit(low)
		}
		build := onGPU(work("build", time.Minute, 1, 1, "linux"), "cuda", 1)
		build.v.Class, build.v.Priority, build.v.PinDevice, build.v.Variants[0].FirstRunHost = "interactive", "low", "cuda:1", gb
		build.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "small", StagingEstimate: gb}
		w.submit(build)
		p := New().Plan(w.snapshot())
		if begins := p.Build("a", "large") != nil; begins != tc.begins || len(p.Starts) != tc.starts {
			t.Errorf("%s: it begins %t, beside %d jobs of 2 GiB; want %t and %d (%+v)", tc.name, begins, len(p.Starts), tc.begins, tc.starts, p.Reasons["urgent"])
		}
		if says := p.Reasons["build"].Detail; says != tc.says {
			t.Errorf("%s: the status of a build behind it says %q, want %q", tc.name, says, tc.says)
		}
	}
}

// Granted work held all the RAM while production had no environment. Its build
// needs some to begin, and nothing gave way for it (Dec 24).
func TestProductionGetsTheRAMForItsEnvironment(t *testing.T) {
	for _, tc := range []struct {
		name  string
		held  []string // 16 GiB each of 64
		short uint64   // GiB its last build ran short with
		other uint64   // GiB still held by another installer
		stops []string
	}{
		{name: "work that has not begun", held: []string{"runs", "begins", "runs", "begins"}, stops: []string{"job-1"}},
		{name: "else what can begin again", held: []string{"runs", "firm", "firm", "firm"}, stops: []string{"job-0"}},
		{name: "not what would lose its work", held: []string{"firm", "firm", "firm", "firm"}},
		{name: "nor other production", held: []string{"production", "production", "production", "production"}},
		{name: "one on its way out is enough", held: []string{"stopping", "begins", "begins", "begins"}},
		{name: "as many as it takes", held: []string{"runs", "begins", "begins", "begins"}, short: 20, stops: []string{"job-1", "job-2"}},
		{name: "another installer still has the missing RAM", held: []string{"runs", "firm", "firm"}, short: 24, other: 12},
		{name: "none while there is room", held: []string{"begins", "begins", "begins"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := box("a", 16, 64, "linux", gpu("cuda:0", "cuda", 24))
			m.Prewarm = true
			if tc.short > 0 {
				m.Environments = map[string]contract.EnvironmentPreparation{"env": {State: contract.EnvironmentFailed, ShortRAM: tc.short * gb, RetryRAM: &contract.BuildRAMWait{Room: tc.short * gb}}}
			}
			if tc.other > 0 {
				m.Sample.Pools[0].FreeBytes -= tc.other * gb
				m.Environments["other"] = contract.EnvironmentPreparation{State: contract.EnvironmentBuilding, HeldRAM: tc.other * gb}
			}
			w := newWorld(m)
			for i, kind := range tc.held {
				j := work(fmt.Sprint("job-", i), time.Hour, 1, 16, "linux")
				j.v.Preemptible, j.v.Priority = kind != "firm", "low"
				class := "experiment"
				if kind == "production" {
					class, j.v.Class, j.v.Priority = "production", "production", ""
				}
				j.n, j.on = 1, &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: "a", Class: class, Cores: 1, Threads: 1,
					Launching: kind == "begins", Stopping: kind == "stopping", ReleaseBy: t0.Add(time.Minute), Expected: map[string]uint64{"ram": 16 * gb}, StartedAt: t0.Add(-time.Minute)}
				w.submit(j)
			}
			next := onGPU(work("next", time.Minute, 1, 1, "linux"), "cuda", 1)
			next.v.Class = "production"
			next.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "env", StagingEstimate: gb}
			w.submit(next)
			pl := New().Plan(w.snapshot())
			var stops []string
			for _, s := range pl.Stops {
				stops = append(stops, s.Ref.Job)
			}
			slices.Sort(stops)
			if !slices.Equal(stops, tc.stops) || (pl.Build("a", "env") != nil) != (len(tc.held) == 3 && tc.other == 0) {
				t.Errorf("stops %v, want %v; builds %+v; reason %+v", stops, tc.stops, pl.Builds["a"], pl.Reasons["next"])
			}
		})
	}
}

// A machine that can't give a build more RAM than it ran short with is out of
// its job's way, and the status says so.
func TestGivenUpBuildGoesElsewhere(t *testing.T) {
	const onA = "a can't build its environment: the build ran short with 8.0 GiB of RAM, and there is no more for it"
	for _, tc := range []struct {
		b      uint64 // GiB
		short  uint64 // on b
		builds bool
		code   string
		says   string
	}{
		{16, 0, true, contract.ReasonPreparing, "its environment is next to be built; " + onA},
		{4, 3, true, contract.ReasonPreparing, "its environment is next to be built; " + onA},
		{4, 4, false, contract.ReasonMemoryHeadroom, "no machine can start it now: " + onA + "; b can't build its environment: the build ran short with 4.0 GiB of RAM, and there is no more for it"},
	} {
		a, b := box("a", 16, 8, "linux", gpu("cuda:0", "cuda", 24)), box("b", 16, tc.b, "linux", gpu("cuda:0", "cuda", 24))
		for _, m := range []*struct {
			v     *contract.MachineView
			short uint64
		}{{&a, 8}, {&b, tc.short}} {
			m.v.Prewarm = true
			if m.short > 0 {
				m.v.Environments = map[string]contract.EnvironmentPreparation{"large": {State: contract.EnvironmentFailed, ShortRAM: m.short * gb, RetryRAM: &contract.BuildRAMWait{Room: m.short * gb}}}
			}
		}
		w := newWorld(a, b)
		j := onGPU(work("large", time.Minute, 1, 1, "linux"), "cuda", 1)
		j.v.Variants[0].FirstRunHost, j.v.Variants[0].Environment = gb, &contract.EnvironmentRecipe{Key: "large", StagingEstimate: gb}
		w.submit(j)
		p := New().Plan(w.snapshot())
		why := p.Reasons["large"]
		if why.Code != tc.code || why.Detail != tc.says || p.Build("a", "large") != nil || (p.Build("b", "large") != nil) != tc.builds {
			t.Errorf("b with %d GiB: %+v, builds %v", tc.b, why, p.Builds)
		}
		if !tc.builds && (len(p.Openings) > 0 || !strings.Contains(why.Next, "end services or other programs on a") || !strings.Contains(why.Clears, "more than 8.0 GiB")) {
			t.Errorf("given up everywhere: it keeps %v and says %+v", p.Openings, why)
		}
	}
}

// Production once missed its start twice while seven less urgent jobs copied
// their inputs: its environment had no disk, and nothing gave way (Dec 24).
func TestProductionGetsTheDiskForItsEnvironment(t *testing.T) {
	const need = 32
	for _, tc := range []struct {
		name          string
		free          uint64 // GiB
		copying       int    // jobs copying 20 GiB each, half of it written
		granted       bool   // the last of them has reserved nothing yet
		retry         bool   // the build can't be offered this moment
		same          bool   // the next job in line reads what the first of them is copying
		stops, starts int
		builds        int
	}{
		{name: "one copy gives way", free: 45, copying: 3, stops: 1},
		{name: "as many as it takes", free: 32, copying: 3, stops: 2},
		{name: "nor for a job that wants the same file", free: 45, copying: 3, same: true, stops: 1},
		{name: "a copy about to begin", free: 45, copying: 1, granted: true, stops: 1},
		{name: "nothing takes its place", free: need + 10, retry: true},
		{name: "nor beside its build", free: need + 10, builds: 1},
		{name: "room for both", free: need + 20, starts: 1, builds: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := box("a", 16, 64, "linux", gpu("cuda:0", "cuda", 24))
			m.Prewarm = true
			if tc.retry {
				later := t0.Add(time.Minute)
				m.Environments = map[string]contract.EnvironmentPreparation{"env": {State: contract.EnvironmentFailed, RetryAt: &later}}
			}
			copies := func(id string) *truth {
				j := work(id, time.Hour, 1, 1, "linux")
				j.v.Preemptible, j.v.Priority = true, "low"
				j.v.SetupDisk = &contract.SetupDisk{Cache: map[string]uint64{"files/" + id: 20 * gb}}
				return j
			}
			w := newWorld(m)
			volume := &w.machines[0].Sample.Disk[0]
			volume.RoomBytes, volume.LentBytes = tc.free*gb, 200*gb
			for i := range tc.copying {
				j := copies(fmt.Sprint("copy-", i))
				j.n, j.on = 1, &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: "a", Class: "experiment", Cores: 1, Threads: 1,
					Launching: true, Expected: map[string]uint64{"ram": gb}, StartedAt: t0.Add(-time.Minute)}
				w.submit(j)
				if !tc.granted || i < tc.copying-1 {
					volume.Writes = append(volume.Writes, contract.PendingWrite{ID: uint64(i + 1), Owner: j.on.Ref, Content: "files/" + j.v.ID, Peak: 20 * gb, Remaining: 10 * gb})
				}
			}
			next := onGPU(work("next", time.Minute, 1, 1, "linux"), "cuda", 1)
			next.v.Class = "production"
			next.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "env", StagingEstimate: need * gb}
			another := copies("another")
			another.v.Class = "interactive"
			if tc.same {
				another.v.SetupDisk = &contract.SetupDisk{Cache: map[string]uint64{"files/copy-0": 20 * gb}}
			}
			w.submit(next, another)
			pl := New().Plan(w.snapshot())
			if len(pl.Stops) != tc.stops || len(pl.Starts) != tc.starts || len(pl.Builds["a"]) != tc.builds {
				t.Errorf("stops %+v, want %d; starts %+v, want %d; builds %+v, want %d; reasons %+v", pl.Stops, tc.stops, pl.Starts, tc.starts, pl.Builds["a"], tc.builds, pl.Reasons)
			}
		})
	}
}

// A forecast on a machine with stale disk readings used to prevent a
// stop on the other one indefinitely. Even a healthy machine's estimated
// finish can move on every pass while a job runs past its wall time.
func TestBuildForecastCannotPreventClearance(t *testing.T) {
	for _, reason := range []string{"stale disk", "awaiting RAM", "no prewarm", "off", "silent", "custody", "wrong target", "missing tool", "full disk", "project", "class", "card fault", "no permit", "sliding finish", "ready"} {
		t.Run(reason, func(t *testing.T) {
			machine := func(id string, ram uint64) contract.MachineView {
				m := box(id, 16, ram, "linux", gpu("cuda:0", "cuda", 24))
				m.Prewarm = true
				m.Environments = map[string]contract.EnvironmentPreparation{"env": {State: contract.EnvironmentFailed, ShortRAM: 6 * gb, RetryRAM: &contract.BuildRAMWait{Room: 6 * gb}}}
				return m
			}
			a, b := machine("a", 12), machine("b", 16)
			next := onGPU(work("next", time.Minute, 1, 1, "linux"), "cuda", 1)
			next.v.Class = "production"
			v := &next.v.Variants[0]
			v.FirstRunHost = gb
			v.Environment = &contract.EnvironmentRecipe{Key: "env", StagingEstimate: gb}
			switch reason {
			case "stale disk":
				a.Sample.DiskStale = true
			case "awaiting RAM":
				a.AwaitingRAM = true
			case "no prewarm":
				a.Prewarm = false
			case "off":
				a.Off = "maintenance"
			case "silent":
				a.Silent = true
			case "custody":
				a.CustodyIncomplete = true
			case "wrong target":
				a.Inventory.Kind.OS = "darwin"
			case "missing tool":
				v.Tools = []string{"tool"}
				a.Inventory.ToolsAsked = v.Tools
				b.Inventory.Tools = v.Tools
			case "full disk":
				d := &a.Sample.Disk[0]
				d.FreeBytes, d.RoomBytes, d.LentBytes = 0, 0, 0
			case "project":
				next.v.Allowed = []string{"b"}
			case "class":
				next.v.Closed = map[string]string{"a": "draining"}
			case "card fault":
				a.Inventory.Devices[0].Fault = "unavailable"
			case "no permit":
				a.SetupPermits = 1
				a.Environments["busy"] = contract.EnvironmentPreparation{State: contract.EnvironmentBuilding}
			}
			w := newWorld(a, b)
			run := func(id string, n uint64) *truth {
				j := work("run-"+id, 24*time.Hour, 1, n, "linux")
				j.v.Priority, j.v.Preemptible = "low", true
				j.n, j.on = 1, &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: id, Class: j.v.Class, Cores: 1, Threads: 1, Expected: map[string]uint64{"ram": n * gb}, StartedAt: t0.Add(-time.Minute)}
				return j
			}
			if reason == "sliding finish" {
				late := run("a", 10)
				late.v.Preemptible, late.v.WallTime = false, time.Minute
				w.submit(late)
			}
			victim := run("b", 15)
			w.submit(victim, next)
			s := w.snapshot()
			if reason == "no permit" {
				s.BuildTiers = map[string]int{"busy": 0}
			}
			pl := New().Plan(s)
			if reason == "ready" {
				if len(pl.Stops) != 0 || pl.Build("a", "env") == nil {
					t.Fatalf("builds %v, stops %v", pl.Builds, pl.Stops)
				}
				return
			}
			if len(pl.Stops) != 1 || pl.Stops[0].Ref != victim.on.Ref || pl.Stops[0].For != "next" {
				t.Fatalf("builds %v, stops %v, reason %+v", pl.Builds, pl.Stops, pl.Reasons["next"])
			}
		})
	}
}

func TestUnsizedModelPrefetch(t *testing.T) {
	m := box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 24))
	m.Sample.InputFetch = &contract.InputFetch{}
	w := newWorld(m)
	busy := onGPU(work("busy", time.Hour, 1, 8, "linux"), "cuda", 20)
	busy.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "busy"}, Machine: "a", Devices: []string{"cuda:0"}, Expected: map[string]uint64{"ram": 8 * gb, "cuda:0": 20 * gb}, StartedAt: t0}
	j := onGPU(work("cold", time.Hour, 1, 8, "linux"), "cuda", 20)
	j.v.Variants[0].Exclusive = true
	spec := contract.Spec{ModelSnapshots: map[string]contract.ModelSnapshot{"weights": {Repo: "org/test", Revision: strings.Repeat("a", 40)}}}
	var setup contract.SetupDisk
	j.v.PrivateDisk = spec.StagingDisk(nil, nil, &setup)
	if j.v.PrivateDisk.InputBytes > 0 {
		j.v.SetupDisk = &setup
	}
	j.v.Inputs = contract.InputKeys(nil, nil, spec.ModelSnapshots)
	j.v.ModelInputs = j.v.Inputs
	w.submit(busy, j)
	p := New().Plan(w.snapshot())
	if p.Prefetch["a"] != "cold" || !p.PublicModelsOnly["a"] || len(p.Starts) != 0 {
		t.Fatalf("disk=%+v inputs=%v prefetch=%v reason=%+v starts=%v", j.v.SetupDisk, j.v.Inputs, p.Prefetch, p.Reasons["cold"], p.Starts)
	}
	w.machines[0].Sample.InputFetch = nil
	if p = New().Plan(w.snapshot()); p.Prefetch["a"] != "" {
		t.Fatal("older worker received a restricted transfer")
	}
	j.v.SetupDisk = &contract.SetupDisk{Cache: map[string]uint64{j.v.Inputs[0]: gb}}
	if p = New().Plan(w.snapshot()); p.Prefetch["a"] != "cold" || p.PublicModelsOnly["a"] {
		t.Fatal("existing transfer lost on an older worker")
	}
}

func TestCPUJobsKeepOrdinaryInputStaging(t *testing.T) {
	m := box("a", 8, 64, "linux")
	m.Sample.InputFetch = &contract.InputFetch{}
	w := newWorld(m)
	for i := range 100 {
		j := work(fmt.Sprintf("cpu-%d", i), time.Second, 1, 1, "linux")
		j.v.Variants[0].FirstRunHost = j.ram
		j.v.Inputs = []string{fmt.Sprintf("files/source-%d", i)}
		j.v.SetupDisk = &contract.SetupDisk{Cache: map[string]uint64{j.v.Inputs[0]: 4096}}
		w.submit(j)
	}
	start := time.Now()
	p := New().Plan(w.snapshot())
	t.Logf("%d of 100 in first pass, %s", len(p.Starts), time.Since(start))
	if len(p.Starts) != 8 {
		t.Fatalf("ordinary CPU inputs changed admission: starts=%d fences=%d prefetch=%v", len(p.Starts), len(p.Fences), p.Prefetch)
	}
}

func TestGPUStagingOnlyWaitsForLargeModels(t *testing.T) {
	m := box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 24))
	m.Sample.InputFetch = &contract.InputFetch{}
	w := newWorld(m)
	j := onGPU(work("consumer", time.Hour, 1, 8, "linux"), "cuda", 20)
	j.v.Inputs = []string{"files/result", "trees/archive", "trees/tiny"}
	j.v.ModelInputs = []string{"trees/tiny"}
	j.v.SetupDisk = &contract.SetupDisk{Cache: map[string]uint64{"files/result": gb, "trees/archive": gb, "trees/tiny": 1 << 20}}
	w.submit(j)
	if p := New().Plan(w.snapshot()); len(p.Starts) != 1 || len(p.Prefetch) != 0 {
		t.Fatalf("small model delayed a grant: %+v", p)
	}
	// While the device is busy the queue already has the producer receipt,
	// even though this worker has not yet reported its result in Cached.
	busy := onGPU(work("busy", time.Hour, 1, 8, "linux"), "cuda", 20)
	busy.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "busy"}, Machine: "a", Devices: []string{"cuda:0"}, Expected: map[string]uint64{"ram": 8 * gb, "cuda:0": 20 * gb}, StartedAt: t0}
	w.submit(busy)
	j.v.Variants[0].Exclusive = true
	w.machines[0].Cached = j.v.Inputs[1:]
	w.machines[0].RecentInputs = map[string]bool{"files/result": true}
	if p := New().Plan(w.snapshot()); len(p.Starts) != 0 || len(p.Prefetch) != 0 {
		t.Fatalf("refetched local output: %+v", p)
	}
	w.machines[0].RecentInputs = nil
	if p := New().Plan(w.snapshot()); p.Prefetch["a"] != "consumer" {
		t.Fatal("lost ordinary prefetch for a missing file")
	}
}

func TestDownloadBeforeGrant(t *testing.T) {
	m := box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 24))
	m.Sample.InputFetch = &contract.InputFetch{Job: "cold", Done: 28e9, Total: 50e9, ETA: 8 * time.Minute}
	w := newWorld(m)
	job := func(id string) *truth {
		j := onGPU(work(id, time.Hour, 1, 8, "linux"), "cuda", 20)
		j.v.Variants[0].Exclusive = true
		return j
	}
	j := job("cold")
	j.v.Inputs = []string{"trees/model"}
	j.v.ModelInputs = j.v.Inputs
	w.submit(j)
	w.now = w.now.Add(time.Second)
	next := job("next")
	next.v.Inputs = []string{"trees/other"}
	next.v.ModelInputs = next.v.Inputs
	w.submit(next)
	plan := func() contract.Plan { return New().Plan(w.snapshot()) }
	p := plan()
	if len(p.Starts)+len(p.Fences) != 0 || p.Prefetch["a"] != "cold" || !strings.Contains(p.Reasons["cold"].Detail, "28.00 of 50.00 GB, about 8m") {
		t.Fatalf("cold grant or missing progress: %+v", p)
	}
	short := job("short")
	short.v.Class = "interactive"
	w.submit(short)
	p = plan()
	if len(p.Starts) != 1 || p.Starts[0].Job != "short" || p.Prefetch["a"] != "cold" {
		t.Fatalf("urgent work blocked: %+v", p)
	}
	short.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "short"}, Machine: "a", Devices: []string{"cuda:0"}, Expected: map[string]uint64{"ram": 8 * gb, "cuda:0": 20 * gb}, StartedAt: w.now}
	w.machines[0].Sample.InputFetch = &contract.InputFetch{Failed: "cold", Failure: "model access denied"}
	p = plan()
	if p.Prefetch["a"] != "next" || !strings.Contains(p.Reasons["cold"].Detail, "model access denied") {
		t.Fatalf("refusal blocked later work: %+v", p)
	}
	if err := p.Reasons["cold"].Validate(); err != nil {
		t.Fatal(err)
	}
	w.machines[0].Sample.InputFetch = &contract.InputFetch{}
	w.machines[0].Cached = j.v.Inputs
	p = plan()
	if len(p.Starts) != 0 || p.Prefetch["a"] != "next" {
		t.Fatalf("did not advance during other work: %+v", p)
	}
	short.on, short.ended = nil, true
	w.now = w.now.Add(time.Second)
	p = plan()
	if len(p.Starts) != 1 || p.Starts[0].Job != "cold" {
		t.Fatalf("missed first free pass: %+v", p)
	}
	w.machines[0].Cached = nil
	w.machines[0].Sample.InputFetch = &contract.InputFetch{Failed: "cold"}
	if p = plan(); len(p.Starts) != 1 || p.Starts[0].Job != "cold" {
		t.Fatal("refused prefetch blocked ordinary staging")
	}
	j.v.Ephemeral = true
	w.machines[0].Sample.InputFetch = &contract.InputFetch{}
	if p = plan(); p.Prefetch["a"] == "cold" || len(p.Starts) != 1 || p.Starts[0].Job != "cold" {
		t.Fatal("private job waited for shared staging")
	}
}
