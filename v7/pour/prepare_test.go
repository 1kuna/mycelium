package pour

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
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
		if waits := p.Environments["j"].Machine == "a" && p.Build("b", "e") == nil; waits != tc.waits {
			t.Errorf("%s: waits %v, builds on b %v", tc.name, p.Environments["j"], p.Build("b", "e"))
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
		spare    bool   // or it only borrows its room
		ahead    bool   // a production job waits for a GPU that is busy for hours
		begins   bool
		starts   int
		says     string // of a build behind it
	}{
		{"room for twice as much", 8, waits(5 * gb / 2), 0, 0, false, false, false, true, 1, "its environment is next to be built"},
		{"under way again", 8, contract.EnvironmentPreparation{State: contract.EnvironmentBuilding, ShortRAM: 5 * gb / 2}, 0, 0, false, false, false, true, 1, "its environment is next to be built"},
		{"had all the machine has", 8, waits(8 * gb), 0, 0, false, false, false, false, 4, "its environment is next to be built"},
		{"beside a service", 8, waits(7 * gb / 2), 2, 0, false, false, false, true, 0, behind},
		{"had all but the service", 8, waits(6 * gb), 2, 0, false, false, false, false, 3, "its environment is next to be built"},
		{"more only once a job ends", 8, waits(7 * gb), 0, 1, false, false, false, false, 0, "its environment is next to be built"},
		{"behind a claim", 10, waits(5 * gb), 0, 0, false, false, true, true, 0, behind},
		{"more now, beside a job on its way out", 10, waits(5 * gb), 0, 4, true, false, false, true, 0, behind},
		{"beside work that only borrows its room", 10, waits(5 * gb), 0, 4, false, true, false, true, 0, behind},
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
			if tc.spare {
				job.v.Priority, job.v.Preemptible, job.v.Spare, job.on.Class = "low", true, true, "experiment"
			}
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
			low.v.Priority, low.v.Variants[0].FirstRunHost = "low", 2*gb
			w.submit(low)
		}
		build := onGPU(work("build", time.Minute, 1, 1, "linux"), "cuda", 1)
		build.v.Priority, build.v.PinDevice, build.v.Variants[0].FirstRunHost = "low", "cuda:1", gb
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

// A build that fills the machine's RAM gives it back, as its worker has it do.
// No job is stopped for that meanwhile, and a production service once was.
func TestBuildGivesItsRAMBackBeforeAJobIsStopped(t *testing.T) {
	for _, tc := range []struct {
		build uint64 // GiB it holds
		stops int
	}{{4, 0}, {0, 1}} {
		m := box("a", 8, 8, "linux")
		m.Prewarm = true
		if tc.build > 0 {
			m.Environments = map[string]contract.EnvironmentPreparation{"e": {State: contract.EnvironmentBuilding, HeldRAM: tc.build * gb}}
		}
		w := newWorld(m)
		service := work("service", time.Hour, 1, 2, "linux")
		service.v.Class, service.v.Replica = "production", true
		service.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: "service", Attempt: 1}, Class: "production", Machine: "a", StartedAt: t0, Cores: 1, Expected: map[string]uint64{"ram": 2 * gb}}
		w.submit(service)
		s := w.snapshot()
		for i := range s.Machines[0].Sample.Pools {
			if pool := &s.Machines[0].Sample.Pools[i]; pool.Name == "ram" {
				pool.ReserveBytes, pool.FreeBytes = gb, gb/2
			}
		}
		if p := New().Plan(s); len(p.Stops) != tc.stops {
			t.Errorf("with a build that holds %d GiB: stops %+v, want %d", tc.build, p.Stops, tc.stops)
		}
	}
}

// A production build waited half an hour for its RAM beside work that its own
// job could have stopped to start.
func TestBuildTakesRoomFromLowerRankedJobs(t *testing.T) {
	type running struct {
		id, class, priority string
		ram                 uint64 // GiB
		saved, service      bool
	}
	for _, tc := range []struct {
		name   string
		ran    uint64 // GiB, that the build ran short with
		build  string // its job's class
		beside []running
		stops  string
	}{
		{"the low one first", 5, "production", []running{{"normal", "experiment", "normal", 2, false, false}, {"low", "experiment", "low", 2, false, false}}, "low"},
		{"the one that has saved first", 5, "production", []running{{"unsaved", "experiment", "low", 2, false, false}, {"saved", "experiment", "low", 2, true, false}}, "saved"},
		{"no more than it takes", 5, "production", []running{{"little", "experiment", "low", 1, false, false}, {"enough", "experiment", "normal", 3, false, false}}, "enough"},
		{"equals", 5, "production", []running{{"equal", "production", "normal", 4, false, false}}, ""},
		{"a service", 5, "production", []running{{"service", "experiment", "normal", 2, false, true}, {"equal", "production", "normal", 2, false, false}}, ""},
		{"higher", 5, "experiment", []running{{"higher", "production", "low", 2, false, false}, {"equal", "experiment", "normal", 2, true, false}}, ""},
		{"a low one that has saved, for a normal one", 7, "experiment", []running{{"low", "experiment", "low", 2, true, false}}, "low"},
	} {
		m := box("a", 16, 8, "linux", gpu("cuda:0", "cuda", 24))
		m.Prewarm, m.Environments = true, map[string]contract.EnvironmentPreparation{"large": {State: contract.EnvironmentFailed, ShortRAM: tc.ran * gb, RetryRAM: &contract.BuildRAMWait{Room: tc.ran * gb}}}
		w := newWorld(m)
		for _, r := range tc.beside {
			j := work(r.id, 10*time.Hour, 1, r.ram, "linux")
			j.v.Class, j.v.Priority, j.v.Replica, j.v.Resumable = r.class, r.priority, r.service, r.saved
			j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: r.id, Attempt: 1}, Class: r.class, Machine: "a", StartedAt: t0.Add(-time.Hour), Cores: 1, Resumable: r.saved, Expected: map[string]uint64{"ram": r.ram * gb}}
			if r.saved {
				j.on.LastSave = t0.Add(-time.Minute)
			}
			w.submit(j)
		}
		j := onGPU(work("large", time.Minute, 1, 1, "linux"), "cuda", 1)
		j.v.Class, j.v.Variants[0].FirstRunHost, j.v.Variants[0].Environment = tc.build, gb/4, &contract.EnvironmentRecipe{Key: "large", StagingEstimate: gb}
		w.submit(j)
		var stops []string
		for _, s := range New().Plan(w.snapshot()).Stops {
			stops = append(stops, s.Ref.Job)
		}
		if got := strings.Join(stops, " "); got != tc.stops {
			t.Errorf("%s: it stops %q, want %q", tc.name, got, tc.stops)
		}
	}
}
