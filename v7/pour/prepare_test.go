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
		if len(p.Stops) > 0 {
			t.Errorf("%s: it stops work for a job that the build would leave no room: %+v", tc.name, p.Stops)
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
		stops []string
	}{
		{name: "work that has not begun", held: []string{"runs", "begins", "runs", "begins"}, stops: []string{"job-1"}},
		{name: "else what can begin again", held: []string{"runs", "firm", "firm", "firm"}, stops: []string{"job-0"}},
		{name: "not what would lose its work", held: []string{"firm", "firm", "firm", "firm"}},
		{name: "nor other production", held: []string{"production", "production", "production", "production"}},
		{name: "one on its way out is enough", held: []string{"stopping", "begins", "begins", "begins"}},
		{name: "as many as it takes", held: []string{"runs", "begins", "begins", "begins"}, short: 20, stops: []string{"job-1", "job-2"}},
		{name: "none while there is room", held: []string{"begins", "begins", "begins"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := box("a", 16, 64, "linux", gpu("cuda:0", "cuda", 24))
			m.Prewarm = true
			if tc.short > 0 {
				m.Environments = map[string]contract.EnvironmentPreparation{"env": {State: contract.EnvironmentFailed, ShortRAM: tc.short * gb, RetryRAM: &contract.BuildRAMWait{Room: tc.short * gb}}}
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
			if !slices.Equal(stops, tc.stops) || (pl.Build("a", "env") != nil) != (len(tc.held) == 3) {
				t.Errorf("stops %v, want %v; builds %+v; reason %+v", stops, tc.stops, pl.Builds["a"], pl.Reasons["next"])
			}
		})
	}
}

// ranShort is a machine with a GPU where the build of env ran short with n GiB.
func ranShort(id string, n uint64) contract.MachineView {
	m := box(id, 16, 64, "linux", gpu("cuda:0", "cuda", 24))
	m.Prewarm, m.Environments = true, map[string]contract.EnvironmentPreparation{"env": {State: contract.EnvironmentFailed, ShortRAM: n * gb, RetryRAM: &contract.BuildRAMWait{Room: n * gb}}}
	return m
}

// needsEnv is production that needs env.
func needsEnv(o *contract.Opening) *truth {
	j := onGPU(work("next", time.Minute, 1, 1, "linux"), "cuda", 1)
	j.v.Class, j.v.Opening, j.v.Variants[0].Environment = "production", o, &contract.EnvironmentRecipe{Key: "env", StagingEstimate: gb}
	return j
}

// runs submits a job that has run on m for ago and is known to take est.
func (w *world) runs(j *truth, m string, ago, est time.Duration) {
	j.n, j.done = 1, ago.Seconds()/j.run[0].Seconds()
	j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: m, Class: j.v.Class, Cores: 1, Threads: 1, Expected: map[string]uint64{"ram": j.ram}, StartedAt: w.now.Add(-ago)}
	for _, m := range w.machines {
		w.seen[w.key(j, 0, m.ID)] = contract.Estimate{Duration: est, Success: 1, Samples: 20, Cores: 1, SaveTime: contract.Unknown}
	}
	w.submit(j)
}

// Room was cleared on one machine and kept on another, where the build could be
// tried sooner. So the same jobs started there again, and were stopped again.
// The build stays where it gathers room, also when a little of that is gone for
// a moment, but not once moving halves the wait.
func TestRoomClearedForABuildIsKeptForIt(t *testing.T) {
	for name, c := range map[string]struct {
		opening *contract.Opening
		stops   int
		keeps   string
	}{
		"it clears b":                         {stops: 2, keeps: "b"},
		"b has just lost a little":            {opening: &contract.Opening{Since: t0.Add(-time.Minute), Machine: "b"}, keeps: "b"},
		"b lost it for longer than it had it": {opening: &contract.Opening{Since: t0.Add(-3 * time.Minute), Short: t0.Add(-2 * time.Minute), Machine: "b"}, keeps: "a"},
	} {
		short := uint64(20)
		if c.opening != nil {
			short = 32
		}
		w := newWorld(ranShort("a", short), ranShort("b", short))
		for i := range 8 { // those on a end in ten minutes, those on b in eight hours
			if c.opening != nil && (i == 4 || i == 5) {
				continue
			}
			j, on := work(fmt.Sprint("job-", i), time.Hour, 1, 16, "linux"), "a"
			if j.v.Class = "production"; i >= 4 {
				j.run[0], on = 9*time.Hour, "b"
				if c.opening == nil {
					j.v.Class, j.v.Priority, j.v.Preemptible = "experiment", "low", true
				}
			}
			w.runs(j, on, 50*time.Minute, j.run[0])
		}
		w.submit(needsEnv(c.opening))
		pl := New().Plan(w.snapshot())
		if o := pl.Openings["next"]; len(pl.Stops) != c.stops || o == nil || o.Machine != c.keeps {
			t.Errorf("%s: it stops %+v, and keeps room by %+v", name, pl.Stops, o)
		}
	}
}

// Jobs overran where a build gathered room, while elsewhere one ended every
// quarter of an hour. The build waited where it was for ten hours.
func TestABuildLeavesWhereItsRoomNeverComes(t *testing.T) {
	w := newWorld(ranShort("a", 20), ranShort("b", 20))
	for i := range 2 {
		w.runs(work(fmt.Sprint("over-", i), 11*time.Hour, 1, 32, "linux"), "a", 55*time.Minute, time.Hour)
	}
	for i := range 4 {
		w.runs(work(fmt.Sprint("ends-", i), time.Hour, 1, 16, "linux"), "b", time.Duration(50-15*i)*time.Minute, time.Hour)
	}
	w.submit(needsEnv(nil))
	for i := 0; ; i++ {
		if i%30 == 0 { // there is always another to take its place
			j := work(fmt.Sprint("small-", i), time.Hour, 1, 16, "linux")
			w.seen[w.key(j, 0, "b")] = contract.Estimate{Duration: time.Hour, Success: 1, Samples: 20, Cores: 1, SaveTime: contract.Unknown}
			w.submit(j)
		}
		if pl := w.step(t, 10*time.Second); pl.Build("b", "env") != nil {
			return
		}
		if w.now.Sub(t0) > time.Hour {
			t.Fatalf("its build has not begun after an hour: %+v", w.jobs["next"].v.Opening)
		}
	}
}

// The RAM free on a machine wandered by 16 MiB around what a build needs, and
// each time the low job there started again, only to be stopped (#4037).
func TestAReadingThatWandersStopsWorkOnce(t *testing.T) {
	w := newWorld(ranShort("a", 40))
	service := work("service", 9*time.Hour, 1, 23, "linux")
	service.v.Class, service.v.Replica = "production", true
	w.runs(service, "a", 10*time.Minute, 9*time.Hour)
	low := work("low", 5*time.Hour, 1, 8, "linux")
	low.v.Priority, low.v.Preemptible = "low", true
	w.runs(low, "a", 30*time.Minute, 5*time.Hour)
	w.submit(needsEnv(nil))
	free := w.machines[0].Sample.Pools[0].FreeBytes - gb + 8<<20
	run := func(from, to int, lacks func(int) uint64) (stops int) {
		for i := from; i < to; i++ { // two seconds apart; the build can't begin meanwhile
			w.machines[0].Sample.Pools[0].FreeBytes = free - lacks(i)
			pl := New().Plan(w.snapshot())
			stops += len(pl.Stops)
			w.obey(pl)
			for id, j := range w.jobs {
				if j.v.Opening = pl.Openings[id]; j.on != nil && j.on.Stopping {
					j.on, j.done = nil, 0
				}
			}
			w.now = w.now.Add(2 * time.Second)
		}
		return stops
	}
	if stops := run(0, 100, func(i int) uint64 { return uint64(i%4/2) * 16 << 20 }); stops != 1 || low.on != nil {
		t.Errorf("the reading wanders: %d stops, and the low job runs %t", stops, low.on != nil)
	}
	if run(100, 350, func(int) uint64 { return 16 << 20 }); low.on == nil {
		t.Error("the room is gone for good, and the low job still waits for it")
	}
	if low.on = nil; run(350, 351, func(int) uint64 { return 0 }) != 0 {
		t.Error("a job that doesn't run was stopped")
	}
	if run(351, 352, func(int) uint64 { return 6 * gb }); low.on == nil {
		t.Error("the service took 6 GiB more, and the low job still waits for that room")
	}
}

// A build's room was on its way on one machine, and work was stopped on another
// that came first in the list.
func TestABuildClearsOneMachine(t *testing.T) {
	w := newWorld(ranShort("a", 20), ranShort("b", 20))
	for _, m := range []string{"a", "b"} {
		for i := range 4 {
			j := work(fmt.Sprint(m, "-", i), time.Hour, 1, 16, "linux")
			j.v.Priority, j.v.Preemptible = "low", true
			w.runs(j, m, 30*time.Minute, time.Hour)
			if m == "b" && i < 2 {
				j.on.Stopping, j.on.StopFor, j.on.ReleaseBy, j.leaves = true, "next", t0.Add(time.Minute), t0.Add(10*time.Second)
			}
		}
	}
	w.submit(needsEnv(&contract.Opening{Since: t0.Add(-2 * time.Second), By: t0, Machine: "b"}))
	if pl := New().Plan(w.snapshot()); len(pl.Stops) > 0 || pl.Openings["next"] == nil || pl.Openings["next"].Machine != "b" {
		t.Errorf("it stops %+v, and keeps room by %+v", pl.Stops, pl.Openings["next"])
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
