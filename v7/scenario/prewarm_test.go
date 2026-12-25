package scenario

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
)

func gpuLock(name string) (contract.Spec, string) {
	s, key := locked(name)
	s.Needs = gpu(name, 6).Needs
	s.Needs.HostMemoryGB = 2
	return s, key
}

func TestGPUEnvironmentReadyWhileJobWaits(t *testing.T) {
	t.Parallel()
	gpuHost := smallGPU
	gpuHost.sandbox = []string{"bwrap"}
	f := newFleet(t, gpuHost)
	m := f.machine("small-gpu-a")
	m.publicEnvironments = true
	holder := sized(gpu("holder", 16), 2)
	holder.ExclusiveDevice = true
	occupied := f.submit(holder)
	f.until("holder occupies the card", m.runsAny(occupied.ID))

	s, _ := gpuLock("first piece")
	s.WorkerData = contract.WorkerDataEphemeral
	s.Environment = contract.Environment{Backend: "uv", Python: "3.12", LockFile: "requirements.txt",
		Files: map[string][]byte{"requirements.txt": []byte("packaging==25.0 --hash=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\n")}}
	variants, err := env.Variants(s, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := variants[0].Environment.Key
	first := f.submit(s)
	s.Name, s.Args = "sibling piece", []string{"second"}
	second := f.submit(s)
	f.step()
	if r := m.reply; r.Recipe == nil || r.Recipe.Key != key || r.PrepareKey != key {
		t.Fatalf("waiting siblings should request their one shared recipe, got %+v", r.Recipe)
	}
	m.environments = map[string]contract.EnvironmentPreparation{key: {State: contract.EnvironmentBuilding}}
	f.step()
	f.tick()
	if r := m.reply; r.PrepareInstead != "" || len(r.ReleasePreparations) != 0 || r.Recipe != nil {
		t.Fatalf("repeated check-in should keep the build without starting it again: %+v", r.Recipe)
	}
	assertPreparation(t, f.job(first.ID), contract.EnvironmentBuilding)
	assertPreparation(t, f.job(second.ID), contract.EnvironmentBuilding)

	m.ready, m.environments = []string{key}, nil
	f.step()
	f.tick()
	assertPreparation(t, f.job(first.ID), contract.EnvironmentReady)
	assertPreparation(t, f.job(second.ID), contract.EnvironmentReady)
	var health contract.HealthReport
	if err := f.c.Call(f.ctx, http.MethodGet, "/api/health", nil, &health); err != nil {
		t.Fatal(err)
	}
	if len(health.Machines) != 1 || health.Machines[0].Environments[contract.EnvironmentReady] != 2 {
		t.Fatalf("health should report both waiting jobs with a ready environment: %+v", health.Machines)
	}
	if err := m.exit(occupied.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	freed := f.clock.Now()
	f.until("siblings start using the prepared recipe", func() bool { return m.runs(first.ID) && m.runs(second.ID) })
	for _, id := range []string{first.ID, second.ID} {
		a := m.attempt(id)
		granted := f.job(id).AssignedAt
		if !a.launch.RetainEnvironment || !a.launch.CacheOnly || granted == nil || a.began.Sub(*granted) > time.Second || a.began.Sub(freed) > 2*time.Second {
			t.Fatalf("expected cached launch within one check-in of grant, got release=%s grant=%v start=%v", freed, granted, a.began)
		}
	}
}

func TestLongGPUEnvironmentBuildLeavesCardAvailable(t *testing.T) {
	t.Parallel()
	f := newFleet(t, smallGPU)
	m := f.machine("small-gpu-a")
	s, key := gpuLock("slow environment")
	s.Class, s.ExclusiveDevice = "production", true
	s.StartWindow = "10s"
	cold := f.submit(s)
	f.step()
	if j := f.job(cold.ID); j.Attempt != 0 || j.AssignedAt != nil {
		t.Fatalf("cold recipe had a grant before build: %+v", j)
	}
	receipt := m.reply.PrepareID
	if receipt == "" {
		t.Fatal("background preparation was not offered a receipt")
	}
	started := f.clock.Now()
	reportBuild := func() {
		elapsed := f.clock.Now().Sub(started)
		m.environments = map[string]contract.EnvironmentPreparation{key: {
			State: contract.EnvironmentBuilding, PrepareID: receipt, BuildElapsed: &elapsed,
		}}
		m.checkin()
	}
	reportBuild()
	// The card stays available meanwhile, also to work of unknown RAM size.
	unsized := f.submit(gpu("unsized", 8))
	f.until("unsized work runs during the build", m.runsAny(unsized.ID))
	if err := m.exit(unsized.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	quick := f.submit(sized(gpu("independent GPU work", 8), 2))
	f.until("lower-ranked GPU work runs during the build", m.runsAny(quick.ID))
	if err := m.exit(quick.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	for f.clock.Now().Sub(started) < 30*time.Second {
		f.step()
		reportBuild()
	}
	f.tick()
	assertPreparation(t, f.job(cold.ID), contract.EnvironmentBuilding)
	m.ready, m.environments = []string{key}, nil
	m.checkin()
	f.tick()
	f.until("cold job gets its first grant when ready", m.runsAny(cold.ID))
}

func assertPreparation(t *testing.T, j contract.Job, state string) {
	t.Helper()
	if j.State != contract.StateQueued || j.Attempt != 0 || j.AssignedAt != nil || j.EnvironmentPreparation == nil || j.EnvironmentPreparation.State != state {
		t.Fatalf("expected queued job with environment %s and no grant; state=%s attempt=%d environment=%+v hold=%+v",
			state, j.State, j.Attempt, j.EnvironmentPreparation, j.Hold)
	}
}

// A production job failed at its ten-minute start window with zero starts: its
// environment had waited all that time to be built, and its retry met the same.
func TestPendingPreparationPausesProductionWindow(t *testing.T) {
	t.Parallel()
	f := newFleet(t, smallGPU)
	m := f.machine("small-gpu-a")
	relative, key := gpuLock("relative window")
	relative.Class, relative.StartWindow = "production", "5s"
	a := f.submit(relative)
	absolute := relative
	absolute.Name = "absolute cutoff"
	absolute.StartWindow = ""
	cutoff := f.clock.Now().Add(5 * time.Second)
	absolute.StartBy = &cutoff
	b := f.submit(absolute)
	f.step()
	assertPreparation(t, f.job(a.ID), contract.EnvironmentPending)
	if m.reply.Needed[key] != "production" {
		t.Fatalf("queued production recipe absent from eviction protection: %+v", m.reply.Needed)
	}
	f.clock.Advance(10 * time.Second)
	m.checkin()
	f.tick()
	assertPreparation(t, f.job(a.ID), contract.EnvironmentPending)
	// Tool setup, unpacking and publishing report no installer progress.
	m.environments = map[string]contract.EnvironmentPreparation{key: {State: contract.EnvironmentBuilding, PrepareID: m.reply.PrepareID}}
	for range 10 {
		f.step()
	}
	assertPreparation(t, f.job(a.ID), contract.EnvironmentBuilding)
	if got := f.job(b.ID); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
		t.Fatalf("absolute start_by did not expire: %s %s", got.State, got.DiagnosticCode)
	}
}

// After its images were evicted, production repeated each extension's check on
// the card before its command, inside a start window that had 66 seconds left.
func TestCheckBeforeStartPausesProductionWindow(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		absolute, silent bool
		want             contract.JobState
	}{
		{name: "relative window", want: contract.StateRunning},
		{name: "silent machine", silent: true, want: contract.StateFailed},
		{name: "absolute cutoff", absolute: true, want: contract.StateFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := cpuBox
			host.isolatedBuilds, host.sandbox = true, []string{"bwrap"}
			f := newFleet(t, host)
			f.planner = "pour"
			f.restart()
			m := f.machine("cpu-a")
			m.checks = true
			ext := contract.Extension{Files: map[string][]byte{
				"extension.yaml": []byte(`
name: checked
version: "1"
purpose: repeat a check before production starts
variants:
  - target: {os: linux, arch: amd64, platform: cpu}
    environments:
      main: {lock_file: requirements.txt, python: "3.12"}
    execution:
      main: {command: [true-command], environment: main}
`),
				"requirements.txt": []byte("example @ git+https://example.invalid/repository@0123456789abcdef0123456789abcdef01234567\n"),
			}}
			if err := f.c.Call(f.ctx, http.MethodPost, "/api/extensions", ext, nil); err != nil {
				t.Fatal(err)
			}
			s := contract.Spec{Name: "checked", Project: "fixture", Class: "production", Extension: "checked@1", WorkerData: contract.WorkerDataEphemeral}
			if tc.absolute {
				cutoff := f.clock.Now().Add(20 * time.Second)
				s.StartBy = &cutoff
			} else {
				s.StartWindow = "20s"
			}
			j := f.submit(s)
			f.until("offer the image", func() bool { return m.reply.Recipe != nil })
			m.ready = []string{m.reply.Recipe.Key}
			m.checkin()
			f.until("grant the job", func() bool { return m.attempt(j.ID) != nil })
			a := m.attempt(j.ID)
			if a.phase != contract.PhasePreparing || (a.launch.StartBy != nil) != tc.absolute {
				t.Fatalf("launch in phase %s with start_by %v", a.phase, a.launch.StartBy)
			}
			for range 180 {
				if tc.silent {
					f.clock.Advance(time.Second)
					f.tick()
				} else {
					f.step()
				}
			}
			got := f.job(j.ID)
			if got.State != tc.want || got.State == contract.StateFailed && got.DiagnosticCode != "start_deadline_exceeded" {
				t.Fatalf("after three minutes of its check: %s %s, want %s", got.State, got.DiagnosticCode, tc.want)
			}
			if tc.want != contract.StateRunning {
				return
			}
			now := f.clock.Now()
			a.phase, a.began = contract.PhaseRunning, &now
			m.checkin()
			if err := m.exit(j.ID, 0, nil); err != nil {
				t.Fatal(err)
			}
			if got := f.job(j.ID); got.State != contract.StateSucceeded {
				t.Fatalf("after its check: %s %s", got.State, got.DiagnosticCode)
			}
		})
	}
}

// Production's images were evicted while less urgent jobs copied their inputs.
// Those copies kept the disk and RAM, each new one took what the last gave
// back, and the card's check ran again after the grant. Four tries in a row
// used up their start window before the command began.
func TestProductionStartsPastStagingWorkAndAnOldCardCheck(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		jobs int
		ram  float64 // GB each, of 64
		room uint64  // on the disk
	}{
		{"disk", 3, 18, 78 * gib},
		{"all the RAM", 4, 16, 400 * gib},
	} {
		t.Run(tc.name, func(t *testing.T) { productionStartsPastStagingWork(t, tc.jobs, tc.ram, tc.room) })
	}
}

func productionStartsPastStagingWork(t *testing.T, jobs int, ram float64, room uint64) {
	host := xpuHost
	host.isolatedBuilds, host.sandbox = true, []string{"bwrap"}
	f := newFleet(t, host)
	f.planner = "pour"
	f.restart()
	m := f.machine("xpu-a")
	m.setups = host.cpus
	const input, environment = 20 * gib, 32 * gib
	var staging []*held
	copying := func() (n uint64) {
		for _, a := range m.attempts {
			if slices.Contains(staging, a) {
				n++
			}
		}
		return n
	}
	built := false
	m.volume = func() contract.DiskVolume { // each copy is half written
		v := contract.DiskVolume{ID: "root", Roots: []string{"/"}, StateRoot: true, CacheRoot: true, TotalBytes: 800 * gib, LentBytes: 700 * gib,
			RoomBytes: room - copying()*input/2, Idle: &contract.IdleDisk{}}
		if built {
			v.RoomBytes -= min(v.RoomBytes, environment)
		}
		v.FreeBytes = v.RoomBytes + 40*gib
		for i, a := range staging {
			if m.attempts[a.ref] == a {
				v.Writes = append(v.Writes, contract.PendingWrite{ID: uint64(i + 1), Owner: a.ref, Content: contract.SharedInputKey(a.launch.SharedInputs["data"]), Peak: input, Remaining: input / 2})
			}
		}
		return v
	}
	low := map[string]bool{}
	submitLow := func() {
		n := len(low)
		s := sized(command(fmt.Sprint("experiment ", n)), ram)
		s.Preemptible = true
		s.SharedInputs = map[string]contract.SharedInput{"data": {NAS: fmt.Sprint("data-", n), SHA256: strings.Repeat(fmt.Sprintf("%02x", n+1), 32), SizeBytes: int64(input)}}
		low[f.submit(s).ID] = true
	}
	step := func() {
		f.step()
		for ref, a := range m.attempts {
			if !low[ref.Job] {
				continue
			}
			if !slices.Contains(staging, a) {
				staging = append(staging, a)
				a.phase, a.began = contract.PhaseStaging, nil
			}
			if a.stop != nil && a.phase == contract.PhaseStaging {
				a.phase = contract.PhaseExited
				if err := m.exit(ref.Job, 1, nil); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	until := func(what string, cond func() bool) {
		t.Helper()
		for range 90 {
			if cond() {
				return
			}
			step()
		}
		t.Fatalf("never: %s", what)
	}
	for range jobs {
		submitLow()
	}
	until("less urgent copies take the disk and RAM", func() bool { return copying() == uint64(jobs) })
	for range 3 { // ready to take whatever those give back
		submitLow()
	}
	ext := contract.Extension{Files: map[string][]byte{
		"extension.yaml": []byte(`
name: checked
version: "1"
purpose: start production on a card whose check is out of date
variants:
  - target: {os: linux, arch: amd64, platform: xpu}
    environments:
      main: {lock_file: requirements.txt, python: "3.12"}
    execution:
      main: {command: [true-command], environment: main}
`),
		"requirements.txt": []byte("example @ git+https://example.invalid/repository@0123456789abcdef0123456789abcdef01234567\n"),
	}}
	if err := f.c.Call(f.ctx, http.MethodPost, "/api/extensions", ext, nil); err != nil {
		t.Fatal(err)
	}
	registered, err := env.Register(ext)
	if err != nil {
		t.Fatal(err)
	}
	m.checks = true
	s := contract.Spec{Name: "checked", Project: "fixture", Class: "production", Extension: "checked@1", StartWindow: "20s"}
	s.Needs.HostMemoryGB = 40
	variants, err := env.Variants(s, &registered)
	if err != nil {
		t.Fatal(err)
	}
	image := variants[0].Environment.ImageKey
	m.buildStaging = map[string]uint64{image: environment / 2} // it is there twice while published
	j := f.submit(s)
	until("build production's environment", func() bool { return m.reply.Recipe != nil })
	kept := 0
	for _, a := range m.attempts {
		if a.stop == nil {
			kept++
		}
	}
	if kept != jobs-1 {
		t.Fatalf("%d copies were left beside production's build, want %d", kept, jobs-1)
	}
	recipe := m.reply.Recipe
	m.environments = map[string]contract.EnvironmentPreparation{recipe.Key: {State: contract.EnvironmentBuilding, PrepareID: m.reply.PrepareID}}
	for range 60 {
		step()
	}
	m.environments, m.ready, built = nil, []string{recipe.Key}, true
	until("grant production", func() bool { return m.attempt(j.ID) != nil })
	a := m.attempt(j.ID)
	for range 60 { // the card's check
		step()
	}
	if got := f.job(j.ID); got.Attempt != 1 || got.State != contract.StateRunning || a.stop != nil {
		t.Fatalf("during its card check: %s %s, attempt %d", got.State, got.DiagnosticCode, got.Attempt)
	}
	now := f.clock.Now()
	a.phase, a.began = contract.PhaseRunning, &now
	m.checkin()
	if err := m.exit(j.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	if got := f.job(j.ID); got.State != contract.StateSucceeded {
		t.Fatalf("production ended %s %s", got.State, got.DiagnosticCode)
	}
}

// A GPU job once waited 50 minutes on a machine other jobs kept busy (#4037).
// Its build began only in the moments a whole core was idle, then stopped for
// another build that couldn't begin either, while its status said "being built".
func TestBuildsBeginOnABusyMachine(t *testing.T) {
	t.Parallel()
	f := newFleet(t, smallGPU)
	f.planner = "pour"
	f.restart()
	m := f.machine("small-gpu-a")
	m.ownerCPUs = float64(m.k.cpus)
	m.checkin()
	low, first := gpuLock("low priority")
	low.JobPriority, low.Preemptible = "low", true
	a := f.submit(low)
	says := func(id, want string) {
		t.Helper()
		if h := f.job(id).Hold; h == nil || h.Kind != contract.ReasonPreparing || h.Detail != want {
			t.Fatalf("status says %+v, want %q", h, want)
		}
	}
	f.step()
	if m.reply.Recipe == nil || m.reply.Recipe.Key != first {
		t.Fatalf("no build offered on a busy machine: %+v", f.job(a.ID).Hold)
	}
	says(a.ID, "its environment is next to be built")
	m.environments = map[string]contract.EnvironmentPreparation{first: {State: contract.EnvironmentBuilding, PrepareID: m.reply.PrepareID}}
	m.checkin()
	f.tick()
	says(a.ID, "its environment is being built")

	urgent, _ := gpuLock("production needs the same one")
	urgent.Class = "production"
	b := f.submit(urgent)
	m.environments[first] = contract.EnvironmentPreparation{State: contract.EnvironmentBuilding, PrepareID: m.environments[first].PrepareID, Share: contract.Share("experiment", "low")}
	f.step()
	if want := contract.Share("production", "normal"); m.reply.BuildShares[first] != want {
		t.Fatalf("the build kept the low priority: %v, want %d", m.reply.BuildShares, want)
	}
	f.c.Cancel(f.ctx, b.ID)

	normal, _ := gpuLock("normal priority")
	normal.Environment.Files["uv.lock"] = []byte("version = 1\n# another\n")
	f.submit(normal)
	f.step()
	if r := m.reply; r.PrepareInstead != "" || len(r.ReleasePreparations) != 0 || r.Recipe == nil || r.Recipe.Key == first {
		t.Fatalf("the second build should begin beside the first: stops %q, releases %v, offers %+v", r.PrepareInstead, r.ReleasePreparations, r.Recipe)
	}
	m.environments[first] = contract.EnvironmentPreparation{State: contract.EnvironmentFailed, Detail: "waiting for more RAM for the environment build",
		RetryRAM: &contract.BuildRAMWait{At: f.clock.Now(), Room: 1 << 60}}
	m.checkin()
	f.tick()
	says(a.ID, "its environment is not being built: waiting for more RAM for the environment build")

	// Once both could go on, the more urgent one is offered until its worker takes it.
	second := m.reply.Recipe
	if second == nil {
		t.Fatal("the second build is no longer offered")
	}
	for _, key := range []string{first, second.Key} {
		m.environments[key] = contract.EnvironmentPreparation{State: contract.EnvironmentFailed, Detail: "it stopped", ShortRAM: gib, RetryRAM: &contract.BuildRAMWait{At: f.clock.Now(), Room: gib}}
	}
	f.step()
	for range 5 {
		f.step()
		if r := m.reply.Recipe; r == nil || r.Key != second.Key {
			t.Fatalf("the queue offers %+v while a more urgent build waits for its worker", r)
		}
	}
	says(a.ID, "its environment is next to be built")
}

func TestProductionPreparationTakesLowerClassPermit(t *testing.T) {
	t.Parallel()
	f := newFleet(t, smallGPU)
	m := f.machine("small-gpu-a")
	m.environments = map[string]contract.EnvironmentPreparation{}
	for i := range 2 { // as many as the machine allows
		s, _ := gpuLock("experiment build")
		if i > 0 {
			s.Environment.Files["uv.lock"] = []byte("version = 1\n# second\n")
		}
		f.submit(s)
		f.step()
		if m.reply.Recipe == nil {
			t.Fatalf("build %d was not offered", i)
		}
		m.environments[m.reply.Recipe.Key] = contract.EnvironmentPreparation{State: contract.EnvironmentBuilding}
	}
	m.checkin()
	production, _ := gpuLock("production build")
	production.Class = "production"
	production.Environment.Files["uv.lock"] = []byte("version = 1\n# production\n")
	variants, err := env.Variants(production, nil)
	if err != nil {
		t.Fatal(err)
	}
	higher := variants[0].Environment.Key
	f.submit(production)
	f.step()
	lower := m.reply.PrepareInstead
	if m.reply.PrepareKey != higher || m.environments[lower].State != contract.EnvironmentBuilding || m.reply.Recipe != nil {
		t.Fatalf("an experiment should give its permit to %q, got key %q instead of %q and recipe %v", higher, m.reply.PrepareKey, lower, m.reply.Recipe)
	}
	delete(m.environments, lower)
	if r := m.checkin(); r.Recipe == nil || r.Recipe.Key != higher {
		t.Fatalf("the freed permit went to %+v", r.Recipe)
	}
}

func TestDiskBlockedProductionDoesNotYieldLowerPreparation(t *testing.T) {
	t.Parallel()
	for _, isolated := range []bool{false, true} {
		name := "job scratch"
		if isolated {
			name = "isolated staging"
		}
		t.Run(name, func(t *testing.T) {
			host := smallGPU
			host.isolatedBuilds, host.sandbox = isolated, []string{"bwrap"}
			f := newFleet(t, host)
			m := f.machine("small-gpu-a")
			m.environments = map[string]contract.EnvironmentPreparation{}
			for i := range 2 { // as many as the machine allows
				experiment, _ := gpuLock("experiment build")
				if i > 0 {
					experiment.Environment.Files["uv.lock"] = []byte("version = 1\n# second\n")
				}
				f.submit(experiment)
				f.until("offer the lower build", func() bool { return m.reply.Recipe != nil })
				m.environments[m.reply.Recipe.Key] = contract.EnvironmentPreparation{State: contract.EnvironmentBuilding}
				m.checkin()
			}
			m.diskFree = 48 * gib
			m.checkin()
			production, _ := gpuLock("needs more disk")
			production.Class = "production"
			// Its scratch needs more room than 48 GiB free leaves above the
			// floor. An isolated build has no fixed size ceiling, so its own
			// staging estimate is small.
			production.Disk = &contract.DiskNeeds{MinScratchBytes: 32 * gib}
			if isolated {
				production.WorkerData = contract.WorkerDataEphemeral
				production.Environment.LockFile = "requirements.txt"
				production.Environment.Files = map[string][]byte{"requirements.txt": []byte("example @ git+https://example.invalid/repository@0123456789abcdef0123456789abcdef01234567\n")}
			} else {
				production.Environment.Files["uv.lock"] = []byte("version = 1\n# production\n")
			}
			f.submit(production)
			f.step()
			if m.reply.PrepareInstead != "" || m.reply.Recipe != nil {
				t.Errorf("disk-blocked job displaced the experiment in the plan: %q", m.reply.PrepareInstead)
			}
			m.diskFree = 96 * gib
			m.checkin()
			f.tick()
			if r := m.checkin(); m.environments[r.PrepareInstead].State != contract.EnvironmentBuilding || r.Recipe != nil {
				t.Fatalf("sufficient headroom did not select a yield for the production build: %q", r.PrepareKey)
			}
			m.diskFree = 48 * gib
			if r := m.checkin(); r.PrepareInstead != "" {
				t.Errorf("check-in sent a yield based on stale disk headroom: %q", r.PrepareKey)
			}
		})
	}
}

func TestPreparationReissuePausesWindowWithFreshProgress(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{"worker restart", "resource wait"} {
		t.Run(reason, func(t *testing.T) {
			f := newFleet(t, smallGPU)
			m := f.machine("small-gpu-a")
			s, key := gpuLock("renewed preparation")
			s.Class, s.StartWindow = "production", "5s"
			j := f.submit(s)
			f.step()
			original := m.reply.PrepareID
			if original == "" {
				t.Fatal("no initial preparation receipt")
			}
			// Keep the job's start window open while advancing past nearly
			// all of the former two-hour preparation cutoff.
			paused, err := f.pause(j.ID, contract.PauseJobRequest{Reason: "fixture pause"})
			if err != nil {
				t.Fatal(err)
			}
			f.clock.Advance((2 * time.Hour) - 6*time.Second)
			if reason == "worker restart" {
				m.restartWorker()
			} else {
				m.environments = map[string]contract.EnvironmentPreparation{key: {State: contract.EnvironmentFailed, PrepareID: original}}
			}
			m.checkin()
			m.environments = nil
			f.restart()
			m.checkin()
			if _, err := f.resume(j.ID, paused.PauseRevision); err != nil {
				t.Fatal(err)
			}
			f.until("offer a new preparation receipt", func() bool {
				return m.reply.PrepareID != "" && m.reply.PrepareID != original
			})
			elapsed := time.Second
			m.environments = map[string]contract.EnvironmentPreparation{key: {
				State: contract.EnvironmentBuilding, PrepareID: m.reply.PrepareID, BuildElapsed: &elapsed,
			}}
			m.checkin()
			for range 14 {
				f.step()
			}
			assertPreparation(t, f.job(j.ID), contract.EnvironmentBuilding)
		})
	}
}

func TestBuildHeartbeatsDoNotRewriteSharingJobs(t *testing.T) {
	t.Parallel()
	f := newFleet(t, smallGPU)
	m := f.machine("small-gpu-a")
	s, key := gpuLock("shared environment")
	s.Class = "production"
	a := f.submit(s)
	s.Name = "second owner"
	b := f.submit(s)
	f.step()
	receipt := m.reply.PrepareID
	if receipt == "" {
		t.Fatal("background preparation was not offered a receipt")
	}
	for i := range 2 {
		elapsed := time.Duration(i+1) * time.Second
		m.environments = map[string]contract.EnvironmentPreparation{key: {
			State: contract.EnvironmentBuilding, PrepareID: receipt, BuildElapsed: &elapsed,
		}}
		f.clock.Advance(time.Second)
		m.checkin()
		f.tick()
		for _, j := range []*contract.Job{&a, &b} {
			got := f.job(j.ID)
			assertPreparation(t, got, contract.EnvironmentBuilding)
			if i == 1 && got.Revision != j.Revision {
				t.Errorf("heartbeat rewrote job %s at revision %d, previously %d", got.ID, got.Revision, j.Revision)
			}
			*j = got
		}
	}
}

func TestSlowPreparationRetainsProductionWindowAcrossRestart(t *testing.T) {
	t.Parallel()
	f := newFleet(t, smallGPU)
	m := f.machine("small-gpu-a")
	s, key := gpuLock("long preparation")
	f.submit(s)
	f.step()
	receipt := m.reply.PrepareID
	if receipt == "" {
		t.Fatal("background preparation was not offered a receipt")
	}
	// A production job joins a still-running build near the former cutoff.
	f.clock.Advance((2 * time.Hour) - 8*time.Second)
	elapsed := time.Second
	m.environments = map[string]contract.EnvironmentPreparation{key: {
		State: contract.EnvironmentBuilding, PrepareID: receipt, BuildElapsed: &elapsed,
	}}
	m.checkin()
	s.Name, s.Class, s.StartWindow = "joined production", "production", "5s"
	j := f.submit(s)
	for i := range 16 {
		if i == 6 {
			assertPreparation(t, f.job(j.ID), contract.EnvironmentBuilding)
			f.restart()
			m.checkin()
		}
		f.step()
	}
	assertPreparation(t, f.job(j.ID), contract.EnvironmentBuilding)
	m.environments = nil
	if again := m.checkin(); again.PrepareID != receipt {
		t.Fatalf("offer changed receipt after two hours: %q, want %q", again.PrepareID, receipt)
	}
}

func TestSilentMachineSpendsStartWindowDuringBuild(t *testing.T) {
	t.Parallel()
	f := newFleet(t, smallGPU)
	m := f.machine("small-gpu-a")
	s, key := gpuLock("active build")
	s.Class, s.StartWindow = "production", "5s"
	j := f.submit(s)
	f.step()
	receipt := m.reply.PrepareID
	if receipt == "" {
		t.Fatal("background preparation was not offered a receipt")
	}
	for elapsed := time.Duration(0); elapsed < 10*time.Second; elapsed += time.Second {
		m.environments = map[string]contract.EnvironmentPreparation{key: {
			State: contract.EnvironmentBuilding, PrepareID: receipt, BuildElapsed: &elapsed,
		}}
		m.checkin()
		f.step()
	}
	assertPreparation(t, f.job(j.ID), contract.EnvironmentBuilding)
	for range 10 {
		f.clock.Advance(time.Minute)
		f.tick()
	}
	if got := f.job(j.ID); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
		t.Fatalf("a build on a silent machine paused the window: %s %s", got.State, got.DiagnosticCode)
	}
}

func TestPreparationFailureSpendsOneRetry(t *testing.T) {
	t.Parallel()
	f := newFleet(t, smallGPU)
	m := f.machine("small-gpu-a")
	s, key := gpuLock("build failed")
	s.Class = "production"
	j := f.submit(s)
	f.step()
	receipt := m.reply.PrepareID
	if receipt == "" {
		t.Fatal("background preparation was not offered a receipt")
	}
	retry := f.clock.Now().Add(time.Minute)
	m.environments = map[string]contract.EnvironmentPreparation{key: {
		State: contract.EnvironmentFailed, PrepareID: receipt, RetryAt: &retry,
		Cause: &contract.Cause{Code: contract.CauseEnvironmentBuildFailed, Class: "host", Operation: "environment"},
	}}
	// The queue charges a reported failure in its next planning pass.
	for range 2 {
		m.checkin()
		f.tick()
	}
	if got := f.job(j.ID); got.State != contract.StateQueued || got.InfrastructureRetries != 1 || got.Attempt != 0 {
		t.Fatalf("expected one infrastructure retry from the receipt: state=%s retries=%d attempts=%d",
			got.State, got.InfrastructureRetries, got.Attempt)
	}
}

func TestUnavailableIsolatedBuildReplansOrdinaryPreparation(t *testing.T) {
	t.Parallel()
	host := cpuBox
	host.isolatedBuilds, host.sandbox = true, []string{"bwrap"}
	f := newFleet(t, host)
	m := f.machine("cpu-a")
	s := command("source build")
	s.WorkerData = contract.WorkerDataEphemeral
	s.Environment = contract.Environment{Backend: "uv", Python: "3.12", LockFile: "requirements.txt",
		Files: map[string][]byte{"requirements.txt": []byte("fixture @ git+https://example.invalid/repository@0123456789abcdef0123456789abcdef01234567\n")}}
	j := f.submit(s)
	f.until("offer isolated preparation", func() bool { return m.reply.Recipe != nil && m.reply.Recipe.IsolatedImage() })
	key, receipt := m.reply.PrepareKey, m.reply.PrepareID
	if receipt == "" {
		t.Fatal("isolated build did not get a receipt")
	}
	// A worker that loses build isolation withdraws the capability and
	// settles that receipt without a job cause in the same check-in.
	m.k.isolatedBuilds, m.sentInv = false, false
	m.environments = map[string]contract.EnvironmentPreparation{key: {
		State: contract.EnvironmentFailed, PrepareID: receipt, Detail: "isolated build sandbox unavailable",
	}}
	m.checkin()
	f.until("grant ordinary preparation on the same worker", func() bool { return m.runs(j.ID) })
	l := m.attempt(j.ID).launch
	if l.Variant.Environment == nil || l.Variant.Environment.IsolatedImage() || l.CacheOnly {
		t.Fatalf("expected an ordinary environment at grant: %+v", l)
	}
	if got := f.job(j.ID); got.InfrastructureRetries != 0 || got.Losses != 0 || got.ExecutionCause != nil {
		t.Fatalf("worker capability loss charged the job: %+v", got)
	}
}

func TestExtensionPrewarmsEveryNamedSourceImageBeforeGrant(t *testing.T) {
	t.Parallel()
	host := cpuBox
	host.isolatedBuilds, host.sandbox = true, []string{"bwrap"}
	f := newFleet(t, host)
	m := f.machine("cpu-a")
	ext := contract.Extension{Files: map[string][]byte{
		"extension.yaml": []byte(`
name: source-fixture
version: "1"
purpose: test preparation of both environments
variants:
  - target: {os: linux, arch: amd64, platform: cpu}
    environments:
      main: {lock_file: main/requirements.txt, python: "3.12"}
      side: {lock_file: side/requirements.txt, python: "3.12"}
    execution:
      main: {command: [true-command], environment: main}
      sidecars:
        - {name: companion, command: [side-command], environment: side}
`),
		"main/requirements.txt": []byte("example @ git+https://example.invalid/repository@0123456789abcdef0123456789abcdef01234567\n"),
		"side/requirements.txt": []byte("companion @ https://example.invalid/companion.tar.gz#sha256=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\n"),
	}}
	registered, err := env.Register(ext)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.c.Call(f.ctx, http.MethodPost, "/api/extensions", ext, nil); err != nil {
		t.Fatal(err)
	}
	s := contract.Spec{Name: "named source environments", Project: "example", Class: "production", Extension: "source-fixture@1", WorkerData: contract.WorkerDataEphemeral}
	j := f.submit(s)
	for _, step := range []struct{ lock, prepared string }{
		{"example @ git+", "builds on first use"},
		{"companion @ https:", "ready"},
	} {
		f.until("offer the next isolated recipe", func() bool { return m.reply.Recipe != nil })
		assertPreparation(t, f.job(j.ID), contract.EnvironmentPending)
		recipe := m.reply.Recipe
		if !recipe.IsolatedImage() || !strings.HasPrefix(string(recipe.Files["requirements.txt"]), step.lock) {
			t.Fatalf("offered the wrong named image for %q: %+v", step.lock, recipe)
		}
		m.ready = append(m.ready, recipe.Key)
		m.checkin()
		var report env.PortabilityReport
		if err := f.c.Call(f.ctx, http.MethodPost, "/api/portability", map[string]any{"spec": s, "coverage": true}, &report); err != nil {
			t.Fatal(err)
		}
		h := report.Targets[0].Hosts[0]
		if len(h.Builds) != 2 || h.Prepared != step.prepared {
			t.Fatalf("wrong preparation advice after %s: %+v", step.lock, h)
		}
		f.tick()
	}
	f.until("grant only after both images are ready", func() bool { return m.runs(j.ID) })
	launch := m.attempt(j.ID).launch
	if !launch.CacheOnly || !launch.Variant.UsesIsolatedImages() || len(launch.Variant.SidecarEnvironments) != 1 {
		t.Fatalf("launch did not use the ready image set: %+v", launch.Variant)
	}
	if err := m.exit(j.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	if got := f.job(j.ID); got.State != contract.StateSucceeded {
		t.Fatalf("expected the production job to finish before checking registration protection: %s", got.State)
	}
	f.restart()
	needed := m.checkin().Needed
	for name, recipe := range registered.Variants[0].Environments {
		if needed[recipe.Key] != "production" || needed[contract.RegisteredImageProtection(recipe.Key)] != "production" {
			t.Errorf("registered environment %s lost production trim protection", name)
		}
	}
}

func TestExtensionTrimProtectsLatestAndDemandedProductionVersions(t *testing.T) {
	t.Parallel()
	host := cpuBox
	host.isolatedBuilds, host.sandbox = true, []string{"bwrap"}
	f := newFleet(t, host)
	m := f.machine("cpu-a")
	const name = "versioned-source"
	var versions []contract.Extension
	for _, i := range []int{1, 2, 3, 4, 9, 6} {
		x := contract.Extension{Files: map[string][]byte{
			"extension.yaml": fmt.Appendf(nil, `
name: %s
version: %q
purpose: verify versioned environment protection
variants:
  - target: {os: linux, arch: amd64, platform: cpu}
    environments:
      main: {lock_file: requirements.txt, python: "3.12"}
    execution:
      main: {command: [true-command], environment: main}
`, name, fmt.Sprint(i)),
			"requirements.txt": fmt.Appendf(nil, "example @ git+https://example.invalid/repository@%040x\n", i),
		}}
		registered, err := env.Register(x)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.c.Call(f.ctx, http.MethodPost, "/api/extensions", x, nil); err != nil {
			t.Fatal(err)
		}
		versions = append(versions, registered)
	}
	s := contract.Spec{Name: "old production", Project: "fixture", Class: "production", Extension: name + "@2", WorkerData: contract.WorkerDataEphemeral}
	j := f.submit(s)
	f.until("offer the older image", func() bool { return m.reply.Recipe != nil })
	m.ready = []string{m.reply.Recipe.Key}
	m.checkin()
	f.until("run the older production version", func() bool { return m.runs(j.ID) })
	assertProtection := func(protected ...int) {
		t.Helper()
		needed := m.checkin().Needed
		for i, x := range versions {
			want := slices.Contains(protected, i+1)
			key := x.Variants[0].Environments["main"].Key
			_, ordinary := needed[key]
			_, image := needed[contract.RegisteredImageProtection(key)]
			if ordinary != want || image != want {
				t.Errorf("version %s protection: ordinary=%t, image=%t, want %t", x.Version, ordinary, image, want)
			}
		}
	}
	assertProtection(2, 6)
	if err := m.exit(j.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.restart()
	assertProtection(6)
	s.Name, s.Extension = "queued older version", name+"@4"
	f.submit(s)
	assertProtection(4, 6)

	dir := t.TempDir()
	cache := new(versionedImageCache)
	for _, x := range versions {
		key := x.Variants[0].Environments["main"].Key
		*cache = append(*cache, contract.CacheEntry{
			Key: x.Digest, ProtectionKey: contract.RegisteredImageProtection(key), Volume: dir,
		})
	}
	sweep := files.NewSweeper(0)
	sweep.Register(cache)
	sweep.SetNeeded(m.checkin().Needed)
	if err := sweep.Trim(f.ctx, dir, true); err != nil {
		t.Fatal(err)
	}
	retained := []string{}
	for _, entry := range cache.Entries() {
		retained = append(retained, entry.Key)
	}
	if !slices.Equal(retained, []string{versions[3].Digest, versions[5].Digest}) {
		t.Fatalf("trim retained %v, want the queued and selected images", retained)
	}
}

type versionedImageCache []contract.CacheEntry

func (c *versionedImageCache) Entries() []contract.CacheEntry { return slices.Clone(*c) }

func (c *versionedImageCache) Remove(_ context.Context, key string) error {
	*c = slices.DeleteFunc(*c, func(e contract.CacheEntry) bool { return e.Key == key })
	return nil
}

// A card check that never returned kept its card and memory for good, and the
// next production job waited behind it. It gives way once that job needs the
// room. A check that still works, or that nobody waits for, is left alone.
func TestHungCheckGivesWayToWaitingWork(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		cards int
		stuck bool // in its driver, where no signal reaches it
		back  bool // it worked again before the order to end it arrived
	}{{name: "only card", cards: 1}, {name: "two cards", cards: 2}, {name: "two cards, stuck", cards: 2, stuck: true}, {name: "works again", cards: 1, back: true}} {
		t.Run(tc.name, func(t *testing.T) {
			host := twoGPU
			host.devices = host.devices[:tc.cards]
			host.isolatedBuilds, host.sandbox = true, []string{"bwrap"}
			f := newFleet(t, host)
			f.planner = "pour"
			f.restart()
			m := f.machine("two-gpu-a")
			ext := contract.Extension{Files: map[string][]byte{
				"extension.yaml": []byte(`
name: checked
version: "1"
purpose: check a card before production starts
variants:
  - target: {os: linux, arch: amd64, platform: cuda}
    environments:
      main: {lock_file: requirements.txt, python: "3.12"}
    execution:
      main: {command: [true-command], environment: main}
`),
				"requirements.txt": []byte("example @ git+https://example.invalid/repository@0123456789abcdef0123456789abcdef01234567\n"),
			}}
			if err := f.c.Call(f.ctx, http.MethodPost, "/api/extensions", ext, nil); err != nil {
				t.Fatal(err)
			}
			end := func(id string, code int) {
				t.Helper()
				if err := m.exit(id, code, nil); err != nil {
					t.Fatal(err)
				}
				m.checkin()
			}
			s := contract.Spec{Name: "checked", Project: "fixture", Class: "production", Extension: "checked@1", StartWindow: "20s", ExclusiveDevice: true}
			past := f.submit(s) // its command took a minute, which says nothing about a check
			f.until("offer the image", func() bool { return m.reply.Recipe != nil })
			m.ready = []string{m.reply.Recipe.Key}
			f.until("run it once", m.runsAny(past.ID))
			end(past.ID, 0)

			m.checks = true
			first := f.submit(s)
			f.until("grant the job", func() bool { return m.attempt(first.ID) != nil })
			a := m.attempt(first.ID)
			plain := gpu("next", 20)
			plain.Class, plain.ExclusiveDevice = "production", true
			var other contract.Job
			if tc.cards == 2 {
				other = f.submit(plain)
				f.until("fill the other card", m.runsAny(other.ID))
			}
			hang := func(a *held, most int) int {
				t.Helper()
				for i := 0; ; i++ {
					if a.stop != nil || i == most {
						return i
					}
					f.clock.Advance(time.Minute)
					a.quiet += time.Minute
					m.checkin()
					f.tick()
					m.checkin()
				}
			}
			if hang(a, 120); a.stop != nil {
				t.Fatalf("ended for nobody: %+v", a.stop)
			}
			got := f.job(first.ID)
			if want := "setting up checked on " + a.launch.Devices[0] + " for 2h0m"; !strings.HasPrefix(got.Reason, want) || !strings.HasSuffix(got.Reason, ", silent for 2h0m0s") {
				t.Fatalf("status says %q, want %q", got.Reason, want)
			}
			if got.Stall != nil {
				t.Fatalf("a check is judged by how long commands run: %s", got.Stall)
			}
			a.quiet = 0
			m.checkin()
			next := f.submit(plain)
			for range 300 { // slow, but it goes on
				a.quiet = 30 * time.Second
				f.step()
			}
			if a.stop != nil {
				t.Fatal("a check that still worked was ended")
			}
			if hang(a, 30*24*60); a.stop == nil {
				t.Fatal("the next job still waits after a month")
			}
			if a.stop.Cause != contract.StopSetup || a.stop.Save {
				t.Fatalf("stopped with %+v", a.stop)
			}
			if tc.back { // the order found it at work, so the worker let it be
				a.stop, a.quiet = nil, time.Second
				m.checkin()
				a.stop = nil
				f.step()
				if got := f.job(first.ID); got.State != contract.StateRunning || got.Attempt != 1 || a.stop != nil {
					t.Fatalf("after working again: %s, attempt %d, stop %+v", got.State, got.Attempt, a.stop)
				}
				return
			}
			if tc.stuck {
				a.localStop = contract.StopSetup
				f.wait(3 * time.Minute)
			} else {
				end(first.ID, 1)
				f.until("the next job has the card", m.runsAny(next.ID))
				if got := f.job(first.ID); got.State != contract.StateQueued || got.Hold == nil {
					t.Fatalf("the ended job is %s: %+v", got.State, got.Hold)
				}
				end(next.ID, 0)
			}
			if tc.cards == 1 {
				return
			}
			end(other.ID, 0)
			again := func() bool { b := m.attempt(first.ID); return b != nil && b.ref != a.ref }
			for range 60 {
				if tc.stuck && !again() && m.runs(next.ID) {
					end(next.ID, 0)
				}
				f.step()
			}
			if !again() {
				t.Fatalf("no second try: %+v", f.job(first.ID).Hold)
			}
			if b := m.attempt(first.ID); b.launch.Devices[0] == a.launch.Devices[0] {
				t.Fatalf("it went back to %v", b.launch.Devices)
			}
		})
	}
}

// A check that only takes long looks hung. Quick checks of other work once cut
// its patience to half a minute, and being ended three times left its job for
// an operator. Now it gives way once, and its next try on that card finishes.
func TestSlowCheckGivesWayOnce(t *testing.T) {
	t.Parallel()
	host := smallGPU
	host.isolatedBuilds, host.sandbox = true, []string{"bwrap"}
	f := newFleet(t, host)
	f.planner = "pour"
	f.restart()
	m := f.machine("small-gpu-a")
	m.checks = true
	ext := contract.Extension{Files: map[string][]byte{
		"extension.yaml": []byte(`
name: checked
version: "1"
purpose: check a card before production starts
variants:
  - target: {os: linux, arch: amd64, platform: cuda}
    environments:
      main: {lock_file: requirements.txt, python: "3.12"}
    execution:
      main: {command: [true-command], environment: main}
`),
		"requirements.txt": []byte("example @ git+https://example.invalid/repository@0123456789abcdef0123456789abcdef01234567\n"),
	}}
	if err := f.c.Call(f.ctx, http.MethodPost, "/api/extensions", ext, nil); err != nil {
		t.Fatal(err)
	}
	spec := contract.Spec{Name: "checked", Project: "fixture", Class: "production", Extension: "checked@1", ExclusiveDevice: true}
	for i := range 10 {
		quick := spec
		quick.Name, quick.Args = "quick", []string{strconv.Itoa(i)}
		job := f.submit(quick)
		if i == 0 {
			f.until("offer the image", func() bool { return m.reply.Recipe != nil })
			m.ready = []string{m.reply.Recipe.Key}
		}
		f.until("grant it", func() bool { return m.attempt(job.ID) != nil })
		f.clock.Advance(5 * time.Second)
		a, now := m.attempt(job.ID), f.clock.Now()
		a.phase, a.began, a.setup = contract.PhaseRunning, &now, 5*time.Second
		m.checkin()
		if err := m.exit(job.ID, 0, nil); err != nil {
			t.Fatal(err)
		}
		m.checkin()
	}
	slow := f.submit(spec)
	f.until("grant the job", func() bool { return m.attempt(slow.ID) != nil })
	plain := gpu("next", 12)
	plain.Class, plain.ExclusiveDevice = "production", true
	next := f.submit(plain)
	silent := func(a *held, most time.Duration) time.Duration {
		for a.stop == nil && a.quiet < most {
			f.clock.Advance(10 * time.Second)
			a.quiet += 10 * time.Second
			m.checkin()
			f.tick()
			m.checkin()
		}
		return a.quiet
	}
	a := m.attempt(slow.ID)
	if after := silent(a, 2*time.Hour); a.stop == nil || after < 2*time.Minute {
		t.Fatalf("its first try was given %v: %+v", after, a.stop)
	}
	if err := m.exit(slow.ID, 1, nil); err != nil {
		t.Fatal(err)
	}
	m.checkin()
	f.until("the next job has the card", m.runsAny(next.ID))
	f.wait(2 * time.Hour) // while others have the card
	if err := m.exit(next.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	m.checkin()
	f.until("try again", func() bool { b := m.attempt(slow.ID); return b != nil && b.ref != a.ref })
	f.submit(plain)
	if b := m.attempt(slow.ID); silent(b, 2*time.Hour) < 2*time.Hour {
		t.Fatalf("its second try was ended: %+v", b.stop)
	}
}
