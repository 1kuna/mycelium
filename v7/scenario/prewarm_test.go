package scenario

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

func gpuLock(name string) (contract.Spec, string) {
	s, key := locked(name)
	s.Needs = gpu(name, 6).Needs
	s.Needs.HostMemoryGB = 2
	return s, key
}

func TestGPUEnvironmentReadyWhileJobWaits(t *testing.T) {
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
	if r := m.reply; r.PrepareKey != key || r.Recipe != nil {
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
	quick := f.submit(gpu("independent GPU work", 8))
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

func TestPendingPreparationDoesNotPauseProductionWindow(t *testing.T) {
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
	if got := f.job(a.ID); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
		t.Fatalf("pending build paused the production window: %s %s", got.State, got.DiagnosticCode)
	}
	if got := f.job(b.ID); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
		t.Fatalf("absolute start_by did not expire: %s %s", got.State, got.DiagnosticCode)
	}
}

func TestProductionPreparationTakesLowerClassSlot(t *testing.T) {
	f := newFleet(t, smallGPU)
	m := f.machine("small-gpu-a")
	experiment, lower := gpuLock("experiment build")
	f.submit(experiment)
	f.step()
	m.environments = map[string]contract.EnvironmentPreparation{lower: {State: contract.EnvironmentBuilding}}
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
	if m.reply.PrepareKey != higher {
		t.Fatalf("worker should yield %q to build %q, got %q", lower, higher, m.reply.PrepareKey)
	}
}

func TestProductionWindowPausesForFreshBuildOnly(t *testing.T) {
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
	f.clock.Advance(4 * time.Hour)
	f.tick()
	if got := f.job(j.ID); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
		t.Fatalf("stale build evidence paused the window: %s %s", got.State, got.DiagnosticCode)
	}
}

func TestPreparationTimeoutSpendsOneRetry(t *testing.T) {
	f := newFleet(t, smallGPU)
	m := f.machine("small-gpu-a")
	s, key := gpuLock("build timed out")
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
	m.checkin()
	m.checkin()
	if got := f.job(j.ID); got.State != contract.StateQueued || got.InfrastructureRetries != 1 || got.Attempt != 0 {
		t.Fatalf("expected one infrastructure retry from the receipt: state=%s retries=%d attempts=%d",
			got.State, got.InfrastructureRetries, got.Attempt)
	}
}

func TestExtensionPrewarmsEveryNamedSourceImageBeforeGrant(t *testing.T) {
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
	var registered contract.Extension
	if err := f.c.Call(f.ctx, http.MethodPost, "/api/extensions", ext, &registered); err != nil {
		t.Fatal(err)
	}
	s := contract.Spec{Name: "named source environments", Project: "example", Extension: "source-fixture@1", WorkerData: contract.WorkerDataEphemeral}
	j := f.submit(s)
	for _, lock := range []string{"example @ git+", "companion @ https:"} {
		f.until("offer the next isolated recipe", func() bool { return m.reply.Recipe != nil })
		assertPreparation(t, f.job(j.ID), contract.EnvironmentPending)
		recipe := m.reply.Recipe
		if !recipe.IsolatedImage() || !strings.HasPrefix(string(recipe.Files["requirements.txt"]), lock) {
			t.Fatalf("offered the wrong named image for %q: %+v", lock, recipe)
		}
		m.ready = append(m.ready, recipe.Key)
		m.checkin()
		f.tick()
	}
	f.until("grant only after both images are ready", func() bool { return m.runs(j.ID) })
	launch := m.attempt(j.ID).launch
	if !launch.CacheOnly || !launch.Variant.UsesIsolatedImages() || len(launch.Variant.SidecarEnvironments) != 1 {
		t.Fatalf("launch did not use the ready image set: %+v", launch.Variant)
	}
}
