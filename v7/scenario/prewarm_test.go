package scenario

import (
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/runtime"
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
	m.publicWheelViews = true
	holder := sized(gpu("holder", 16), 2)
	holder.ExclusiveDevice = true
	occupied := f.submit(holder)
	f.until("holder occupies the card", m.runsAny(occupied.ID))

	s, _ := gpuLock("first piece")
	s.WorkerData = contract.WorkerDataEphemeral
	s.Environment = contract.Environment{Backend: "uv", Python: "3.12", LockFile: "requirements.txt",
		Files: map[string][]byte{"requirements.txt": []byte("packaging==25.0\n")}}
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
	m.environments = map[string]contract.EnvironmentPreparation{key: {State: contract.EnvironmentBuilding, Progress: 1}}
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

func TestGPUPrewarmProgressKeepsGateAndStaleHeartbeatReleasesIt(t *testing.T) {
	f := newFleet(t, smallGPU)
	m := f.machine("small-gpu-a")
	s, key := gpuLock("slow environment")
	s.Class, s.ExclusiveDevice = "production", true
	m.environments = map[string]contract.EnvironmentPreparation{key: {State: contract.EnvironmentBuilding, Progress: 1}}
	f.step()
	cold := f.submit(s)
	f.step()
	if j := f.job(cold.ID); j.Attempt != 0 || j.AssignedAt != nil {
		t.Fatalf("cold recipe had a grant before build: %+v", j)
	}
	quick := f.submit(gpu("independent GPU work", 8))
	f.until("lower-ranked GPU work runs during the build", m.runsAny(quick.ID))
	if err := m.exit(quick.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.tick()
	f.clock.Advance(contract.EnvironmentProgressWindow - time.Minute)
	m.environments[key] = contract.EnvironmentPreparation{State: contract.EnvironmentBuilding, Progress: 2}
	m.checkin()
	f.tick()
	f.clock.Advance(2 * time.Minute)
	m.checkin()
	f.tick()
	assertPreparation(t, f.job(cold.ID), contract.EnvironmentBuilding)

	f.clock.Advance(contract.EnvironmentProgressWindow - time.Minute)
	m.checkin() // healthy worker, same build progress
	f.tick()
	f.until("a stalled prewarm releases the job for foreground preparation", m.runsAny(cold.ID))
	if a := m.attempt(cold.ID); a.launch.CacheOnly || m.reply.Recipe != nil {
		t.Fatalf("expected foreground preparation without restarting the stalled prewarm: %+v", a.launch)
	}
}

func assertPreparation(t *testing.T, j contract.Job, state string) {
	t.Helper()
	if j.State != contract.StateQueued || j.Attempt != 0 || j.AssignedAt != nil || j.EnvironmentPreparation == nil || j.EnvironmentPreparation.State != state {
		t.Fatalf("expected queued job with environment %s and no grant; state=%s attempt=%d environment=%+v hold=%+v",
			state, j.State, j.Attempt, j.EnvironmentPreparation, j.Hold)
	}
}

func TestPublicPreparationFallsBackWithoutRequeueingBuild(t *testing.T) {
	f := newFleet(t, smallGPU)
	m := f.machine("small-gpu-a")
	m.publicWheelViews = true
	s, _ := gpuLock("attempt-local fallback")
	s.WorkerData = contract.WorkerDataEphemeral
	s.Environment = contract.Environment{Backend: "uv", Python: "3.12", LockFile: "requirements.txt",
		Files: map[string][]byte{"requirements.txt": []byte("package @ file:///local/package.whl")}}
	variants, err := env.Variants(s, nil)
	if err != nil {
		t.Fatal(err)
	}
	m.environments = map[string]contract.EnvironmentPreparation{
		variants[0].Environment.Key: {State: contract.EnvironmentAttemptLocal},
	}
	f.step()
	j := f.submit(s)
	f.until("preparation rejection starts attempt-local build", m.runsAny(j.ID))
	if a := m.attempt(j.ID); a.launch.RetainEnvironment || a.launch.CacheOnly || m.reply.PrepareKey != "" {
		t.Fatalf("fallback kept requesting public preparation: %+v", a.launch)
	}
}

func TestEphemeralGPUGrantAfterIncompatibleWheelPrewarm(t *testing.T) {
	if goruntime.GOOS != "darwin" && goruntime.GOOS != "linux" {
		t.Skip("public preparation needs macOS or Linux, and the fixture targets Windows")
	}
	if _, err := exec.LookPath("uv"); err != nil {
		t.Skip("uv is not installed")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is not installed")
	}
	python, err := exec.CommandContext(t.Context(), "python3", "-c", "import platform; print(platform.python_version())").Output()
	if err != nil {
		t.Fatal(err)
	}
	const source = "https://files.pythonhosted.org/packages/fixture-1.0-py3-none-win_amd64.whl"

	f := newFleet(t, smallGPU)
	m := f.machine("small-gpu-a")
	m.publicWheelViews = true
	holder := sized(gpu("holder", 16), 2)
	holder.ExclusiveDevice = true
	occupied := f.submit(holder)
	f.until("holder occupies the card", m.runsAny(occupied.ID))

	s, _ := gpuLock("incompatible wheel")
	s.WorkerData = contract.WorkerDataEphemeral
	s.Environment = contract.Environment{Backend: "uv", Python: strings.TrimSpace(string(python)), LockFile: "uv.lock",
		Files: map[string][]byte{
			"pyproject.toml": []byte(fmt.Sprintf("[project]\nname='job'\nversion='1.0'\nrequires-python='>=3.8'\ndependencies=['fixture @ %s']\n", source)),
			"uv.lock": []byte(fmt.Sprintf(`version = 1
revision = 1
requires-python = ">=3.8"

[[package]]
name = "fixture"
version = "1.0"
source = {url = %q}
wheels = [{url = %q, hash = "sha256:%s"}]

[[package]]
name = "job"
version = "1.0"
source = {virtual = "."}
dependencies = [{name = "fixture"}]
`, source, source, strings.Repeat("a", 64))),
		}}
	j := f.submit(s)
	f.until("worker gets the prewarm recipe", func() bool { return m.reply.Recipe != nil })
	recipe := *m.reply.Recipe
	m.environments = map[string]contract.EnvironmentPreparation{recipe.Key: {State: contract.EnvironmentBuilding, Progress: 1}}
	f.step()
	if err := m.exit(occupied.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.step()
	assertPreparation(t, f.job(j.ID), contract.EnvironmentBuilding)

	root := t.TempDir()
	runner := runtime.New(runtime.Config{StateRoot: filepath.Join(root, "state")})
	cache := env.New(filepath.Join(root, "cache"), nil, runner, contract.SystemClock{})
	_, err = cache.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe, BackgroundRAM: 1 << 30})
	if !errors.Is(err, contract.ErrPublicEnvironmentBuild) || !strings.Contains(err.Error(), "uv could not install the wheel plan") {
		t.Fatalf("Windows-only wheel should fail during uv sync: %v", err)
	}

	retry := f.clock.Now().Add(time.Minute)
	m.environments[recipe.Key] = contract.EnvironmentPreparation{State: contract.EnvironmentFailed, RetryAt: &retry}
	f.step()
	f.step()
	a := m.attempt(j.ID)
	if a == nil {
		t.Fatalf("failed prewarm withheld the grant: %+v", f.job(j.ID).Hold)
	}
	if a.launch.RetainEnvironment || a.launch.CacheOnly || m.reply.PrepareKey != "" {
		t.Fatalf("grant should prepare inside the attempt after the failed prewarm: %+v", a.launch)
	}
}
