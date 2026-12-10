package scenario

import (
	"net/http"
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
	m.publicEnvironments, m.publicDirectWheels = true, true
	holder := sized(gpu("holder", 16), 2)
	holder.ExclusiveDevice = true
	occupied := f.submit(holder)
	f.until("holder occupies the card", m.runsAny(occupied.ID))

	s, _ := gpuLock("first piece")
	s.WorkerData = contract.WorkerDataEphemeral
	s.Environment = contract.Environment{Backend: "uv", Python: "3.12", LockFile: "requirements.txt",
		Files: map[string][]byte{"requirements.txt": []byte("packaging==25.0 --hash=sha256:29572ef2b1f17581046b3a2227d5c611fb25ec70ca1ba8554b24b0e69331a484\n")}}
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
	cold := f.submit(s)
	f.step()
	if j := f.job(cold.ID); j.Attempt != 0 || j.AssignedAt != nil {
		t.Fatalf("cold recipe had a grant before build: %+v", j)
	}
	m.environments = map[string]contract.EnvironmentPreparation{key: {State: contract.EnvironmentBuilding}}
	quick := f.submit(gpu("independent GPU work", 8))
	f.until("lower-ranked GPU work runs during the build", m.runsAny(quick.ID))
	if err := m.exit(quick.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.tick()
	f.clock.Advance(31 * time.Minute)
	m.checkin()
	f.tick()
	assertPreparation(t, f.job(cold.ID), contract.EnvironmentBuilding)
	m.ready, m.environments = []string{key}, nil
	m.checkin()
	f.tick()
	f.until("cold job gets its first grant when ready", m.runsAny(cold.ID))
}

func TestDirectWheelPrewarmRequiresWorkerSupport(t *testing.T) {
	f := newFleet(t, smallGPU)
	m := f.machine("small-gpu-a")
	m.publicEnvironments = true
	s, _ := gpuLock("direct wheel")
	s.WorkerData = contract.WorkerDataEphemeral
	s.Environment = contract.Environment{Backend: "uv", Python: "3.12", LockFile: "requirements.txt",
		Files: map[string][]byte{"requirements.txt": []byte(
			"packaging @ https://files.pythonhosted.org/packaging-25.0-py3-none-any.whl#sha256=29572ef2b1f17581046b3a2227d5c611fb25ec70ca1ba8554b24b0e69331a484\n")}}
	old := f.submit(s)
	f.until("older worker starts the job attempt-locally", m.runsAny(old.ID))
	if a := m.attempt(old.ID); a.launch.RetainEnvironment || a.launch.CacheOnly || m.reply.PrepareKey != "" {
		t.Fatalf("older worker got a public preparation or launch: %+v", a.launch)
	}
	if err := m.exit(old.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	m.publicEnvironments, m.publicDirectWheels = false, true
	m.checkin()
	s.Name = "direct wheel flag only"
	partial := f.submit(s)
	f.until("worker without public environment support starts the job attempt-locally", m.runsAny(partial.ID))
	if a := m.attempt(partial.ID); a.launch.RetainEnvironment || a.launch.CacheOnly || m.reply.PrepareKey != "" {
		t.Fatalf("direct wheel flag alone admitted a public preparation or launch: %+v", a.launch)
	}
	if err := m.exit(partial.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	m.publicEnvironments = true
	m.checkin()
	s.Name = "repeat direct wheel"
	job := f.submit(s)
	f.until("updated worker gets a preparation", func() bool { return m.reply.Recipe != nil })
	if recipe := m.reply.Recipe; recipe.PublicPackages || !recipe.PublicDirectWheels {
		t.Fatalf("direct wheels require worker support, got %+v", recipe)
	}
	if j := f.job(job.ID); j.Attempt != 0 || j.AssignedAt != nil {
		t.Fatalf("job launched before the verified cache was ready: %+v", j)
	}
	m.ready = []string{m.reply.PrepareKey}
	f.until("updated worker starts the job from its verified cache", m.runsAny(job.ID))
	if a := m.attempt(job.ID); !a.launch.RetainEnvironment || !a.launch.CacheOnly {
		t.Fatalf("updated worker launched without the cache: %+v", a.launch)
	}
}

func assertPreparation(t *testing.T, j contract.Job, state string) {
	t.Helper()
	if j.State != contract.StateQueued || j.Attempt != 0 || j.AssignedAt != nil || j.EnvironmentPreparation == nil || j.EnvironmentPreparation.State != state {
		t.Fatalf("expected queued job with environment %s and no grant; state=%s attempt=%d environment=%+v hold=%+v",
			state, j.State, j.Attempt, j.EnvironmentPreparation, j.Hold)
	}
}

func TestPublicPrewarmFailureGrantsAttemptLocalBuild(t *testing.T) {
	gpuHost := smallGPU
	gpuHost.sandbox = []string{"bwrap"}
	f := newFleet(t, gpuHost)
	m := f.machine("small-gpu-a")
	m.publicEnvironments, m.publicDirectWheels = true, true
	s, _ := gpuLock("wheel-only build failure")
	s.WorkerData = contract.WorkerDataEphemeral
	s.Environment = contract.Environment{Backend: "uv", Python: "3.12", LockFile: "requirements.txt",
		Files: map[string][]byte{"requirements.txt": []byte("package==1.0 --hash=sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef\n")}}
	m.checkin() // publish the worker's public cache capability before planning
	j := f.submit(s)
	f.until("queue requests wheel-only preparation", func() bool { return m.reply.Recipe != nil })
	m.environments = map[string]contract.EnvironmentPreparation{m.reply.Recipe.Key: {State: "attempt_local"}}
	f.until("starts an attempt after wheel-only preparation failed", m.runsAny(j.ID))
	if l := m.attempt(j.ID).launch; l.RetainEnvironment || l.CacheOnly {
		t.Fatalf("failed public build must run privately: %+v", l)
	}
}
