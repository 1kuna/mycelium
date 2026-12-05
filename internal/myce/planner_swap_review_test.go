package myce

import (
	"testing"
	"time"
)

func TestReviewProductionStopsStartedLowerTierPreparation(t *testing.T) {
	q, _ := fixture(t)
	m := sharedUnifiedMachine()
	m.EnvironmentBuilder = true
	m.CapabilityProfile.LogicalCPUs = 1
	r := binaryRecipe(t, "cpu")
	if err := q.ConfigureEnvironments(EnvironmentCatalog{Environments: map[string]map[string]EnvironmentRecipe{"cold": {"cpu": r}}}); err != nil {
		t.Fatal(err)
	}
	low := cpuSpec(1, 1)
	low.Environment.Name = "cold"
	waiting := submit(t, q, low)
	before := machineCheck(t, q, m)
	if len(before.EnvironmentPlan) != 1 || before.EnvironmentPlan[0].Launch.Demand != waiting.ID {
		t.Fatal("fixture did not offer lower-tier preparation")
	}
	build := before.EnvironmentPlan[0]
	if err := q.AuthorizeLaunch(*build.Launch); err != nil {
		t.Fatal(err)
	}
	production := cpuSpec(1, 1)
	production.Priority, production.Class = "production", "production"
	demand := submit(t, q, production)
	after := machineCheck(t, q, m)
	if after.PreparationStopAt == nil || assignedJob(after) != nil {
		t.Fatalf("production must request the preparation to stop and wait for release: stop=%v offered=%t", after.PreparationStopAt, assignedJob(after) != nil)
	}
	m.EnvironmentReports = []EnvironmentReport{{Key: build.Key, Attempt: "older-launch", State: "paused"}}
	if got := assignedJob(machineCheck(t, q, m)); got != nil {
		t.Fatalf("another launch's report released the build's core: %+v", got)
	}
	m.EnvironmentReports[0].Attempt = build.Launch.Attempt
	if got := assignedJob(machineCheck(t, q, m)); got == nil || got.ID != demand.ID {
		t.Fatalf("exact release should offer production, got %+v", got)
	}
}

func TestReviewScalarWorkerReceivesOneOffer(t *testing.T) {
	q, clock := fixture(t)
	m := cpuMachine("legacy", "legacy", "cpu", 8, 64)
	machineCheck(t, q, m)
	first := submit(t, q, cpuSpec(1, 1))
	clock.Advance(time.Second)
	second := submit(t, q, cpuSpec(1, 1))
	r := machineCheck(t, q, m)
	offers := 0
	for _, a := range r.Attempts {
		if a.Job != nil {
			offers++
		}
	}
	if offers != 1 || assignedJob(r) == nil || assignedJob(r).ID != first.ID || job(t, q, second.ID).State != "queued" {
		t.Fatalf("scalar check-in got %d offers, second state=%s", offers, job(t, q, second.ID).State)
	}
}

func TestReviewRankReclaimWaitsForMeasuredColdSetup(t *testing.T) {
	q, clock := fixture(t)
	weighProjects(q, map[string]float64{"high": 4, "low": 1})
	m := machine("node", "fake")
	m.EnvironmentBuilder = true
	r := binaryRecipe(t, "fake")
	if err := q.ConfigureEnvironments(EnvironmentCatalog{Environments: map[string]map[string]EnvironmentRecipe{"prepared": {"fake": r}}}); err != nil {
		t.Fatal(err)
	}
	low := projectSpec("low", true)
	low.Environment.Name = "prepared"
	j := submit(t, q, low)
	key := environmentKey(j, &m)
	if key == "" {
		t.Fatal("fixture must resolve an environment recipe")
	}
	setup := 3 * ProductionStartTimeout
	m.Environments = []string{key}
	m.EnvironmentBuildSeconds = map[string]float64{key: setup.Seconds()}
	holder := rankGuardStart(t, q, m, j.ID, nil)
	demand := submit(t, q, projectSpec("high", true))
	clock.Advance(ProductionStartTimeout)
	machineCheck(t, q, m, holder)
	if got := job(t, q, holder.ID); got.State != "running" {
		t.Errorf("holder moved at %s with measured cold setup of %s: %s (%s)", ProductionStartTimeout, setup, got.State, got.Reason)
	}
	clock.Advance(setup - ProductionStartTimeout + time.Second)
	reply := machineCheck(t, q, m, holder)
	if d := attemptDirective(reply, holder); d == nil || !d.Stop || d.PriorityStop == nil || d.PriorityStop.Demand != demand.ID {
		t.Errorf("no rank reclaim after measured cost elapsed: %+v", d)
	}
}

func TestReviewSharedHostOffersLockedCPUPreparation(t *testing.T) {
	q, _ := fixture(t)
	m := sharedHostFixture(t, q)
	m.EnvironmentBuilder = true
	m.MemoryObservation.UsedGB = 8
	m.HostAvailableMemoryGB = 12
	if _, err := q.ChangeHostMaintenance(m.ID, HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	m.SharedHost = cloneSharedHost(check(t, q, m, nil).SharedHost)
	s := cpuSpec(1, 2)
	s.Environment = Environment{Backend: "uv", LockFile: "uv.lock", Python: "3.12", Platforms: []string{"cpu"},
		Files: map[string][]byte{"uv.lock": []byte("version = 1\nrevision = 3\n"), "pyproject.toml": []byte("[project]\nname = 'fixture'\nversion = '0.0.0'\n")}}
	j := submit(t, q, s)
	reply := check(t, q, m, nil)
	if len(reply.EnvironmentPlan) != 1 || reply.EnvironmentPlan[0].Launch.Demand != j.ID {
		t.Fatalf("idle shared CPU builder returned %d locked environment offers", len(reply.EnvironmentPlan))
	}
	launch := reply.EnvironmentPlan[0].Launch
	if launch.PreparationMemoryGB <= 0 || launch.CPUCores <= 0 {
		t.Fatalf("shared build must carry the worker's CPU and memory allowances: %+v", launch)
	}
	if err := q.AuthorizeLaunch(*launch); err != nil {
		t.Fatalf("authorize shared build: %v", err)
	}
}
