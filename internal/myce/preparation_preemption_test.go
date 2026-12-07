package myce

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestProductionPreparationYieldsLowerTier(t *testing.T) {
	for _, platform := range []string{"cuda", "cpu"} {
		t.Run(platform, func(t *testing.T) {
			q, clock := fixture(t)
			m := sharedUnifiedMachine()
			m.EnvironmentBuilder = true
			m.Devices[0].ExtensionFingerprint = "test-fingerprint"
			holderSpec := sharedSpec("experiment", 17)
			var extension Extension
			var demandSpec Spec
			if platform == "cpu" {
				m.CapabilityProfile.LogicalCPUs = 2
				holderSpec = cpuSpec(2, .1)
				r := binaryRecipe(t, "cpu")
				if err := q.ConfigureEnvironments(EnvironmentCatalog{Environments: map[string]map[string]EnvironmentRecipe{"cold": {"cpu": r}}}); err != nil {
					t.Fatal(err)
				}
				demandSpec = cpuSpec(1, .1)
				demandSpec.Class, demandSpec.Priority = "production", "production"
				demandSpec.Environment.Name = "cold"
			} else {
				fixture := fakeExtension(t)
				fixture.Files["extension.yaml"] = bytes.Replace(fixture.Files["extension.yaml"], []byte("platforms: [fake]"), []byte("platforms: [cuda]"), 1)
				var err error
				extension, err = extensionFromFiles(fixture.Files)
				if err != nil {
					t.Fatal(err)
				}
				if err := q.AddExtension(extension); err != nil {
					t.Fatal(err)
				}
				demandSpec = Spec{Name: "cold extension", Project: "production-fixture", Class: "production", Extension: "sample"}
			}
			if err := q.ConfigureHosts(map[string]HostPolicy{hostID(&m): {ProductionHold: true, ProductionHoldScope: "device"}}); err != nil {
				t.Fatal(err)
			}
			holder := submit(t, q, holderSpec)
			run := assignedJob(machineCheck(t, q, m))
			if run == nil || run.ID != holder.ID {
				t.Fatal("lower tier did not start", run)
			}
			if err := q.Started(result(run, true)); err != nil {
				t.Fatal(err)
			}
			demand := submit(t, q, demandSpec)
			reply := machineCheck(t, q, m, run)
			if len(reply.Attempts) != 1 || !reply.Attempts[0].Stop || reply.Attempts[0].PriorityStop == nil || reply.Attempts[0].PriorityStop.Demand != demand.ID {
				t.Fatal("missing priority stop for preparation", reply.Attempts)
			}
			if len(reply.EnvironmentPlan) != 0 {
				t.Fatal("preparation offered before the holder released")
			}
			// Elapsed grace and an omitted attempt are both short of release.
			clock.Advance(q.preemptionGrace() + time.Second)
			if r := machineCheck(t, q, m); len(r.EnvironmentPlan) != 0 || assignedJob(r) != nil {
				t.Fatal("preparation or command offered without exact release")
			}
			finishInterrupted(t, q, run)
			saved := storedTestJob(t, q, run.ID)
			if saved.State != "queued" || saved.Losses != 0 || saved.InfrastructureRetries != 0 {
				t.Fatalf("priority yield did not requeue the holder cleanly: %s (%s)", saved.State, saved.Reason)
			}
			reply = machineCheck(t, q, m)
			if len(reply.EnvironmentPlan) != 1 || assignedJob(reply) != nil {
				t.Fatalf("builder did not get the next turn: builds=%d assignment=%v", len(reply.EnvironmentPlan), assignedJob(reply))
			}
			r := reply.EnvironmentPlan[0]
			if r.Launch.Demand != demand.ID || r.Platform != platform {
				t.Fatal("wrong preparation launch", r.Launch)
			}
			authorized, build := make(chan error, 1), make(chan struct{})
			var first sync.Once
			release := sync.OnceFunc(func() { close(build) })
			defer release()
			rt := environmentRuntime{
				dir: t.TempDir(), cache: &EnvironmentCache{Root: t.TempDir(), Limit: 1 << 20},
				reports: map[string]EnvironmentReport{},
				authorize: func(_ context.Context, launch HostLaunch) error {
					err := q.AuthorizeLaunch(launch)
					first.Do(func() {
						authorized <- err
						<-build
					})
					return err
				},
				prepare: func(context.Context, EnvironmentRecipe) error { return nil },
			}
			rt.sync(reply.EnvironmentPlan, false)
			defer func() {
				release()
				rt.stop()
			}()
			if err := <-authorized; err != nil {
				t.Fatal("preparation could not start", err)
			}
			if r := machineCheck(t, q, m); assignedJob(r) != nil {
				t.Fatal("command admitted while preparation held custody")
			}
			release()
			<-rt.done
			m.Environments, m.EnvironmentReports, _, _ = rt.report()
			if len(m.EnvironmentReports) != 1 || m.EnvironmentReports[0].State != "ready" {
				t.Fatal("preparation did not finish", m.EnvironmentReports)
			}
			if platform == "cuda" {
				target := m.Devices[0].machine(m)
				report := newExtensionReport(extension, &target, demand.Spec.workType())
				report.Setup, report.Qualified, report.CheckID, report.CheckState = true, true, "fixture-check", "succeeded"
				m.Devices[0].ExtensionReports = []ExtensionReport{report}
			}
			production := assignedJob(machineCheck(t, q, m))
			if production == nil || production.ID != demand.ID || production.Attempt != 1 {
				t.Fatalf("production did not start after preparation: %s", job(t, q, demand.ID).Reason)
			}
			if err := q.Started(result(production, true)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// #2723, #2724, #2726 and #2727: preserve launch and preparation custody through placement.
func TestProductionRevokesUnstartedPreparation(t *testing.T) {
	t.Run("unstarted-build", func(t *testing.T) {
		q, _ := fixture(t)
		m := sharedUnifiedMachine()
		m.EnvironmentBuilder = true
		m.CapabilityProfile.LogicalCPUs = 1
		r := binaryRecipe(t, "cpu")
		if err := q.ConfigureEnvironments(EnvironmentCatalog{Environments: map[string]map[string]EnvironmentRecipe{"cold": {"cpu": r}}}); err != nil {
			t.Fatal(err)
		}
		experiment := cpuSpec(1, 1)
		experiment.Environment.Name = "cold"
		waiting := submit(t, q, experiment)
		before := machineCheck(t, q, m)
		if len(before.EnvironmentPlan) != 1 || before.EnvironmentPlan[0].Launch.Demand != waiting.ID {
			t.Fatalf("expected an unstarted preparation: %+v", before.EnvironmentPlan)
		}
		offer := *before.EnvironmentPlan[0].Launch
		production := cpuSpec(1, 1)
		production.Priority, production.Class = "production", "production"
		demand := submit(t, q, production)
		if got := assignedJob(machineCheck(t, q, m)); got == nil || got.ID != demand.ID {
			t.Fatalf("production did not take the worker's turn: %+v", got)
		}
		if err := q.AuthorizeLaunch(offer); !errors.Is(err, ErrStale) {
			t.Fatalf("cached lower-tier preparation still authorizes: %v", err)
		}
	})
	t.Run("authorized-build", func(t *testing.T) {
		for _, sameRecipe := range []bool{false, true} {
			name := "different-recipe"
			if sameRecipe {
				name = "same-recipe"
			}
			t.Run(name, func(t *testing.T) {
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

				if sameRecipe {
					production := low
					production.Priority, production.Class = "production", "production"
					demand := submit(t, q, production)
					if key := environmentKey(job(t, q, demand.ID), cpuMachineView(&m)); key != build.Key {
						t.Fatalf("production recipe %q differs from authorized build %q", key, build.Key)
					}
					after := machineCheck(t, q, m)
					if after.PreparationStopAt != nil || len(after.EnvironmentPlan) != 1 || after.EnvironmentPlan[0].Launch.Attempt != build.Launch.Attempt {
						t.Fatalf("production should keep the exact build: stop=%v offers=%+v", after.PreparationStopAt, after.EnvironmentPlan)
					}
					return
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
			})
		}
	})
	t.Run("cpu-beside-stopping-accelerator-build", func(t *testing.T) {
		q, clock := fixture(t)
		m := sharedDiscreteMachine("cuda")
		m.CapabilityProfile.LogicalCPUs = 4
		m.HostAvailableMemoryGB = 64
		machineCheck(t, q, m)
		if err := q.update(func() error {
			target := allocationMachine(q.s.Machines[m.ID], []string{"0"})
			build := q.issuePreparationFor(target, "environment", "recipe", &Job{Spec: Spec{Priority: "experiment"}})
			now := clock.Now()
			build.Backend, build.SetupDevice = "cuda", "0"
			build.Started, build.StartedAt = true, &now
			q.s.PreparationPlans[build.Attempt] = build
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		gpu := sharedSpec("production", 8)
		gpu.Needs.CPUCores, gpu.Needs.HostMemoryGB = 1, 2
		submit(t, q, gpu)
		clock.Advance(time.Second)
		cpu := cpuSpec(1, 2)
		cpu.Priority, cpu.Class = "production", "production"
		demand := submit(t, q, cpu)
		r := machineCheck(t, q, m)
		offer := assignedJob(r)
		if r.PreparationStopAt == nil || offer == nil || offer.ID != demand.ID {
			t.Fatalf("want a build stop and independent CPU offer, got stop=%v offer=%+v", r.PreparationStopAt, offer)
		}
		launch := HostLaunch{Kind: "batch", Key: offer.ID, Attempt: strconv.Itoa(offer.Attempt), Machine: offer.Machine, Session: offer.Session}
		if err := q.AuthorizeLaunch(launch); err != nil {
			t.Fatalf("authorize CPU beside the stopping accelerator build: %v", err)
		}
	})
	t.Run("cold-setup-includes-every-locked-member", func(t *testing.T) {
		m := cpuMachine("node", "node", "cpu", 4, 64)
		j := &Job{
			CommandDiscovery:          &CommandDiscovery{Targets: []ExecutionTarget{machineTarget(&m)}},
			EnvironmentRecipes:        map[string]EnvironmentRecipe{"cpu": {Key: "main"}},
			SidecarEnvironmentRecipes: map[string]map[string]EnvironmentRecipe{"sidecar": {"cpu": {Key: "sidecar"}}},
		}
		recipes := commandEnvironmentRecipes(j, &m)
		if len(recipes) != 2 || recipes[0].Key == recipes[1].Key {
			t.Fatalf("want two locked member recipes, got %+v", recipes)
		}
		m.Environments = []string{recipes[0].Key, recipes[1].Key}
		m.EnvironmentBuildSeconds = map[string]float64{recipes[0].Key: 1, recipes[1].Key: 450}
		if got, known := measuredSetupSeconds(j, &m, true); !known || got != 451 {
			t.Errorf("cold cost = %g, known=%v, want 451 seconds", got, known)
		}
		if got, known := measuredSetupSeconds(j, &m, false); !known || got != 0 {
			t.Errorf("warm cost = %g, known=%v, want 0 seconds", got, known)
		}
	})
	t.Run("shared-host-locked-cpu-preparation", func(t *testing.T) {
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
	})
}
