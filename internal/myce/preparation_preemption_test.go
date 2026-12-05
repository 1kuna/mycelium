package myce

import (
	"bytes"
	"context"
	"errors"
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
				demandSpec = Spec{Name: "cold extension", Project: "production-fixture", Class: "production", Kind: "sample"}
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

func TestProductionRevokesUnstartedPreparation(t *testing.T) {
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
}
