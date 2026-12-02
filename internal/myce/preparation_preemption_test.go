package myce

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"
)

func TestProductionPreparationYieldsLowerTier(t *testing.T) {
	for _, recipe := range []string{"catalog", "variant"} {
		t.Run(recipe, func(t *testing.T) {
			q, clock := fixture(t)
			m := sharedUnifiedMachine()
			m.EnvironmentBuilder = true
			// The build needs the core the lower tier holds (#2612).
			m.CapabilityProfile.LogicalCPUs = 2
			m.CapabilityProfile.OS, m.CapabilityProfile.Arch = localTarget("cpu").OS, localTarget("cpu").Arch
			holderSpec := cpuSpec(2, .1)
			var demandSpec Spec
			if recipe == "catalog" {
				r := binaryRecipe(t, "cpu")
				if err := q.ConfigureEnvironments(EnvironmentCatalog{Environments: map[string]map[string]EnvironmentRecipe{"cold": {"cpu": r}}}); err != nil {
					t.Fatal(err)
				}
				demandSpec = cpuSpec(1, .1)
				demandSpec.Class, demandSpec.Priority = "production", "production"
				demandSpec.Environment.Name = "cold"
			} else {
				v := cpuVariant(t, q)
				v.Setup = nil
				legacyRegistration(t, q, "render", "2", v)
				demandSpec = Spec{Name: "cold variant", Project: "production-fixture", Class: "production", Priority: "production", Extension: "render@2"}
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
			if r.Launch.Demand != demand.ID || r.Platform != "cpu" {
				t.Fatal("wrong preparation launch", r.Launch)
			}
			authorized, build := make(chan error, 1), make(chan struct{})
			var first sync.Once
			release := sync.OnceFunc(func() { close(build) })
			defer release()
			rt := environmentRuntime{
				dir: t.TempDir(), cache: &EnvironmentCache{Root: t.TempDir(), Limit: 1 << 20, Run: func(context.Context, []string, string, []string, io.Writer, io.Writer) error { return nil }},
				reports: map[string]EnvironmentReport{},
				authorize: func(_ context.Context, launch HostLaunch) error {
					err := q.AuthorizeLaunch(launch)
					first.Do(func() {
						authorized <- err
						<-build
					})
					return err
				},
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
