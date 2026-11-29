package myce

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func sharedEnvironmentFixture(t *testing.T) (*Queue, *fakeClock, Machine, Machine) {
	t.Helper()
	q, clock := fixture(t)
	m := sharedHostFixture(t, q)
	m.CapabilityProfile.OS, m.CapabilityProfile.Arch = "darwin", "arm64"
	m.SharedHost = &SharedHostProfile{InteractiveReserveGB: 4}
	m.EnvironmentBuilder = true
	peer := cpuMachine("dedicated", "dedicated", "cpu", 8, 24)
	peer.CapabilityProfile.OS, peer.CapabilityProfile.Arch = "darwin", "arm64"
	peer.EnvironmentBuilder = true
	check(t, q, peer, nil)
	if _, err := q.ChangeHostMaintenance(peer.ID, HostMaintenanceRequest{Action: "drain"}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.ChangeHostMaintenance(m.ID, HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	check(t, q, m, nil)
	return q, clock, m, peer
}

func sharedEnvironmentSpec(t *testing.T, backend string) Spec {
	t.Helper()
	s := cpuSpec(2, 1)
	s.Class, s.Priority = "test", ""
	s.Targets = []ExecutionTarget{{OS: "darwin", Arch: "arm64", Platform: "cpu"}}
	if backend == "pixi" {
		s.Environment = Environment{Backend: "pixi", LockFile: pixiRecipe(t, "cold-lock").LockFile}
	} else {
		dir := t.TempDir()
		for name, data := range map[string]string{
			"uv.lock": "version = 1\n", "pyproject.toml": "[project]\nname='example'\nversion='0.1.0'\n",
		} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
		}
		s.Environment = Environment{LockFile: filepath.Join(dir, "uv.lock"), Python: "3.12"}
	}
	return s
}

func sharedEnvironmentRuntime(t *testing.T, q *Queue, m Machine, limit int64, free uint64) *environmentRuntime {
	t.Helper()
	cache := &EnvironmentCache{Root: t.TempDir(), Limit: limit, Clock: q.clock}
	cache.budget = newWorkerDiskBudget(q.clock, func(string) (DiskReading, error) {
		return DiskReading{Volume: "fixture", TotalBytes: 200 << 30, FreeBytes: free}, nil
	})
	w := &Worker{Machine: m, Clock: q.clock, environmentCache: cache, processMemory: workerDevProcessMemory(),
		HostMemorySource: func(context.Context) (float64, error) { return 12, nil }}
	if runtime.GOOS == "linux" {
		ceilings, err := sharedCPUCeilings(fakeCeilings(t), m.CPUBudgetCores)
		if err != nil {
			t.Fatal(err)
		}
		w.sharedExecutionCeilings = ceilings
	}
	return &environmentRuntime{dir: t.TempDir(), cache: cache, shared: w, reports: map[string]EnvironmentReport{},
		authorize: func(_ context.Context, launch HostLaunch) error { return q.AuthorizeLaunch(launch) }}
}

func startSharedEnvironment(t *testing.T, rt *environmentRuntime, plan []EnvironmentRecipe) <-chan struct{} {
	t.Helper()
	if len(plan) != 1 || plan[0].Launch == nil || plan[0].Launch.CPUCores != 2 || plan[0].Launch.PreparationMemoryGB != 6 {
		t.Fatalf("missing bounded shared preparation: %+v", plan)
	}
	rt.sync(plan, false)
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.done == nil {
		t.Fatal("worker did not start preparation")
	}
	return rt.done
}

func TestSharedHostLockedEnvironmentPreparation(t *testing.T) {
	for _, backend := range []string{"pixi", "uv"} {
		t.Run(backend, func(t *testing.T) {
			q, _, m, peer := sharedEnvironmentFixture(t)
			rt := sharedEnvironmentRuntime(t, q, m, 1<<20, 100<<30)
			defer rt.stop()
			if backend == "pixi" {
				fakePixi(t)
			} else {
				rt.cache.Run = func(_ context.Context, argv []string, dir string, _ []string, _, _ io.Writer) error {
					if argv[0] != "uv" || argv[1] != "sync" || !strings.Contains(strings.Join(argv, " "), "--frozen") {
						return fmt.Errorf("expected frozen uv sync, got %v", argv)
					}
					return os.MkdirAll(filepath.Join(dir, "venv", "bin"), 0700)
				}
			}
			s := sharedEnvironmentSpec(t, backend)
			j := submit(t, q, s)
			// The ordinary route has first refusal even for a cold recipe.
			if _, err := q.ChangeHostMaintenance(peer.ID, HostMaintenanceRequest{Action: "resume"}); err != nil {
				t.Fatal(err)
			}
			if r := check(t, q, m, nil); len(r.EnvironmentPlan) != 0 || assignedJob(r) != nil {
				t.Fatal("shared host took work an ordinary host could prepare", r)
			}
			if _, err := q.ChangeHostMaintenance(peer.ID, HostMaintenanceRequest{Action: "drain"}); err != nil {
				t.Fatal(err)
			}
			r := check(t, q, m, nil)
			if assignedJob(r) != nil {
				t.Fatal("assigned before environment was prepared")
			}
			<-startSharedEnvironment(t, rt, r.EnvironmentPlan)
			m.Environments, m.EnvironmentReports, _, _ = rt.report()
			if !rt.cache.ready(r.EnvironmentPlan[0].Key) || len(m.EnvironmentReports) != 1 || m.EnvironmentReports[0].State != "ready" {
				t.Fatalf("environment not prepared: %+v", m.EnvironmentReports)
			}
			got := assignedJob(check(t, q, m, nil))
			if got == nil || got.ID != j.ID || got.Attempt != 1 {
				t.Fatal("job did not take the prepared shared host", got)
			}
			if err := q.Started(result(got, false)); err != nil {
				t.Fatal(err)
			}
			finish(t, q, got, true)
			s.Name = "reuse the frozen environment"
			next := submit(t, q, s)
			reply := check(t, q, m, nil)
			if got := assignedJob(reply); got == nil || got.ID != next.ID || len(reply.EnvironmentPlan) != 0 {
				t.Fatal("shared worker did not reuse the prepared environment", reply)
			}
		})
	}
}

func TestSharedHostPreparationYieldsAndWaitsForQuietEvidence(t *testing.T) {
	q, clock, m, peer := sharedEnvironmentFixture(t)
	rt := sharedEnvironmentRuntime(t, q, m, 1<<20, 100<<30)
	defer rt.stop()
	started := make(chan struct{})
	rt.cache.Run = func(ctx context.Context, argv []string, _ string, _ []string, _, _ io.Writer) error {
		if argv[0] == "uv" && argv[1] == "sync" {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	j := submit(t, q, sharedEnvironmentSpec(t, "uv"))
	plan := check(t, q, m, nil).EnvironmentPlan
	done := startSharedEnvironment(t, rt, plan)
	select {
	case <-started:
	case <-done:
		t.Fatalf("builder exited before installer ran: %+v", rt.reports)
	}
	clock.Advance(time.Second)
	m.SharedHostPressure.WakeDelayMS = 100
	r := check(t, q, m, nil)
	if len(r.EnvironmentPlan) != 0 || r.PreparationStopAt == nil || q.AuthorizeLaunch(*plan[0].Launch) == nil {
		t.Fatal("owner pressure did not fence the exact build", r)
	}
	hold := r5Hold(t, q, j.ID)
	for _, want := range []string{peer.ID, m.ID + ": shared host temporarily unavailable: shared host owner scheduling latency"} {
		if hold == nil || !strings.Contains(hold.Reason, want) {
			t.Fatalf("hold omitted %q: %+v", want, hold)
		}
	}
	rt.sync(r.EnvironmentPlan, false)
	<-done
	m.Environments, m.EnvironmentReports, _, _ = rt.report()
	if m.EnvironmentReports[0].State != "paused" {
		t.Fatal(m.EnvironmentReports)
	}
	m.SharedHostPressure.WakeDelayMS = 0
	clock.Advance(time.Second)
	if r = check(t, q, m, nil); len(r.EnvironmentPlan) != 0 {
		t.Fatal("first quiet sample bypassed recovery backoff", r)
	}
	for i := 0; i < 15 && len(r.EnvironmentPlan) == 0; i++ {
		clock.Advance(time.Second)
		r = check(t, q, m, nil)
	}
	if len(r.EnvironmentPlan) != 1 || r.EnvironmentPlan[0].Launch.Attempt == plan[0].Launch.Attempt {
		t.Fatal("quiet observations did not open a new preparation attempt", r)
	}
}

func TestSharedHostPreparationRespectsDiskAndCache(t *testing.T) {
	for _, scenario := range []struct {
		name  string
		free  uint64
		limit int64
		want  string
	}{
		{"disk floor", diskFreeFloor(200 << 30), 1 << 20, "disk_headroom"},
		{"cache budget", 100 << 30, 64, "environment cache needs"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			q, _, m, _ := sharedEnvironmentFixture(t)
			rt := sharedEnvironmentRuntime(t, q, m, scenario.limit, scenario.free)
			defer rt.stop()
			rt.cache.Run = func(context.Context, []string, string, []string, io.Writer, io.Writer) error { return nil }
			j := submit(t, q, sharedEnvironmentSpec(t, "uv"))
			plan := check(t, q, m, nil).EnvironmentPlan
			<-startSharedEnvironment(t, rt, plan)
			m.Environments, m.EnvironmentReports, _, _ = rt.report()
			if len(m.Environments) != 0 || len(m.EnvironmentReports) != 1 || !strings.Contains(m.EnvironmentReports[0].Error, scenario.want) {
				t.Fatalf("expected %q refusal: %+v", scenario.want, m.EnvironmentReports)
			}
			check(t, q, m, nil)
			if hold := r5Hold(t, q, j.ID); hold == nil || !strings.Contains(hold.Reason, m.ID+": ") || !strings.Contains(hold.Reason, scenario.want) {
				t.Fatalf("hold omitted local preparation refusal: %+v", hold)
			}
		})
	}
}

func TestSharedHostExcludedClassesCannotPrepare(t *testing.T) {
	for _, class := range []string{"batch", "rollout", "eval"} {
		t.Run(class, func(t *testing.T) {
			q, _, m, peer := sharedEnvironmentFixture(t)
			s := sharedEnvironmentSpec(t, "uv")
			s.Class = class
			j := submit(t, q, s)
			if r := check(t, q, m, nil); len(r.EnvironmentPlan) != 0 || assignedJob(r) != nil {
				t.Fatal("excluded class used shared host", r)
			}
			hold := r5Hold(t, q, j.ID)
			for _, want := range []string{peer.ID, m.ID + ": shared interactive host excludes batch, rollout and eval classes regardless of fleet pressure"} {
				if hold == nil || !strings.Contains(hold.Reason, want) {
					t.Fatalf("hold omitted %q: %+v", want, hold)
				}
			}
		})
	}
}
