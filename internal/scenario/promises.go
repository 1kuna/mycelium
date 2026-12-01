package scenario

import (
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

func (suite suite) placement(t *testing.T) {
	t.Run("two check-ins start every fitting job after a lost reply", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		const jobs = 3
		worker := f.workers[cpuNode]
		worker.MaxJobs = jobs
		worker.Devices = []Device{} // Modern CPU inventory has no accelerator devices.
		f.workers[cpuNode] = worker
		f.noOffer(cpuNode)

		pending := make(map[string]*Job, jobs)
		for range jobs {
			spec := scenarioJob()
			spec.Needs.CPUCores = 1
			spec.Needs.HostMemoryGB = 1
			spec.Needs.Platform.Required = []string{"cpu"}
			pending[f.submit(spec).ID] = nil
		}
		first := f.check(cpuNode)
		for _, offer := range first.Attempts {
			if _, ok := pending[offer.ID]; !ok || offer.Job == nil {
				t.Fatalf("unexpected first offer %+v", offer)
			}
			pending[offer.ID] = offer.Job
		}
		retry := f.check(cpuNode)
		for _, offer := range retry.Attempts {
			before, ok := pending[offer.ID]
			if !ok || offer.Job == nil {
				t.Fatalf("unexpected retry offer %+v", offer)
			}
			if before != nil && (before.Attempt != offer.Job.Attempt || before.Session != offer.Job.Session) {
				t.Fatal("lost reply changed reserved attempt identity")
			}
			delete(pending, offer.ID)
			f.launch(cpuNode, offer.Job)
		}
		if len(pending) != 0 {
			t.Fatalf("%d fitting jobs remained unstarted after two check-ins", len(pending))
		}
	})
	t.Run("a scarce route moves a saver only to a qualified idle peer", func(t *testing.T) {
		const yieldCapability = "scarce_host_yield_v1"
		f := suite.newScenarioFleet(t, smallGPU)
		source := f.workers[smallGPU]
		source.MaxJobs = 0
		source.Capabilities = append(source.Capabilities, yieldCapability)
		f.workers[smallGPU] = source
		f.noOffer(smallGPU)

		s := scenarioJob()
		s.SubmissionKey = "portable-saver"
		s.Needs.CPUCores = source.CapabilityProfile.LogicalCPUs
		s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
		s.ResumeCompatibility = &resumeContract{
			CheckpointFormat: "fixture-checkpoint", ResultContract: "fixture-result",
			Targets: []resumeTarget{{
				Target:      ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"},
				Environment: "none", ResultCheck: "fixture-result-check",
			}},
		}
		holder := f.start(smallGPU, f.submit(s).ID)
		f.checkpoint(holder, 1, "periodic checkpoint")
		f.noOffer(smallGPU, holder)

		demandSpec := scenarioAccelerator()
		demandSpec.Needs.Platform.Any = false
		demandSpec.Needs.Platform.Required = []string{"cuda"}
		demandSpec.RequirementReasons = map[string]string{"backend:cuda": "requires the CUDA implementation"}
		demand := f.submit(demandSpec)
		f.expect(holder.ID, "running", smallGPU)

		f.join(cpuNode)
		peer := f.workers[cpuNode]
		peer.Capabilities = append(peer.Capabilities, yieldCapability)
		f.workers[cpuNode] = peer
		f.noOffer(cpuNode)
		stop := f.stop(holder, smallGPU)
		if !stop.SaveAndExit {
			t.Fatal("the scarce worker did not ask to save before moving")
		}
		var authorization struct{ Allowed bool }
		f.call("/api/workers/yield-stop", scenarioResult(holder), &authorization)
		if !authorization.Allowed {
			t.Fatal("the exact attempt could not authorize its stop")
		}
		f.advance(time.Duration(stop.GraceSeconds * float64(time.Second)))
		f.noOffer(cpuNode)
		f.expect(demand.ID, "queued", "")

		const progress = "final checkpoint"
		final := int64(2)
		ref := f.checkpoint(holder, final, progress)
		release := scenarioResult(holder)
		release.ReleaseOnly = true
		f.call("/api/workers/complete", release, nil)
		f.noOffer(cpuNode)
		release.ReleaseOnly = false
		release.PoliteStop, release.Interrupted = true, true
		release.FinalCheckpointGeneration = &final
		f.call("/api/workers/complete", release, nil)
		f.succeed(f.start(smallGPU, demand.ID), smallGPU)
		resumed := f.resume(cpuNode, holder.ID, final, ref, progress)
		if resumed.Attempt != holder.Attempt+1 || resumed.Losses != 0 || resumed.InfrastructureRetries != 0 || resumed.PreemptionCount != 1 ||
			f.submit(s).ID != holder.ID {
			t.Fatalf("resuming changed the submission or retry accounting: %+v", resumed)
		}
		stale := scenarioResult(holder)
		stale.Success = true
		f.expectRefusal(f.client.Call(f.ctx, http.MethodPost, "/api/workers/complete", stale, nil), http.StatusConflict)
		f.expect(resumed.ID, "running", cpuNode)
		f.succeed(resumed, cpuNode)
	})

	t.Run("command retry avoids its failed host", func(t *testing.T) {
		f := suite.newScenarioFleet(t, unifiedGPU)
		s := scenarioJob()
		s.AuthoringOrigin, s.ProfileMemory, s.RequireTarget = "adapter", strings.Repeat("a", 64), true
		s.Files = FileManifest{".myce-source.tar": f.put("source\n", "job-input")}
		first := f.start(unifiedGPU, f.submit(s).ID)
		f.join(cpuNode)
		failed := scenarioResult(first)
		failed.Error = "fixture command failed"
		failed.ExecutionCause = &RuntimeCause{Operation: "command", Class: "command_exit"}
		f.call("/api/workers/complete", failed, nil)
		j := f.expect(first.ID, "queued", "")
		cooldowns := j.HostAvoidance[string(unifiedGPU)]
		if len(cooldowns) != 1 || cooldowns[0].Cause != "command_exit" || !cooldowns[0].Until.After(f.now()) {
			t.Fatal("command retry did not retain the failed host's cooldown")
		}
		f.noOffer(unifiedGPU)
		f.succeed(f.start(cpuNode, j.ID), cpuNode)
	})
	t.Run("unfitting work leaves room to backfill", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU)
		s := scenarioAccelerator()
		s.Needs.MinDeviceMemoryGB = 2 * f.workers[smallGPU].TotalMemoryGB
		big := f.submit(s)
		f.advance(time.Second)
		fit := f.submit(scenarioAccelerator())
		f.succeed(f.start(smallGPU, fit.ID), smallGPU)
		f.expectResult(big.ID, "queued", "", nil)
		f.join(largeGPU)
		f.succeed(f.start(largeGPU, big.ID), largeGPU)
	})
	t.Run("scarce accelerator remains available for constrained work", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU, largeCUDA)
		ordinary := f.submit(scenarioAccelerator())
		// Keep the ordinary job first in FIFO order for this project.
		f.advance(time.Second)
		bigger := scenarioAccelerator()
		bigger.Needs.MinDeviceMemoryGB = 2 * f.workers[smallGPU].TotalMemoryGB
		constrained := f.submit(bigger)
		a := f.start(largeCUDA, constrained.ID)
		b := f.start(smallGPU, ordinary.ID)
		f.succeed(a, largeCUDA)
		f.succeed(b, smallGPU)
	})
	t.Run("idle fleet creates no work", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, smallGPU)
		f.advance(time.Second)
		f.noOffer(cpuNode)
		f.noOffer(smallGPU)
	})
}

func (f *scenarioFleet) expectHealthAlert(kind, job, state string) {
	f.t.Helper()
	var status struct {
		Alerts []struct {
			Kind  string `json:"kind"`
			JobID string `json:"job_id"`
			State string `json:"state"`
		} `json:"health_alerts"`
	}
	if err := f.client.Call(f.ctx, http.MethodGet, "/api/status?sections=health", nil, &status); err != nil {
		f.t.Fatal(err)
	}
	for _, a := range status.Alerts {
		if a.Kind == kind && a.JobID == job && a.State == state {
			return
		}
	}
	f.t.Fatalf("%s alert did not become %s", kind, state)
}

func (suite suite) waits(t *testing.T) {
	t.Run("permanent target alert follows the planner wait", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU)
		needs := scenarioAccelerator()
		needs.Needs.MinDeviceMemoryGB = 2 * f.workers[smallGPU].TotalMemoryGB
		j := f.submit(needs)
		f.advance(0)
		f.expectHealthAlert("job_target_unsatisfied", j.ID, "open")
		f.join(largeGPU)
		f.advance(0)
		f.expectHealthAlert("job_target_unsatisfied", j.ID, "closed")
		f.succeed(f.start(largeGPU, j.ID), largeGPU)
	})

	t.Run("preparation follows queued demand and admits only the ready environment", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		builder := f.workers[cpuNode]
		builder.EnvironmentBuilder = true
		f.workers[cpuNode] = builder
		f.noOffer(cpuNode)

		cold := func(name, class, pin string) *Job {
			s := scenarioJob()
			s.Name, s.Class = name, class
			s.Environment = &Environment{Backend: "uv", LockFile: "requirements.txt", Python: "3.12",
				Files: map[string][]byte{"requirements.txt": []byte(pin + "\n")}}
			return f.submit(s)
		}
		lower := cold("background", "experiment", "fixture-low==1.0.0")
		f.advance(time.Second)
		higher := cold("urgent", "production", "fixture-high==1.0.0")
		reply := f.noOffer(cpuNode)
		if len(reply.EnvironmentPlan) != 1 || reply.EnvironmentPlan[0].Launch.Demand != higher.ID {
			t.Fatalf("expected the higher-tier demand's preparation: %+v", reply.EnvironmentPlan)
		}
		builder.Environments = []string{reply.EnvironmentPlan[0].Key}
		f.workers[cpuNode] = builder
		f.succeed(f.start(cpuNode, higher.ID), cpuNode)
		reply = f.noOffer(cpuNode)
		if len(reply.EnvironmentPlan) != 1 || reply.EnvironmentPlan[0].Launch.Demand != lower.ID {
			t.Fatalf("expected the remaining demand's preparation: %+v", reply.EnvironmentPlan)
		}
	})
	t.Run("failed recipe alert follows the waiting route", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, peerCPU)
		for _, role := range []fleetRole{cpuNode, peerCPU} {
			builder := f.workers[role]
			builder.EnvironmentBuilder = true
			f.workers[role] = builder
			f.noOffer(role)
		}
		s := scenarioJob()
		s.Environment = &Environment{Backend: "uv", LockFile: "requirements.txt", Python: "3.12",
			Files: map[string][]byte{"requirements.txt": []byte("fixture==1.0.0\n")}}
		j := f.submit(s)
		reply := f.noOffer(cpuNode)
		if len(reply.EnvironmentPlan) != 1 {
			t.Fatalf("no recipe to build: %+v", reply.EnvironmentPlan)
		}
		builder := f.workers[cpuNode]
		plan := reply.EnvironmentPlan[0]
		builder.EnvironmentReports = []EnvironmentReport{{Key: plan.Key, Attempt: plan.Launch.Attempt, State: "failed", FailureKind: "deterministic"}}
		f.workers[cpuNode] = builder
		f.noOffer(cpuNode)
		f.advance(0)
		f.expectHealthAlert("environment_recipe_failed", "", "open")
		f.control(j.ID, "cancel", nil)
		builder.EnvironmentReports = nil // A missed report does not clear retained evidence.
		f.workers[cpuNode] = builder
		f.noOffer(cpuNode)
		f.advance(time.Second)
		f.expectHealthAlert("environment_recipe_failed", "", "closed")
		f.submit(s)
		f.advance(0)
		f.expectHealthAlert("environment_recipe_failed", "", "open")
	})
	t.Run("previous-release worker upgrade unblocks checkpoint model continuity", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		old := f.workers[cpuNode]
		old.Release = &RunningRelease{Version: "v1.0.0", Commit: strings.Repeat("a", 40)}
		old.Capabilities = append(old.Capabilities, "pooled_memory_v1", "sampled_memory_pool_v1", "model_snapshots_v1")
		f.workers[cpuNode] = old
		f.noOffer(cpuNode)

		s := scenarioJob()
		s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
		s.Environment = &Environment{Backend: "uv", LockFile: "requirements.txt", Python: "3.12",
			Files: map[string][]byte{"requirements.txt": []byte("fixture-package==1.0.0\n")}}
		s.ModelSnapshots = map[string]ModelSnapshot{"base": {Repo: "fixture/model", Revision: strings.Repeat("b", 40)}}
		j := f.submit(s)
		f.advance(time.Second)
		f.noOffer(cpuNode)
		wait := f.expect(j.ID, "queued", "")
		if wait.Attempt != 0 || wait.DiagnosticCode != "worker_capability_pending" || wait.Hold == nil ||
			wait.Hold.Kind != "needs_owner" || wait.Hold.Owner == "" || wait.Hold.Next == "" {
			t.Fatalf("expected the typed worker upgrade wait before the first attempt: %+v", wait)
		}

		upgraded := old
		upgraded.Release = &RunningRelease{Version: "v1.1.0", Commit: strings.Repeat("c", 40)}
		upgraded.Session = "upgraded-session"
		upgraded.Capabilities = append(upgraded.Capabilities, "model_snapshot_resume_v1")
		upgraded.EnvironmentBuilder = true
		f.workers[cpuNode] = upgraded
		var reply Reply
		f.call("/api/workers/checkin", Checkin{Machine: upgraded, Fresh: true,
			PreviousSession: old.Session, AttemptProtocol: keyedAttemptProtocol}, &reply)
		if len(reply.EnvironmentPlan) != 1 {
			t.Fatalf("upgraded worker did not receive the environment: %+v", reply.EnvironmentPlan)
		}
		upgraded.Environments = []string{reply.EnvironmentPlan[0].Key}
		f.workers[cpuNode] = upgraded
		offer := f.offer(cpuNode, j.ID)
		f.call("/api/workers/launch", HostLaunch{Kind: "batch", Key: j.ID, Attempt: strconv.Itoa(offer.Attempt),
			Machine: offer.Machine, Session: offer.Session}, nil)
		start := scenarioResult(offer)
		start.ResolvedModelSnapshots = map[string]string{"base": strings.Repeat("d", 64)}
		f.call("/api/workers/started", start, nil)
		f.succeed(f.expect(j.ID, "running", cpuNode), cpuNode)
	})
	t.Run("timed pause expires with the same receipt", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		s := scenarioJob()
		s.SubmissionKey = "timed-pause"
		j := f.submit(s)
		until := f.now().Add(2 * time.Second)
		f.control(j.ID, "pause", PauseJobRequest{Reason: "operator request", Until: &until})
		f.noOffer(cpuNode)
		f.expect(j.ID, "paused", "")
		f.advance(2 * time.Second)
		if f.submit(s).ID != j.ID {
			t.Fatal("pause expiry replaced the submission")
		}
		f.succeed(f.start(cpuNode, j.ID), cpuNode)
	})
	t.Run("expired wait is terminal and cannot start later", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		s := scenarioAccelerator()
		giveUp := f.now().Add(time.Second)
		s.GiveUpAt = &giveUp
		j := f.submit(s)
		f.expectResult(j.ID, "queued", "", nil)
		f.clock.Advance(2 * time.Second)
		f.noOffer(cpuNode)
		f.expectResult(j.ID, "failed", "", nil)
		f.join(smallGPU)
		f.noOffer(smallGPU)
	})
	t.Run("owner gets an actionable hold when there is no compatible worker", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		j := f.submit(scenarioAccelerator())
		f.noOffer(cpuNode)
		status := f.expect(j.ID, "queued", "")
		if status.Hold == nil || status.Hold.Owner == "" || status.Hold.Next == "" {
			t.Fatal("queued status did not identify the hold owner and next action")
		}
		f.join(smallGPU)
		f.succeed(f.start(smallGPU, j.ID), smallGPU)
	})
}

func (suite suite) memory(t *testing.T) {
	t.Run("accepted memory use informs subsequent unsized work", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		worker := f.workers[cpuNode]
		worker.Capabilities = append(worker.Capabilities, "pooled_memory_v1")
		worker.MemoryEnforcement = "memory ceilings enforced (cgroup v2)"
		worker.FreeHostMemoryGB = worker.HostAvailableMemoryGB / 2
		f.workers[cpuNode] = worker
		f.check(cpuNode)
		s := scenarioJob()
		a := f.start(cpuNode, f.submit(s).ID)
		const output = "measured\n"
		result := scenarioResult(a)
		result.Success = true
		result.OutputRefs = FileManifest{"result.txt": f.upload(output)}
		result.MemoryPeak = &MemoryPeak{HostGB: worker.FreeHostMemoryGB / 2}
		f.call("/api/workers/complete", result, nil)
		f.expectResult(a.ID, "succeeded", cpuNode, map[string]string{"result.txt": output})

		worker.FreeHostMemoryGB = result.MemoryPeak.HostGB / 2
		worker.HostAvailableMemoryGB = worker.FreeHostMemoryGB
		f.workers[cpuNode] = worker
		f.check(cpuNode)
		b := f.submit(s)
		f.noOffer(cpuNode)
		f.expectResult(b.ID, "queued", "", nil)
		worker.HostAvailableMemoryGB *= 4
		worker.FreeHostMemoryGB = worker.HostAvailableMemoryGB
		f.workers[cpuNode] = worker
		f.succeed(f.start(cpuNode, b.ID), cpuNode)
	})
	t.Run("current free device memory governs a hard floor", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU)
		worker := f.workers[smallGPU]
		worker.FreeMemoryGB = worker.TotalMemoryGB / 4
		worker.MemoryMeasured = true
		f.workers[smallGPU] = worker
		f.check(smallGPU)
		s := scenarioAccelerator()
		s.Needs.MinDeviceMemoryGB = worker.TotalMemoryGB / 2
		j := f.submit(s)
		f.noOffer(smallGPU)
		f.expectResult(j.ID, "queued", "", nil)
		worker.FreeMemoryGB = worker.TotalMemoryGB
		f.workers[smallGPU] = worker
		f.advance(time.Second)
		f.succeed(f.start(smallGPU, j.ID), smallGPU)
	})
	t.Run("current host RAM governs CPU work", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		worker := f.workers[cpuNode]
		full := worker.HostAvailableMemoryGB
		worker.HostAvailableMemoryGB, worker.FreeHostMemoryGB = full/16, full/16
		f.workers[cpuNode] = worker
		f.check(cpuNode)
		s := scenarioJob()
		s.Needs.MinHostMemoryGB = full / 8
		j := f.submit(s)
		f.noOffer(cpuNode)
		f.expectResult(j.ID, "queued", "", nil)
		worker.HostAvailableMemoryGB, worker.FreeHostMemoryGB = full, full
		f.workers[cpuNode] = worker
		f.succeed(f.start(cpuNode, j.ID), cpuNode)
	})
}
