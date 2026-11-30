package scenario

import (
	"strings"
	"testing"
	"time"
)

func (suite suite) placement(t *testing.T) {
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

func (suite suite) waits(t *testing.T) {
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
		f.advance(2 * time.Second)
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
