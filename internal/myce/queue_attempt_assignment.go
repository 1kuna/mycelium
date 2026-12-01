package myce

import "slices"

// assignAttemptFacts installs the exact chosen execution on an owned job.
// Resource accounting and response diagnostics belong to the caller.
func (q *Queue) assignAttemptFacts(j, selected *Job, m *Machine) {
	// Keep the paid-for placement through preparation and the final worker
	// launch check. Started is authorization, not proof the command ran.
	if p := j.PreemptionPlacement; p != nil && (p.Machine != m.ID || p.Session != m.Session || p.Device != m.Device) {
		j.PreemptionPlacement = nil // The original target was lost or no longer fit.
	}
	j.Spec.Needs = selected.Spec.Needs
	j.CPUDemand = selected.CPUDemand
	j.CPUFallbackFrom = selected.CPUFallbackFrom
	j.MemoryEnvelope, j.MemoryFallback = selected.MemoryEnvelope, selected.MemoryFallback
	j.Memory = selected.Memory
	if selected.Batch != nil {
		j.Batch = selected.Batch
	}
	if e := qualifiedExtension(selected, m); e != nil {
		j.Extension = &ExtensionSelection{Name: e.Name, Version: e.Version, Digest: e.Digest}
	}
	j.ModelEnvironmentKey = ""
	j.ModelEnvironmentNeedsSource = false
	if model, ok := q.model(j.Spec.Needs.Model); ok {
		recipe := q.environments.Environments[model.Environment][m.GPU]
		j.ModelEnvironmentKey = recipe.Key
		j.ModelEnvironmentNeedsSource = recipe.Binary != "" || recipe.BinaryRelative != ""
	}
	if (j.StartCapacityWaiting || q.launchCapacityPending(j) || j.Attempt == 0 && j.Spec.Priority == "production") && !absoluteStartBy(j) && j.Spec.StartBy != nil {
		// First assignment establishes a route: give preparation the whole
		// relative budget. Unstarted retries retain their existing cutoff.
		deadline := q.clock.Now().Add(startCapacityBudget(j))
		j.Spec.StartBy = &deadline
	}
	j.StartCapacityWaiting = false
	j.State = "running"
	j.OwnerFrozen = false
	j.ExecutionCause, j.CleanupCause = nil, nil
	j.ExecutionEvidence = nil
	j.ReleaseConfirmed = false
	j.RequeuedByOperator = false
	j.StartedAt = nil
	j.StagingTimings = nil
	j.LaunchTimings = nil
	j.PublicationTimings = nil
	j.InputsStagedAt = nil
	j.Timing = nil
	j.gpuSharingRun = nil
	j.ApplicationProgress = nil
	j.Liveness = nil
	j.Stall, j.stallProgress = nil, stallProgress{}
	now := q.clock.Now()
	j.PriorityPolicy = q.priorityMatch(j.Spec)
	j.FaultEvidence = nil
	j.AssignedAt = &now
	j.FinishedAt = nil
	j.StartLatencySeconds = 0
	// Starts plus admission requeues is the issued-attempt high-water mark, so
	// an uncounted refusal or a recovered older copy never reissues a number.
	j.Attempt = max(j.Starts+j.AdmissionRequeues, j.Attempt) + 1
	j.Starts = j.Attempt - j.AdmissionRequeues
	j.CheckpointMigration = j.Spec.Resumable && !j.Spec.localFiles() && checkpointResumeRequested(j) &&
		contains(m.Capabilities, checkpointMigrationCapability)
	if j.storedFileResults() {
		j.OutputRefs = nil
		j.PendingOutputRefs = nil
	}
	if j.FileTransport {
		j.ResumeFiles = bestFileCheckpoint(j)
		j.LocalCheckpointGeneration = 0
	}
	if (j.Spec.extensionJob() || j.Spec.After != nil) && !j.storedFileResults() {
		j.OutputFiles = map[string]string{}
		for name, prefix := range j.Spec.Outputs {
			j.OutputFiles[name] = outputRelative(*j, name, prefix)
		}
	}
	j.Progress = 0
	if j.Spec.localFiles() || j.CheckpointMigration {
		j.CheckpointInterruptionSeconds = q.s.HostInterruptions[hostID(m)].checkpointInterruptionInterval()
		if j.ResumeFiles != nil {
			j.Progress = j.ResumeFiles.Generation
		}
	}
	j.YieldGeneration = 0
	if y := j.ScarceHostYield; y != nil {
		y.Destination, y.DestinationDevice, y.DestinationTarget = m.ID, m.Device, machineTarget(m)
	}
	j.Machine = m.ID
	j.AllocatedDevices = nil
	if m.Devices != nil && !j.Spec.Needs.cpuOnly() {
		j.AllocatedDevices = slices.Clone(targetDevices(m))
	}
	j.Copies = append(j.Copies, Copy{AllocatedDevices: slices.Clone(j.AllocatedDevices), Machine: m.ID, Session: m.Session, Attempt: j.Attempt, Extension: j.Extension, Memory: j.Memory, CPUDemand: j.CPUDemand, ReleaseReason: "awaiting_release"})
	j.Session = m.Session
	if j.Spec.ephemeral() {
		j.WorkerDataCleanup = &WorkerDataCleanup{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Machine: j.Machine, Session: j.Session, State: "pending", CheckedAt: q.clock.Now()}
	}
	j.Reason = ""
}
