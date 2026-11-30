package myce

import (
	"slices"
	"time"
)

func (q *Queue) fits(j *Job, m *Machine, memory float64) bool {
	for _, candidate := range extensionJobs(j, m, true) {
		if hostFits(m, candidate.Spec.Needs.MemoryGB, candidate.Spec.Needs.HostMemoryGB) && q.fitsResources(candidate, m, memory) {
			return true
		}
	}
	return false
}
func (q *Queue) fitsWithoutHostMemory(j *Job, m *Machine, memory float64) bool {
	for _, candidate := range extensionJobs(j, m, true) {
		if q.fitsResources(candidate, m, memory) {
			return true
		}
	}
	return false
}
func (q *Queue) fitsResources(j *Job, m *Machine, memory float64) bool {
	return q.fitsResourcesChecked(j, m, memory, nil)
}

// Memory sizing changes only the memory vector/envelope. These structural
// eligibility predicates are identical before and after it.
func memorySizingTargetFits(j *Job, m *Machine) bool {
	return sharedInputsFit(j.Spec, m) && memorySizingTargetShapeFits(j, m)
}

func memorySizingTargetShapeFits(j *Job, m *Machine) bool {
	return jobTargetShapeMatches(j, m) && deviceAllowed(j, m) && j.Spec.platformFits(m.GPU)
}

// A nil report retains short-circuit dispatch/launch evaluation. Qualification
// collects failures from these very same checks, without a second fit path.
func (q *Queue) fitsResourcesChecked(j *Job, m *Machine, memory float64, report *targetFit) bool {
	return report.check(sharedHostJobFits(j, m), "shared host profile") &&
		report.check(sharedInputCacheReason(j.Spec, m, j.State != "queued") == "", "shared input cache") &&
		report.check(q.diskHeadroomReason(j, m) == "", "disk headroom") &&
		fitsTargetResourcesChecked(j, m, memory, report)
}

// Shared target eligibility without the disk check. Storage diagnostics must
// evaluate a shortage instead of discarding its host because of that shortage.
func fitsTargetResourcesChecked(j *Job, m *Machine, memory float64, report *targetFit) bool {
	return report.check(toolsFit(j, m), "tools") &&
		report.check(groupFits(j, m), "card group") &&
		report.check(jobTargetMatches(j, m), "target") &&
		report.check(nativeNetworkFits(j, m), "native network isolation") &&
		report.check(j.MemoryEnvelope == nil || j.MemoryEnvelope.Refusal == "", "memory envelope") &&
		report.check(!pooledMemory(j) || !memoryPools(j).capacityWait(), "memory_capacity") &&
		report.check(!m.Recovering, "recovering") &&
		report.check(deviceAllowed(j, m), "device") &&
		report.check(j.Spec.Needs.cpuOnly() || m.GPU != "cpu" || j.Spec.cpuFallback(), "platform") &&
		report.check(cpuFits(j, m), "cores") &&
		report.check(!cancelled(j), "cancelled") &&
		report.check(!availabilityBlocked(m), "availability") &&
		report.check(capabilityFits(j, m), "hardware capacity") &&
		report.check(extensionCanRun(j, m), "extension") &&
		report.check(j.Spec.Needs.cpuOnly() || inventoryWaitingReason(m) == "", "device inventory") &&
		report.check(j.Spec.Needs.cpuOnly() || m.MemoryError == "", "GPU memory telemetry") &&
		report.check(!m.Gone, "gone") && report.check(!m.Leaving, "leaving") &&
		report.check(!needsNASCheckpoint(j) || !m.CheckpointUnavailable, "checkpoint") &&
		report.check(memory >= j.Spec.Needs.MemoryGB, "GPU memory") &&
		report.check(machineAllowed(j.Spec.AllowedMachines, m.ID) || !j.Spec.hardHostPin(), "allow-list") &&
		report.check(!contains(j.Spec.ExcludedMachines, m.ID) || !j.Spec.hardHostPin(), "excluded_machines") &&
		report.check(j.Spec.platformFits(m.GPU), "platform") &&
		report.check(environmentCanRun(j, m), "environment")
}

// Spread across cards only work that no single card of the host can hold.
// Model-server and extension-check jobs keep one card.
func groupFits(j *Job, m *Machine) bool {
	return len(m.groupMembers) == 0 || !j.Spec.Needs.cpuOnly() && j.Spec.Needs.MemoryGB > m.groupFloorGB && j.Spec.Needs.Model == "" && j.Spec.ExtensionCheck == nil
}

func affinity(j *Job, m *Machine) int {
	n := 0
	if j.Spec.Needs.Model != "" && slices.Contains(m.Models, j.Spec.Needs.Model) {
		n++
	}
	if j.Spec.Needs.Model != "" && !slices.Contains(m.Models, j.Spec.Needs.Model) && slices.Contains(m.CachedModels, j.Spec.Needs.Model) {
		n++
	}
	if j.Spec.Environment.Key() != "" && environmentReady(j, m) {
		n++
	}
	if len(j.Spec.SharedInputs) > 0 {
		ready := true
		for _, input := range j.Spec.SharedInputs {
			ready = ready && slices.Contains(m.CachedSharedInputs, input.key())
		}
		if ready {
			n++
		}
	}
	// Tie-break only: prefer work whose declared snapshots this host holds.
	if len(j.Spec.ModelSnapshots) > 0 {
		held := true
		for _, s := range j.Spec.ModelSnapshots {
			held = held && slices.Contains(m.ModelSnapshots, snapshotIdentity(s))
		}
		if held {
			n++
		}
	}
	return n
}
func beforeWithinTier(a, b *Job, m *Machine) bool {
	if affinity(a, m) != affinity(b, m) {
		return affinity(a, m) > affinity(b, m)
	}
	if modelLoaded(a, m) != modelLoaded(b, m) {
		return modelLoaded(a, m)
	}
	if a.Spec.Deadline != nil && b.Spec.Deadline == nil {
		return true
	}
	if a.Spec.Deadline == nil && b.Spec.Deadline != nil {
		return false
	}
	if a.Spec.Deadline != nil && !a.Spec.Deadline.Equal(*b.Spec.Deadline) {
		return a.Spec.Deadline.Before(*b.Spec.Deadline)
	}
	if a.Front != b.Front {
		return a.Front > b.Front
	}
	if !a.Queued.Equal(b.Queued) {
		return a.Queued.Before(b.Queued)
	}
	return a.ID < b.ID
}

func expired(t *time.Time, now time.Time) bool { return t != nil && !now.Before(*t) }

func modelLoaded(j *Job, m *Machine) bool {
	return j.Spec.Needs.Model != "" && slices.Contains(m.Models, j.Spec.Needs.Model)
}

// Extension checks have no job-level Environment name. Explain the frozen
// preparation identity, including a negative-cached failure, instead of an
// empty software label that suggests a build is still making progress.
func environmentWaitingReason(j *Job, m *Machine) string {
	label := j.Spec.Environment.Key()
	if e := qualifiedExtension(j, m); e != nil {
		label = extensionKey(*e)
		key := extensionPreparationKey(*e, m)
		for _, r := range m.EnvironmentReports {
			if r.Key == key && (r.State == "failed" || r.State == "uploading") {
				cause := r.Error
				if cause == "" {
					cause = "previous preparation failed; explicit setup required"
				}
				return "environment preparation blocked: " + label + ": " + cause
			}
		}
	}
	if label == "" {
		label = j.Spec.workType()
	}
	return "building environment: " + label
}
