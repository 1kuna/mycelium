package myce

import "time"

func (q *Queue) fitsWithoutHostMemory(j *Job, m *Machine, memory float64) bool {
	for _, candidate := range extensionJobs(j, m, true) {
		if q.fitsResources(candidate, m, memory) {
			return true
		}
	}
	return false
}
func (q *Queue) fitsResources(j *Job, m *Machine, memory float64) bool {
	return sharedHostJobFits(j, m) && sharedInputCacheReason(j.Spec, m, j.State != "queued") == "" &&
		q.diskHeadroomReason(j, m) == "" && fitsTargetResources(j, m, memory)
}

// Memory sizing changes only the memory vector/envelope. These structural
// eligibility predicates are identical before and after it.
func memorySizingTargetFits(j *Job, m *Machine) bool {
	return sharedInputsFit(j.Spec, m) && memorySizingTargetShapeFits(j, m)
}

func memorySizingTargetShapeFits(j *Job, m *Machine) bool {
	return jobTargetShapeMatches(j, m) && deviceAllowed(j, m) && j.Spec.platformFits(m.GPU)
}

// Shared target eligibility without the disk check. Storage diagnostics must
// evaluate a shortage instead of discarding its host because of that shortage.
func fitsTargetResources(j *Job, m *Machine, memory float64) bool {
	return !deviceFaultHostExcluded(j, m) &&
		toolsFit(j, m) &&
		groupFits(j, m) &&
		jobTargetMatches(j, m) &&
		nativeNetworkFits(j, m) &&
		(j.MemoryEnvelope == nil || j.MemoryEnvelope.Refusal == "") &&
		!m.Recovering &&
		deviceAllowed(j, m) &&
		(j.Spec.Needs.cpuOnly() || m.GPU != "cpu" || j.Spec.cpuFallback()) &&
		cpuFits(j, m) &&
		!cancelled(j) &&
		!availabilityBlocked(m) &&
		capabilityFits(j, m) &&
		extensionCanRun(j, m) &&
		(j.Spec.Needs.cpuOnly() || inventoryWaitingReason(m) == "") &&
		(j.Spec.Needs.cpuOnly() || m.MemoryError == "") &&
		!m.Gone &&
		!m.Leaving &&
		(!needsNASCheckpoint(j) || !m.CheckpointUnavailable) &&
		memory >= j.Spec.Needs.MemoryGB &&
		(machineAllowed(j.Spec.AllowedMachines, m.ID) || !j.Spec.hardHostPin()) &&
		(!contains(j.Spec.ExcludedMachines, m.ID) || !j.Spec.hardHostPin()) &&
		j.Spec.platformFits(m.GPU) &&
		environmentCanRun(j, m)
}

// Spread across cards only work that no single card of the host can hold.
// Extension-check jobs keep one card.
func groupFits(j *Job, m *Machine) bool {
	return len(m.groupMembers) == 0 || !j.Spec.Needs.cpuOnly() && j.Spec.Needs.MemoryGB > m.groupFloorGB && j.Spec.ExtensionCheck == nil
}

func expired(t *time.Time, now time.Time) bool { return t != nil && !now.Before(*t) }
