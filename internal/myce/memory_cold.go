package myce

// unmeasuredRAM is an offer with no measured size: no window, no raise and
// no measured floor.
func unmeasuredRAM(j *Job) bool {
	ram := memoryPools(j).RAM
	return pooledMemory(j) && ram.Evidence.Level == "unknown" && !validRate(ram.PriorPeakGB)
}

// darwinColdWait lets a macOS host take one unmeasured job at a time. Nothing
// bounds the combined growth of several unknowns there, so the next one
// starts only after the previous one has reported a memory sample.
func (q *Queue) darwinColdWait(j *Job, m *Machine) string {
	if machineTarget(m).OS != "darwin" || !unmeasuredRAM(j) {
		return ""
	}
	for _, o := range q.hostObligations(hostID(m)) {
		r := o.Result
		if o.Preparation || r.ID == j.ID {
			continue
		}
		other := q.s.Jobs[r.ID]
		if other == nil || other.Attempt != r.Attempt || !unmeasuredRAM(other) {
			continue
		}
		var sample *MemoryShadowAttempt
		if owner := q.s.Machines[r.Machine]; owner != nil {
			sample = sampledPoolAttempt(owner, "ram", r.Execution, r.Session)
		}
		if sample == nil || sample.FootprintGB == nil {
			return "an earlier unmeasured job on this host has no memory sample yet"
		}
	}
	return ""
}
