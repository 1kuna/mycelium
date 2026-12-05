package myce

func targetDevice(m *Machine) string {
	if m.Devices != nil {
		return m.Device
	}
	return ""
}

// planBatchReleases makes room for the waiting set: production preparation
// first, then one release plan per target for the batch winner there.
func (q *Queue) workerBatchIdleExcept(m *Machine, own *HostRelease) bool {
	if m.Gone || m.Leaving || q.unreported[m.ID] {
		return false
	}
	for _, j := range q.liveJobs() {
		if own != nil && j.ID == own.Job && j.Machine == own.Machine && j.Session == own.Session && j.Attempt == own.Attempt {
			continue
		}
		if batchOnTarget(j, m) && batchReservesCapacity(j) {
			return false
		}
	}
	for _, r := range q.s.HostReleases {
		if own != nil && releaseKey(r) == releaseKey(*own) {
			continue
		}
		if q.batchReleaseOnTarget(r, m) {
			return false
		}
	}
	return true
}
