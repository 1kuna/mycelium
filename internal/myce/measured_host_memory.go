package myce

// idleMemoryBurst measures only variation above typical idle use. The live
// physical reading already excludes the OS, services and other resident owners.
func idleMemoryBurst(w ExternalMemoryWindow, role string) float64 {
	baseline := w.P50GB
	if role == hostRoleServices {
		baseline = w.P95GB
	}
	return max(0, w.MaxGB-baseline)
}

// Whole-host quiescence is independent of process RSS attribution. A worker
// asserts local zero custody; the queue excludes every outstanding owner and
// legacy sibling. Never infer idle from a reservation or an absent RSS sample.
func (q *Queue) hostMemoryQuiescent(m *Machine) bool {
	o := m.MemoryObservation
	if !validHostMemoryObservation(o) || o.AttributionUnknown || m.Recovering || hostPreparing(m) ||
		o.BaselineVersion != 1 || !o.Quiescent || !m.HostMemoryMeasured || m.HostMemoryError != "" ||
		len(q.hostObligations(hostID(m))) != 0 {
		return false
	}
	for _, other := range q.s.Machines {
		if other.ID != m.ID && hostID(other) == hostID(m) && !other.Gone && other.Replacement == nil {
			return false
		}
	}
	return true
}
