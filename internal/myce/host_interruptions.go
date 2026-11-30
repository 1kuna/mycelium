package myce

import "time"

// Count interruptions per observed attempt-second on each physical host.
// Successful work contributes exposure with no interruption. An idle or
// sleeping machine contributes no exposure, and concurrent jobs contribute
// separately because one host interruption can affect each of them.
type hostInterruptions struct {
	Seconds float64 `json:"seconds"`
	Count   uint64  `json:"count"`
}

func (q *Queue) recordHostRun(j *Job, end time.Time, interrupted bool) {
	m := q.s.Machines[j.Machine]
	if m == nil || m.Session != j.Session || j.StartedAt == nil {
		return
	}
	exposure := end.Sub(*j.StartedAt).Seconds()
	if !validRate(exposure) {
		return
	}
	if q.s.HostInterruptions == nil {
		q.s.HostInterruptions = map[string]hostInterruptions{}
	}
	id := hostID(m)
	history := q.s.HostInterruptions[id]
	history.Seconds += exposure
	if interrupted {
		history.Count++
	}
	q.s.HostInterruptions[id] = history
}

func (q *Queue) interruptionAdjustedSeconds(j *Job, m *Machine, seconds float64) float64 {
	h := q.s.HostInterruptions[hostID(m)]
	if j.Spec.Resumable || h.Count == 0 || h.Seconds <= 0 || !validRate(seconds) {
		return seconds
	}
	// Rate times run length estimates interruptions. Each loses half of
	// that run on average for uniformly distributed interruptions.
	return seconds + (float64(h.Count)/h.Seconds*seconds)*(seconds/2)
}
