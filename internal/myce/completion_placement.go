package myce

import (
	"fmt"
)

// Placement learns from its own accepted work (MY-31, MY-49). A duration
// ranks placements without granting resources, slots or a deadline.
type completionEstimate struct {
	group   string
	seconds float64
	work    string
}

func (e completionEstimate) reason() string {
	return fmt.Sprintf("last accepted duration %.2fs on this target", e.seconds)
}

// estimateCompletion is this kind of work's last accepted duration on m, keyed
// exactly as recordWorkObservation records it.
func (q *Queue) estimateCompletion(j *Job, m *Machine) (completionEstimate, bool) {
	if j.State == "queued" && j.Spec.Resumable && j.Attempt > 0 {
		return completionEstimate{}, false
	}
	candidates := []*Job{j}
	if j.Spec.extensionJob() {
		candidates = extensionJobs(j, m, true)
	} else if !plainCommandWork(j.Spec) {
		return completionEstimate{}, false
	}
	for _, candidate := range candidates {
		copy := *candidate
		copy.Machine, copy.Session = m.ID, m.Session
		copy.AllocatedDevices = nil
		if m.Devices != nil && !copy.Spec.Needs.cpuOnly() {
			copy.AllocatedDevices = []string{m.Device}
		}
		key, reason := q.workObservationKey(&copy)
		if key == nil || reason != "" {
			continue
		}
		if seconds, ok := q.lastAcceptedSeconds(key); ok {
			return completionEstimate{group: identityHash([]any{key.Work, key.ExtensionDigest, key.Reference}), seconds: seconds, work: key.Work}, true
		}
	}
	return completionEstimate{}, false
}
