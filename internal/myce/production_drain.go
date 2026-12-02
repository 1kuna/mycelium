package myce

import (
	"fmt"
	"slices"
)

// productionDemand is one thing that would fail if every host able to start it
// were drained: a queued production job whose start deadline makes an
// all-drained host set a failure ("no eligible host is enabled"), or a
// production stage declared with after: that will get that deadline when its
// upstream releases it (#1374).
type productionDemand struct {
	job   *Job
	label string
}

func (q *Queue) productionDemands() []productionDemand {
	var out []productionDemand
	for _, j := range q.liveJobs() {
		// Dependency readiness is not required: a pipeline submitted ahead of
		// time fails at its first ready stage if its hosts were drained
		// meanwhile. A blocked stage has no start deadline yet, but its
		// placement fields are known, so it counts now. Upstream
		// failure or cancellation settles it to failed or cancelled in the same
		// transaction, which ends the protection.
		if j.State == "queued" && j.Attempt == 0 && j.Spec.Priority == "production" && (j.Spec.StartBy != nil || j.Spec.After != nil) && !cancelled(j) {
			label := fmt.Sprintf("queued production job %s (project %s)", j.ID, j.Spec.Project)
			if j.Spec.After != nil && !dependencyReady(j) {
				label = fmt.Sprintf("production stage %s (project %s, waiting on after: %s)", j.ID, j.Spec.Project, j.Spec.After.Job)
			}
			out = append(out, productionDemand{job: j, label: label})
		}
	}
	return out
}

// productionDrainBlocker names open production work that draining host would
// leave without any enabled host able to start it, or returns "". A drain owned
// by the running fleet upgrade counts as enabled: that work waits for the host
// to return instead of failing (see allStartHostsDisabled).
func (q *Queue) productionDrainBlocker(host string) string {
	for _, d := range q.productionDemands() {
		eligible := q.startEligibleHosts(d.job)
		if !slices.Contains(eligible, host) || !q.variantsHostSupported(d.job, host) {
			continue
		}
		other := false
		for _, h := range eligible {
			if h != host && (!q.maintenanceBlocked(h) || q.fleetDrainTemporary(h)) {
				other = true
				break
			}
		}
		if !other {
			return fmt.Sprintf("%s has no other enabled host that can start it", d.label)
		}
	}
	return ""
}
