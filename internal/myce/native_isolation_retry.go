package myce

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// NativeIsolationRefusal is the last confirmed prelaunch refusal for a job on
// one physical host. A reconnect changes worker custody, not this evidence.
type NativeIsolationRefusal struct {
	Check   string    `json:"check,omitempty"`
	Machine string    `json:"machine"`
	Attempt int       `json:"attempt"`
	At      time.Time `json:"at"`
}

func (r NativeIsolationRefusal) reason() string {
	if message := nativeIsolationRefusalMessage(r.Check); message != "" {
		return r.Check + ": " + message
	}
	return launchPredicateMessages[nativeIsolationSetup]
}

func nativeIsolationRefusalDetails(j *Job) string {
	lines := make([]string, 0, len(j.NativeIsolationRefusals))
	for _, host := range slices.Sorted(maps.Keys(j.NativeIsolationRefusals)) {
		r := j.NativeIsolationRefusals[host]
		lines = append(lines, fmt.Sprintf("%s (attempt %d): %s", host, r.Attempt, r.reason()))
	}
	return strings.Join(lines, "; ")
}

func nativeIsolationHostHold(j *Job, m *Machine) *Hold {
	host := hostID(m)
	if r, ok := j.NativeIsolationRefusals[host]; ok {
		h := newHold(nativeIsolationSetup, r.reason())
		h.Scope = host
		h.Reason = fmt.Sprintf("%s refused isolation setup: %s", host, r.reason())
		return h
	}
	return nil
}

func (q *Queue) recordNativeIsolationRefusal(j *Job, r Result) {
	host := q.executionHost(r.Machine)
	if p := j.Placement; p != nil && p.Attempt == r.Attempt && p.Host != "" {
		host = p.Host
	}
	if j.NativeIsolationRefusals == nil {
		j.NativeIsolationRefusals = make(map[string]NativeIsolationRefusal)
	}
	j.NativeIsolationRefusals[host] = NativeIsolationRefusal{Check: j.ExecutionCause.LaunchRefusal, Machine: r.Machine, Attempt: r.Attempt, At: q.clock.Now()}
}

// A busy host or one still qualifying a compatible extension is a route.
// Use the existing permanent-capacity view so that temporary load does not
// turn a host-local refusal into an operator pause.
func (q *Queue) nativeIsolationAlternative(j *Job) bool {
	probe := *j
	probe.State = "queued"
	alternate := false
	q.evaluateTargets(&probe, func(fit targetFit, candidate *Job, target *Machine) bool {
		live := q.s.Machines[target.ID]
		if _, refused := j.NativeIsolationRefusals[hostID(target)]; refused || fit.excluded || live == nil ||
			!q.hostSessionOpen(live, live.Session) || !q.structuralDemandPolicyIgnoringMaintenance(candidate, target) ||
			workerMemoryHold(target) != nil || candidate.Spec.warmPieces() && warmWorkerRefusal(candidate, target) != "" ||
			!candidate.Spec.Needs.cpuOnly() && q.deviceAdmissionBlocked(target) {
			return true
		}
		alternate = fit.failures == 0 || fit.failures == 1 && fit.first == "shared input cache" && target.SharedInputCache == nil
		if !alternate && fit.first == "extension" {
			state, _ := q.resolveQualification(&probe, target)
			alternate = state != "unavailable"
		}
		return !alternate
	})
	return alternate
}

func (q *Queue) maintainNativeIsolationPause(j *Job) {
	owned := j.State == "paused" && j.Pause != nil && j.Pause.Parent == "" && j.Pause.NativeIsolation
	if !owned && (j.State != "queued" || len(j.NativeIsolationRefusals) == 0) {
		return
	}
	if len(j.NativeIsolationRefusals) == 0 || q.nativeIsolationAlternative(j) {
		if owned {
			q.resumeJob(j)
		}
		return
	}
	reason := "no eligible host remains after native isolation setup refusals: " + nativeIsolationRefusalDetails(j)
	if !owned {
		q.pauseJob(j, JobPause{Reason: reason, NativeIsolation: true})
	} else if j.Pause.Reason != reason {
		q.touchJob(j.ID)
		pause := *j.Pause
		pause.Reason = reason
		j.Pause, j.Reason = &pause, reason
	}
}

// A sandboxed native check can verify host-wide confinement. Its success in a
// different workspace cannot verify the original job's paths, grants or device
// mapping. Those require the host operator to clear after checking the repair.
func (r NativeIsolationRefusal) verifiedBy(probe *Job) bool {
	if probe == nil {
		return true // Explicit host operator clear.
	}
	if probe.Machine != r.Machine || probe.StartedAt == nil || !probe.StartedAt.After(r.At) {
		return false
	}
	switch r.Check {
	case "native_isolation_landlock_abi6_required", "native_isolation_confinement_probe_failed",
		"native_isolation_namespace_tools_missing", "native_isolation_namespace_probe_timeout", "native_isolation_namespace_probe_failed":
		return !nativeUnsandboxed(probe)
	case "native_network_unavailable":
		return !nativeUnsandboxed(probe) && probe.Spec.Needs.Network
	case "native_isolation_ephemeral_namespace":
		return probe.Spec.ephemeral()
	default:
		return false
	}
}

func (q *Queue) clearNativeIsolationRefusals(host string, probe *Job) {
	for _, j := range q.liveJobs() {
		if refusal, ok := j.NativeIsolationRefusals[host]; ok && !terminal(j.State) && refusal.verifiedBy(probe) {
			q.touchJob(j.ID)
			delete(j.NativeIsolationRefusals, host)
			q.maintainNativeIsolationPause(j)
		}
	}
}
