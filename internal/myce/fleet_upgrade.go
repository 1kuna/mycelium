package myce

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"time"
)

// The approved release is the target. These records authorize one replacement
// of a specific process and retain its failure, if any, until the process or
// target changes. Workers without an issued instruction need no update state.
type fleetUpdate struct {
	FleetUpdateResult
	Operation string    `json:"operation"`
	Host      string    `json:"host"`
	Session   string    `json:"session"`
	PID       int       `json:"pid"`
	Release   string    `json:"release"`
	SHA256    string    `json:"sha256"`
	Until     time.Time `json:"until"`
}

type FleetUpdateResult struct {
	Failure            string                   `json:"failure,omitempty"`
	AuthorizationCause string                   `json:"authorization_cause,omitempty"`
	StorageFailure     *StoragePreflightFailure `json:"storage_failure,omitempty"`
	StorageWarning     *StoragePreflightFailure `json:"storage_warning,omitempty"`
}

type FleetUpgradeStatus struct {
	Release string                `json:"release"`
	Queue   FleetServiceVersion   `json:"queue"`
	Workers []FleetServiceVersion `json:"workers"`
}

type FleetServiceVersion struct {
	Host    string `json:"host,omitempty"`
	Machine string `json:"machine,omitempty"`
	Version string `json:"version,omitempty"`
	Reason  string `json:"reason,omitempty"` // Empty when running the target.
	FleetUpdateResult
}

// One release of read compatibility. Retire the old operation and its queued
// probes, and release only drains its exact receipt still owns.
type retiredFleetUpgrade struct {
	Hosts []struct {
		Host       string          `json:"host"`
		Owned      bool            `json:"owned"`
		Policy     HostMaintenance `json:"policy"`
		StartProbe string          `json:"start_probe"`
	} `json:"hosts"`
}

func (q *Queue) retireFleetUpgrade() {
	old := q.s.RetiredFleetUpgrade
	if old == nil {
		return
	}
	for _, h := range old.Hosts {
		if j := q.s.Jobs[h.StartProbe]; j != nil && j.State == "queued" && j.Attempt == 0 {
			q.cancelJob(j)
		}
		if h.Owned && !q.hostResumeExclusion(h.Host).Active {
			_ = q.releaseHostDrain(h.Host, h.Policy.DrainOwner, h.Policy.UpdatedAt)
		}
	}
	q.s.RetiredFleetUpgrade = nil
}

type fleetQueueRuntime struct {
	Session            string
	Host               string
	OS                 string
	Arch               string
	Proof              *FleetRuntimeProof
	healthySince       time.Time
	instructionWaiting bool
}

type FleetUpgradeAck struct {
	AuthorizationCause string                   `json:"authorization_cause,omitempty"`
	StorageWarning     *StoragePreflightFailure `json:"storage_warning,omitempty"`
	StorageFailure     *StoragePreflightFailure `json:"storage_failure,omitempty"`
	Runtime            *FleetRuntimeProof       `json:"runtime,omitempty"`
	Revision           int                      `json:"revision"`
	Operation          string                   `json:"operation"`
	Host               string                   `json:"host"`
	Machine            string                   `json:"machine"`
	Session            string                   `json:"session"`
	Phase              string                   `json:"phase"`
	Failure            string                   `json:"failure,omitempty"`
}

// The existing helper budget covers transfer, service restart and readiness.
const fleetStepTimeout = 15 * time.Minute
const fleetInstructionRevision = 1 // Adjacent-release helper wire format.

func fleetError(code string) error { return &HTTPError{Status: 409, Code: code, Message: code} }

func cloneFleetProof(p *FleetRuntimeProof) *FleetRuntimeProof {
	if p == nil {
		return nil
	}
	out := *p
	if p.Adoption != nil {
		v := *p.Adoption
		v.Attempts = slices.Clone(v.Attempts)
		out.Adoption = &v
	}
	if p.InstalledSlot != nil {
		slot := *p.InstalledSlot
		out.InstalledSlot = &slot
	}
	return &out
}

func fleetProofReady(p *FleetRuntimeProof) bool { return fleetProofFailure(p) == "" }

type fleetCandidate struct {
	host, machine string
	proof         *FleetRuntimeProof
	artifact      ReleaseArtifact
	reason        string
}

func (q *Queue) queueFleetCandidate(runtime *fleetQueueRuntime) fleetCandidate {
	c := fleetCandidate{machine: "@queue", reason: "queue_runtime_unavailable"}
	if runtime != nil {
		c.host, c.proof = runtime.Host, runtime.Proof
		if c.proof == nil || c.proof.Session != runtime.Session {
			return c
		}
		c = q.fleetReleaseCandidate(c, runtime.OS, runtime.Arch)
		if c.reason == "" && (runtime.healthySince.IsZero() || c.proof.ObservedAt.Sub(runtime.healthySince) < fleetStableFor) {
			c.reason = "waiting_for_stable_queue_health"
		}
	}
	return c
}

func (q *Queue) workerFleetCandidate(m *Machine, queue fleetCandidate) fleetCandidate {
	c := fleetCandidate{host: hostID(m), machine: m.ID, proof: m.Fleet}
	if m.CapabilityProfile == nil {
		c.reason = "worker_runtime_unavailable"
	} else {
		c = q.fleetReleaseCandidate(c, m.CapabilityProfile.OS, m.CapabilityProfile.Arch)
	}
	if m.Leaving || m.Recovering {
		c.reason = "worker_leaving_or_recovering"
	} else if q.unreported[m.ID] || !q.workerFresh(m, q.clock.Now()) {
		c.reason = "waiting_for_worker_checkin"
	} else if m.Fleet != nil && m.Fleet.Session != m.Session {
		c.reason = "waiting_for_current_worker_session_proof"
	}
	if c.reason != "update_available" {
		return c
	}
	if queue.reason != "" {
		c.reason = "waiting_for_queue_target"
	} else if _, pending := q.s.WorkerHandovers[m.ID]; pending {
		c.reason = "waiting_for_execution_custody"
	} else if reason := q.fleetAdoptionReason(m); reason != "" {
		c.reason = reason
	}
	return c
}

// Compare exact running bytes. A verified publisher and a fresh proof are
// required to replace a process; neither a downgrade nor a same-version swap
// is managed by this path.
func (q *Queue) fleetReleaseCandidate(c fleetCandidate, goos, arch string) fleetCandidate {
	c.reason = "release_approval_unavailable"
	release := q.s.EnrollmentRelease
	if release == nil || len(release.SignedRelease) == 0 || !bytes.Equal(release.PublisherKey, q.s.EnrollmentReleaseKey) {
		return c
	}
	c.reason = "release_platform_unavailable"
	a, err := release.Manifest.Select(goos, arch)
	if err != nil {
		return c
	}
	c.artifact = a
	if !q.fleetProofFresh(c.proof) {
		c.reason = "runtime_proof_stale"
		if reason := fleetProofFailure(c.proof); reason != "" {
			c.reason = reason
		}
		return c
	}
	switch {
	case CheckReleaseUpgrade(release.Manifest.Version, c.proof.Version, c.proof.SHA256 == a.SHA256) != nil:
		c.reason = "release_downgrade_or_hash_mismatch"
	case c.proof.Version == release.Manifest.Version:
		c.reason = ""
	default:
		c.reason = "update_available"
	}
	return c
}

func (q *Queue) fleetCandidateFor(host, machine string, runtime *fleetQueueRuntime) fleetCandidate {
	queue := q.queueFleetCandidate(runtime)
	if machine == "@queue" {
		if host == queue.host {
			return queue
		}
		return fleetCandidate{}
	}
	if m := q.s.Machines[machine]; m != nil && m.Replacement == nil && host == hostID(m) {
		return q.workerFleetCandidate(m, queue)
	}
	return fleetCandidate{}
}

func (u fleetUpdate) sameProcess(p *FleetRuntimeProof) bool {
	return p != nil && u.Session == p.Session && u.PID == p.PID
}

func (u fleetUpdate) active(now time.Time) bool {
	return u.Operation != "" && u.Failure == "" && now.Before(u.Until)
}

func (q *Queue) fleetCandidateWaiting(c fleetCandidate) bool {
	if c.reason != "update_available" {
		return false
	}
	u := q.s.FleetUpdates[c.machine]
	same := u.matches(c, q.s.EnrollmentRelease)
	now := q.clock.Now()
	if u.active(now) {
		return same
	}
	// The helper's own deadline also paces retries on the same process.
	// An offline worker whose helper never ran can retry on rejoining.
	return !same || !now.Before(u.Until)
}

func (u fleetUpdate) matches(c fleetCandidate, release *EnrollmentRelease) bool {
	return release != nil && u.Host == c.host && u.sameProcess(c.proof) &&
		u.Release == release.Manifest.Version && u.SHA256 == c.artifact.SHA256
}

func (q *Queue) fleetInstruction(c fleetCandidate, session string) FleetUpdateInstruction {
	u := q.s.FleetUpdates[c.machine]
	release := q.s.EnrollmentRelease
	if c.reason != "update_available" || u.Session != session || !u.active(q.clock.Now()) || !u.matches(c, release) {
		return FleetUpdateInstruction{}
	}
	return FleetUpdateInstruction{AuthorizationDiagnostics: true, StorageDiagnostics: true, StorageWarnings: true,
		Revision: fleetInstructionRevision, Operation: u.Operation, Host: c.host, Machine: c.machine, Session: session,
		Release: *release, PublisherKey: bytes.Clone(release.PublisherKey)}
}

func (q *Queue) issueFleetInstruction(host, machine, session string) FleetUpdateInstruction {
	c := q.fleetCandidateFor(host, machine, q.fleetQueueSnapshot())
	if !q.fleetCandidateWaiting(c) || c.proof.Session != session {
		return FleetUpdateInstruction{}
	}
	if !q.s.FleetUpdates[machine].active(q.clock.Now()) {
		if q.s.FleetUpdates == nil {
			q.s.FleetUpdates = make(map[string]fleetUpdate)
		}
		q.s.FleetUpdates[machine] = fleetUpdate{Operation: ID(), Host: host, Session: session, PID: c.proof.PID,
			Release: q.s.EnrollmentRelease.Manifest.Version, SHA256: c.artifact.SHA256, Until: q.clock.Now().Add(fleetStepTimeout)}
	}
	return q.fleetInstruction(c, session)
}

func (q *Queue) authorizeFleetUpdateProof(operation, host, machine, session string) (*FleetRuntimeProof, error) {
	u := q.s.FleetUpdates[machine]
	c := q.fleetCandidateFor(host, machine, q.fleetQueueSnapshot())
	if c.reason != "update_available" || u.Operation != operation || u.Host != host || u.Session != session ||
		!u.active(q.clock.Now()) || !u.matches(c, q.s.EnrollmentRelease) {
		return nil, fleetError("fleet_instruction_stale")
	}
	return cloneFleetProof(c.proof), nil
}

func (q *Queue) AckFleetUpgrade(ack FleetUpgradeAck, requestContexts ...context.Context) error {
	return q.updateRequest(requestContext(requestContexts), func() error {
		u := q.s.FleetUpdates[ack.Machine]
		if ack.Revision != fleetInstructionRevision || u.Operation == "" || u.Operation != ack.Operation ||
			u.Host != ack.Host || u.Session != ack.Session || !u.active(q.clock.Now()) {
			return fleetError("fleet_ack_stale")
		}
		switch ack.Phase {
		case "prepared", "installed":
			return nil
		case "restarting":
			if ack.Machine != "@queue" {
				m := q.s.Machines[ack.Machine]
				if m == nil || hostID(m) != u.Host || m.Session != u.Session || !u.sameProcess(m.Fleet) || q.fleetAdoptionReason(m) != "" {
					return fleetError("fleet_takeover_unconfirmed")
				}
				q.beginWorkerHandover(m)
			}
			u.StorageWarning = sanitizeStorageFailure(ack.StorageWarning)
		case "failed":
			u.Failure = fleetFailureCode(ack.Failure)
			u.AuthorizationCause = safeFleetAuthorizationCause(ack.AuthorizationCause)
			u.StorageFailure = fleetStorageFailure(u.Failure, ack.StorageFailure)
		default:
			return errors.New("invalid fleet acknowledgement")
		}
		q.s.FleetUpdates[ack.Machine] = u
		return nil
	})
}

func (q *Queue) maintainFleetUpdates() {
	if len(q.s.FleetUpdates) == 0 {
		return
	}
	runtime := q.fleetQueueSnapshot()
	for machine, u := range q.s.FleetUpdates {
		var proof *FleetRuntimeProof
		if machine == "@queue" {
			if runtime != nil {
				proof = runtime.Proof
			}
		} else if m := q.s.Machines[machine]; m != nil && m.Replacement == nil && hostID(m) == u.Host {
			proof = m.Fleet
		} else {
			delete(q.s.FleetUpdates, machine)
			continue
		}
		if q.fleetProofFresh(proof) && !u.sameProcess(proof) {
			delete(q.s.FleetUpdates, machine)
		} else if u.Failure == "" && !u.active(q.clock.Now()) {
			u.Failure = "update_not_verified"
			q.s.FleetUpdates[machine] = u
		}
	}
}

func (q *Queue) fleetUpgradeStatus() *FleetUpgradeStatus {
	release := q.s.EnrollmentRelease
	if release == nil {
		return nil
	}
	queue := q.queueFleetCandidate(q.fleetQueueSnapshot())
	out := &FleetUpgradeStatus{Release: release.Manifest.Version, Queue: q.fleetServiceVersion(queue), Workers: []FleetServiceVersion{}}
	for _, m := range q.s.Machines {
		if m.Replacement != nil {
			continue
		}
		row := q.fleetServiceVersion(q.workerFleetCandidate(m, queue))
		if row.Version == "" && m.Release != nil {
			row.Version = m.Release.Version
		}
		out.Workers = append(out.Workers, row)
	}
	slices.SortFunc(out.Workers, func(a, b FleetServiceVersion) int { return strings.Compare(a.Machine, b.Machine) })
	return out
}

func (q *Queue) fleetServiceVersion(c fleetCandidate) FleetServiceVersion {
	row := FleetServiceVersion{Host: c.host, Machine: c.machine, Reason: c.reason}
	if c.proof != nil {
		row.Version = c.proof.Version
	}
	u := q.s.FleetUpdates[c.machine]
	sameTarget := u.Release == q.s.EnrollmentRelease.Manifest.Version && u.SHA256 == c.artifact.SHA256
	if sameTarget && (u.sameProcess(c.proof) || c.proof == nil) {
		row.FleetUpdateResult = u.FleetUpdateResult
	}
	if row.Reason == "update_available" {
		switch {
		case u.active(q.clock.Now()) && !u.matches(c, q.s.EnrollmentRelease):
			row.Reason = "waiting_for_previous_update"
		case u.active(q.clock.Now()):
			row.Reason = "update_in_progress"
		case row.Failure != "":
			row.Reason = "update_failed"
		}
	}
	return row
}
