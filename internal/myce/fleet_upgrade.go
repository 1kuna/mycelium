package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"
)

// One rollout path (MY-21, MY-35, MY-49), the sequence the per-host release
// rollouts proved: for each host in turn, drain it, wait for its running work,
// let each Mycelium service on it fetch, verify and swap in the approved
// release and restart, check health, resume the drain, then advance. The
// queue's own host goes last. An unhealthy result stops advancement. A worker
// refusal proven to precede replacement can leave that host drained while a
// protocol-compatible rollout continues. The operation lives in queue state.
type FleetUpgradeStatus struct {
	// Host names the one worker host a scoped operation updates (#2140).
	Host      string            `json:"host,omitempty"`
	Urgency   string            `json:"urgency"`
	Operation string            `json:"operation"`
	Release   string            `json:"release"`
	State     string            `json:"state"`
	Hosts     []FleetHostStatus `json:"hosts"`
}
type FleetHostOutcome string

const FleetHostDeferred FleetHostOutcome = "deferred"

type FleetHostStatus struct {
	AuthorizationCause string                   `json:"authorization_cause,omitempty"`
	Outcome            FleetHostOutcome         `json:"outcome,omitempty"`
	DeferredReason     string                   `json:"deferred_reason,omitempty"`
	StorageWarning     *StoragePreflightFailure `json:"storage_warning,omitempty"`
	PlannedStops       []FleetPlannedStop       `json:"planned_stops,omitempty"`
	StorageFailure     *StoragePreflightFailure `json:"storage_failure,omitempty"`
	StopRequests       []FleetStopRequest       `json:"stop_requests,omitempty"`
	Host               string                   `json:"host"`
	Phase              string                   `json:"phase"`
	Wait               string                   `json:"wait,omitempty"`
	TakeoverWait       string                   `json:"takeover_wait,omitempty"` // Most recent natural wait, retained after progress.
	Failure            string                   `json:"failure,omitempty"`
	FailureCode        string                   `json:"failure_code,omitempty"`
	ProgressAt         time.Time                `json:"progress_at"`
}
type fleetUpgrade struct {
	Urgency string `json:"urgency,omitempty"`
	// Scope is the selected worker host of a scoped operation; empty means
	// the whole fleet. Hosts outside it are recorded as skipped, so a queue
	// that predates the field still reads the operation correctly.
	Scope string `json:"scope,omitempty"`
	// Revision stays 1. Helpers fence on operation and session; the field
	// keeps the instruction and acknowledgement wire format unchanged.
	Revision     int                 `json:"revision"`
	Operation    string              `json:"operation"`
	Release      EnrollmentRelease   `json:"release"`
	PublisherKey []byte              `json:"publisher_key"`
	State        string              `json:"state"`
	Hosts        []*fleetUpgradeHost `json:"hosts"`
	CreatedAt    time.Time           `json:"created_at,omitempty"`
}
type fleetUpgradeHost struct {
	StartRevisited     bool        `json:"start_revisited,omitempty"`
	StartBefore        []Execution `json:"start_before,omitempty"`
	StartAccepted      string      `json:"start_accepted,omitempty"`
	StartProbe         string      `json:"start_probe,omitempty"`
	StartIdentity      string      `json:"start_identity,omitempty"`
	StartCapacityUntil *time.Time  `json:"start_capacity_until,omitempty"`
	Takeover           bool        `json:"takeover,omitempty"`
	CriticalStopAt     *time.Time  `json:"critical_stop_at,omitempty"`
	StepAt             time.Time   `json:"step_at,omitempty"`
	HealthSince        time.Time   `json:"health_since,omitempty"`
	HealthIdentity     string      `json:"health_identity,omitempty"`
	FleetHostStatus
	Queue       bool               `json:"queue"`
	QueueDone   bool               `json:"queue_done"`
	WorkerDone  bool               `json:"worker_done"`
	Machine     string             `json:"machine,omitempty"`
	Before      *FleetRuntimeProof `json:"worker_before,omitempty"`
	QueueBefore *FleetRuntimeProof `json:"queue_before,omitempty"`
	Policy      HostMaintenance    `json:"policy"`
	Owned       bool               `json:"owned"`
}

// fleetAbandoned is what remains of operations retired by releases before
// MY-49: only their IDs, so the next upgrade can adopt drains they left.
type fleetAbandoned struct {
	Operation string `json:"operation"`
}

type fleetQueueRuntime struct {
	Session            string
	Host               string
	OS                 string
	Arch               string
	Proof              *FleetRuntimeProof
	instructionWaiting bool
}
type FleetUpgradeRequest struct {
	Urgency string `json:"urgency,omitempty"`
	Release string `json:"release,omitempty"`
	// Host selects one installed worker host. Only its worker service is
	// updated; the queue service and every other host are left untouched.
	Host string `json:"host,omitempty"`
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

// The longest one service update can take: the helper's 10-minute artifact
// transfer, a 3-minute manager restart command and 1-minute readiness wait,
// plus the 30-second stability window, rounded up. A step older than this has
// outlived every bound the helper has, so it died or hung: stop advancing.
const fleetStepTimeout = 15 * time.Minute

func fleetError(code string) error { return &HTTPError{Status: 409, Code: code, Message: code} }

func fleetUrgency(value string) string {
	if value == "" {
		return "normal"
	}
	return value
}

func (q *Queue) fleetUpgradeStatus() *FleetUpgradeStatus {
	u := q.s.FleetUpgrade
	if u == nil {
		return nil
	}
	out := &FleetUpgradeStatus{Host: u.Scope, Urgency: fleetUrgency(u.Urgency), Operation: u.Operation, Release: u.Release.Manifest.Version, State: u.State, Hosts: []FleetHostStatus{}}
	for _, h := range u.Hosts {
		status := h.FleetHostStatus
		status.StopRequests = slices.Clone(status.StopRequests)
		out.Hosts = append(out.Hosts, status)
	}
	return out
}

// StartFleetUpgrade starts a new operation for the approved release. Rerunning
// while one runs returns it unchanged; after it stopped or completed, a rerun
// is a new operation that adopts retained upgrade drains and skips
// services already on the release.
func (q *Queue) StartFleetUpgrade(request FleetUpgradeRequest, requestContexts ...context.Context) (*FleetUpgradeStatus, error) {
	var out *FleetUpgradeStatus
	request.Urgency = fleetUrgency(request.Urgency)
	if request.Urgency != "normal" && request.Urgency != "critical" {
		return nil, &HTTPError{Status: 400, Code: "fleet_urgency_invalid", Message: "fleet urgency must be normal or critical"}
	}
	err := q.updateRequest(requestContext(requestContexts), func() error {
		approved := q.s.EnrollmentRelease
		if approved == nil || len(approved.SignedRelease) == 0 {
			return fleetError("fleet_release_reapproval_required")
		}
		if request.Release != "" && request.Release != approved.Manifest.Version {
			return fleetError("fleet_release_not_approved")
		}
		if !bytes.Equal(approved.PublisherKey, q.s.EnrollmentReleaseKey) {
			return fleetError("fleet_publisher_changed")
		}
		previous := q.s.FleetUpgrade
		if previous != nil && previous.State == "running" {
			if previous.Release.Manifest.Version == approved.Manifest.Version && fleetUrgency(previous.Urgency) == request.Urgency && previous.Scope == request.Host {
				out = q.fleetUpgradeStatus()
				return nil
			}
			return q.fleetOperationRefusal(previous)
		}
		if previous != nil && CheckReleaseUpgrade(approved.Manifest.Version, previous.Release.Manifest.Version, false) != nil {
			return fleetError("fleet_downgrade_refused")
		}
		queue := q.fleetQueueSnapshot()
		if queue == nil || !q.fleetProofFresh(queue.Proof) {
			return q.fleetProofRefusal("fleet_queue_unmanaged")
		}
		a, err := approved.Manifest.Select(queue.OS, queue.Arch)
		if err != nil {
			return fleetError("fleet_queue_target_incompatible")
		}
		if CheckReleaseUpgrade(approved.Manifest.Version, queue.Proof.Version, false, queue.Proof.SHA256 == a.SHA256) != nil {
			return fleetError("fleet_queue_downgrade_refused")
		}
		if request.Host != "" && !q.fleetHostHasWorker(request.Host) {
			return &HTTPError{Status: 409, Code: "fleet_host_no_worker", Message: "host " + request.Host + " has no installed worker; --host selects one worker host (the queue service updates only in a full myce fleet upgrade)"}
		}
		u := &fleetUpgrade{Scope: request.Host, Urgency: request.Urgency, Operation: ID(), Revision: 1, Release: *approved, PublisherKey: bytes.Clone(q.s.EnrollmentReleaseKey), State: "running", CreatedAt: q.clock.Now()}
		byHost := map[string]*fleetUpgradeHost{queue.Host: {FleetHostStatus: FleetHostStatus{Host: queue.Host, Phase: "pending"}, Queue: true, QueueDone: q.fleetCurrent(queue.Proof, queue.OS, queue.Arch)}}
		if request.Host != "" {
			// A scoped operation never replaces the queue service, even on the
			// selected host. The queue's own update stays with a full rollout.
			if queue.Host == request.Host {
				byHost[queue.Host].Queue, byHost[queue.Host].QueueDone = false, false
			} else {
				fleetOutOfScope(byHost[queue.Host], request.Host, previous)
			}
		}
		for _, m := range q.s.Machines {
			if m.Replacement != nil {
				continue
			}
			h := byHost[hostID(m)]
			if h == nil {
				h = &fleetUpgradeHost{FleetHostStatus: FleetHostStatus{Host: hostID(m), Phase: "pending"}}
				byHost[h.Host] = h
			}
			if h.Machine != "" {
				return fleetError("fleet_legacy_siblings")
			}
			h.Machine = m.ID
			if request.Host != "" && h.Host != request.Host {
				fleetOutOfScope(h, request.Host, previous)
				continue
			}
			if reason := q.fleetWorkerFailure(m, approved); reason != "" && request.Host != "" {
				// A scoped request names this worker: report why it cannot be
				// updated now instead of parking it deferred or skipped.
				why := q.fleetProofGap(m.Fleet)
				if reason == "worker_runtime_unavailable" {
					why = q.fleetInitialRuntimeReason(m)
				}
				if why == "" {
					why = reason
				}
				return &HTTPError{Status: 409, Code: "fleet_" + reason, Message: fmt.Sprintf("worker %s on host %s: %s", m.ID, h.Host, why)}
			} else if reason != "" {
				if reason == "worker_runtime_unavailable" && !q.maintenanceBlocked(h.Host) {
					h.Phase, h.Outcome = "deferred", FleetHostDeferred
					h.DeferredReason = q.fleetInitialRuntimeReason(m)
					h.Wait = "managed worker unavailable before update: " + h.DeferredReason + "; will revisit in this operation"
					h.Policy, h.Before, h.ProgressAt = q.s.HostMaintenance[h.Host], cloneFleetProof(m.Fleet), q.clock.Now()
					continue
				}
				if !q.maintenanceBlocked(h.Host) {
					if reason == "worker_unmanaged" {
						return q.fleetProofRefusal("fleet_worker_unmanaged")
					}
					return fleetError("fleet_" + reason)
				}
				// An out-of-service host the operator drained or disabled is
				// left alone, visibly; rerun once it is back.
				h.Phase, h.Failure = "skipped", reason
				h.Wait = "out of service without a usable runtime proof; rerun myce fleet upgrade once it is back"
				continue
			}
			h.WorkerDone = q.fleetCurrent(m.Fleet, m.CapabilityProfile.OS, m.CapabilityProfile.Arch)
			// A stopped start check is not acceptance. Rerunning the same
			// release must prove this worker, even though its bytes are current.
			if h.WorkerDone && previous != nil {
				for _, old := range previous.Hosts {
					if old.Host == h.Host && old.StartIdentity != "" && !old.WorkerDone {
						h.WorkerDone = false
						h.StartIdentity = fleetHealthIdentity(m.Fleet)
					}
				}
			}
		}
		// Abandoned operations' drains belong to this operation now: it
		// verifies those hosts and then resumes them.
		abandoned := map[string]bool{}
		if previous != nil && previous.State != "complete" {
			abandoned[previous.Operation] = true
		}
		if previous != nil {
			for _, old := range previous.Hosts {
				if old.Owned && old.Policy.Mode == "drained" {
					abandoned[old.Policy.DrainOwner] = true
				}
			}
		}
		for _, a := range q.s.FleetSuperseded {
			abandoned[a.Operation] = true
		}
		for _, h := range byHost {
			if policy := q.s.HostMaintenance[h.Host]; policy.Mode == "drained" && policy.DrainOwner != "" && abandoned[policy.DrainOwner] {
				h.Policy, h.Owned = policy, true
			}
			if h.Phase == "pending" && (h.Machine == "" || h.WorkerDone) && (!h.Queue || h.QueueDone) {
				h.Phase, h.Wait = "complete", "already on the release"
				if h.Owned {
					h.Phase, h.Wait = "verified", ""
				}
			}
			u.Hosts = append(u.Hosts, h)
		}
		sort.Slice(u.Hosts, func(i, j int) bool { return u.Hosts[i].Host < u.Hosts[j].Host })
		if !slicesContainsPhase(u.Hosts, "pending") && !slicesContainsPhase(u.Hosts, "verified") && !slicesContainsPhase(u.Hosts, "deferred") {
			u.State = "complete"
		}
		q.s.FleetSuperseded = nil
		q.s.FleetUpgrade = u
		out = q.fleetUpgradeStatus()
		return nil
	}, nil)
	return out, err
}

func (q *Queue) fleetHostHasWorker(host string) bool {
	for _, m := range q.s.Machines {
		if m.Replacement == nil && hostID(m) == host {
			return true
		}
	}
	return false
}

// fleetOutOfScope records a host that a scoped operation leaves alone. It is
// skipped, so no instruction, drain, fence or probe can reach it. A start proof
// the previous operation still owed stays owed: the next full rollout proves
// it exactly as it would have without this operation.
func fleetOutOfScope(h *fleetUpgradeHost, selected string, previous *fleetUpgrade) {
	h.Phase, h.Wait = "skipped", "not selected (--host "+selected+"); services, release and admission policy unchanged"
	if previous == nil {
		return
	}
	for _, old := range previous.Hosts {
		if old.Host != h.Host {
			continue
		}
		if old.StartIdentity != "" && !old.WorkerDone {
			h.StartIdentity = old.StartIdentity
		}
		// Keep a deferred outcome visible in status until a rollout clears it.
		if old.Outcome == FleetHostDeferred {
			h.Outcome, h.DeferredReason, h.FailureCode = old.Outcome, old.DeferredReason, old.FailureCode
		}
	}
}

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

// fleetCurrent reports a service already running the operation's release.
func (q *Queue) fleetCurrent(p *FleetRuntimeProof, goos, arch string) bool {
	release := q.s.EnrollmentRelease
	if u := q.s.FleetUpgrade; u != nil && u.State == "running" {
		release = &u.Release
	}
	if p == nil || release == nil {
		return false
	}
	a, err := release.Manifest.Select(goos, arch)
	return err == nil && p.Version == release.Manifest.Version && p.SHA256 == a.SHA256
}

func (q *Queue) fleetWorkerFailure(m *Machine, release *EnrollmentRelease) string {
	if m == nil || m.Fleet == nil || m.Fleet.ObservedAt.IsZero() || m.CapabilityProfile == nil {
		return "worker_unmanaged"
	}
	// A once-managed service can temporarily stop proving health. Missing or
	// malformed identity/protocol evidence is still unmanaged, not deferrable.
	managed := *m.Fleet
	managed.ServiceHealthy, managed.RunnerSmoke = true, true
	if !fleetProofReady(&managed) {
		return "worker_unmanaged"
	}
	artifact, err := release.Manifest.Select(m.CapabilityProfile.OS, m.CapabilityProfile.Arch)
	if err != nil {
		return "worker_target_incompatible"
	}
	if CheckReleaseUpgrade(release.Manifest.Version, m.Fleet.Version, false, m.Fleet.SHA256 == artifact.SHA256) != nil {
		return "worker_downgrade_refused"
	}
	if !q.fleetProofFresh(m.Fleet) {
		return "worker_runtime_unavailable"
	}
	return ""
}

func (q *Queue) fleetInitialRuntimeReason(m *Machine) string {
	if m == nil || m.Fleet == nil {
		return "worker_runtime_unavailable: waiting for the managed worker's runtime proof"
	}
	if reason := fleetProofFailure(m.Fleet); reason != "" {
		return "worker_runtime_unavailable: " + reason
	}
	if m.Fleet.Session != m.Session {
		return "worker_runtime_unavailable: waiting for the managed worker's current session proof"
	}
	return fmt.Sprintf("worker_runtime_unavailable: proof age %.1fs exceeds freshness bound %.1fs", q.clock.Now().Sub(m.Fleet.ObservedAt).Seconds(), q.fleetProofBound(m.Fleet).Seconds())
}

func fleetProofReady(p *FleetRuntimeProof) bool {
	return fleetProofFailure(p) == ""
}

// fleetStable requires the same healthy process for fleetStableFor, the
// enrollment stability window, so a service that crash-loops shortly after
// start stops the rollout instead of passing it. The window runs between the
// process's own observations, so it passes only on a proof collected at least
// fleetStableFor after its first: a process that stopped proving never passes,
// however long its proofs stay fresh (#1450).
func (q *Queue) fleetStable(h *fleetUpgradeHost, p *FleetRuntimeProof) bool {
	identity := fleetHealthIdentity(p)
	if h.HealthIdentity != identity || h.HealthSince.IsZero() {
		h.HealthIdentity, h.HealthSince = identity, p.ObservedAt
	}
	if p.ObservedAt.Sub(h.HealthSince) < fleetStableFor {
		h.Wait = "waiting for stable service health"
		return false
	}
	return true
}

func fleetHealthIdentity(p *FleetRuntimeProof) string {
	return fmt.Sprintf("%s/%d/%s", p.Session, p.PID, p.SHA256)
}

func (q *Queue) fleetProduction(host string) bool {
	for _, j := range q.liveJobs() {
		if !terminal(j.State) && (j.Spec.Priority == "production" || j.Spec.Class == "production") && q.executionHost(j.Machine) == host {
			return true
		}
	}
	for _, c := range q.calls {
		if (c.Priority == "production" || c.Class == "production") && q.executionHost(c.Machine) == host {
			return true
		}
	}
	return false
}
func (q *Queue) fleetActiveHost() *fleetUpgradeHost {
	if u := q.s.FleetUpgrade; u != nil {
		for _, h := range u.Hosts {
			if h.Phase != "pending" && h.Phase != "complete" && h.Phase != "skipped" && h.Phase != "deferred" {
				return h
			}
		}
	}
	return nil
}
func (q *Queue) fleetPolicyMatches(h *fleetUpgradeHost) bool {
	return reflect.DeepEqual(h.Policy, q.s.HostMaintenance[h.Host])
}

// fleetStop records an unhealthy or refused step and stops advancing. The
// host keeps its drain; the operator fixes forward and reruns.
func (q *Queue) fleetStop(h *fleetUpgradeHost, reason string) {
	for _, host := range q.s.FleetUpgrade.Hosts {
		if probe := q.s.Jobs[host.StartProbe]; probe != nil && !terminal(probe.State) {
			q.cancelJob(probe)
		}
	}
	h.Outcome, h.DeferredReason = "", ""
	// Start acceptance uses ordinary admission, so an operation-owned drain
	// was resumed. Restore it if still ours and safe; never stop customer work
	// or override an operator's policy or a newly opened production pipeline.
	if (h.Phase == "worker_start" || h.Phase == "deferred") && h.Owned && h.Policy.Mode == "enabled" && q.fleetPolicyMatches(h) {
		if err := q.changeHostMaintenance(h.Host, HostMaintenanceRequest{Action: "drain", IfMode: h.Policy.Mode, IfUpdatedAt: &h.Policy.UpdatedAt, DrainOwner: q.s.FleetUpgrade.Operation}); err == nil {
			h.Policy = q.s.HostMaintenance[h.Host]
		}
	}
	q.s.FleetUpgrade.State = "stopped"
	q.invalidateDependentSnapshots()
	h.Failure = reason
	h.Wait = "fix forward, then rerun myce fleet upgrade"
	if h.StartProbe != "" {
		h.Wait += "; inspect start probe " + h.StartProbe
	}
	h.ProgressAt = q.clock.Now()
}
func (q *Queue) fleetHostQuiet(h *fleetUpgradeHost) bool {
	for _, m := range q.s.Machines {
		if hostID(m) == h.Host && m.Replacement == nil {
			return q.hostMaintenanceStatus(h.Host).Quiescent
		}
	}
	return len(q.hostObligations(h.Host)) == 0
}

// fleetDrainTemporary reports a drain the running upgrade owns. It ends when
// that host's step verifies; a stopped operation's retained drain does not.
func (q *Queue) fleetDrainTemporary(host string) bool {
	u := q.s.FleetUpgrade
	if u == nil || u.State != "running" {
		return false
	}
	for _, h := range u.Hosts {
		if h.Host == host && h.Phase != "skipped" && h.Owned && q.fleetPolicyMatches(h) && h.Policy.Mode == "drained" {
			return true
		}
	}
	return false
}

// The queue restart ends every model HTTP stream. Its worker can replace its
// own binary first, including while the queue is still serving calls.
func (q *Queue) fleetPausesCalls() bool {
	h := q.fleetActiveHost()
	return h != nil && h.Queue && !h.QueueDone && (h.WorkerDone || h.Machine == "")
}

// fleetSelectHost picks the next pending host: hosts idle now first, hosts
// running production after, the queue's host last. A normal update leaves a
// host enabled while draining it would strand open production work (#1387).
func (q *Queue) fleetSelectHost(u *fleetUpgrade) *fleetUpgradeHost {
	var pending []*fleetUpgradeHost
	for _, h := range u.Hosts {
		if h.Phase == "pending" {
			pending = append(pending, h)
		}
	}
	idle := map[*fleetUpgradeHost]bool{}
	production := map[*fleetUpgradeHost]bool{}
	for _, h := range pending {
		idle[h], production[h] = len(q.hostObligations(h.Host)) == 0, q.fleetProduction(h.Host)
	}
	sort.SliceStable(pending, func(i, j int) bool {
		a, b := pending[i], pending[j]
		if a.Queue != b.Queue {
			return !a.Queue
		}
		if (a.StartIdentity != "") != (b.StartIdentity != "") {
			return a.StartIdentity != "" // Retry unaccepted current bytes first.
		}
		if production[a] != production[b] {
			return !production[a]
		}
		if idle[a] != idle[b] {
			return idle[a]
		}
		return a.Host < b.Host
	})
	critical := fleetUrgency(u.Urgency) == "critical"
	for _, h := range pending {
		wait := ""
		failure := ""
		if h.Machine != "" && !h.WorkerDone {
			failure = q.fleetWorkerFailure(q.s.Machines[h.Machine], &u.Release)
		}
		if failure != "" && !h.Owned && q.maintenanceBlocked(h.Host) {
			// Taken out of service while waiting: leave it, visibly.
			h.Phase, h.Failure, h.ProgressAt = "skipped", failure, q.clock.Now()
			h.Wait = "out of service without a usable runtime proof; rerun myce fleet upgrade once it is back"
			continue
		}
		if h.Queue && q.fleetOthersPending(u, h) {
			wait = "the queue's host goes last"
		} else if failure != "" {
			wait = "waiting for a fresh worker runtime proof"
		} else if !critical && q.deferFleetRunningBatch(h) {
			continue
		} else if reason := q.productionDrainBlocker(h.Host); reason != "" && !critical && !h.Owned && !q.maintenanceBlocked(h.Host) {
			if adoptionReason := q.fleetAdoptionReason(h); adoptionReason != "" {
				wait = "waiting for open production work: " + reason + "; host admission remains enabled; takeover unavailable: " + adoptionReason
			}
		}
		if wait != h.Wait {
			h.Wait, h.ProgressAt = wait, q.clock.Now()
		}
		if wait == "" {
			return h
		}
	}
	return nil
}

// fleetBeginHost drains a selected host. An operator's drain or disable stays
// theirs: the operation updates the host but never resumes it.
func (q *Queue) fleetBeginHost(u *fleetUpgrade, h *fleetUpgradeHost) bool {
	h.Phase, h.ProgressAt = "draining", q.clock.Now()
	if h.Queue && h.WorkerDone || q.fleetAdoptionReason(h) == "" {
		// Once its worker is accepted, replacing only the queue service
		// cannot replace that worker's command owners. Keep those jobs;
		// fleetDrain still waits for model HTTP calls/streams to finish.
		h.Takeover = true
		h.Policy = q.s.HostMaintenance[h.Host]
		return true
	}
	if fleetUrgency(u.Urgency) == "normal" && q.deferFleetRunningBatch(h) {
		return false
	}
	if h.Owned {
		return true
	}
	policy := q.s.HostMaintenance[h.Host]
	switch policy.Mode {
	case "", "enabled":
		if err := q.changeHostMaintenance(h.Host, HostMaintenanceRequest{Action: "drain", IfMode: policy.Mode, IfUpdatedAt: &policy.UpdatedAt, DrainOwner: u.Operation}); err != nil {
			q.fleetStop(h, "drain_conflict")
			return false
		}
		h.Owned = true
	case "drained", "disabled":
	default:
		q.fleetStop(h, "maintenance_unavailable")
		return false
	}
	h.Policy = q.s.HostMaintenance[h.Host]
	return true
}

// Keep running batches on old workers when exact takeover cannot be proved.
func (q *Queue) deferFleetRunningBatch(h *fleetUpgradeHost) bool {
	if h.Machine == "" || h.WorkerDone || h.StartIdentity != "" {
		return false
	}
	adoptionReason := q.fleetAdoptionReason(h)
	if adoptionReason == "" {
		return false
	}
	active := slices.ContainsFunc(q.hostObligations(h.Host), func(o HostObligation) bool {
		if o.Preparation || o.Result.ID == "" {
			return false
		}
		j := q.retainedJob(o.Result.ID)
		return j != nil && j.StartedAt != nil
	})
	if !active {
		return false
	}
	if h.Owned && h.Policy.Mode == "drained" && q.fleetPolicyMatches(h) {
		if err := q.changeHostMaintenance(h.Host, HostMaintenanceRequest{Action: "resume", IfMode: "drained", IfUpdatedAt: &h.Policy.UpdatedAt, IfDrainOwner: h.Policy.DrainOwner}); err != nil {
			q.fleetStop(h, "resume_conflict")
			return true
		}
	}
	h.Owned, h.Takeover, h.StartRevisited = false, false, true
	h.Policy = q.s.HostMaintenance[h.Host]
	h.Phase, h.Outcome = "deferred", FleetHostDeferred
	h.TakeoverWait, h.DeferredReason = adoptionReason, adoptionReason
	h.Wait, h.ProgressAt = "worker replacement deferred: "+adoptionReason, q.clock.Now()
	h.PlannedStops = nil
	return true
}

// Called from the normal queue transaction; only in-memory fences and custody
// are inspected here. Hashing, signature checks and manager probes stay outside.
func (q *Queue) maintainFleetUpgrade() {
	q.pruneProductionLeases()
	u := q.s.FleetUpgrade
	if u == nil || u.State != "running" {
		return
	}
	// Deferred hosts keep their exact policy/process/probe fences while other
	// hosts advance. Unhealthy evidence still stops the entire operation.
	awaitingProof := map[*fleetUpgradeHost]bool{}
	for _, deferred := range u.Hosts {
		if deferred.Phase != "deferred" {
			continue
		}
		if !q.fleetPolicyMatches(deferred) {
			q.fleetStop(deferred, "maintenance_changed")
			return
		}
		m := q.s.Machines[deferred.Machine]
		if deferred.StartIdentity == "" {
			// This host was unavailable before any update began. Its retained
			// managed proof is history, not an upgraded-runtime acceptance fence.
			// Fresh health is required before issuing any update instruction.
			if reason := q.fleetWorkerFailure(m, &u.Release); reason == "worker_target_incompatible" || reason == "worker_downgrade_refused" {
				q.fleetStop(deferred, reason)
				return
			}
			continue
		}
		if !q.fleetDeferredStartProofReady(deferred, m) {
			if u.State == "stopped" {
				return
			}
			awaitingProof[deferred] = true
		}
	}
	h := q.fleetActiveHost()
	if h == nil {
		h = q.fleetSelectHost(u)
		if h == nil {
			pending := slicesContainsPhase(u.Hosts, "pending")
			nonQueuePending := slices.ContainsFunc(u.Hosts, func(host *fleetUpgradeHost) bool { return host.Phase == "pending" && !host.Queue })
			waitingForStart := false
			for _, deferred := range u.Hosts {
				if deferred.Phase != "deferred" {
					continue
				}
				initial := deferred.StartIdentity == ""
				if pending && (!initial || nonQueuePending) || initial && deferred.StartRevisited {
					continue
				}
				if !initial {
					ready, waiting := q.fleetReturnToStart(deferred, awaitingProof[deferred])
					waitingForStart = waitingForStart || waiting
					if !ready {
						continue
					}
				}
				deferred.StartRevisited = true
				if initial {
					m := q.s.Machines[deferred.Machine]
					if q.fleetWorkerFailure(m, &u.Release) != "" {
						deferred.DeferredReason = q.fleetInitialRuntimeReason(m)
						deferred.Wait = "managed worker still deferred before update: " + deferred.DeferredReason
						continue
					}
					deferred.Outcome, deferred.DeferredReason = "", ""
					deferred.Phase = "pending"
					// Current bytes still need a start proof after an initially
					// unhealthy/stale service recovers; do not reinstall them.
					if q.fleetCurrent(m.Fleet, m.CapabilityProfile.OS, m.CapabilityProfile.Arch) {
						deferred.StartIdentity = fleetHealthIdentity(m.Fleet)
					}
				} else {
					deferred.Phase, deferred.StepAt = "worker_start", q.clock.Now()
				}
				h = deferred
				break
			}
			if h == nil {
				if !pending && !waitingForStart {
					q.fleetFinishDeferred(u)
				}
				return
			}
		}
		if h.Phase == "pending" && !q.fleetBeginHost(u, h) {
			return
		}
	}
	if !q.fleetPolicyMatches(h) {
		q.fleetStop(h, "maintenance_changed")
		h.Wait = "maintenance was replaced; the operator's policy stays; rerun myce fleet upgrade to continue"
		return
	}
	if h.Phase == "draining" && !q.fleetDrain(u, h) {
		return
	}
	if h.Phase == "worker_update" && h.Failure != "" {
		q.fleetVerifyPreflightRefusal(u, h)
		return
	}
	if h.Phase == "worker_update" || h.Phase == "worker_health" {
		if h.Takeover && h.Phase == "worker_update" && q.fleetAdoptionReason(h) != "" {
			h.Takeover = false
			q.fleetBeginHost(u, h)
			return
		}
		m := q.s.Machines[h.Machine]
		if m == nil || m.CapabilityProfile == nil {
			q.fleetStop(h, "worker_unmanaged")
			return
		}
		if h.Before == nil && h.Phase == "worker_update" && q.fleetProofFresh(m.Fleet) {
			h.Before = cloneFleetProof(m.Fleet)
		}
		if !q.fleetVerify(h, m.Fleet, h.Before, m.CapabilityProfile.OS, m.CapabilityProfile.Arch, "worker") {
			return
		}
		h.StartIdentity = fleetHealthIdentity(m.Fleet)
		q.fleetSnapshotStarts(h)
		h.Phase, h.StepAt = "worker_start", q.clock.Now()
		h.StartRevisited = false
	}
	if h.Phase == "worker_start" {
		if !q.fleetVerifyStart(h) {
			return
		}
		h.WorkerDone = true
		h.Outcome, h.DeferredReason = "", ""
		h.Phase = "verified"
		if h.Queue && !h.QueueDone {
			// Start acceptance resumed ordinary admission. Re-enter host
			// selection's normal takeover/drain path for the queue service.
			h.Owned = false
			if !q.fleetBeginHost(u, h) || !q.fleetDrain(u, h) {
				return
			}
		}
	}
	if h.Phase == "queue_update" || h.Phase == "queue_health" {
		p := q.fleetQueueSnapshot()
		var proof *FleetRuntimeProof
		goos, arch := "", ""
		if p != nil && p.Host == h.Host {
			proof, goos, arch = p.Proof, p.OS, p.Arch
		}
		if h.QueueBefore == nil && h.Phase == "queue_update" && q.fleetProofFresh(proof) {
			h.QueueBefore = cloneFleetProof(proof)
		}
		if !q.fleetVerify(h, proof, h.QueueBefore, goos, arch, "queue") {
			return
		}
		h.QueueDone, h.Phase = true, "verified"
	}
	if h.Phase == "verified" {
		if h.Owned && h.Policy.Mode == "drained" {
			if err := q.changeHostMaintenance(h.Host, HostMaintenanceRequest{Action: "resume", IfMode: "drained", IfUpdatedAt: &h.Policy.UpdatedAt, IfDrainOwner: h.Policy.DrainOwner}); err != nil {
				q.fleetStop(h, "resume_conflict")
				return
			}
		}
		h.Phase, h.Wait, h.ProgressAt = "complete", "", q.clock.Now()
		if h.StartAccepted != "" {
			h.Wait = "assignment start verified by " + h.StartAccepted
		}
		if !slicesContainsPhase(u.Hosts, "pending") && !slicesContainsPhase(u.Hosts, "deferred") && q.fleetActiveHost() == nil {
			u.State = "complete"
		}
	}
}

// Finishing with deferred hosts is partial acceptance, not an unhealthy rollout.
// Cancel only this operation's never-assigned probes; retain binary, policy,
// runtime identity and WorkerDone=false so a later operation retries the debt.
// An assigned probe re-enters verification above even if it was already revisited:
// admission racing the final pass must not cancel an execution as "deferred".
func (q *Queue) fleetFinishDeferred(u *fleetUpgrade) {
	for _, h := range u.Hosts {
		if h.Phase == "deferred" {
			if probe := q.s.Jobs[h.StartProbe]; probe != nil && !terminal(probe.State) {
				q.cancelJob(probe)
			}
			if h.StartIdentity == "" {
				h.Wait = "worker replacement deferred: " + h.DeferredReason + "; rerun myce fleet upgrade when ready"
			} else {
				h.Wait = "start proof still deferred: " + h.DeferredReason + "; rerun myce fleet upgrade when capacity recovers"
			}
		}
	}
	u.State = "complete"
}

func (q *Queue) fleetOthersPending(u *fleetUpgrade, self *fleetUpgradeHost) bool {
	for _, h := range u.Hosts {
		if h != self && (h.Phase == "pending" || h.Phase == "deferred" && h.StartIdentity == "" && !h.StartRevisited) {
			return true
		}
	}
	return false
}

func slicesContainsPhase(hosts []*fleetUpgradeHost, phase string) bool {
	for _, h := range hosts {
		if h.Phase == phase {
			return true
		}
	}
	return false
}

// fleetDrain prefers live takeover. A normal update defers unadoptable batch
// work. Only an explicit critical request can initiate maintenance stops.
func (q *Queue) fleetDrain(u *fleetUpgrade, h *fleetUpgradeHost) bool {
	if h.StartIdentity != "" && !h.WorkerDone {
		if h.StartProbe == "" {
			h.StartRevisited = false
		}
		q.fleetSnapshotStarts(h)
		h.Phase, h.StepAt = "worker_start", q.clock.Now()
		return true
	}
	// MY-55 discards older releases' undelivered automatic stop plans. The
	// stop receipts from older versions keep their exact release fence.
	h.PlannedStops = nil
	if fleetUrgency(u.Urgency) == "normal" && q.fleetCheckpointPending(h) {
		h.Wait = "waiting for exact release of checkpointed attempts"
		return false
	}
	adoptionReason := ""
	if !h.Queue || !h.WorkerDone {
		adoptionReason = q.fleetAdoptionReason(h)
	}
	takeover := adoptionReason == ""
	if takeover {
		h.Takeover = true
	}
	if !takeover && fleetUrgency(u.Urgency) == "critical" && !q.maintainFleetCriticalStops(h) {
		return false
	}
	if !takeover && fleetUrgency(u.Urgency) == "normal" && q.deferFleetRunningBatch(h) {
		return false
	}
	if !takeover && !q.fleetHostQuiet(h) {
		h.Wait = "waiting for running work to finish naturally: " + adoptionReason
		if fleetUrgency(u.Urgency) == "normal" {
			h.TakeoverWait = adoptionReason
		}
		return false
	}
	if q.fleetPausesCalls() && len(q.calls) > 0 {
		h.Wait = "waiting for model calls and streams to finish"
		if fleetUrgency(u.Urgency) == "normal" {
			h.TakeoverWait = "queue process owns active model calls or streams"
		}
		return false
	}
	h.Wait, h.StepAt, h.HealthSince, h.HealthIdentity = "", q.clock.Now(), time.Time{}, ""
	// The pre-update identity comes from a fresh proof only; a late one is
	// captured once it arrives, before any instruction can be issued.
	switch {
	case h.StartIdentity != "" && !h.WorkerDone:
		h.Phase = "worker_start"
	case h.Machine != "" && !h.WorkerDone:
		h.Phase, h.Before = "worker_update", nil
		if m := q.s.Machines[h.Machine]; m != nil && q.fleetProofFresh(m.Fleet) {
			h.Before = cloneFleetProof(m.Fleet)
		}
	case h.Queue && !h.QueueDone:
		var proof *FleetRuntimeProof
		if runtime := q.fleetQueueSnapshot(); runtime != nil && q.fleetProofFresh(runtime.Proof) {
			proof = cloneFleetProof(runtime.Proof)
		}
		h.Phase, h.QueueBefore = "queue_update", proof
	default:
		h.Phase = "verified"
	}
	h.ProgressAt = q.clock.Now()
	return true
}

func (q *Queue) fleetCheckpointPending(h *fleetUpgradeHost) bool {
	if len(h.StopRequests) == 0 {
		return false
	}
	requested := make(map[string]bool, len(h.StopRequests))
	for _, stop := range h.StopRequests {
		requested[obligationKey(stop.Obligation)] = true
	}
	for _, p := range q.hostObligations(h.Host) {
		if requested[obligationKey(p)] {
			return true
		}
	}
	return false
}

// fleetVerify reports a service healthy on the release: a fresh runtime proof
// from a new process with the release's exact bytes, stable for
// fleetStableFor. One late proof from that process keeps its window; a missing
// or unhealthy proof restarts it. A different new process, or no verification
// within fleetStepTimeout, stops the operation.
func (q *Queue) fleetVerify(h *fleetUpgradeHost, p, before *FleetRuntimeProof, goos, arch, role string) bool {
	fresh := q.fleetProofFresh(p)
	restarted := fleetProofReady(p) && before != nil && p.PID != before.PID && (p.Session != before.Session || h.Takeover && role == "worker" && q.fleetAdoptionReason(h) == "")
	current := restarted && q.fleetCurrent(p, goos, arch)
	if fresh && current {
		return q.fleetStable(h, p)
	}
	if current && q.fleetProofLate(h, p) {
		h.Wait = "waiting for the " + role + "'s next runtime proof"
		return false
	}
	h.HealthSince, h.HealthIdentity = time.Time{}, ""
	if fresh && restarted {
		q.fleetStop(h, role+"_running_hash_mismatch")
		return false
	}
	if q.clock.Now().Sub(h.StepAt) >= fleetStepTimeout {
		q.fleetStop(h, role+"_update_not_verified")
		return false
	}
	h.Wait = "waiting for the " + role + " to install the release, restart and report healthy"
	return false
}

func (q *Queue) fleetPreflightSkewSafe(u *fleetUpgrade, worker *FleetRuntimeProof) bool {
	runtime := q.fleetQueueSnapshot()
	if runtime == nil || !q.fleetProofFresh(runtime.Proof) {
		return false
	}
	manifest := u.Release.Manifest
	queue := runtime.Proof
	return worker != nil && worker.StartGate != "" && worker.AttemptProtocol != "" &&
		worker.StartGate == manifest.StartGate && worker.AttemptProtocol == manifest.AttemptProtocol &&
		queue.StartGate == manifest.StartGate && queue.AttemptProtocol == manifest.AttemptProtocol
}

// The running image can still be old after an interrupted swap. Require an
// observation of the installed slot after the refusal. The recorded failure
// closes update authorization while we wait, including across queue restarts.
func (q *Queue) fleetVerifyPreflightRefusal(u *fleetUpgrade, h *fleetUpgradeHost) {
	m := q.s.Machines[h.Machine]
	if m != nil && q.fleetProofFresh(m.Fleet) && m.Fleet.ObservedAt.After(h.StepAt) {
		p := m.Fleet
		if m.Session != p.Session || fleetHealthIdentity(p) != fleetHealthIdentity(h.Before) || p.Version != h.Before.Version ||
			!q.fleetPreflightSkewSafe(u, p) || p.SlotMismatch || p.SlotError != "" || p.InstalledSlot == nil || p.InstalledSlot.SHA256 != p.SHA256 {
			q.fleetStop(h, h.Failure)
			h.Wait = "the worker could not prove its installed release can safely stay in service; fix forward, then rerun myce fleet upgrade"
			return
		}
		if !q.maintenanceBlocked(h.Host) {
			if err := q.changeHostMaintenance(h.Host, HostMaintenanceRequest{Action: "drain", IfMode: h.Policy.Mode, IfUpdatedAt: &h.Policy.UpdatedAt, DrainOwner: u.Operation}); err != nil {
				q.fleetStop(h, "drain_conflict")
				return
			}
			h.Policy, h.Owned = q.s.HostMaintenance[h.Host], true
		}
		// Keep skipped as the terminal phase so the previous queue release can
		// still read this operation if the queue service needs a rollback.
		h.Phase, h.Outcome, h.ProgressAt = "skipped", FleetHostDeferred, q.clock.Now()
		h.DeferredReason = h.FailureCode
		h.Wait = "repair the worker preflight refusal, then rerun myce fleet upgrade"
		return
	}
	if q.clock.Now().Sub(h.StepAt) >= fleetStepTimeout {
		q.fleetStop(h, h.Failure)
	}
}

func (q *Queue) fleetInstruction(host, machine, session string) (FleetUpdateInstruction, error) {
	return q.fleetInstructionWithRuntime(host, machine, session, q.fleetQueueSnapshot())
}

func (q *Queue) fleetInstructionWithRuntime(host, machine, session string, runtime *fleetQueueRuntime) (FleetUpdateInstruction, error) {
	u, h := q.s.FleetUpgrade, q.fleetActiveHost()
	if u == nil || u.State != "running" || h == nil || h.Host != host {
		return FleetUpdateInstruction{}, nil
	}
	if !q.fleetPolicyMatches(h) {
		return FleetUpdateInstruction{}, fleetError("fleet_maintenance_changed")
	}
	ok := false
	switch {
	case machine == "@queue":
		ok = h.Phase == "queue_update" && h.QueueBefore != nil && h.QueueBefore.Session == session && runtime != nil && q.fleetProofFresh(runtime.Proof) && runtime.Proof.Session == session && len(q.calls) == 0
	case machine == h.Machine:
		m := q.s.Machines[machine]
		ok = h.Phase == "worker_update" && h.Failure == "" && h.Before != nil && h.Before.Session == session && m != nil && m.Session == session && q.fleetProofFresh(m.Fleet)
	}
	// Updating only the queue cannot replace the already accepted worker or
	// its command owners. Keep the ordinary worker takeover/custody fence;
	// queue calls/streams are independently fenced in the role check above.
	takeoverReady := h.Takeover && (machine == "@queue" && h.WorkerDone || q.fleetAdoptionReason(h) == "")
	if !ok || !q.fleetHostQuiet(h) && !takeoverReady {
		return FleetUpdateInstruction{}, nil
	}
	return FleetUpdateInstruction{AuthorizationDiagnostics: true, StorageDiagnostics: true, StorageWarnings: true, Revision: u.Revision, Operation: u.Operation, Host: host, Machine: machine, Session: session, Release: u.Release, PublisherKey: bytes.Clone(u.PublisherKey)}, nil
}

func (q *Queue) authorizeFleetUpdate(operation, host, machine, session string) error {
	_, err := q.authorizeFleetUpdateProof(operation, host, machine, session)
	return err
}

func (q *Queue) authorizeFleetUpdateProof(operation, host, machine, session string) (*FleetRuntimeProof, error) {
	runtime := q.fleetQueueSnapshot()
	i, err := q.fleetInstructionWithRuntime(host, machine, session, runtime)
	if err != nil {
		return nil, err
	}
	if i.Operation == "" || i.Operation != operation {
		return nil, fleetError("fleet_instruction_stale")
	}
	if machine == "@queue" {
		return cloneFleetProof(runtime.Proof), nil
	}
	return cloneFleetProof(q.s.Machines[machine].Fleet), nil
}

// AckFleetUpgrade records a helper's report. Only "restarting" and "failed"
// change anything; health is verified from runtime proofs, not from acks.
func (q *Queue) AckFleetUpgrade(ack FleetUpgradeAck, requestContexts ...context.Context) error {
	return q.updateRequest(requestContext(requestContexts), func() error {
		u, h := q.s.FleetUpgrade, q.fleetActiveHost()
		if u == nil || h == nil || u.State != "running" || u.Operation != ack.Operation || h.Host != ack.Host {
			return fleetError("fleet_ack_stale")
		}
		queue := ack.Machine == "@queue" && h.QueueBefore != nil && ack.Session == h.QueueBefore.Session && strings.HasPrefix(h.Phase, "queue_")
		worker := ack.Machine == h.Machine && h.Before != nil && ack.Session == h.Before.Session && strings.HasPrefix(h.Phase, "worker_")
		if !queue && !worker || h.Phase == "worker_update" && h.Failure != "" {
			return fleetError("fleet_ack_stale")
		}
		switch ack.Phase {
		case "prepared", "installed":
		case "restarting":
			if worker && h.Takeover && h.Phase == "worker_update" {
				if q.fleetAdoptionReason(h) != "" {
					return fleetError("fleet_takeover_unconfirmed")
				}
				q.beginWorkerHandover(h)
			}
			h.StorageWarning = sanitizeStorageFailure(ack.StorageWarning)
			h.Phase = strings.Replace(h.Phase, "_update", "_health", 1)
			h.ProgressAt = q.clock.Now()
		case "failed":
			h.FailureCode = fleetFailureCode(ack.Failure)
			h.AuthorizationCause = safeFleetAuthorizationCause(ack.AuthorizationCause)
			h.StorageFailure = fleetStorageFailure(h.FailureCode, ack.StorageFailure)
			reason := h.FailureCode
			switch h.FailureCode {
			case "fleet_storage_preflight_failed":
				reason = "storage_preflight_failed"
			case "fleet_health_failed":
				reason = "service_health_failed"
			}
			if worker && h.Phase == "worker_update" && fleetWorkerPreflightFailure(h.FailureCode) && q.fleetPreflightSkewSafe(u, h.Before) {
				h.Failure = reason
				h.StepAt = q.clock.Now()
				h.ProgressAt = h.StepAt
				h.Wait = "waiting for proof that worker preflight left the installed binary unchanged"
				return nil
			}
			q.fleetStop(h, reason)
		default:
			return errors.New("invalid fleet acknowledgement")
		}
		return nil
	}, nil)
}

// fleetOperationRefusal names the running operation a different request
// would replace.
func (q *Queue) fleetOperationRefusal(u *fleetUpgrade) error {
	scope := "every host"
	if u.Scope != "" {
		scope = "host " + u.Scope
	}
	msg := fmt.Sprintf("fleet operation %s is running (release %s, urgency %s, %s); wait for it to finish or stop (myce status), then rerun", u.Operation, u.Release.Manifest.Version, fleetUrgency(u.Urgency), scope)
	return &HTTPError{Status: 409, Code: "fleet_upgrade_target_conflict", Message: msg}
}

func (q *Queue) fleetProofRefusal(code string) error {
	var gaps []string
	if runtime := q.fleetQueueSnapshot(); runtime == nil {
		gaps = append(gaps, "queue: no fleet runtime proof")
	} else if why := q.fleetProofGap(runtime.Proof); why != "" {
		gaps = append(gaps, "queue on host "+runtime.Host+": "+why)
	}
	var workers []string
	for _, m := range q.s.Machines {
		if m.Replacement != nil || q.maintenanceBlocked(hostID(m)) {
			continue
		}
		why := q.fleetProofGap(m.Fleet)
		if why == "" && m.CapabilityProfile == nil {
			why = "no capability profile"
		}
		if why != "" {
			workers = append(workers, fmt.Sprintf("worker %s on host %s: %s", m.ID, hostID(m), why))
		}
	}
	sort.Strings(workers)
	msg := strings.Join(append(gaps, workers...), "; ")
	msg += "; install the release as a service on each named host (docs/operations.md#rolling-fleet-upgrades), or drain it to leave it out; a healthy service presents its proof on its next poll"
	return &HTTPError{Status: 409, Code: code, Message: msg}
}

func (q *Queue) fleetProofGap(p *FleetRuntimeProof) string {
	switch {
	case p == nil:
		return "no fleet runtime proof"
	case !fleetProofReady(p):
		why := fmt.Sprintf("fleet runtime proof not ready (service_healthy=%t, runner_smoke=%t", p.ServiceHealthy, p.RunnerSmoke)
		if p.Failure != "" {
			why += ", failure=" + p.Failure
		}
		return why + ")"
	case !q.fleetProofFresh(p):
		return "fleet runtime proof stale (observed " + q.clock.Now().Sub(p.ObservedAt).Round(time.Second).String() + " ago, fresh for " + q.fleetProofBound(p).Round(time.Second).String() + ")"
	}
	return ""
}

// Marshal-copy the frozen operation before handing it to network code.
func cloneFleetRelease(r EnrollmentRelease) EnrollmentRelease {
	var out EnrollmentRelease
	b, _ := json.Marshal(r)
	_ = json.Unmarshal(b, &out)
	return out
}
