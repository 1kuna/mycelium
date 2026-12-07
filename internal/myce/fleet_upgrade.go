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

// One managed rollout (MY-21, MY-35, MY-49). The queue activates first and
// serves previous-release workers (MY-42). Workers then replace and verify
// their services one at a time under the new queue's admission policy.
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

	// Cleared in the transaction that first issues the instruction. An
	// operation written by an older queue may already have issued it.
	WorkerInstructionPending bool `json:"worker_instruction_pending,omitempty"`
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
		if u.State == "closed" {
			status.Wait = ""
			if h.Failure != "" && q.maintenanceBlocked(h.Host) {
				policy := q.s.HostMaintenance[h.Host]
				owner := policy.DrainOwner
				if owner == "" {
					owner = "operator"
				}
				status.Wait = "host remains " + policy.Mode + " by " + owner
				if policy.Reason != "" {
					status.Wait += ": " + policy.Reason
				}
				if rebase := q.additionalMemoryRebaseHold(h.Host, policy); rebase != "" {
					status.Wait += ", plus " + rebase
				}
				if exclusion := q.hostResumeExclusion(h.Host); exclusion.Active && policy.DrainOwner != "exclusion:"+exclusion.Selector {
					status.Wait = "exclusion:" + exclusion.Selector + " blocks resume. " + status.Wait
				}
			}
		}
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
		if previous != nil && CheckReleaseUpgrade(approved.Manifest.Version, previous.Release.Manifest.Version) != nil {
			return fleetError("fleet_downgrade_refused")
		}
		queue := q.fleetQueueSnapshot()
		var proof *FleetRuntimeProof
		if queue != nil {
			proof = queue.Proof
		}
		if !q.fleetProofFresh(proof) {
			return &HTTPError{Status: 409, Code: "fleet_queue_unmanaged", Message: "queue: " + q.fleetProofGap(proof)}
		}
		a, err := approved.Manifest.Select(queue.OS, queue.Arch)
		if err != nil {
			return fleetError("fleet_queue_target_incompatible")
		}
		if CheckReleaseUpgrade(approved.Manifest.Version, queue.Proof.Version, queue.Proof.SHA256 == a.SHA256) != nil {
			return fleetError("fleet_queue_downgrade_refused")
		}
		if request.Host != "" && !q.fleetHostHasWorker(request.Host) {
			return &HTTPError{Status: 409, Code: "fleet_host_no_worker", Message: "host " + request.Host + " has no installed worker; --host selects one worker host (the queue service updates only in a full myce fleet upgrade)"}
		}
		u := &fleetUpgrade{Scope: request.Host, Urgency: request.Urgency, Operation: ID(), Revision: 1, Release: *approved, PublisherKey: bytes.Clone(q.s.EnrollmentReleaseKey), State: "running", CreatedAt: q.clock.Now()}
		byHost := map[string]*fleetUpgradeHost{queue.Host: {FleetHostStatus: FleetHostStatus{Host: queue.Host, Phase: "pending"}, Queue: true, QueueDone: q.fleetCurrent(queue.Proof, queue.OS, queue.Arch)}}
		if request.Host != "" {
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
			h.WorkerInstructionPending = true
			if request.Host != "" && q.fleetUnavailable(h) == "" {
				if reason := q.fleetWorkerFailure(m, approved); reason != "" && reason != "worker_runtime_unavailable" {
					return &HTTPError{Status: 409, Code: "fleet_" + reason, Message: fmt.Sprintf("worker %s on host %s: %s", m.ID, h.Host, reason)}
				}
			}
			if previous != nil {
				for _, old := range previous.Hosts {
					if old.Host == h.Host && !old.WorkerDone {
						h.StartIdentity = old.StartIdentity
					}
				}
			}
		}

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
			u.Hosts = append(u.Hosts, h)
		}
		sort.Slice(u.Hosts, func(i, j int) bool { return u.Hosts[i].Host < u.Hosts[j].Host })
		q.s.FleetSuperseded = nil
		q.s.FleetUpgrade = u
		out = q.fleetUpgradeStatus()
		return nil
	})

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
	if CheckReleaseUpgrade(release.Manifest.Version, m.Fleet.Version, m.Fleet.SHA256 == artifact.SHA256) != nil {
		return "worker_downgrade_refused"
	}
	if !q.fleetProofFresh(m.Fleet) {
		return "worker_runtime_unavailable"
	}
	return ""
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
	return false
}
func (q *Queue) fleetActiveHost() *fleetUpgradeHost {
	if u := q.s.FleetUpgrade; u != nil && u.State != "closed" {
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

// A worker may be temporarily unavailable even though it is still enrolled.
// Use check-in freshness independently of whether it can prove its runtime.
func (q *Queue) fleetUnavailable(h *fleetUpgradeHost) string {
	if q.maintenanceBlocked(h.Host) && (!h.Owned || !q.fleetPolicyMatches(h)) {
		return "worker_maintenance"
	}
	m := q.s.Machines[h.Machine]
	if q.unreported[h.Machine] || !q.workerFresh(m, q.clock.Now()) {
		return "worker_offline"
	}
	return ""
}

func (h *fleetUpgradeHost) awaitingWorker() bool {
	return h.Phase == "deferred" && (h.DeferredReason == "worker_offline" || h.DeferredReason == "worker_maintenance" ||
		h.DeferredReason == "worker_runtime_unavailable")
}

func (q *Queue) fleetDeferWorker(h *fleetUpgradeHost, reason string) {
	if j := q.s.Jobs[h.StartProbe]; j != nil && !terminal(j.State) {
		q.cancelJob(j)
	}
	h.StartProbe, h.StartCapacityUntil = "", nil
	h.Owned = h.Owned && q.fleetPolicyMatches(h)
	h.Phase, h.Outcome, h.DeferredReason = "deferred", FleetHostDeferred, reason
	h.Wait, h.ProgressAt = "will resume after a healthy check-in with admission enabled", q.clock.Now()
}

// Select available workers after queue activation. Idle hosts go before
// busy ones, and hosts running production go last.
func (q *Queue) fleetSelectHost(u *fleetUpgrade) *fleetUpgradeHost {
	var pending []*fleetUpgradeHost
	for _, h := range u.Hosts {
		if h.Phase == "pending" {
			if h.Machine == "" || h.WorkerDone {
				h.Phase = "verified"
				return h
			}
			if reason := q.fleetUnavailable(h); reason != "" {
				q.fleetDeferWorker(h, reason)
			}
		}
		if h.awaitingWorker() && (q.fleetUnavailable(h) != "" || q.fleetWorkerFailure(q.s.Machines[h.Machine], &u.Release) != "") {
			continue
		}
		if h.Phase == "pending" || h.awaitingWorker() {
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
		m := q.s.Machines[h.Machine]
		if reason := q.fleetWorkerFailure(m, &u.Release); reason != "" {
			if reason == "worker_runtime_unavailable" {
				q.fleetDeferWorker(h, reason)
				continue
			}
			h.Phase = "worker_preflight"
			q.fleetStop(h, reason)
			return nil
		}
		h.Phase, h.Outcome, h.DeferredReason = "pending", "", ""
		u.State = "running"
		if q.fleetCurrent(m.Fleet, m.CapabilityProfile.OS, m.CapabilityProfile.Arch) {
			if h.StartIdentity == "" {
				h.WorkerDone, h.Phase = true, "verified"
				return h
			}
			h.StartIdentity = fleetHealthIdentity(m.Fleet)
		} else {
			h.StartIdentity = ""
		}
		if !critical && q.deferFleetRunningBatch(h) {
			if u.State == "stopped" {
				return nil
			}
			continue
		}
		wait := ""
		if reason := q.productionDrainBlocker(h.Host); reason != "" && !critical && !h.Owned {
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

// Begin worker replacement under the existing admission and custody fences.
func (q *Queue) fleetBeginHost(u *fleetUpgrade, h *fleetUpgradeHost) bool {
	h.Phase, h.ProgressAt = "draining", q.clock.Now()
	if q.fleetAdoptionReason(h) == "" {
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
		if err := q.releaseHostDrain(h.Host, h.Policy.DrainOwner, h.Policy.UpdatedAt); err != nil {
			q.fleetStop(h, "resume_conflict")
			return true
		}
	}
	h.Owned, h.Takeover = false, false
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
	u := q.s.FleetUpgrade
	if u == nil || (u.State != "running" && u.State != "complete") {
		return
	}
	h := q.fleetActiveHost()
	if h == nil && u.State == "running" {
		for _, host := range u.Hosts {
			if host.Queue && !host.QueueDone && host.Phase == "pending" {
				now := q.clock.Now()
				host.Phase, host.StepAt, host.ProgressAt = "queue_update", now, now
				h = host
				break
			}
		}
	}
	if h != nil && (h.Phase == "queue_update" || h.Phase == "queue_health") {
		q.fleetVerifyQueue(h)
		return
	}

	// Availability deferrals owe new work once the worker returns. A probe
	// deferred for measured capacity still belongs to its exact runtime.
	awaitingProof := map[*fleetUpgradeHost]bool{}
	for _, deferred := range u.Hosts {
		if u.State != "running" || deferred.Phase != "deferred" || deferred.StartProbe == "" {
			continue
		}
		if reason := q.fleetUnavailable(deferred); reason != "" {
			q.fleetDeferWorker(deferred, reason)
			continue
		}
		if !q.fleetPolicyMatches(deferred) {
			q.fleetStop(deferred, "maintenance_changed")
			return
		}
		if !q.fleetDeferredStartProofReady(deferred, q.s.Machines[deferred.Machine]) {
			if u.State == "stopped" {
				return
			}
			awaitingProof[deferred] = true
		}
	}
	if h == nil {
		h = q.fleetSelectHost(u)
		if h == nil {
			if u.State != "running" || slicesContainsPhase(u.Hosts, "pending") {
				return
			}
			waitingForStart := false
			for _, deferred := range u.Hosts {
				if deferred.Phase != "deferred" || deferred.StartProbe == "" {
					continue
				}
				ready, waiting := q.fleetReturnToStart(deferred, awaitingProof[deferred])
				waitingForStart = waitingForStart || waiting
				if ready {
					deferred.Phase, deferred.StepAt = "worker_start", q.clock.Now()
					h = deferred
					break
				}
			}
			if h == nil {
				if !waitingForStart {
					q.fleetFinishDeferred(u)
				}
				return
			}
		}
		if h.Phase == "pending" && !q.fleetBeginHost(u, h) {
			return
		}
	}
	if h.Phase == "worker_start" || h.WorkerInstructionPending && (h.Phase == "draining" || h.Phase == "worker_update") {
		if reason := q.fleetUnavailable(h); reason != "" {
			q.fleetDeferWorker(h, reason)
			return
		}
	}
	if (h.Phase != "verified" || h.Owned) && !q.fleetPolicyMatches(h) {
		q.fleetStop(h, "maintenance_changed")
		h.Wait = "maintenance was replaced; the operator's policy stays; rerun myce fleet upgrade to continue"
		return
	}
	if h.Phase == "draining" && !q.fleetDrain(u, h) {
		return
	}
	if h.Phase == "worker_update" && h.Failure != "" {
		q.fleetStop(h, h.Failure)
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
	}
	if h.Phase == "worker_start" {
		if !q.fleetVerifyStart(h) {
			return
		}
		h.WorkerDone = true
		h.Outcome, h.DeferredReason = "", ""
		h.Phase = "verified"
	}
	if h.Phase == "verified" {
		if h.Owned && h.Policy.Mode == "drained" {
			if err := q.releaseHostDrain(h.Host, h.Policy.DrainOwner, h.Policy.UpdatedAt); err != nil {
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

// Queue replacement leaves every worker and its command owners in place,
// including a worker sharing the queue host's maintenance policy.
func (q *Queue) fleetVerifyQueue(h *fleetUpgradeHost) {
	var proof *FleetRuntimeProof
	goos, arch := "", ""
	if runtime := q.fleetQueueSnapshot(); runtime != nil && runtime.Host == h.Host {
		proof, goos, arch = runtime.Proof, runtime.OS, runtime.Arch
	}
	if h.QueueBefore == nil && h.Phase == "queue_update" && q.fleetProofFresh(proof) {
		h.QueueBefore = cloneFleetProof(proof)
	}
	if q.fleetVerify(h, proof, h.QueueBefore, goos, arch, "queue") {
		h.QueueDone, h.Phase, h.Wait, h.ProgressAt = true, "pending", "", q.clock.Now()
	}
}

func (q *Queue) fleetFinishDeferred(u *fleetUpgrade) {
	for _, h := range u.Hosts {
		if h.Phase != "deferred" || h.awaitingWorker() {
			continue
		}
		if probe := q.s.Jobs[h.StartProbe]; probe != nil && !terminal(probe.State) {
			q.cancelJob(probe)
		}
		h.StartProbe = ""
		h.Wait = "worker deferred: " + h.DeferredReason + "; rerun myce fleet upgrade when ready"
	}
	u.State = "complete"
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
	adoptionReason := q.fleetAdoptionReason(h)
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
	h.Wait, h.StepAt, h.HealthSince, h.HealthIdentity = "", q.clock.Now(), time.Time{}, ""
	h.Phase, h.Before = "worker_update", nil
	if m := q.s.Machines[h.Machine]; m != nil && q.fleetProofFresh(m.Fleet) {
		h.Before = cloneFleetProof(m.Fleet)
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

// Called in the queue's write transaction. Once issued, the helper can use
// the read-only authorization path and may replace the binary before its ack.
func (q *Queue) issueFleetInstruction(host, machine, session string) (FleetUpdateInstruction, error) {
	h := q.fleetActiveHost()
	i, err := q.fleetInstruction(h, host, machine, session, q.fleetQueueSnapshot())
	if i.Operation != "" && machine != "@queue" {
		h.WorkerInstructionPending = false
	}
	return i, err
}

func (q *Queue) fleetInstruction(h *fleetUpgradeHost, host, machine, session string, runtime *fleetQueueRuntime) (FleetUpdateInstruction, error) {
	u := q.s.FleetUpgrade
	if u == nil || u.State != "running" || h == nil || h.Host != host {
		return FleetUpdateInstruction{}, nil
	}
	switch machine {
	case "@queue":
		if h.Phase != "queue_update" || h.QueueBefore == nil || h.QueueBefore.Session != session || runtime == nil || !q.fleetProofFresh(runtime.Proof) || runtime.Proof.Session != session {
			return FleetUpdateInstruction{}, nil
		}
	case h.Machine:
		if h.Phase != "worker_update" || h.Failure != "" {
			return FleetUpdateInstruction{}, nil
		}
		if h.WorkerInstructionPending && q.fleetUnavailable(h) != "" {
			return FleetUpdateInstruction{}, nil
		}
		if !q.fleetPolicyMatches(h) {
			return FleetUpdateInstruction{}, fleetError("fleet_maintenance_changed")
		}
		m := q.s.Machines[machine]
		if h.Before == nil || h.Before.Session != session || m == nil || m.Session != session || !q.fleetProofFresh(m.Fleet) {
			return FleetUpdateInstruction{}, nil
		}
		if !q.fleetHostQuiet(h) && !(h.Takeover && q.fleetAdoptionReason(h) == "") {
			return FleetUpdateInstruction{}, nil
		}
	default:
		return FleetUpdateInstruction{}, nil
	}
	return FleetUpdateInstruction{AuthorizationDiagnostics: true, StorageDiagnostics: true, StorageWarnings: true, Revision: u.Revision, Operation: u.Operation, Host: host, Machine: machine, Session: session, Release: u.Release, PublisherKey: bytes.Clone(u.PublisherKey)}, nil
}

func (q *Queue) authorizeFleetUpdateProof(operation, host, machine, session string) (*FleetRuntimeProof, error) {
	runtime := q.fleetQueueSnapshot()
	h := q.fleetActiveHost()
	i, err := q.fleetInstruction(h, host, machine, session, runtime)
	if err != nil {
		return nil, err
	}
	if i.Operation == "" || i.Operation != operation || machine != "@queue" && h.WorkerInstructionPending {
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
		worker := ack.Machine == h.Machine && !h.WorkerInstructionPending && h.Before != nil && ack.Session == h.Before.Session && strings.HasPrefix(h.Phase, "worker_")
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
			q.fleetStop(h, reason)
		default:
			return errors.New("invalid fleet acknowledgement")
		}
		return nil
	})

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
