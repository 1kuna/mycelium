package myce

import (
	"bytes"
	"context"
)

type FleetCloseRequest struct {
	Operation     string `json:"operation"`
	SignedRelease []byte `json:"signed_release"`
}

// CloseFleetUpgrade releases admission after a stopped worker replacement.
// The signed incumbent supplies evidence only for this operation.
func (q *Queue) CloseFleetUpgrade(ctx context.Context, request FleetCloseRequest) (*FleetUpgradeStatus, error) {
	unlock := requestReadLock(ctx, &q.mu)
	key := bytes.Clone(q.s.EnrollmentReleaseKey)
	unlock()
	manifest, signatureErr := VerifyRelease(request.SignedRelease, key)

	var out *FleetUpgradeStatus
	err := q.updateRequest(ctx, func() error {
		u := q.s.FleetUpgrade
		if u == nil || request.Operation == "" || request.Operation != u.Operation {
			return fleetError("fleet_close_stale")
		}
		if u.State == "closed" {
			out = q.fleetUpgradeStatus()
			return nil
		}
		h := q.fleetActiveHost()
		if u.State != "stopped" || h == nil || h.Failure == "" || (h.Phase != "worker_update" && h.Phase != "worker_health") {
			return fleetError("fleet_close_not_stopped_in_worker_replacement")
		}
		if signatureErr != nil || !bytes.Equal(key, q.s.EnrollmentReleaseKey) {
			return fleetError("fleet_close_signature_refused")
		}
		m := q.s.Machines[h.Machine]
		if m == nil || hostID(m) != h.Host || m.Replacement != nil || m.CapabilityProfile == nil || m.Leaving || m.Recovering ||
			q.unreported[m.ID] || !q.workerFresh(m, q.clock.Now()) || !q.fleetProofFresh(m.Fleet) || m.Fleet.Session != m.Session ||
			!m.Fleet.ObservedAt.After(h.ProgressAt) {
			return fleetError("fleet_close_runtime_unproven")
		}
		p := m.Fleet
		artifact, err := manifest.Select(m.CapabilityProfile.OS, m.CapabilityProfile.Arch)
		if err != nil || h.Before == nil || manifest.Version != h.Before.Version || artifact.SHA256 != h.Before.SHA256 ||
			manifest.Version != p.Version || artifact.SHA256 != p.SHA256 || p.SlotError != "" || p.SlotMismatch ||
			p.InstalledSlot == nil || p.InstalledSlot.SHA256 != artifact.SHA256 || p.InstalledSlot.Size != artifact.Size {
			return fleetError("fleet_close_release_mismatch")
		}
		if _, pending := q.s.WorkerHandovers[m.ID]; pending || q.fleetAdoptionReason(h) != "" && len(q.hostObligations(h.Host)) != 0 {
			return fleetError("fleet_close_custody_unproven")
		}
		policy := q.s.HostMaintenance[h.Host]
		if h.Owned && policy.Mode == "drained" && policy.DrainOwner != "" && policy.DrainOwner == h.Policy.DrainOwner && policy.UpdatedAt.Equal(h.Policy.UpdatedAt) {
			if err := q.changeHostMaintenance(h.Host, HostMaintenanceRequest{Action: "resume", IfMode: policy.Mode, IfUpdatedAt: &policy.UpdatedAt, IfDrainOwner: policy.DrainOwner}); err != nil {
				return err
			}
		}
		// Previous queues also honor the persisted takeover flag when deciding
		// admission, so release it while retaining the failed phase and proof.
		h.Takeover = false
		u.State = "closed"
		q.invalidateDependentSnapshots()
		out = q.fleetUpgradeStatus()
		return nil
	})
	return out, err
}
