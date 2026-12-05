package myce

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

const fleetClosePath = "/api/fleet/upgrade/close"

type FleetCloseRequest struct {
	Operation     string            `json:"operation"`
	SignedRelease []byte            `json:"signed_release"`
	Worker        *fleetCloseWorker `json:"worker,omitempty"`
}

// The local close command observes the worker under the same lock as the
// launcher, detached helper, and installer.
type fleetCloseWorker struct {
	Host    string              `json:"host"`
	Machine string              `json:"machine"`
	PID     int                 `json:"pid"`
	Slot    ReleaseSlotIdentity `json:"slot"`
}

func CloseFleetUpgradeOnWorker(ctx context.Context, configPath, operation string, signed []byte) (*FleetUpgradeStatus, error) {
	return closeFleetUpgradeOnWorker(ctx, configPath, operation, signed, fleetInstallDeps{command: fleetCommand, client: fleetClient})
}

func closeFleetUpgradeOnWorker(ctx context.Context, configPath, operation string, signed []byte, d fleetInstallDeps) (*FleetUpgradeStatus, error) {
	c, configHash, err := fleetConfig(configPath)
	if err != nil || c.Role != "worker" {
		return nil, errors.New("fleet close requires the recovered worker's installed config")
	}
	unlock, err := commandLock(c.State, fleetUpdateLockFile, false)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return nil, errors.New("fleet close could not acquire the worker update lock; let the update helper finish and check its receipt")
	}
	if err != nil {
		return nil, fmt.Errorf("fleet close update lock: %w", err)
	}
	defer unlock()
	if current, err := FileSHA256(c.Config); err != nil || current != configHash {
		return nil, errors.New("fleet close found the worker config changed")
	}

	slot, err := readReleaseSlot(c.Binary)
	if err != nil {
		return nil, err
	}
	pid, err := fleetCloseWorkerPID(ctx, c, configHash, d)
	if err != nil {
		return nil, err
	}
	client, err := d.client(c)
	if err != nil {
		return nil, err
	}
	client = fleetNoRedirect(client)
	defer client.HTTP.CloseIdleConnections()
	request := FleetCloseRequest{Operation: operation, SignedRelease: signed, Worker: &fleetCloseWorker{
		Host: c.HostID, Machine: c.Name, PID: pid, Slot: slot,
	}}
	var closed FleetUpgradeStatus
	if err := client.Call(ctx, http.MethodPost, fleetClosePath, request, &closed); err != nil {
		return nil, err
	}
	return &closed, nil
}

func fleetCloseWorkerPID(ctx context.Context, c ServiceConfig, configHash string, d fleetInstallDeps) (int, error) {
	if c.Detection.OS == "linux" {
		out, err := d.command(ctx, "systemctl", "--user", "list-jobs", "--no-legend", "--no-pager", filepath.Base(c.Service))
		if err != nil || len(bytes.TrimSpace(out)) != 0 {
			return 0, errors.New("fleet close could not prove the worker has no pending service-manager job")
		}
	}
	identity, err := EnrollmentServiceHealth(ctx, c, d.command)
	if err != nil {
		return 0, err
	}
	pidText, _, _ := strings.Cut(identity, "/")
	pid, _ := strconv.Atoi(pidText)
	path := filepath.Join(c.State, fleetUpdateReceiptFile)
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return pid, nil
	}
	r, err := readFleetReceipt(path)
	if err != nil || r.ConfigSHA256 != configHash || r.Instruction.Host != c.HostID || r.Instruction.Machine != c.Name {
		return 0, errors.New("fleet close could not verify the local update receipt")
	}
	// The helper records restart intent before it contacts the manager. The
	// manager can own a restart after the helper exits. Require the actual
	// service to have moved past the process that restart would replace.
	if r.Phase == "restarting" || r.Phase == "failed" && (r.Failure == "fleet_restart_failed" || r.Failure == "fleet_health_failed") {
		if r.BeforePID <= 0 || r.BeforePID == pid {
			return 0, errors.New("fleet close could not prove the recorded worker restart settled")
		}
	}
	return pid, nil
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
		w := request.Worker
		if w == nil || w.Host != h.Host || w.Machine != m.ID || w.PID != p.PID ||
			w.Slot.SHA256 != artifact.SHA256 || w.Slot.Size != artifact.Size {
			return fleetError("fleet_close_helper_unproven")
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
