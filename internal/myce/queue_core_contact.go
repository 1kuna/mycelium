//go:build queuecore

package myce

import (
	"errors"
	"math"
	"time"
)

// prepareCoreContact owns the incoming report before the writer. A report's
// relative ages use ingress time, while accepted contact uses the group clock.
func prepareCoreContact(c Checkin, receivedAt time.Time) (Checkin, error) {
	c, err := normalizeAttemptCheckin(c)
	if err != nil {
		return c, err
	}
	if err := validateCurrentCheckin(c); err != nil {
		return c, err
	}
	c = receivedDeviceTelemetry(c, receivedAt)
	m := cloneMachine(&c.Machine)
	if err := inventoryTarget(&m); err != nil {
		return c, err
	}
	if _, err := MemoryCeilingConfig(m.HostMemoryBudgetGB, m.MemoryCeilingSlackGB, 0); err != nil {
		return c, err
	}
	if !validMemoryValue(m.HostAvailableMemoryGB) || !validMemoryValue(m.HostMemoryBudgetGB) || !validMemoryValue(m.MemoryCeilingSlackGB) {
		return c, errors.New("invalid host memory report")
	}
	if m.CPUReserveCores < 0 || m.CPUBudgetCores < 0 {
		return c, errors.New("CPU reserve and allowance must be nonnegative")
	}
	if m.MaxJobs < 0 {
		return c, errors.New("max-jobs must be nonnegative")
	}
	if m.ID == "" || m.Session == "" || !validGPU(m.GPU) || !validMemoryValue(m.TotalMemoryGB) ||
		m.FreeMemoryGB < 0 || math.IsNaN(m.FreeMemoryGB) || math.IsInf(m.FreeMemoryGB, 0) {
		return c, errors.New("invalid machine report")
	}
	m.Disabled, m.LastResort, m.Suspect = "", false, false
	m.ExternalMemory, m.HostMemoryDerivation = nil, nil
	m.EphemeralRefusal, m.FleetProofIssue = c.ephemeralRefusal, c.fleetProofIssue
	c.Machine = m
	return c, nil
}

// acceptCoreContact edits the session fence and contact record. Its caller
// reconciles worker handover and release custody before accepting a new
// session, and supplies any change in admission facts found during preparation.
func acceptCoreContact(tx *coreTx, c Checkin, allowance, arrivalAllowance time.Duration, planningChanged bool) error {
	m := c.Machine
	key := coreMachineKey(m.ID)
	previous, _ := tx.Get(key)
	lastReport, _ := tx.Get(coreReportKey(m.ID))
	if previous != nil {
		old := previous.machine
		if hostID(old) != hostID(&m) {
			return errors.New("machine physical host identity changed")
		}
		if old.Session != m.Session && !old.Gone && !(c.Fresh && c.PreviousSession == old.Session) {
			return errors.New("machine name already joined; leave the other worker first")
		}
		if old.Session == m.Session {
			m.Leaving = m.Leaving || old.Leaving
		}
		planningChanged = planningChanged || old.Session != m.Session || old.Gone || old.Suspect ||
			old.Leaving != m.Leaving || old.Recovering != c.Recovering
	}
	m.LastSeen, m.DiskReceivedAt = tx.Now(), tx.Now()
	m.Gone, m.Recovering, m.RecoveringSince, m.RecoveryNeedsAttention = false, c.Recovering, nil, false
	if m.Recovering {
		since := m.LastSeen
		if previous != nil && previous.machine.Session == m.Session && previous.machine.RecoveringSince != nil {
			since = *previous.machine.RecoveringSince
		}
		m.RecoveringSince = &since
	}
	contact := contactEvidence{Session: m.Session, Seen: m.LastSeen, Allowance: allowance, ArrivalAllowance: arrivalAllowance}
	tx.Set(key, &coreRecord{machine: &m, contact: contact})
	tx.Set(coreReportKey(m.ID), &coreRecord{machine: &m})
	if planningChanged || lastReport == nil {
		tx.InvalidatePlan(m.ID)
	}
	return nil
}

func currentCoreAttempt(tx *coreTx, r Result) (*Job, error) {
	record, _ := tx.Get(coreJobKey(r.ID))
	if record == nil {
		return nil, ErrStale
	}
	j := record.job
	if (j.State != "running" && j.State != "stopping") || !attemptRecordFor(j, j.Machine).ownsResult(&r) {
		return nil, ErrStale
	}
	return j, nil
}

// markCoreStarted commits the fact once for the exact live execution. Launch
// authorisation checks resource, handover, deadline and custody gates first.
func markCoreStarted(tx *coreTx, r Result) error {
	current, err := currentCoreAttempt(tx, r)
	if err != nil {
		return err
	}
	m, _ := tx.Get(coreMachineKey(r.Machine))
	if m == nil || m.machine.Session != r.Session || current.State != "running" ||
		current.ReleaseConfirmed || !dependencyReady(current) || cancelled(current) {
		return ErrStale
	}
	if current.StartedAt != nil {
		return nil
	}
	j := tx.Edit(coreJobKey(r.ID)).job
	now := tx.Now().Round(0)
	j.StartedAt, j.MaintenanceResume, j.Reason = &now, nil, ""
	for i := range j.Copies {
		c := &j.Copies[i]
		if c.Attempt == r.Attempt && c.Machine == r.Machine && c.Session == r.Session && c.StartedAt == nil {
			c.StartedAt = &now
		}
	}
	if j.Spec.StartBy != nil && j.StartWindow == 0 {
		j.StartWindow = j.Spec.StartBy.Sub(j.Queued)
	}
	if j.Spec.Priority == "production" {
		since := j.Queued
		if j.Dependency != nil && j.Dependency.ReadyAt != nil {
			since = *j.Dependency.ReadyAt
		}
		root := tx.Edit(coreRootKey).root
		root.ProductionStarts = append(root.ProductionStarts, ProductionStart{At: now, Job: j.ID, Seconds: now.Sub(since.Round(0)).Seconds()})
	}
	return nil
}
