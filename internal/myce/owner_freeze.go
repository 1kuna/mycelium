package myce

import (
	"syscall"
	"time"
)

const (
	ownerFreezeCapability = "owner_freeze_v1"
	ownerIdleReason       = "waiting for owner idle recovery"
	ownerFrozenReason     = "frozen: owner active"
	ownerSignalsFrozen    = "frozen: owner signals unavailable"
	ownerSignalsStale     = "owner signals stale"
	ownerInputUnavailable = "owner activity unavailable"
	ownerCheckpointStop   = "requeued: owner active; moving from checkpoint"
	ownerPressureStop     = "requeued: macOS critical memory pressure; parked attempt cannot checkpoint"
)

func (a Availability) freezeForOwner() bool {
	return a.Mode == "daily" && (a.Reason == ownerIdleReason || a.Reason == ownerSignalsStale || a.Reason == ownerInputUnavailable)
}

type ownerAction string

const (
	ownerThaw   ownerAction = ""
	ownerFreeze ownerAction = "freeze"
	ownerSave   ownerAction = "save"
	ownerShed   ownerAction = "shed"
)

// Presence control is local and reversible. It does not trip the irreversibly
// cancelled admission latch or record STOP/CONT as termination evidence.
// Return true when presence control owns this attempt's availability response.
func (p *process) controlOwner(now time.Time, a Availability) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ownerStop != "" {
		// A cooperative save must give way if power or heat becomes unsafe.
		if p.ownerStop == ownerCheckpointStop && p.job.Spec.localFiles() && !a.Available &&
			(!a.freezeForOwner() || a.Reason == ownerIdleReason && !a.safeToSave) {
			return false
		}
		p.deliverOwnerStopLocked(now)
		return true
	}
	if p.stopped || p.killed || p.stopAt != nil {
		return p.ownerFreezePending
	}
	if a.Available {
		p.ownerActiveSince = time.Time{}
		p.applyOwnerActionLocked(now, ownerThaw)
		return false
	}
	if a.Reason != ownerIdleReason {
		p.ownerActiveSince = time.Time{}
	} else if p.ownerActiveSince.IsZero() {
		p.ownerActiveSince = now
	}
	if !a.freezeForOwner() {
		// A missed probe, unplug or thermal hold cannot thaw a parked attempt.
		// The ordinary shutdown path still applies to attempts not yet parked.
		return p.ownerFreezePending
	}
	p.applyOwnerActionLocked(now, ownerFreeze)
	// Require another observed input at least one learned idle window after
	// freezing. A single touch followed by idle never initiates a move.
	if p.job.Spec.Resumable && a.safeToSave && !p.ownerActiveSince.IsZero() &&
		!a.ownerInput.Before(p.ownerActiveSince.Add(a.ownerPause)) && p.confirmedFrozenLocked() {
		p.applyOwnerActionLocked(now, ownerSave)
	}
	return true
}

func (p *process) confirmedFrozenLocked() bool {
	if p.custodian != nil {
		v := p.custodian.snapshot()
		return v.OwnerFrozen && !v.Finished
	}
	return p.ownerFrozen && !p.killed
}

func (p *process) frozenForOwner() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.confirmedFrozenLocked()
}

func (p *process) applyOwnerActionLocked(now time.Time, action ownerAction) bool {
	if p.ownerStop != "" {
		p.deliverOwnerStopLocked(now)
		return false
	}
	if p.stopped || p.killed || p.stopAt != nil {
		return false
	}
	if p.custodian != nil {
		if !p.custodian.setOwnerAction(action) {
			return false
		}
		switch action {
		case ownerFreeze:
			p.ownerFreezePending = true
		case ownerThaw:
			p.ownerFreezePending = false
		case ownerSave:
			p.ownerStop = ownerCheckpointStop
		case ownerShed:
			p.ownerStop = ownerPressureStop
		}
		return true
	}
	switch action {
	case ownerThaw:
		return p.resumeOwnerLocked()
	case ownerFreeze:
		if p.xpu {
			return false // No safe point is available to freeze a running kernel.
		}
		if p.ownerFrozen {
			return true
		}
		group, ok := p.ownerGroupLocked()
		if !ok {
			return false
		}
		p.ownerFreezePending = true // Resume even after partial signal delivery.
		p.ownerFrozen = signalWorkerSession(group, syscall.SIGSTOP) == nil
		return p.ownerFrozen
	case ownerSave:
		if !p.ownerFrozen || !p.job.Spec.Resumable || !p.backgroundOwnerSaveLocked() {
			return false
		}
		p.ownerStop = ownerCheckpointStop
		p.deliverOwnerStopLocked(now)
	case ownerShed:
		if !p.ownerFrozen || p.job.Spec.Resumable {
			return false
		}
		p.ownerStop = ownerPressureStop
		p.deliverOwnerStopLocked(now)
	}
	return true
}

func (p *process) deliverOwnerStopLocked(now time.Time) {
	if p.custodian != nil || p.stopped || p.killed || p.stopAt != nil {
		return
	}
	if _, ok := p.ownerGroupLocked(); !ok {
		return
	}
	if p.ownerStop == ownerPressureStop {
		p.deliverStopLocked(now, processStop{reason: moveSharedPressure, kill: true})
	} else {
		p.deliverStopLocked(now, processStop{reason: moveOwnerReturn, grace: p.localMoveGrace(), save: p.job.Spec.localFiles()})
	}
}

// The initial freeze and every subsequent thaw must refer to the same owned
// group. In particular a finished attempt cannot signal a recycled group ID.
func (p *process) ownerGroupLocked() (int, bool) {
	cmd, birth := p.cmd, p.birth
	if g := p.native; g != nil && g.supervisor != nil && g.supervisor.Process != nil {
		cmd = g.supervisor
		pid := cmd.Process.Pid
		birth = g.custody.Groups[pid][pid]
	}
	if cmd == nil || cmd.Process == nil || birth == "" {
		return 0, false
	}
	pid := cmd.Process.Pid
	current, err := processBirth(pid)
	return pid, err == nil && current == birth
}

func (p *process) resumeOwnerLocked() bool {
	if !p.ownerFreezePending {
		return true
	}
	group, ok := p.ownerGroupLocked()
	if !ok || signalWorkerSession(group, syscall.SIGCONT) != nil {
		return false
	}
	p.ownerFreezePending, p.ownerFrozen = false, false
	return true
}

func (p *process) backgroundOwnerSaveLocked() bool {
	group, ok := p.ownerGroupLocked()
	if !ok {
		return false
	}
	members, err := workerGroupMembers(group)
	if err != nil {
		return false
	}
	for _, pid := range members {
		_ = applySharedHostPriority(pid, &SharedHostProfile{})
	}
	return true
}

func (r Result) ownerStopReason() string {
	if r.PoliteStop && r.Interrupted && !r.Success && !r.OutOfMemory {
		switch r.Error {
		case ownerCheckpointStop, ownerPressureStop:
			return r.Error
		}
	}
	return ""
}

func (c *processControl) relieveOwnerMemory(now time.Time, a Availability) {
	if !a.Signals.memoryCritical || a.Available || a.Reason == ownerSignalsStale || !a.CheckedAt.After(c.ownerPressureAt) {
		return
	}
	// Let the preceding release reach the OS before acting on new pressure.
	// A critical snapshot can force at most one parked attempt off the host.
	for _, p := range c.processes {
		p.mu.Lock()
		draining := p.ownerStop != ""
		p.mu.Unlock()
		if draining {
			return
		}
	}
	for _, resumable := range []bool{true, false} {
		for _, p := range c.processes {
			if p.job.Spec.Resumable != resumable {
				continue
			}
			p.mu.Lock()
			released := false
			if p.confirmedFrozenLocked() {
				if !resumable {
					released = p.applyOwnerActionLocked(now, ownerShed)
				} else if a.safeToSave {
					released = p.applyOwnerActionLocked(now, ownerSave)
				}
			}
			p.mu.Unlock()
			if released {
				c.ownerPressureAt = a.CheckedAt
				return
			}
		}
	}
}
