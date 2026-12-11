package worker

import (
	"fmt"
	"log"
	"slices"
	"time"

	"mycelium/v7/contract"
)

// The one move path (spec §2.5): owner return, sleep, leave, preemption,
// rank, scarce-host yield, shared-host pressure, memory stops, upgrade
// drains and maintenance all stop an attempt here, and a tree the queue
// let go (stale, released, slept) ends through the same stopTreeLocked. A saving job gets
// SIGTERM and its save grace. Other planned moves can also allow time to
// exit after SIGTERM. The worker kills the tree at the end of its grace
// except on XPU, where it waits for cooperative exit. The job keeps its ID
// and key and spends no retry: the queue reads that from the planned outcome.

// firstSaveWindow is the grace before a job's first measured save. A first
// save has no timing evidence: at 100 MB/s a 41 GiB save takes about seven
// minutes, and reaching a safe point can take as long again (#2653). Then
// the tree is killed and the last accepted save stays the resume point.
const firstSaveWindow = contract.FirstSaveGrace

type stopReq struct {
	cause        contract.StopCause
	save         bool          // ask a saving job to save and exit
	kill         bool          // kill the tree now
	grace        time.Duration // the queue's fixed shutdown allowance
	window       time.Duration
	ordered      bool
	wall         bool // the job's own wall time ran out
	reading      *contract.MemoryStopReading
	reason       string // a memory stop's pool, footprint, E, free and reserve
	ramAtReserve bool   // the worker's stop was ordered on a measured shortage
}

// stopRecord survives takeover. The journal timestamp precedes the
// signal and the deadline never moves on a replay or a cancel.
type stopRecord struct {
	Kind         contract.StopCause          `json:"kind,omitempty"`
	Local        bool                        `json:"local,omitempty"`
	Save         bool                        `json:"save,omitempty"`
	Wall         bool                        `json:"wall,omitempty"`
	Started      time.Time                   `json:"started"`
	Grace        time.Duration               `json:"grace"`
	Deadline     time.Time                   `json:"deadline,omitzero"`
	Window       time.Duration               `json:"window"`
	Delivery     time.Time                   `json:"delivery,omitzero"`
	Escalation   time.Time                   `json:"escalation,omitzero"`
	Memory       *contract.MemoryStopReading `json:"memory,omitempty"`
	RAMAtReserve bool                        `json:"ram_at_reserve,omitempty"`
	Reason       string                      `json:"reason,omitempty"`
}

func (s *stopRecord) request() stopReq {
	return stopReq{cause: s.Kind, save: s.Save, wall: s.Wall, reading: s.Memory, reason: s.Reason, ramAtReserve: s.RAMAtReserve}
}

func (r *stopReq) outcome() (contract.Outcome, *contract.Cause) {
	switch {
	case r.cause == contract.StopCancel:
		return contract.OutcomeCancelled, &contract.Cause{Operation: "stop", Class: "cancelled", Code: string(contract.StopCancel)}
	case r.wall:
		return contract.OutcomeJobFault, &contract.Cause{Operation: "run", Class: "job", Code: "wall_time_exceeded"}
	case r.ramAtReserve:
		return contract.OutcomePlanned, &contract.Cause{Operation: "memory", Class: "planned",
			Code: contract.CauseMemoryOverExpected, Reason: r.reason, RAMAtReserve: true}
	}
	return contract.OutcomePlanned, &contract.Cause{Operation: "stop", Class: "planned", Code: string(r.cause)}
}

func (w *worker) haltLocked(a *attempt, r stopReq) {
	if a.letGo || a.phase == contract.PhaseExited || a.phase == contract.PhaseReleased || a.phase == contract.PhaseRefused {
		return
	}
	w.requestStopLocked(a, r)
}

// requestStopLocked handles running trees and teardown after custody was
// fenced. No second request can change the first escalation deadline.
func (w *worker) requestStopLocked(a *attempt, r stopReq) {
	if r.reading == nil {
		r.reading = w.sample.MemoryAtStop(a.ref)
	}
	if a.stop == nil {
		a.stop = &r
		now := w.clock.Now()
		window := r.window
		if window <= 0 {
			window = max(w.stopWindow, 3*time.Second, 3*w.period)
		}
		grace := r.grace
		if grace <= 0 {
			grace = contract.StopGrace(r.save, a.launch.SaveTime, window)
		}
		a.stopFirst = stopRecord{Kind: r.cause, Local: !r.ordered, Save: r.save, Wall: r.wall, Started: now,
			Grace: grace, Window: window, Memory: r.reading, RAMAtReserve: r.ramAtReserve, Reason: r.reason}
	} else {
		if r.cause == contract.StopCancel {
			a.stop.cause = contract.StopCancel
		}
		if r.wall && !a.stop.wall || r.ramAtReserve && !a.stop.ramAtReserve {
			w.addStopEvidenceLocked(a, r)
		}
	}
	if a.proc == nil {
		a.stopLaunch()
		return
	}
	w.signalStopLocked(a, r.kill)
}

func (w *worker) addStopEvidenceLocked(a *attempt, r stopReq) {
	first := a.stopFirst
	if r.wall {
		a.stop.wall, first.Wall = true, true
	}
	if r.ramAtReserve {
		a.stop.ramAtReserve, a.stop.reading, a.stop.reason = true, r.reading, r.reason
		first.RAMAtReserve, first.Memory, first.Reason = true, r.reading, r.reason
	}
	a.stopFirst = first
	if a.rec.Stop != nil {
		rec := a.rec
		rec.Stop = &first
		if err := writeStopRecord(w.cfg.Node.StateRoot, rec); err != nil {
			log.Printf("worker: %v: stop evidence: %v", a.ref, err)
		} else {
			a.rec.Stop = rec.Stop
		}
	}
}

func (w *worker) signalStopLocked(a *attempt, hard bool) {
	if a.stopFirst.Delivery.IsZero() {
		first := a.stopFirst
		// A frozen launcher may be inside the launch lock. Let it complete
		// the handoff before attempting delivery on the same lock.
		if a.phase == contract.PhaseFrozen {
			if err := a.proc.Thaw(first.Save); err != nil {
				log.Printf("worker: %v: thaw: %v", a.ref, err)
				if hard && !a.xpu {
					w.killTreeLocked(a)
				}
				return
			}
			a.frozenAt, a.phase = time.Time{}, contract.PhaseRunning
		}
		record := func() error {
			delivered := w.clock.Now()
			first.Delivery = delivered
			first.Deadline = delivered.Add(first.Grace)
			rec := a.rec
			rec.Stop = &first
			if err := writeStopRecord(w.cfg.Node.StateRoot, rec); err != nil {
				log.Printf("worker: %v: stop journal: %v", a.ref, err)
				if !hard {
					return err
				}
			} else {
				a.rec.Stop, a.stopFirst = rec.Stop, first
			}
			return nil
		}
		var err error
		if ordered, ok := a.proc.(interface{ TerminateWithRecord(func() error) error }); ok {
			err = ordered.TerminateWithRecord(record)
		} else if err = record(); err == nil {
			err = a.proc.Terminate()
		}
		if err != nil {
			log.Printf("worker: %v: terminate: %v", a.ref, err)
			if !a.stopFirst.Delivery.IsZero() {
				a.stopFirst.Delivery, a.stopFirst.Deadline = time.Time{}, time.Time{}
				failed := a.stopFirst
				a.rec.Stop = &failed
				if err := writeStopRecord(w.cfg.Node.StateRoot, a.rec); err != nil {
					log.Printf("worker: %v: record failed delivery: %v", a.ref, err)
				}
			}
			if !hard {
				return
			}
		}
		if first.Save && !hard {
			a.phase = contract.PhaseSaving
		}
	}
	if a.xpu {
		return
	}
	if hard {
		w.killTreeLocked(a)
		return
	}
	w.escalateStopLocked(a)
}

func (w *worker) escalateStopLocked(a *attempt) {
	if a.stopTimer || a.stopFirst.Delivery.IsZero() {
		return
	}
	a.stopTimer = true
	due := w.clock.After(max(0, a.stopFirst.Deadline.Sub(w.clock.Now())))
	go func() {
		select {
		case <-due:
			w.mu.Lock()
			defer w.mu.Unlock()
			if a.proc != nil && a.phase != contract.PhaseExited && a.phase != contract.PhaseReleased {
				select {
				case <-a.exited:
				default:
					w.killTreeLocked(a)
				}
			}
		case <-a.exited:
		case <-w.ctx.Done():
		}
	}()
}

// retryStopsLocked retries only requests for the exact tree we still own.
// Adopted stops re-arm their original deadline after the first check-in.
func (w *worker) retryStopsLocked() {
	for _, a := range w.attempts {
		if a.stop != nil && a.proc != nil && a.phase != contract.PhaseExited && a.phase != contract.PhaseReleased {
			w.signalStopLocked(a, false)
		}
	}
}

// releaseLocked: the queue settled the attempt. Clean it and report it
// released once. Releasing a tree that still runs kills it first.
func (w *worker) releaseLocked(a *attempt) {
	if a.settled || a.phase == contract.PhaseRefused {
		a.keepReport = true
		a.releaseOnce.Do(func() { close(a.released) })
		return
	}
	w.abandonLocked(a, true)
}

// abandonLocked lets go of an attempt the queue no longer wants here (a
// stale report, a sleep notice, a release before the result): end the tree
// through the stop path, with no save (the queue has moved the job, and its
// save would be refused), and let the life goroutine clean after exact
// exit. An XPU tree already asked to stop has had its SIGTERM.
func (w *worker) abandonLocked(a *attempt, keepReport bool) {
	if a.letGo {
		return
	}
	a.letGo, a.keepReport = true, keepReport
	a.cancel()
	if a.proc != nil && a.phase != contract.PhaseExited && a.phase != contract.PhaseReleased {
		w.requestStopLocked(a, stopReq{})
	}
}

func (w *worker) killTreeLocked(a *attempt) {
	if a.xpu {
		return
	}
	prior := a.stopFirst
	if prior.Escalation.IsZero() {
		first := prior
		first.Escalation = w.clock.Now()
		w.journalEscalationLocked(a, first)
	}
	if err := a.proc.Kill(); err != nil {
		log.Printf("worker: %v: kill: %v", a.ref, err)
		w.journalEscalationLocked(a, prior)
	}
}

func (w *worker) journalEscalationLocked(a *attempt, first stopRecord) {
	rec := a.rec
	rec.Stop = &first
	if err := writeStopRecord(w.cfg.Node.StateRoot, rec); err != nil {
		log.Printf("worker: %v: escalation journal: %v", a.ref, err)
		return
	}
	a.rec.Stop, a.stopFirst = rec.Stop, first
}

// ownerRule applies MY-65 and MY-72 to one sample. A personal machine its
// owner switched On lends fully: the owner's own activity freezes nothing.
// Otherwise the owner's return freezes every running attempt's tree at once;
// if the owner leaves within their usual pause it thaws and continues. If
// they stay a full pause, a saving job thaws at background priority, saves
// and moves; a job that can't save stays frozen until they leave.
func (w *worker) ownerRule(s contract.Sample) {
	pause := s.Owner.Pause
	here := s.Owner.Personal && !s.Owner.LendingOn && s.Owner.OwnerHere
	now := w.clock.Now()
	for _, a := range w.attempts {
		if !a.live() || a.stop != nil {
			continue
		}
		switch {
		case a.phase == contract.PhaseRunning && here && !a.xpu:
			if err := a.proc.Freeze(); err != nil {
				log.Printf("worker: %v: freeze: %v", a.ref, err)
				continue
			}
			a.phase, a.frozenAt = contract.PhaseFrozen, now
		case a.phase == contract.PhaseFrozen && !here:
			if err := a.proc.Thaw(false); err != nil {
				log.Printf("worker: %v: thaw: %v", a.ref, err)
				continue
			}
			a.phase, a.frozenAt = contract.PhaseRunning, time.Time{}
		case a.phase == contract.PhaseFrozen && a.launch.Resumable && pause > 0 && now.Sub(a.frozenAt) >= pause:
			w.haltLocked(a, stopReq{cause: contract.StopOwner, save: true})
		}
	}
}

// memoryRule applies R4 to complete paired readings at the RAM reserve.
func (w *worker) memoryRule(s contract.Sample) bool {
	stopped := false
	for _, p := range s.Pools {
		if !p.AtReserve() {
			continue
		}
		for _, r := range s.Attempts {
			a := w.attempts[r.Ref]
			if r.Incomplete || a == nil || !a.live() || a.mainStarted() == nil || a.stop != nil && a.stop.ramAtReserve {
				continue
			}
			e, ok := a.launch.Expected[p.Name]
			fp := r.Footprint[p.Name]
			if !ok || fp <= e {
				continue
			}
			stopped = true
			w.haltLocked(a, stopReq{cause: contract.StopMemory, kill: true, ramAtReserve: true, reading: s.MemoryAtStop(r.Ref),
				reason: fmt.Sprintf("%s: footprint %s over its expected %s (free %s, reserve %s, OS pressure %t)",
					w.ramPoolName(), gib(fp), gib(e), gib(p.FreeBytes), gib(p.ReserveBytes), p.Pressure)})
		}
	}
	return stopped
}

func (w *worker) ramPoolName() string {
	if slices.ContainsFunc(w.inventory.Devices, func(d contract.Device) bool { return d.Unified }) {
		return "unified memory"
	}
	return "host RAM"
}

func gib(b uint64) string { return fmt.Sprintf("%.2f GiB", float64(b)/(1<<30)) }
