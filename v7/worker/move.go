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
// SIGTERM and its grace, then the tree is killed (XPU attempts are
// cooperative and are not); non-saving work stops at once. The job keeps
// its ID and key and spends no retry: the queue reads that from the
// planned outcome.

// firstSaveWindow is the grace before a job's first measured save. A first
// save has no timing evidence: at 100 MB/s a 41 GiB save takes about seven
// minutes, and reaching a safe point can take as long again (#2653). Then
// the tree is killed and the last accepted save stays the resume point.
const firstSaveWindow = 15 * time.Minute

type stopReq struct {
	Cause        contract.StopCause          `json:"cause,omitempty"`
	Save         bool                        `json:"save,omitempty"`  // ask a saving job to save and exit
	Kill         bool                        `json:"kill,omitempty"`  // kill the tree now
	Grace        time.Duration               `json:"grace,omitempty"` // 0 = the measured rule
	Wall         bool                        `json:"wall,omitempty"`  // the job's own wall time ran out
	Reading      *contract.MemoryStopReading `json:"reading,omitempty"`
	Reason       string                      `json:"reason,omitempty"` // the memory stop's triggering sample
	RAMAtReserve bool                        `json:"ram_at_reserve,omitempty"`
}

// saveGrace is the measured save time plus one control window, the time to
// reach the job's next safe point, which the measured save also bounds.
func saveGrace(l *contract.Launch) time.Duration {
	if l.SaveTime <= 0 {
		return firstSaveWindow
	}
	return 2 * l.SaveTime
}

// outcome attributes an attempt that ended after a stop. Cancellation wins
// over everything; an attempt over its expected peak is the job's fault and
// teaches R5; the wall time is the job's own limit; every other stop is
// planned and teaches nothing.
func (r *stopReq) outcome(peaks map[string]contract.PoolPeak) (contract.Outcome, *contract.Cause) {
	over := false
	for _, p := range peaks {
		over = over || p.OverE
	}
	switch {
	case r.Cause == contract.StopCancel:
		return contract.OutcomeCancelled, &contract.Cause{Operation: "stop", Class: "cancelled", Code: string(contract.StopCancel)}
	case r.Cause == contract.StopMemory && (over || r.Reason != ""):
		return contract.OutcomeJobFault, &contract.Cause{Operation: "memory", Class: "job",
			Code: contract.CauseMemoryOverExpected, Reason: r.Reason, RAMAtReserve: r.RAMAtReserve}
	case r.Wall:
		return contract.OutcomeJobFault, &contract.Cause{Operation: "run", Class: "job", Code: "wall_time_exceeded"}
	}
	return contract.OutcomePlanned, &contract.Cause{Operation: "stop", Class: "planned", Code: string(r.Cause)}
}

// haltLocked stops an attempt. A completion already seen wins. A later
// request can take over a drain, cancel an attempt, or escalate a stop.
func (w *worker) haltLocked(a *attempt, r stopReq) {
	if r.Reading == nil {
		r.Reading = w.sample.MemoryAtStop(a.ref)
	}
	if a.launch.Pipeline != nil {
		// Task commits are the checkpoint. Ask the resident to exit at a
		// safe point even though it has no checkpoint publisher.
		r.Save = r.Save || !r.Wall && r.Cause != contract.StopMemory
		r.Kill = r.Kill || r.Wall && a.rec.Stop != nil
	}
	switch {
	case a.letGo || a.phase == contract.PhaseExited || a.phase == contract.PhaseReleased || a.phase == contract.PhaseRefused:
		return
	case a.rec.Stop != nil:
		stop := a.rec.Stop
		changed := r.Cause != stop.Cause && (r.Cause == contract.StopCancel || stop.Cause == contract.StopDrain && r.Cause != "")
		if changed {
			stop.Cause, stop.Wall, stop.Reading = r.Cause, false, r.Reading
		}
		escalate := r.Kill && !stop.Kill
		if escalate {
			stop.Kill = true
			if r.Reason != "" && stop.Cause != contract.StopCancel {
				stop.Cause, stop.Reason, stop.RAMAtReserve, stop.Wall = r.Cause, r.Reason, r.RAMAtReserve, false
				stop.Reading = r.Reading
			}
		}
		if changed || escalate {
			w.recordStopLocked(a)
		}
		if escalate && a.proc != nil && !a.xpu {
			killTree(a)
		}
		return
	}
	a.rec.Stop = &r
	if a.proc == nil {
		a.stopLaunch() // still staging or preparing: nothing runs yet
		return
	}
	w.recordStopLocked(a)
	w.resumeStopLocked(a, r)
}

// Record the decision before signalling so adoption can attribute the exit
// even when the worker restarts before sending a check-in.
func (w *worker) recordStopLocked(a *attempt) {
	if a.rec.Custody != nil {
		if err := writeRecord(w.cfg.Node.StateRoot, a.rec); err != nil {
			log.Printf("worker: %v: record stop: %v", a.ref, err)
		}
	}
}

func (w *worker) resumeStopLocked(a *attempt, r stopReq) {
	w.stopTreeLocked(a, r)
	if r.Save && !r.Kill {
		a.phase = contract.PhaseSaving
	}
}

// stopTreeLocked is the one way the worker ends a running tree, for a stop
// the queue ordered and for a tree it let go: SIGTERM, then a kill after
// the grace (at once without one). An XPU tree is cooperative: a kernel
// has no safe point we can prove, and a kill while one runs can wedge the
// driver, so it gets SIGTERM and is waited for, even on a kill request.
func (w *worker) stopTreeLocked(a *attempt, r stopReq) {
	if a.phase == contract.PhaseFrozen {
		// A frozen tree can't reach a save point. A saving job thaws at
		// background priority while the owner is still here (MY-65).
		if err := a.proc.Thaw(r.Save); err != nil {
			log.Printf("worker: %v: thaw: %v", a.ref, err)
		}
		a.frozenAt = time.Time{}
		a.phase = contract.PhaseRunning
	}
	if r.Kill && !a.xpu {
		killTree(a)
		return
	}
	if err := a.proc.Terminate(); err != nil {
		log.Printf("worker: %v: terminate: %v", a.ref, err)
	}
	if a.xpu {
		return
	}
	grace := r.Grace
	if r.Save && grace <= 0 {
		grace = saveGrace(&a.launch)
	}
	if grace <= 0 {
		killTree(a)
		return
	}
	due := w.clock.After(grace) // registered now, so a clock advance can't miss it
	go func() {
		select {
		case <-due:
			w.mu.Lock()
			if a.live() {
				killTree(a)
			}
			w.mu.Unlock()
		case <-a.exited:
		case <-a.ctx.Done(): // let go: abandonLocked ended the tree
		}
	}()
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
	if a.proc != nil && a.phase != contract.PhaseExited && a.phase != contract.PhaseReleased && (a.rec.Stop == nil || !a.xpu) {
		w.stopTreeLocked(a, stopReq{})
	}
}

func killTree(a *attempt) {
	if err := a.proc.Kill(); err != nil {
		log.Printf("worker: %v: kill: %v", a.ref, err)
	}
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
		if !a.live() || a.rec.Stop != nil {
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
		case a.phase == contract.PhaseFrozen && (a.launch.Resumable || a.launch.Pipeline != nil) && pause > 0 && now.Sub(a.frozenAt) >= pause:
			w.haltLocked(a, stopReq{Cause: contract.StopOwner, Save: true})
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
			if r.Incomplete || a == nil || !a.live() || a.mainStarted() == nil || a.rec.Stop != nil && a.rec.Stop.Kill {
				continue
			}
			e, ok := a.launch.Expected[p.Name]
			fp := r.Footprint[p.Name]
			if !ok || fp <= e {
				continue
			}
			stopped = true
			w.haltLocked(a, stopReq{Cause: contract.StopMemory, Kill: true, RAMAtReserve: true, Reading: s.MemoryAtStop(r.Ref),
				Reason: fmt.Sprintf("%s: footprint %s over its expected %s (free %s, reserve %s, OS pressure %t)",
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
