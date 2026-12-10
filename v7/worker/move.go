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
	cause        contract.StopCause
	save         bool          // ask a saving job to save and exit
	kill         bool          // kill the tree now
	grace        time.Duration // bound on save-and-exit; 0 = the measured rule
	xe           string        // Xe kernel event that ended the attempt
	wall         bool          // the job's own wall time ran out
	reading      *contract.MemoryStopReading
	reason       string // a memory stop's pool, footprint, E, free and reserve
	ramAtReserve bool   // the worker's stop was ordered on a measured shortage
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
	case r.cause == contract.StopCancel:
		return contract.OutcomeCancelled, &contract.Cause{Operation: "stop", Class: "cancelled", Code: string(contract.StopCancel)}
	case r.cause == contract.StopMemory && (over || r.reason != ""):
		return contract.OutcomeJobFault, &contract.Cause{Operation: "memory", Class: "job",
			Code: contract.CauseMemoryOverExpected, Reason: r.reason, RAMAtReserve: r.ramAtReserve}
	case r.xe != "":
		c := &contract.Cause{Operation: "xe", Class: "job", Code: r.xe,
			Reason: "Xe execution queue faulted. Check the workload's GPU logs and device memory access."}
		if contract.XPUCardEvent(r.xe) {
			c.Class, c.Reason = string(contract.OutcomeHostFault), "Xe reset or wedged the assigned card"
			return contract.OutcomeHostFault, c
		}
		return contract.OutcomeJobFault, c
	case r.wall:
		return contract.OutcomeJobFault, &contract.Cause{Operation: "run", Class: "job", Code: "wall_time_exceeded"}
	}
	return contract.OutcomePlanned, &contract.Cause{Operation: "stop", Class: "planned", Code: string(r.cause)}
}

// haltLocked stops an attempt. A completion already seen wins; a second
// stop can only turn into a cancellation or escalate to a kill.
func (w *worker) haltLocked(a *attempt, r stopReq) {
	if r.reading == nil {
		r.reading = w.sample.MemoryAtStop(a.ref)
	}
	switch {
	case a.letGo || a.phase == contract.PhaseExited || a.phase == contract.PhaseReleased || a.phase == contract.PhaseRefused:
		return
	case a.stop != nil:
		if r.cause == contract.StopCancel {
			a.stop.cause, a.stop.wall, a.stop.reading = contract.StopCancel, false, r.reading
			w.recordXEStop(a, "")
		} else if r.xe != "" && a.stop.cause != contract.StopCancel &&
			(a.stop.xe == "" || contract.XPUCardEvent(r.xe) && !contract.XPUCardEvent(a.stop.xe)) {
			a.stop.cause, a.stop.xe = r.cause, r.xe
			w.recordXEStop(a, r.xe)
		}
		if r.kill && !a.stop.kill {
			a.stop.kill = true
			if r.reason != "" && a.stop.cause != contract.StopCancel && a.stop.xe == "" {
				a.stop.cause, a.stop.reason, a.stop.ramAtReserve, a.stop.wall = r.cause, r.reason, r.ramAtReserve, false
				a.stop.reading = r.reading
			}
			if a.proc != nil && !a.xpu {
				killTree(a)
			}
		}
		return
	}
	a.stop = &r
	if r.xe != "" {
		w.recordXEStop(a, r.xe)
	}
	if a.proc == nil {
		a.stopLaunch() // still staging or preparing: nothing runs yet
		return
	}
	w.stopTreeLocked(a, r)
	if r.save && !r.kill {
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
		if err := a.proc.Thaw(r.save); err != nil {
			log.Printf("worker: %v: thaw: %v", a.ref, err)
		}
		a.frozenAt = time.Time{}
		a.phase = contract.PhaseRunning
	}
	if r.kill && !a.xpu {
		killTree(a)
		return
	}
	if err := a.proc.Terminate(); err != nil {
		log.Printf("worker: %v: terminate: %v", a.ref, err)
	}
	if a.xpu {
		return
	}
	grace := r.grace
	if r.save && grace <= 0 {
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
	if a.proc != nil && a.phase != contract.PhaseExited && a.phase != contract.PhaseReleased && (a.stop == nil || !a.xpu) {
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
			if r.Incomplete || a == nil || !a.live() || a.mainStarted() == nil || a.stop != nil && a.stop.kill {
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
