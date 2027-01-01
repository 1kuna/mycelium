package core

import (
	"context"
	"log"
	"maps"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// Tick applies custody expiry and clocked stops, then replans.
func (q *Queue) Tick(ctx context.Context) error {
	return q.TickAt(ctx, q.clock.Now())
}

// TickAt also knows when the driver's timer should have fired.
func (q *Queue) TickAt(_ context.Context, scheduled time.Time) error {
	q.mu.Lock()
	now := q.clock.Now()
	q.mu.noteDelay(scheduled, now)
	q.markAway(now)
	lost, err := q.stageTick()
	if err == nil {
		q.publishLosses(lost)
	}
	q.mu.Unlock()
	if err != nil {
		return err
	}
	logLosses(lost)
	return q.planPass()
}

func (q *Queue) stageTick() ([]machineLoss, error) {
	var lost []machineLoss
	err := q.tx(func(w *txn) error {
		lost = q.tickMachines(w)
		q.tickPipelineItems(w)
		return nil
	})
	return lost, err
}

func (q *Queue) publishLosses(lost []machineLoss) {
	for _, l := range lost {
		if m := q.machines[l.machine]; m.lastSeen.Equal(l.lastSeen) {
			m.lost = true
		}
	}
}

func logLosses(lost []machineLoss) {
	for _, l := range lost {
		log.Printf("queue: machine %q lost: last check-in %v, last contact %v, deadline %v",
			l.machine, l.lastSeen.UTC(), l.contact.UTC(), l.deadline.UTC())
	}
}

type machineLoss struct {
	machine                     string
	lastSeen, contact, deadline time.Time
}

// lossDeadlines takes one transport snapshot. A majority outage gets one
// extra recovery window, for both expiry and an unrelated session's bind.
// A machine already overdue while another overdue one still reported left on
// its own, so it isn't part of the outage: counting it would double the wait
// for every later loss in a fleet that machines join and leave.
func (q *Queue) lossDeadlines(now time.Time) map[string]machineLoss {
	q.contactMu.Lock()
	defer q.contactMu.Unlock()
	return q.lossDeadlinesLocked(now)
}

func (q *Queue) lossDeadlinesLocked(now time.Time) map[string]machineLoss {
	deadlines := make(map[string]machineLoss, len(q.machines))
	var newest time.Time // the last word of any overdue machine
	for id, m := range q.machines {
		arrived := q.contacts[id].arrived
		heard := maxTime(q.openedAt, m.lastSeen, arrived)
		deadlines[id] = machineLoss{id, m.lastSeen, arrived, heard.Add(machineLossGrace)}
		if !now.Before(heard.Add(machineLossGrace)) && heard.After(newest) {
			newest = heard
		}
	}
	past, all := 0, 0
	for _, l := range deadlines {
		if l.deadline.After(newest) {
			all++
			if !now.Before(l.deadline) {
				past++
			}
		}
	}
	if all >= 2 && 2*past > all {
		for id, l := range deadlines {
			if !now.Before(l.deadline) && l.deadline.After(newest) {
				l.deadline = l.deadline.Add(machineLossGrace)
				deadlines[id] = l
			}
		}
	}
	return deadlines
}

// tickMachines expires execution grants and bounds pending publication.
// A physical reservation stays held until exact release.
func (q *Queue) tickMachines(w *txn) []machineLoss {
	// Persist expiry so a later backwards clock adjustment cannot revive it.
	for id, holds := range q.hostHolds {
		if active := holds.Active(w.now); len(active) != len(holds) {
			w.setHostHolds(id, active)
		}
	}
	deadlines := q.lossDeadlines(w.now)
	var lost []machineLoss
	for id, l := range deadlines {
		if !q.machines[id].lost && !w.now.Before(l.deadline) {
			lost = append(lost, l)
		} else {
			delete(deadlines, id)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(q.attempts)) {
		a := q.attempts[id]
		_, silent := deadlines[a.Machine]
		q.tickGrant(w, a, silent || q.goesOnElsewhere(w, a))
	}
	q.tickStops(w)
	q.tickJobs(w)
	return lost
}

func (q *Queue) tickGrant(w *txn, a *store.Attempt, silent bool) {
	if silent && a.Executable() {
		q.expireGrant(w, w.attempt(store.AttemptID(a.Ref)))
		return
	}
	q.settleOverdueExpiry(w, a)
}

func maxTime(a, b, c time.Time) time.Time {
	if b.After(a) {
		a = b
	}
	if c.After(a) {
		a = c
	}
	return a
}

// tickStops escalates non-saving stops after their grace and one control
// window. The worker owns saving stops and priority moves. XPU attempts
// are cooperative.
func (q *Queue) tickStops(w *txn) {
	for _, id := range slices.Sorted(maps.Keys(q.attempts)) {
		a := w.attemptOr(id)
		s := a.Stop
		if s == nil || s.Save || s.Kill || priorityStop(s.Cause) || !a.Executable() || a.Target.Platform == "xpu" {
			continue
		}
		if w.now.After(s.At.Add(s.Grace + q.window(a.Machine))) {
			wa := w.attempt(id)
			k := *wa.Stop
			k.Kill = true
			wa.Stop = &k
		}
	}
}

func (q *Queue) tickJobs(w *txn) {
	for _, id := range slices.Sorted(maps.Keys(q.jobs)) {
		j := w.jobOr(id)
		switch {
		case j == nil || j.CancelledAt != nil:
		case j.State == contract.StateQueued && store.PieceHold(w.jobOr(j.Parent)) != nil:
			// An older queue could have resumed a piece's own pause while its parent was paused.
			q.pause(w, w.job(id), *store.PieceHold(w.jobOr(j.Parent)))
		case j.State == contract.StatePaused && j.Pause != nil && j.Pause.Until != nil && !w.now.Before(*j.Pause.Until) && j.Pause.Parent == "" && j.NeedsYou == "":
			// A fan-out's pause is its parent's: the parent's timer resumes
			// its pieces with it.
			q.resume(w, w.job(id))
		case len(j.Children) > 0:
		case j.State == contract.StateQueued && q.specRefusals[id] != nil:
			refusal := q.specRefusals[id]
			q.finish(w, w.job(id), contract.StateFailed, refusal.Code, refusal.Message+"; fix and resubmit")
		case j.State == contract.StateQueued && j.Spec.GiveUpAt != nil && !w.now.Before(*j.Spec.GiveUpAt):
			expired := w.job(id)
			expired.LastHold = q.waitState(j).Hold
			q.finish(w, expired, contract.StateFailed, "give_up_at_reached", "give-up time reached while still queued")
		case j.State == contract.StateQueued && j.Checkpoint.Whole() && q.nothingWakes(w, j) != "":
			q.startOver(w, w.job(id), "myce: it starts over, as no machine here can go on from its save now: "+q.nothingWakes(w, j))
		case q.startMissed(w, j):
			q.finish(w, w.job(id), contract.StateFailed, "start_deadline_exceeded", "production start deadline exceeded")
		}
	}
}

// nothingWakes says why no machine that is here, or off for now, can go on from the whole of j
// that was saved. It is "" when one can, however busy it is, and while one that
// is set to move jobs isn't ready for them.
func (q *Queue) nothingWakes(w *txn, j *store.Job) (why string) {
	if w.now.Sub(q.openedAt) < machineLossGrace { // not all have come back yet
		return ""
	}
	allowed, moves := q.policy.AllowedMachines(j.Spec), false
	for _, id := range slices.Sorted(maps.Keys(q.machines)) {
		m := q.machines[id]
		if !q.policyAllows(j.Spec, id) || allowed != nil && !slices.Contains(allowed, id) || slices.Contains(j.Spec.ExcludedMachines, id) {
			continue
		}
		inv := admissionInventory(&m.rec)
		lane, ok := inv.Lane(j.Checkpoint.Target)
		ready := ok && slices.Contains(lane.Sandbox, contract.SandboxMoves)
		if moves = moves || ready || inv.MovesJobs; m.lost || !ready {
			continue
		}
		not := lane.CantWake(j.Checkpoint.Needs)
		if not == "" { // one that is off comes back
			return ""
		}
		if m.rec.Off == "" {
			why = not
		}
	}
	if !moves {
		return "none it may use is set to move jobs any more"
	}
	return why
}

// startOver has a queued job go on without its save, and says why in its log.
func (q *Queue) startOver(w *txn, j *store.Job, why string) {
	at := contract.AttemptRef{Job: j.ID, Attempt: j.Checkpoint.Attempt}
	w.dropSave(j.Checkpoint)
	j.Checkpoint = nil
	w.note(j.ID, why)
	if j.Spec.Logs == "none" {
		return
	}
	w.extra = append(w.extra, func(tx *store.Tx) error {
		row, err := lastLog(tx, at)
		if err != nil {
			return err
		}
		if row == nil {
			row = &store.LogRow{Job: at.Job, Attempt: at.Attempt}
		}
		row.At, row.Text, row.Raw, row.Tail = w.now, why+"\n", nil, false // End stays: it is not of the attempt's own output
		_, err = tx.Append(store.Logs, *row, at.Job, w.now.UnixNano())
		return err
	})
}

// startMissed reports a production job whose command cannot have started
// before its start window closed. A start is judged only by the worker's
// stamp of when the command began (started). While a grant is live and no
// start is reported, the job misses its window only once the queue knows
// the command had not begun by the cutoff: the attempt ended (its machine
// has proved release, or its worker refused to start it),
// or the machine reports no start in a check-in it built after the cutoff.
// A check-in's reports hold as of its sample time, which the worker takes
// before it reads its attempts; when the check-in arrives decides nothing,
// so one built before the cutoff and delayed past it, by a queue restart
// or the network, never fails an on-time start.
func (q *Queue) startMissed(w *txn, j *store.Job) bool {
	if j.StartBy == nil || j.Starts > 0 || j.State != contract.StateQueued && j.State != contract.StateRunning {
		return false
	}
	cutoff := *q.startBy(j, w.now)
	if !w.now.After(cutoff) {
		return false
	}
	a := w.attemptOr(store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}))
	if a == nil || !a.Executable() {
		return true
	}
	if a.Phase == contract.PhaseRecovering {
		return false
	}
	m := q.machines[a.Machine]
	return m == nil || m.sample.At.After(cutoff)
}

// Reserve one writer turn per maintenance batch, just like a queue
// decision. Otherwise batches from independent sweeps can queue on the
// SQLite connection ahead of an already waiting custody change.
type maintenanceStore struct {
	*store.DB
	mu *queueLock
}

func (q *Queue) maintenance() maintenanceStore {
	return maintenanceStore{q.db, &q.mu}
}

func (s maintenanceStore) Write(fn func(*store.Tx) error) (seq uint64, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mu.outside(func() { seq, err = s.DB.WriteTimed(fn, &s.mu.timing) })
	s.mu.wrote, s.mu.failed = true, err != nil
	return seq, err
}

func (s maintenanceStore) Prune(before time.Time, limit int) (rows int64, err error) {
	_, err = s.Write(func(tx *store.Tx) (err error) {
		rows, err = tx.Prune(before, limit)
		return err
	})
	return rows, err
}

type pruningStore interface {
	Read(func(*store.Tx) error) error
	Write(func(*store.Tx) error) (uint64, error)
	Prune(time.Time, int) (int64, error)
}
