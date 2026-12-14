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
	q.mu.Lock()
	lost, err := q.local().stageTick()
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

func (q decision) stageTick() ([]machineLoss, error) {
	var lost []machineLoss
	err := q.change(func(w *txn) error {
		lost = q.tickMachines(w)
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
func (q *Queue) lossDeadlines(now time.Time) map[string]machineLoss {
	q.contactMu.Lock()
	defer q.contactMu.Unlock()
	return q.lossDeadlinesLocked(now)
}

func (q *Queue) lossDeadlinesLocked(now time.Time) map[string]machineLoss {
	deadlines := make(map[string]machineLoss, len(q.machines))
	past := 0
	for id, m := range q.machines {
		arrived := q.contacts[id].arrived
		deadline := maxTime(q.openedAt, m.lastSeen, arrived).Add(machineLossGrace)
		deadlines[id] = machineLoss{id, m.lastSeen, arrived, deadline}
		if !now.Before(deadline) {
			past++
		}
	}
	if len(deadlines) >= 2 && 2*past > len(deadlines) {
		for id, l := range deadlines {
			if !now.Before(l.deadline) {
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
	deadlines := q.lossDeadlines(w.now)
	var lost []machineLoss
	for id, l := range deadlines {
		if !q.machines[id].lost && !w.now.Before(l.deadline) {
			lost = append(lost, l)
		} else {
			delete(deadlines, id)
		}
	}
	q.tickTimers(w, deadlines)
	return lost
}

// A replicated loss is its own fenced command. In that case only the
// remaining timers run here, with no local transport observations.
func (q *Queue) tickTimers(w *txn, losses map[string]machineLoss) {
	for _, id := range slices.Sorted(maps.Keys(q.attempts)) {
		a := q.attempts[id]
		_, silent := losses[a.Machine]
		q.tickGrant(w, a, silent)
	}
	q.tickStops(w)
	q.tickJobs(w)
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

// tickStops escalates other stops after their grace and one control window.
// For priority moves the worker owns escalation, since only it knows when
// it sent SIGTERM. XPU attempts are cooperative.
func (q *Queue) tickStops(w *txn) {
	for _, id := range slices.Sorted(maps.Keys(q.attempts)) {
		a := w.attemptOr(id)
		s := a.Stop
		if s == nil || s.Kill || priorityStop(s.Cause) || !a.Executable() || a.Target.Platform == "xpu" {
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
		case q.startMissed(w, j):
			q.finish(w, w.job(id), contract.StateFailed, "start_deadline_exceeded", "production start deadline exceeded")
		}
	}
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

// prune removes records past retention (retention.go). It touches no
// in-memory queue state except under q.mu, and every statement reads only
// the rows it deletes through an index, in short transactions: after
// downtime the backlog is large, and every check-in's commit waits for the
// writer.
func (q *Queue) prune() error {
	return q.pruneWith(q.maintenance())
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
	s.mu.outside(func() { seq, err = s.DB.Write(fn) })
	return seq, err
}

func (s maintenanceStore) Prune(before time.Time, limit int) (rows int64, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mu.outside(func() { rows, err = s.DB.Prune(before, limit) })
	return rows, err
}

type pruningStore interface {
	Read(func(*store.Tx) error) error
	Write(func(*store.Tx) error) (uint64, error)
	Prune(time.Time, int) (int64, error)
}

// pruneBatch is the row count of one standalone maintenance write or lock
// hold: a check-in waits behind at most one batch, even on a loaded host.
const pruneBatch = 100
