package core

import (
	"context"
	"log"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// Tick runs the clocked decisions, then a plan pass: machines past their
// recovery deadline lose their grants, stops past their grace escalate to
// kill, give_up_at and production start windows fail visibly, timed pauses
// end, and history older than retention is pruned.
func (q *Queue) Tick(ctx context.Context) error {
	q.mu.Lock()
	var lost []machineLoss
	err := q.tx(func(w *txn) error {
		lost = q.tickMachines(w)
		q.tickStops(w)
		q.tickJobs(w)
		return nil
	})
	if err == nil {
		for _, l := range lost {
			q.machines[l.machine].lost = true
		}
	}
	q.mu.Unlock()
	if err != nil {
		return err
	}
	for _, l := range lost {
		log.Printf("queue: machine %q lost: last check-in %v, last contact %v, deadline %v (allowance %s)",
			l.machine, l.lastSeen.UTC(), l.contact.UTC(), l.deadline.UTC(), l.allowance)
	}
	if err := q.prune(); err != nil {
		return err
	}
	return q.planPass()
}

type machineLoss struct {
	machine                     string
	lastSeen, contact, deadline time.Time
	allowance                   time.Duration
}

// tickMachines ends expired grants so peers can take the work. A sent
// grant may still have a tree on its original machine and holds capacity
// there until that worker accounts for it. Widespread silence can be a
// queue-side network problem, so give it one more recovery window.
func (q *Queue) tickMachines(w *txn) []machineLoss {
	var past []machineLoss
	q.contactMu.Lock()
	for _, m := range q.machines {
		since, allowance := q.lossWindow(m)
		arrived := q.contacts[m.rec.ID].arrived
		if arrived.After(since) {
			since = arrived
		}
		if deadline := since.Add(allowance); !w.now.Before(deadline) {
			past = append(past, machineLoss{m.rec.ID, m.lastSeen, arrived, deadline, allowance})
		}
	}
	q.contactMu.Unlock()
	widespread := len(q.machines) >= 2 && 2*len(past) > len(q.machines)
	lost := past[:0]
	for _, l := range past {
		if q.machines[l.machine].lost {
			continue
		}
		if widespread {
			l.deadline = l.deadline.Add(l.allowance)
			l.allowance *= 2
			if w.now.Before(l.deadline) {
				continue
			}
		}
		lost = append(lost, l)
	}
	if len(lost) == 0 {
		return nil
	}
	lostMachines := make(map[string]bool, len(lost))
	for _, l := range lost {
		lostMachines[l.machine] = true
	}
	for id, a := range q.attempts {
		if lostMachines[a.Machine] && a.EndedAt == nil {
			q.gone(w, w.attempt(id), &contract.Cause{Operation: "machine", Class: "lost"}, a.Unsent)
		}
	}
	return lost
}

// tickStops escalates a stop that outlived its grace and one control window
// to a kill. XPU attempts are cooperative and never killed.
func (q *Queue) tickStops(w *txn) {
	for id := range q.attempts {
		a := w.attemptOr(id)
		s := a.Stop
		if s == nil || s.Kill || a.EndedAt != nil || a.Target.Platform == "xpu" {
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
	for id := range q.jobs {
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
			q.finish(w, w.job(id), contract.StateFailed, "give_up_at_reached", "give-up time reached while still queued")
		case q.startMissed(w, j):
			q.finish(w, w.job(id), contract.StateFailed, "start_deadline_exceeded", "production start deadline exceeded")
		}
	}
}

// startMissed reports a production job whose command cannot have started
// before its start window closed. A start is judged only by the worker's
// stamp of when the command began (started). While a grant is live and no
// start is reported, the job misses its window only once the queue knows
// the command had not begun by the cutoff: the attempt ended (its recovery
// window expired, its machine proved release, or its worker refused to start it),
// or the machine reports no start in a check-in it built after the cutoff.
// A check-in's reports hold as of its sample time, which the worker takes
// before it reads its attempts; when the check-in arrives decides nothing,
// so one built before the cutoff and delayed past it, by a queue restart
// or the network, never fails an on-time start.
func (q *Queue) startMissed(w *txn, j *store.Job) bool {
	if j.StartBy == nil || j.Starts > 0 || j.State != contract.StateQueued && j.State != contract.StateRunning {
		return false
	}
	cutoff := *startBy(j, w.now)
	if !w.now.After(cutoff) {
		return false
	}
	a := w.attemptOr(store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}))
	if a == nil || a.EndedAt != nil {
		return true
	}
	if a.Phase == contract.PhaseRecovering {
		return false
	}
	m := q.machines[a.Machine]
	return m == nil || m.sample.At.After(cutoff)
}

// prune drops change-log entries and the logs of jobs that finished before
// retention. It touches no queue state, so it runs without q.mu, and every
// statement reads only the rows it deletes through an index, in short
// transactions: after downtime the backlog is large, and every check-in's
// commit waits for the writer.
func (q *Queue) prune() error {
	if q.cfg.FileRetention <= 0 {
		return nil
	}
	cutoff := q.clock.Now().Add(-q.cfg.FileRetention)
	for {
		n, err := q.db.Prune(cutoff, pruneBatch)
		if err != nil {
			return err
		}
		if n < pruneBatch {
			break
		}
	}
	if err := q.pruneCapacity(); err != nil {
		return err
	}
	return q.pruneLogs(cutoff.UnixNano())
}

// logCursor is the last finished job, in finish order, whose logs are gone.
type logCursor struct {
	Finished int64  `json:"finished"`
	Job      string `json:"job"`
}

// logCursorSetting holds the log-pruning cursor, so a pass reads only jobs
// that finished since the last one and a restart doesn't walk them again.
const logCursorSetting = "core.logs.pruned"

// pruneLogs removes the logs of jobs that finished before cutoff (Unix
// nanoseconds). A job's logs are written while it runs, so they go with it
// once its finish passes retention. Jobs are walked in finish order from
// the durable cursor; each write deletes at most pruneBatch rows found
// through the job index, and moves the cursor past the jobs it emptied.
func (q *Queue) pruneLogs(cutoff int64) error {
	var cur logCursor
	if err := q.db.Read(func(tx *store.Tx) error {
		_, err := tx.Get(store.Settings, logCursorSetting, &cur)
		return err
	}); err != nil {
		return err
	}
	for {
		var next []logCursor
		if err := q.db.Read(func(tx *store.Tx) error {
			return tx.FinishedJobs(cur.Finished, cur.Job, cutoff, pruneJobs, func(id string, at int64) error {
				next = append(next, logCursor{Finished: at, Job: id})
				return nil
			})
		}); err != nil {
			return err
		}
		if len(next) == 0 {
			return nil
		}
		for len(next) > 0 {
			var emptied int
			_, err := q.db.Write(func(tx *store.Tx) error {
				emptied = 0
				for left := int64(pruneBatch); emptied < len(next) && left > 0; {
					n, err := tx.Exec(store.Logs, "n IN (SELECT n FROM logs WHERE job = ? LIMIT ?)", next[emptied].Job, left)
					if err != nil {
						return err
					}
					if left -= n; left > 0 {
						emptied++ // fewer than asked: the job has none left
					}
				}
				if emptied == 0 {
					return nil
				}
				return tx.Put(store.Settings, logCursorSetting, next[emptied-1])
			})
			if err != nil {
				return err
			}
			if emptied > 0 {
				cur, next = next[emptied-1], next[emptied:]
			}
		}
	}
}

// pruneBatch is the rows one prune transaction deletes, and pruneJobs the
// finished jobs it looks up: a check-in's commit waits behind at most one
// such transaction.
const (
	pruneBatch = 1000
	pruneJobs  = 100
)
