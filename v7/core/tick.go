package core

import (
	"context"
	"log"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// Tick applies custody expiry and clocked stops, then replans.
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
		log.Printf("queue: machine %q lost: last check-in %v, last contact %v, deadline %v",
			l.machine, l.lastSeen.UTC(), l.contact.UTC(), l.deadline.UTC())
	}
	if err := q.prune(); err != nil {
		return err
	}
	return q.planPass()
}

type machineLoss struct {
	machine                     string
	lastSeen, contact, deadline time.Time
}

// tickMachines expires execution grants. Physical reservations remain
// until exact release. A majority outage gets one extra recovery window.
func (q *Queue) tickMachines(w *txn) []machineLoss {
	var past []machineLoss
	q.contactMu.Lock()
	for id, m := range q.machines {
		arrived := q.contacts[id].arrived
		since := maxTime(q.openedAt, m.lastSeen, arrived)
		deadline := since.Add(machineLossGrace)
		if !w.now.Before(deadline) {
			past = append(past, machineLoss{id, m.lastSeen, arrived, deadline})
		}
	}
	q.contactMu.Unlock()
	widespread := len(q.machines) >= 2 && 2*len(past) > len(q.machines)
	window := machineLossGrace
	if widespread {
		window *= 2
	}
	var lost []machineLoss
	for _, l := range past {
		if widespread {
			l.deadline = l.deadline.Add(machineLossGrace)
		}
		if m := q.machines[l.machine]; !m.lost && !w.now.Before(l.deadline) {
			lost = append(lost, l)
		}
	}
	machines := make(map[string]bool, len(lost))
	for _, l := range lost {
		machines[l.machine] = true
	}
	for id, a := range q.attempts {
		if !a.Executable() {
			continue
		}
		m := q.machines[a.Machine]
		expired := machines[a.Machine]
		if m != nil && m.rec.Session != a.Session {
			expired = !w.now.Before(maxTime(q.openedAt, a.CustodianSeen, time.Time{}).Add(window))
		}
		if expired {
			q.expireGrant(w, w.attempt(id))
		}
	}
	return lost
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

// tickStops escalates a stop that outlived its grace and one control window
// to a kill. XPU attempts are cooperative and never killed.
func (q *Queue) tickStops(w *txn) {
	for id := range q.attempts {
		a := w.attemptOr(id)
		s := a.Stop
		if s == nil || s.Kill || !a.Executable() || a.Target.Platform == "xpu" {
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
	cutoff := *startBy(j, w.now)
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
