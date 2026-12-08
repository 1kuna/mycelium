package core

import (
	"context"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// Tick runs the clocked decisions, then a plan pass: machines past their
// measured check-in allowance are lost, stops past their grace escalate to
// kill, give_up_at and production start windows fail visibly, timed pauses
// end, and history older than retention is pruned.
func (q *Queue) Tick(ctx context.Context) error {
	q.mu.Lock()
	err := q.tx(func(w *txn) error {
		q.tickMachines(w)
		q.tickStops(w)
		q.tickJobs(w)
		return nil
	})
	q.mu.Unlock()
	if err != nil {
		return err
	}
	if err := q.prune(); err != nil {
		return err
	}
	return q.planPass()
}

// tickMachines declares silent machines lost. If most machines go quiet at
// once, the queue treats it as its own network problem and waits.
func (q *Queue) tickMachines(w *txn) {
	var past []*machine
	for _, m := range q.machines {
		elapsed, allowance := w.now.Sub(m.lastSeen), m.allowance()
		if m.lastSeen.IsZero() {
			// Restart safety: wait for reports before requeueing.
			elapsed, allowance = w.now.Sub(q.openedAt), max(allowance, q.cfg.RestartGrace)
		}
		if elapsed > allowance {
			past = append(past, m)
		}
	}
	if len(q.machines) >= 2 && 2*len(past) > len(q.machines) {
		return
	}
	for _, m := range past {
		if m.lost {
			continue
		}
		m.lost = true
		w.kick = true
		for id, a := range q.attempts {
			if a.Machine == m.rec.ID && a.EndedAt == nil {
				q.endAttempt(w, w.attempt(id), contract.OutcomeHostFault, &contract.Cause{Operation: "machine", Class: "lost"}, nil)
			}
		}
	}
}

// tickStops escalates a stop that outlived its grace and one control window
// to a kill. XPU attempts are cooperative and never killed.
func (q *Queue) tickStops(w *txn) {
	for id, a := range q.attempts {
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
	for id, j := range q.jobs {
		switch {
		case j.CancelledAt != nil || len(j.Children) > 0:
		case j.State == contract.StatePaused && j.Pause != nil && j.Pause.Until != nil && !w.now.Before(*j.Pause.Until) && j.Pause.Parent == "" && j.NeedsYou == "":
			q.resume(w, w.job(id))
		case j.State == contract.StateQueued && j.Spec.GiveUpAt != nil && !w.now.Before(*j.Spec.GiveUpAt):
			q.finish(w, w.job(id), contract.StateFailed, "give_up_at_reached", "give-up time reached while still queued")
		case j.StartBy != nil && j.Starts == 0 && (j.State == contract.StateQueued || j.State == contract.StateRunning) && w.now.After(*startBy(j, w.now)):
			q.finish(w, w.job(id), contract.StateFailed, "start_deadline_exceeded", "production start deadline exceeded")
		}
	}
}

// prune drops change-log entries and finished jobs' logs past retention.
// It touches no queue state, so it runs without q.mu, and deletes in short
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
	for {
		var n int64
		_, err := q.db.Write(func(tx *store.Tx) (err error) {
			n, err = tx.Exec(store.Logs, "n IN (SELECT n FROM logs WHERE at < ? AND job IN (SELECT id FROM jobs WHERE live = 0) ORDER BY n LIMIT ?)",
				cutoff.UnixNano(), pruneBatch)
			return err
		})
		if err != nil || n < pruneBatch {
			return err
		}
	}
}

// pruneBatch is the rows one prune transaction deletes: a check-in's commit
// waits behind at most one batch.
const pruneBatch = 1000
