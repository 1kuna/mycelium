package core

import (
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// stall reports a running job that has stopped working, judged against
// finished runs of the same project job. Its silence must exceed twice the
// longest of them, or 20/n times it while only n runs are known: with n
// samples the chance that a heavy-tailed run exceeds c times their maximum
// is about 1/(c*n), so few samples need a wider margin. Over 551 recorded
// runs this flagged no run that went on to succeed (#1504).
//
// Without a finished run there is nothing to compare with, and services are
// quiet whenever nobody calls them, so neither is ever stalled. Nothing here
// stops a job: silence is evidence, not proof, and good work may be lost.
func (q *Queue) stall(j *store.Job) *contract.Stall {
	if len(j.Children) > 0 {
		return q.pieceStall(j)
	}
	if j.State == contract.StateQueued && waitingForDependency(j) {
		up := q.jobs[j.Spec.After.Job]
		if up != nil && j.Spec.After.Piece != "" {
			for _, id := range up.Children {
				if c := q.jobs[id]; c != nil && c.Piece == j.Spec.After.Piece {
					up = c
				}
			}
		}
		if up == nil {
			return nil
		}
		s := q.stall(up)
		if s != nil {
			s.Upstream = up.ID
		}
		return s
	}
	a := q.attempts[store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})]
	if a == nil || j.State != contract.StateRunning || !a.Executable() || a.Stop != nil ||
		j.Pipeline != nil || j.Spec.EffectiveClass() == "interactive" {
		return nil
	}
	r := q.reading(a)
	if r.Quiet == 0 && r.Waited == 0 {
		return nil
	}
	var longest time.Duration
	runs := 0
	name := workName(j)
	for _, o := range q.obs {
		if o.Name == name && o.Outcome == contract.OutcomeAccepted && o.Run > 0 {
			longest, runs = max(longest, o.Run), runs+1
		}
	}
	limit := longest.Seconds() * max(2, 20/float64(runs))
	s := &contract.Stall{QuietSeconds: r.Quiet.Seconds(), LongestRunSeconds: longest.Seconds(), Runs: runs, Machine: a.Machine}
	switch {
	case runs == 0:
		return nil
	case s.QuietSeconds > limit:
		return s
	case r.Waited.Seconds() > limit:
		s.WaitedSeconds = r.Waited.Seconds()
		return s
	}
	return nil
}

// pieceStall is a fan-out whose every unfinished piece has stalled. Until
// then the others are still producing results worth waiting for.
func (q *Queue) pieceStall(j *store.Job) *contract.Stall {
	var out *contract.Stall
	tally := q.pieces[j.ID]
	for _, id := range j.Children {
		c := q.jobs[id]
		if c == nil || tally.done[id] {
			continue
		}
		s := q.stall(c)
		if s == nil {
			return nil
		}
		if out == nil {
			out = s
			out.Piece, out.Pieces = id, 0
		}
		out.Pieces++
	}
	return out
}

// reading is what the worker's latest check-in says of a.
func (q *Queue) reading(a *store.Attempt) contract.AttemptReading {
	m := q.machines[a.Machine]
	if m == nil || m.rec.Session != a.Session {
		return contract.AttemptReading{}
	}
	for _, r := range m.sample.Attempts {
		if r.Ref == a.Ref {
			return r
		}
	}
	return contract.AttemptReading{}
}

func workName(j *store.Job) string { return j.Spec.Project + "/" + j.Spec.Name }

// endStalledSetups ends an attempt whose installer or card check shows no more
// sign of work, so the job can try again and others get its card and memory.
// Nothing is lost: its command has not begun. The silence must exceed what
// stall allows a command, measured against setups of the same work, else any,
// and against the time this one worked or a check-in takes. What the job's last tries sat silent
// counts as well, so a setup that is only slow gets longer each time.
func (q *Queue) endStalledSetups(w *txn) {
	for id := range q.attempts {
		a := w.attemptOr(id)
		if a == nil {
			continue
		}
		j := w.view(a.Ref.Job)
		if j == nil || a.EndedAt != nil || a.StartedAt != nil || j.State.Terminal() || j.Attempt != a.Ref.Attempt {
			continue
		}
		if a.Stop != nil {
			// A check stuck in its driver may never leave. It keeps its room, but
			// the job need not wait for it.
			if a.Stop.Cause == contract.StopSetup && a.WorkerStop == contract.StopSetup && w.now.After(a.ReleaseBy) {
				q.endAttempt(w, w.attempt(id), contract.OutcomePlanned, nil, nil, nil)
			}
			continue
		}
		silent := q.reading(a).Quiet
		if silent > 0 && q.settingUp(w, j) && silent > q.setupPatience(w, j, max(q.window(a.Machine), w.now.Sub(a.GrantedAt)-silent)) {
			q.applyStop(w, contract.Stop{Ref: a.Ref, Cause: contract.StopSetup})
			w.attempt(id).Stop.Quiet = silent
		}
	}
}

func (q *Queue) setupPatience(w *txn, j *store.Job, worked time.Duration) time.Duration {
	work := q.work(j)
	var same, any []time.Duration
	for _, o := range q.obs {
		switch took := o.Setup - o.Staging; {
		case o.Job == j.ID && o.Run == 0 && o.Quiet > 0:
			worked = max(worked, o.Quiet)
		case o.Outcome != contract.OutcomeAccepted || o.Prepared || took <= 0:
		case o.Work == work:
			same = append(same, took)
		default:
			any = append(any, took)
		}
	}
	if len(same) == 0 {
		same = any
	}
	longest := worked
	for _, took := range same {
		longest = max(longest, took)
	}
	return time.Duration(float64(longest) * max(2, 20/float64(len(same)+1)))
}

// setupOf names what an attempt sets up before its command.
func (q *Queue) setupOf(a *store.Attempt) string {
	what := "the environment"
	if j := q.jobs[a.Ref.Job]; j != nil {
		if e := q.extensionFor(j.Spec); e != nil {
			what = "extension " + e.Name + "'s environment and check"
		}
	}
	if len(a.Devices) > 0 {
		what += " on " + strings.Join(a.Devices, ", ")
	}
	return what
}

// setupStatus says what a job that holds its place is still setting up.
func (q *Queue) setupStatus(j *store.Job, a *store.Attempt) string {
	if j.State != contract.StateRunning || !a.Prepare || a.StartedAt != nil || a.EndedAt != nil {
		return ""
	}
	now := q.clock.Now()
	doing := "setting up "
	if a.Phase == "" || a.Phase == contract.PhaseStaging {
		doing = "copying its files, then setting up "
	}
	s := doing + q.setupOf(a) + " for " + now.Sub(a.GrantedAt).Round(time.Second).String()
	if silent := q.reading(a).Quiet; silent >= time.Minute {
		s += ", with no CPU, disk, GPU or output for " + silent.Round(time.Second).String()
	}
	return s
}
