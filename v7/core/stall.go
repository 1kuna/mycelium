package core

import (
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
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
	quiet := q.quiet(a)
	if quiet == 0 {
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
	if runs == 0 || quiet.Seconds() <= longest.Seconds()*max(2, 20/float64(runs)) {
		return nil
	}
	return &contract.Stall{QuietSeconds: quiet.Seconds(), LongestRunSeconds: longest.Seconds(), Runs: runs, Machine: a.Machine}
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

// quiet is how long the worker's latest check-in says a has shown no sign
// of work.
func (q *Queue) quiet(a *store.Attempt) time.Duration {
	m := q.machines[a.Machine]
	if m == nil || m.rec.Session != a.Session {
		return 0
	}
	for _, r := range m.sample.Attempts {
		if r.Ref == a.Ref {
			return r.Quiet
		}
	}
	return 0
}

func workName(j *store.Job) string { return j.Spec.Project + "/" + j.Spec.Name }

// finishedRuns are the retained runs a pinned view judges stalls against.
func (e *executor) finishedRuns(v *paged.View) ([]contract.Observation, error) {
	return e.runs.read(v, store.Observations, func(v *paged.View, row int64) (contract.Observation, bool, error) {
		var o contract.Observation
		if err := readJSON(v, store.Column(store.Observations, row, "data"), &o); err != nil {
			return o, false, err
		}
		return contract.Observation{Name: o.Name, Outcome: o.Outcome, Run: o.Run}, o.Name != "" && o.Outcome == contract.OutcomeAccepted, nil
	})
}
