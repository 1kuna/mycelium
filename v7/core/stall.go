package core

import (
	"slices"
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
	if a == nil || j.State != contract.StateRunning || a.StartedAt == nil || !a.Executable() || a.Stop != nil ||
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

// hung says whether a's extension check seems to have stopped working. Then
// the planner may give its room to work of its rank or higher that waits for
// it. The silence must exceed what stall allows a command, measured against
// setups of the same work, and against the time this one worked or a check-in
// takes.
//
// Silence is no proof, so it sets a job aside only once on the same cards. The
// next try there may take as long as it needs.
func (q *Queue) hung(j *store.Job, a *store.Attempt, now time.Time) bool {
	silent := q.reading(a).Quiet
	if silent == 0 || a.Stop != nil || a.EndedAt != nil || !q.settingUp(j, a, now) {
		return false
	}
	last := j.LaunchFailures[a.Machine][a.VariantKey]
	if last.Hung && !slices.ContainsFunc(a.Devices, func(id string) bool { return !slices.Contains(last.Devices, id) }) {
		return false
	}
	longest := max(q.window(a.Machine), now.Sub(a.GrantedAt)-silent)
	work, runs := q.work(j), 1 // with this one
	for _, o := range q.obs {
		if took := o.Setup - o.Staging; o.Work == work && o.Outcome == contract.OutcomeAccepted && !o.Prepared && took > 0 {
			longest, runs = max(longest, took), runs+1
		}
	}
	return silent.Seconds() > longest.Seconds()*max(2, 20/float64(runs))
}

// leaveStuckChecks lets a job go on elsewhere when its hung check doesn't end.
// A check stuck in its driver keeps its card and memory until it is gone.
func (q *Queue) leaveStuckChecks(w *txn) {
	for id := range q.attempts {
		if a := w.attemptOr(id); a != nil && a.EndedAt == nil && a.Stop != nil && a.Stop.Cause == contract.StopSetup &&
			a.WorkerStop == contract.StopSetup && w.now.After(a.ReleaseBy) {
			q.endAttempt(w, w.attempt(id), contract.OutcomePlanned, nil, nil, nil)
		}
	}
}

// setupOf names what an attempt sets up before its command, and where.
func (q *Queue) setupOf(a *store.Attempt) string {
	what := "its environment"
	if j := q.jobs[a.Ref.Job]; j != nil {
		if e := q.extensionFor(j.Spec); e != nil {
			what = e.Name
		}
	}
	if len(a.Devices) > 0 {
		what += " on " + strings.Join(a.Devices, ", ")
	}
	return what
}

// setupStatus says what a job that holds its place is still setting up.
func (q *Queue) setupStatus(j *store.Job, a *store.Attempt) string {
	now := q.clock.Now()
	if j.State != contract.StateRunning || !q.settingUp(j, a, now) {
		return ""
	}
	s := "setting up " + q.setupOf(a) + " for " + now.Sub(a.GrantedAt).Round(time.Second).String()
	if silent := q.reading(a).Quiet; silent >= time.Minute {
		s += ", silent for " + silent.Round(time.Second).String()
	}
	return s
}
