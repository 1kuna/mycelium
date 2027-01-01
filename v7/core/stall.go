package core

import (
	"path"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// stall reports a running job that has stopped working, judged against
// finished runs of the same project job. Its silence must exceed twice the
// longest of them, or 20/n times it while only n runs are known: with n
// samples the chance that a heavy-tailed run exceeds c times their maximum
// is about 1/(c*n), so few samples need a wider margin (#1504).
// A job name may cover several workloads, so wait for at least two full
// check-in allowances before reporting silence against a short history.
//
// Without a finished run there is nothing to compare with, and services are
// quiet whenever nobody calls them, so neither is ever stalled. Nothing here
// stops a job: silence is evidence, not proof, and good work may be lost.
func (q *Queue) stall(j *store.Job) *contract.Stall {
	if j.Spec.Logs == "none" {
		return nil // output is unavailable as a sign of work
	}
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
	name := q.stallWorkName(j)
	if name == "" {
		return nil
	}
	var longest time.Duration
	runs := 0
	for _, o := range q.obs {
		if o.Name != name || o.Outcome != contract.OutcomeAccepted || o.Run <= 0 {
			continue
		}
		// Older observations also recorded runs with default names.
		if previous := q.jobs[o.Job]; previous != nil && q.stallWorkName(previous) == "" {
			continue
		}
		longest, runs = max(longest, o.Run), runs+1
	}
	if runs == 0 {
		return nil
	}
	// The busy heartbeat can be faster than idle sampling. Use at least
	// the allowance for an idle worker, even when recent check-ins are fast.
	allowance := max(contract.SilentPeriods*idlePeriod, q.machines[a.Machine].allowance())
	limit := max(2*allowance.Seconds(), longest.Seconds()*max(2, 20/float64(runs)))
	s := &contract.Stall{QuietSeconds: r.Quiet.Seconds(), LongestRunSeconds: longest.Seconds(), Runs: runs, Machine: a.Machine}
	switch {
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

func (q *Queue) stallWorkName(j *store.Job) string {
	if parent := q.jobs[j.Parent]; parent != nil {
		j = parent
	}
	s := j.Spec
	if s.Name == "" {
		return ""
	}
	switch s.AuthoringOrigin {
	case "command":
		// Direct commands run without a checkout wrapper.
		if len(s.Run.Command) > 0 && s.Name == path.Base(strings.ReplaceAll(s.Run.Command[0], `\`, "/")) {
			return ""
		}
	case "adapter":
		// Portable commands use a synthetic entry named "command" by
		// default, even if staging rewrites their argv.
		if s.Name == "command" && s.Extension == "" {
			return ""
		}
	}
	return s.Project + "/" + s.Name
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

// setupStatus reports preparation time and gives the owner a way to release a
// quiet check. The sample cannot tell a hung check from one waiting on I/O.
func (q *Queue) setupStatus(j *store.Job, a *store.Attempt) string {
	now := q.clock.Now()
	if !q.settingUp(j, a, now) {
		return ""
	}
	s := "setting up " + q.setupOf(a) + " for " + now.Sub(a.GrantedAt).Round(time.Second).String()
	if silent := q.reading(a).SetupQuiet; j.Spec.Logs != "none" && silent >= time.Minute {
		s += ", its check silent for " + silent.Round(time.Second).String()
		// A healthy check can wait minutes on a download, so suggest this late.
		if silent >= 10*time.Minute {
			project := "'" + strings.ReplaceAll(j.Spec.Project, "'", `'\''`) + "'"
			s += ". If it is stuck, free the machine and keep the job: myce pause " + j.ID + " --project " + project +
				" --yield --confirm-restart --reason 'extension check is silent'"
		}
	}
	return s
}
