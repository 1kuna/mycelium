package core

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// Retry budgets (§2.2): production requeues at most twice after counted
// infrastructure losses; everything else fails at the third.
const (
	productionRetries = 2
	otherLosses       = 3
)

const usageHalfLife = 24 * time.Hour

// priorityStop reports stops that count toward the two-stop guard.
func priorityStop(c contract.StopCause) bool {
	return c == contract.StopPreempt || c == contract.StopRank || c == contract.StopYield
}

// endAttempt records how an attempt ended and settles its job. res carries
// the worker's measurements when it reported a result.
func (q *Queue) endAttempt(w *txn, a *store.Attempt, outcome contract.Outcome, cause *contract.Cause, res *contract.AttemptResult) {
	if a.EndedAt != nil {
		return
	}
	a.EndedAt, a.Outcome, a.Cause = tptr(w.now), outcome, cause
	j := w.job(a.Ref.Job)
	if j == nil {
		return
	}
	o := contract.Observation{Job: j.ID, Work: q.work(j), Variant: a.VariantKey, Machine: a.Machine, At: w.now, Outcome: outcome}
	if m := q.machines[a.Machine]; m != nil {
		o.Platform, o.Fingerprint = m.rec.Inventory.Kind, m.rec.Inventory.Fingerprint
	}
	if res != nil {
		o.Run, o.Setup, o.Staging, o.StagedBytes, o.Peaks, o.CPUCores = res.Run, res.Setup, res.Staging, res.StagedBytes, res.Peaks, res.CPUCores
		a.Peaks = res.Peaks
	} else if a.StartedAt != nil {
		o.Run = w.now.Sub(*a.StartedAt)
	}
	if j.Checkpoint != nil && j.Checkpoint.Attempt == a.Ref.Attempt {
		o.SaveSeconds = j.Checkpoint.SaveSeconds
	}
	w.obs = append(w.obs, o)
	q.chargeUsage(w, j.Spec.Project, a, o.Run)
	if j.Attempt != a.Ref.Attempt || j.State.Terminal() {
		return
	}
	switch {
	case j.CancelledAt != nil:
		q.settleCancel(w, j)
	case outcome == contract.OutcomeAccepted:
		j.ExitCode, j.Cause, j.Outputs = res.ExitCode, nil, res.Outputs
		q.finish(w, j, contract.StateSucceeded, "", "")
		q.afterSuccess(w, j)
	case outcome == contract.OutcomeJobFault:
		if res != nil {
			j.ExitCode = res.ExitCode
		}
		j.Cause = cause
		q.finish(w, j, contract.StateFailed, "command_failed", "the command failed")
	case outcome == contract.OutcomeHostFault && a.StartedAt != nil:
		j.Losses++
		j.Cause = cause
		budget := j.Losses >= otherLosses
		if j.Spec.Class == "production" {
			budget = j.InfraRetries >= productionRetries
		}
		if budget {
			q.finish(w, j, contract.StateFailed, "infrastructure_retries_exhausted", "infrastructure_retries_exhausted")
			return
		}
		if j.Spec.Class == "production" {
			j.InfraRetries++
		}
		q.requeue(w, j, "lost: "+causeText(cause))
	case outcome == contract.OutcomePlanned && a.Stop != nil && a.Stop.Cause == contract.StopPause && j.Pause != nil:
		j.State, j.Reason = contract.StatePaused, j.Pause.Reason
		j.PausedAt = tptr(w.now)
		w.note(j.ID, "yielded")
	default:
		if a.Stop != nil && priorityStop(a.Stop.Cause) {
			j.PlannedStops++
			j.LastPlannedStop = w.now
			if a.Stop.Cause == contract.StopPreempt {
				j.Preemptions++
			}
		}
		q.requeue(w, j, string(outcome)+": "+causeText(cause))
	}
}

func causeText(c *contract.Cause) string {
	if c == nil {
		return "no cause reported"
	}
	return strings.Trim(c.Operation+" "+c.Class+" "+c.Code, " ")
}

func (q *Queue) requeue(w *txn, j *store.Job, why string) {
	j.State, j.WaitingSince = contract.StateQueued, w.now
	w.note(j.ID, why)
}

// finish moves a job to a terminal state and keeps its files for retention.
func (q *Queue) finish(w *txn, j *store.Job, state contract.JobState, diag, reason string) {
	j.State, j.Diagnostic, j.Reason, j.FinishedAt = state, diag, reason, tptr(w.now)
	w.note(j.ID, reason)
	w.see = append(w.see, refs(stored(j.Spec))...)
	w.see = append(w.see, refs(j.Outputs)...)
	if j.Dependency != nil {
		w.see = append(w.see, refs(j.Dependency.Files)...)
	}
	if j.Checkpoint != nil {
		w.see = append(w.see, append(refs(j.Checkpoint.Files), j.Checkpoint.Marker)...)
	}
	for _, a := range q.attempts {
		if a.Ref.Job == j.ID {
			w.see = append(w.see, refs(a.Kept)...)
		}
	}
	// A failed job's live attempt still stops through the move path.
	if state != contract.StateSucceeded {
		if a := w.attempt(store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})); a != nil && a.EndedAt == nil && a.Stop == nil {
			a.Stop = &store.StopOrder{Cause: contract.StopCancel, At: w.now, Grace: q.window(a.Machine)}
		}
	}
	// A finished fan-out leaves memory with its tally; whether any piece
	// ran stays on its row, so its status reads no piece rows.
	if len(j.Children) > 0 {
		t, ok := w.pieces[j.ID]
		if !ok {
			t = q.pieces[j.ID]
		}
		j.PiecesRan = t.ran
	}
	for _, id := range w.liveChildren(j) {
		if c := w.job(id); c != nil {
			j.PiecesRan = j.PiecesRan || c.Attempt > 0
			q.cancel(w, c, "parent "+string(state))
		}
	}
	if j.Parent != "" {
		q.settleParent(w, j.Parent)
	}
	q.settleDependents(w, j)
}

// afterSuccess binds consumers waiting on this job or piece.
func (q *Queue) afterSuccess(w *txn, j *store.Job) {
	for id, c := range q.jobs {
		if c.Spec.After != nil && (c.Spec.After.Job == j.ID || j.Parent != "" && c.Spec.After.Job == j.Parent) {
			q.bindDependency(w, w.job(id))
		}
	}
}

// settleParent folds a fan-out's pieces into the parent's state. Pieces that
// finished in earlier writes come from the parent's tally, never their rows:
// this runs under q.mu on every piece's finish.
func (q *Queue) settleParent(w *txn, id string) {
	if w.jobs[id] == nil && q.jobs[id] == nil {
		return // finished: only its row remembers it
	}
	p := w.job(id)
	if p.State.Terminal() {
		return
	}
	out, ok := w.pieces[id]
	if !ok {
		out = q.pieces[id].clone()
	}
	pending := false
	for _, cid := range p.Children {
		switch c := w.jobs[cid]; {
		case out.done[cid]:
		case c != nil && c.State.Terminal():
			out.count(c)
		case c != nil || q.jobs[cid] != nil:
			pending = true
		default:
			// Neither live nor tallied: a piece row the queue lost.
			out.done[cid] = true
			out.failed = append(out.failed, "?")
		}
	}
	// The parent holds its finished pieces' outputs until it finishes, which
	// holds them for retention as its own: it settles on refs a piece's
	// result verified and retention never let go of.
	w.pieces[id] = out
	failed := slices.Clone(out.failed)
	switch {
	case pending:
	case len(failed) == 0:
		p.Outputs = maps.Clone(out.files)
		q.finish(w, p, contract.StateSucceeded, "", "")
		q.afterSuccess(w, p)
	case p.CancelledAt != nil:
		q.finish(w, p, contract.StateCancelled, "", "cancel requested")
	default:
		slices.Sort(failed)
		shown := failed[:min(10, len(failed))]
		reason := fmt.Sprintf("%d/%d pieces failed: %s", len(failed), len(p.Children), strings.Join(shown, ", "))
		if len(failed) > len(shown) {
			reason += fmt.Sprintf(" and %d more", len(failed)-len(shown))
		}
		q.finish(w, p, contract.StateFailed, "pieces_failed", reason)
	}
}

// liveChildren is a fan-out's pieces that haven't finished, as of this
// write. A finished piece is only in the store, and nothing more happens to
// it.
func (w *txn) liveChildren(j *store.Job) []string {
	var live []string
	for _, id := range j.Children {
		if c := w.jobs[id]; c != nil && !c.State.Terminal() || c == nil && w.q.jobs[id] != nil {
			live = append(live, id)
		}
	}
	return live
}

// accepted is a live fan-out's finished pieces: the succeeded pieces'
// outputs, each under its piece key, how many succeeded, whether any finished
// piece ever ran, which pieces finished, and the keys of those that failed.
// A finished piece leaves memory; status and settling read this tally
// instead of its stored row, so they read no rows under q.mu.
type accepted struct {
	files  contract.FileManifest
	n      int
	ran    bool
	done   map[string]bool // finished pieces by job ID
	failed []string        // piece keys of finished pieces that didn't succeed
}

func newAccepted() accepted {
	return accepted{files: contract.FileManifest{}, done: map[string]bool{}}
}

// clone is a copy a write may change; memory keeps the original until the
// write commits.
func (a accepted) clone() accepted {
	c := newAccepted()
	maps.Copy(c.files, a.files)
	maps.Copy(c.done, a.done)
	c.n, c.ran, c.failed = a.n, a.ran, slices.Clone(a.failed)
	return c
}

// count tallies one finished piece once.
func (a *accepted) count(c *store.Job) {
	if a.done[c.ID] {
		return
	}
	a.done[c.ID] = true
	a.ran = a.ran || c.Attempt > 0
	if c.State != contract.StateSucceeded {
		a.failed = append(a.failed, c.Piece)
		return
	}
	for name, ref := range c.Outputs {
		a.files[c.Piece+"/"+name] = ref
	}
	a.n++
}

// settleDependents fails or cancels consumers of a producer that will
// never deliver.
func (q *Queue) settleDependents(w *txn, p *store.Job) {
	if p.State == contract.StateSucceeded {
		return
	}
	for id, c := range q.jobs {
		a := c.Spec.After
		if a == nil || c.State.Terminal() || c.Dependency != nil && c.Dependency.State == "ready" {
			continue
		}
		whole := a.Job == p.ID
		piece := p.Parent != "" && a.Job == p.Parent && a.Piece == p.Piece
		if !whole && !piece {
			continue
		}
		cj := w.job(id)
		if p.CancelledAt != nil {
			q.cancel(w, cj, "upstream cancelled")
			cj.Diagnostic = "upstream_cancelled"
			continue
		}
		q.finish(w, cj, contract.StateFailed, "upstream_failed", "upstream "+a.Job+" did not succeed")
	}
}

// bindDependency makes a consumer ready once its producer's outputs are
// accepted, mapping them onto its inputs.
func (q *Queue) bindDependency(w *txn, c *store.Job) {
	if c == nil || c.Spec.After == nil || c.Dependency != nil && c.Dependency.State == "ready" {
		return
	}
	a := c.Spec.After
	p := w.job(a.Job)
	if p == nil {
		return
	}
	if p.State.Terminal() && p.State != contract.StateSucceeded && a.Piece == "" {
		q.settleDependents(w, p)
		return
	}
	src, exec := p, contract.AttemptRef{Job: p.ID, Attempt: p.Attempt}
	if a.Piece != "" {
		src = nil
		for _, id := range p.Children {
			if cj := w.job(id); cj != nil && cj.Piece == a.Piece {
				src = cj
			}
		}
		if src == nil {
			return
		}
		if src.State.Terminal() && src.State != contract.StateSucceeded {
			q.settleDependents(w, src)
			return
		}
		exec = contract.AttemptRef{Job: src.ID, Attempt: src.Attempt}
	}
	if src.State != contract.StateSucceeded {
		return
	}
	if q.expired(src) {
		q.finish(w, c, contract.StateFailed, contract.CodeResultExpired, "producer outputs expired")
		return
	}
	files := contract.FileManifest{}
	for local, source := range a.Outputs {
		ref, ok := src.Outputs[source]
		if !ok {
			q.finish(w, c, contract.StateFailed, "upstream_failed", "producer has no accepted output "+source)
			return
		}
		files[local] = ref
	}
	c.Dependency = &contract.DependencyState{State: "ready", Execution: exec, Files: files}
	c.WaitingSince = w.now
	w.see = append(w.see, refs(files)...)
	w.note(c.ID, "upstream ready")
	q.markReady(w, c)
}

// expired reports a terminal job whose files passed retention (MY-47).
func (q *Queue) expired(j *store.Job) bool {
	return q.cfg.FileRetention > 0 && j.FinishedAt != nil && q.clock.Now().After(j.FinishedAt.Add(q.cfg.FileRetention))
}

// work is the observation identity of a job: its extension, or its project
// and command (a fan-out's pieces share their parent's).
func (q *Queue) work(j *store.Job) contract.WorkKey {
	s := j.Spec
	if j.Parent != "" {
		if p := q.jobs[j.Parent]; p != nil {
			s = p.Spec
		}
	}
	if s.ExtensionDigest != "" {
		return contract.WorkKey("extension:" + s.ExtensionDigest)
	}
	cmd := s.Run.Command
	if s.Execution != nil {
		cmd = s.Execution.Main.Command
	}
	data, _ := json.Marshal([]any{s.Project, cmd})
	sum := sha256.Sum256(data)
	return contract.WorkKey("command:" + hex.EncodeToString(sum[:8]))
}

// chargeUsage adds an attempt's slot-seconds to its project's decayed use.
func (q *Queue) chargeUsage(w *txn, project string, a *store.Attempt, run time.Duration) {
	if run <= 0 {
		return
	}
	u := decay(q.usage[project], w.now)
	u.Seconds += run.Seconds() * float64(max(1, len(a.Devices)))
	q.usage[project] = u
	w.extra = append(w.extra, func(tx *store.Tx) error { return tx.Put(store.Usage, project, u) })
}

func decay(u store.Use, now time.Time) store.Use {
	if !u.At.IsZero() && now.After(u.At) {
		u.Seconds *= math.Exp2(-now.Sub(u.At).Seconds() / usageHalfLife.Seconds())
	}
	u.At = now
	return u
}

// settleCancel finishes a cancelled job once none of its attempts can still
// hold a machine.
func (q *Queue) settleCancel(w *txn, j *store.Job) {
	if j.State.Terminal() {
		return
	}
	if q.holding(w, j.ID) {
		j.State = contract.StateStopping
		return
	}
	q.finish(w, j, contract.StateCancelled, "", "cancel requested")
}

// holding reports whether any attempt of the job still holds a machine.
func (q *Queue) holding(w *txn, job string) bool {
	for id, a := range q.attempts {
		if a.Ref.Job != job {
			continue
		}
		if wa := w.attempts[id]; wa != nil {
			a = wa
		}
		if a.Live() {
			return true
		}
	}
	for _, a := range w.attempts {
		if a.Ref.Job == job && a.Live() {
			return true
		}
	}
	return false
}

// cancel commits a cancellation: the job will not run again, running work
// stops through the move path, pieces and registered dependents follow.
func (q *Queue) cancel(w *txn, j *store.Job, why string) {
	if j.State.Terminal() || j.CancelledAt != nil {
		return
	}
	j.CancelledAt = tptr(w.now)
	w.note(j.ID, why)
	for _, a := range q.attempts {
		if a.Ref.Job != j.ID {
			continue
		}
		if wa := w.attempt(store.AttemptID(a.Ref)); wa.EndedAt == nil && (wa.Stop == nil || wa.Stop.Cause != contract.StopCancel) {
			wa.Stop = &store.StopOrder{Cause: contract.StopCancel, At: w.now, Grace: q.window(wa.Machine)}
		}
	}
	for _, id := range w.liveChildren(j) {
		q.cancel(w, w.job(id), "parent cancelled")
	}
	for id, c := range q.jobs {
		if c.Spec.After != nil && c.Spec.After.Job == j.ID {
			cj := w.job(id)
			q.cancel(w, cj, "upstream cancelled")
			cj.Diagnostic = "upstream_cancelled"
		}
	}
	if len(j.Children) > 0 {
		q.settleParent(w, j.ID)
		return
	}
	q.settleCancel(w, j)
}

// window is one control window for a machine: its measured check-in
// allowance, the time a stop or kill directive needs to reach it.
func (q *Queue) window(machine string) time.Duration {
	if m := q.machines[machine]; m != nil {
		return m.allowance()
	}
	return minAllowance
}
