package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

const maxWaitIDs = 256

// find resolves a job ID or unique prefix. The caller holds q.mu.
func (q queueView) find(id string) (*store.Job, error) {
	if id == "" {
		return nil, apiErr(404, contract.CodeJobUnknown, "job is unknown")
	}
	if j := q.jobs[id]; j != nil {
		return j, nil
	}
	// Every committed job has a row. An exact match sorts first and
	// wins even if the same prefix also names a longer ID.
	var matched string
	var row []byte
	var ambiguous bool
	err := q.read(func(tx *store.Tx) error {
		return tx.Scan(store.Jobs, "id >= ? AND id < ? ORDER BY id LIMIT 2", []any{id, id + "\xff"}, func(jid string, data []byte) error {
			if matched == "" {
				matched, row = jid, data
			} else {
				ambiguous = matched != id
			}
			return nil
		})
	})
	if err != nil {
		return nil, apiErr(503, "status_unavailable", "the queue could not read the job, retry with the same ID")
	}
	if matched == "" {
		return nil, apiErr(404, contract.CodeJobUnknown, "job is unknown")
	}
	if ambiguous {
		return nil, apiErr(409, contract.CodeJobAmbiguous, "job ID prefix is ambiguous; use a longer ID")
	}
	j := q.jobs[matched]
	if j == nil {
		j = new(store.Job)
		if err := json.Unmarshal(row, j); err != nil {
			return nil, err
		}
	}
	if j.ID != matched {
		return nil, errors.New("stored job ID does not match its row")
	}
	return j, nil
}

// lookup returns a job from memory or the database; nil when unknown.
func (q *Queue) lookup(id string) *store.Job {
	if j := q.jobs[id]; j != nil {
		return j
	}
	return q.storedJob(id)
}

// Job answers GET /api/jobs/{id}.
func (q *Queue) Job(ctx context.Context, id string) (contract.Job, error) {
	q.mu.Lock()
	return q.local().readJob(q.local().find(id))
}

// readJob snapshots the detailed reply and releases q.mu before doing
// eligibility checks or reading retained attempts and pieces.
func (q queueView) readJob(j *store.Job, err error) (contract.Job, error) {
	if err != nil {
		q.mu.Unlock()
		return contract.Job{}, err
	}
	out := q.project(j)
	fam := q.livePieces(j)
	lastGranted := max(j.Attempt, j.LastGranted)
	var view contract.View
	var variants []contract.Variant
	var ext *contract.Extension
	if q.cfg.Portability != nil {
		view = contract.View{At: q.clock.Now(), Plan: q.plan, Policy: q.policy}
		for _, m := range q.machines {
			view.Machines = append(view.Machines, q.machineView(m, view.At, nil))
		}
		variants, ext = q.variants[j.ID], q.extensionFor(j.Spec)
	}
	q.mu.Unlock()
	if q.cfg.Portability != nil {
		out.Portability = q.cfg.Portability(out, variants, ext, view)
	}
	return q.results(q.history(out, lastGranted), fam), nil
}

// pieceFact is what a fan-out parent's reply reads from one piece or one
// registered dependent.
type pieceFact struct {
	id        string
	piece     string // the piece key (a dependent: the piece it names; "" for the whole fan-out)
	state     contract.JobState
	attempt   int
	cancelled bool
	outputs   contract.FileManifest
}

func factOf(c *store.Job, piece string) pieceFact {
	return pieceFact{c.ID, piece, c.State, c.Attempt, c.CancelledAt != nil || c.State == contract.StateCancelled, c.Outputs}
}

// family is a fan-out parent's pieces and registered dependents as one
// reply reads them: those in memory copied under q.mu, the finished pieces
// named for reading from their rows outside it.
type family struct {
	pieces, deps []pieceFact
	stored       []string
	live         map[string]bool // jobs with an attempt that may still hold a machine
}

// livePieces copies fan-out parent j's family. The caller holds q.mu.
func (q *Queue) livePieces(j *store.Job) family {
	var f family
	if len(j.Children) == 0 {
		return f
	}
	for _, cid := range j.Children {
		if c := q.jobs[cid]; c != nil {
			pf := factOf(c, c.Piece)
			pf.outputs = maps.Clone(c.Outputs)
			f.pieces = append(f.pieces, pf)
		} else {
			f.stored = append(f.stored, cid)
		}
	}
	for _, c := range q.jobs {
		if a := c.Spec.After; a != nil && a.Job == j.ID {
			f.deps = append(f.deps, factOf(c, a.Piece))
		}
	}
	f.live = map[string]bool{}
	for _, a := range q.attempts {
		f.live[a.Ref.Job] = true
	}
	return f
}

// release is r6.77's observed release of one job: pending while an attempt
// may hold a machine, confirmed once one ran and all are released,
// not_applicable if it never ran.
func (f family) release(p pieceFact) string {
	switch {
	case f.live[p.id]:
		return "pending"
	case p.attempt > 0:
		return "confirmed"
	}
	return "not_applicable"
}

// results adds r6.77's fan_out.results and cancellation_scope to a fan-out
// parent's reply. results has one entry per succeeded piece, keyed by piece
// name, with the child job and attempt the parent accepted and that child's
// outputs. cancellation_scope lists every declared piece (v7 makes each a
// job at submit, so each is materialized, its job the wave) with its
// registered dependents, and every piece and dependent job as a member with
// its release. It reads finished pieces' rows outside q.mu.
func (q queueView) results(out contract.Job, f family) contract.Job {
	if out.FanOut == nil {
		return out
	}
	if len(f.stored) > 0 {
		q.read(func(tx *store.Tx) error {
			for _, cid := range f.stored {
				if c, err := tx.Job(cid); err == nil && c != nil {
					f.pieces = append(f.pieces, factOf(c, c.Piece))
				}
			}
			return nil
		})
	}
	scope := contract.CancellationScope{Pieces: []contract.CancellationPiece{}, Members: []contract.CancellationMember{}}
	for _, p := range f.pieces {
		if p.state == contract.StateSucceeded {
			if out.FanOut.Results == nil {
				out.FanOut.Results = map[string]contract.PieceResult{}
			}
			out.FanOut.Results[p.piece] = contract.PieceResult{Execution: contract.AttemptRef{Job: p.id, Attempt: p.attempt}, OutputRefs: p.outputs}
		}
	}
	parentCancelled := out.CancelledAt != nil || out.State == contract.StateCancelled
	for _, p := range f.pieces {
		piece := contract.CancellationPiece{Key: p.piece, Materialized: true, Accepted: p.state == contract.StateSucceeded, WaveID: p.id,
			WillNotRun: parentCancelled, Release: f.release(p), Dependents: []string{}}
		for _, d := range f.deps {
			if d.piece != p.piece {
				continue
			}
			piece.Dependents = append(piece.Dependents, d.id)
			if r := f.release(d); r == "pending" {
				piece.Release = "pending"
			} else if piece.Release == "not_applicable" && r == "confirmed" {
				piece.Release = "confirmed"
			}
		}
		slices.Sort(piece.Dependents)
		scope.Pieces = append(scope.Pieces, piece)
	}
	order := map[string]int{}
	for i, id := range out.FanOut.Children {
		order[id] = i
	}
	slices.SortFunc(scope.Pieces, func(a, b contract.CancellationPiece) int { return order[a.WaveID] - order[b.WaveID] })
	for _, m := range append(slices.Clone(f.pieces), f.deps...) {
		scope.Members = append(scope.Members, contract.CancellationMember{JobID: m.id, State: string(m.state), WillNotRun: m.cancelled, Release: f.release(m)})
	}
	slices.SortFunc(scope.Members, func(a, b contract.CancellationMember) int { return strings.Compare(a.JobID, b.JobID) })
	out.CancellationScope = &scope
	return out
}

// project computes the job reply from stored facts, live attempts and the
// latest plan. The reply never echoes run.command or run.env. The caller
// holds q.mu; history adds the stored attempts outside it.
func (q *Queue) project(j *store.Job) contract.Job {
	out := q.record(j)
	if state, ok := q.plan.Environments[j.ID]; ok && j.State == contract.StateQueued {
		out.EnvironmentPreparation = &state
	}
	if !j.State.Terminal() {
		wait := q.waitState(j)
		out.Hold, out.PieceHolds, out.VariantAdvice = wait.Hold, wait.PieceHolds, wait.VariantAdvice
		out.Reason = wait.Reason
		if out.Hold != nil {
			out.Reason = out.Hold.Reason
		}
	}
	if j.CancelledAt != nil || j.State == contract.StateCancelled {
		c := q.cancellation(j)
		out.Cancellation = &c
	}
	out.PriorityPolicy = q.tier(j.Spec)
	if e := q.extensionFor(j.Spec); e != nil && j.Attempt > 0 {
		out.Extension = &contract.ExtensionSelection{Name: e.Name, Version: e.Version, Digest: e.Digest}
	}
	var cur *store.Attempt
	for _, a := range q.attempts {
		if a.Ref.Job != j.ID {
			continue
		}
		if a.Ref.Attempt == j.Attempt {
			cur = a
		} else {
			out.Copies = append(out.Copies, attemptCopy(j.Checkpoint, a))
		}
	}
	if cur != nil {
		current(&out, j.Checkpoint, cur)
		if out.Reason == "" && j.State == contract.StateRunning && len(cur.Devices) > 0 {
			out.Reason = q.gpuPlacement(cur)
		}
		if cur.App != nil && j.State != contract.StateQueued {
			out.ApplicationProgress = applicationProgress(cur, q.clock.Now())
		}
	}
	return out
}

// waitState is the single projection for batch waits, detailed jobs and
// fleet views. The scalar batch reason remains the code for older clients.
func (q *Queue) waitState(j *store.Job) contract.WaitState {
	s := contract.WaitState{ID: j.ID, State: j.State, Revision: j.Revision, Reason: j.Reason}
	if j.State.Terminal() {
		ended := q.record(j)
		s.Hold, s.PieceHolds, s.Next = ended.Hold, ended.PieceHolds, ended.Next
		return s
	}
	if len(j.Children) > 0 {
		s.Reason, s.VariantAdvice, s.PieceHolds = q.pieceStatus(j)
	}
	if r := q.reason(j); r != nil {
		s.Hold, s.Reason, s.VariantAdvice = r.Hold(), r.Code, r.VariantAdvice
	}
	return s
}

// Equal instants can have different pointers, including across a restart.
type holdKey struct {
	hold     contract.Hold
	deadline time.Time
}

func groupHold(groups []contract.PieceHold, index map[holdKey]int, h contract.Hold) []contract.PieceHold {
	key := holdKey{hold: h}
	if h.Deadline != nil {
		key.deadline = h.Deadline.UTC()
		key.hold.Deadline, key.hold.By = nil, nil
	}
	if i, ok := index[key]; ok {
		groups[i].Count++
		return groups
	}
	index[key] = len(groups)
	return append(groups, contract.PieceHold{Count: 1, Hold: h})
}

func custodyReason(a *store.Attempt) *contract.Reason {
	reason := "the worker cannot confirm process cleanup"
	next := "Check the worker log and restore process control. Cleanup retries automatically"
	switch a.CustodyIssue {
	case contract.CustodyLegacyUnverified:
		reason = "the old launch record lacks a kernel identity for process control"
		next = "Let the original attempt finish. If exit cannot be verified, drain other work and arrange an approved host reboot"
	case contract.CustodySupervisorLost:
		reason = "the supervisor exited without proof that all children exited"
		next = "Preserve the attempt files. Drain other work and arrange an approved host reboot to prove exit"
	case contract.CustodyContainmentLost:
		reason = "the recorded cgroup disappeared or changed before cleanup was confirmed"
		next = "Restore the original cgroup mount and restart the worker. If it is lost, drain other work and arrange an approved host reboot"
	case contract.CustodyProofFailed:
		reason = "the worker could not verify process membership"
		next = "Check the worker log and restore access to the host process controls. The worker retries verification"
	case contract.CustodyControlFailed:
		reason = "the worker could not deliver a process control request"
	case contract.CustodyAdoptionFailed:
		reason = "the worker could not verify the recorded process tree"
		next = "Restore access to the custody records and process controls, then restart the worker to retry adoption"
	}
	return &contract.Reason{Code: a.CustodyIssue, Owner: contract.OwnerOperator, Machine: a.Machine,
		Clears: "The worker verifies process ownership or confirms that the attempt has exited", Next: next,
		Detail: fmt.Sprintf("Job %s attempt %d retains custody because %s", a.Ref.Job, a.Ref.Attempt, reason)}
}

// pieceStatus explains the remaining pieces using the live children and
// the completion tally. Finished children need no database reads.
func (q *Queue) pieceStatus(j *store.Job) (string, []string, []contract.PieceHold) {
	var groups []contract.PieceHold
	index := map[holdKey]int{}
	tally := q.pieces[j.ID]
	counts := map[contract.JobState]int{}
	environments := map[string]int{}
	for _, end := range tally.ends {
		counts[end.state]++
	}
	var advice []string
	for _, id := range j.Children {
		if c := q.jobs[id]; c != nil {
			counts[c.State]++
			if state, ok := q.plan.Environments[id]; ok && c.State == contract.StateQueued {
				environments[state.State]++
			}
			if r := q.reason(c); r != nil {
				groups = groupHold(groups, index, *r.Hold())
				for _, a := range r.VariantAdvice {
					if !slices.Contains(advice, a) {
						advice = append(advice, a)
					}
				}
			}
		}
	}
	text := fmt.Sprintf("%d/%d pieces accepted", tally.n, len(j.Children))
	for _, state := range []contract.JobState{contract.StateRunning, contract.StateQueued, contract.StateStopping, contract.StatePaused, contract.StateCancelled, contract.StateFailed} {
		if n := counts[state]; n > 0 {
			text += fmt.Sprintf(", %d %s", n, state)
		}
	}
	for _, state := range []string{contract.EnvironmentPending, contract.EnvironmentBuilding, contract.EnvironmentReady, contract.EnvironmentFailed} {
		if n := environments[state]; n > 0 {
			text += fmt.Sprintf(", %d environment %s", n, state)
		}
	}
	return text, advice, groups
}

// applicationProgress is r6.77's application_progress for the current
// attempt's newest report, aged by the queue's clock since it arrived.
func applicationProgress(a *store.Attempt, now time.Time) *contract.ApplicationProgress {
	p := a.App
	age := p.AgeSeconds + max(0, now.Sub(p.ReceivedAt).Seconds())
	return &contract.ApplicationProgress{CadenceSeconds: p.Cadence, Completed: p.Completed, Total: p.Total, Unit: p.Unit,
		Attempt: a.Ref.Attempt, Machine: a.Machine, Session: a.Session, ReceivedAt: p.ReceivedAt, UpdatedAt: p.UpdatedAt,
		AgeSeconds: age, Stale: p.Cadence > 0 && age > p.Cadence, StageIndex: p.StageIndex, StageCount: p.StageCount,
		TotalWorkKnown: p.TotalWorkKnown}
}

// attemptCopy is a reply's copy for attempt a, given its job's newest
// accepted checkpoint ck.
func attemptCopy(ck *store.Checkpoint, a *store.Attempt) contract.AttemptCopy {
	c := contract.AttemptCopy{Attempt: a.Ref.Attempt, Machine: a.Machine, Session: a.Session}
	if a.CustodyIssue != "" {
		c.Hold = custodyReason(a).Hold()
	}
	if ck != nil && ck.Attempt == a.Ref.Attempt {
		c.Progress = ck.Generation
	}
	return c
}

// history adds a job's stored attempts to its reply: the files failed
// attempts kept, and the current attempt once it is no longer live. It
// reads the job's own attempt rows through the job index, outside q.mu.
func (q queueView) history(out contract.Job, lastGranted int) contract.Job {
	if out.Attempt == 0 {
		return out
	}
	live := out.Machine != ""
	q.read(func(tx *store.Tx) error {
		var ck *store.Checkpoint
		if !live {
			if j, err := tx.Job(out.ID); err == nil && j != nil {
				ck = j.Checkpoint
			}
		}
		return tx.Attempts("job = ?", []any{out.ID}, func(a *store.Attempt) error {
			if !live && a.Ref.Attempt == out.Attempt {
				current(&out, ck, a)
			}
			if a.Ref.Attempt <= lastGranted && a.Machine != "" {
				out.MemoryAttempts = append(out.MemoryAttempts, attemptMemory(a))
			}
			if a.Deletion != nil {
				if out.WorkerDataDeletions == nil {
					out.WorkerDataDeletions = map[int]contract.DeletionReceipt{}
				}
				out.WorkerDataDeletions[a.Ref.Attempt] = *a.Deletion
			}
			if len(a.Kept) > 0 {
				if out.KeptFiles == nil {
					out.KeptFiles = map[int]contract.FileManifest{}
				}
				out.KeptFiles[a.Ref.Attempt] = a.Kept
			}
			return nil
		})
	})
	slices.SortFunc(out.MemoryAttempts, func(a, b contract.AttemptMemory) int {
		return a.Attempt - b.Attempt
	})
	return out
}

// current fills the reply's fields from the job's current attempt; ck is
// the job's newest accepted checkpoint.
func current(out *contract.Job, ck *store.Checkpoint, cur *store.Attempt) {
	out.Machine, out.Session, out.AllocatedDevices = cur.Machine, cur.Session, cur.Devices
	out.AssignedAt, out.StartedAt = tptr(cur.GrantedAt), cur.StartedAt
	out.ReleaseConfirmed = !cur.Live()
	out.EnvironmentView = cur.EnvironmentView
	if out.EnvironmentView == nil && cur.Deletion != nil {
		out.EnvironmentView = cur.Deletion.EnvironmentView
	}
	if cur.Machine != "" { // a grant; an imported row records only kept files
		whole := cur.Whole
		out.DeviceExclusive = &whole
	}
	if cur.StartedAt != nil {
		out.StartLatencySeconds = cur.StartedAt.Sub(out.WaitingSince).Seconds()
	}
	if cur.Live() && cur.EndedAt != nil {
		out.Copies = append(out.Copies, attemptCopy(ck, cur))
	}
}

// gpuPlacement renders the live grant from device custody, including when
// another attempt holds the same card.
func (q *Queue) gpuPlacement(a *store.Attempt) string {
	platform := a.Target.Platform
	if len(a.Devices) > 1 {
		return fmt.Sprintf("sharded across %d %s cards", len(a.Devices), platform)
	}
	id := a.Devices[0]
	if !a.Whole {
		for _, other := range q.attempts {
			if other != a && other.Live() && other.Machine == a.Machine && slices.Contains(other.Devices, id) {
				return "one shared " + platform + " card"
			}
		}
	}
	if _, discrete := a.Expected[id]; !discrete {
		return "one " + platform + " card with unified RAM"
	}
	return "one " + platform + " card"
}

// reason is a non-terminal job's one reason: core's own, else the plan's.
func (q *Queue) reason(j *store.Job) *contract.Reason {
	ref := contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}
	if a := q.attempts[store.AttemptID(ref)]; a != nil && a.CustodyIssue != "" {
		return custodyReason(a)
	}
	if j.State == contract.StateRunning {
		return nil
	}
	if r := coreReason(j); r != nil {
		return r
	}
	r := q.plan.PlacementReason(j.ID)
	if j.State == contract.StateStopping && r != nil && r.Code != contract.ReasonReleasing {
		return nil
	}
	return r
}

// tier names the policy tier a spec falls in.
func (q *Queue) tier(s contract.Spec) *contract.PriorityPolicyRef {
	for i, t := range q.policy.Tiers {
		for _, sel := range t.Selectors {
			if ok, _ := path.Match(sel, s.Project+"/"+s.Class); ok {
				name := t.Name
				if s.Class == "interactive" && !strings.HasSuffix(sel, "/interactive") {
					name = "interactive"
				}
				return &contract.PriorityPolicyRef{Tier: name, Index: i, Selector: sel, Revision: q.policy.Revision}
			}
		}
	}
	return &contract.PriorityPolicyRef{Revision: q.policy.Revision}
}

// View is a consistent read of current facts and the latest plan, plus
// jobs that finished within retention.
func (q *Queue) View(ctx context.Context) (contract.View, error) {
	q.mu.Lock()
	return q.local().view(q.db.Seq())
}

func (q queueView) view(seq uint64) (contract.View, error) {
	now := q.clock.Now()
	v := contract.View{At: now, Plan: q.plan, Policy: q.policy}
	for slot, since := range q.capacitySpells {
		v.CapacitySpells = append(v.CapacitySpells, slot.spell(since, q.plan.At))
	}
	v.Seq = seq
	live := map[string]bool{}
	for _, j := range q.jobs {
		v.Jobs = append(v.Jobs, q.project(j))
		live[j.ID] = true
	}
	running := map[string][]contract.RunningAttempt{}
	for _, a := range q.attempts {
		running[a.Machine] = append(running[a.Machine], q.attemptView(a))
		// The current attempt uses the job's normal wait projection. An
		// older copy can still hold resources after a replacement succeeds.
		j := q.jobs[a.Ref.Job]
		if a.CustodyIssue != "" && (j == nil || j.State.Terminal() || j.Attempt != a.Ref.Attempt) {
			ref, hold := a.Ref, custodyReason(a).Hold()
			v.Alerts = append(v.Alerts, contract.Alert{Code: contract.CauseCustodyUnresolved, Owner: hold.Owner,
				Ref: &ref, Hold: hold, Machine: a.Machine, Since: a.CustodySince, Text: hold.Summary()})
		}
	}
	for _, m := range q.machines {
		v.Machines = append(v.Machines, q.machineView(m, now, running[m.rec.ID]))
	}
	for _, e := range q.exts {
		v.Extensions = append(v.Extensions, e)
	}
	q.mu.Unlock()

	v.ResultRetention = q.resultRetention()
	err := q.read(func(tx *store.Tx) error {
		return tx.Jobs("live=0 AND finished >= ?", []any{now.Add(-v.ResultRetention).UnixNano()}, func(j *store.Job) error {
			if !live[j.ID] {
				v.Jobs = append(v.Jobs, q.record(j))
				v.Retained++
			}
			return nil
		})
	})
	return v, err
}

// record projects what a job's stored record holds by itself. A finished
// job read outside the lock carries the same facts as a live one: delivery
// reads its completion target, batch parent and pieces from the retained view.
func (q *Queue) record(j *store.Job) contract.Job {
	out := contract.Job{
		ID: j.ID, State: j.State, Spec: j.Spec, Revision: j.Revision, DiagnosticCode: j.Diagnostic,
		Queued: j.Queued, WaitingSince: j.WaitingSince, Front: j.Front,
		Attempt: j.Attempt, Starts: j.Starts, Losses: j.Losses, InfrastructureRetries: j.InfraRetries, PreemptionCount: j.Preemptions,
		FinishedAt: j.FinishedAt, CancelledAt: j.CancelledAt, ExitCode: j.ExitCode, ExecutionCause: j.Cause, OutputRefs: j.Outputs,
		Pause: j.Pause, PauseRevision: j.PauseRevision, Reason: j.Reason,
		CompletionTarget: j.Notify, Hold: j.LastHold, PieceHolds: j.PieceHolds,
	}
	if j.State.Terminal() {
		out.FilesExpired = q.expired(j)
	}
	if c := j.Checkpoint; c != nil {
		out.ResumeFiles = &contract.FileCheckpoint{Generation: c.Generation, Files: c.Files}
		out.Progress = c.Generation
	}
	if d := j.Dependency; d != nil {
		bound := *d
		if a := j.Spec.After; a != nil {
			bound.Job, bound.Piece = a.Job, a.Piece
		}
		out.Dependency = &bound
	}
	if len(j.Children) > 0 {
		out.FanOut = &contract.FanOutState{Next: len(j.Children), Children: j.Children, Replicas: replicaSet(j)}
	}
	if j.Parent != "" {
		out.Batch = &contract.BatchState{Parent: j.Parent, Pieces: []contract.FanOutPiece{{Key: j.Piece}}, Concurrency: 1}
	}
	if j.Diagnostic == "give_up_at_reached" || len(j.PieceHolds) > 0 ||
		j.Diagnostic == "upstream_failed" || j.Diagnostic == "upstream_cancelled" || j.Diagnostic == contract.CodeResultExpired {
		out.Next = out.FailureAction()
	}
	return out
}

// Wait returns as soon as any named job's revision passes the caller's
// After value, or when Seconds pass.
func (q *Queue) Wait(ctx context.Context, r contract.WaitRequest) (contract.WaitReply, error) {
	if len(r.IDs) == 0 || len(r.IDs) > maxWaitIDs {
		return contract.WaitReply{}, fieldErr(contract.CodeRequestInvalid, "ids", "wait takes 1 to 256 job IDs")
	}
	q.mu.Lock()
	reply, moved, err := q.waitStates(r.IDs, r.After)
	if err != nil || moved || r.Seconds <= 0 {
		q.mu.Unlock()
		return reply, err
	}
	q.evmu.Lock()
	seq := q.lastSeq
	q.evmu.Unlock()
	q.mu.Unlock()
	ids := make([]string, len(reply.Jobs))
	want := map[string]bool{}
	for i, job := range reply.Jobs {
		ids[i] = job.ID
		want[job.ID] = true
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	events, err := q.Events(ctx, seq)
	if err != nil {
		return contract.WaitReply{}, err
	}
	timer := q.clock.After(time.Duration(r.Seconds) * time.Second)
	for done := false; !done; {
		select {
		case e, ok := <-events:
			if !ok {
				done = true // the queue closed: answer now
			} else if e.Kind == "job" && want[e.Job] && e.Revision > r.After[e.Job] {
				done = true
			}
		case <-timer:
			done = true
		case <-ctx.Done():
			return contract.WaitReply{}, ctx.Err()
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	reply, _, err = q.waitStates(ids, r.After)
	return reply, err
}

func (q *Queue) waitStates(ids []string, after map[string]uint64) (contract.WaitReply, bool, error) {
	reply := contract.WaitReply{Jobs: []contract.WaitState{}}
	moved := false
	for _, id := range ids {
		j, err := q.local().find(id)
		if err != nil {
			return contract.WaitReply{}, false, err
		}
		s := q.waitState(j)
		s.Spec = &contract.WaitSpec{Deadline: j.Spec.Deadline, StartBy: q.startBy(j, q.clock.Now()), ExpectedMinutes: j.Spec.ExpectedMinutes}
		if a := q.attempts[store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})]; a != nil {
			s.StartedAt = a.StartedAt
		}
		if j.Revision > after[j.ID] {
			moved = true
		}
		reply.Jobs = append(reply.Jobs, s)
	}
	return reply, moved, nil
}

// Logs returns a job's log chunks after seq.
func (q *Queue) Logs(ctx context.Context, id string, after int64) ([]contract.Log, error) {
	q.mu.Lock()
	j, err := q.local().find(id)
	q.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return q.local().logs(j.ID, after)
}

func (q queueView) logs(id string, after int64) ([]contract.Log, error) {
	out := []contract.Log{}
	err := q.read(func(tx *store.Tx) error {
		return tx.Scan(store.Logs, "job = ? AND n > ? ORDER BY n LIMIT 1000", []any{id, after}, func(n string, data []byte) error {
			var row store.LogRow
			if err := unmarshal(data, &row); err != nil {
				return err
			}
			out = append(out, contract.Log{Seq: atoi64(n), Attempt: row.Attempt, Text: row.Text})
			return nil
		})
	})
	return out, err
}

// Ledger pages a job's retained evidence up to highWater; a negative
// highWater (the route's default, as in r6.77) pages up to the newest entry.
// The ledger is complete when its first entry is the job's creation: a job
// imported at cutover starts its v7 ledger later, without r6.77's entries.
func (q *Queue) Ledger(ctx context.Context, id string, after, highWater, limit int) (contract.LedgerPage, error) {
	q.mu.Lock()
	j, err := q.local().find(id)
	var queued time.Time
	if err == nil {
		id, queued = j.ID, j.Queued
	}
	q.mu.Unlock()
	if err != nil {
		return contract.LedgerPage{}, err
	}
	return q.local().ledger(id, queued, after, highWater, limit)
}

func (q queueView) ledger(id string, queued time.Time, after, highWater, limit int) (contract.LedgerPage, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	page := contract.LedgerPage{JobID: id, Entries: []contract.LedgerEntry{}, HighWater: max(highWater, 0), Next: after}
	err := q.read(func(tx *store.Tx) error {
		if highWater < 0 {
			if err := tx.Scan(store.Ledger, "job = ? ORDER BY n DESC LIMIT 1", []any{id}, func(n string, _ []byte) error {
				page.HighWater = int(atoi64(n))
				return nil
			}); err != nil {
				return err
			}
		}
		if err := tx.Scan(store.Ledger, "job = ? ORDER BY n LIMIT 1", []any{id}, func(_ string, data []byte) error {
			var first contract.LedgerEntry
			if err := unmarshal(data, &first); err != nil {
				return err
			}
			page.Complete = first.At.Equal(queued)
			return nil
		}); err != nil {
			return err
		}
		released := map[int]bool{}
		if err := tx.Attempts("job = ?", []any{id}, func(a *store.Attempt) error {
			released[a.Ref.Attempt] = !a.Live()
			return nil
		}); err != nil {
			return err
		}
		return tx.Scan(store.Ledger, "job = ? AND n > ? AND n <= ? ORDER BY n LIMIT ?", []any{id, after, page.HighWater, limit}, func(n string, data []byte) error {
			var e contract.LedgerEntry
			if err := unmarshal(data, &e); err != nil {
				return err
			}
			e.Sequence = int(atoi64(n))
			e.ExecutionID = id + "/" + strconv.Itoa(e.Attempt)
			e.Release = "pending"
			if released[e.Attempt] {
				e.Release = "confirmed"
			}
			page.Entries = append(page.Entries, e)
			page.Next = e.Sequence
			return nil
		})
	})
	// Sequences are queue-wide row numbers, so a short page reached highWater.
	page.HasMore = len(page.Entries) == limit && page.Next < page.HighWater
	return page, err
}
