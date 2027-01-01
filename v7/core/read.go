package core

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/learn"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

// find resolves a job ID or unique prefix. The caller holds q.mu.
func (q *Queue) find(id string) (*store.Job, error) {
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
	var found *store.Job
	var ambiguous bool
	var invalid error // the row was read, and isn't a job
	err := q.read(func(tx *store.Tx) error {
		if err := tx.Scan(store.Jobs, "id >= ? AND id < ? ORDER BY id LIMIT 2", []any{id, id + "\xff"}, func(jid string, data []byte) error {
			if matched == "" {
				matched, row = jid, data
			} else {
				ambiguous = matched != id
			}
			return nil
		}); err != nil || matched == "" || ambiguous {
			return err
		}
		if found, invalid = tx.DecodeJob(row); errors.Is(invalid, store.ErrCorrupt) {
			return invalid
		}
		return nil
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
		if invalid != nil {
			return nil, invalid
		}
		j = found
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

// SubmissionJob reads the original binding even after a restart. A miss
// never submits work or binds a reserved key.
func (q *Queue) SubmissionJob(ctx context.Context, lookup contract.SubmissionLookup) (contract.Job, error) {
	q.mu.RLock()
	sub, j, err := q.submission(lookup.Project, lookup.Key)
	if err == nil {
		switch {
		case j == nil:
			err = apiErr(404, contract.CodeJobUnknown, "no job for this submission")
		case sub.Fingerprint != lookup.Fingerprint:
			err = apiErr(409, contract.CodeSubmissionConflict, "the saved submission differs from the job bound to that key")
		}
	}
	return q.replyJob(j, err, q.mu.RUnlock)
}

// Job answers GET /api/jobs/{id}.
func (q *Queue) Job(ctx context.Context, id string) (contract.Job, error) {
	q.mu.RLock()
	j, err := q.find(id)
	return q.replyJob(j, err, q.mu.RUnlock)
}

// readJob is replyJob for a decision, which holds q.mu.
func (q *Queue) readJob(j *store.Job, err error) (contract.Job, error) {
	return q.replyJob(j, err, q.mu.Unlock)
}

// replyJob snapshots the detailed reply and unlocks q.mu before doing
// eligibility checks or reading retained attempts and pieces.
func (q *Queue) replyJob(j *store.Job, err error, unlock func()) (contract.Job, error) {
	if err != nil {
		unlock()
		return contract.Job{}, err
	}
	out, est := q.project(j), q.estimatesAt(q.clock.Now())
	ports := q.portAdvice
	fam := q.livePieces(j)
	lastGranted := max(j.Attempt, j.LastGranted)
	timing := newJobTiming(j, q.clock.Now())
	var view contract.View
	var observations []contract.Observation
	var learnedPeaks learn.PoolPeaks
	var work contract.WorkKey
	var variants []contract.Variant
	var ext *contract.Extension
	if q.cfg.Portability != nil {
		observations, work = q.obs, q.work(j)
		if q.learned != nil {
			learnedPeaks = q.learned.CleanPeaks[work]
		}
		view = contract.View{At: q.clock.Now(), Plan: q.plan, Policy: q.policy}
		for _, m := range q.machines {
			view.Machines = append(view.Machines, q.machineView(m, view.At, nil))
		}
		variants, ext = q.variants[j.ID], q.extensionFor(j.Spec)
	}
	unlock()
	markRefused(&out, est)
	if q.cfg.Portability != nil {
		out.Portability = q.cfg.Portability(out, variants, ext, view)
	}
	if report := out.Portability; report != nil {
		if work != "" {
			report.HostPeak = max(report.HostPeak, learnedPeaks.RAM)
			report.DevicePeak = max(report.DevicePeak, learnedPeaks.Card)
		}
		for _, o := range observations {
			if o.Work != work || work == "" {
				continue
			}
			if peak := o.Peaks["ram"]; peak.Clean {
				report.HostPeak = max(report.HostPeak, peak.Bytes)
			}
			if peak := o.Peaks["card"]; peak.Clean {
				report.DevicePeak = max(report.DevicePeak, peak.Bytes)
			}
		}
		// A submit reply can precede its first scheduled pass. Price that
		// entry on one fresh snapshot without waiting for grants or writing them.
		missing := slices.ContainsFunc(report.Blocked, func(b contract.PortabilityBlock) bool { return b.Cause == contract.CapacityVariant })
		planned := slices.Contains(view.Plan.Ranked, j.ID)
		if len(j.Children) > 0 {
			planned = slices.ContainsFunc(j.Children, func(id string) bool { _, ok := view.Plan.Reasons[id]; return ok })
		}
		if missing && out.State == contract.StateQueued && !planned {
			q.mu.Lock()
			snap, est := q.snapshot(), q.estimatesAt(q.clock.Now())
			q.mu.Unlock()
			if est != nil {
				fillEstimates(&snap, est)
			}
			ports = pour.ComparePorts(snap, q.cfg.Planner.Plan(snap))
		}
	}
	if ports != nil && !out.State.Terminal() {
		lines := ports(out.ID, nil)
		out.VariantAdvice = slices.Concat(lines, out.VariantAdvice)
		if out.Portability != nil {
			out.Portability.Comparisons = lines
		}
	}
	out, err = q.history(out, j.NewestSave(), lastGranted, &timing)
	if err != nil {
		return contract.Job{}, err
	}
	return q.results(out, fam)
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
	for _, p := range f.pieces {
		if q.holdsPipelineItem(nil, q.jobs[p.id]) {
			f.live[p.id] = true
		}
	}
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
func (q *Queue) results(out contract.Job, f family) (contract.Job, error) {
	if out.FanOut == nil {
		return out, nil
	}
	if len(f.stored) > 0 {
		err := q.read(func(tx *store.Tx) error {
			for _, cid := range f.stored {
				c, err := tx.Job(cid)
				if err != nil {
					return err
				}
				if c == nil {
					// A finished cancellation records release on the parent.
					// Keep that reply available after its piece rows are gone.
					if out.State == contract.StateCancelled {
						continue
					}
					return fmt.Errorf("fan-out child %q is missing", cid)
				}
				f.pieces = append(f.pieces, factOf(c, c.Piece))
			}
			return nil
		})
		if err != nil {
			return contract.Job{}, fmt.Errorf("read fan-out results: %w", err)
		}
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
	return out, nil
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
		out.Hold, out.PieceHolds, out.VariantAdvice, out.Stall = wait.Hold, wait.PieceHolds, wait.VariantAdvice, wait.Stall
		out.Reason, out.CheckpointWarning = wait.Reason, wait.CheckpointWarning
		if out.Hold != nil {
			out.Reason = out.Hold.Reason
		}
	}
	if j.CancelledAt != nil || j.State == contract.StateCancelled {
		c := q.cancellation(j)
		out.Cancellation = &c
	}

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
			out.Copies = append(out.Copies, attemptCopy(j.NewestSave(), a))
		}
	}
	if pipelineTask(j) && j.Attempt > 0 {
		a := j.Pipeline.Attempts[j.Attempt-1]
		out.Machine, out.AssignedAt, out.StartedAt = a.Machine, &a.LeasedAt, a.Timing.StartedAt
		out.ReleaseConfirmed = !q.holdsPipelineItem(nil, j)
	}
	if cur != nil {
		if pipelineResident(j) {
			out.Pipeline.ReadyAt = cur.PipelineReadyAt
		}
		current(&out, j.NewestSave(), cur)
		if out.Reason == "" {
			out.Reason = q.setupStatus(j, cur)
		}
		if out.Reason == "" && j.State == contract.StateRunning && len(cur.Devices) > 0 {
			out.Reason = q.gpuPlacement(cur)
		}
		if cur.HostChoice != "" && j.State == contract.StateRunning {
			out.Reason = strings.TrimSpace(out.Reason + " " + cur.HostChoice)
		}
		if cur.App != nil && j.State != contract.StateQueued {
			out.ApplicationProgress = applicationProgress(cur, q.clock.Now())
		}
		if j.State == contract.StateRunning {
			r := q.reading(cur)
			if r.Containers != "" {
				out.Reason = strings.TrimSpace(out.Reason + " " + r.Containers)
				for pool, booked := range cur.Expected {
					if used := r.Footprint[pool]; used > booked {
						out.Reason += fmt.Sprintf(". Job with containers uses %s more than booked in %s", gibBytes(used-booked), pool)
					}
				}
			}
			out.QuietSeconds, out.WaitedSeconds = r.Quiet.Seconds(), r.Waited.Seconds()
		}
	}
	return out
}

// waitState is the single projection for batch waits, detailed jobs and
// fleet views. The scalar batch reason remains the code for older clients.
func (q *Queue) waitState(j *store.Job) contract.WaitState {
	s := contract.WaitState{ID: j.ID, Attempt: j.Attempt, Priority: cmp.Or(j.Priority, "normal"), State: j.State, Revision: j.Revision, Reason: j.Reason}
	if j.State.Terminal() {
		ended := q.record(j)
		s.Hold, s.PieceHolds, s.Next = ended.Hold, ended.PieceHolds, ended.Next
		s.NoStartRecorded = ended.NoStartRecorded()
		s.ExitCode, s.Logs = ended.ExitCode, ended.Spec.Logs
		if cause := ended.ExecutionCause; s.ExitCode == nil && cause != nil && cause.Class == "command_exit" {
			s.ExitCode = cause.ExitCode
		}
		return s
	}
	if len(j.Children) > 0 {
		s.Reason, s.VariantAdvice, s.PieceHolds = q.pieceStatus(j)
	}
	if r := q.reason(j); r != nil {
		s.Hold, s.Reason, s.VariantAdvice = r.Hold(), r.Code, r.VariantAdvice
	}
	s.Stall = q.stall(j)
	ref := contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}
	if a := q.attempts[store.AttemptID(ref)]; j.State == contract.StateRunning && a != nil && a.CheckpointRefusal != "" {
		last := "No checkpoint has been accepted yet."
		if c := j.SaveFor(a.VariantKey); c != nil {
			age := max(0, q.clock.Now().Sub(c.At)).Round(time.Second)
			last = fmt.Sprintf("Last accepted checkpoint was %s ago.", age)
		}
		s.CheckpointWarning = "Checkpoint uploads are blocked. " + a.CheckpointRefusal + " " + last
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
		if c := q.jobs[id]; c != nil && !tally.done[id] {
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
	text := fmt.Sprintf("%d/%d pieces accepted", counts[contract.StateSucceeded], len(j.Children))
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
	if ck != nil && ck.Attempt == a.Ref.Attempt {
		c.Progress = ck.Generation
	}
	return c
}

// history adds a job's stored attempts to its reply: the files failed
// attempts kept, and the current attempt once it is no longer live. It
// reads the job's own attempt rows through the job index, outside q.mu.
func (q *Queue) history(out contract.Job, ck *store.Checkpoint, lastGranted int, timing *jobTiming) (contract.Job, error) {
	if out.Attempt == 0 {
		out.Timing = timing.result()
		return out, nil
	}
	live := out.Machine != ""
	err := q.jobAttempts(out.ID, func(a *store.Attempt) error {
		timing.add(a)
		if !live && a.Ref.Attempt == out.Attempt {
			current(&out, ck, a)
		}
		if a.Ref.Attempt <= lastGranted && a.Machine != "" {
			out.MemoryAttempts = append(out.MemoryAttempts, attemptMemory(a))
		}
		if a.Released && a.EndedAt != nil && a.Machine != "" && (a.ResultTransferred || a.Outcome != contract.OutcomeAccepted) {
			if out.ReleasedAttempts == nil {
				out.ReleasedAttempts = map[int]string{}
			}
			out.ReleasedAttempts[a.Ref.Attempt] = a.Machine
		}
		deletion := a.Deletion
		private := a.ExpectsDeletion(out.Spec.WorkerData)
		if deletion == nil && private && a.NothingStaged() {
			deletion = &contract.DeletionReceipt{Machine: a.Machine, At: *a.EndedAt, NothingHeld: true, Verified: true, Removed: []string{}}
		}
		if deletion != nil {
			if out.WorkerDataDeletions == nil {
				out.WorkerDataDeletions = map[int]contract.DeletionReceipt{}
			}
			out.WorkerDataDeletions[a.Ref.Attempt] = *deletion
		}
		if private && (deletion == nil || !deletion.Verified) {
			if out.WorkerDataPending == nil {
				out.WorkerDataPending = map[int]string{}
			}
			out.WorkerDataPending[a.Ref.Attempt] = a.Machine
		}
		if len(a.Kept) > 0 {
			if out.KeptFiles == nil {
				out.KeptFiles = map[int]contract.FileManifest{}
			}
			out.KeptFiles[a.Ref.Attempt] = a.Kept
		}
		return nil
	})
	slices.SortFunc(out.MemoryAttempts, func(a, b contract.AttemptMemory) int {
		return a.Attempt - b.Attempt
	})
	out.Timing = timing.result()
	out.PreemptionCount = out.Timing.Preemptions
	return out, err
}

// current fills the reply's fields from the job's current attempt; ck is
// the job's newest accepted checkpoint.
func current(out *contract.Job, ck *store.Checkpoint, cur *store.Attempt) {
	out.Machine, out.Session, out.AllocatedDevices = cur.Machine, cur.Session, cur.Devices
	out.AssignedAt, out.StartedAt = tptr(cur.GrantedAt), cur.StartedAt
	out.WorkerStartedAt = cur.WorkerStartedAt
	out.ReleaseConfirmed = !cur.Live()
	out.WorkerSetup, out.Disk, out.Beside, out.CPU = cur.WorkerSetup, cur.Disk, cur.Beside, cur.CPU
	out.ResultTiming = cur.ResultTiming
	out.EnvironmentView = cur.EnvironmentView
	if out.EnvironmentView == nil && cur.Deletion != nil {
		out.EnvironmentView = cur.Deletion.EnvironmentView
	}
	if cur.Machine != "" { // a grant; an imported row records only kept files
		target := cur.Target
		if target.OS != "" && target.Arch != "" && target.Platform != "" {
			out.ExecutionTarget = &target
		}
		whole := cur.Whole
		out.DeviceExclusive = &whole
	}
	if cur.StartedAt != nil {
		out.LastWaitReason = cur.LastWaitReason
		out.StartLatencySeconds = cur.StartedAt.Sub(out.WaitingSince).Seconds()
	}
	if cur.EndedAt == nil {
		out.StaysWhy = cur.StaysWhy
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
	a := q.attempts[store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})]
	if j.State == contract.StateRunning || j.State == contract.StateStopping {
		if r := q.late(a); r != nil || j.State == contract.StateRunning {
			return r
		}
	}
	if r := coreReason(j); r != nil {
		return r
	}
	r := q.plan.PlacementReason(j.ID)
	if j.State == contract.StateStopping && r != nil && r.Code != contract.ReasonReleasing {
		return nil
	}
	if r == nil {
		return q.pipelineWaitReason(j)
	}
	if q.planPolicyRevision != q.policy.Revision {
		r.VariantAdvice = nil
	}
	q.displayPlacementReason(r, q.clock.Now())
	return r
}

// displayPlacementReason labels only a machine that missed its sample deadline
// during a queue delay. The planner and worker loss logic use the original facts.
func (q *Queue) displayPlacementReason(r *contract.Reason, now time.Time) {
	m := q.machines[r.Machine]
	if r.Code != contract.ReasonMachineSilent || m == nil || m.lost || m.away || m.lastSeen.IsZero() {
		return
	}
	allowance := m.allowance()
	deadline := m.lastSeen.Add(allowance)
	if now.After(deadline) && !deadline.Before(q.mu.lateFrom) && !deadline.After(q.mu.lateTo) && now.Sub(q.mu.lateTo) <= allowance {
		r.Code = contract.ReasonQueueDelayed
		r.Clears = "the queue receives a fresh worker check-in"
		r.Next = "wait for the queue to catch up"
		r.Detail = "the queue was late and needs a fresh worker check-in"
	}
}

// late says what holds up an attempt that ended, or was told to, and should
// have given its room back by now.
func (q *Queue) late(a *store.Attempt) *contract.Reason {
	if a == nil || !a.Live() {
		return nil
	}
	var held string
	if m := q.machines[a.Machine]; m != nil {
		held = m.held[a.Ref]
	}
	now, due := q.clock.Now(), a.ReleaseBy
	if due.IsZero() && held != "" && !a.ExitedAt.IsZero() { // without an error it may be sending large outputs
		due = a.ExitedAt.Add(q.window(a.Machine))
	}
	if due.IsZero() || !now.After(due) {
		return nil
	}
	by := now.Add(q.window(a.Machine))
	r := &contract.Reason{Code: contract.ReasonReleasing, Owner: contract.OwnerMycelium, Machine: a.Machine, By: &by,
		Clears: "the worker hands in its result", Detail: "it should have left by " + due.Format(time.RFC3339),
		Next: "Mycelium keeps trying; if this stays, check the worker log on " + a.Machine}
	if held != "" {
		r.Detail += ", but the worker can't finish it: " + held
	}
	return r
}

// IdleRelease offers a voluntary drain, never an advance on freed capacity.
func (q *Queue) IdleRelease(ctx context.Context, engines []contract.IdleEngine) contract.IdleRelease {
	return q.idleRelease(ctx, engines, nil)
}

func (q *Queue) idleRelease(ctx context.Context, engines []contract.IdleEngine, current func() bool) contract.IdleRelease {
	q.mu.Lock()
	s, est := q.snapshot(), q.estimatesAt(q.clock.Now())
	q.mu.Unlock()
	if est != nil {
		fillEstimates(&s, est)
	}
	// It answers from this snapshot in a few passes. A busy fleet reports
	// more often than that, so waiting for a quiet moment would answer nobody.
	return pour.IdleRelease(s, engines, func() bool { return ctx.Err() == nil && (current == nil || current()) })
}

// View is a consistent read of current facts and the latest plan, plus
// jobs that finished within retention.
func (q *Queue) View(ctx context.Context) (contract.View, error) {
	return q.consistentView(ctx, q.view)
}

func (q *Queue) consistentView(ctx context.Context, project func(time.Time, uint64, func()) (contract.View, error)) (contract.View, error) {
	for {
		v, reopenVersion, err := q.readView(ctx, project)
		// A resume between the live snapshot and the retained read can
		// remove a job from history before that snapshot includes it.
		// Finishing a job cannot lose it: its live copy takes precedence.
		if err != nil || reopenVersion == q.reopenVersion.Load() {
			return v, err
		}
		if err := ctx.Err(); err != nil {
			return contract.View{}, err
		}
	}
}

func (q *Queue) readView(ctx context.Context, project func(time.Time, uint64, func()) (contract.View, error)) (contract.View, uint64, error) {
	if q.cfg.Shipping != nil {
		// A shipped commit is visible in SQLite before it reaches the log.
		// Keep the writer barrier before sampling the retained projection.
		q.mu.Lock()
		now := q.clock.Now()
		seq := q.writerSeq()
		version := q.reopenVersion.Load()
		v, err := project(now, seq, q.mu.Unlock)
		return v, version, err
	}
	q.mu.RLock()
	seq := q.eventCursor()
	// A view must include events already published when it starts. Wait
	// for their memory install, even if a later decision starts writing.
	// An unpublished resume can also remove its row from the retained read.
	for w := q.pending; w != nil && (w.baseSeq < seq || w.reopensJob); w = q.pending {
		if w.installed == nil {
			w.installed = make(chan struct{})
		}
		installed := w.installed
		q.mu.RUnlock()
		select {
		case <-installed:
		case <-ctx.Done():
			return contract.View{}, 0, ctx.Err()
		}
		q.mu.RLock()
	}
	version := q.reopenVersion.Load()
	v, err := project(q.clock.Now(), seq, q.mu.RUnlock)
	return v, version, err
}

// liveView projects a stable queue image. The caller holds the lock or
// owns an immutable reconstruction at the named command base.
func (q *Queue) liveView(now time.Time, seq uint64) (contract.View, map[string]bool) {
	v := contract.View{OpenedAt: q.openedAt, At: now, Plan: q.plan, Policy: q.policy, Estimator: q.estimatesAt(now)}
	var reasons map[string]contract.Reason
	for id, reason := range q.plan.Reasons {
		if reason.Code != contract.ReasonMachineSilent {
			continue
		}
		q.displayPlacementReason(&reason, now)
		if reason.Code == contract.ReasonQueueDelayed {
			if reasons == nil {
				reasons = maps.Clone(q.plan.Reasons)
			}
			reasons[id] = reason
		}
	}
	if reasons != nil {
		v.Plan.Reasons = reasons
	}
	// Look up kinds after unlock without exposing the evidence IDs or
	// reading a newer policy. Writers replace the whole slice.
	rows := q.approvals
	v.ApprovedKinds = func(project, work string) []string {
		return contract.ApprovedKinds(rows, project, work)
	}
	for slot, since := range q.capacitySpells {
		v.CapacitySpells = append(v.CapacitySpells, slot.spell(since, q.plan.At))
	}
	v.Seq = seq
	live := make(map[string]bool, len(q.jobs))
	if len(q.jobs) > 0 {
		v.Jobs = make([]contract.Job, 0, len(q.jobs))
	}
	for _, j := range q.jobs {
		v.Jobs = append(v.Jobs, q.project(j))
		live[j.ID] = true
	}
	running := map[string][]contract.RunningAttempt{}
	for _, a := range q.attempts {
		running[a.Machine] = append(running[a.Machine], q.attemptView(a))
	}
	v.Alerts = q.moveAlerts()
	for _, m := range q.machines {
		v.Machines = append(v.Machines, q.machineView(m, now, running[m.rec.ID]))
		if len(m.diskCleanup) > 0 {
			if v.DiskCleanup == nil {
				v.DiskCleanup = make(map[string][]contract.DiskCleanupHold)
			}
			v.DiskCleanup[m.rec.ID] = m.diskCleanup
		}
		if fault := m.rec.RAMFault; fault.Confirmed {
			v.Alerts = append(v.Alerts, contract.Alert{Code: contract.AlertMemoryUnreadable, Owner: contract.OwnerOperator,
				Machine: m.rec.ID, Since: fault.Since,
				Text: m.rec.ID + " cannot read available RAM. New work waits, and the worker cannot act on host memory pressure."})
		}
	}
	for _, e := range q.exts {
		v.Extensions = append(v.Extensions, e)
	}
	return v, live
}

func (q *Queue) view(now time.Time, seq uint64, unlock func()) (contract.View, error) {
	v, live := q.liveView(now, seq)
	if len(q.attempts) > 0 {
		// Snapshot the same immutable rows as the readings. Only resolve
		// needs the staging manifests, and only after releasing q.mu.
		rows := make(map[string]*store.Job)
		held := make(map[string][]contract.JobView)
		for _, a := range q.attempts {
			if j := q.jobs[a.Ref.Job]; j != nil {
				rows[j.ID] = j
				held[a.Machine] = append(held[a.Machine], q.capacityJob(j, q.jobs[j.Parent]))
			}
		}
		v.Commitments = sync.OnceValue(func() map[string][]contract.JobView {
			for _, jobs := range held {
				for i := range jobs {
					setDisk(&jobs[i], rows[jobs[i].ID])
				}
			}
			return held
		})
	}
	unlock()
	v.ResultRetention = q.resultRetention()
	err := q.appendRetainedJobs(&v, live)
	for i := range v.Jobs {
		markRefused(&v.Jobs[i], v.Estimator)
	}
	return v, err
}

// Views share finished jobs, which nobody may change. Writers
// mark IDs under evmu and never wait for a scan.
type retainedJobs struct {
	dirty map[string]bool // under evmu, nil forces a fresh snapshot

	mu     sync.Mutex
	cutoff int64
	rows   map[string]*store.Job
}

func (q *Queue) appendRetainedJobs(v *contract.View, live map[string]bool) error {
	const where = "live=0 AND finished >= ?"
	cutoff := v.At.Add(-v.ResultRetention).UnixNano()
	cache := &q.retained
	cache.mu.Lock()
	defer cache.mu.Unlock()

	// Swap before opening the read snapshot. A concurrent change may be
	// read twice, but its invalidation always reaches the following view.
	q.evmu.Lock()
	dirty := cache.dirty
	cache.dirty = make(map[string]bool)
	q.evmu.Unlock()
	if cutoff < cache.cutoff || dirty == nil {
		cache.rows = nil
	}
	cache.cutoff = cutoff
	if cache.rows == nil || len(dirty) != 0 {
		err := q.read(func(tx *store.Tx) error {
			save := func(id string, data []byte) error {
				// Views read names, projects, classes and checkpoints.
				j, err := store.DecodeSummary(data)
				cache.rows[id] = j
				return err
			}
			if cache.rows == nil {
				cache.rows = make(map[string]*store.Job)
				return tx.Scan(store.Jobs, where, []any{cutoff}, save)
			}
			for id := range dirty {
				delete(cache.rows, id)
				if err := tx.Scan(store.Jobs, "id=? AND "+where, []any{id, cutoff}, save); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			cache.rows = nil
			return err
		}
	}
	v.Jobs = slices.Grow(v.Jobs, len(cache.rows))
	for id, j := range cache.rows {
		if j.FinishedAt == nil || j.FinishedAt.UnixNano() < cutoff {
			delete(cache.rows, id)
			continue
		}
		if !live[id] {
			v.Jobs = append(v.Jobs, q.record(j))
			v.Retained++
		}
	}
	return nil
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
		CheckpointNotices: j.CheckpointNotices,
		Pause:             j.Pause, PauseRevision: j.PauseRevision, Reason: j.Reason,
		CompletionTarget: j.Notify, Hold: j.LastHold, PieceHolds: j.PieceHolds,
	}
	if j.Trial == nil { // nobody uses what a trial makes
		out.RebuiltBy = j.MadeRebuilt()
	}
	out.PipelineTasks = j.PipelineTasks
	if j.Pipeline != nil {
		member := j.Pipeline.PipelineJob
		out.Pipeline = &member
	}
	out.Spec.JobPriority = cmp.Or(j.Priority, "normal")
	if j.State.Terminal() {
		out.FilesExpired = q.expired(j)
	}
	if c := j.NewestSave(); c != nil {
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
		j.State == contract.StateFailed && (pipelineTask(j) || len(j.PipelineTasks) != 0) ||
		j.Diagnostic == "upstream_failed" || j.Diagnostic == "upstream_cancelled" || j.Diagnostic == contract.CodeResultExpired || j.Diagnostic == contract.CodeResultRebuilt {
		out.Next = out.FailureAction()
	}
	return out
}

func validateWait(r contract.WaitRequest) error {
	if len(r.IDs) == 0 || len(r.IDs) > contract.WaitBatchSize {
		return fieldErr(contract.CodeRequestInvalid, "ids", "wait takes 1 to 256 job IDs")
	}
	return nil
}

// Wait returns as soon as any named job's revision passes the caller's
// After value, or when Seconds pass.
func (q *Queue) Wait(ctx context.Context, r contract.WaitRequest) (contract.WaitReply, error) {
	if err := validateWait(r); err != nil {
		return contract.WaitReply{}, err
	}
	q.mu.Lock()
	reply, moved, err := q.waitStates(r.IDs, r.After)
	if err != nil || moved || r.Seconds <= 0 {
		return q.finishWait(reply, err)
	}
	seq := q.eventCursor()
	q.mu.Unlock()
	ids, err := waitForJobs(ctx, q.clock, q.Events, seq, r, reply.WaitReply)
	if err != nil {
		return contract.WaitReply{}, err
	}
	q.mu.Lock()
	reply, _, err = q.waitStates(ids, r.After)
	return q.finishWait(reply, err)
}

type waitSnapshot struct {
	contract.WaitReply
	// Defer attempt reads until after releasing q.mu.
	diagnostics map[int]contract.AttemptRef
	timings     map[int]jobTiming
	outputs     map[int]contract.FileManifest
}

func (q *Queue) finishWait(reply waitSnapshot, err error) (contract.WaitReply, error) {
	q.mu.Unlock()
	for i, files := range reply.outputs {
		row := &reply.Jobs[i]
		expired := row.ResultFiles.Expired
		row.ResultFiles = waitResultFiles(files, expired, len(reply.Jobs) <= contract.WaitResultDetailsLimit)
	}
	if err == nil && len(reply.diagnostics) > 0 {
		err = q.db.Read(func(tx *store.Tx) error {
			for i, ref := range reply.diagnostics {
				action, err := retainedAction(tx, ref)
				if err != nil {
					return err
				}
				reply.Jobs[i].Next = action
			}
			return nil
		})
	}
	if err == nil && len(reply.timings) > 0 {
		// Timing is diagnostic. An unreadable attempt must not hide a job's result.
		_ = q.db.Read(func(tx *store.Tx) error {
			for i, timing := range reply.timings {
				row := &reply.Jobs[i]
				if err := tx.Attempts("job = ?", []any{row.ID}, func(a *store.Attempt) error {
					timing.add(a)
					return nil
				}); err == nil {
					row.Timing = timing.result()
				}
			}
			return nil
		})
	}
	return reply.WaitReply, err
}

func waitResultFiles(files contract.FileManifest, expired, details bool) *contract.WaitResultFiles {
	var result contract.WaitResultFiles
	result.Expired = expired
	count := 0
	for name, ref := range files {
		if path.Base(name) == contract.WrittenFiles {
			continue
		}
		if !details {
			return &result
		}
		count++
		result.Bytes = contract.AddBytes(result.Bytes, uint64(max(0, ref.SizeBytes)))
		if at, _ := slices.BinarySearch(result.Names, name); at < contract.WaitResultDetailsLimit {
			result.Names = slices.Insert(result.Names, at, name)
			result.Names = result.Names[:min(len(result.Names), contract.WaitResultDetailsLimit)]
		}
	}
	if count == 0 {
		return nil
	}
	result.More = count - len(result.Names)
	return &result
}

func (q *Queue) checkDiagnostics(j *store.Job) bool {
	return j.State == contract.StateFailed && j.Diagnostic == "command_failed" && j.Attempt > 0 && !q.expired(j)
}

func retainedAction(tx *store.Tx, ref contract.AttemptRef) (string, error) {
	var a store.Attempt
	ok, err := tx.Get(store.Attempts, store.AttemptID(ref), &a)
	if err != nil || !ok || len(a.Kept) == 0 {
		return "", err
	}
	return ref.KeptFileAction(), nil
}

func (q *Queue) waitStates(ids []string, after map[string]uint64) (waitSnapshot, bool, error) {
	var reply waitSnapshot
	now := q.clock.Now()
	reply.QueueTime = now
	reply.Jobs = make([]contract.WaitState, 0, len(ids))
	details := len(ids) <= contract.WaitResultDetailsLimit
	moved := false
	for _, id := range ids {
		j, err := q.find(id)
		if err != nil {
			return waitSnapshot{}, false, err
		}
		s := q.waitState(j)
		if j.State == contract.StateSucceeded && len(j.Outputs) > 0 {
			if reply.outputs == nil {
				reply.outputs = make(map[int]contract.FileManifest)
			}
			// Accepted manifests are published whole and immutable. Summarize
			// after releasing q.mu, without loading piece or file rows.
			reply.outputs[len(reply.Jobs)] = j.Outputs
			s.ResultFiles = &contract.WaitResultFiles{Expired: q.expired(j)}
		}
		if s.Next == "" && len(j.Spec.KeepOnFailure) > 0 && q.checkDiagnostics(j) {
			if reply.diagnostics == nil {
				reply.diagnostics = make(map[int]contract.AttemptRef)
			}
			reply.diagnostics[len(reply.Jobs)] = contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}
		}
		s.Spec = &contract.WaitSpec{Deadline: j.Spec.Deadline, StartBy: q.startBy(j, now), ExpectedMinutes: j.Spec.ExpectedMinutes}
		a := q.attempts[store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})]
		if a != nil {
			s.StartedAt = a.StartedAt
		}
		timing := newJobTiming(j, now)
		seen := after[j.ID]
		if rev, ok := after[id]; ok {
			seen = rev
		}
		changed := j.Revision > seen
		if details && (seen == 0 || changed) && j.Starts > 0 && (timing.lastGranted != 1 || a == nil) {
			if reply.timings == nil {
				reply.timings = make(map[int]jobTiming)
			}
			reply.timings[len(reply.Jobs)] = timing
		}
		if a != nil {
			timing.add(a)
		}
		switch {
		case j.Starts == 0 || timing.lastGranted == 1 && a != nil:
			s.Timing = timing.result()
		default:
			s.Timing = &timing.timing
		}
		if changed {
			moved = true
		}
		reply.Jobs = append(reply.Jobs, s)
	}
	return reply, moved, nil
}

// Logs collects the pages for in-process callers. The HTTP route reads one
// page at a time.
func (q *Queue) Logs(ctx context.Context, id string, after int64) ([]contract.Log, error) {
	out := []contract.Log{}
	for {
		page, err := q.LogPage(ctx, id, after, contract.LogPageRows)
		if err != nil {
			return nil, err
		}
		out = append(out, page.Chunks...)
		if page.Next == 0 {
			return out, nil
		}
		after = page.Next
	}
}

var stopLogRead = errors.New("end of log read")

// LogPage reads at most one page of visible log rows. One oversized chunk
// is returned by itself so the sequence cursor can always make progress.
func (q *Queue) LogPage(ctx context.Context, id string, after int64, rows int) (contract.LogPage, error) {
	page := contract.LogPage{Chunks: []contract.Log{}}
	// Reserve space for the response envelope and newline.
	size := 64
	err := q.scanLog(ctx, id, after, func(l contract.Log) error {
		if len(page.Chunks) == max(1, min(rows, contract.LogPageRows)) {
			page.Next = page.Chunks[len(page.Chunks)-1].Seq
			return stopLogRead
		}
		encoded, err := json.Marshal(l)
		if err != nil {
			return err
		}
		if len(page.Chunks) > 0 && size+len(encoded)+1 > contract.LogPageBytes {
			page.Next = page.Chunks[len(page.Chunks)-1].Seq
			return stopLogRead
		}
		size += len(encoded) + 1
		page.Chunks = append(page.Chunks, l)
		return nil
	})
	return page, err
}

func (q *Queue) scanLog(ctx context.Context, id string, after int64, visit func(contract.Log) error) error {
	q.mu.RLock()
	j, err := q.find(id)
	q.mu.RUnlock()
	if err != nil || j.Spec.Logs == "none" {
		return err
	}
	err = q.read(func(tx *store.Tx) error {
		fates := map[int]int{}
		return tx.Scan(store.Logs, "job = ? AND n > ? ORDER BY n", []any{j.ID, after}, func(n string, data []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var row store.LogRow
			if err := unmarshal(data, &row); err != nil {
				return err
			}
			if row.Tail {
				fate, checked := fates[row.Attempt]
				if !checked {
					var err error
					fate, err = logTailFate(tx, j.ID, row.Attempt)
					if err != nil {
						return err
					}
					fates[row.Attempt] = fate
				}
				switch fate {
				case tailPending:
					return stopLogRead // never advance past text still awaiting an outcome
				case tailVoid:
					return nil
				}
			}
			return visit(contract.Log{Seq: atoi64(n), Attempt: row.Attempt, Text: row.Contents()})
		})
	})
	if errors.Is(err, stopLogRead) {
		return nil
	}
	return err
}

const (
	tailPending = iota
	tailShown
	tailVoid
)

func (q *Queue) jobAttempts(id string, visit func(*store.Attempt) error) error {
	return q.read(func(tx *store.Tx) error { return tx.Attempts("job = ?", []any{id}, visit) })
}

// logTailFate uses the same snapshot as the log row, so the decision cannot
// predate the append or race the job advancing to another attempt.
func logTailFate(tx *store.Tx, id string, attempt int) (int, error) {
	var a store.Attempt
	found, err := tx.Get(store.Attempts, store.AttemptID(contract.AttemptRef{Job: id, Attempt: attempt}), &a)
	if err != nil || !found || a.EndedAt == nil {
		return tailPending, err
	}
	if a.Outcome != contract.OutcomeHostFault && a.Outcome != contract.OutcomePlanned &&
		(a.Cause == nil || a.Cause.Code != contract.CauseMemoryOverExpected) {
		return tailShown, nil
	}
	j, err := tx.Job(id)
	if err == nil && j != nil && j.State.Terminal() && j.Attempt == attempt {
		return tailShown, nil // nothing prints it again
	}
	return tailVoid, err
}

// Ledger pages a job's retained evidence up to highWater; a negative
// highWater (the route's default, as in r6.77) pages up to the newest entry.
// The ledger is complete when its first entry is the job's creation: a job
// imported at cutover starts its v7 ledger later, without r6.77's entries.
func (q *Queue) Ledger(ctx context.Context, id string, after, highWater, limit int) (contract.LedgerPage, error) {
	q.mu.Lock()
	j, err := q.find(id)
	var queued time.Time
	if err == nil {
		id, queued = j.ID, j.Queued
	}
	q.mu.Unlock()
	if err != nil {
		return contract.LedgerPage{}, err
	}
	return q.ledger(id, queued, after, highWater, limit)
}

func (q *Queue) ledger(id string, queued time.Time, after, highWater, limit int) (contract.LedgerPage, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	page := contract.LedgerPage{JobID: id, Entries: []contract.LedgerEntry{}, HighWater: max(highWater, 0), Next: after}
	if err := q.ledgerBounds(&page, queued, highWater < 0); err != nil {
		return page, err
	}
	released := map[int]bool{}
	if err := q.jobAttempts(id, func(a *store.Attempt) error {
		released[a.Ref.Attempt] = !a.Live()
		return nil
	}); err != nil {
		return page, err
	}
	err := q.jobRows(store.Ledger, id, int64(after), int64(page.HighWater), limit, func(n int64, data []byte) error {
		var e contract.LedgerEntry
		if err := unmarshal(data, &e); err != nil {
			return err
		}
		e.Sequence = int(n)
		e.ExecutionID = id + "/" + strconv.Itoa(e.Attempt)
		e.Release = "pending"
		if released[e.Attempt] {
			e.Release = "confirmed"
		}
		page.Entries = append(page.Entries, e)
		page.Next = e.Sequence
		return nil
	})
	// Sequences are queue-wide row numbers, so a short page reached highWater.
	page.HasMore = len(page.Entries) == limit && page.Next < page.HighWater
	return page, err
}

func (q *Queue) ledgerBounds(page *contract.LedgerPage, queued time.Time, newest bool) error {
	first := func(data []byte) error {
		var e contract.LedgerEntry
		if err := unmarshal(data, &e); err != nil {
			return err
		}
		page.Complete = e.At.Equal(queued)
		return nil
	}
	return q.read(func(tx *store.Tx) error {
		if newest {
			if err := tx.Scan(store.Ledger, "job = ? ORDER BY n DESC LIMIT 1", []any{page.JobID}, func(n string, _ []byte) error {
				page.HighWater = int(atoi64(n))
				return nil
			}); err != nil {
				return err
			}
		}
		return tx.Scan(store.Ledger, "job = ? ORDER BY n LIMIT 1", []any{page.JobID}, func(_ string, data []byte) error { return first(data) })
	})
}

func (q *Queue) jobRows(table, id string, after, through int64, limit int, visit func(int64, []byte) error) error {
	return q.read(func(tx *store.Tx) error {
		return tx.Scan(table, "job = ? AND n > ? AND n <= ? ORDER BY n LIMIT ?", []any{id, after, through, limit}, func(n string, data []byte) error { return visit(atoi64(n), data) })
	})
}

func waitForJobs(ctx context.Context, clock contract.Clock, subscribe func(context.Context, uint64) (contract.EventStream, error), seq uint64, r contract.WaitRequest, reply contract.WaitReply) ([]string, error) {
	ids := make([]string, len(reply.Jobs))
	want := map[string]bool{}
	for i, job := range reply.Jobs {
		ids[i] = job.ID
		want[job.ID] = true
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	events, err := subscribe(ctx, seq)
	if err != nil {
		return nil, err
	}
	timer := clock.After(time.Duration(r.Seconds) * time.Second)
	for done := false; !done; {
		select {
		case e, ok := <-events.Events:
			if !ok {
				if err := events.Err(); err != nil {
					return nil, err
				}
				done = true // the queue closed: answer now
			} else if e.Kind == "job" && want[e.Job] && e.Revision > r.After[e.Job] {
				done = true
			}
		case <-timer:
			done = true
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return ids, nil
}
