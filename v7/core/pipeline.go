package core

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func isTask(j *store.Job) bool {
	return j != nil && j.PipelineMember != nil && j.PipelineMember.Task != ""
}

func isReplica(j *store.Job) bool {
	return j != nil && j.PipelineMember != nil && j.PipelineMember.Task == ""
}

func (q *Queue) submitPipeline(ctx context.Context, spec contract.Spec, notify string, invalid error) (contract.Job, error) {
	fp := store.Fingerprint(spec)
	q.mu.Lock()
	if invalid == nil && spec.SubmissionKey != "" {
		if id, ok, err := q.replay(spec, fp); ok || err != nil {
			q.mu.Unlock()
			return q.replied(id, err)
		}
	}
	epoch := q.epoch
	q.mu.Unlock()

	findings := []error{invalid, normalizeClass(&spec)}
	p := spec.Pipeline
	if spec.SubmissionKey == "" {
		findings = append(findings, pipelineField("submission_key", "a pipeline needs a stable submission key"))
	}
	if spec.AllowedMachines != nil {
		findings = append(findings, pipelineField("allowed_machines", "declare host placement on each stage job"))
	}
	if len(spec.ExcludedMachines) > 0 {
		findings = append(findings, pipelineField("excluded_machines", "declare host exclusions on each stage job"))
	}
	findings = append(findings, pipelineStartLimits(spec, "pipeline"))
	if spec.FanOut != nil || spec.After != nil || len(spec.Run.Command) > 0 || spec.Execution != nil ||
		spec.Extension != "" || spec.ExtensionDigest != "" || len(spec.Files) > 0 || len(spec.Inputs) > 0 ||
		len(spec.Outputs) > 0 || len(spec.SharedInputs) > 0 || len(spec.ModelSnapshots) > 0 || spec.Resumable {
		findings = append(findings, pipelineField("pipeline", "declare execution, custody and file bindings on stages and tasks"))
	}
	if len(p.Stages) == 0 || len(p.Tasks) == 0 || len(p.Tasks) > 256 || len(p.Stages) > 256/max(1, len(p.Tasks)) {
		return contract.Job{}, contract.ValidationErrors(append(findings, pipelineField("pipeline", "declare 1 to 256 total task-stage executions"))...)
	}

	frozen := &contract.PipelineSpec{Stages: slices.Clone(p.Stages)}
	stageIndex := map[string]int{}
	files := contract.FileManifest{}
	for i, stage := range p.Stages {
		field := fmt.Sprintf("pipeline.stages[%d]", i)
		if _, exists := stageIndex[stage.Name]; exists || !piecePattern.MatchString(stage.Name) {
			findings = append(findings, pipelineField(field+".name", "stage names must be unique lowercase names"))
		}
		stageIndex[stage.Name] = i
		if stage.QueueLimit < 0 || i == 0 && stage.QueueLimit != 0 {
			findings = append(findings, pipelineField(field+".queue_limit", "set a positive queue limit on a downstream stage"))
		}
		s := stage.Job
		s.Project, s.Priority, s.Class = spec.Project, spec.Priority, spec.Class
		foldErr := s.FoldAdvanced(nil)
		findings = append(findings, pipelineStartLimits(s, field+".job"))
		if s.Pipeline != nil || s.FanOut != nil || s.After != nil || s.Resumable || s.CheckpointPolicy != "" ||
			len(s.Inputs) != 0 || s.SubmissionKey != "" || s.Supersedes != "" || s.Extension != "" || s.ExtensionDigest != "" {
			findings = append(findings, pipelineField(field+".job", "use a frozen native job recipe with immutable files; stage edges and task inputs belong to the pipeline"))
			continue
		}
		s.Name = spec.Name + "/" + stage.Name
		s.AuthoringOrigin = "pipeline_replica"
		s.Preemptible = true // task commits are the stage checkpoint
		s.Needs.Memory = cmp.Or(s.Needs.Memory, "auto")
		s.Workload = &contract.Workload{InputShape: fmt.Sprintf("pipeline-v%d-items-%d-units-%d", stage.Batch.Protocol, stage.Batch.MaxItems, stage.Batch.MaxUnits), Units: 1}
		s, err := prepare(s)
		findings = append(findings, foldErr, err)
		if stage.Batch.Protocol != contract.PipelineProtocol || stage.Batch.MaxItems < 1 || stage.Batch.MaxItems > 256 || stage.Batch.MaxUnits < 0 {
			findings = append(findings, pipelineField(field+".batch", "protocol 1 takes 1 to 256 items and a nonnegative units limit"))
		}
		if stage.IdleTimeout != "" {
			if d, err := time.ParseDuration(stage.IdleTimeout); err != nil || d < 0 {
				findings = append(findings, pipelineField(field+".idle_timeout", "idle_timeout must be a nonnegative duration"))
			}
		}
		if i == 0 && len(stage.From) != 0 || i > 0 && len(stage.From) == 0 {
			findings = append(findings, pipelineField(field+".from", "each stage after the first maps accepted outputs from the preceding stage"))
		}
		for dest, output := range stage.From {
			if i == 0 || !pipelineInputName(dest) || !pipelineInputName(output) || p.Stages[i-1].Job.Outputs[output] == "" {
				findings = append(findings, pipelineField(field+".from", fmt.Sprintf("invalid binding %q from output %q", dest, output)))
			}
		}
		for name, ref := range stored(s) {
			files["stages/"+stage.Name+"/"+name] = ref
		}
		variants, variantsErr := q.cfg.Variants(s, nil)
		findings = append(findings, variantsErr)
		if variantsErr == nil && err == nil && foldErr == nil {
			q.mu.Lock()
			findings = append(findings, q.checkFeasible(s, variants))
			q.mu.Unlock()
		}
		if q.cfg.CheckInputs != nil {
			findings = append(findings, q.cfg.CheckInputs(ctx, s)...)
		}
		frozen.Stages[i].Job = s
	}
	parent := &store.Job{ID: newID(), Spec: spec, Fingerprint: fp, Notify: notify, PipelineTasks: map[string]map[string]string{}}
	parent.Spec.Pipeline = frozen
	jobs := []*store.Job{parent}
	for _, task := range p.Tasks {
		if !piecePattern.MatchString(task.Key) || parent.PipelineTasks[task.Key] != nil {
			findings = append(findings, pipelineField("pipeline.tasks.key", "task keys must be unique lowercase names"))
			continue
		}
		routes := make([]*store.Job, len(frozen.Stages))
		parent.PipelineTasks[task.Key] = map[string]string{}
		taskID := newID()
		for i, stage := range frozen.Stages {
			id := taskID
			if i > 0 {
				id = newID()
			}
			job := &store.Job{
				ID: id, Parent: parent.ID, Piece: task.Key + "/" + stage.Name,
				PipelineMember: &contract.PipelineMember{Pipeline: parent.ID, Stage: stage.Name, Index: i, Task: task.Key, TaskID: taskID, Recipe: store.Fingerprint(stage.Job)},
				PipelineUnits:  cmp.Or(task.Units[stage.Name], 1),
				Spec: contract.Spec{Name: stage.Job.Name, Project: spec.Project, Priority: spec.Priority, Class: spec.Class,
					Deadline: task.Deadline, WorkerData: stage.Job.WorkerData, Outputs: stage.Job.Outputs, Files: contract.FileManifest{}},
			}
			if i > 0 {
				job.Spec.After = &contract.PieceDependency{Job: routes[i-1].ID, Outputs: stage.From}
			}
			routes[i] = job
			parent.PipelineTasks[task.Key][stage.Name] = job.ID
			parent.Children = append(parent.Children, job.ID)
			jobs = append(jobs, job)
		}
		for stage, units := range task.Units {
			i, ok := stageIndex[stage]
			if !ok || units < 1 || frozen.Stages[i].Batch.MaxUnits > 0 && units > frozen.Stages[i].Batch.MaxUnits {
				findings = append(findings, pipelineField("pipeline.tasks.units", fmt.Sprintf("task %q has invalid units for stage %q", task.Key, stage)))
			}
		}
		for _, input := range task.Inputs {
			i, ok := stageIndex[input.Stage]
			if !ok || !pipelineInputName(input.Name) || frozen.Stages[i].From[input.Name] != "" {
				findings = append(findings, pipelineField("pipeline.tasks.inputs", fmt.Sprintf("task %q has an invalid binding %q for stage %q", task.Key, input.Name, input.Stage)))
				continue
			}
			job := routes[i]
			if slices.Contains(job.PipelineNames, input.Name) {
				findings = append(findings, pipelineField("pipeline.tasks.inputs", fmt.Sprintf("task %q binds input %q twice in stage %q", task.Key, input.Name, input.Stage)))
				continue
			}
			job.Spec.Files[input.Name] = input.File
			job.PipelineNames = append(job.PipelineNames, input.Name)
			files["tasks/"+task.Key+"/"+input.Stage+"/"+input.Name] = input.File
		}
	}
	filesErr := q.statAll(ctx, "pipeline.files", false, files)
	if fileStoreUnavailable(filesErr) {
		return contract.Job{}, filesErr
	}
	preflight := contract.ValidationErrors(append(findings, filesErr)...)
	if preflight != nil && notify == "" {
		return contract.Job{}, preflight
	}

	q.mu.Lock()
	if id, ok, err := q.replay(spec, fp); ok || err != nil {
		q.mu.Unlock()
		return q.replied(id, err)
	}
	if err := contract.ValidationErrors(preflight, q.checkCompletionTarget(ctx, spec.Project, notify)); err != nil {
		q.mu.Unlock()
		return contract.Job{}, err
	}
	err := q.fenced("pipeline.files", epoch, files)
	if err == nil {
		err = q.tx(func(w *txn) error {
			for _, job := range jobs {
				job.State, job.Queued, job.WaitingSince = contract.StateQueued, w.now, w.now
				w.create(job)
			}
			for _, job := range jobs[1:] {
				q.resolve(w, job.ID)
			}
			w.see = append(w.see, refs(files)...)
			w.extra = append(w.extra, func(tx *store.Tx) error {
				if err := enqueueSubmissionDeliveries(tx, parent); err != nil {
					return err
				}
				return tx.PutSubmission(&store.Submission{Project: spec.Project, Key: spec.SubmissionKey, Fingerprint: fp, Job: parent.ID})
			})
			return nil
		})
	}
	q.mu.Unlock()
	return q.replied(parent.ID, err)
}

func pipelineField(field, message string) error {
	return fieldErr("pipeline_invalid", field, message)
}

func pipelineStartLimits(s contract.Spec, field string) error {
	if s.StartBy != nil || s.StartWindow != "" || s.GiveUpAt != nil {
		return pipelineField(field, "use individual task deadlines; resident replicas do not have start or give-up windows")
	}
	return nil
}

func pipelineInputName(name string) bool {
	return cleanName(name) && !strings.ContainsAny(name, "\\\x00:*?[") && !strings.HasPrefix(name, ".")
}

type stageQueue struct {
	ready, runs, queued int
}

func (q *Queue) stageQueues() map[contract.PipelineMember]stageQueue {
	queues := map[contract.PipelineMember]stageQueue{}
	for _, j := range q.jobs {
		if j.PipelineMember == nil {
			continue
		}
		stage := *j.PipelineMember
		stage.Task, stage.TaskID = "", ""
		d := queues[stage]
		switch {
		case isTask(j) && taskReady(j):
			d.ready++
		case isReplica(j) && j.State == contract.StateQueued:
			d.queued++
		case isReplica(j):
			a := q.attempts[store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})]
			if a != nil && !a.Drain && !q.stopping(a) {
				d.runs++
			}
		}
		queues[stage] = d
	}
	return queues
}

// A downstream limit counts its ready inputs and upstream in-flight
// leases. Recovery uses the same count with the transaction's job view.
func pipelineRoom(p *store.Job, stage int, lookup func(string) *store.Job) int {
	stages := p.Spec.Pipeline.Stages
	if stage+1 == len(stages) || stages[stage+1].QueueLimit == 0 {
		return len(p.Children)
	}
	room := stages[stage+1].QueueLimit
	for _, id := range p.Children {
		if task := lookup(id); task != nil {
			index := task.PipelineMember.Index
			if index == stage && (task.State == contract.StateRunning || task.State == contract.StateStopping) ||
				index == stage+1 && taskReady(task) {
				room--
			}
		}
	}
	return max(0, room)
}

func taskReady(j *store.Job) bool {
	return j.State == contract.StateQueued && j.CancelledAt == nil &&
		(j.Spec.After == nil || j.Dependency != nil && j.Dependency.State == "ready")
}

// syncPipelineReplicas supplies the ordinary planner with one potential
// grant per ready task, bounded by the fleet's physical slots. A resident
// already starting covers a ready task. Idle cards can take remaining work.
func (q *Queue) syncPipelineReplicas() error {
	slots := 0
	for _, m := range q.machines {
		slots += max(1, len(m.rec.Inventory.Devices))
	}
	return q.tx(func(w *txn) error {
		queues := q.stageQueues()
		for stage, d := range queues {
			p := q.jobs[stage.Pipeline]
			if p == nil || p.State == contract.StatePaused {
				continue
			}
			recipe := p.Spec.Pipeline.Stages[stage.Index]
			idle, _ := time.ParseDuration(recipe.IdleTimeout)
			room := pipelineRoom(p, stage.Index, w.view)
			for i := d.queued + d.runs; i < min(d.ready, slots, room); i++ {
				j := &store.Job{ID: newID(), Spec: recipe.Job, PipelineMember: &stage, State: contract.StateQueued, Queued: w.now, WaitingSince: w.now,
					PipelineLaunch: &contract.PipelineLaunch{PipelineBatch: recipe.Batch, IdleTimeout: idle}}
				w.create(j)
			}
		}
		for _, j := range q.jobs {
			if isReplica(j) && j.State == contract.StateQueued && q.jobs[j.PipelineMember.Pipeline] == nil {
				q.finish(w, w.job(j.ID), contract.StateCancelled, "", "pipeline settled")
			}
		}
		return nil
	})
}

func recordPipelineDrain(a *store.Attempt, now time.Time) {
	if !a.Drain {
		a.Drain, a.DrainAt = true, tptr(now)
	}
}

func (q *Queue) PullPipeline(ctx context.Context, r contract.PipelinePull) (contract.PipelineLeases, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return contract.PipelineLeases{}, err
	}
	a := q.current(r.Replica, r.Machine, r.Session)
	j := q.jobs[r.Replica.Job]
	if !isReplica(j) {
		return contract.PipelineLeases{}, contract.ErrStale
	}
	if a == nil {
		return contract.PipelineLeases{}, q.publicationFence(r.Replica, r.Machine, r.Session)
	}
	member := j.PipelineMember
	p := q.jobs[member.Pipeline]
	reply := contract.PipelineLeases{Drain: a.Stop != nil || a.Drain || p == nil}
	if p == nil {
		return reply, q.tx(func(w *txn) error {
			if !a.Drain {
				recordPipelineDrain(w.attempt(store.AttemptID(a.Ref)), w.now)
			}
			return nil
		})
	}
	stage := p.Spec.Pipeline.Stages[member.Index]
	if r.Ready.Protocol != stage.Batch.Protocol || r.Ready.MaxItems < 1 {
		return reply, fieldErr("pipeline_protocol_invalid", "ready", "stage worker must advertise the configured protocol and a positive batch limit")
	}

	var candidates []*store.Job
	unfinished := false
	for _, id := range p.Children {
		t := q.jobs[id]
		if t == nil || t.PipelineMember.Index != member.Index {
			continue
		}
		unfinished = true
		ref := contract.AttemptRef{Job: id, Attempt: t.Attempt}
		if at := q.current(ref, r.Machine, r.Session); at != nil && at.Resident != nil && *at.Resident == r.Replica {
			reply.Tasks = append(reply.Tasks, pipelineLease(t, ref))
		} else if taskReady(t) && (t.Spec.Deadline == nil || q.clock.Now().Before(*t.Spec.Deadline)) {
			candidates = append(candidates, t)
		}
	}
	reply.Drain = reply.Drain || !unfinished || p.State == contract.StatePaused
	room := pipelineRoom(p, member.Index, func(id string) *store.Job { return q.jobs[id] })
	if room == 0 && len(reply.Tasks) == 0 {
		reply.Drain = true
	}
	if a.ModelReadyAt != nil && len(reply.Tasks) > 0 {
		return reply, nil // a lost response or daemon re-exec returns the same leases
	}

	slices.SortStableFunc(candidates, func(a, b *store.Job) int {
		if a.Spec.Deadline != nil && b.Spec.Deadline != nil {
			if c := a.Spec.Deadline.Compare(*b.Spec.Deadline); c != 0 {
				return c
			}
		} else if a.Spec.Deadline != nil {
			return -1
		} else if b.Spec.Deadline != nil {
			return 1
		}
		return a.WaitingSince.Compare(b.WaitingSince)
	})
	err := q.tx(func(w *txn) error {
		if a.ModelReadyAt == nil || reply.Drain && !a.Drain {
			wa := w.attempt(store.AttemptID(a.Ref))
			if wa.ModelReadyAt == nil {
				wa.ModelReadyAt = tptr(w.now)
			}
			if reply.Drain {
				recordPipelineDrain(wa, w.now)
			}
		}
		if reply.Drain || len(reply.Tasks) > 0 || len(candidates) == 0 {
			return nil
		}
		expired := map[string][]contract.AttemptRef{}
		for _, lease := range q.attempts {
			if lease.Resident != nil && lease.ExpiredAt != nil && lease.Live() && !lease.PeerOffered {
				expired[lease.Ref.Job] = append(expired[lease.Ref.Job], lease.Ref)
			}
		}
		limit, units := min(stage.Batch.MaxItems, r.Ready.MaxItems, room), 0
		if !a.PipelineDispatched {
			limit = 1
		}
		for _, t := range candidates {
			if len(reply.Tasks) == limit {
				break
			}
			if stage.Batch.MaxUnits > 0 && t.PipelineUnits > stage.Batch.MaxUnits-units {
				continue
			}
			wt := w.job(t.ID)
			for _, ref := range expired[wt.ID] {
				old := w.attempt(store.AttemptID(ref))
				q.settleExpiry(w, old)
				if old.Machine != a.Machine {
					old.PeerOffered = true
					q.markReplicaPeerOffer(w, *old.Resident)
				}
			}
			wt.Attempt = max(wt.Attempt, wt.LastGranted) + 1
			wt.State = contract.StateRunning
			ref := contract.AttemptRef{Job: t.ID, Attempt: wt.Attempt}
			w.attempts[store.AttemptID(ref)] = &store.Attempt{
				Ref: ref, Resident: &a.Ref, Machine: a.Machine, Session: a.Session, Class: a.Class, VariantKey: a.VariantKey,
				Devices: a.Devices, Target: a.Target, GrantedAt: w.now, Reported: true, WorkerBuild: a.WorkerBuild,
			}
			units += t.PipelineUnits
			reply.Tasks = append(reply.Tasks, pipelineLease(t, ref))
		}
		if len(reply.Tasks) > 0 {
			wa := w.attempt(store.AttemptID(a.Ref))
			wa.PipelineDispatched = true
			wa.PipelineLeases = slices.Clone(wa.PipelineLeases)
			for _, task := range reply.Tasks {
				wa.PipelineLeases = append(wa.PipelineLeases, task.Ref)
			}
		}
		return nil
	})
	return reply, err
}

// The exact replica report rebinds its leases. Running without a checked
// handle, or recovering without a known exit, cannot restore publication.
func (q *Queue) reconcilePipelineLeases(w *txn, replica *store.Attempt, r contract.AttemptReport) {
	if !replica.Live() || replica.Unsent {
		return
	}
	for _, ref := range replica.PipelineLeases {
		id := store.AttemptID(ref)
		lease := w.attemptOr(id)
		if lease == nil || !lease.Live() || lease.EndedAt != nil {
			continue
		}
		job := w.jobOr(ref.Job)
		if job == nil || job.Attempt != ref.Attempt {
			continue
		}
		if lease.Session != replica.Session {
			lease = w.attempt(id)
			lease.Session = replica.Session
		}
		q.tryRecover(w, lease, r)
	}
}

func (q *Queue) replicaHasActiveLease(w *txn, replica *store.Attempt) bool {
	for _, ref := range replica.PipelineLeases {
		lease := w.attemptOr(store.AttemptID(ref))
		if lease != nil && lease.Executable() {
			return true
		}
	}
	return false
}

// Like an ordinary peer start, a peer lease permits forgetting a silent
// machine only once every outstanding lease on the replica has moved.
func (q *Queue) markReplicaPeerOffer(w *txn, ref contract.AttemptRef) {
	id := store.AttemptID(ref)
	replica := w.attemptOr(id)
	if replica == nil || replica.ExpiredAt == nil || replica.PeerOffered {
		return
	}
	for _, task := range replica.PipelineLeases {
		lease := w.attemptOr(store.AttemptID(task))
		if lease != nil && lease.Live() && !lease.PeerOffered {
			return
		}
	}
	w.attempt(id).PeerOffered = true
}

func pipelineLease(t *store.Job, ref contract.AttemptRef) contract.PipelineLease {
	files := maps.Clone(t.Spec.Files)
	names := slices.Clone(t.PipelineNames)
	if d := t.Dependency; d != nil {
		maps.Copy(files, d.Files)
		names = append(names, slices.Sorted(maps.Keys(d.Files))...)
	}
	return contract.PipelineLease{Ref: ref, Key: t.PipelineMember.Task, TaskID: t.PipelineMember.TaskID,
		Inputs: files, Names: names, Units: t.PipelineUnits, Deadline: t.Spec.Deadline}
}

func (q *Queue) PipelineDeletion(ctx context.Context, r contract.PipelineDeletion) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	m := q.machines[r.Machine]
	if m == nil || m.rec.Session != r.Session || r.At.IsZero() {
		return contract.ErrStale
	}
	id := store.AttemptID(r.Ref)
	a := q.attempts[id]
	if a == nil {
		var row store.Attempt
		err := q.db.Read(func(tx *store.Tx) error {
			ok, err := tx.Get(store.Attempts, id, &row)
			if err != nil {
				return err
			}
			if !ok {
				return contract.ErrStale
			}
			return nil
		})
		if err != nil {
			return err
		}
		a = &row
	}
	if a.Machine != r.Machine || a.Resident == nil || *a.Resident != r.Replica || a.EndedAt == nil {
		return contract.ErrStale
	}
	j := q.jobs[r.Ref.Job]
	release := a.Live() && j != nil && j.CancelledAt != nil
	if a.Deletion != nil && !release {
		return nil
	}
	return q.tx(func(w *txn) error {
		lease := *a
		w.attempts[id] = &lease
		if lease.Deletion == nil {
			lease.Deletion = &contract.DeletionReceipt{Machine: r.Machine, At: r.At, Verified: true,
				Removed: []string{"task_tree", "task_staging"}, Retained: []string{"replica_tree"}}
		}
		if release {
			lease.Released = true
			q.afterRelease(w, r.Ref.Job)
		}
		return nil
	})
}

// A replica's verified deletion replaces the narrower task-directory evidence
// and covers any data the application left in shared replica directories.
func reconcilePipelineDeletions(tx *store.Tx, replica *store.Attempt) error {
	for _, ref := range replica.PipelineLeases {
		var lease store.Attempt
		ok, err := tx.Get(store.Attempts, store.AttemptID(ref), &lease)
		if err != nil {
			return err
		}
		if !ok || lease.EndedAt == nil || !lease.Released || lease.Resident == nil || *lease.Resident != replica.Ref {
			continue
		}
		lease.Deletion = &contract.DeletionReceipt{Machine: replica.Machine, At: replica.Deletion.At, Verified: true,
			Removed: []string{"replica_tree", "replica_custody_payload"}, Retained: replica.Deletion.Retained}
		if err := tx.PutAttempt(&lease); err != nil {
			return err
		}
	}
	return nil
}

func (q *Queue) endPipelineLease(w *txn, replica *store.Attempt, outcome contract.Outcome, cause *contract.Cause) {
	for _, ref := range replica.PipelineLeases {
		wa := w.attempt(store.AttemptID(ref))
		if wa == nil {
			continue
		}
		wa.Released = wa.Released || replica.Released
		switch outcome {
		case contract.OutcomePlanned, contract.OutcomeCancelled:
			q.endAttempt(w, wa, contract.OutcomePlanned, cause, nil)
		default:
			q.endAttempt(w, wa, contract.OutcomeHostFault, cause, nil)
		}
		if wa.Released {
			q.afterRelease(w, wa.Ref.Job)
		}
	}
}

func (q *Queue) failPipelineStage(w *txn, replica *store.Job) {
	m := replica.PipelineMember
	p := w.view(m.Pipeline)
	if p == nil || p.State.Terminal() {
		return
	}
	for id, other := range q.jobs {
		if id == replica.ID || !isReplica(other) || *other.PipelineMember != *m {
			continue
		}
		a := w.attemptOr(store.AttemptID(contract.AttemptRef{Job: id, Attempt: other.Attempt}))
		if a != nil && a.EndedAt == nil && !a.Drain && !q.stopping(a) {
			return // another resident can still process the stage
		}
	}
	for _, id := range p.Children {
		t := w.view(id)
		if t != nil && t.PipelineMember.Index == m.Index && t.State == contract.StateQueued {
			q.finish(w, w.job(id), contract.StateFailed, replica.Diagnostic, replica.Reason)
		}
	}
}
