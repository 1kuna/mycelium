package core

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

func (e *executor) preparePipelineSubmission(v *paged.View, a *adminCommand, input *submissionInput, f command.Facts) error {
	if key := input.submitted.SubmissionKey; key != "" {
		_, err := store.PagedData(v, store.Submissions, store.SubmissionID(input.submitted.Project, key))
		if !errors.Is(err, paged.ErrMissing) {
			return err
		}
	}
	state, err := e.plannerAt(v, f.Term, false)
	if err != nil {
		return err
	}
	q, _, _ := e.controlPlanImage(state, f)
	if err := e.extensions.read(v, q); err != nil {
		return err
	}
	q.cfg.Variants = q.submissionCompiler(func(keys []string) error {
		return materializeStagingKeys(v, q, keys, state.staging)
	})
	jobs, _, err := q.preparePipeline(v.Context(), input.admission, func(n int) string {
		return derivedID(f.Seed, "job", uint64(n))
	})
	if input.count != 0 {
		err = contract.ValidationErrors(err, pipelineField("pipeline", "declare file bindings on stages and tasks"))
	}
	input.preflight = err
	if err != nil {
		return nil // the submission key or its cancellation may already be bound
	}
	input.spec = jobs[0].Spec
	for i, j := range jobs {
		q.initialize(&txn{now: q.clock.Now()}, j)
		ref, err := pipelineSpecRef(f.Sequence+1, uint64(i))
		if err != nil {
			return err
		}
		d, err := newPipelineDefinition(*j, ref)
		if err != nil {
			return err
		}
		a.pipelineJobs = append(a.pipelineJobs, d)
	}
	return nil
}

// A decision may admit several independently retained recipes. Ordinary
// submissions use the sequence itself and migrated sources use the high bit.
func pipelineSpecRef(sequence, ordinal uint64) (uint64, error) {
	const width = 20
	if sequence >= 1<<(62-width) || ordinal >= 1<<width {
		return 0, command.ErrLimit
	}
	return 1<<62 | sequence<<width | ordinal, nil
}

type pipelineDefinition struct {
	row                    pagedJob
	spec                   string
	files                  []string
	mappings, declarations []string
	shared                 []string
}

func newPipelineDefinition(j store.Job, ref uint64) (pipelineDefinition, error) {
	d := pipelineDefinition{
		row:          pagedJob{Job: j, SpecRef: ref},
		files:        slices.Sorted(maps.Keys(j.Spec.Files)),
		declarations: slices.Sorted(maps.Keys(j.Spec.Outputs)),
		shared:       slices.Sorted(maps.Keys(j.Spec.SharedInputs)),
	}
	if j.Spec.After != nil {
		d.mappings = slices.Sorted(maps.Keys(j.Spec.After.Outputs))
	}
	spec := j.Spec
	spec.Files = nil
	raw, err := json.Marshal(spec)
	d.spec = string(raw)
	return d, err
}

func (d pipelineDefinition) write(s *jobStep) (bool, error) {
	b, ref := s.tx.Batch(), d.row.SpecRef
	n := s.c.After.Seq
	if n == 0 {
		done, err := b.Compose(s.c, paged.Key{Space: paged.JobSpec, Owner: ref}, paged.Part{Text: d.spec})
		if done {
			s.c.After.Seq++
		}
		return false, err
	}
	s.c.After.Seq++
	n--
	spec := d.row.Spec
	if n < uint64(len(d.files)) {
		name := d.files[n]
		file := store.ManifestFile{Name: name, Ref: spec.Files[name]}
		key := paged.Key{Space: paged.Manifest, Owner: ref, Ordinal: n + 1}
		if err := putJSON(b, key, file); err != nil {
			return false, err
		}
		if err := store.ExtendLaunchRange(b, key, file, 0); err != nil {
			return false, err
		}
		return false, s.see(file.Ref)
	}
	n -= uint64(len(d.files))
	if n < uint64(len(d.declarations)) {
		name := d.declarations[n]
		key := store.DeclarationKey(ref, name)
		key.Ordinal = n + 1
		return false, b.Put(key, 0, int64(len(name)), strings.NewReader(name))
	}
	n -= uint64(len(d.declarations))
	if n < uint64(len(d.mappings)) {
		name := d.mappings[n]
		return false, store.PutMapping(b, ref, n+1, name, spec.After.Outputs[name])
	}
	n -= uint64(len(d.mappings))
	if n < uint64(len(d.shared)) {
		name := d.shared[n]
		shared := spec.SharedInputs[name]
		if shared.NAS != "" || shared.SHA256 == "" {
			return false, nil
		}
		file := store.ManifestFile{Name: name, Ref: contract.FileRef{SHA256: shared.SHA256, SizeBytes: shared.SizeBytes}}
		key := paged.Key{Space: paged.Manifest, Owner: ref, Seq: 257, Ordinal: n + 1}
		if err := putJSON(b, key, file); err != nil {
			return false, err
		}
		return false, s.see(file.Ref)
	}
	return true, nil
}

func (s *jobStep) insertPipelineJob(j pagedJob, note string) error {
	var attempt *store.Attempt
	if s.grant.Ref.Job != "" {
		attempt = &s.grant.Attempt
		// Placement can grant a resident in its creation decision. Keep
		// the queued prefix so expiry can prove the full attempt history.
		entry := contract.LedgerEntry{At: j.Queued, Kind: "state", State: string(contract.StateQueued)}
		if err := s.tx.Ledger((*store.PagedJob)(&j), entry, 0); err != nil {
			return err
		}
	}
	if err := s.insertRow(j, note, attempt); err != nil {
		return err
	}
	key, err := store.PagedData(s.v, store.Jobs, j.ID)
	if err != nil {
		return err
	}
	return store.PutLinks(s.tx.Batch(), store.RowNumber(key), store.References((*store.PagedJob)(&j), j.Spec.Supersedes))
}

func (p *planExecution) prepareResidents(v *paged.View, q *Queue, f command.Facts, staging stagingPages) (*txn, error) {
	for _, row := range p.rows {
		if row.Spec.Pipeline == nil {
			continue
		}
		for _, stage := range row.Spec.Pipeline.Stages {
			digest := stage.Job.ExtensionDigest
			if digest == "" || q.exts[digest].Digest != "" {
				continue
			}
			ext, err := demandExtension(v, digest)
			if err != nil {
				return nil, err
			}
			q.exts[digest] = *ext
		}
	}
	n := uint64(0)
	w, err := q.stage(func(w *txn) error {
		w.custody = &custodyEffects{seed: f.Seed}
		return q.stagePipelineResidents(w, func() string {
			n++
			return derivedID(f.Seed, "resident", n)
		})
	})
	if err != nil || w == nil {
		return w, err
	}
	p.residents = map[string]pipelineDefinition{}
	for i, id := range w.order {
		if w.before[id].State != "" {
			continue
		}
		ref, err := pipelineSpecRef(f.Sequence+1, uint64(i))
		if err != nil {
			return nil, err
		}
		d, err := newPipelineDefinition(*w.jobs[id], ref)
		if err != nil {
			return nil, err
		}
		d.row.ProjectRef = p.rows[d.row.Pipeline.Pipeline].ProjectRef
		p.residents[id] = d
	}
	w.install()
	variants := make(map[string][]contract.Variant, len(p.residents))
	for id := range p.residents {
		variants[id] = q.variants[id]
	}
	return w, materializeStagingKeys(v, q, stagingKeys(variants), staging)
}

func (p *planExecution) mergeResidents(w *txn) {
	if w == nil {
		return
	}
	if p.write == nil {
		p.write = w
		return
	}
	plan := p.write
	for id, job := range w.jobs {
		if plan.jobs[id] == nil {
			plan.jobs[id], plan.notes[id] = job, w.notes[id]
		}
		plan.before[id] = w.before[id]
	}
	for id, attempt := range w.attempts {
		if plan.attempts[id] == nil {
			plan.attempts[id] = attempt
		}
	}
	for id, use := range w.usage {
		if _, changed := plan.usage[id]; !changed {
			plan.usage[id] = use
		}
	}
	for id, machine := range w.machines {
		if plan.machines[id] == nil {
			plan.machines[id] = machine
		}
	}
	plan.obs = append(w.obs, plan.obs...)
	plan.see = append(w.see, plan.see...)
	plan.custody.Logs = append(w.custody.Logs, plan.custody.Logs...)
	plan.custody.Misses = append(w.custody.Misses, plan.custody.Misses...)
}

func (e *executor) preparePipelineControl(v *paged.View, a *adminCommand, f command.Facts) error {
	q, p, _, err := e.planImage(v, f)
	if err != nil {
		return err
	}
	var progress custodyProgress
	s := custodyStep{custodyProgress: &progress, jobStep: &jobStep{
		jobProgress: &progress.Graph, req: a, f: f, now: q.clock.Now(),
	}}
	var w *txn
	d := decision{queueView: queueView{Queue: q}, change: func(fn func(*txn) error) error {
		w, err = s.stage(q, func(tx *txn) error {
			tx.custody = &custodyEffects{seed: f.Seed, returned: true}
			return fn(tx)
		})
		return err
	}}
	var result any
	switch r := a.value.(type) {
	case contract.PipelinePull:
		result, err = d.pullPipeline(v.Context(), r)
		if errors.Is(err, contract.ErrStale) && w != nil {
			result, err = "stale", nil
		}
	case contract.PipelineSettlement:
		s.ref = r.Ref
		if r.DeletedAt.IsZero() {
			return pipelineField("deleted_at", "verify removal of the scoped task tree before settling")
		}
		if q.jobs[r.Ref.Job] == nil {
			j, err := loadControl(v, r.Ref.Job)
			if errors.Is(err, paged.ErrMissing) {
				return contract.ErrStale
			}
			if err != nil {
				return err
			}
			// Terminal items leave the live projection. Keep their durable
			// row alongside the job for a late scoped deletion receipt.
			p.rows[j.ID] = j
			q.jobs[j.ID] = &j.Job
		}
		err = d.checkPipelineSettlement(r)
		if err == errPipelineSettled {
			err = nil
			break
		}
		if errors.Is(err, contract.ErrStale) && w != nil {
			result, err = "stale", nil
			break
		}
		if err != nil {
			return err
		}
		if pipelinePublishes(q.jobs[r.Ref.Job], r, q.clock.Now()) {
			if len(r.Outputs) != 0 && f.Generation == 0 {
				return apiErr(503, contract.CodeCustodyPending, "retry task settlement after control changed")
			}
			for _, ref := range r.Outputs {
				if err := requireUnexpiredFile(v, ref.SHA256); err != nil {
					return err
				}
				token, err := reuseGeneration(v, ref.SHA256)
				if err != nil {
					return err
				}
				if token > f.Generation {
					return reupload("outputs")
				}
			}
			a.pipelineOutputs = r.Outputs
			a.outputs = slices.Sorted(maps.Keys(r.Outputs))
		}
		err = d.settlePipeline(r)
	}
	if err != nil {
		return err
	}
	a.result, err = json.Marshal(result)
	if err != nil || w == nil {
		return err
	}
	rows := make(map[string]pagedJob, len(w.jobs))
	for id := range w.jobs {
		rows[id] = *p.rows[id]
	}
	if err := s.changes(w, rows, p.grants); err != nil {
		return err
	}
	a.pipelineEdits = s.output.Bytes()
	a.pipelineCascade = len(s.pending) != 0
	return nil
}

func (a *adminCommand) applyPipeline(v *paged.View, t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	// The ordinary custody writer persists outputs and resolves consumer
	// edges in the same private generation as the accepted task receipt.
	if c.Phase != 1 {
		return a.custody(v, t, c, f)
	}
	raw := a.pipelineEdits
	if len(raw) == 0 {
		return true, nil
	}
	offset := int(c.Ordinal) * paged.PageSize
	if offset < len(raw) {
		c.Ordinal++
		part := raw[offset:min(offset+paged.PageSize, len(raw))]
		return false, t.Batch().Put(custodyPage(custodyOutput, c.Ordinal), 0, int64(len(part)), bytes.NewReader(part))
	}
	state := custodyProgress{Outputs: c.Ordinal, Page: 1}
	if len(a.pipelineOutputs) > 0 {
		state.Output = 1
	}
	c.Ordinal, c.Phase = 0, custodyIndex
	state.Graph.Phase = jobAttempts
	if a.pipelineCascade {
		state.Graph.Phase = jobIndex
	}
	return false, c.SaveProgram(state)
}

// A worker decision loads only the grants it owns. Resolve terminal
// resident faults against the stage's other grants and item rows before
// publishing the same decision.
func (s *jobStep) failResidentItems(task jobTask, resident *pagedJob) error {
	parent, err := loadControl(s.v, resident.Pipeline.Pipeline)
	if errors.Is(err, paged.ErrMissing) || err == nil && parent.State.Terminal() {
		return nil
	}
	if err != nil {
		return err
	}
	if task.Offset == 0 {
		state := s.req.control
		if state == nil {
			return shared.ErrUnavailable // retry after the returned planner has reopened
		}
		for _, entry := range state.byID {
			j := &entry.job.Job
			if j.ID == resident.ID || !pipelineResident(j) || residentStageKey(j) != residentStageKey(&resident.Job) || j.Attempt == 0 {
				continue
			}
			ref := contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}
			a, ok, err := readAttemptControl(s.v, ref)
			if err != nil {
				return err
			}
			if ok && pipelineServing(&a.Attempt) {
				return nil
			}
		}
	}
	if task.Offset == uint64(len(parent.Children)) {
		return nil
	}
	id := parent.Children[task.Offset]
	task.Offset++
	if err := s.push(task); err != nil {
		return err
	}
	return s.push(jobTask{ID: id, Op: failResidentItem, Resident: resident.ID})
}

func (s *jobStep) failResidentItem(task jobTask, row *pagedJob, before jobVersion) error {
	if row.State.Terminal() || row.CancelledAt != nil {
		return nil
	}
	resident, err := loadControl(s.v, task.Resident)
	if err != nil {
		return err
	}
	if row.Pipeline.Index != resident.Pipeline.Index {
		return nil
	}
	q := s.local(&row.Job)
	w, err := s.stage(q, func(w *txn) error {
		q.finish(w, w.job(row.ID), contract.StateFailed, resident.Diagnostic, resident.Reason)
		return nil
	})
	if err != nil {
		return err
	}
	row.Job = *w.jobs[row.ID]
	return s.save(*row, before, w.notes[row.ID])
}

func (s *jobStep) ackPipelineDeletion(task jobTask, parent *pagedJob) error {
	if task.Offset == uint64(len(parent.Children)) {
		return nil
	}
	item, err := loadControl(s.v, parent.Children[task.Offset])
	if err != nil {
		return err
	}
	task.Offset++
	if err := s.push(task); err != nil {
		return err
	}
	if !pipelineTask(&item.Job) {
		return paged.ErrCorrupt
	}
	ref := contract.AttemptRef{Job: task.Resident, Attempt: task.Attempt}
	for i, lease := range item.Pipeline.Attempts {
		if lease.Replica != ref || lease.DeletedAt != nil {
			continue
		}
		a, ok, err := readAttemptControl(s.v, ref)
		if err != nil {
			return err
		}
		if !ok || a.Live() || a.Deletion == nil || !a.Deletion.Verified {
			return paged.ErrCorrupt
		}
		for n := i; n < len(item.Pipeline.Attempts); n++ {
			l := &item.Pipeline.Attempts[n]
			if l.Replica == ref && l.DeletedAt == nil {
				l.DeletedAt = &a.Deletion.At
			}
		}
		return s.save(*item, versionOf(&item.Job), "resident tree deletion verified")
	}
	return nil
}
