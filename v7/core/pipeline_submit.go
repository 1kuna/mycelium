package core

import (
	"cmp"
	"context"
	"maps"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func pipelineTask(j *store.Job) bool {
	return j != nil && j.Pipeline != nil && j.Pipeline.Task != ""
}

func pipelineResident(j *store.Job) bool {
	return j != nil && j.Pipeline != nil && j.Pipeline.Launch != nil
}

func (q *Queue) submitPipeline(ctx context.Context, a *admission) (contract.Job, error) {
	spec, notify := a.submitted, a.request.NotifyTarget
	q.mu.Lock()
	if j, err := q.replay(a); j != nil || err != nil {
		return q.readJob(j, err)
	}
	epoch := q.beginFileCheck()
	q.mu.Unlock()
	defer q.endFileCheck(epoch)

	jobs, files, findings := q.preparePipeline(ctx, a, func(int) string { return newID() })
	holder := spec
	if slices.ContainsFunc(jobs, func(j *store.Job) bool { return j.Spec.WorkerData != "" }) {
		holder.WorkerData = contract.WorkerDataEphemeral // one private stage keeps them all private
	}
	if err := q.mayKeep(holder, files); err != nil {
		return contract.Job{}, err
	}
	filesErr := q.statAll(ctx, "pipeline.files", false, files)
	if fileStoreUnavailable(filesErr) {
		return contract.Job{}, filesErr
	}
	var stages []contract.Spec
	if len(jobs) != 0 {
		for _, stage := range jobs[0].Spec.Pipeline.Stages {
			stages = append(stages, stage.Job)
		}
	}
	safe := files
	if filesErr != nil {
		safe = nil
	}
	inputErrs, err := q.checkFiles(ctx, holder, safe, stages...)
	if err != nil {
		return contract.Job{}, err
	}
	preflight := contract.ValidationErrors(append(inputErrs, findings, filesErr)...)
	if notYet(preflight) {
		return contract.Job{}, preflight
	}
	if preflight != nil && notify == "" {
		return contract.Job{}, preflight
	}

	release, err := q.holdLocal(ctx, holder, safe)
	if err != nil {
		return contract.Job{}, err
	}
	defer release()

	q.mu.Lock()
	if j, err := q.replay(a); j != nil || err != nil {
		return q.readJob(j, err)
	}
	var parent *store.Job
	err = q.tx(func(w *txn) error {
		if err := contract.ValidationErrors(preflight, q.checkCompletionTarget(spec.Project, notify)); err != nil {
			return err
		}
		if err := q.fenced("pipeline.files", epoch, files); err != nil {
			return err
		}
		parent = q.createJobs(w, jobs)
		w.name(holder, refs(files)...)
		w.extra = append(w.extra, func(tx *store.Tx) error {
			if err := enqueueSubmissionDeliveries(tx, parent); err != nil {
				return err
			}
			return tx.PutSubmission(&store.Submission{Project: spec.Project, Key: spec.SubmissionKey, Fingerprint: a.fp, Job: parent.ID})
		})
		return nil
	})
	return q.readJob(parent, err)
}

func (q *Queue) preparePipeline(ctx context.Context, a *admission, id func(int) string) ([]*store.Job, contract.FileManifest, error) {
	spec, notify := a.submitted, a.request.NotifyTarget
	frozen, stageIndex, graphErr := spec.PreparePipeline()
	findings := []error{a.foldErr, a.keyErr}
	if a.request.Replicas || a.request.QueueReplicas {
		findings = append(findings, pipelineField("pipeline", "submit a task pipeline as an ordinary keyed job"))
	}
	if graphErr != nil {
		return nil, nil, contract.ValidationErrors(append(findings, graphErr)...)
	}
	files := contract.FileManifest{}
	for i, stage := range frozen.Stages {
		s := stage.Job
		for name, ref := range stored(s) {
			files["stages/"+stage.Name+"/"+name] = ref
		}
		q.mu.Lock()
		extension, extErr := q.resolveExtension(&s)
		q.mu.Unlock()
		variants, variantsErr := q.cfg.Variants(s, extension)
		variants = contract.ResidentVariants(variants)
		findings = append(findings, extErr, variantsErr)
		if extErr == nil && variantsErr == nil {
			q.mu.Lock()
			findings = append(findings, q.checkPossible(s, variants))
			q.mu.Unlock()
		}
		frozen.Stages[i].Job = s
	}
	parent := &store.Job{ID: id(0), Spec: spec, Fingerprint: a.fp, Notify: notify, PipelineTasks: map[string]map[string]string{}}
	parent.Spec.Files = maps.Clone(files) // retain every stage artifact while its pipeline is live
	parent.Spec.Pipeline = frozen
	jobs := []*store.Job{parent}
	for _, task := range spec.Pipeline.Tasks {
		routes := make([]*store.Job, len(frozen.Stages))
		parent.PipelineTasks[task.Key] = map[string]string{}
		taskID := id(len(jobs))
		for i, stage := range frozen.Stages {
			jobID := taskID
			if i > 0 {
				jobID = id(len(jobs))
			}
			job := &store.Job{
				ID: jobID, Parent: parent.ID, Piece: task.Key + "/" + stage.Name,
				Pipeline: &store.PipelineMember{
					PipelineJob: contract.PipelineJob{Pipeline: parent.ID, Stage: stage.Name, Task: task.Key, TaskID: taskID},
					Index:       i, Units: cmp.Or(task.Units[stage.Name], 1),
				},
				Spec: contract.Spec{Name: stage.Job.Name, Project: spec.Project, Priority: spec.Priority, Class: spec.Class, JobPriority: spec.JobPriority,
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
		for _, input := range task.Inputs {
			job := routes[stageIndex[input.Stage]]
			job.Spec.Files[input.Name] = input.File
			job.Pipeline.Inputs = append(job.Pipeline.Inputs, input.Name)
			files["tasks/"+task.Key+"/"+input.Stage+"/"+input.Name] = input.File
		}
	}
	return jobs, files, contract.ValidationErrors(findings...)
}

func pipelineField(field, message string) error {
	return fieldErr("pipeline_invalid", field, message)
}
