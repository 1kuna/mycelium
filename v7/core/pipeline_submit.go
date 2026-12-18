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

func pipelineTask(j *store.Job) bool {
	return j != nil && j.Pipeline != nil && j.Pipeline.Task != ""
}

func pipelineResident(j *store.Job) bool {
	return j != nil && j.Pipeline != nil && j.Pipeline.Launch != nil
}

func (q *Queue) submitPipeline(ctx context.Context, a *admission) (contract.Job, error) {
	spec, notify := a.submitted, a.request.NotifyTarget
	q.mu.Lock()
	if j, err := q.local().replay(a); j != nil || err != nil {
		return q.local().readJob(j, err)
	}
	epoch := q.epoch
	q.mu.Unlock()

	jobs, files, findings := q.preparePipeline(ctx, a, func(int) string { return newID() })
	filesErr := q.statAll(ctx, "pipeline.files", false, files)
	if fileStoreUnavailable(filesErr) {
		return contract.Job{}, filesErr
	}
	preflight := contract.ValidationErrors(findings, filesErr)
	if preflight != nil && notify == "" {
		return contract.Job{}, preflight
	}

	q.mu.Lock()
	local := q.local()
	if j, err := local.replay(a); j != nil || err != nil {
		return local.readJob(j, err)
	}
	var parent *store.Job
	err := local.change(func(w *txn) error {
		if err := contract.ValidationErrors(preflight, local.checkCompletionTarget(spec.Project, notify)); err != nil {
			return err
		}
		if err := q.fenced("pipeline.files", epoch, files); err != nil {
			return err
		}
		parent = q.createJobs(w, jobs)
		w.see = append(w.see, refs(files)...)
		w.extra = append(w.extra, func(tx *store.Tx) error {
			if err := enqueueSubmissionDeliveries(tx, parent); err != nil {
				return err
			}
			return tx.PutSubmission(&store.Submission{Project: spec.Project, Key: spec.SubmissionKey, Fingerprint: a.fp, Job: parent.ID})
		})
		return nil
	})
	return local.readJob(parent, err)
}

func (q *Queue) preparePipeline(ctx context.Context, a *admission, id func(int) string) ([]*store.Job, contract.FileManifest, error) {
	spec, notify := a.submitted, a.request.NotifyTarget
	findings := []error{a.foldErr, a.keyErr, normalizeClass(&spec), validatePriority(contract.Spec{Preemptible: true}, cmp.Or(spec.JobPriority, "normal"))}
	p := spec.Pipeline
	if a.request.Replicas || a.request.QueueReplicas {
		findings = append(findings, pipelineField("pipeline", "submit a task pipeline as an ordinary keyed job"))
	}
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
	if spec.Deadline != nil {
		findings = append(findings, pipelineField("deadline", "declare deadlines on individual pipeline tasks"))
	}
	if spec.FanOut != nil || spec.After != nil || len(spec.Run.Command) > 0 || spec.Execution != nil ||
		spec.Extension != "" || spec.ExtensionDigest != "" || len(spec.Files) > 0 || len(spec.Inputs) > 0 ||
		len(spec.Outputs) > 0 || len(spec.SharedInputs) > 0 || len(spec.ModelSnapshots) > 0 || spec.Resumable {
		findings = append(findings, pipelineField("pipeline", "declare execution, custody and file bindings on stages and tasks"))
	}
	if len(p.Stages) == 0 || len(p.Tasks) == 0 || len(p.Tasks) > contract.WaitBatchSize || len(p.Stages) > contract.WaitBatchSize/len(p.Tasks) {
		return nil, nil, contract.ValidationErrors(append(findings, pipelineField("pipeline", "declare 1 to 256 total task-stage executions"))...)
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
		s.Project, s.Priority, s.Class, s.JobPriority = spec.Project, spec.Priority, spec.Class, spec.JobPriority
		foldErr := s.FoldAdvanced(nil)
		findings = append(findings, pipelineStartLimits(s, field+".job"))
		if s.Pipeline != nil || s.FanOut != nil || s.After != nil || s.Resumable || s.CheckpointPolicy != "" ||
			len(s.Inputs) != 0 || s.SubmissionKey != "" || s.Supersedes != "" || len(s.ExtensionCheck) != 0 || s.Deadline != nil {
			findings = append(findings, pipelineField(field+".job", "use a frozen native job recipe with immutable files; stage edges and task inputs belong to the pipeline"))
			continue
		}
		s.Name = spec.Name + "/" + stage.Name
		s.AuthoringOrigin = "pipeline_replica"
		s.Preemptible = true // task commits are the stage checkpoint
		s.WorkerData = contract.WorkerDataEphemeral
		// The stage mailbox is written by both the payload and worker.
		// Use the same-account Seatbelt path on native macOS.
		if s.Isolation == "" {
			s.Isolation = "sandboxed"
		}
		if s.Isolation != "sandboxed" {
			findings = append(findings, pipelineField(field+".job.isolation", "resident stages require the sandboxed mailbox runtime"))
		}
		s.Needs.Memory = cmp.Or(s.Needs.Memory, "auto")
		s.Workload = &contract.Workload{InputShape: fmt.Sprintf("pipeline-v%d-items-%d-units-%d", stage.Batch.Protocol, stage.Batch.MaxItems, stage.Batch.MaxUnits), Units: 1}
		s, err := prepare(s)
		findings = append(findings, foldErr, err)
		if stage.Batch.Protocol != contract.PipelineProtocol || stage.Batch.MaxItems < 1 || stage.Batch.MaxItems > contract.WaitBatchSize || stage.Batch.MaxUnits < 0 {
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
		destinations := slices.Sorted(maps.Keys(stage.From))
		for i, dest := range destinations {
			if slices.ContainsFunc(destinations[:i], func(other string) bool { return overlappingPipelinePaths(other, dest) }) {
				findings = append(findings, pipelineField(field+".from", fmt.Sprintf("overlapping input binding %q", dest)))
			}
		}
		for dest, output := range stage.From {
			if i == 0 || !pipelineInputName(dest) || !pipelineInputName(output) || p.Stages[i-1].Job.Outputs[output] == "" {
				findings = append(findings, pipelineField(field+".from", fmt.Sprintf("invalid binding %q from output %q", dest, output)))
			}
		}
		for name, ref := range stored(s) {
			files["stages/"+stage.Name+"/"+name] = ref
		}
		q.mu.Lock()
		extension, extErr := q.resolveExtension(&s)
		q.mu.Unlock()
		variants, variantsErr := q.cfg.Variants(s, extension)
		variants = residentVariants(variants)
		findings = append(findings, extErr, variantsErr)
		if extErr == nil && variantsErr == nil && err == nil && foldErr == nil {
			q.mu.Lock()
			findings = append(findings, q.checkFeasible(s, variants))
			q.mu.Unlock()
		}
		if q.cfg.CheckInputs != nil {
			findings = append(findings, q.cfg.CheckInputs(ctx, s)...)
		}
		frozen.Stages[i].Job = s
	}
	parent := &store.Job{ID: id(0), Spec: spec, Fingerprint: a.fp, Notify: notify, PipelineTasks: map[string]map[string]string{}}
	parent.Spec.Files = maps.Clone(files) // retain every stage artifact while its pipeline is live
	parent.Spec.Pipeline = frozen
	jobs := []*store.Job{parent}
	for _, task := range p.Tasks {
		if !piecePattern.MatchString(task.Key) || parent.PipelineTasks[task.Key] != nil {
			findings = append(findings, pipelineField("pipeline.tasks.key", "task keys must be unique lowercase names"))
			continue
		}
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
			if slices.ContainsFunc(job.Pipeline.Inputs, func(name string) bool { return overlappingPipelinePaths(name, input.Name) }) ||
				slices.ContainsFunc(slices.Collect(maps.Keys(frozen.Stages[i].From)), func(name string) bool { return overlappingPipelinePaths(name, input.Name) }) {
				findings = append(findings, pipelineField("pipeline.tasks.inputs", fmt.Sprintf("task %q binds input %q twice in stage %q", task.Key, input.Name, input.Stage)))
				continue
			}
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

func pipelineStartLimits(s contract.Spec, field string) error {
	if s.StartBy != nil || s.StartWindow != "" || s.GiveUpAt != nil {
		return pipelineField(field, "use individual task deadlines; resident replicas do not have start or give-up windows")
	}
	return nil
}

func overlappingPipelinePaths(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func pipelineInputName(name string) bool {
	return cleanName(name) && !strings.ContainsAny(name, "\\\x00:*?[") && !strings.HasPrefix(name, ".")
}

// Each resident owns its accelerator set. CPU-only stage variants retain
// ordinary CPU packing and any explicit authoring constraints.
func residentVariants(variants []contract.Variant) []contract.Variant {
	variants = slices.Clone(variants)
	for i := range variants {
		if variants[i].Cards > 0 {
			variants[i].Exclusive = true
		}
	}
	return variants
}
