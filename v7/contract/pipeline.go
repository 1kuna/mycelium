package contract

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

const PipelineProtocol = 1

// PipelineSpec freezes the stages and items of one keyed submission.
type PipelineSpec struct {
	Stages []PipelineStage `json:"stages" yaml:"stages"`
	Tasks  []PipelineTask  `json:"tasks" yaml:"tasks"`
}

// PreparePipeline checks the full graph and derives the resident recipes
// used for both preview and submission. Task files are bound by the queue
// only after their stage, units and paths have been validated.
func (s *Spec) PreparePipeline() (*PipelineSpec, map[string]int, error) {
	p := s.Pipeline
	findings := []error{normalizeClass(s), s.ValidateSubmissionPriority(), s.validatePipelineParent()}
	if p == nil || len(p.Stages) == 0 || len(p.Tasks) == 0 || len(p.Stages) > WaitBatchSize/len(p.Tasks) {
		return nil, nil, ValidationErrors(append(findings, pipelineField("pipeline", "declare 1 to 256 total task-stage executions"))...)
	}
	frozen := &PipelineSpec{Stages: slices.Clone(p.Stages)}
	stageIndex := map[string]int{}
	bindings := make([][]string, len(p.Stages))
	for i, stage := range p.Stages {
		field := fmt.Sprintf("pipeline.stages[%d]", i)
		if _, exists := stageIndex[stage.Name]; exists || !piecePattern.MatchString(stage.Name) {
			findings = append(findings, pipelineField(field+".name", "stage names must be unique lowercase names"))
		}
		stageIndex[stage.Name] = i
		if stage.QueueLimit < 0 || i == 0 && stage.QueueLimit != 0 {
			findings = append(findings, pipelineField(field+".queue_limit", "set a positive queue limit on a downstream stage"))
		}
		job, foldErr := stage.residentSpec(s, field+".job")
		findings = append(findings, job.pipelineStartLimits(field+".job"))
		if err := job.validateStageBindings(field + ".job"); err != nil {
			findings = append(findings, foldErr, err)
		} else {
			job, err := job.PrepareJob()
			if issue, ok := err.(*APIError); ok && issue.Field != "" {
				detail := *issue
				detail.Field = field + ".job." + issue.Field
				err = &detail
			}
			findings = append(findings, foldErr, err)
			frozen.Stages[i].Job = job
		}
		if stage.Batch.Protocol != PipelineProtocol || stage.Batch.MaxItems < 1 || stage.Batch.MaxItems > WaitBatchSize || stage.Batch.MaxUnits < 0 {
			findings = append(findings, pipelineField(field+".batch", "protocol 1 takes 1 to 256 items and a nonnegative units limit"))
		}
		if stage.IdleTimeout != "" {
			if d, err := time.ParseDuration(stage.IdleTimeout); err != nil || d < 0 {
				findings = append(findings, pipelineField(field+".idle_timeout", "idle_timeout must be a nonnegative duration"))
			}
		}
		if i == 0 && len(stage.From) != 0 || i > 0 && len(stage.From) == 0 {
			findings = append(findings, pipelineField(field+".from", "each stage after the first maps accepted outputs from the preceding stage"))
			continue
		}
		destinations := slices.Sorted(maps.Keys(stage.From))
		bindings[i] = slices.Clip(destinations)
		for n, dest := range destinations {
			if slices.ContainsFunc(destinations[:n], func(other string) bool { return overlappingPipelinePaths(other, dest) }) {
				findings = append(findings, pipelineField(field+".from", fmt.Sprintf("overlapping input binding %q", dest)))
			}
			output := stage.From[dest]
			if !PipelineInputName(dest) || !PipelineInputName(output) || p.Stages[i-1].Job.Outputs[output] == "" {
				findings = append(findings, pipelineField(field+".from", fmt.Sprintf("invalid binding %q from output %q", dest, output)))
			}
		}
	}
	seen := map[string]bool{}
	for _, task := range p.Tasks {
		if !piecePattern.MatchString(task.Key) || seen[task.Key] {
			findings = append(findings, pipelineField("pipeline.tasks.key", "task keys must be unique lowercase names"))
			continue
		}
		seen[task.Key] = true
		for _, stage := range slices.Sorted(maps.Keys(task.Units)) {
			i, ok := stageIndex[stage]
			units := task.Units[stage]
			if !ok || units < 1 || p.Stages[i].Batch.MaxUnits > 0 && units > p.Stages[i].Batch.MaxUnits {
				findings = append(findings, pipelineField("pipeline.tasks.units", fmt.Sprintf("task %q has invalid units for stage %q", task.Key, stage)))
			}
		}
		// Append task inputs to the clipped stage bindings in a private slice.
		inputs := slices.Clone(bindings)
		for _, input := range task.Inputs {
			i, ok := stageIndex[input.Stage]
			if !ok || !PipelineInputName(input.Name) || p.Stages[i].From[input.Name] != "" {
				findings = append(findings, pipelineField("pipeline.tasks.inputs", fmt.Sprintf("task %q has an invalid binding %q for stage %q", task.Key, input.Name, input.Stage)))
				continue
			}
			if slices.ContainsFunc(inputs[i], func(name string) bool { return overlappingPipelinePaths(name, input.Name) }) {
				findings = append(findings, pipelineField("pipeline.tasks.inputs", fmt.Sprintf("task %q binds input %q twice in stage %q", task.Key, input.Name, input.Stage)))
				continue
			}
			inputs[i] = append(inputs[i], input.Name)
		}
	}
	if err := ValidationErrors(findings...); err != nil {
		return nil, nil, err
	}
	return frozen, stageIndex, nil
}

func pipelineField(field, message string) error {
	return foldErr("pipeline_invalid", field, message)
}

func overlappingPipelinePaths(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func PipelineInputName(name string) bool {
	return cleanName(name) && !strings.ContainsAny(name, "\\\x00:*?[") && !strings.HasPrefix(name, ".")
}

// validatePipelineParent keeps placement and execution on the jobs that run.
func (s *Spec) validatePipelineParent() error {
	var findings []error
	if s.SubmissionKey == "" {
		findings = append(findings, pipelineField("submission_key", "a pipeline needs a stable submission key"))
	}
	if s.AllowedMachines != nil {
		findings = append(findings, pipelineField("allowed_machines", "declare host placement on each stage job"))
	}
	if len(s.ExcludedMachines) > 0 {
		findings = append(findings, pipelineField("excluded_machines", "declare host exclusions on each stage job"))
	}
	findings = append(findings, s.pipelineStartLimits("pipeline"))
	if s.Deadline != nil {
		findings = append(findings, pipelineField("deadline", "declare deadlines on individual pipeline tasks"))
	}
	if s.FanOut != nil || s.After != nil || len(s.Run.Command) > 0 || s.Execution != nil ||
		s.Extension != "" || s.ExtensionDigest != "" || len(s.Files) > 0 || len(s.Inputs) > 0 ||
		len(s.Outputs) > 0 || len(s.SharedInputs) > 0 || len(s.ModelSnapshots) > 0 || s.Resumable {
		findings = append(findings, pipelineField("pipeline", "declare execution, custody and file bindings on stages and tasks"))
	}
	return ValidationErrors(findings...)
}

func (s *Spec) pipelineStartLimits(field string) error {
	if s.StartBy != nil || s.StartWindow != "" || s.GiveUpAt != nil {
		return pipelineField(field, "use individual task deadlines; resident replicas do not have start or give-up windows")
	}
	return nil
}

func (s *Spec) validateStageBindings(field string) error {
	if s.Pipeline != nil || s.FanOut != nil || s.After != nil || s.Resumable || s.CheckpointPolicy != "" ||
		len(s.Inputs) != 0 || s.SubmissionKey != "" || s.Supersedes != "" || len(s.ExtensionCheck) != 0 || s.Deadline != nil {
		return pipelineField(field, "use a frozen native job recipe with immutable files; stage edges and task inputs belong to the pipeline")
	}
	return nil
}

type PipelineStage struct {
	Name        string            `json:"name" yaml:"name"`
	Job         Spec              `json:"job" yaml:"job"`
	Batch       PipelineBatch     `json:"batch" yaml:"batch"`
	From        map[string]string `json:"from,omitempty" yaml:"from,omitempty"`
	QueueLimit  int               `json:"queue_limit,omitempty" yaml:"queue_limit,omitempty"`
	IdleTimeout string            `json:"idle_timeout,omitempty" yaml:"idle_timeout,omitempty"`
}

// FoldAuthoredAdvanced lowers stage settings while preserving the submitted
// stage priority for keyed replays. Residents use the parent's schedule.
func (stage *PipelineStage) FoldAuthoredAdvanced() error {
	return stage.Job.foldAuthoredAdvanced()
}

// residentSpec derives the process that will actually run for a stage.
// Both advice and admission use the parent schedule and the same mailbox.
func (stage *PipelineStage) residentSpec(parent *Spec, field string) (Spec, error) {
	s := stage.Job
	s.Project, s.Priority, s.Class, s.JobPriority = parent.Project, parent.Priority, parent.Class, parent.JobPriority
	err := s.foldAdvanced(nil, false)
	if parent.Logs == "none" {
		s.Logs = "none"
	}
	s.Name = parent.Name + "/" + stage.Name
	s.AuthoringOrigin = "pipeline_replica"
	s.Preemptible = true
	s.WorkerData = WorkerDataEphemeral
	// The stage mailbox is written by both the payload and worker.
	// Use the same-account Seatbelt path on native macOS.
	s.Isolation = cmp.Or(s.Isolation, "sandboxed")
	if s.Isolation != "sandboxed" {
		err = ValidationErrors(pipelineField(field+".isolation", "resident stages require the sandboxed mailbox runtime"), err)
	}
	s.Needs.Memory = cmp.Or(s.Needs.Memory, "auto")
	s.Workload = &Workload{InputShape: fmt.Sprintf("pipeline-v%d-items-%d-units-%d", stage.Batch.Protocol, stage.Batch.MaxItems, stage.Batch.MaxUnits), Units: 1}
	return s, err
}

// ResidentVariants reserves an accelerator set for the whole stage process.
// CPU-only residents retain ordinary packing and any explicit constraints.
func ResidentVariants(variants []Variant) []Variant {
	variants = slices.Clone(variants)
	for i := range variants {
		if variants[i].Cards > 0 {
			variants[i].Exclusive = true
		}
	}
	return variants
}

type PipelineBatch struct {
	Protocol int `json:"protocol" yaml:"protocol"`
	MaxItems int `json:"max_items" yaml:"max_items"`
	MaxUnits int `json:"max_units,omitempty" yaml:"max_units,omitempty"`
}

type PipelineTask struct {
	Key      string          `json:"key" yaml:"key"`
	Inputs   []PipelineInput `json:"inputs,omitempty" yaml:"inputs,omitempty"`
	Units    map[string]int  `json:"units,omitempty" yaml:"units,omitempty"`
	Deadline *time.Time      `json:"deadline,omitempty" yaml:"deadline,omitempty"`
}

type PipelineInput struct {
	Stage string  `json:"stage" yaml:"stage"`
	Name  string  `json:"name" yaml:"name"`
	File  FileRef `json:"file" yaml:"file"`
}

type PipelineLaunch struct {
	PipelineBatch
	IdleTimeout time.Duration     `json:"idle_timeout"`
	Outputs     map[string]string `json:"outputs,omitempty"`
}

type PipelineWorker struct {
	Replica AttemptRef `json:"replica"`
	Machine string     `json:"machine"`
	Session string     `json:"session"`
}

type PipelinePull struct {
	PipelineWorker
	Ready PipelineReady `json:"ready"`
	// Observe asks for cancellation state without assigning another batch.
	Observe bool `json:"observe,omitempty"`
}

type PipelineReady struct {
	Protocol int `json:"protocol"`
	MaxItems int `json:"max_items"`
}

type PipelineLease struct {
	Ref      AttemptRef   `json:"ref"`
	Key      string       `json:"key"`
	TaskID   string       `json:"task_id"`
	Inputs   FileManifest `json:"inputs,omitempty"`
	Names    []string     `json:"names,omitempty"`
	Units    int          `json:"units"`
	Deadline *time.Time   `json:"deadline,omitempty"`
}

// InputBytes counts each target path because item files are private copies.
func (l PipelineLease) InputBytes() uint64 {
	var size uint64
	for _, input := range l.Inputs {
		size = AddBytes(size, uint64(input.SizeBytes))
	}
	return size
}

type PipelineLeases struct {
	Tasks  []PipelineLease `json:"tasks,omitempty"`
	Cancel []AttemptRef    `json:"cancel,omitempty"`
	Drain  bool            `json:"drain,omitempty"`
}

// PipelineSettlement carries a scoped deletion receipt, independently of
// the loaded process's release. Abandoned work can be leased again.
type PipelineSettlement struct {
	PipelineWorker
	Ref       AttemptRef     `json:"ref"`
	Outputs   FileManifest   `json:"outputs,omitempty"`
	Error     string         `json:"error,omitempty"`
	Abandoned bool           `json:"abandoned,omitempty"`
	Custody   bool           `json:"custody,omitempty"` // take custody before the separate scoped deletion receipt
	DeletedAt time.Time      `json:"deleted_at"`
	Timing    PipelineTiming `json:"timing,omitzero"`
}

type PipelineTiming struct {
	InputReadyAt *time.Time `json:"input_ready_at,omitempty"`
	StartedAt    *time.Time `json:"started_at,omitempty"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
}

type PipelineRequest struct {
	Tasks []PipelineRequestTask `json:"tasks"`
}

type PipelineRequestTask struct {
	Ref      AttemptRef `json:"ref"`
	Key      string     `json:"key"`
	TaskID   string     `json:"task_id"`
	Dir      string     `json:"dir"`
	Scratch  string     `json:"scratch"`
	Tmp      string     `json:"tmp"`
	Names    []string   `json:"inputs"`
	Units    int        `json:"units"`
	Deadline *time.Time `json:"deadline,omitempty"`
}

type PipelineTaskResult struct {
	Ref        AttemptRef `json:"ref"`
	Reset      bool       `json:"reset"`
	Error      string     `json:"error,omitempty"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

type PipelineTaskAttempt struct {
	Replica   AttemptRef     `json:"replica"`
	Machine   string         `json:"machine"`
	LeasedAt  time.Time      `json:"leased_at"`
	DeletedAt *time.Time     `json:"deleted_at,omitempty"`
	Timing    PipelineTiming `json:"timing,omitzero"`
}

type PipelineJob struct {
	ReadyAt  *time.Time            `json:"ready_at,omitempty"`
	Pipeline string                `json:"pipeline"`
	Stage    string                `json:"stage"`
	Task     string                `json:"task,omitempty"`
	TaskID   string                `json:"task_id,omitempty"`
	Attempts []PipelineTaskAttempt `json:"attempts,omitempty"`
}

type PipelineStageStatus struct {
	Pipeline  string  `json:"pipeline"`
	Stage     string  `json:"stage"`
	Blocked   int     `json:"blocked"`
	Ready     int     `json:"ready"`
	Accepted  int     `json:"accepted"`
	Failed    int     `json:"failed"`
	Active    int     `json:"active"`
	Workers   int     `json:"workers"`
	Starting  int     `json:"starting"`
	Draining  int     `json:"draining"`
	PerMinute float64 `json:"tasks_per_minute"`
}

// PipelineControl handles logical leases under a resident's ordinary grant.
type PipelineControl interface {
	PullPipeline(context.Context, PipelinePull) (PipelineLeases, error)
	SettlePipeline(context.Context, PipelineSettlement) error
}
