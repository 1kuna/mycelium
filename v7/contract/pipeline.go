package contract

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"
)

const PipelineProtocol = 1

// PipelineSpec freezes the stages and items of one keyed submission.
type PipelineSpec struct {
	Stages []PipelineStage `json:"stages" yaml:"stages"`
	Tasks  []PipelineTask  `json:"tasks" yaml:"tasks"`
}

func (p *PipelineSpec) ValidSize() bool {
	return len(p.Stages) > 0 && len(p.Tasks) > 0 && len(p.Stages) <= WaitBatchSize/len(p.Tasks)
}

// ValidatePipelineParent keeps placement and execution on the jobs that run.
func (s *Spec) ValidatePipelineParent() error {
	var findings []error
	if s.SubmissionKey == "" {
		findings = append(findings, foldErr("pipeline_invalid", "submission_key", "a pipeline needs a stable submission key"))
	}
	if s.AllowedMachines != nil {
		findings = append(findings, foldErr("pipeline_invalid", "allowed_machines", "declare host placement on each stage job"))
	}
	if len(s.ExcludedMachines) > 0 {
		findings = append(findings, foldErr("pipeline_invalid", "excluded_machines", "declare host exclusions on each stage job"))
	}
	findings = append(findings, s.PipelineStartLimits("pipeline"))
	if s.Deadline != nil {
		findings = append(findings, foldErr("pipeline_invalid", "deadline", "declare deadlines on individual pipeline tasks"))
	}
	if s.FanOut != nil || s.After != nil || len(s.Run.Command) > 0 || s.Execution != nil ||
		s.Extension != "" || s.ExtensionDigest != "" || len(s.Files) > 0 || len(s.Inputs) > 0 ||
		len(s.Outputs) > 0 || len(s.SharedInputs) > 0 || len(s.ModelSnapshots) > 0 || s.Resumable {
		findings = append(findings, foldErr("pipeline_invalid", "pipeline", "declare execution, custody and file bindings on stages and tasks"))
	}
	return ValidationErrors(findings...)
}

func (s *Spec) PipelineStartLimits(field string) error {
	if s.StartBy != nil || s.StartWindow != "" || s.GiveUpAt != nil {
		return foldErr("pipeline_invalid", field, "use individual task deadlines; resident replicas do not have start or give-up windows")
	}
	return nil
}

func (s *Spec) ValidateStageBindings(field string) error {
	if s.Pipeline != nil || s.FanOut != nil || s.After != nil || s.Resumable || s.CheckpointPolicy != "" ||
		len(s.Inputs) != 0 || s.SubmissionKey != "" || s.Supersedes != "" || len(s.ExtensionCheck) != 0 || s.Deadline != nil {
		return foldErr("pipeline_invalid", field, "use a frozen native job recipe with immutable files; stage edges and task inputs belong to the pipeline")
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

// ResidentSpec derives the process that will actually run for a stage.
// Both advice and admission use the parent schedule and the same mailbox.
func (stage *PipelineStage) ResidentSpec(parent *Spec, field string) (Spec, error) {
	s := stage.Job
	s.Project, s.Priority, s.Class, s.JobPriority = parent.Project, parent.Priority, parent.Class, parent.JobPriority
	err := s.FoldAdvanced(nil)
	s.Name = parent.Name + "/" + stage.Name
	s.AuthoringOrigin = "pipeline_replica"
	s.Preemptible = true
	s.WorkerData = WorkerDataEphemeral
	// The stage mailbox is written by both the payload and worker.
	// Use the same-account Seatbelt path on native macOS.
	s.Isolation = cmp.Or(s.Isolation, "sandboxed")
	if s.Isolation != "sandboxed" {
		err = ValidationErrors(foldErr("pipeline_invalid", field+".isolation", "resident stages require the sandboxed mailbox runtime"), err)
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
