package contract

import (
	"context"
	"time"
)

const PipelineProtocol = 1

// PipelineSpec freezes the stages and items of one keyed submission.
type PipelineSpec struct {
	Stages []PipelineStage `json:"stages" yaml:"stages"`
	Tasks  []PipelineTask  `json:"tasks" yaml:"tasks"`
}

type PipelineStage struct {
	Name        string            `json:"name" yaml:"name"`
	Job         Spec              `json:"job" yaml:"job"`
	Batch       PipelineBatch     `json:"batch" yaml:"batch"`
	From        map[string]string `json:"from,omitempty" yaml:"from,omitempty"`
	QueueLimit  int               `json:"queue_limit,omitempty" yaml:"queue_limit,omitempty"`
	IdleTimeout string            `json:"idle_timeout,omitempty" yaml:"idle_timeout,omitempty"`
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
