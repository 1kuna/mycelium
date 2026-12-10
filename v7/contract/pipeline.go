package contract

import (
	"context"
	"time"
)

const PipelineProtocol = 1

// PipelineSpec is a finite, ordered sequence of stage recipes. Task keys
// are unique within the keyed submission.
type PipelineSpec struct {
	Stages []PipelineStage `json:"stages" yaml:"stages"`
	Tasks  []PipelineTask  `json:"tasks" yaml:"tasks"`
}

type PipelineStage struct {
	QueueLimit  int               `json:"queue_limit,omitempty" yaml:"queue_limit,omitempty"`
	Name        string            `json:"name" yaml:"name"`
	Job         Spec              `json:"job" yaml:"job"`
	Batch       PipelineBatch     `json:"batch" yaml:"batch"`
	From        map[string]string `json:"from,omitempty" yaml:"from,omitempty"` // local name -> previous stage output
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

type PipelineMember struct {
	Pipeline string `json:"pipeline"`
	Stage    string `json:"stage"`
	Index    int    `json:"index"`
	Task     string `json:"task,omitempty"` // empty for a resident replica
	TaskID   string `json:"task_id,omitempty"`
	Recipe   string `json:"recipe"`
}

type PipelineLaunch struct {
	PipelineBatch
	IdleTimeout time.Duration `json:"idle_timeout"`
}

type PipelinePull struct {
	Replica AttemptRef    `json:"replica"`
	Machine string        `json:"machine"`
	Session string        `json:"session"`
	Ready   PipelineReady `json:"ready"`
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

type PipelineLeases struct {
	Tasks []PipelineLease `json:"tasks,omitempty"`
	Drain bool            `json:"drain,omitempty"`
}

// PipelineControl is the worker-only extension of the regular result
// protocol. Completion and byte verification use Complete.
type PipelineControl interface {
	PullPipeline(context.Context, PipelinePull) (PipelineLeases, error)
	PipelineDeletion(context.Context, PipelineDeletion) error
}

type PipelineDeletion struct {
	Ref     AttemptRef `json:"ref"`
	Replica AttemptRef `json:"replica"`
	Machine string     `json:"machine"`
	Session string     `json:"session"`
	At      time.Time  `json:"at"`
}

type PipelineStageStatus struct {
	Pipeline  string  `json:"pipeline"`
	Stage     string  `json:"stage"`
	Blocked   int     `json:"blocked"`
	Ready     int     `json:"ready"`
	Active    int     `json:"active"`
	Accepted  int     `json:"accepted"`
	Failed    int     `json:"failed"`
	Workers   int     `json:"workers"`
	Starting  int     `json:"starting"`
	Draining  int     `json:"draining"`
	PerMinute float64 `json:"tasks_per_minute"`
}

// The native protocol exchanges these records below MYCE_SCRATCH_DIR/pipeline.
// A task path is relative to the mailbox; private transfer paths never leave
// the worker. A result certifies the application has finished using the task.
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
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	Ref        AttemptRef `json:"ref"`
	Error      string     `json:"error,omitempty"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
}

type PipelineTiming struct {
	InputReadyAt       *time.Time `json:"input_ready_at,omitempty"`
	TaskFinishedAt     *time.Time `json:"task_finished_at,omitempty"`
	TransferFinishedAt *time.Time `json:"transfer_finished_at,omitempty"`
}
