package author

import (
	"fmt"
	"path/filepath"

	"mycelium/v7/contract"
)

const pipelineInputs = "pipeline inputs need uploaded file references on tasks or stage files. Remove local inputs from the pipeline and its stage jobs"

type pipelineSpec struct {
	Stages []pipelineStage         `json:"stages" yaml:"stages"`
	Tasks  []contract.PipelineTask `json:"tasks" yaml:"tasks"`
}

type pipelineStage struct {
	QueueLimit  int                    `json:"queue_limit,omitempty" yaml:"queue_limit,omitempty"`
	Name        string                 `json:"name" yaml:"name"`
	Job         spec                   `json:"job" yaml:"job"`
	Batch       contract.PipelineBatch `json:"batch" yaml:"batch"`
	From        map[string]string      `json:"from,omitempty" yaml:"from,omitempty"`
	IdleTimeout string                 `json:"idle_timeout,omitempty" yaml:"idle_timeout,omitempty"`
}

func (p *pipelineSpec) lower(path string) (*contract.PipelineSpec, error) {
	out := &contract.PipelineSpec{Tasks: p.Tasks}
	for _, stage := range p.Stages {
		if len(stage.Job.Inputs) != 0 {
			return nil, refusal(64, pipelineInputs)
		}
		if stage.Job.JobPriority != "" {
			return nil, fmt.Errorf("pipeline stage %q: set job_priority on the pipeline", stage.Name)
		}
		if stage.Job.Pipeline != nil {
			return nil, fmt.Errorf("pipeline stage %q contains a pipeline", stage.Name)
		}
		if err := stage.Job.fold(); err != nil {
			return nil, fmt.Errorf("pipeline stage %q: %w", stage.Name, err)
		}
		if err := attachLock(&stage.Job.Environment, filepath.Dir(path)); err != nil {
			return nil, fmt.Errorf("pipeline stage %q: %w", stage.Name, err)
		}
		out.Stages = append(out.Stages, contract.PipelineStage{
			Name: stage.Name, Job: stage.Job.contract(), Batch: stage.Batch, From: stage.From, IdleTimeout: stage.IdleTimeout, QueueLimit: stage.QueueLimit,
		})
	}
	return out, nil
}
