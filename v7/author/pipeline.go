package author

import (
	"fmt"
	"path/filepath"

	"mycelium/v7/contract"
)

const pipelineInputs = "pipeline inputs need uploaded files ({sha256, size_bytes}) on tasks or in a stage job's inputs. Remove local inputs from the pipeline and its stage jobs"

// lowerStages folds each stage job and freezes its lock.
func lowerStages(p *contract.PipelineSpec, path string) error {
	if p == nil {
		return nil
	}
	for i := range p.Stages {
		name, job := p.Stages[i].Name, &p.Stages[i].Job
		if job.Pipeline != nil {
			return fmt.Errorf("pipeline stage %q contains a pipeline", name)
		}
		if err := job.Fold(); err != nil {
			return fmt.Errorf("pipeline stage %q: %w", name, err)
		}
		if len(job.Inputs) != 0 {
			return refusal(64, pipelineInputs)
		}
		if job.JobPriority != "" {
			return fmt.Errorf("pipeline stage %q: set priority on the pipeline", name)
		}
		if err := attachLock(&job.Environment, filepath.Dir(path)); err != nil {
			return fmt.Errorf("pipeline stage %q: %w", name, err)
		}
	}
	return nil
}
