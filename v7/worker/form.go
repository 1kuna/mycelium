package worker

import (
	"log"
	"path/filepath"

	"mycelium/v7/anygpu"
	"mycelium/v7/contract"
)

// The pipeline exchanges live messages in scratch/pipeline. GPU forms
// leave reports in scratch/anygpu for formResult, including after adoption.
// Keep the established paths visible to workers on either side of an upgrade.
func workerUsesScratch(l *contract.Launch) bool {
	return l.Pipeline != nil || gpuForm(l)
}

func gpuForm(l *contract.Launch) bool {
	return l.Variant.Form != nil && (l.Variant.Form.Kind == contract.FormGPU || l.Variant.Form.Kind == contract.FormCUDAOnMetal)
}

// formDir is inside the attempt's own scratch, which every sandbox lets the
// job read and write. macOS deletes a job's temporary folder with its account,
// before the worker reads what the job reported.
func formDir(d contract.AttemptDirs) string { return filepath.Join(d.Scratch, "anygpu") }

// installForm prepares what a derived form adds to the job's environment.
func installForm(l *contract.Launch, d contract.AttemptDirs) (func(env map[string]string), error) {
	if !gpuForm(l) {
		return func(map[string]string) {}, nil
	}
	// A worker updated while the job was staging starts it over. What proves
	// a form, and what its result is marked with, is what it was granted under.
	if l.FormVersion != "" && l.FormVersion != anygpu.Version() {
		return nil, &contract.CauseError{Cause: contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseImplementationChanged,
			Reason: "the worker's GPU translation changed after placement"}}
	}
	mode := anygpu.Run
	switch {
	case l.Variant.Form.Kind == contract.FormCUDAOnMetal:
	case l.Extension != nil: // its own check decides, and must see what its jobs will
	case l.Trial == contract.TrialCheck:
		mode = anygpu.Check
	case l.Trial == contract.TrialNoise:
		mode = anygpu.Noise
	}
	layer, err := anygpu.Install(formDir(d), l.Variant.Form.From, mode, l.Ref.Job)
	if err != nil {
		return nil, err
	}
	return func(env map[string]string) {
		for k, v := range layer {
			if k == "PYTHONPATH" && env[k] != "" {
				v += string(filepath.ListSeparator) + env[k]
			}
			env[k] = v
		}
	}, nil
}

// formResult adds what the translation saw to an exited attempt's result. A
// program can catch a refusal, skip the work and still exit 0, so the report
// decides, not the exit code.
func (w *worker) formResult(a *attempt, res *contract.AttemptResult) {
	if !gpuForm(&a.launch) {
		return
	}
	r, err := anygpu.ReadReport(formDir(a.dirs))
	if err != nil {
		log.Printf("worker: %v: %v", a.ref, err)
		if res.Success && len(r.Refused) == 0 {
			res.Success, res.Outputs, res.Outcome = false, nil, contract.OutcomeHostFault
			res.Cause = &contract.Cause{Operation: "form", Class: "host", Code: "io_error", Reason: "its GPU translation report could not be read"}
			return
		}
	}
	res.Form = &contract.FormReport{Random: r.Random > 0, Checked: r.Checked}
	if len(r.Mismatch) > 0 {
		res.Form.Mismatch = r.Mismatch[0]
	}
	switch {
	case len(r.Refused) > 0:
		res.Form.Refused = r.Refused[0]
	case res.Success && !r.Loaded:
		res.Form.Refused = "its GPU work does not go through PyTorch"
	default:
		return
	}
	// A queue from before rebuilt forms places a host fault again, and as
	// written, where it would fail the job for a fault of its own.
	res.Success, res.Outputs, res.Outcome = false, nil, contract.OutcomeHostFault
	res.Cause = &contract.Cause{Operation: "form", Class: "form", Code: contract.CauseFormRefused, Reason: res.Form.Refused}
	if a.launch.Variant.Form.Kind == contract.FormCUDAOnMetal {
		res.Outcome, res.Cause.Class = contract.OutcomeJobFault, "job"
	}
}
