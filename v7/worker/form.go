package worker

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"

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
	if l.Variant.Form == nil || l.Variant.Form.Kind != contract.FormCUDAOnMetal {
		return func(map[string]string) {}, nil
	}
	// A worker updated while the job was staging starts it over. What proves
	// a form, and what its result is marked with, is what it was granted under.
	if l.FormVersion != "" && l.FormVersion != anygpu.Version() {
		return nil, &contract.CauseError{Cause: contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseImplementationChanged,
			Reason: "the worker's GPU translation changed after placement"}}
	}
	layer, err := anygpu.Install(formDir(d))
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
	r, err := readFormReport(formDir(a.dirs))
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

// formReport is what the layer saw across a job's processes.
type formReport struct {
	Loaded   bool     `json:"loaded"`             // the layer ran in at least one process that used PyTorch
	Refused  []string `json:"refused,omitempty"`  // what has no equivalent on this GPU
	Mismatch []string `json:"mismatch,omitempty"` // operations that disagreed with the CPU
	Checked  int      `json:"checked,omitempty"`
	Random   int      `json:"random,omitempty"` // random draws, which differ between makers
}

// readFormReport reads reports left by an already-running older worker.
func readFormReport(dir string) (formReport, error) {
	var out formReport
	names, err := filepath.Glob(filepath.Join(dir, "reports", "*.json"))
	if err != nil {
		return out, err
	}
	for _, name := range names {
		b, err := os.ReadFile(name)
		if err != nil {
			return out, err
		}
		var r *struct {
			Refused  []string `json:"refused"`
			Checked  int      `json:"checked"`
			Random   int      `json:"random_ops"`
			Mismatch []struct{ Op, What string }
		}
		if err := json.Unmarshal(b, &r); err != nil {
			return out, fmt.Errorf("translation report: %w", err)
		}
		if r == nil {
			return out, fmt.Errorf("translation report: expected a JSON object")
		}
		out.Loaded = true
		out.Checked, out.Random = out.Checked+r.Checked, out.Random+r.Random
		for _, why := range r.Refused {
			if !slices.Contains(out.Refused, why) {
				out.Refused = append(out.Refused, why)
			}
		}
		for _, m := range r.Mismatch {
			out.Mismatch = append(out.Mismatch, m.Op+": "+m.What)
		}
	}
	return out, nil
}
