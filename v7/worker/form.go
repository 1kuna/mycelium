package worker

import (
	"log"
	"path/filepath"

	"mycelium/v7/anygpu"
	"mycelium/v7/contract"
)

func gpuForm(l *contract.Launch) bool {
	return l.Variant.Form != nil && l.Variant.Form.Kind == contract.FormGPU
}

// formDir is inside the attempt's own scratch, which every sandbox lets the
// job read and write. macOS deletes a job's temporary folder with its account,
// before the worker reads what the job reported.
func formDir(d contract.AttemptDirs) string { return filepath.Join(d.Scratch, "anygpu") }

// installForm prepares what a derived form adds to the job's environment.
// version is this machine's, as its inventory says it.
func installForm(l *contract.Launch, d contract.AttemptDirs, version string) (func(env map[string]string), error) {
	if !gpuForm(l) {
		return func(map[string]string) {}, nil
	}
	// A worker or a system updated while the job was staging starts it over. What proves
	// a form, and what its result is marked with, is what it was granted under.
	if l.FormVersion != "" && l.FormVersion != version {
		return nil, &contract.CauseError{Cause: contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseImplementationChanged,
			Reason: "the machine's GPU translation or driver changed after placement"}}
	}
	mode := anygpu.Run
	switch {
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
	}
	unseen := ""
	if wd, ok := workdir(a.dirs.Work, a.launch.Workdir); ok {
		unseen = anygpu.Unseen(a.launch.Command, wd)
	}
	if unseen != "" {
		r.Unchecked = append([]string{anygpu.NotSeen(unseen)}, r.Unchecked...)
	}
	res.Form = &contract.FormReport{Random: r.Random > 0, Checked: r.Checked, Unchecked: r.Unchecked[:min(len(r.Unchecked), 20)], Blank: r.Blank[:min(len(r.Blank), 20)]}
	if len(r.Mismatch) > 0 {
		res.Form.Mismatch = r.Mismatch[0]
	}
	switch {
	case len(r.Refused) > 0:
		res.Form.Refused = r.Refused[0]
	case err != nil && len(r.Mismatch) == 0:
		// Something may be missing, and what it left behind can be the reason it
		// failed. Neither says that the form is wrong, or right.
		if res.Outcome == contract.OutcomeAccepted || res.Outcome == contract.OutcomeJobFault {
			res.Success, res.Outputs, res.Outcome = false, nil, contract.OutcomeHostFault
			res.Cause = &contract.Cause{Operation: "form", Class: "host", Code: contract.CauseFormReportCut, Reason: err.Error()}
		}
		return
	case res.Success && !r.Loaded:
		res.Form.Refused = "its GPU work does not go through PyTorch"
		if unseen != "" {
			res.Form.Refused = "it starts Python without the translation: " + unseen
		}
	default:
		return
	}
	// A queue from before rebuilt forms places a host fault again, and as
	// written, where it would fail the job for a fault of its own.
	res.Success, res.Outputs, res.Outcome = false, nil, contract.OutcomeHostFault
	res.Cause = &contract.Cause{Operation: "form", Class: "form", Code: contract.CauseFormRefused, Reason: res.Form.Refused}
}
