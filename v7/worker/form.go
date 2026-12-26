package worker

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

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
	case l.Variant.Form.Mode == contract.FormChecked:
		mode = anygpu.Check
	case l.Variant.Form.Mode == contract.FormNoise:
		mode = anygpu.Noise
	}
	layer, err := anygpu.Install(formDir(d), l.Variant.Form.From, mode, l.Ref.Job)
	if err != nil {
		return nil, err
	}
	shareRoom(&attempt{ref: l.Ref, launch: *l, dirs: d}, 0)
	return func(env map[string]string) {
		for k, v := range layer {
			if k == "PYTHONPATH" && env[k] != "" {
				v += string(filepath.ListSeparator) + env[k]
			}
			env[k] = v
		}
	}, nil
}

// lookPeriod is how often the worker reads what a rebuilt program says of
// itself: a few small files.
const lookPeriod = time.Second

// checksItself reports a rebuilt program at its own work, which checks a few of
// its steps as it goes. A piece of a FormCheck runs to its end whatever it finds.
func checksItself(a *attempt) bool { return gpuForm(&a.launch) && a.launch.Variant.Form.Mode == "" }

// foundWrong reports that nothing the program did counts any more: a step gave
// a wrong answer, or it asked for something that GPU doesn't have.
func foundWrong(a *attempt) bool {
	if !checksItself(a) {
		return false
	}
	r, _ := anygpu.ReadReport(formDir(a.dirs)) // what is missing now may come, and it is read once more when the run has ended
	return len(r.Mismatch)+len(r.Refused) > 0
}

// shareRoom tells the program how much memory it was granted and its whole
// tree holds, so a check takes only what is left. The job can write in there, so
// nothing here may follow a link out of its folder.
func shareRoom(a *attempt, held uint64) {
	granted := a.launch.Expected["ram"]
	if limit := a.launch.MemoryLimit; limit > 0 && (granted == 0 || limit < granted) {
		granted = limit
	}
	if granted == 0 {
		return
	}
	root, err := os.OpenRoot(a.dirs.Scratch)
	if err != nil {
		return
	}
	defer root.Close()
	room, _ := filepath.Rel(a.dirs.Scratch, filepath.Join(anygpu.Reports(formDir(a.dirs)), anygpu.RoomFile))
	part := room + ".now"
	root.Remove(part) // left half written, or put there by the job
	if err = root.WriteFile(part, fmt.Appendf(nil, "%d %d", granted, held), 0o644); err == nil {
		err = root.Rename(part, room)
	}
	if err != nil {
		log.Printf("worker: %v: tell its checks how much memory is left: %v", a.ref, err)
	}
}

// tellWrong sends a wrong answer found in a run the queue has let go of, since
// a job may have gone on elsewhere from what that run saved.
func (w *worker) tellWrong(a *attempt) {
	if w.ctx.Err() != nil || !foundWrong(a) {
		return
	}
	w.mu.Lock()
	res := w.baseResult(a)
	w.mu.Unlock()
	res.Outcome = contract.OutcomePlanned
	if w.formResult(a, &res); res.Form.Mismatch == "" {
		return
	}
	go func() {
		for {
			if err := w.cfg.API.Complete(w.ctx, res); err == nil || !retryable(err) {
				return
			}
			select {
			case <-w.ctx.Done():
				return
			case <-w.clock.After(w.currentPeriod()):
			}
		}
	}()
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
	res.Form = &contract.FormReport{Random: r.Random > 0, Checked: r.Checked, Skipped: r.Skipped, Kinds: r.Kinds, NeverJudged: len(r.Never),
		Unchecked: r.Unchecked[:min(len(r.Unchecked), 20)], Blank: r.Blank[:min(len(r.Blank), 20)], Never: r.Never[:min(len(r.Never), 20)]}
	if len(r.Mismatch) > 0 {
		res.Form.Mismatch = r.Mismatch[0]
	}
	switch {
	case len(r.Mismatch) > 0 && a.launch.Variant.Form.Mode == "":
		// Also when the program was killed before it could say so.
		res.Form.Refused = "a step gave a wrong answer: " + r.Mismatch[0]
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
	res.Success, res.Outputs = false, nil
	if res.Outcome == contract.OutcomeCancelled {
		return // nothing runs again, but what it found holds for others
	}
	res.Outcome = contract.OutcomeHostFault
	res.Cause = &contract.Cause{Operation: "form", Class: "form", Code: contract.CauseFormRefused, Reason: res.Form.Refused}
}
