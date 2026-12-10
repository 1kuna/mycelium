package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/confine"
	"mycelium/v7/contract"
)

const pipelineDir = "scratch/pipeline"
const pipelineJournal = "pipeline-lease-"
const pipelineStage = "pipeline-stage-"

type pipelineTaskJournal struct {
	InputReadyAt *time.Time          `json:"input_ready_at,omitempty"`
	Ref          contract.AttemptRef `json:"ref"`
	Settled      bool                `json:"settled,omitempty"`
}

// supervisePipeline runs the ordinary process supervisor beside the mailbox.
// Exiting the supervisor during a worker upgrade leaves both the job and
// its mailbox intact for adoption.
func (w *worker) supervisePipeline(a *attempt) (contract.Exit, bool) {
	ctx, cancel := context.WithCancel(a.ctx)
	defer cancel()
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		if err := w.runPipeline(ctx, a); err != nil && ctx.Err() == nil {
			w.mu.Lock()
			a.pipelineFault = true
			if a.live() && a.stop == nil {
				w.stopTreeLocked(a, stopReq{save: true})
			}
			w.mu.Unlock()
			log.Printf("worker: %v: pipeline: %v", a.ref, err)
		}
	}()
	exit, ok := w.supervise(a)
	cancel()
	<-finished
	return exit, ok
}

func (w *worker) runPipeline(ctx context.Context, a *attempt) error {
	api, ok := w.cfg.API.(contract.PipelineControl)
	if !ok || w.cfg.CollectTask == nil {
		return errors.New("worker does not support pipeline leases and confined output collection")
	}
	if !w.awaitBound(ctx) {
		return ctx.Err()
	}
	root, err := os.OpenRoot(a.dirs.Root)
	if err != nil {
		return err
	}
	defer root.Close()
	if _, err := root.Lstat(pipelineDir + "/drain.json"); err == nil {
		w.stopDrainingPipeline(a)
		return nil
	}
	var ready contract.PipelineReady
	if err := w.awaitPipelineFile(ctx, a, pipelineDir+"/ready.json", &ready); err != nil {
		return err
	}
	if w.pipelineStopping(a) {
		return w.drainPipeline(a, root)
	}
	if ready.Protocol != a.launch.Pipeline.Protocol || ready.MaxItems < 1 {
		return fmt.Errorf("stage readiness requires protocol %d and positive max_items", a.launch.Pipeline.Protocol)
	}

	// An adopted application can finish the last offered batch. Its
	// request descriptor survives the worker re-exec.
	var offered contract.PipelineRequest
	err = readPipelineFile(a, pipelineDir+"/request.json", &offered)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if len(offered.Tasks) > 0 {
		if err := w.finishPipelineBatch(ctx, a, root, api, offered, false); err != nil {
			return err
		}
	}
	idleSince := w.clock.Now()
	for ctx.Err() == nil {
		if w.pipelineStopping(a) {
			return w.drainPipeline(a, root)
		}
		var batch contract.PipelineLeases
		err := w.pipelineRetry(ctx, func() error {
			var err error
			batch, err = api.PullPipeline(ctx, contract.PipelinePull{Replica: a.ref, Machine: w.cfg.Node.Host, Session: w.session, Ready: ready})
			return err
		})
		if err != nil {
			return err
		}
		if len(batch.Tasks) == 0 {
			if batch.Drain || w.clock.Now().Sub(idleSince) >= a.launch.Pipeline.IdleTimeout {
				return w.drainPipeline(a, root)
			}
			if err := w.pipelineWait(ctx); err != nil {
				return err
			}
			continue
		}
		request := contract.PipelineRequest{}
		for _, lease := range batch.Tasks {
			task, err := w.stagePipelineTask(ctx, a, root, lease)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				cause := causeOf(err, "pipeline_task_input")
				if cause.Reason == "" {
					cause.Reason = "could not stage task inputs; check the input refs and worker storage headroom"
				}
				if err := w.completePipelineTask(ctx, a, root, api, lease.Ref, nil, nil, cause, nil); err != nil {
					return err
				}
				continue
			}
			request.Tasks = append(request.Tasks, task)
		}
		if w.pipelineStopping(a) {
			return w.drainPipeline(a, root)
		}
		if len(request.Tasks) > 0 {
			if err := writePipelineFile(root, "pipeline-request", pipelineDir+"/request.json", request); err != nil {
				return err
			}
			if err := w.finishPipelineBatch(ctx, a, root, api, request, false); err != nil {
				return err
			}
		}
		idleSince = w.clock.Now()
	}
	return ctx.Err()
}

func (w *worker) stagePipelineTask(ctx context.Context, a *attempt, root *os.Root, l contract.PipelineLease) (contract.PipelineRequestTask, error) {
	name, ok := attemptName(l.Ref)
	if !ok {
		return contract.PipelineRequestTask{}, errors.New("invalid task attempt")
	}
	journal := pipelineJournal + name
	entry := contract.PipelineRequestTask{Ref: l.Ref, Key: l.Key, TaskID: l.TaskID, Dir: name, Names: l.Names, Units: l.Units,
		Scratch: name + "/scratch", Tmp: name + "/tmp", Deadline: l.Deadline}
	dest := pipelineDir + "/" + name
	if info, err := root.Lstat(dest); err == nil && info.IsDir() {
		return entry, nil // already staged for this exact lease before adoption
	}
	if err := writePipelineFile(root, journal+".tmp", journal, pipelineTaskJournal{Ref: l.Ref}); err != nil {
		return entry, err
	}
	staging := pipelineStage + name
	if err := root.RemoveAll(staging); err != nil {
		return entry, err
	}
	if err := root.Mkdir(staging, 0o700); err != nil {
		return entry, err
	}
	tmp := filepath.Join(a.dirs.Root, staging)
	var bytes uint64
	for _, f := range l.Inputs {
		bytes += uint64(f.SizeBytes)
	}
	if err := w.cfg.Sweeper.Need(ctx, tmp, bytes); err != nil {
		return entry, err
	}
	for _, dir := range []string{"inputs", "outputs", "scratch", "tmp"} {
		if err := os.Mkdir(filepath.Join(tmp, dir), 0o700); err != nil {
			return entry, err
		}
	}
	for _, input := range l.Names {
		if !filepath.IsLocal(input) {
			return entry, fs.ErrInvalid
		}
		path := filepath.Join(tmp, "inputs", input)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return entry, err
		}
		if err := w.pipelineRetry(ctx, func() error { return w.cfg.Transfer.Get(ctx, l.Inputs[input], path) }); err != nil {
			return entry, err
		}
	}
	ready := w.clock.Now()
	if err := writePipelineFile(root, journal+".tmp", journal, pipelineTaskJournal{Ref: l.Ref, InputReadyAt: &ready}); err != nil {
		return entry, err
	}
	return entry, root.Rename(staging, dest)
}

// Deliver mailbox results before publishing the replica's exit, including
// when a successor loads the exit from durable custody.
func (w *worker) publishExitedPipeline(a *attempt) {
	api, ok := w.cfg.API.(contract.PipelineControl)
	if !ok || !w.awaitBound(a.ctx) {
		return
	}
	var request contract.PipelineRequest
	err := readPipelineFile(a, pipelineDir+"/request.json", &request)
	if err == nil {
		var root *os.Root
		root, err = os.OpenRoot(a.dirs.Root)
		if err == nil {
			defer root.Close()
			err = w.finishPipelineBatch(a.ctx, a, root, api, request, true)
		}
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) && a.ctx.Err() == nil {
		log.Printf("worker: %v: pending pipeline results on exit: %v", a.ref, err)
	}
}

func (w *worker) finishPipelineBatch(ctx context.Context, a *attempt, root *os.Root, api contract.PipelineControl, r contract.PipelineRequest, exited bool) error {
	tasks := r.Tasks
	draining := false
	for len(tasks) > 0 {
		if !exited && !draining && w.pipelineStopping(a) {
			if err := w.drainPipeline(a, root); err != nil {
				return err
			}
			draining = true
		}
		pending := tasks[:0]
		for _, task := range tasks {
			name, ok := attemptName(task.Ref)
			if !ok || task.Dir != name {
				return fs.ErrInvalid
			}
			var journal pipelineTaskJournal
			err := readPipelineFile(a, pipelineJournal+name, &journal)
			if errors.Is(err, fs.ErrNotExist) {
				continue // accepted and cleaned before worker adoption
			}
			if err != nil || journal.Ref != task.Ref {
				return fmt.Errorf("invalid journal for task %s", task.Ref.Job)
			}
			if journal.Settled {
				if err := w.cleanPipelineTask(ctx, a, root, api, task.Ref); err != nil {
					return err
				}
				continue
			}
			var result contract.PipelineTaskResult
			err = readPipelineFile(a, pipelineDir+"/"+name+"/result.json", &result)
			if errors.Is(err, fs.ErrNotExist) {
				if !exited {
					pending = append(pending, task)
				}
				continue
			}
			if err != nil || result.Ref != task.Ref {
				cause := &contract.Cause{Operation: "run", Class: "job", Code: "pipeline_task_result_invalid",
					Reason: "publish a regular result.json with valid JSON and this task attempt's ref"}
				if err := w.completePipelineTask(ctx, a, root, api, task.Ref, nil, nil, cause, nil); err != nil {
					return err
				}
				continue
			}
			ended := w.clock.Now()
			if result.FinishedAt == nil {
				result.FinishedAt = &ended
			}
			timing := &contract.PipelineTiming{InputReadyAt: journal.InputReadyAt, TaskFinishedAt: result.FinishedAt}
			var cause *contract.Cause
			var outputs contract.FileManifest
			if result.Error != "" {
				cause = &contract.Cause{Operation: "run", Class: "job", Code: "pipeline_task_failed", Reason: result.Error}
			} else {
				outputs, cause = w.pipelineOutputs(ctx, a, root, name)
			}
			transferred := w.clock.Now()
			timing.TransferFinishedAt = &transferred
			if err := w.completePipelineTask(ctx, a, root, api, task.Ref, result.StartedAt, timing, cause, outputs); err != nil {
				return err
			}
		}
		tasks = pending
		if len(tasks) > 0 {
			if err := w.pipelineWait(ctx); err != nil {
				return err
			}
		}
	}
	err := root.Remove(pipelineDir + "/request.json")
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

func (w *worker) pipelineOutputs(ctx context.Context, a *attempt, root *os.Root, name string) (contract.FileManifest, *contract.Cause) {
	prefix := pipelineDir + "/" + name + "/outputs"
	paths, err := w.cfg.CollectTask(root, prefix, a.launch.Outputs)
	if err != nil {
		return nil, &contract.Cause{Operation: "outputs", Class: "job", Code: "output_contract", Reason: "write every declared output into the task output directory"}
	}
	outputs := contract.FileManifest{}
	for _, path := range paths {
		f, err := confine.Open(a.dirs.Root, prefix+"/"+path)
		if err != nil {
			return nil, &contract.Cause{Operation: "outputs", Class: "job", Code: "output_contract", Reason: "write a regular file for the declared output " + path}
		}
		var ref contract.FileRef
		err = w.pipelineRetry(ctx, func() error { var e error; ref, e = w.cfg.Transfer.Put(ctx, f); return e })
		f.Close()
		if err != nil {
			return nil, &contract.Cause{Operation: "outputs", Class: "host", Code: "output_upload", Reason: "task output transfer failed"}
		}
		outputs[path] = ref
	}
	return outputs, nil
}

func (w *worker) completePipelineTask(ctx context.Context, a *attempt, root *os.Root, api contract.PipelineControl, ref contract.AttemptRef, started *time.Time, timing *contract.PipelineTiming, cause *contract.Cause, outputs contract.FileManifest) error {
	outcome := contract.OutcomeAccepted
	if cause != nil {
		outcome = contract.OutcomeJobFault
		if cause.Class == "host" {
			outcome = contract.OutcomeHostFault
		}
	}
	r := contract.AttemptResult{Ref: ref, Machine: w.cfg.Node.Host, Session: w.session, Outcome: outcome,
		Success: cause == nil, Cause: cause, Outputs: outputs, StartedAt: started, PipelineTiming: timing, Released: true}
	if started != nil {
		r.Run = w.clock.Now().Sub(*started)
	}
	name, _ := attemptName(ref)
	err := w.pipelineRetry(ctx, func() error {
		err := w.cfg.API.Complete(ctx, r)
		var api *contract.APIError
		if r.Success && errors.As(err, &api) && api.Code == contract.CodeFileStoreBusy {
			if _, cause := w.pipelineOutputs(ctx, a, root, name); cause != nil {
				return &contract.APIError{Status: 422, Code: cause.Code, Message: cause.Reason}
			}
		}
		return err
	})
	if err != nil && !requestStale(err) {
		return err
	}
	journal := pipelineJournal + name
	if err := writePipelineFile(root, journal+".tmp", journal, pipelineTaskJournal{Ref: ref, Settled: true}); err != nil {
		return err
	}
	return w.cleanPipelineTask(ctx, a, root, api, ref)
}

func (w *worker) cleanPipelineTask(ctx context.Context, a *attempt, root *os.Root, api contract.PipelineControl, ref contract.AttemptRef) error {
	name, ok := attemptName(ref)
	if !ok {
		return fs.ErrInvalid
	}
	for _, dir := range []string{pipelineStage + name, pipelineDir + "/" + name} {
		if err := makeDirsRemovable(root, dir); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		if err := root.RemoveAll(dir); err != nil {
			return err
		}
		if _, err := root.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("task deletion unverified: %v", err)
		}
	}
	if a.rec.PrivateData {
		d := contract.PipelineDeletion{Ref: ref, Replica: a.ref, Machine: w.cfg.Node.Host, Session: w.session, At: w.clock.Now()}
		err := w.pipelineRetry(ctx, func() error { return api.PipelineDeletion(ctx, d) })
		if err != nil {
			return err
		}
	}
	err := root.Remove(pipelineJournal + name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

// On a replica exit, no task can still use its local directory. The queue
// ends any outstanding leases when it settles the resident attempt.
func (w *worker) cleanExitedPipeline(a *attempt) {
	api, ok := w.cfg.API.(contract.PipelineControl)
	if !ok {
		return
	}
	root, err := os.OpenRoot(a.dirs.Root)
	if err != nil {
		return
	}
	defer root.Close()
	entries, err := os.ReadDir(a.dirs.Root)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), pipelineJournal) || strings.HasSuffix(entry.Name(), ".tmp") {
			continue
		}
		var journal pipelineTaskJournal
		if err := readPipelineFile(a, entry.Name(), &journal); err != nil {
			log.Printf("worker: %v: cannot read pipeline cleanup journal: %v", a.ref, err)
			continue
		}
		ref := journal.Ref
		if err := w.cleanPipelineTask(w.ctx, a, root, api, ref); err != nil {
			log.Printf("worker: %v: pipeline deletion: %v", ref, err)
		}
	}
}

func (w *worker) pipelineStopping(a *attempt) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return a.stop != nil
}

func (w *worker) drainPipeline(a *attempt, root *os.Root) error {
	if err := writePipelineFile(root, "pipeline-drain", pipelineDir+"/drain.json", struct{}{}); err != nil {
		return err
	}
	w.stopDrainingPipeline(a)
	return nil
}

func (w *worker) stopDrainingPipeline(a *attempt) {
	w.mu.Lock()
	defer w.mu.Unlock()
	a.pipelineDrained = true
	if a.live() && a.stop == nil {
		w.haltLocked(a, stopReq{save: true, drain: true})
	}
}

func (w *worker) awaitPipelineFile(ctx context.Context, a *attempt, name string, out any) error {
	for {
		err := readPipelineFile(a, name, out)
		if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		if w.pipelineStopping(a) {
			root, err := os.OpenRoot(a.dirs.Root)
			if err != nil {
				return err
			}
			defer root.Close()
			return w.drainPipeline(a, root)
		}
		if err := w.pipelineWait(ctx); err != nil {
			return err
		}
	}
}

func readPipelineFile(a *attempt, name string, out any) error {
	f, err := confine.Open(a.dirs.Root, name)
	if err != nil {
		return err
	}
	defer f.Close()
	const limit = 1 << 20
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return err
	}
	if len(data) > limit {
		return errors.New("pipeline protocol record exceeds 1 MiB")
	}
	return json.Unmarshal(data, out)
}

func writePipelineFile(root *os.Root, tmp, path string, data any) error {
	b, err := json.Marshal(data)
	if err != nil {
		return err
	}
	if err := root.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return root.Rename(tmp, path)
}

func (w *worker) pipelineWait(ctx context.Context) error {
	// The local mailbox has no cross-platform watch dependency. This period
	// bounds notification latency and never waits to fill a batch.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-w.clock.After(100 * time.Millisecond):
		return nil
	}
}

func (w *worker) pipelineRetry(ctx context.Context, fn func() error) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := fn()
		if err == nil || !retryable(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-w.clock.After(w.currentPeriod()):
		}
	}
}
