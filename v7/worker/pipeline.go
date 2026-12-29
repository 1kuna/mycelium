package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/confine"
	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

const pipelineDir = "scratch/pipeline"
const pipelineJournal = "pipeline-item-"
const pipelineStage = "pipeline-staging-"

type pipelineItemJournal struct {
	Ref        contract.AttemptRef          `json:"ref"`
	StagedAt   *time.Time                   `json:"staged_at,omitempty"`
	Settlement *contract.PipelineSettlement `json:"settlement,omitempty"`
}

func (w *worker) supervisePipeline(a *attempt) (contract.Exit, bool) {
	ctx, cancel := context.WithCancel(a.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		err := w.runPipeline(ctx, a)
		if ctx.Err() != nil {
			return
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		if err != nil {
			log.Printf("worker: %v: resident stage: %v", a.ref, err)
			if !requestStale(err) {
				a.pipelineFault = pipelineFailure(err)
				if a.pipelineFault.Code == contract.CauseDiskHeadroom {
					a.cause = a.pipelineFault
					a.refused = diskRefusal(w.sample, err)
					w.requestSample()
				}
			}
		}
		if a.live() && a.stop == nil {
			w.haltLocked(a, stopReq{cause: contract.StopPipeline, grace: w.period})
		}
		w.poke()
	}()
	exit, ok := w.supervise(a)
	cancel()
	<-done
	return exit, ok
}

func pipelineFailure(err error) *contract.Cause {
	cause := contract.Cause{Operation: "staging", Class: "host"}
	if errors.Is(err, files.ErrNoRoom) {
		cause.Class = "storage_full"
	}
	if pressure := cause.Headroom(err); pressure != nil {
		return pressure
	}
	return &contract.Cause{Operation: "run", Class: "job", Code: "resident_protocol",
		Reason: "check the resident mailbox protocol and worker log, then resubmit"}
}

func (w *worker) pipelineWorker(a *attempt) contract.PipelineWorker {
	return contract.PipelineWorker{Replica: a.ref, Machine: w.cfg.Node.Host, Session: w.session}
}

func (w *worker) runPipeline(ctx context.Context, a *attempt) error {
	api, ok := w.cfg.API.(contract.PipelineControl)
	if !ok {
		return errors.New("worker transport lacks resident stage support")
	}
	if !w.awaitBound(ctx) {
		return ctx.Err()
	}
	root, err := os.OpenRoot(a.dirs.Root)
	if err != nil {
		return err
	}
	defer root.Close()
	var ready contract.PipelineReady
	for {
		err := readSmallJSON(a.dirs.Root, pipelineDir+"/ready.json", &ready)
		if !errors.Is(err, fs.ErrNotExist) {
			if err != nil {
				return err
			}
			break
		}
		if err := w.pipelineWait(ctx); err != nil {
			return err
		}
	}
	pull := contract.PipelinePull{PipelineWorker: w.pipelineWorker(a), Ready: ready}
	var request contract.PipelineRequest
	err = readPipelineRecord(a.dirs.Root, pipelineDir+"/request.json", &request)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if len(request.Tasks) > 0 {
		if retire, err := w.finishPipelineBatch(ctx, a, api, root, pull, request); err != nil || retire {
			return err
		}
	}

	idleSince := w.clock.Now()
	for ctx.Err() == nil && !w.pipelineStopping(a) {
		var batch contract.PipelineLeases
		err := w.pipelineRetry(ctx, func() error {
			var err error
			batch, err = api.PullPipeline(ctx, pull)
			return err
		})
		if err != nil || batch.Drain {
			return err
		}
		if len(batch.Tasks) == 0 {
			if w.clock.Now().Sub(idleSince) >= a.launch.Pipeline.IdleTimeout {
				return nil
			}
			if err := w.pipelineWait(ctx); err != nil {
				return err
			}
			continue
		}
		request := contract.PipelineRequest{}
		for _, l := range batch.Tasks {
			task, err := w.stagePipelineItem(ctx, a, root, l)
			if err != nil {
				if len(request.Tasks) == 0 || pipelineFailure(err).Code != contract.CauseDiskHeadroom {
					return fmt.Errorf("stage item %s: %w", l.Key, err)
				}
				// Space changed after the lease. Run the staged prefix.
				// The next pull replays the remaining leases after scoped
				// deletion frees the prefix, without another attempt.
				if err := root.RemoveAll(pipelineStage + task.Dir); err != nil {
					return err
				}
				break
			}
			request.Tasks = append(request.Tasks, task)
		}
		if w.pipelineStopping(a) {
			return nil
		}
		for _, ref := range batch.Cancel {
			if err := pipelineCancelItem(root, ref); err != nil {
				return err
			}
		}
		if err := pipelineWrite(root, pipelineDir+"/request.json", request); err != nil {
			return err
		}
		if retire, err := w.finishPipelineBatch(ctx, a, api, root, pull, request); err != nil || retire {
			return err
		}
		idleSince = w.clock.Now()
	}
	return ctx.Err()
}

func (w *worker) stagePipelineItem(ctx context.Context, a *attempt, root *os.Root, l contract.PipelineLease) (contract.PipelineRequestTask, error) {
	name, ok := attemptName(l.Ref)
	if !ok {
		return contract.PipelineRequestTask{}, fs.ErrInvalid
	}
	request := contract.PipelineRequestTask{Ref: l.Ref, Key: l.Key, TaskID: l.TaskID, Dir: name, Scratch: name + "/scratch",
		Tmp: name + "/tmp", Names: l.Names, Units: l.Units, Deadline: l.Deadline}
	stage, dest := pipelineStage+name, pipelineDir+"/"+name
	if info, err := root.Lstat(dest); err == nil {
		var prior pipelineItemJournal
		if err := readPipelineRecord(a.dirs.Root, pipelineJournal+name, &prior); err != nil {
			return request, err
		}
		if !info.IsDir() || prior.Ref != l.Ref || prior.StagedAt == nil || prior.Settlement != nil {
			return request, fmt.Errorf("no matching staged item for %v", l.Ref)
		}
		return request, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return request, err
	}
	journal := pipelineItemJournal{Ref: l.Ref}
	if err := pipelineWrite(root, pipelineJournal+name, journal); err != nil {
		return request, err
	}
	if err := root.RemoveAll(stage); err != nil {
		return request, err
	}
	if err := files.CheckHeadroom(ctx, w.cfg.Sweeper, a.dirs.Root, l.InputBytes()); err != nil {
		return request, err
	}
	for _, dir := range []string{"inputs", "outputs", "scratch", "tmp"} {
		if err := root.MkdirAll(stage+"/"+dir, 0o700); err != nil {
			return request, err
		}
	}
	for _, input := range l.Names {
		f, ok := l.Inputs[input]
		if !ok || !filepath.IsLocal(input) {
			return request, fs.ErrInvalid
		}
		rel := stage + "/inputs/" + input
		if err := root.MkdirAll(filepath.Dir(rel), 0o700); err != nil {
			return request, err
		}
		if err := w.pipelineRetry(ctx, func() error {
			return w.cfg.Transfer.Get(ctx, f, filepath.Join(a.dirs.Root, rel))
		}); err != nil {
			return request, err
		}
	}
	now := w.clock.Now()
	journal.StagedAt = &now
	if err := pipelineWrite(root, pipelineJournal+name, journal); err != nil {
		return request, err
	}
	return request, root.Rename(stage, dest)
}

func (w *worker) finishPipelineBatch(ctx context.Context, a *attempt, api contract.PipelineControl, root *os.Root, pull contract.PipelinePull, request contract.PipelineRequest) (bool, error) {
	pull.Observe = true
	pending := make(map[contract.AttemptRef]struct{}, len(request.Tasks))
	for _, task := range request.Tasks {
		pending[task.Ref] = struct{}{}
	}
	nextObserve := time.Time{}
	for len(pending) > 0 {
		if !w.clock.Now().Before(nextObserve) {
			out, err := api.PullPipeline(ctx, pull)
			switch {
			case err == nil:
				for _, ref := range out.Cancel {
					if _, ok := pending[ref]; ok {
						if err := pipelineCancelItem(root, ref); err != nil {
							return false, err
						}
					}
				}
				if out.Drain && !w.pipelineStopping(a) {
					return true, nil
				}
			case !retryable(err):
				return false, err
			}
			nextObserve = w.clock.Now().Add(w.currentPeriod())
		}
		for _, task := range request.Tasks {
			if _, ok := pending[task.Ref]; !ok {
				continue
			}
			finished, retire, err := w.finishPipelineItem(ctx, a, api, root, task.Ref, false, false)
			if _, refused := errors.AsType[*pipelinePreparationRefusal](err); refused {
				continue
			}
			if err != nil || retire {
				return retire, err
			}
			if finished {
				delete(pending, task.Ref)
			}
		}
		if len(pending) != 0 {
			if err := w.pipelineWait(ctx); err != nil {
				return false, err
			}
		}
	}
	err := root.Remove(pipelineDir + "/request.json")
	if errors.Is(err, fs.ErrNotExist) {
		err = nil
	}
	return false, err
}

// Before deleting the files, journal the immutable output references. A
// successor can finish the same settlement after a reply or daemon is lost.
func (w *worker) finishPipelineItem(ctx context.Context, a *attempt, api contract.PipelineControl, root *os.Root, ref contract.AttemptRef, exited, resetFailed bool) (bool, bool, error) {
	name, ok := attemptName(ref)
	if !ok {
		return false, false, fs.ErrInvalid
	}
	journalPath := pipelineJournal + name
	var journal pipelineItemJournal
	err := readPipelineRecord(a.dirs.Root, journalPath, &journal)
	if errors.Is(err, fs.ErrNotExist) {
		return true, false, nil // acknowledged and cleaned before adoption
	}
	if err != nil || journal.Ref != ref {
		return false, false, fmt.Errorf("unreadable resident item journal for %v", ref)
	}
	dir := pipelineDir + "/" + name
	if journal.Settlement == nil {
		var result contract.PipelineTaskResult
		resultErr := readSmallJSON(a.dirs.Root, dir+"/result.json", &result)
		settlement := &contract.PipelineSettlement{Ref: ref, Timing: contract.PipelineTiming{InputReadyAt: journal.StagedAt}}
		switch {
		case errors.Is(resultErr, fs.ErrNotExist):
			if !exited {
				return false, false, nil
			}
			settlement.Abandoned = true
		case resultErr != nil || result.Ref != ref || !result.Reset:
			if !exited {
				// The app hasn't proven it stopped using the item. Do
				// not clean it until the whole process tree has exited.
				return false, true, nil
			}
			settlement.Error = "publish a valid result with this reference after clearing request state"
		case resetFailed:
			settlement.Abandoned = true
		default:
			settlement.Timing.StartedAt, settlement.Timing.FinishedAt = result.StartedAt, result.FinishedAt
			if settlement.Timing.FinishedAt == nil {
				now := w.clock.Now()
				settlement.Timing.FinishedAt = &now
			}
			settlement.Error = result.Error
			if result.Error == "" {
				out, err := w.pipelineOutputs(ctx, a, dir+"/outputs")
				if err != nil {
					if ctx.Err() != nil {
						return false, false, ctx.Err()
					}
					settlement.Error = err.Error()
				} else {
					settlement.Outputs = out
				}
			}
		}
		if a.launch.Logs == "none" && settlement.Error != "" {
			settlement.Error = "the resident reported an item failure"
		}
		journal.Settlement = settlement
		// After exact exit, a missing result always means abandonment.
		// The initial lease journal already proves that on recovery, so
		// a full disk need not accept another write to free partial inputs.
		if !errors.Is(resultErr, fs.ErrNotExist) {
			if err := pipelineWrite(root, journalPath, journal); err != nil {
				return false, false, err
			}
		}
	}
	r := *journal.Settlement
	r.PipelineWorker = w.pipelineWorker(a)
	if len(r.Outputs) > 0 {
		if _, err := root.Lstat(dir); err == nil {
			err = w.pipelineRetry(ctx, func() error {
				prepare := r
				prepare.Custody = true
				err := api.SettlePipeline(ctx, prepare)
				var apiErr *contract.APIError
				if !errors.As(err, &apiErr) || (apiErr.Code != contract.CodeFileStoreBusy && apiErr.Code != contract.CodeArtifactUnknown) {
					return err
				}
				// Repair a lost upload only from the original result. If it
				// is also gone or changed, return the item for another run.
				out, err := w.pipelineOutputs(ctx, a, dir+"/outputs")
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return err
				}
				if err != nil || !maps.Equal(out, r.Outputs) {
					r.Outputs, r.Abandoned = nil, true
					return nil
				}
				return &contract.APIError{Status: 503, Code: apiErr.Code, Message: apiErr.Message}
			})
			switch {
			case err == nil, requestStale(err), legacyPipelineQueue(err):
				// An older queue needs the original receipt. A stale item
				// still needs local deletion, and its resident may be current.
			case ctx.Err() != nil, errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
				return false, false, err
			default:
				return false, false, &pipelinePreparationRefusal{cause: err}
			}
			if r.Abandoned {
				journal.Settlement.Outputs, journal.Settlement.Abandoned = nil, true
				if err := pipelineWrite(root, journalPath, journal); err != nil {
					return false, false, err
				}
			}
		} else if !errors.Is(err, fs.ErrNotExist) {
			return false, false, err
		}
		// An old worker could have already deleted the tree before
		// journaling any custody proof. Replay its original receipt.
	}
	for _, path := range []string{dir, pipelineStage + name} {
		if err := localfs.MakeDirsRemovable(root, path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return false, false, err
		}
		if err := root.RemoveAll(path); err != nil {
			return false, false, err
		}
		if _, err := root.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
			return false, false, fmt.Errorf("cannot verify scoped deletion of %s: %v", path, err)
		}
	}
	// Both the staging and published item removals must survive a
	// power loss before the queue can acknowledge scoped deletion.
	for _, parent := range []string{".", pipelineDir} {
		if err := syncPipelineDir(root, parent); err != nil {
			return false, false, err
		}
	}
	if a.launch.Logs == "none" && r.Error != "" {
		r.Error = "the resident reported an item failure"
	}
	r.DeletedAt = w.clock.Now()
	err = w.pipelineRetry(ctx, func() error { return api.SettlePipeline(ctx, r) })
	if err != nil && !requestStale(err) {
		return false, false, err
	}
	return true, false, root.Remove(journalPath)
}

// A refusal to take custody says nothing about whether the result is good.
type pipelinePreparationRefusal struct{ cause error }

func (e *pipelinePreparationRefusal) Error() string { return e.cause.Error() }
func (e *pipelinePreparationRefusal) Unwrap() error { return e.cause }

func legacyPipelineQueue(err error) bool {
	var api *contract.APIError
	return errors.As(err, &api) && api.Status == 400 && api.Code == "pipeline_invalid" && api.Field == "deleted_at"
}

func (w *worker) pipelineOutputs(ctx context.Context, a *attempt, rel string) (contract.FileManifest, error) {
	out := contract.FileManifest{}
	names, err := files.Collect(filepath.Join(a.dirs.Root, rel), contract.Launch{Outputs: a.launch.Pipeline.Outputs})
	if err != nil {
		if cause, ok := files.CauseOf(err); ok && cause.Reason != "" {
			return nil, errors.New(cause.Reason)
		}
		return nil, errors.New("write the declared outputs under the item output directory")
	}
	for _, name := range names {
		f, err := confine.Open(a.dirs.Root, rel+"/"+name)
		if err != nil {
			return nil, fmt.Errorf("open item output %s: %w", name, err)
		}
		var ref contract.FileRef
		err = w.pipelineRetry(ctx, func() error { var err error; ref, err = w.cfg.Transfer.Put(ctx, f); return err })
		if info, statErr := f.Stat(); statErr == nil {
			ref.Executable = info.Mode()&0o100 != 0
		}
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("transfer item output %s: %w", name, err)
		}
		out[name] = ref
	}
	return out, nil
}

func (w *worker) cleanExitedPipeline(a *attempt) {
	api, ok := w.cfg.API.(contract.PipelineControl)
	if !ok || !w.awaitBound(a.ctx) {
		return
	}
	root, err := os.OpenRoot(a.dirs.Root)
	if err != nil {
		return
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return
	}
	defer dir.Close()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return
	}
	var pending []contract.AttemptRef
	resetFailed := false
	for _, name := range names {
		if !strings.HasPrefix(name, pipelineJournal) || strings.HasSuffix(name, ".tmp") {
			continue
		}
		var journal pipelineItemJournal
		if err := readPipelineRecord(a.dirs.Root, name, &journal); err != nil {
			log.Printf("worker: %v: resident cleanup journal: %v", a.ref, err)
			continue
		}
		pending = append(pending, journal.Ref)
		if journal.Settlement == nil {
			item := strings.TrimPrefix(name, pipelineJournal)
			var result contract.PipelineTaskResult
			err := readSmallJSON(a.dirs.Root, pipelineDir+"/"+item+"/result.json", &result)
			if !errors.Is(err, fs.ErrNotExist) && (err != nil || result.Ref != journal.Ref || !result.Reset) {
				resetFailed = true
			}
		}
	}
	for _, ref := range pending {
		for a.ctx.Err() == nil {
			_, _, err := w.finishPipelineItem(a.ctx, a, api, root, ref, true, resetFailed)
			if err != nil && a.ctx.Err() == nil {
				log.Printf("worker: %v: resident cleanup: %v", a.ref, err)
			}
			if _, refused := errors.AsType[*pipelinePreparationRefusal](err); !refused {
				break
			}
			select {
			case <-a.ctx.Done():
			case <-w.clock.After(w.currentPeriod()):
			}
		}
	}
}

func pipelineCancelItem(root *os.Root, ref contract.AttemptRef) error {
	name, ok := attemptName(ref)
	if !ok {
		return fs.ErrInvalid
	}
	err := pipelineWrite(root, pipelineDir+"/"+name+"/cancel.json", ref)
	if errors.Is(err, fs.ErrNotExist) {
		return nil // settlement was journaled and the task tree was removed
	}
	return err
}

func (w *worker) pipelineStopping(a *attempt) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return a.stop != nil
}

// A worker record can contain a full manifest. Keep the smaller marker
// bound for ready.json and result.json supplied by the resident.
func readPipelineRecord(dir, name string, value any) error {
	data, err := confine.ReadFile(dir, name, contract.RequestBodyLimit)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, value)
}

func pipelineWrite(root *os.Root, name string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if len(data) > contract.RequestBodyLimit {
		return fmt.Errorf("resident record %s exceeds the queue request limit", name)
	}
	tmp := name + ".tmp"
	if err := root.Remove(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return errors.Join(err, root.Remove(tmp))
	}
	if err := root.Rename(tmp, name); err != nil {
		return errors.Join(err, root.Remove(tmp))
	}
	return syncPipelineDir(root, filepath.Dir(name))
}

func syncPipelineDir(root *os.Root, name string) error {
	dir, err := root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func (w *worker) pipelineWait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-w.clock.After(100 * time.Millisecond):
		return nil
	}
}

func (w *worker) pipelineRetry(ctx context.Context, fn func() error) error {
	for ctx.Err() == nil {
		if err := fn(); err == nil || !retryable(err) || errors.Is(err, files.ErrNoRoom) || contract.HeadroomCode(err) != "" {
			return err
		}
		select {
		case <-ctx.Done():
		case <-w.clock.After(w.currentPeriod()):
		}
	}
	return ctx.Err()
}
