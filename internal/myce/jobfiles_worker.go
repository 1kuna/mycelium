package myce

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"

	"mycelium/internal/jobfiles"
)

func (c *FileCache) copyTo(ctx context.Context, ref FileRef, dest string) error {
	c.mu.Lock()
	locks, key, err := c.collectionLockPath()
	c.mu.Unlock()
	if err != nil {
		return err
	}
	recoverTransfer := c.Client.recoverInputTransfer
	if ctx.Value(checkpointRestoreTransferKey{}) != nil {
		recoverTransfer = func(ctx context.Context, _ FileRef, _ string, read func(Client) error) error {
			return c.Client.retryCheckpointTransfer(ctx, RetryStatusRead, read)
		}
	}
	dir, err := filepath.EvalSymlinks(c.Root)
	if err != nil {
		return err
	}
	l := c.Client.transferLedger
	t := traffic(ctx, "input")
	t.cache = ref.SHA256
	if ctx.Value(checkpointRestoreTransferKey{}) != nil {
		t.kind = "checkpoint"
	}
	miss := false
	cache := jobfiles.Cache{
		Dir: dir, LockDir: filepath.Join(locks.Root, "locks"), LockKey: key, Now: c.Clock.Now,
		Count: func(ctx context.Context, event string) {
			stagingCount(ctx, event)
			if event == "hit" {
				l.cacheReady(t, "queue_store", ref.SizeBytes, true)
			}
			if event == "miss" {
				miss = true
				t = l.cacheMiss(t, ref.SHA256)
			}
		},
		Measure: func(ctx context.Context, name string) func(error) {
			for phase, stage := range stagingPhaseNames {
				if stage == name {
					return stagingMeasure(ctx, stagingPhase(phase))
				}
			}
			return func(error) {}
		},
		Verify: func(ctx context.Context, ref jobfiles.Ref) error {
			return recoverTransfer(ctx, FileRef(ref), "cache_verify", func(one Client) error {
				return one.HasFile(ctx, FileRef(ref))
			})
		},
		Download: func(ctx context.Context, ref jobfiles.Ref, dest string) error {
			ctx = context.WithValue(ctx, trafficKey{}, t)
			return recoverTransfer(ctx, FileRef(ref), "cache_download", func(one Client) error {
				return one.DownloadFile(ctx, FileRef(ref), dest)
			})
		},
		Reserve: func(ctx context.Context, path string, size int64) (func(), error) {
			return c.budget.reserve(ctx, path, uint64(size), 0)
		},
		Budget: func(used int64) (int64, int64, error) {
			limit := c.Limit
			if c.automatic {
				limit = 0
			}
			return inputCacheBudget(dir, used, limit, c.diskProbe, c.budget.foreignHeadroom(dir))
		},
	}
	err = cache.Stage(ctx, jobfiles.Ref(ref), dest)
	if err == nil && miss {
		l.cacheReady(t, "queue_store", 0, false)
	}
	var capacity *jobfiles.CacheCapacityError
	if errors.As(err, &capacity) {
		err = &stagingCapacityError{required: capacity.Required, available: capacity.Available, limit: capacity.Limit, capacity: "file_cache"}
	}
	return withStagingCause("", ref, "cache_staging", err)
}

func (w Worker) publishOutputFiles(ctx context.Context, j Job, parent string, step, outputName *string) (FileManifest, bool, error) {
	root := filepath.Join(attemptPublicationRoot(j, parent), "outputs")
	*step, *outputName = "output_upload", ""
	if !modelRootLocalFilesystem(parent) {
		return nil, false, errors.New("result staging requires local worker storage")
	}
	ctx = withFileStoreAttempt(ctx, j)
	owner := jobfiles.Attempt{ID: j.ID, Attempt: j.Attempt, Machine: j.Machine, Session: j.Session}
	preflightLimit := false
	purpose := ""
	transfer := jobfiles.ResultTransfer{
		Directory: root, Parent: parent, Exited: true,
		Record: jobfiles.ResultRecord{Owner: owner, Queue: w.Client.URL, Workdir: j.Spec.Run.Workdir, Outputs: j.Spec.Outputs},
		Inputs: jobInputFiles(&j), Now: w.Client.clock().Now,
		Reserve: func(ctx context.Context, path string, size int64) (func(), error) {
			return w.diskBudget.reserve(ctx, path, uint64(size), 0)
		},
		Fence: func(ctx context.Context, attempt jobfiles.Attempt) error {
			if attempt != owner {
				return ErrStale
			}
			return ctx.Err()
		},
		Prepare: func(ctx context.Context, files, pending jobfiles.Manifest) error {
			if len(pending) > 0 && outputPatterns(j.Spec.Outputs) {
				*step = "output_preflight"
				err := w.Client.PreflightFileStore(ctx, pending)
				// The pending set is deduplicated by digest. A refusal can end
				// an ordinary attempt only before any digest has been accepted.
				if fileStoreLimitRefusal(err) {
					preflightLimit = true
					digests := make(map[jobfiles.Ref]bool, len(pending))
					for _, ref := range pending {
						digests[ref] = true
					}
					for _, ref := range files {
						if !digests[ref] {
							preflightLimit = false
							break
						}
					}
				}
				if err != nil {
					return err
				}
			}
			*step = "output_upload"
			return nil
		},
		Upload: func(ctx context.Context, ref jobfiles.Ref, file *os.File) error {
			return w.Client.uploadFileReader(withTrafficKind(ctx, "result"), file, FileRef(ref), purpose)
		},
	}
	files, err := transfer.Publish(ctx)
	if preflightLimit {
		return nil, true, outputLimitError{err}
	}
	var manifest *jobfiles.ResultManifestError
	if errors.As(err, &manifest) {
		*step = manifest.Step
		*outputName, _ = outputDeclarationFor(j.Spec.Outputs, manifest.Name)
		return nil, ctx.Err() == nil, err
	}
	var upload *jobfiles.ResultTransferError
	if errors.As(err, &upload) {
		*outputName, _ = outputDeclarationFor(j.Spec.Outputs, upload.Name)
	}
	return files, false, err
}

// A direct copy can resolve the file-store refusal. If it fails, keep the
// refusal evidence without changing how callers handle the direct copy error.
type directCheckpointTransferError struct {
	error
	refusal *HTTPError
}

func (e *directCheckpointTransferError) Unwrap() error { return e.error }

func sendJobFileCheckpoint(ctx context.Context, w Worker, j Job, save FileCheckpoint, migration bool) error {
	publication := w.fileCheckpointPublication(j, save, migration)
	path := attemptCheckpoint(j)
	generation := jobFileGeneration(save)
	transfer := jobfiles.CheckpointTransfer{
		Dir: path,
		Status: func(ctx context.Context) (jobfiles.GenerationState, error) {
			var status jobfiles.GenerationState
			err := w.Client.retryCheckpointTransfer(ctx, RetryStatusRead, func(c Client) error {
				status = ""
				return c.Call(ctx, http.MethodPost, "/api/files/checkpoint/status", publication, &status)
			})
			return status, err
		},
		Offer: func(ctx context.Context) error {
			upload := func(ctx context.Context, f *os.File, ref jobfiles.Ref) error {
				return w.Client.retryCheckpointTransfer(ctx, retryFileUpload, func(c Client) error {
					return c.uploadFileReader(withTrafficKind(ctx, "checkpoint"), f, ref, attemptOutputUploadPurpose)
				})
			}
			storeCtx := withFileStoreAttempt(ctx, j)
			canUseNAS := len(save.Files) != 0 && w.directCheckpointRoot() != ""
			var err error
			if canUseNAS {
				err = w.Client.retryCheckpointTransfer(storeCtx, RetryStatusRead, func(c Client) error {
					return c.PreflightFileStore(storeCtx, save.Files)
				})
			}
			if err == nil && len(save.Files) != 0 {
				err = jobfiles.SendGeneration(storeCtx, path, generation, upload)
			}
			var capacity *HTTPError
			if canUseNAS && errors.As(err, &capacity) && capacity.Code == "file_store_capacity" {
				if !migration {
					if err := w.sendDirectCheckpoint(ctx, j, publication); err != nil {
						return &directCheckpointTransferError{err, capacity}
					}
					return nil
				}
				request := checkpointDirectRequest{checkpointPublication: publication, CheckOnly: true}
				if _, err := w.Client.requestDirectCheckpoint(ctx, request); err != nil {
					return &directCheckpointTransferError{err, capacity}
				}
				return errCheckpointMigrationDeferred
			}
			if err != nil {
				return err
			}
			// The queue checks the exact attempt and generation before
			// committing. A duplicate offer returns the existing acceptance.
			return w.Client.retryCheckpointTransfer(ctx, retryTransient, func(c Client) error {
				return c.Call(ctx, http.MethodPost, "/api/files/checkpoint", publication, nil)
			})
		},
	}
	err := transfer.Publish(ctx, generation, migration)
	if errors.Is(err, jobfiles.ErrGenerationPending) {
		return errCheckpointMirrorPending
	}
	return err
}

func (w Worker) fileCheckpointPublication(j Job, save FileCheckpoint, migration bool) checkpointPublication {
	return checkpointPublication{
		Result:     Result{Machine: w.Machine.ID, Session: j.Session, Execution: Execution{ID: j.ID, Attempt: j.Attempt}},
		Checkpoint: save, Migration: migration,
	}
}

func (w Worker) publishJobFileExtension(ctx context.Context, j Job, stateDir string) error {
	if !modelRootLocalFilesystem(stateDir) {
		return errors.New("result staging requires local worker storage")
	}
	root := filepath.Join(attemptPublicationRoot(j, stateDir), "outputs")
	store := jobfiles.Store{Dir: root}
	owner := jobfiles.Attempt{ID: j.ID, Attempt: j.Attempt, Machine: j.Machine, Session: j.Session}
	transfer := jobfiles.ResultTransfer{
		Directory: root, Parent: stateDir, Exited: true, FreezeBeforeUpload: true, RetainStage: true,
		Record: jobfiles.ResultRecord{Owner: owner, Queue: w.Client.URL, Workdir: j.Spec.Run.Workdir, Outputs: j.Spec.Outputs},
		Inputs: jobInputFiles(&j), Now: w.Client.clock().Now,
		Reserve: func(ctx context.Context, path string, size int64) (func(), error) {
			return w.diskBudget.reserve(ctx, path, uint64(size), 0)
		},
		Fence: func(ctx context.Context, attempt jobfiles.Attempt) error {
			if attempt != owner {
				return ErrStale
			}
			return ctx.Err()
		},
		Prepare: func(ctx context.Context, files, pending jobfiles.Manifest) error {
			j.OutputRefs = files
			return publishJobFileMirror(ctx, j, w.JobFileRoot, store.Open, nil, w.Client.transferLedger)
		},
		Upload: func(context.Context, jobfiles.Ref, *os.File) error { return nil },
	}
	_, err := transfer.Publish(ctx)
	return err
}
