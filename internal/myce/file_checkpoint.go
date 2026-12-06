package myce

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
)

type FileCheckpoint struct {
	Generation int64        `json:"generation"`
	Files      FileManifest `json:"files"`
}
type checkpointPublication struct {
	Result
	Checkpoint FileCheckpoint `json:"checkpoint"`
	Migration  bool           `json:"migration,omitempty"`
	Direct     bool           `json:"-"` // Set by the NAS endpoint, never by the worker report.
}

func bestFileCheckpoint(j *Job) *FileCheckpoint {
	_, best := bestFileCheckpointAttempt(j)
	return best
}
func bestFileCheckpointAttempt(j *Job) (int, *FileCheckpoint) {
	bestAttempt := 0
	var best *FileCheckpoint
	for attempt, save := range j.FileCheckpoints {
		if best == nil || save.Generation > best.Generation || (save.Generation == best.Generation && attempt > bestAttempt) {
			value := save
			best = &value
			bestAttempt = attempt
		}
	}
	return bestAttempt, best
}
func (q *Queue) verifyManifest(ctx context.Context, m FileManifest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if q.sharedWriter != nil && len(m) == 0 {
		return nil // An execution without artifacts needs only the queue.
	}
	unlock := requestReadLock(ctx, &q.mu)
	store, ready := q.files, q.sharedFilesReady()
	unlock()
	return verifyStoredManifest(ctx, store, ready, m)
}

func verifyStoredManifest(ctx context.Context, store *FileStore, ready bool, m FileManifest) error {
	if !ready {
		return queueStopping()
	}
	if store == nil {
		return errors.New("file store unavailable")
	}
	if err := m.Validate(); err != nil {
		return err
	}
	for _, ref := range m {
		if err := store.verify(ctx, ref); err != nil {
			return errors.New("manifest file unavailable or corrupt")
		}
	}
	// A retry after a directory-sync failure must repeat the barrier, not infer
	// durability from a visible blob name.
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := store.syncDir(filepath.Join(store.root, "blobs")); err != nil {
		return err
	}
	return ctx.Err()
}
func (q *Queue) publishCheckpoint(ctx context.Context, p checkpointPublication) error {
	q.mu.RLock()
	j, store := q.s.Jobs[p.ID], q.files
	localFiles := j != nil && j.Spec.localFiles()
	localFirst := j != nil && j.Spec.localFirst()
	q.mu.RUnlock()
	if p.Migration || localFiles {
		return q.publishJobFileGeneration(ctx, store, p)
	}
	return q.publishLegacyCheckpoint(ctx, p, localFirst)
}

func (a API) checkpointHandler(w http.ResponseWriter, r *http.Request) {
	var p checkpointPublication
	if !decode(w, r, &p) {
		return
	}
	err := a.Queue.publishCheckpoint(r.Context(), p)
	if err == nil {
		a.Queue.transferLedger.classify("checkpoint", p.Checkpoint.Files)
	}
	respondOperation(w, map[string]bool{"ok": true}, err, "checkpoint_invalid")
}

func (w Worker) publishFileCheckpointContext(ctx context.Context, j Job, parent string) (int64, error) {
	if !j.FileTransport || !j.Spec.Resumable {
		return 0, nil
	}
	if j.Spec.localFiles() {
		if j.LegacyCheckpointLayout != "" {
			return w.publishCompatibleCheckpoint(ctx, j)
		}
		return w.publishFileGeneration(ctx, j)
	}
	return w.publishLegacyFileCheckpoint(ctx, j, parent)
}

func (w Worker) prepareFileCheckpoint(ctx context.Context, j Job, stateDir string) (string, error) {
	if j.Spec.localFirst() && !modelRootLocalFilesystem(stateDir) {
		return "", checkpointRefusal("checkpoint_storage_unsupported", "local_first requires a supported local worker-state filesystem; network and unknown filesystems are refused")
	}
	dest := attemptCheckpoint(j)
	if _, err := os.Stat(dest); err == nil {
		return dest, nil
	} else if !os.IsNotExist(err) {
		return "", err
	}
	if err := os.MkdirAll(j.Checkpoint, 0700); err != nil {
		return "", err
	}
	stage, err := os.MkdirTemp(stateDir, ".file-resume-")
	if err != nil {
		return "", err
	}
	defer RemoveOwnedTree(stage)
	if j.ResumeFiles != nil && j.Spec.localFiles() {
		if err = w.restoreFileGeneration(ctx, j, stage); err != nil {
			return "", err
		}
		if err = writeCheckpointAck(stage, localFilesProtocol, *j.ResumeFiles); err != nil {
			return "", err
		}
	} else if j.ResumeFiles != nil {
		if err = j.ResumeFiles.Files.Validate(); err != nil {
			return "", err
		}
		ctx = context.WithValue(ctx, checkpointRestoreTransferKey{}, true)
		for name, ref := range j.ResumeFiles.Files {
			if err = w.fileCache.copyTo(ctx, ref, filepath.Join(stage, name)); err != nil {
				return "", err
			}
		}
		generation, e := checkpointProgress(stage)
		if e != nil || generation != j.ResumeFiles.Generation {
			return "", errors.New("resume checkpoint generation mismatch")
		}
	}
	if err = syncModelDirectory(stage); err != nil {
		return "", err
	}
	if err = renameStoragePath(ctx, stage, dest); err != nil {
		return "", err
	}
	if err = syncWorkerDir(j.Checkpoint); err != nil {
		return "", err
	}
	if j.Spec.localFirst() && !j.Spec.localFiles() && j.ResumeFiles != nil {
		if err = writeLocalFirstAck(j, *j.ResumeFiles); err != nil {
			return "", err
		}
	}
	return dest, nil
}

type fileResultPublication struct {
	result   Result
	transfer filePublicationEvidence
}

func (w Worker) finishFileResultContext(ctx context.Context, j Job, result Result, parent string, outcome *filePublicationEvidence, metadata ...string) (finished Result, err error) {
	done := w.Client.publication.begin(w.Client.clock(), "filesystem/checkpoint_publication")
	defer done()
	step, outputName := "checkpoint_publication", ""
	// Surface retryable publication errors without changing custody or Success.
	defer func() {
		if err != nil && !stale(err) {
			finished = finalizationResult(finished, step, outputName, err, false)
			err = finalizationErrorFor(step, outputName, err)
		}
	}()
	if result.Success && result.ExecutionCause != nil && result.ExecutionCause.Finalization != nil {
		result.ExecutionCause, result.Error = nil, ""
	}
	if result.StoragePeak != nil {
		if w.storageObserver == nil {
			w.storageObserver = publicationStorageObserver(j, result, parent, metadata...)
		}
		defer func() {
			done := w.Client.publication.begin(w.Client.clock(), "filesystem/storage_observation")
			defer done()
			w.storageObserver.sample()
			finished.StoragePeak = w.storageObserver.snapshot()
		}()
	}
	generation, err := w.publishFileCheckpointContext(ctx, j, parent)
	*outcome = filePublicationOutcome(err)
	done()
	if errors.Is(err, os.ErrNotExist) {
		// Checkpoint files live in the worker's own spool, so a missing one
		// stays missing. Report it with the result instead of retrying while
		// the queue keeps the host charged for the attempt (#2685).
		return finalizationResult(result, step, "", err, true), nil
	}
	if err != nil && !stale(err) {
		return result, err
	}
	// A previous-release queue resumes a scarce-host yield only from this
	// reported final generation; the current queue does not read it.
	if scarceYieldStop(result.PriorityStop) && j.Spec.Resumable && !result.ReleasePending {
		if !j.FileTransport {
			generation, err = checkpointProgress(attemptCheckpoint(j))
			if err != nil {
				generation = -1
			}
		}
		result.FinalCheckpointGeneration = &generation
	}
	if !result.Success || result.Interrupted || len(j.Spec.Outputs) == 0 || !j.storedFileResults() {
		return result, nil
	}
	// Queue service and output size are not bounded by elapsed wall time. Keep
	// the attempt owner's cancellation; the transfer client detects stalled
	// sockets and reconciles accepted offsets without restarting finalization.
	ctx = withFileStoreAttempt(ctx, j)
	output, terminal, err := w.publishOutputFiles(ctx, j, parent, &step, &outputName)
	*outcome = filePublicationOutcome(err)
	if terminal {
		return finalizationResult(result, step, outputName, err, true), nil
	}
	if err != nil {
		return result, err
	}
	result.OutputRefs = output
	return result, nil
}
