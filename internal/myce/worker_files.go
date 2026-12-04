package myce

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"syscall"

	"mycelium/internal/jobfiles"
)

const fileTransferRefusedReason = "file transfer refused"

// A publication wait retains custody. Only a concrete rejection or failed
// storage/integrity check is evidence for the worker transfer alert.
func filePublicationRefused(err error) bool {
	// A stopped retry can also wrap its last HTTP response.
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var capacity *stagingCapacityError
	if errors.As(err, &capacity) || errors.Is(err, jobfiles.ErrIntegrity) || errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.ENOSPC) {
		return true
	}
	var response *HTTPError
	if errors.As(err, &response) {
		if fileStoreRefusalCode(response.Code) || response.Code == "checkpoint_mirror_unavailable" {
			return true
		}
		return response.Status == http.StatusInsufficientStorage ||
			response.Status >= 400 && response.Status < 500 && response.Status != http.StatusLocked && !stale(err) && !retryTransient(err)
	}
	return false
}

func (s *workerStore) recordFilePublication(err error, pending string) {
	switch {
	case err == nil:
		s.fileError = ""
	case filePublicationRefused(err):
		s.fileError = fileTransferRefusedReason
	default:
		s.noteFilePublicationPending(pending)
	}
}

func (s *workerStore) noteFilePublicationPending(pending string) {
	// Pending work has no new outcome. Keep the refusal active until a
	// publication succeeds or this attempt retires.
	if s.fileError != fileTransferRefusedReason {
		s.fileError = pending
	}
}

func (w Worker) observeRunningFileCheckpoint(ctx context.Context, s *workerStore, j Job) error {
	published, err := s.fileProgress.run(attemptCheckpoint(j), func() (int64, error) {
		return w.publishRunningFileCheckpoint(ctx, j, s.dir)
	})
	s.fileGeneration = max(s.fileGeneration, published)
	// A zero generation can mean that no save was ready to transfer.
	if published > 0 || err != nil {
		s.recordFilePublication(err, "checkpoint transfer pending; only published progress can resume elsewhere")
	}
	return err
}

func (w *Worker) initFileTransfers(ctx context.Context, s *workerStore) error {
	w.fileCheckpoints = s.state.Job != nil && s.state.Job.FileTransport && !s.state.Job.Spec.localFirst()
	root := w.FileCacheRoot
	if root == "" {
		root = filepath.Join(s.dir, "file-cache")
	}
	if w.FileCacheLimit < 0 {
		return errors.New("file cache retention limit must be nonnegative")
	}
	// The configured retention ceiling is separate from admission. Stage
	// against live disk headroom even on workers with an older fixed setting.
	w.fileCache = &FileCache{Root: root, automatic: true, Clock: w.Clock, Client: w.Client}
	w.fileCache.budget = w.diskBudget
	w.fileCache.diskProbe = w.DiskProbe
	w.sharedInputs = &SharedInputCache{cache: EnvironmentCache{Root: filepath.Join(root, "shared-inputs"), Limit: 1, Clock: w.Clock}, automatic: true, Client: w.Client}
	w.sharedInputs.budget = w.diskBudget
	w.sharedInputs.diskProbe = w.DiskProbe
	nasRoot := w.CheckpointRoot
	if nasRoot == "" && !w.fileCheckpoints {
		nasRoot = s.state.CheckpointRoot
	}
	w.sharedInputs.legacyRecoveryRoot = func() string { return nasRoot }
	w.sharedInputs.refreshCapacity()
	// Model snapshots are tens of gigabytes, so they share the model cache's
	// size setting rather than the small file cache's.
	models := w.CacheLimit
	if models == 0 {
		models = defaultModelCacheBytes
	}
	w.modelSnapshots = &SharedInputCache{cache: EnvironmentCache{Root: filepath.Join(root, "model-snapshots"), Limit: models, Clock: w.Clock}, Client: w.Client}
	w.modelSnapshots.budget = w.diskBudget
	w.modelSnapshots.diskProbe = w.DiskProbe
	if err := w.modelSnapshots.cache.init(); err != nil {
		return err
	}
	w.modelIndex = &modelSnapshotIndex{}
	w.modelIndex.load(w.modelSnapshots)
	if w.diskBudget != nil {
		w.diskBudget.add(diskBudgetRoot{name: "files", path: root, candidates: w.fileCache.budgetCandidates})
		w.diskBudget.add(diskBudgetRoot{name: "shared_inputs", path: w.sharedInputs.cache.Root, candidates: w.sharedInputs.budgetCandidates})
		w.diskBudget.add(diskBudgetRoot{name: "model_snapshots", path: w.modelSnapshots.cache.Root, candidates: w.modelSnapshots.budgetCandidates})
	}
	if w.fileCheckpoints {
		if w.CheckpointRoot != "" {
			return errors.New("NAS checkpoint-root cannot be combined with queue file-store checkpoints")
		}
		s.state.CheckpointRoot = filepath.Join(s.dir, "file-checkpoints")
		if err := os.MkdirAll(s.state.CheckpointRoot, 0700); err != nil {
			return err
		}
		if err := s.save(); err != nil {
			return err
		}
	}
	return nil
}
