package myce

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
)

const fileTransferRefusedReason = "file transfer refused"

type fileTransferState uint8

const (
	fileTransferPending fileTransferState = iota + 1
	fileTransferFailed
	fileTransferRefused
)

// Only fixed codes and HTTP status cross the worker boundary.
type fileTransferOutcome struct {
	State      fileTransferState `json:"state"`
	HTTPStatus int               `json:"http_status,omitempty"`
	Code       string            `json:"code,omitempty"`
}

// Optional check-in evidence travels beside the strict predecessor body.
const fileTransferOutcomeHeader = "X-Myce-File-Transfer-Outcome"

func (o fileTransferOutcome) header() string {
	if o.State == 0 {
		return ""
	}
	data, _ := json.Marshal(o)
	return string(data)
}

func readFileTransferOutcome(header string) fileTransferOutcome {
	var out fileTransferOutcome
	if len(header) > 256 || json.Unmarshal([]byte(header), &out) != nil {
		return fileTransferOutcome{}
	}
	if !out.fault() {
		if out.State == fileTransferPending {
			return fileTransferOutcome{State: fileTransferPending}
		}
		return fileTransferOutcome{}
	}
	if out.HTTPStatus < 400 || out.HTTPStatus > 599 {
		out.HTTPStatus = 0
	}
	if !publicErrorCode(out.Code) {
		out.Code = ""
	}
	return out
}

func (o fileTransferOutcome) fault() bool {
	return o.State == fileTransferRefused || o.State == fileTransferFailed
}

func (o fileTransferOutcome) diagnostic(pending string) string {
	switch o.State {
	case fileTransferRefused:
		return fileTransferRefusedReason
	case fileTransferFailed:
		return "file transfer failed"
	default:
		return pending
	}
}

func preferFileTransfer(a, b fileTransferOutcome) fileTransferOutcome {
	if a.State != b.State {
		if a.State > b.State {
			return a
		}
		return b
	}
	if a.HTTPStatus > b.HTTPStatus || a.HTTPStatus == b.HTTPStatus && a.Code >= b.Code {
		return a
	}
	return b
}

func refusedFileTransfer(response *HTTPError) fileTransferOutcome {
	return fileTransferOutcome{State: fileTransferRefused, HTTPStatus: response.Status, Code: response.Code}
}

// Convert typed results while the publication still owns the operation and
// before finalization can fold its error into an attempt result.
func filePublicationOutcome(err error) fileTransferOutcome {
	if err == nil {
		return fileTransferOutcome{}
	}
	var reconciling *uploadPendingError
	if errors.Is(err, errCheckpointIOPending) || errors.Is(err, errCheckpointMirrorPending) ||
		errors.Is(err, errCheckpointMigrationDeferred) || errors.Is(err, ErrStale) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &reconciling) || stale(err) {
		return fileTransferOutcome{State: fileTransferPending}
	}
	var direct *directCheckpointTransferError
	if errors.As(err, &direct) {
		return refusedFileTransfer(direct.refusal)
	}
	var capacity *stagingCapacityError
	if errors.As(err, &capacity) {
		return fileTransferOutcome{State: fileTransferRefused, Code: capacity.capacity}
	}
	var limit outputLimitError
	if errors.As(err, &limit) {
		err = limit.cause
	}
	var response *HTTPError
	if errors.As(err, &response) {
		switch classifyFileStoreCode(response.Code) {
		case fileStoreResume, fileStorePending:
			return fileTransferOutcome{State: fileTransferPending}
		case fileStoreRefused:
			return refusedFileTransfer(response)
		}
		switch {
		case response.Status == http.StatusLocked, retryTransient(err):
			return fileTransferOutcome{State: fileTransferPending}
		case response.Status == http.StatusInsufficientStorage, response.Status >= 400 && response.Status < 500:
			return refusedFileTransfer(response)
		}
		return fileTransferOutcome{State: fileTransferFailed, HTTPStatus: response.Status, Code: response.Code}
	}
	return fileTransferOutcome{State: fileTransferFailed}
}

func (s *workerStore) recordFilePublication(outcome fileTransferOutcome, pending string) {
	if outcome.State == fileTransferPending {
		// A retry in flight has not resolved the last completed failure.
		s.noteFilePublicationPending(pending)
		return
	}
	s.fileTransfer, s.fileError = outcome, ""
}

func (s *workerStore) noteFilePublicationPending(pending string) {
	if !s.fileTransfer.fault() {
		s.fileTransfer = fileTransferOutcome{State: fileTransferPending}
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
		s.recordFilePublication(filePublicationOutcome(err), "checkpoint transfer pending; only published progress can resume elsewhere")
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
