package myce

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"mycelium/internal/filestore"
)

// Only fixed codes and HTTP status cross the worker boundary.
type fileTransferOutcome struct {
	State      fileTransferState `json:"state"`
	HTTPStatus int               `json:"http_status,omitempty"`
	Code       string            `json:"code,omitempty"`
}

type filePublicationEvidence struct {
	fileTransferOutcome
	Conversion *CheckpointConversionFailure `json:"checkpoint_conversion,omitempty"`
}

// Optional check-in evidence travels beside the strict predecessor body.
const fileTransferOutcomeHeader = "X-Myce-File-Transfer-Outcome"

// Machine faults have no job identity. Conversion details are indexed by
// the exact attempt reports in this request, or belong to the completion body.
type fileTransferEvidence struct {
	filePublicationEvidence
	Attempts map[int]*CheckpointConversionFailure `json:"attempts,omitempty"`
}

func (e fileTransferEvidence) header() string {
	if e.filePublicationEvidence == (filePublicationEvidence{}) && len(e.Attempts) == 0 {
		return ""
	}
	data, _ := json.Marshal(e)
	return string(data)
}

func readFileTransferEvidence(header string) fileTransferEvidence {
	var evidence fileTransferEvidence
	if json.Unmarshal([]byte(header), &evidence) != nil {
		return fileTransferEvidence{}
	}
	out := &evidence.filePublicationEvidence
	out.Conversion = safeCheckpointConversionFailure(out.Conversion)
	if out.State > fileTransferRefused {
		out.State = 0
	}
	if !out.fault() || out.HTTPStatus < 400 || out.HTTPStatus > 599 {
		out.HTTPStatus = 0
	}
	if !out.fault() || !publicErrorCode(out.Code) {
		out.Code = ""
	}
	return evidence
}

func (o fileTransferOutcome) fault() bool {
	return o.State == fileTransferRefused || o.State == fileTransferFailed
}

func (o fileTransferOutcome) diagnostic(pending string) string {
	switch o.State {
	case fileTransferRefused:
		return "file transfer refused"
	case fileTransferFailed:
		return "file transfer failed"
	default:
		return pending
	}
}

func preferFileTransfer(a, b fileTransferOutcome) fileTransferOutcome {
	if cmp.Or(cmp.Compare(a.State, b.State), cmp.Compare(a.HTTPStatus, b.HTTPStatus), cmp.Compare(a.Code, b.Code)) < 0 {
		return b
	}
	return a
}

// Capture the decision before finalization folds the error into a result.
func filePublicationOutcome(err error) filePublicationEvidence {
	return filePublicationEvidence{fileTransferOutcome: classifyFilePublication(err), Conversion: checkpointConversionFailure(err)}
}

func classifyFilePublication(err error) fileTransferOutcome {
	if err == nil {
		return fileTransferOutcome{}
	}
	var direct *directCheckpointTransferError
	var response *HTTPError
	switch {
	case errors.As(err, &direct):
		response = direct.refusal
	case errors.Is(err, errCheckpointIOPending), errors.Is(err, errCheckpointMigrationDeferred), errors.Is(err, ErrStale),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return fileTransferOutcome{State: fileTransferPending}
	case errors.As(err, &response):
	default:
		if errors.Is(err, filestore.ErrUploadMissing) {
			return fileTransferOutcome{State: fileTransferPending}
		}
		var capacity *stagingCapacityError
		if errors.As(err, &capacity) {
			return fileTransferOutcome{State: fileTransferRefused, Code: capacity.capacity}
		}
		return fileTransferOutcome{State: fileTransferFailed}
	}
	state := classifyFileStoreResponse(response.Status, response.Code)
	if state == fileStoreResume || state == fileTransferPending || state == 0 && errors.Is(err, filestore.ErrUploadMissing) {
		return fileTransferOutcome{State: fileTransferPending}
	}
	return fileTransferOutcome{State: cmp.Or(state, fileTransferFailed), HTTPStatus: response.Status, Code: response.Code}
}

func (s *workerStore) recordCheckpointConversion(err error) {
	if failure := checkpointConversionFailure(err); failure != nil {
		s.state.FileTransfer.Conversion = failure
	}
}

func (s *workerStore) recordFilePublication(outcome filePublicationEvidence, pending string) {
	if outcome.State == fileTransferPending {
		if outcome.Conversion != nil {
			s.state.FileTransfer.Conversion = outcome.Conversion
		}
		s.noteFilePublicationPending(pending)
		return
	}
	s.state.FileTransfer, s.fileError = outcome, ""
}

func (s *workerStore) noteFilePublicationPending(pending string) {
	// An in-flight retry has yet to resolve the last completed failure.
	if !s.state.FileTransfer.fault() {
		s.state.FileTransfer.State, s.fileError = fileTransferPending, pending
	}
}

func (w Worker) observeRunningFileCheckpoint(ctx context.Context, s *workerStore, j Job) error {
	published, err := s.fileProgress.run(attemptCheckpoint(j), func() (int64, error) {
		return w.publishAttemptCheckpoint(ctx, j, s.dir, filepath.Join(s.dir, checkpointStopName(j)))
	})
	s.fileGeneration = max(s.fileGeneration, published)
	// A zero generation can mean that no save was ready to transfer.
	if published > 0 || err != nil {
		s.recordFilePublication(filePublicationOutcome(err), "checkpoint transfer pending; only published progress can resume elsewhere")
	} else if j.LegacyCheckpointLayout != "" {
		s.state.FileTransfer.Conversion = nil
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
	w.sharedInputs.refreshCapacity()
	// Model snapshots are tens of gigabytes, so they share the model cache's
	// size setting rather than the small file cache's.
	models := w.CacheLimit
	if models == 0 {
		models = defaultModelCacheBytes
	}
	w.modelSnapshots = &SharedInputCache{cache: EnvironmentCache{Root: filepath.Join(root, "model-snapshots"), Limit: models, Clock: w.Clock}, Client: w.Client, modelSnapshots: true}
	w.modelSnapshots.budget = w.diskBudget
	w.modelSnapshots.diskProbe = w.DiskProbe
	if err := w.modelSnapshots.cache.init(); err != nil {
		return err
	}
	w.modelIndex = &modelSnapshotIndex{}
	w.modelIndex.load(w.modelSnapshots)
	if w.diskBudget != nil {
		modelCache := w.CacheRoot
		if modelCache == "" {
			modelCache = filepath.Join(s.dir, "model-cache")
		}
		w.diskBudget.add(diskBudgetRoot{name: "models", path: modelCache})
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
