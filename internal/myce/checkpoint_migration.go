package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/internal/jobfiles"
)

const checkpointMigrationCapability = "checkpoint_migration_v1"
const implicitCheckpointLayout = "implicit"
const legacyCheckpointFiles = "legacy"

var errCheckpointMigrationDeferred = errors.New("checkpoint migration will publish to NAS after Started")

func checkpointResumeRequested(j *Job) bool {
	return j.PauseRevision > 0 || len(j.FileCheckpoints) > 0 || j.CheckpointTarget != nil
}

func preservesLegacyCheckpoint(j *Job, old *FileCheckpoint, save FileCheckpoint) bool {
	if old == nil {
		return !belowCheckpointFloor(j, save.Generation)
	}
	if save.Generation != max(1, old.Generation) {
		return false
	}
	return jobfiles.SameLegacyPayload(jobFileGeneration(*old), jobFileGeneration(save))
}

func localCheckpointRoot(stateDir string, j Job) string {
	return filepath.Join(stateDir, "local-checkpoints", j.ID, fmt.Sprint(j.Attempt))
}

func checkpointAppLayout(j Job) string {
	if j.Spec.CheckpointPolicy == "local_first" {
		return "local_first"
	}
	return implicitCheckpointLayout
}

func checkpointAppDirectory(j Job) string {
	return filepath.Join(attemptCheckpoint(j), ".legacy-writer")
}

// A legacy command may read or write the checkpoint directory directly. Keep
// those names and bytes visible, while the worker publishes the canonical
// generation using the same path as every other worker-local checkpoint.
func (w Worker) prepareCheckpointApp(ctx context.Context, j Job) (string, error) {
	dest := checkpointAppDirectory(j)
	if info, err := os.Lstat(dest); err == nil {
		if !info.IsDir() {
			return "", errors.New("legacy checkpoint view is not a directory")
		}
		return dest, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	root := attemptCheckpoint(j)
	stage, err := os.MkdirTemp(root, ".legacy-*.tmp")
	if err != nil {
		return "", err
	}
	defer RemoveOwnedTree(stage)
	marker, err := readTimedFileGeneration(root)
	if err != nil {
		return "", err
	}
	save := marker.Checkpoint
	if save.Number > 0 {
		prefix := generationDirectory(save.Number) + "/" + legacyCheckpointFiles + "/"
		files := FileManifest{}
		for name, ref := range save.Files {
			if legacy, ok := strings.CutPrefix(name, prefix); ok {
				files[legacy] = ref
			}
		}
		if len(files) == 0 {
			return "", errors.New("migrated checkpoint lacks application files")
		}
		release, err := w.diskBudget.reserve(ctx, stage, manifestDiskBytes(files), 0)
		if err != nil {
			return "", err
		}
		defer release()
		if err := jobfiles.MaterializeFiles(ctx, filepath.Join(root, prefix), stage, files); err != nil {
			return "", err
		}
		if j.LegacyCheckpointLayout == "local_first" {
			if err := writeCheckpointAck(stage, localFirstProtocol, FileCheckpoint{Generation: legacyCheckpointNumber(marker), Files: files}); err != nil {
				return "", err
			}
		}
	}
	if err := syncModelDirectory(stage); err != nil {
		return "", err
	}
	if err := renameStoragePath(ctx, stage, dest); err != nil {
		return "", err
	}
	return dest, syncWorkerDir(root)
}

func (w Worker) migrateLegacyCheckpoint(ctx context.Context, old Job, stateDir string) (string, error) {
	local := old
	local.Checkpoint = localCheckpointRoot(stateDir, old)
	dest := attemptCheckpoint(local)
	if info, err := os.Lstat(dest); errors.Is(err, os.ErrNotExist) {
		if err := w.prepareMigratedCheckpoint(ctx, old, local, stateDir); err != nil {
			return "", err
		}
	} else if err != nil {
		return "", conversionError(-1, "stage", err)
	} else if !info.IsDir() {
		return "", conversionError(-1, "stage", errors.New("invalid migrated checkpoint directory"))
	}
	marker, err := sendingTimedFileGeneration(dest)
	if err != nil {
		return "", conversionError(-1, "validate", err)
	}
	save := FileCheckpoint{Generation: marker.Checkpoint.Number, Files: marker.Checkpoint.Files}
	if save.Generation < 0 {
		save = FileCheckpoint{}
	}
	err = w.sendFileGeneration(ctx, local, save, true)
	if err != nil && !errors.Is(err, errCheckpointMigrationDeferred) {
		err = conversionError(legacyCheckpointNumber(marker), "publish", err)
	}
	return dest, err
}

func (w Worker) prepareMigratedCheckpoint(ctx context.Context, old, local Job, stateDir string) error {
	if !modelRootLocalFilesystem(stateDir) {
		return conversionError(-1, "stage", checkpointRefusal("checkpoint_storage_unsupported", "checkpoint migration requires local worker storage"))
	}
	if err := os.MkdirAll(local.Checkpoint, 0700); err != nil {
		return conversionError(-1, "stage", err)
	}
	stage, err := os.MkdirTemp(local.Checkpoint, ".migration-*.tmp")
	if err != nil {
		return conversionError(-1, "stage", err)
	}
	defer RemoveOwnedTree(stage)
	var captured string
	save := FileCheckpoint{Generation: -1}
	if old.FileTransport && old.ResumeFiles != nil {
		// Take the exact accepted bytes through the regular file-store reader.
		// The queue and the legacy attempt directory remain untouched.
		source := old
		source.Checkpoint = filepath.Join(stage, "source")
		captured, err = w.prepareFileCheckpoint(ctx, source, stateDir)
		if err != nil {
			return conversionError(old.ResumeFiles.Generation, "copy", err)
		}
		save = *old.ResumeFiles
		if old.Spec.localFirst() {
			if err := os.Remove(filepath.Join(captured, checkpointAck)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return conversionError(save.Generation, "stage", err)
			}
		}
	} else if !old.FileTransport {
		source, err := selectCheckpointCopySource(old)
		if old.legacyModelSource != nil && (err != nil || source != *old.legacyModelSource) {
			return conversionError(old.legacyModelSource.generation, "scan", errors.Join(errors.New("legacy checkpoint source changed during model preparation"), err))
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return conversionError(-1, "scan", err)
		}
		if err == nil && source.generation >= 0 {
			if belowCheckpointFloor(&old, source.generation) {
				return &CheckpointFloorMissing{Required: checkpointResumeFloor(&old), Observed: source.generation}
			}
			captured, err = os.MkdirTemp(stage, ".legacy-*.tmp")
			if err != nil {
				return conversionError(source.generation, "stage", err)
			}
			legacy, err := w.captureConversion(ctx, source.path, captured, jobfiles.LegacyImplicit, source.path == old.Checkpoint)
			if err != nil {
				return conversionError(source.generation, "copy", err)
			}
			if legacy.Number != source.generation {
				return conversionError(source.generation, "validate", jobfiles.ErrIntegrity)
			}
			save = FileCheckpoint{Generation: legacy.Number, Files: legacy.Files}
		}
	}
	if belowCheckpointFloor(&old, save.Generation) {
		return &CheckpointFloorMissing{Required: checkpointResumeFloor(&old), Observed: save.Generation}
	}
	if captured != "" {
		if err := jobfiles.InstallLegacy(ctx, stage, captured, checkpointAppLayout(old), jobFileGeneration(save), max(1, save.Generation)); err != nil {
			return conversionError(save.Generation, "install", err)
		}
		if err := RemoveOwnedTree(filepath.Join(stage, "source")); err != nil && !errors.Is(err, os.ErrNotExist) {
			return conversionError(save.Generation, "stage", err)
		}
	}
	if err := renameStoragePath(ctx, stage, attemptCheckpoint(local)); err != nil {
		return conversionError(save.Generation, "install", err)
	}
	if err := syncWorkerDir(local.Checkpoint); err != nil {
		return conversionError(save.Generation, "sync", err)
	}
	return nil
}

func (w Worker) publishCompatibleCheckpoint(ctx context.Context, j Job) (int64, error) {
	root, view := attemptCheckpoint(j), checkpointAppDirectory(j)
	// Preparation creates the writer's view before launch. Without it the
	// command never ran and wrote nothing to convert (#2685).
	if _, err := os.Lstat(view); errors.Is(err, os.ErrNotExist) {
		return w.publishFileGeneration(ctx, j)
	} else if err != nil {
		return 0, conversionError(-1, "open_source", err)
	}
	marker, err := sendingTimedFileGeneration(root)
	if err != nil {
		return 0, conversionError(-1, "validate", err)
	}
	current := FileCheckpoint{Generation: marker.Checkpoint.Number, Files: marker.Checkpoint.Files}
	attempted := legacyCheckpointNumber(marker)
	if j.CheckpointMigration {
		// The compatibility view is writable, but the staged generation
		// remains unchanged until the queue accepts this exact migration.
		if _, err := os.Stat(filepath.Join(root, checkpointAck)); errors.Is(err, os.ErrNotExist) {
			if err := w.sendDirectCheckpoint(ctx, j, w.fileCheckpointPublication(j, current, true)); err != nil {
				return 0, conversionError(attempted, "publish", err)
			}
		} else if err != nil {
			return 0, conversionError(attempted, "publish", err)
		}
	}
	var newest int64
	if j.LegacyCheckpointLayout == "local_first" {
		newest, err = localFirstProgress(view)
	} else {
		newest, err = checkpointProgress(view)
	}
	if err != nil {
		return 0, conversionError(newest, "scan", err)
	}
	if newest > attempted || newest == 0 && attempted == 0 {
		captured, err := os.MkdirTemp(root, ".legacy-*.tmp")
		if err != nil {
			return 0, conversionError(newest, "stage", err)
		}
		defer RemoveOwnedTree(captured)
		legacy, err := w.captureConversion(ctx, view, captured, j.LegacyCheckpointLayout, false)
		if err != nil {
			return 0, conversionError(newest, "copy", err)
		}
		if legacy.Number < newest {
			return 0, conversionError(newest, "validate", jobfiles.ErrIntegrity)
		}
		if !jobfiles.SameLegacyPayload(legacy, marker.Checkpoint.Generation) {
			if current.Generation == math.MaxInt64 {
				return 0, conversionError(legacy.Number, "install", errInvalidCheckpointGeneration)
			}
			next := max(1, legacy.Number, current.Generation+1)
			if err := jobfiles.InstallLegacy(ctx, root, captured, j.LegacyCheckpointLayout, legacy, next); err != nil {
				return 0, conversionError(legacy.Number, "install", err)
			}
			attempted = legacy.Number
			w.storageObserver.sample()
		}
	}
	published, err := w.publishFileGeneration(ctx, j)
	if err != nil {
		return 0, conversionError(attempted, "publish", err)
	}
	if published <= 0 || j.LegacyCheckpointLayout != "local_first" {
		return published, nil
	}
	marker, err = readTimedFileGeneration(root)
	if err != nil {
		return 0, conversionError(attempted, "publish", err)
	}
	markerPath := filepath.Join(generationDirectory(published), legacyCheckpointFiles, generationMarker)
	legacy := FileCheckpoint{Generation: legacyCheckpointNumber(marker), Files: FileManifest{generationMarker: marker.Checkpoint.Files[markerPath]}}
	if err := writeCheckpointAck(view, localFirstProtocol, legacy); err != nil {
		return published, conversionError(legacy.Generation, "publish", err)
	}
	return published, nil
}

func legacyCheckpointNumber(marker jobfiles.Marker) int64 {
	if n := marker.Checkpoint.LegacyNumber; n != nil {
		return *n
	}
	return marker.Checkpoint.Number
}

func (w Worker) captureConversion(ctx context.Context, source, stage, layout string, jobRoot bool) (jobfiles.Generation, error) {
	return jobfiles.CaptureLegacy(ctx, source, stage, layout, jobRoot, func(bytes int64) (func(), error) {
		return w.diskBudget.reserve(ctx, stage, uint64(bytes), 0)
	})
}

type CheckpointConversionFailure struct {
	AttemptedGeneration *int64 `json:"attempted_generation,omitempty"`
	Phase               string `json:"phase"`
	Reason              string `json:"reason"`
}

type VerifiedCheckpoint struct {
	Generation int64      `json:"generation"`
	At         *time.Time `json:"at,omitempty"`
}

type checkpointConversionError struct {
	*jobfiles.LegacyError
	generation int64
}

func conversionError(generation int64, phase string, err error) error {
	var operation *jobfiles.LegacyError
	if !errors.As(err, &operation) {
		operation = &jobfiles.LegacyError{Phase: phase, Err: err}
	}
	return &checkpointConversionError{LegacyError: operation, generation: generation}
}

func checkpointConversionFailure(err error) *CheckpointConversionFailure {
	var failure *checkpointConversionError
	if !errors.As(err, &failure) {
		return nil
	}
	reason := stagingErrorName(failure.Err)
	var capacity *stagingCapacityError
	switch {
	case errors.Is(err, jobfiles.ErrGenerationInvalid), errors.Is(err, errInvalidCheckpointGeneration):
		reason = "invalid_generation"
	case errors.As(err, &capacity):
		reason = "insufficient_disk_space"
	case errors.Is(err, errCheckpointMirrorPending):
		reason = "verification_pending"
	case errors.Is(err, errDeliveryDestination):
		reason = "storage_unreachable"
	}
	value := &CheckpointConversionFailure{Phase: failure.Phase, Reason: reason}
	if failure.generation >= 0 {
		value.AttemptedGeneration = &failure.generation
	}
	return value
}

func retainCheckpointConversion(j *Job, failure *CheckpointConversionFailure) {
	if !j.CheckpointMigration && !j.Spec.localFiles() {
		return
	}
	j.CheckpointConversionFailure = safeCheckpointConversionFailure(failure)
	if failure == nil || j.LastVerifiedCheckpoint != nil {
		return
	}
	attempt, save := bestFileCheckpointAttempt(j)
	// Until conversion is accepted, a NAS-only save is recorded as a
	// positive resume floor. A generation-zero target can exist without a save.
	generation := checkpointResumeFloor(j)
	if generation > 0 {
		attempt = j.CheckpointTarget.Attempt
	} else if save != nil {
		generation = save.Generation
	} else {
		return
	}
	verified := &VerifiedCheckpoint{Generation: generation}
	if mirror := j.CheckpointMirrors[checkpointMirrorKey(attempt, generation)]; mirror != nil && mirror.Delivery != nil && mirror.Delivery.State == "verified" {
		verified.At = mirror.Delivery.VerifiedAt
	}
	j.LastVerifiedCheckpoint = verified
}

func safeCheckpointConversionFailure(failure *CheckpointConversionFailure) *CheckpointConversionFailure {
	if failure == nil {
		return nil
	}
	value := *failure
	switch value.Phase {
	case "open_source", "scan", "stage", "copy", "validate", "sync", "install", "publish":
	default:
		value.Phase = "unknown"
	}
	switch value.Reason {
	case "invalid_generation", "insufficient_disk_space", "verification_pending":
	default:
		if !slices.Contains(stagingErrors, value.Reason) {
			value.Reason = "io_error"
		}
	}
	return &value
}

// Keep advisory diagnostics outside the strict check-in body so a predecessor
// queue sees the same heartbeat. Indices bind to the body of this request.
const checkpointConversionHeader = "X-Myce-Checkpoint-Conversion"

func encodeCheckpointConversions(attempts []AttemptReport) string {
	var failures map[int]*CheckpointConversionFailure
	for i, report := range attempts {
		if report.checkpointConversionFailure != nil {
			if failures == nil {
				failures = make(map[int]*CheckpointConversionFailure)
			}
			failures[i] = safeCheckpointConversionFailure(report.checkpointConversionFailure)
		}
	}
	if len(failures) == 0 {
		return ""
	}
	data, _ := json.Marshal(failures)
	return string(data)
}

func decodeCheckpointConversions(attempts []AttemptReport, header string) {
	var failures map[int]*CheckpointConversionFailure
	if header == "" || json.Unmarshal([]byte(header), &failures) != nil {
		return
	}
	for i, failure := range failures {
		if i >= 0 && i < len(attempts) {
			attempts[i].checkpointConversionFailure = safeCheckpointConversionFailure(failure)
		}
	}
}
